import { DatabaseSync } from "node:sqlite";
import { afterEach, describe, expect, it, vi } from "vitest";
// @ts-expect-error pouchdb packages ship runtime ESM without bundled .d.ts files
import PouchDBCore from "pouchdb-core";
// @ts-expect-error pouchdb packages ship runtime ESM without bundled .d.ts files
import HttpPouch from "pouchdb-adapter-http";
// @ts-expect-error pouchdb packages ship runtime ESM without bundled .d.ts files
import MemoryPouch from "pouchdb-adapter-memory";
// @ts-expect-error pouchdb packages ship runtime ESM without bundled .d.ts files
import Replication from "pouchdb-replication";
// @ts-expect-error pouchdb packages ship runtime ESM without bundled .d.ts files
import PouchFind from "pouchdb-find";
import { handleLiveSyncRequest, LiveSyncVaultDO, type VaultBindings, type VaultHost } from "../src/index.js";
import { INTERNAL_SECRET_HEADER } from "../src/livesync/http.js";
import { hashText } from "../src/search/chunk-md.js";
import { memoryBucket, TEST_SECRET, testBindings, testEnv, testHost } from "./helpers.js";

type PouchDoc = Record<string, unknown> & { _id: string; _rev?: string; _deleted?: boolean; _conflicts?: string[] };
type PouchDatabase = {
  get(id: string, opts?: Record<string, unknown>): Promise<PouchDoc>;
  put(doc: PouchDoc, opts?: Record<string, unknown>): Promise<{ ok: boolean; id: string; rev: string }>;
  remove(id: string, rev: string): Promise<{ ok: boolean; id: string; rev: string }>;
  bulkDocs(docs: PouchDoc[], opts?: Record<string, unknown>): Promise<Array<{ ok?: boolean; id: string; rev?: string; error?: string }>>;
  allDocs(opts?: Record<string, unknown>): Promise<{
    rows: Array<{ id?: string; key: string; error?: string; value?: { rev: string; deleted?: boolean }; doc?: PouchDoc | null }>;
  }>;
  changes(opts?: Record<string, unknown>): Promise<{ results: Array<{ id: string; seq: number | string; deleted?: boolean; changes: Array<{ rev: string }> }>; last_seq: number | string }>;
  compact(): Promise<{ ok: boolean }>;
  replicate: {
    to(target: PouchDatabase, opts?: Record<string, unknown>): Promise<unknown>;
    from(source: PouchDatabase, opts?: Record<string, unknown>): Promise<unknown>;
  };
  close(): Promise<void>;
  destroy(): Promise<void>;
};
type PouchConstructor = new (name: string, opts?: Record<string, unknown>) => PouchDatabase;

const PouchDB: PouchConstructor = PouchDBCore
  .plugin(HttpPouch)
  .plugin(MemoryPouch)
  .plugin(Replication)
  .plugin(PouchFind);

const DAY = 24 * 60 * 60 * 1000;
const AUTH_USER = "alice";
const AUTH_PASS = "test-pass";
const DB_NAME = "vault";

/** Deterministic PRNG (Mulberry32) so randomized sync histories are fully reproducible. */
function mulberry32(seed: number): () => number {
  let state = seed >>> 0;
  return () => {
    state = (state + 0x6d2b79f5) >>> 0;
    let t = Math.imul(state ^ (state >>> 15), 1 | state);
    t = (t + Math.imul(t ^ (t >>> 7), 61 | t)) ^ t;
    return ((t ^ (t >>> 14)) >>> 0) / 4294967296;
  };
}

function createServerFixture() {
  const database = new DatabaseSync(":memory:");
  let alarm: number | null = null;
  const storage = {
    sql: {
      get databaseSize() { return 4096; },
      exec(query: string, ...args: unknown[]) {
        const rows = database.prepare(query).all(...(args as never[]));
        return {
          toArray: () => rows,
          one: () => {
            if (rows.length !== 1) throw new Error("Expected one row");
            return rows[0];
          },
        };
      },
    },
    transactionSync<T>(fn: () => T): T {
      database.exec("BEGIN");
      try {
        const value = fn();
        database.exec("COMMIT");
        return value;
      } catch (error) {
        database.exec("ROLLBACK");
        throw error;
      }
    },
    async getAlarm() { return alarm; },
    async setAlarm(at: number) { alarm = at; },
  };
  const objects = new Map<string, string>();
  const chunkBucket = {
    put: vi.fn(async (key: string, body: string) => { objects.set(key, body); return { key }; }),
    get: vi.fn(async (key: string) => (objects.has(key) ? { text: async () => objects.get(key)! } : null)),
    delete: vi.fn(async (keys: string | string[]) => {
      for (const key of typeof keys === "string" ? [keys] : keys) objects.delete(key);
    }),
    list: vi.fn(async ({ prefix }: { prefix: string }) => ({
      objects: [...objects.keys()].filter((k) => k.startsWith(prefix)).map((key) => ({ key })),
      truncated: false,
    })),
  };
  const env = testEnv({ FTS_BUCKET: memoryBucket().bucket, semanticSearch: false });
  const bindings: VaultBindings = {
    ...testBindings(env),
    chunkBucket: chunkBucket as unknown as R2Bucket,
    chunkBodyThresholdBytes: 1024,
    chunkObjectRetentionMs: 0,
  };
  const host: VaultHost = {
    ...testHost(env),
    verifyCredential: async (u, p) => (u === AUTH_USER && p === AUTH_PASS ? { tenantId: "tenant", databaseName: DB_NAME } : null),
  };
  class Vault extends LiveSyncVaultDO<typeof env> {
    protected host() { return host; }
    protected bindings() { return bindings; }
  }
  const ctx = { storage, id: { name: `tenant:${DB_NAME}` } } as unknown as DurableObjectState;
  const vault = new Vault(ctx, env);
  const vaultDb = {
    idFromName: (name: string) => ({ name }) as unknown as DurableObjectId,
    get: () => ({ fetch: (req: Request) => vault.fetch(req) }) as unknown as DurableObjectStub,
  } as unknown as DurableObjectNamespace;

  const seenChangesResponses: Array<{ url: string; results: Array<{ id: string; deleted?: boolean }> }> = [];
  const customFetch = async (input: string | URL | Request, init?: RequestInit): Promise<Response> => {
    const request = input instanceof Request ? input : new Request(input, init);
    const response = await handleLiveSyncRequest(request, { host, bindings: { vaultDb } });
    if (new URL(request.url).pathname.endsWith("/_changes") && response.ok) {
      const cloned = response.clone();
      const json = (await cloned.json().catch(() => null)) as { results?: Array<{ id: string; deleted?: boolean }> } | null;
      if (json?.results) seenChangesResponses.push({ url: request.url, results: json.results });
    }
    return response;
  };

  const remote = new PouchDB(`https://livesync.test/livesync/${DB_NAME}`, {
    fetch: customFetch,
    auth: { username: AUTH_USER, password: AUTH_PASS },
  });

  const internal = (path: string, body?: unknown, method = body === undefined ? "GET" : "POST") =>
    vault.fetch(
      new Request(`https://db${path}`, {
        method,
        headers: { "Content-Type": "application/json", [INTERNAL_SECRET_HEADER]: TEST_SECRET },
        ...(body === undefined ? {} : { body: JSON.stringify(body) }),
      }),
    );

  return {
    database,
    objects,
    remote,
    seenChangesResponses,
    internal,
    async create() {
      expect((await internal("/", undefined, "PUT")).status).toBe(200);
    },
    async tick() {
      alarm = null;
      await vault.alarm();
    },
    async close() {
      try {
        await remote.close();
      } finally {
        database.close();
      }
    },
  };
}

let dbSeq = 0;
function localPouch(label: string): PouchDatabase {
  return new PouchDB(`${label}-${++dbSeq}-${Math.random().toString(36).slice(2)}`, { adapter: "memory" });
}

async function putChunkedNote(
  db: PouchDatabase,
  path: string,
  pieces: string[],
  now: number,
): Promise<string[]> {
  const children: string[] = [];
  for (const piece of pieces) {
    const id = `h:${(await hashText(piece)).slice(0, 24)}`;
    children.push(id);
    const existing = await db.get(id).catch(() => null);
    if (!existing) {
      await db.put({ _id: id, type: "leaf", data: piece });
    }
  }
  const existingNote = await db.get(path).catch(() => null);
  const content = pieces.join("");
  await db.put({
    ...(existingNote ? { _rev: existingNote._rev, ctime: existingNote.ctime } : { ctime: now }),
    _id: path,
    path,
    type: "plain",
    children,
    mtime: now,
    size: new TextEncoder().encode(content).byteLength,
    eden: {},
  });
  return children;
}

async function softDeleteNote(db: PouchDatabase, path: string, now: number): Promise<void> {
  const existing = await db.get(path);
  await db.put({
    ...existing,
    deleted: true,
    mtime: now,
  });
}

async function snapshotDatabase(db: PouchDatabase): Promise<{
  docs: Record<string, {
    rev: string;
    softDeleted: boolean;
    type: unknown;
    path: unknown;
    children: unknown;
    data: unknown;
    conflicts: string[];
  }>;
  revisions: Record<string, { deleted: boolean; revs: string[] }>;
}> {
  const [all, changes] = await Promise.all([
    db.allDocs({ include_docs: true, conflicts: true }),
    db.changes({ style: "all_docs", since: 0 }),
  ]);
  const docs: Record<string, {
    rev: string;
    softDeleted: boolean;
    type: unknown;
    path: unknown;
    children: unknown;
    data: unknown;
    conflicts: string[];
  }> = {};
  for (const row of all.rows) {
    if (!row.id || !row.doc) continue;
    docs[row.id] = {
      rev: row.doc._rev ?? "",
      softDeleted: row.doc.deleted === true,
      type: row.doc.type ?? null,
      path: row.doc.path ?? null,
      children: row.doc.children ?? null,
      data: row.doc.data ?? null,
      conflicts: [...(row.doc._conflicts ?? [])].sort(),
    };
  }
  const revisions: Record<string, { deleted: boolean; revs: string[] }> = {};
  for (const row of changes.results) {
    revisions[row.id] = {
      deleted: row.deleted === true,
      revs: row.changes.map((c) => c.rev).sort(),
    };
  }
  return { docs, revisions };
}

afterEach(() => vi.useRealTimers());

describe("real PouchDB replication compatibility", () => {
  it("converges an infrequently synced on-demand client without conflicts or missing chunks after heavy randomized edits, GC, and compaction", async () => {
    vi.useFakeTimers({ toFake: ["Date"] });
    const start = new Date("2026-11-01T00:00:00Z").getTime();
    vi.setSystemTime(start);

    const server = createServerFixture();
    await server.create();
    const pc = localPouch("pc");
    const phone = localPouch("phone");
    const backup = localPouch("backup");
    const rand = mulberry32(20261212);

    const expected = new Map<string, string>();
    const paths = Array.from({ length: 24 }, (_, i) =>
      i % 6 === 0 ? `journal/日本語-${i}.md` : `notes/note-${i}.md`,
    );
    const sharedBlocks = [
      "共通ヘッダ: " + "あ".repeat(450), // > 1024 UTF-8 bytes → stored in R2
      "shared-footer-" + "x".repeat(1200), // > 1024 UTF-8 bytes → stored in R2
      "tiny-shared-line\n",
    ];
    const makePieces = (tag: string): string[] => {
      const count = 1 + Math.floor(rand() * 3);
      const pieces: string[] = [];
      for (let i = 0; i < count; i += 1) {
        if (rand() < 0.35) {
          pieces.push(sharedBlocks[Math.floor(rand() * sharedBlocks.length)]!);
        } else if (rand() < 0.35) {
          pieces.push(`${tag}-large-${i}-` + "漢".repeat(400));
        } else {
          pieces.push(`${tag}-small-${i}-${Math.floor(rand() * 1e6)}\n`);
        }
      }
      return pieces;
    };

    try {
      // Phase 1: Initial baseline synced across PC, phone (readChunksOnline), and backup (full sync).
      for (let i = 0; i < 10; i += 1) {
        const path = paths[i]!;
        const pieces = makePieces(`init-${i}`);
        await putChunkedNote(pc, path, pieces, Date.now());
        expected.set(path, pieces.join(""));
      }
      await pc.replicate.to(server.remote, { batch_size: 25 });
      await phone.replicate.from(server.remote, {
        batch_size: 25,
        selector: { type: { $ne: "leaf" } },
      });
      await backup.replicate.from(server.remote, { batch_size: 25 });

      // Phase 2: Leave phone and backup offline while PC accumulates 120 randomized mutations
      // across multiple rounds of chunk GC and compaction.
      const collectedChunkIds = new Set<string>();
      for (let round = 0; round < 4; round += 1) {
        for (let step = 0; step < 30; step += 1) {
          vi.setSystemTime(Date.now() + 60_000);
          const path = paths[Math.floor(rand() * paths.length)]!;
          const isLive = expected.has(path);
          const roll = rand();
          if (!isLive || roll < 0.65) {
            const pieces = makePieces(`r${round}-s${step}`);
            await putChunkedNote(pc, path, pieces, Date.now());
            expected.set(path, pieces.join(""));
          } else {
            await softDeleteNote(pc, path, Date.now());
            expected.delete(path);
          }
        }
        await pc.replicate.to(server.remote, { batch_size: 25 });

        // Also interleave a server-side MCP writeNote and pull it back to PC with the same
        // readChunksOnline selector that official LiveSync uses by default.
        const mcpPath = `notes/mcp-${round}.md`;
        const mcpBody = `MCP update round ${round}\n` + "メモ".repeat(20);
        const mcpRes = await server.internal("/internal/op", { op: "writeNote", path: mcpPath, content: mcpBody });
        expect(mcpRes.status).toBe(200);
        expected.set(mcpPath, mcpBody);
        await pc.replicate.from(server.remote, {
          batch_size: 25,
          selector: { type: { $ne: "leaf" } },
        });

        // Run scan → advance clock past grace periods → collect → compact → alarm R2 cleanup.
        const scanned = await (await server.internal("/internal/chunk-gc", { action: "scan" })).json() as {
          status: { orphans: { count: number } };
        };
        if (round === 0) expect(scanned.status.orphans.count).toBeGreaterThan(0);
        vi.setSystemTime(Date.now() + 35 * DAY);
        const beforeTombstones = new Set(
          server.database.prepare("SELECT id FROM docs WHERE deleted = 1 AND id GLOB 'h:*'").all()
            .map((r) => String((r as { id: string }).id)),
        );
        const collected = await (await server.internal("/internal/chunk-gc", { action: "collect" })).json() as {
          collected: { count: number; files: number };
        };
        if (round > 0) expect(collected.collected.count).toBeGreaterThan(0);
        for (const row of server.database.prepare("SELECT id FROM docs WHERE deleted = 1 AND id GLOB 'h:*'").all()) {
          const id = String((row as { id: string }).id);
          if (!beforeTombstones.has(id)) collectedChunkIds.add(id);
        }
        await server.remote.compact();
        await server.tick();
        // Pull GC tombstones back to PC (with readChunksOnline selector) so PC evicts collected
        // local chunks and re-uploads them if a later round recreates the same shared block.
        await pc.replicate.from(server.remote, {
          batch_size: 25,
          selector: { type: { $ne: "leaf" } },
        });
      }
      expect(collectedChunkIds.size).toBeGreaterThan(20);

      // Phase 3: Phone catches up after being offline through all 120 edits + 4 GC/compact cycles.
      server.seenChangesResponses.length = 0;
      await phone.replicate.from(server.remote, {
        batch_size: 25,
        selector: { type: { $ne: "leaf" } },
      });

      // Bare GC tombstones pass `{ type: { $ne: "leaf" } }` so clients evict stale local chunks before
      // future re-uploads. The only live chunks an on-demand client receives are those created again
      // after a collection: a client holding such a tombstone could not read the chunk otherwise.
      const deliveredLiveChunkIds = [...new Set(server.seenChangesResponses
        .flatMap((res) => res.results)
        .filter((row) => row.id.startsWith("h:") && row.deleted !== true)
        .map((row) => row.id))].sort();
      for (const id of deliveredLiveChunkIds) expect(collectedChunkIds.has(id)).toBe(true);

      // Verify phone has zero conflicts, exact live note set, and every note reconstructs via on-demand _all_docs.
      const phoneAll = await phone.allDocs({ include_docs: true, conflicts: true });
      const phoneLiveNotes = phoneAll.rows
        .filter((r) => r.doc && r.doc.type === "plain" && r.doc.deleted !== true)
        .map((r) => r.doc!);
      expect(phoneAll.rows.filter((r) => r.id?.startsWith("h:")).map((r) => r.id).sort()).toEqual(deliveredLiveChunkIds);
      for (const row of phoneAll.rows) {
        expect(row.doc?._conflicts ?? []).toEqual([]);
      }
      expect(phoneLiveNotes.map((doc) => doc._id).sort()).toEqual([...expected.keys()].sort());

      const neededChunks = [...new Set(phoneLiveNotes.flatMap((doc) => (doc.children as string[]) ?? []))];
      const fetchedChunks = await server.remote.allDocs({ keys: neededChunks, include_docs: true });
      const chunkMap = new Map<string, string>();
      for (const row of fetchedChunks.rows) {
        expect(row.error).toBeUndefined();
        expect(typeof row.doc?.data).toBe("string");
        chunkMap.set(row.key, row.doc!.data as string);
      }
      for (const doc of phoneLiveNotes) {
        const reconstructed = ((doc.children as string[]) ?? []).map((id) => chunkMap.get(id)!).join("");
        expect(reconstructed).toBe(expected.get(doc._id));
      }

      // Bidirectional sync from the read-only phone back to the server introduces no conflicts or drift.
      await phone.replicate.to(server.remote, { batch_size: 25 });
      const pcCheck = await server.remote.allDocs({ include_docs: true, conflicts: true });
      for (const row of pcCheck.rows) {
        expect(row.doc?._conflicts ?? []).toEqual([]);
      }

      // Phase 4: Full-sync client (no selector) catches up, receives chunk tombstones, and restores locally.
      await backup.replicate.from(server.remote, { batch_size: 25 });
      const backupSnap = await snapshotDatabase(backup);
      for (const [, entry] of Object.entries(backupSnap.docs)) {
        expect(entry.conflicts).toEqual([]);
      }
      const backupLiveNotes = Object.values(backupSnap.docs).filter((d) => d.type === "plain" && !d.softDeleted);
      expect(backupLiveNotes.map((d) => String(d.path)).sort()).toEqual([...expected.keys()].sort());
      for (const note of backupLiveNotes) {
        const text = ((note.children as string[]) ?? []).map((id) => String(backupSnap.docs[id]?.data)).join("");
        expect(text).toBe(expected.get(String(note.path)));
      }
      // Collected orphan chunks that were not subsequently recreated were replicated as tombstones with
      // matching deletion revisions on both backup (full sync) and phone (readChunksOnline), while any
      // shared chunk recreated later converged cleanly without conflicts.
      const neededChunkSet = new Set(neededChunks);
      const stillTombstoned = [...collectedChunkIds].filter((id) => !neededChunkSet.has(id)).sort();
      const resurrected = [...collectedChunkIds].filter((id) => neededChunkSet.has(id)).sort();
      expect(stillTombstoned.length).toBeGreaterThan(20);
      expect(resurrected.length).toBeGreaterThan(0);

      const [serverTombstones, backupTombstones, phoneTombstones] = await Promise.all([
        server.remote.allDocs({ keys: stillTombstoned }),
        backup.allDocs({ keys: stillTombstoned }),
        phone.allDocs({ keys: stillTombstoned }),
      ]);
      const expectedTombstoneRevs = new Map<string, string>();
      for (const row of serverTombstones.rows) {
        expect(row.error).toBeUndefined();
        expect(row.value?.deleted).toBe(true);
        expect(typeof row.value?.rev).toBe("string");
        expectedTombstoneRevs.set(row.key, row.value!.rev);
      }
      for (const clientTombstones of [backupTombstones, phoneTombstones]) {
        expect(clientTombstones.rows.map((r) => r.key)).toEqual(stillTombstoned);
        for (const row of clientTombstones.rows) {
          expect(row.error).toBeUndefined();
          expect(row.value?.deleted).toBe(true);
          expect(row.value?.rev).toBe(expectedTombstoneRevs.get(row.key));
        }
      }
      for (const id of resurrected) {
        const doc = await backup.get(id);
        expect(doc.data).toBe(chunkMap.get(id));
        expect((await phone.get(id)).data).toBe(chunkMap.get(id));
      }
    } finally {
      await Promise.allSettled([pc.destroy(), phone.destroy(), backup.destroy(), server.close()]);
    }
  });

  it("replaces the tombstone an on-demand client holds when another client creates the chunk again", async () => {
    vi.useFakeTimers({ toFake: ["Date"] });
    vi.setSystemTime(new Date("2026-11-01T00:00:00Z").getTime());
    const server = createServerFixture();
    await server.create();
    const author = localPouch("author");
    const reader = localPouch("reader");
    const onDemand = { batch_size: 25, selector: { type: { $ne: "leaf" } } };
    const shared = "shared block\n" + "共有".repeat(300);

    try {
      const [chunkId] = await putChunkedNote(author, "notes/a.md", [shared], Date.now());
      await putChunkedNote(author, "notes/other.md", ["never deleted\n"], Date.now());
      await author.replicate.to(server.remote, { batch_size: 25 });
      await reader.replicate.from(server.remote, onDemand);

      // The only note using the chunk drops it, and GC collects the chunk after its grace period.
      vi.setSystemTime(Date.now() + DAY);
      await putChunkedNote(author, "notes/a.md", ["rewritten\n"], Date.now());
      await author.replicate.to(server.remote, { batch_size: 25 });
      await server.internal("/internal/chunk-gc", { action: "scan" });
      vi.setSystemTime(Date.now() + 35 * DAY);
      const collected = await (await server.internal("/internal/chunk-gc", { action: "collect" })).json() as {
        collected: { count: number };
      };
      expect(collected.collected.count).toBe(1);

      // Both clients pull the tombstone.
      await author.replicate.from(server.remote, onDemand);
      await reader.replicate.from(server.remote, onDemand);
      expect((await reader.allDocs({ keys: [chunkId!] })).rows[0]).toMatchObject({ value: { deleted: true } });

      // The author writes the same content again: its chunk is a new revision over the tombstone.
      vi.setSystemTime(Date.now() + DAY);
      await putChunkedNote(author, "notes/b.md", [shared], Date.now());
      await author.replicate.to(server.remote, { batch_size: 25 });
      expect((await server.remote.get(chunkId!))._rev).toMatch(/^3-/);

      await reader.replicate.from(server.remote, onDemand);
      expect((await reader.get("notes/b.md")).children).toEqual([chunkId]);
      const local = (await reader.allDocs({ keys: [chunkId!], include_docs: true })).rows[0]!;
      expect(local.value?.deleted).toBeUndefined();
      expect(local.doc?.data).toBe(shared);
      // Ordinary chunks still stay on the server.
      expect((await reader.allDocs()).rows.map((row) => row.id).filter((id) => id?.startsWith("h:"))).toEqual([chunkId]);
    } finally {
      await Promise.allSettled([author.destroy(), reader.destroy(), server.close()]);
    }
  });

  it.each(["push-first", "pull-first"] as const)(
    "restores a collected chunk when a client that has not pulled its tombstone reuses it (%s)",
    async (order) => {
      vi.useFakeTimers({ toFake: ["Date"] });
      vi.setSystemTime(new Date("2026-11-01T00:00:00Z").getTime());
      const server = createServerFixture();
      await server.create();
      const writer = localPouch("writer");
      const holder = localPouch("holder");
      const fresh = localPouch("fresh");
      const onDemand = { batch_size: 25, selector: { type: { $ne: "leaf" } } };
      const shared = "reused block\n" + "再利用".repeat(300);

      try {
        const [chunkId] = await putChunkedNote(writer, "notes/a.md", [shared, "a-tail-1\n"], Date.now());
        await writer.replicate.to(server.remote, { batch_size: 25 });
        await holder.replicate.from(server.remote, onDemand);

        // The note drops the chunk; the writer keeps its local copy, as LiveSync does.
        vi.setSystemTime(Date.now() + DAY);
        await putChunkedNote(writer, "notes/a.md", ["a-tail-2\n"], Date.now());
        await writer.replicate.to(server.remote, { batch_size: 25 });
        await writer.replicate.from(server.remote, onDemand);
        await server.internal("/internal/chunk-gc", { action: "scan" });

        // The grace period passes with the writer syncing as usual. Then the server collects the
        // chunk, and before its next sync the writer puts the same content into another note.
        vi.setSystemTime(Date.now() + 35 * DAY);
        await writer.replicate.from(server.remote, onDemand);
        const collected = await (await server.internal("/internal/chunk-gc", { action: "collect" })).json() as {
          collected: { count: number };
        };
        expect(collected.collected.count).toBeGreaterThan(0);
        await server.remote.compact();
        await server.tick();
        await holder.replicate.from(server.remote, onDemand);
        expect((await holder.allDocs({ keys: [chunkId!] })).rows[0]).toMatchObject({ value: { deleted: true } });

        vi.setSystemTime(Date.now() + 4 * 60 * 60 * 1000);
        await putChunkedNote(writer, "notes/b.md", [shared, "b-tail\n"], Date.now());
        expect((await writer.get(chunkId!))._rev).toMatch(/^1-/);
        if (order === "push-first") await writer.replicate.to(server.remote, { batch_size: 25 });
        await writer.replicate.from(server.remote, onDemand);
        if (order === "pull-first") await writer.replicate.to(server.remote, { batch_size: 25 });
        await writer.replicate.from(server.remote, onDemand);

        // The file arrived without its chunk, and the server brought the chunk back.
        const remote = await server.remote.get(chunkId!, { conflicts: true });
        expect(remote).toMatchObject({ _rev: expect.stringMatching(/^3-/), data: shared });
        expect(remote._conflicts).toBeUndefined();
        const read = await server.internal("/internal/op", { op: "readNote", path: "notes/b.md" });
        expect(await read.json()).toEqual({ content: shared + "b-tail\n" });

        // Every kind of client ends up able to read it, without conflicts.
        await holder.replicate.from(server.remote, onDemand);
        await fresh.replicate.from(server.remote, onDemand);
        for (const client of [writer, holder]) {
          const local = await client.get(chunkId!, { conflicts: true, revs: true });
          expect(local).toMatchObject({ _rev: remote._rev, data: shared });
          expect(local._conflicts).toBeUndefined();
          // PouchDB walks the restored revision's history whole, so the chunk keeps its
          // revision when a client replicates it onwards.
          expect(local._revisions).toMatchObject({ start: 3, ids: { length: 3 } });
          const copy = localPouch(`copy-${client === writer ? "writer" : "holder"}`);
          try {
            await client.replicate.to(copy);
            expect((await copy.get(chunkId!))._rev).toBe(remote._rev);
          } finally {
            await copy.destroy();
          }
        }
        const children = (await fresh.get("notes/b.md")).children as string[];
        const rows = (await server.remote.allDocs({ keys: children, include_docs: true })).rows;
        expect(rows.map((row) => row.doc?.data).join("")).toBe(shared + "b-tail\n");
      } finally {
        await Promise.allSettled([writer.destroy(), holder.destroy(), fresh.destroy(), server.close()]);
      }
    },
  );

  it("matches reference PouchDB replication state across randomized multi-client edits, conflicts, resolutions, and filtered pull", async () => {
    async function runWorkload(serverKind: "reference-pouchdb" | "livesync-workers") {
      const rand = mulberry32(99001122);
      const workersServer = serverKind === "livesync-workers" ? createServerFixture() : null;
      if (workersServer) await workersServer.create();
      const refServer = serverKind === "reference-pouchdb" ? localPouch("ref-server") : null;
      const central = workersServer ? workersServer.remote : refServer!;

      const alice = localPouch(`${serverKind}-alice`);
      const bob = localPouch(`${serverKind}-bob`);
      const carol = localPouch(`${serverKind}-carol`); // readChunksOnline (selector) client

      const docIds = ["a.md", "b.md", "c.md", "d.md", "e.md", "f.md"];
      const pullOpts = { batch_size: 5 };
      const filteredPullOpts = { batch_size: 5, selector: { type: { $ne: "leaf" } } };

      const upsertNote = async (client: PouchDatabase, id: string, tag: string) => {
        const leafId = `h:${tag}`;
        if (!(await client.get(leafId).catch(() => null))) {
          await client.put({ _id: leafId, type: "leaf", data: `body-${tag}` });
        }
        const existing = await client.get(id).catch(() => null);
        await client.put({
          ...(existing ? { _rev: existing._rev } : {}),
          _id: id,
          path: id,
          type: "plain",
          children: [leafId],
        });
      };

      try {
        const stats = {
          edits: 0,
          conflictsCreated: 0,
          conflictsResolved: 0,
          deletes: 0,
          compactions: 0,
          filteredSyncs: 0,
        };

        // Seed baseline and sync all three clients.
        for (const id of docIds.slice(0, 4)) await upsertNote(alice, id, `init-${id}`);
        await alice.replicate.to(central, pullOpts);
        await bob.replicate.from(central, pullOpts);
        await carol.replicate.from(central, filteredPullOpts);

        for (let round = 0; round < 30; round += 1) {
          const op = rand();
          const id = docIds[Math.floor(rand() * docIds.length)]!;

          if (op < 0.35) {
            // Alice edits sequentially and pushes.
            await upsertNote(alice, id, `a-${round}`);
            await alice.replicate.to(central, pullOpts);
            stats.edits += 1;
          } else if (op < 0.55) {
            // Intentional offline conflict: both Alice and Bob edit the same doc before syncing.
            await upsertNote(alice, id, `ca-${round}`);
            await upsertNote(bob, id, `cb-${round}`);
            await alice.replicate.to(central, pullOpts);
            await bob.replicate.to(central, pullOpts);
            await alice.replicate.from(central, pullOpts);
            await bob.replicate.from(central, pullOpts);
            stats.conflictsCreated += 1;
          } else if (op < 0.72) {
            // Resolve an existing conflict on Alice by deleting losing conflict branches and writing a merged rev.
            const all = await alice.allDocs({ include_docs: true, conflicts: true });
            const conflicted = all.rows
              .map((r) => r.doc)
              .filter((d): d is PouchDoc => Boolean(d?._conflicts?.length))
              .sort((a, b) => a._id.localeCompare(b._id))[0];
            if (conflicted && conflicted._conflicts?.length) {
              for (const conflictRev of [...conflicted._conflicts].sort()) {
                await alice.remove(conflicted._id, conflictRev);
              }
              await upsertNote(alice, conflicted._id, `merged-${round}`);
              await alice.replicate.to(central, pullOpts);
              await bob.replicate.from(central, pullOpts);
              stats.conflictsResolved += 1;
            }
          } else if (op < 0.86) {
            // Delete on Alice and push.
            const doc = await alice.get(id).catch(() => null);
            if (doc && doc._rev) {
              await alice.remove(id, doc._rev);
              await alice.replicate.to(central, pullOpts);
              await bob.replicate.from(central, pullOpts);
              stats.deletes += 1;
            }
          } else {
            // Compact server mid-workload.
            await central.compact();
            stats.compactions += 1;
          }

          // Carol syncs only occasionally (every 7 rounds), simulating an infrequently opened phone.
          if (round % 7 === 6) {
            await carol.replicate.from(central, filteredPullOpts);
            stats.filteredSyncs += 1;
          }
        }

        // Final convergence across all clients.
        await alice.replicate.to(central, pullOpts);
        await bob.replicate.to(central, pullOpts);
        await alice.replicate.from(central, pullOpts);
        await bob.replicate.from(central, pullOpts);
        await carol.replicate.from(central, filteredPullOpts);

        return {
          stats,
          central: await snapshotDatabase(central),
          alice: await snapshotDatabase(alice),
          bob: await snapshotDatabase(bob),
          carol: await snapshotDatabase(carol),
        };
      } finally {
        await Promise.allSettled([
          alice.destroy(),
          bob.destroy(),
          carol.destroy(),
          refServer ? refServer.destroy() : workersServer!.close(),
        ]);
      }
    }

    const reference = await runWorkload("reference-pouchdb");
    const actual = await runWorkload("livesync-workers");

    // Ensure every operation class actually executed during the randomized run.
    expect(actual.stats).toEqual(reference.stats);
    expect(actual.stats.edits).toBeGreaterThan(0);
    expect(actual.stats.conflictsCreated).toBeGreaterThan(0);
    expect(actual.stats.conflictsResolved).toBeGreaterThan(0);
    expect(actual.stats.deletes).toBeGreaterThan(0);
    expect(actual.stats.compactions).toBeGreaterThan(0);
    expect(actual.stats.filteredSyncs).toBeGreaterThan(0);

    // Server, Alice, and Bob must match the reference PouchDB server down to every live doc,
    // tombstone deletion flag, and leaf revision set (including conflict-resolution tombstones).
    expect(actual.central).toEqual(reference.central);
    expect(actual.alice).toEqual(reference.alice);
    expect(actual.bob).toEqual(reference.bob);
    // Carol (filtered on-demand client) must also match the reference PouchDB filtered replication identically.
    expect(actual.carol).toEqual(reference.carol);
    // Confirm Carol never received live leaf chunks or chunk revisions.
    expect(Object.keys(actual.carol.docs).filter((id) => id.startsWith("h:"))).toEqual([]);
    expect(Object.keys(actual.carol.revisions).filter((id) => id.startsWith("h:"))).toEqual([]);
  });
});
