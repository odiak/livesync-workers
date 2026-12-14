import { DatabaseSync } from "node:sqlite";
import { afterEach, describe, expect, it, vi } from "vitest";
import { LiveSyncVaultDO, type VaultBindings, type ChunkGcStatus } from "../src/index.js";
import { testEnv, testBindings, testHost, memoryBucket, TEST_SECRET } from "./helpers.js";
import { INTERNAL_SECRET_HEADER } from "../src/livesync/http.js";

const DAY = 24 * 60 * 60 * 1000;

function setup() {
  const database = new DatabaseSync(":memory:");
  let alarm: number | null = null;
  const storage = {
    sql: {
      get databaseSize() { return 4096; },
      exec(query: string, ...args: unknown[]) {
        const rows = database.prepare(query).all(...args as never[]);
        return { toArray: () => rows, one: () => { if (rows.length !== 1) throw Error("Expected one row"); return rows[0]; } };
      },
    },
    transactionSync<T>(fn: () => T): T {
      database.exec("BEGIN");
      try { const value = fn(); database.exec("COMMIT"); return value; }
      catch (e) { database.exec("ROLLBACK"); throw e; }
    },
    async getAlarm() { return alarm; },
    async setAlarm(at: number) { alarm = at; },
  };
  const objects = new Map<string, string>();
  const bucket = {
    put: vi.fn(async (key: string, body: string) => { objects.set(key, body); return { key }; }),
    get: vi.fn(async (key: string) => objects.has(key) ? { text: async () => objects.get(key)! } : null),
    delete: vi.fn(async (keys: string | string[]) => { for (const key of typeof keys === "string" ? [keys] : keys) objects.delete(key); }),
    list: vi.fn(async ({ prefix }: { prefix: string }) => ({ objects: [...objects.keys()].filter(k => k.startsWith(prefix)).map(key => ({ key })), truncated: false })),
  };
  const env = testEnv({ FTS_BUCKET: memoryBucket().bucket, semanticSearch: false });
  const bindings: VaultBindings = { ...testBindings(env), chunkBucket: bucket as unknown as R2Bucket, chunkBodyThresholdBytes: 1024, chunkObjectRetentionMs: 0 };
  class Vault extends LiveSyncVaultDO<typeof env> {
    protected host() { return testHost(env); }
    protected bindings() { return bindings; }
  }
  const ctx = { storage, id: { name: "tenant:vault" } } as unknown as DurableObjectState;
  const vault = new Vault(ctx, env);
  const request = (path: string, body?: unknown, method = body === undefined ? "GET" : "POST") => vault.fetch(new Request(`https://db${path}`, {
    method, headers: { "Content-Type": "application/json", [INTERNAL_SECRET_HEADER]: TEST_SECRET },
    ...(body === undefined ? {} : { body: JSON.stringify(body) }),
  }));
  type GcResponse = { collected: { count: number; sqliteBytes: number; r2Bytes: number; files: number } | null; remaining: number; status: ChunkGcStatus };
  return {
    database, objects, request, bindings, storage, alarmAt: () => alarm,
    put: (docs: unknown[]) => request("/_bulk_docs", { docs, new_edits: false }),
    status: async () => (await request("/internal/chunk-gc")).json() as Promise<ChunkGcStatus>,
    gc: async (body: Record<string, unknown>) => (await request("/internal/chunk-gc", body)).json() as Promise<GcResponse>,
    async tick() { alarm = null; await vault.alarm(); },
    async create() { await request("/", undefined, "PUT"); },
  };
}

const leaf = (id: string, data: string) => ({ _id: id, _rev: "1-a", type: "leaf", data });
const note = (path: string, children: string[], extra: Record<string, unknown> = {}) =>
  ({ _id: path, _rev: "1-n", path, type: "plain", children, ...extra });
const large = "あ".repeat(400);

afterEach(() => vi.useRealTimers());

describe("chunk garbage collection", () => {
  it("delivers a chunk created again after collection to on-demand clients", async () => {
    vi.useFakeTimers({ toFake: ["Date"] });
    const start = new Date("2026-10-25T00:00:00Z").getTime();
    vi.setSystemTime(start);
    const t = setup(); await t.create();
    await t.put([leaf("h:again", "again"), leaf("h:big", large), leaf("h:kept", "kept"), note("kept.md", ["h:kept"])]);
    await t.gc({ action: "scan" });
    vi.setSystemTime(start + 8 * DAY);
    expect((await t.gc({ action: "collect" })).collected?.count).toBe(2);

    type Changes = { results: Array<{ id: string; changes: Array<{ rev: string }>; deleted?: boolean }>; last_seq: number };
    const onDemand = async (since: number, style = "main_only", selector: unknown = { type: { $ne: "leaf" } }) =>
      await (await t.request(`/_changes?style=${style}`, { since, selector })).json() as Changes;
    // An on-demand client pulls the bare tombstones, as before.
    const tombstones = await onDemand(0);
    expect(tombstones.results.map((row) => [row.id, row.deleted ?? false]).sort())
      .toEqual([["h:again", true], ["h:big", true], ["kept.md", false]]);
    const gone = Object.fromEntries(tombstones.results.map((row) => [row.id, row.changes[0]!.rev.slice(2)]));

    // Another client creates the same chunks again on top of the tombstones.
    await t.put([
      { ...leaf("h:again", "again"), _rev: "3-c", _revisions: { start: 3, ids: ["c", gone["h:again"], "a"] } },
      { ...leaf("h:big", large), _rev: "3-c", _revisions: { start: 3, ids: ["c", gone["h:big"], "a"] } },
      leaf("h:new", "new"),
      note("again.md", ["h:again", "h:big", "h:new"]),
    ]);
    for (const style of ["main_only", "all_docs"]) {
      const delivered = await onDemand(tombstones.last_seq, style);
      // Only the chunks whose tombstone a client may hold; never an ordinary chunk.
      expect(delivered.results.map((row) => [row.id, row.changes.map((change) => change.rev), row.deleted ?? false]))
        .toEqual([["h:again", ["3-c"], false], ["h:big", ["3-c"], false], ["again.md", ["1-n"], false]]);
    }
    // Any other selector keeps its plain meaning.
    expect((await onDemand(tombstones.last_seq, "main_only", { type: "plain" })).results.map((row) => row.id)).toEqual(["again.md"]);
    expect((await onDemand(tombstones.last_seq, "main_only", { type: { $ne: "leaf" }, path: "again.md" })).results.map((row) => row.id))
      .toEqual(["again.md"]);

    // A recreation that does not descend from the tombstone wins over it, and both revisions go out.
    await t.put([leaf("h:fork", "fork")]);
    await t.gc({ action: "scan" });
    vi.setSystemTime(start + 16 * DAY);
    const before = (await onDemand(0)).last_seq;
    expect((await t.gc({ action: "collect" })).collected?.count).toBe(1);
    await t.put([{ ...leaf("h:fork", "fork"), _rev: "1-b" }]);
    const fork = (await onDemand(before, "all_docs")).results.find((row) => row.id === "h:fork")!;
    expect(fork.deleted ?? false).toBe(false);
    expect(fork.changes.map((change) => change.rev[0]).sort()).toEqual(["1", "2"]);

    // Compaction keeps the deleted ancestor as a stub, so the chunks still reach a client that syncs later.
    expect((await t.request("/_compact", {})).status).toBeLessThan(300);
    expect((await onDemand(0)).results.filter((row) => row.id.startsWith("h:")).map((row) => row.id).sort())
      .toEqual(["h:again", "h:big", "h:fork"]);
  });

  it("keeps a collected chunk's body and restores the chunk when a file pointing at it arrives", async () => {
    vi.useFakeTimers({ toFake: ["Date"] });
    const start = new Date("2026-10-25T00:00:00Z").getTime();
    vi.setSystemTime(start);
    const t = setup(); await t.create();
    t.bindings.chunkObjectRetentionMs = 30 * DAY;
    const warn = vi.spyOn(console, "warn").mockImplementation(() => {});
    const bytesOf = (doc: unknown) => new TextEncoder().encode(JSON.stringify(doc)).length;
    const other = "い".repeat(400);
    await t.put([
      leaf("h:small", "small"), leaf("h:big", large), leaf("h:unused", other), leaf("h:inline", "inline"), leaf("h:late", "late"),
    ]);
    expect(t.objects.size).toBe(2);
    await t.gc({ action: "scan" });
    const collectedAt = start + 8 * DAY;
    vi.setSystemTime(collectedAt);
    const collected = await t.gc({ action: "collect" });
    expect(collected.collected?.count).toBe(5);
    expect((await t.request("/h:small")).status).toBe(404);
    // Deleted for clients, but compaction and maintenance leave the bodies alone,
    // still recognisable as chunks (a later migration to R2 goes by that).
    await t.tick();
    expect(t.objects.size).toBe(2);
    const keptMetadata = () => t.database.prepare("SELECT type FROM rev_metadata WHERE id = 'h:unused' AND rev = '1-a'").all();
    expect(keptMetadata()).toEqual([{ type: "leaf" }]);
    expect(collected.status).toMatchObject({
      restoreMs: 30 * DAY,
      restorable: { count: 5, r2Bytes: bytesOf(leaf("h:big", large)) + bytesOf(leaf("h:unused", other)), oldestCollectedAt: collectedAt },
      missing: { files: 0, chunks: 0, examples: [] },
    });
    const tombstone = (id: string) =>
      (t.database.prepare("SELECT winning_rev AS rev FROM docs WHERE id = ? AND deleted = 1").get(id) as { rev: string }).rev.slice(2);

    // A client that never saw the tombstones reuses its local chunks: only the file arrives.
    vi.setSystemTime(collectedAt + DAY);
    const smallTombstone = tombstone("h:small");
    const since = (await (await t.request("/_changes")).json() as { last_seq: number }).last_seq;
    await t.put([
      note("back.md", ["h:small", "h:big"]),
      // A chunk the file carries inline is not needed as a document.
      note("eden.md", ["h:inline"], { eden: { "h:inline": { data: "inline", epoch: 1 } } }),
    ]);
    expect(warn).not.toHaveBeenCalled();
    // An ordinary new revision over the tombstone, with a hash of its own: PouchDB cannot
    // walk a history in which one hash appears twice.
    const small = await (await t.request("/h:small?revs=true")).json() as { _rev: string };
    const smallHash = small._rev.slice(2);
    expect(small).toEqual({
      ...leaf("h:small", "small"), _rev: `3-${smallHash}`, _revisions: { start: 3, ids: [smallHash, smallTombstone, "a"] },
    });
    expect(smallHash).not.toBe("a");
    const big = await (await t.request("/h:big")).json() as { _rev: string };
    expect(big).toEqual({ ...leaf("h:big", large), _rev: expect.stringMatching(/^3-/) });
    expect((await t.request("/h:inline")).status).toBe(404);
    expect(await (await t.request("/internal/op", { op: "readNote", path: "back.md" })).json()).toEqual({ content: "small" + large });
    // Clients holding the tombstones receive the restored chunks, on-demand ones included.
    const delivered = await (await t.request("/_changes", { since, selector: { type: { $ne: "leaf" } } })).json() as {
      results: Array<{ id: string; deleted?: boolean }>;
    };
    expect(delivered.results.map((row) => [row.id, row.deleted ?? false]))
      .toEqual([["h:big", false], ["h:small", false], ["back.md", false], ["eden.md", false]]);
    expect((await t.status()).restorable.count).toBe(3);
    // A client holding the tombstone that writes the chunk again arrives at a revision of
    // its own (PouchDB hashes the parent revision in). Both stay, with the same content.
    await t.put([{ ...leaf("h:small", "small"), _rev: "3-c", _revisions: { start: 3, ids: ["c", smallTombstone, "a"] } }]);
    expect(await (await t.request("/internal/op", { op: "readNote", path: "back.md" })).json()).toEqual({ content: "small" + large });
    // A chunk a client creates again itself has nothing left to keep.
    await t.put([{ ...leaf("h:inline", "inline"), _rev: "3-c", _revisions: { start: 3, ids: ["c", tombstone("h:inline"), "a"] } }]);
    expect((await t.status()).restorable.count).toBe(2);
    expect((await t.status()).missing.files).toBe(0);

    // Past `restoreMs` the remaining bodies go. Their R2 retention counted from the collection,
    // so the object is deleted now; the one the restored chunk replaced starts its retention here.
    vi.setSystemTime(collectedAt + 30 * DAY);
    await t.gc({ action: "collect" });
    expect((await t.status()).restorable).toEqual({ count: 0, sqliteBytes: 0, r2Bytes: 0, oldestCollectedAt: null });
    expect(keptMetadata()).toEqual([]);
    await t.tick();
    expect(t.objects.size).toBe(2);
    expect([...t.objects.values()].some((body) => body.includes(other))).toBe(false);
    expect(await (await t.request("/h:big")).json()).toEqual(big);

    // Too late for this one: the write is accepted, reported, and shows up in the status.
    await t.put([note("late.md", ["h:late"])]);
    expect(warn).toHaveBeenCalledWith("LiveSync document points at deleted chunks", { id: "late.md", chunks: 1 });
    expect((await t.request("/h:late")).status).toBe(404);
    expect((await t.status()).missing).toEqual({ files: 1, chunks: 1, examples: ["late.md"] });
    // The automatic run reports it too.
    t.bindings.chunkGc = { every: DAY };
    vi.setSystemTime(collectedAt + 32 * DAY);
    await t.tick();
    expect(warn).toHaveBeenCalledWith("LiveSync files point at missing chunks", { files: 1, chunks: 1, examples: ["late.md"] });
    warn.mockRestore();
  });

  it("restores at collection time a chunk a live file was left pointing at", async () => {
    vi.useFakeTimers({ toFake: ["Date"] });
    const start = new Date("2026-10-25T00:00:00Z").getTime();
    vi.setSystemTime(start);
    const t = setup(); await t.create();
    const warn = vi.spyOn(console, "warn").mockImplementation(() => {});
    await t.put([leaf("h:net", "net")]);
    await t.gc({ action: "scan" });
    vi.setSystemTime(start + 8 * DAY);
    await t.gc({ action: "collect" });
    // Model a file whose write could not restore the chunk (it finds nothing kept).
    const kept = t.database.prepare("SELECT * FROM collected_chunks WHERE id = 'h:net'").get() as Record<string, string | number>;
    t.database.exec("DELETE FROM collected_chunks");
    await t.put([note("net.md", ["h:net"])]);
    expect(warn).toHaveBeenCalledWith("LiveSync document points at deleted chunks", { id: "net.md", chunks: 1 });
    t.database.prepare("INSERT INTO collected_chunks (id, rev, collected_at) VALUES (?, ?, ?)")
      .run(kept.id!, kept.rev!, kept.collected_at!);
    expect((await t.status()).missing).toEqual({ files: 1, chunks: 1, examples: ["net.md"] });

    // Even a run that finds the body past `restoreMs` restores it before letting it go.
    vi.setSystemTime(start + 9 * DAY);
    const next = await t.gc({ action: "collect", restoreMs: 0 });
    expect(next.status.missing.files).toBe(0);
    expect(next.status.restorable.count).toBe(0);
    expect(await (await t.request("/internal/op", { op: "readNote", path: "net.md" })).json()).toEqual({ content: "net" });
    warn.mockRestore();
  });

  it("restores over whichever deletion wins, and only the chunks a file reads as documents", async () => {
    vi.useFakeTimers({ toFake: ["Date"] });
    const start = new Date("2026-10-25T00:00:00Z").getTime();
    vi.setSystemTime(start);
    const t = setup(); await t.create();
    const warn = vi.spyOn(console, "warn").mockImplementation(() => {});
    const winner = (id: string) =>
      (t.database.prepare("SELECT winning_rev AS rev, deleted FROM docs WHERE id = ?").get(id) as { rev: string; deleted: number });
    // Collected once with a longer history, then created again as a root of its own
    // (an encrypting client's copy of a chunk has its own revision) and collected again.
    await t.put([
      { ...leaf("h:fork", "fork"), _rev: "2-a", _revisions: { start: 2, ids: ["a", "z"] } },
      leaf("h:hollow", "hollow"), leaf("h:trashed", "trashed"),
    ]);
    await t.gc({ action: "scan" });
    vi.setSystemTime(start + 8 * DAY);
    expect((await t.gc({ action: "collect" })).collected?.count).toBe(3);
    await t.put([{ ...leaf("h:fork", "fork again"), _rev: "1-b" }]);
    await t.gc({ action: "scan" });
    vi.setSystemTime(start + 16 * DAY);
    expect((await t.gc({ action: "collect" })).collected?.count).toBe(1);
    // The first deletion (generation 3) outranks the one just written (generation 2).
    expect(winner("h:fork")).toMatchObject({ rev: expect.stringMatching(/^3-/), deleted: 1 });
    expect((await t.status()).restorable.count).toBe(3);

    await t.put([
      note("fork.md", ["h:fork"]),
      // An `eden` entry without content does not stand in for the chunk.
      note("hollow.md", ["h:hollow"], { eden: { "h:hollow": {} } }),
      // A file LiveSync deleted logically reads as nothing and needs no chunks.
      note("trashed.md", ["h:trashed"], { deleted: true }),
    ]);
    expect(warn).not.toHaveBeenCalled();
    expect(winner("h:fork")).toMatchObject({ rev: expect.stringMatching(/^4-/), deleted: 0 });
    expect(await (await t.request("/internal/op", { op: "readNote", path: "fork.md" })).json()).toEqual({ content: "fork again" });
    expect(await (await t.request("/internal/op", { op: "readNote", path: "hollow.md" })).json()).toEqual({ content: "hollow" });
    expect((await t.request("/h:trashed")).status).toBe(404);
    const status = await t.status();
    expect(status.restorable.count).toBe(1);
    expect(status.missing.files).toBe(0);
    warn.mockRestore();
  });

  it("fails the write when a kept body cannot be read, and gives up only when the body is gone", async () => {
    vi.useFakeTimers({ toFake: ["Date"] });
    const start = new Date("2026-10-25T00:00:00Z").getTime();
    vi.setSystemTime(start);
    const t = setup(); await t.create();
    const warn = vi.spyOn(console, "warn").mockImplementation(() => {});
    const other = "い".repeat(400);
    await t.put([leaf("h:big", large), leaf("h:lost", other)]);
    await t.gc({ action: "scan" });
    vi.setSystemTime(start + 8 * DAY);
    expect((await t.gc({ action: "collect" })).collected?.count).toBe(2);

    // R2 fails once, whatever the error looks like: the file is not stored, so the client sends it again.
    const bucket = t.bindings.chunkBucket as unknown as { get: ReturnType<typeof vi.fn> };
    bucket.get.mockRejectedValueOnce(new SyntaxError("R2 hiccup"));
    const failed = await t.put([note("big.md", ["h:big"])]);
    expect(failed.status).toBe(500);
    expect((await t.request("/big.md")).status).toBe(404);
    expect((await t.put([note("big.md", ["h:big"])])).status).toBeLessThan(300);
    expect(await (await t.request("/internal/op", { op: "readNote", path: "big.md" })).json()).toEqual({ content: large });
    expect(warn.mock.calls.map((call) => call[0])).toEqual(["LiveSync DB request failed"]);

    // The object itself is gone (a database restored to an earlier point): nothing to wait for.
    for (const [key, body] of t.objects) if (body.includes(other)) t.objects.delete(key);
    expect((await t.put([note("lost.md", ["h:lost"])])).status).toBeLessThan(300);
    expect(warn).toHaveBeenCalledWith("LiveSync could not read a collected chunk", { id: "h:lost", message: "Stored chunk body is missing from R2" });
    expect(warn).toHaveBeenCalledWith("LiveSync document points at deleted chunks", { id: "lost.md", chunks: 1 });
    expect((await t.status()).missing).toEqual({ files: 1, chunks: 1, examples: ["lost.md"] });
    // A collection tries each missing chunk once, however many files point at it.
    await t.put([note("lost-too.md", ["h:lost"])]);
    bucket.get.mockClear();
    vi.setSystemTime(start + 9 * DAY);
    expect((await t.gc({ action: "collect" })).status.missing).toMatchObject({ files: 2, chunks: 1 });
    expect(bucket.get).toHaveBeenCalledTimes(1);
    warn.mockRestore();
  });

  it("reports orphans, waits out the grace period, then deletes them and frees their R2 bodies", async () => {
    vi.useFakeTimers({ toFake: ["Date"] });
    const start = new Date("2026-10-25T00:00:00Z").getTime();
    vi.setSystemTime(start);
    const t = setup(); await t.create();
    await t.put([
      leaf("h:a", "aaa"), leaf("h:b", large), leaf("h:c", "ccc"), leaf("h:d", large), leaf("h:e", "eee"),
      note("one.md", ["h:a", "h:b"]),
      note("held.md", ["h:e"], { deleted: true }),
    ]);
    expect(t.objects.size).toBe(2);
    const bytesOf = (doc: unknown) => new TextEncoder().encode(JSON.stringify(doc)).length;

    const initial = await t.status();
    expect(initial.orphans).toEqual({ count: 2, sqliteBytes: bytesOf(leaf("h:c", "ccc")) + bytesOf({ type: "leaf" }), r2Bytes: bytesOf(leaf("h:d", large)) });
    expect(initial.marked).toEqual({ count: 0, oldestMarkedAt: null });
    expect(initial.due.count).toBe(0);
    expect(initial.lastScanAt).toBeNull();

    const scanned = await t.gc({ action: "scan" });
    expect(scanned.status.marked).toEqual({ count: 2, oldestMarkedAt: start });
    expect(scanned.status.lastScanAt).toBe(start);

    // Still inside the grace period: nothing goes.
    const early = await t.gc({ action: "collect" });
    expect(early.collected).toEqual({ count: 0, sqliteBytes: 0, r2Bytes: 0, files: 0 });
    expect((await t.request("/h:c")).status).toBe(200);

    // A chunk that becomes referenced during the grace period is unmarked.
    vi.setSystemTime(start + DAY);
    await t.put([note("two.md", ["h:c"])]);
    // A chunk first seen late starts its own grace period.
    vi.setSystemTime(start + 7.5 * DAY);
    await t.put([leaf("h:late", "late")]);
    expect((await t.gc({ action: "scan" })).status.marked.count).toBe(2);

    vi.setSystemTime(start + 8 * DAY);
    // `restoreMs: 0` keeps nothing for restoring, so the bodies go with the collection.
    const collected = await t.gc({ action: "collect", restoreMs: 0 });
    expect(collected.collected).toEqual({ count: 1, sqliteBytes: bytesOf({ type: "leaf" }), r2Bytes: bytesOf(leaf("h:d", large)), files: 0 });
    expect(collected.remaining).toBe(0);
    expect(collected.status.orphans.count).toBe(1);
    expect(collected.status.lastCollect).toEqual(collected.collected);
    expect((await t.request("/h:d")).status).toBe(404);
    expect((await t.request("/h:c")).status).toBe(200);
    expect((await t.request("/h:e")).status).toBe(200);
    const changes = await (await t.request("/_changes")).json() as { results: Array<{ id: string; deleted?: boolean }> };
    expect(changes.results.filter(c => c.deleted).map(c => c.id)).toEqual(["h:d"]);
    // Filtered _changes (`{ type: { $ne: "leaf" } }`) skips live chunks, while still delivering
    // bare GC chunk tombstones so `readChunksOnline` clients evict stale local chunks and re-upload
    // if the same content is later re-added.
    const filtered = await (await t.request("/_changes?style=all_docs", { selector: { type: { $ne: "leaf" } } })).json() as {
      results: Array<{ id: string; deleted?: boolean }>;
    };
    expect(filtered.results.map(c => c.id)).toEqual(["one.md", "held.md", "two.md", "h:d"]);
    expect(filtered.results.find(c => c.id === "h:d")?.deleted).toBe(true);
    expect(await (await t.request("/internal/op", { op: "readNote", path: "one.md" })).json()).toEqual({ content: "aaa" + large });

    // Compaction unreferenced the object; maintenance deletes it.
    await t.tick();
    expect(t.objects.size).toBe(1);
    expect((await t.status()).marked.count).toBe(1);

    vi.setSystemTime(start + 15 * DAY);
    expect((await t.gc({ action: "collect" })).collected?.count).toBe(1);
    expect((await t.request("/h:late")).status).toBe(404);

    // The deleted file is still restorable, and still holds h:e, until its own grace period ends.
    const held = (await t.status()).deletedFiles;
    expect(held).toMatchObject({ count: 1, heldChunks: { count: 1 }, marked: { count: 1, oldestMarkedAt: start }, due: { files: 0 } });
    expect((await t.request("/held.md")).status).toBe(200);
    vi.setSystemTime(start + 31 * DAY);
    const purged = await t.gc({ action: "collect" });
    expect(purged.collected).toEqual({ count: 1, sqliteBytes: bytesOf(leaf("h:e", "eee")), r2Bytes: 0, files: 1 });
    expect((await t.request("/held.md")).status).toBe(404);
    expect((await t.request("/h:e")).status).toBe(404);
    expect((await t.status()).deletedFiles).toMatchObject({ count: 0, heldChunks: { count: 0 } });
    expect(t.database.prepare("SELECT COUNT(*) AS n FROM deleted_file_gc").get()).toEqual({ n: 0 });
  });

  it("keeps a chunk while any deleted file holding it is still inside the grace period", async () => {
    vi.useFakeTimers({ toFake: ["Date"] });
    const start = Date.now();
    const t = setup(); await t.create();
    await t.put([leaf("h:shared", "s"), note("old.md", ["h:shared"], { deleted: true })]);
    await t.gc({ action: "scan" });
    vi.setSystemTime(start + 20 * DAY);
    await t.put([note("recent.md", ["h:shared"], { deleted: true })]);
    await t.gc({ action: "scan" });
    vi.setSystemTime(start + 31 * DAY);
    const first = await t.gc({ action: "collect" });
    expect(first.collected).toMatchObject({ files: 1, count: 0 });
    expect((await t.request("/old.md")).status).toBe(404);
    expect((await t.request("/h:shared")).status).toBe(200);
    vi.setSystemTime(start + 51 * DAY);
    expect((await t.gc({ action: "collect" })).collected).toMatchObject({ files: 1, count: 1 });
    expect((await t.request("/h:shared")).status).toBe(404);
  });

  it("runs from the alarm on the host's interval when the binding turns it on", async () => {
    vi.useFakeTimers({ toFake: ["Date"] });
    const start = Date.now();
    const t = setup(); await t.create();
    t.bindings.chunkGc = { every: DAY };
    // Indexing and full-text passes share the alarm and re-arm it for sooner;
    // fire every alarm before `until` (moving the clock to it) so only the GC's own is left.
    const settle = async (until: number) => {
      do {
        vi.setSystemTime(Math.max(Date.now(), t.alarmAt() ?? 0));
        await t.tick();
      } while (t.alarmAt() !== null && t.alarmAt()! <= until);
    };
    await t.put([leaf("h:x", "x"), leaf("h:y", "y")]);
    await settle(start + DAY - 1);
    const first = await t.status();
    expect(first.marked.count).toBe(2);
    // The interval counts from the run that recorded them (the put's own indexing alarm ran first).
    expect(t.alarmAt()).toBe(first.lastScanAt! + DAY);
    // Not due yet: nothing collected, the alarm stays on the interval.
    expect((await t.request("/h:y")).status).toBe(200);
    vi.setSystemTime(start + 8 * DAY);
    await settle(start + 9 * DAY - 1);
    expect((await t.request("/h:y")).status).toBe(404);
    const second = await t.status();
    expect(second.lastCollect).toMatchObject({ count: 2, files: 0 });
    expect(t.alarmAt()).toBe(second.lastCollectAt! + DAY);
  });

  it("keeps chunks that only a conflicting revision of a file still references", async () => {
    vi.useFakeTimers({ toFake: ["Date"] });
    const start = Date.now();
    const t = setup(); await t.create();
    // one.md has two live heads: the winner points at h:w, the losing conflict at h:l.
    await t.put([
      leaf("h:w", "w"), leaf("h:l", "l"), leaf("h:gone", "g"),
      { _id: "one.md", _rev: "1-a", path: "one.md", type: "plain", children: ["h:w"] },
      { _id: "one.md", _rev: "1-b", path: "one.md", type: "plain", children: ["h:l"] },
    ]);
    const status = await t.status();
    expect(status.orphans.count).toBe(1);
    await t.gc({ action: "scan" });
    vi.setSystemTime(start + 8 * DAY);
    expect((await t.gc({ action: "collect" })).collected).toMatchObject({ count: 1 });
    expect((await t.request("/h:gone")).status).toBe(404);
    expect((await t.request("/h:w")).status).toBe(200);
    expect((await t.request("/h:l")).status).toBe(200);
    // Resolving the conflict by deleting the losing head frees its chunk after the usual wait.
    await t.request("/one.md?rev=1-b", undefined, "DELETE");
    expect((await t.gc({ action: "scan" })).status.orphans.count).toBe(1);
    vi.setSystemTime(start + 16 * DAY);
    expect((await t.gc({ action: "collect" })).collected).toMatchObject({ count: 1 });
    expect((await t.request("/h:l")).status).toBe(404);
    expect((await t.request("/h:w")).status).toBe(200);
  });

  it("resumes cleanly after a collection fails part-way", async () => {
    vi.useFakeTimers({ toFake: ["Date"] });
    const start = Date.now();
    const t = setup(); await t.create();
    await t.put(Array.from({ length: 4 }, (_, i) => leaf(`h:${i}`, `${i}`)));
    await t.gc({ action: "scan" });
    vi.setSystemTime(start + 8 * DAY);
    // The scan commits first, then the third tombstone's transaction blows up:
    // two chunks are gone, two are not, and nothing was recorded as collected.
    const real = t.storage.transactionSync.bind(t.storage);
    let writes = 0;
    const spy = vi.spyOn(t.storage, "transactionSync").mockImplementation(<T,>(fn: () => T): T => {
      if (++writes === 4) throw new Error("storage hiccup");
      return real(fn);
    });
    expect((await t.request("/internal/chunk-gc", { action: "collect" })).status).toBe(500);
    spy.mockRestore();
    const deleted = async () => (await Promise.all([0, 1, 2, 3].map(i => t.request(`/h:${i}`)))).filter(r => r.status === 404).length;
    expect(await deleted()).toBe(2);
    const after = await t.status();
    expect(after.orphans.count).toBe(2);
    expect(after.due.count).toBe(2);
    expect(after.lastCollectAt).toBeNull();
    // The next run picks up exactly what is left.
    expect((await t.gc({ action: "collect" })).collected).toMatchObject({ count: 2 });
    expect(await deleted()).toBe(4);
    expect((await t.status()).orphans.count).toBe(0);
  });

  it("collects in bounded batches and refuses unknown actions", async () => {
    vi.useFakeTimers({ toFake: ["Date"] });
    const start = Date.now();
    const t = setup(); await t.create();
    await t.put(Array.from({ length: 5 }, (_, i) => leaf(`h:${i}`, `${i}`)));
    await t.gc({ action: "scan" });
    vi.setSystemTime(start + 8 * DAY);
    const first = await t.gc({ action: "collect", limit: 2 });
    expect(first.collected?.count).toBe(2);
    expect(first.remaining).toBe(3);
    const second = await t.gc({ action: "collect", limit: 10 });
    expect(second.collected?.count).toBe(3);
    expect(second.status.orphans.count).toBe(0);
    expect((await t.request("/internal/chunk-gc", { action: "purge" })).status).toBe(400);
    expect((await t.gc({ action: "collect", graceMs: 0 })).collected?.count).toBe(0);
  });
});
