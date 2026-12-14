// Real official LiveSync CLI/shared core ↔ real local Workers/R2/DO.
// This suite does not start Obsidian or claim renderer/plugin integration.
import assert from 'node:assert/strict';
import { mkdtemp, mkdir, readFile, writeFile, rm, open, unlink, readdir, access } from 'node:fs/promises';
import { createRequire } from 'node:module';
import { tmpdir } from 'node:os';
import { resolve, join } from 'node:path';
import { createHash } from 'node:crypto';
import { execFile } from 'node:child_process';
import { promisify } from 'node:util';
import { checkFastFetch } from './fast-fetch.mjs';
import { prepareCli, resolveCliSpec } from './prepare-cli.mjs';
import { startBackend } from './backend.mjs';
const exec = promisify(execFile);
const cliSpec = resolveCliSpec();
const evidence = cliSpec.evidence;
await mkdir(evidence, { recursive: true });
const lockPath = join(evidence, 'running.lock');
const lock = await open(lockPath, 'wx').catch((error) => {
  if (error.code === 'EEXIST')
    throw new Error(
      `E2E lock exists: ${lockPath}. Check for an active equivalent run; remove this file only after confirming the previous run stopped.`,
    );
  throw error;
});
await lock.writeFile(String(process.pid));
const result = {
  status: 'running',
  actualObsidian: false,
  realOfficialLiveSyncCli: true,
  overallObsidianE2EComplete: false,
  unfinishedAcceptance: [
    'Actual Obsidian is covered separately by test:e2e:obsidian',
  ],
  cases: [],
  commands: [],
  startedAt: new Date().toISOString(),
};
let backend, directory, cli;
const redacted = (text) =>
  backend
    ? String(text).replaceAll(backend.password, '[redacted]').replaceAll(backend.secret, '[redacted]')
    : String(text);
async function invoke(args, options = {}) {
  const command = [process.execPath, cli.executable, ...args];
  const started = Date.now();
  try {
    const output = await exec(command[0], command.slice(1), {
      cwd: cli.source,
      timeout: 45_000,
      maxBuffer: 4 * 1024 * 1024,
      ...options,
    });
    result.commands.push({ args, status: 'passed', durationMs: Date.now() - started });
    return output.stdout;
  } catch (error) {
    result.commands.push({ args, status: 'failed', exitCode: error.code, durationMs: Date.now() - started });
    throw new Error(redacted(`CLI command ${args.at(-1)} failed: ${error.message}\n${error.stdout}\n${error.stderr}`));
  }
}
async function client(name, vaultId) {
  const db = join(directory, name, 'db'),
    settings = join(directory, name, 'settings.json');
  await mkdir(db, { recursive: true });
  await invoke(['init-settings', '--force', settings]);
  const data = JSON.parse(await readFile(settings, 'utf8'));
  Object.assign(data, {
    couchDB_URI: `${backend.origin}/livesync`,
    couchDB_USER: vaultId,
    couchDB_PASSWORD: backend.password,
    couchDB_DBNAME: `vault-${vaultId}`,
    remoteType: '',
    isConfigured: true,
    encrypt: false,
    liveSync: false,
    syncOnStart: false,
    syncOnSave: false,
    usePluginSync: false,
    useEden: false,
    customChunkSize: 0,
    sendChunksBulk: false,
    readChunksOnline: true,
    enableCompression: false,
  });
  await writeFile(settings, JSON.stringify(data));
  return { db, settings, run: (...args) => invoke([db, '--settings', settings, ...args]) };
}
async function fixture(client, path, bytes) {
  const source = join(directory, `source-${result.commands.length}`);
  await writeFile(source, bytes);
  await client.run('push', source, path);
}
async function expectFile(client, path, bytes) {
  const destination = join(directory, `received-${result.commands.length}`);
  await client.run('pull', path, destination);
  const received = await readFile(destination);
  assert.equal(
    createHash('sha256').update(received).digest('hex'),
    createHash('sha256').update(bytes).digest('hex'),
    `exact file bytes: ${path}`,
  );
}
async function expectMissing(client, path) {
  const listing = await client.run('ls', path);
  assert.equal(
    listing.split('\n').some((line) => line.startsWith(`${path}\t`)),
    false,
    `deleted or isolated path: ${path}`,
  );
}
async function sync(...clients) {
  for (const client of clients) await client.run('sync');
}
function mulberry32(seed) {
  let state = seed >>> 0;
  return () => {
    state = (state + 0x6d2b79f5) >>> 0;
    let t = Math.imul(state ^ (state >>> 15), 1 | state);
    t = (t + Math.imul(t ^ (t >>> 7), 61 | t)) ^ t;
    return ((t ^ (t >>> 14)) >>> 0) / 4294967296;
  };
}
async function inspectLocalPouch(cliInfo, dbRoot) {
  const entries = await readdir(dbRoot, { withFileTypes: true });
  const candidates = [];
  for (const entry of entries) {
    if (!entry.isDirectory() || entry.name.startsWith('.') || entry.name.includes('-mrview-')) continue;
    const candidate = join(dbRoot, entry.name);
    const hasCurrent = await access(join(candidate, 'CURRENT')).then(() => true, () => false);
    if (hasCurrent) candidates.push(candidate);
  }
  assert.equal(
    candidates.length,
    1,
    `Expected exactly one primary LevelDB directory under ${dbRoot}, found: ${candidates.join(', ')}`,
  );
  const req = createRequire(join(cliInfo.source, 'src/apps/cli/package.json'));
  const PouchDB = req('pouchdb-core').plugin(req('pouchdb-adapter-leveldb'));
  const db = new PouchDB(candidates[0]);
  try {
    return await db.allDocs({ include_docs: true, conflicts: true });
  } finally {
    await db.close();
  }
}
async function step(name, operation) {
  await operation();
  result.cases.push({ name, status: 'passed' });
  console.log(`PASS ${name}`);
}
try {
  cli = await prepareCli(cliSpec);
  result.officialCli = cli.receipt;
  if (cli.expectedSharedCore) {
    assert.equal(cli.receipt.sharedCore, cli.expectedSharedCore);
  } else {
    assert.ok(cli.receipt.sharedCore, 'Expected @vrtmrz/livesync-commonlib version in build receipt');
  }
  directory = await mkdtemp(join(tmpdir(), 'livesync-cli-workers-e2e-'));
  backend = await startBackend();
  await step('Fast Fetch receives concurrent writes and resumes from its durable checkpoint',
    () => checkFastFetch(backend, cli, directory));
  for (const id of ['a', 'b']) assert.equal((await backend.request(id, '', { method: 'PUT' })).status, 200);
  const a = await client('writer', 'a'),
    reader = await client('reader', 'a'),
    foreign = await client('foreign', 'b');
  const note = Buffer.from('# 東京 API 😀\n![原本](assets/original.pdf)\n日本語 English\n');
  const original = Buffer.from(Array.from({ length: 160_003 }, (_, i) => i % 256));
  const updated = Buffer.from(Array.from({ length: 180_011 }, (_, i) => (i * 7) % 256));
  await step('note and multi-chunk binary create → official core → Workers → independent CLI client', async () => {
    await fixture(a, '日本語.md', note);
    await fixture(a, 'assets/original.pdf', original);
    await fixture(a, 'assets/retained.png', updated);
    await sync(a, reader);
    await expectFile(reader, '日本語.md', note);
    await expectFile(reader, 'assets/original.pdf', original);
    await expectFile(reader, 'assets/retained.png', updated);
    const info = await reader.run('info', 'assets/original.pdf');
    result.binaryInfo = JSON.parse(info);
    assert.ok(result.binaryInfo.chunks > 1, 'Official splitter must produce multiple actual chunks');
  });
  await step('same paths isolated across two immutable vaults', async () => {
    await fixture(foreign, '日本語.md', Buffer.from('foreign'));
    await sync(foreign, reader);
    await expectFile(foreign, '日本語.md', Buffer.from('foreign'));
    await expectFile(reader, '日本語.md', note);
    await expectMissing(foreign, 'assets/original.pdf');
  });
  await step('note and binary updates retain exact bytes and original attachment link', async () => {
    await fixture(a, '日本語.md', Buffer.concat([note, Buffer.from('updated\n')]));
    await fixture(a, 'assets/original.pdf', updated);
    await sync(a, reader);
    await expectFile(reader, '日本語.md', Buffer.concat([note, Buffer.from('updated\n')]));
    await expectFile(reader, 'assets/original.pdf', updated);
  });
  await step('offline local write survives reconnect after Workers restart', async () => {
    await backend.pause();
    await fixture(a, 'reconnect.md', Buffer.from('offline 😀'));
    let failed = false;
    try {
      await a.run('sync');
    } catch {
      failed = true;
    }
    result.offlineSyncExitNonzero = failed;
    assert.ok(failed, 'Offline sync must fail before reconnect');
    await backend.resume();
    await sync(a, reader);
    await expectFile(reader, 'reconnect.md', Buffer.from('offline 😀'));
  });
  await step('separate CLI processes reuse persisted revision and replication checkpoints', async () => {
    // Every CLI invocation is a new Node process over the same PouchDB root.
    await fixture(a, 'reconnect.md', Buffer.from('after process restart'));
    await sync(a, reader);
    await expectFile(reader, 'reconnect.md', Buffer.from('after process restart'));
  });
  await step('note and binary deletes propagate tombstones', async () => {
    await a.run('rm', '日本語.md');
    await a.run('rm', 'assets/original.pdf');
    await sync(a, reader);
    await expectMissing(reader, '日本語.md');
    await expectMissing(reader, 'assets/original.pdf');
    const changes = await (await backend.request('a', '/_changes?include_docs=true')).json();
    result.tombstones = changes.results
      .filter((row) => row.doc?.deleted || row.deleted)
      .map((row) => ({
        id: row.id,
        couchDeleted: row.deleted === true,
        liveSyncDeleted: row.doc?.deleted === true,
        path: row.doc?.path,
      }));
    assert.ok(changes.results.some((row) => (row.deleted || row.doc?.deleted) && row.doc?.path === '日本語.md'));
    assert.ok(
      changes.results.some((row) => (row.deleted || row.doc?.deleted) && row.doc?.path === 'assets/original.pdf'),
    );
  });
  await step('chunk collection after deletes spares live files and a re-added file re-uploads its chunks', async () => {
    // The reader does not sync while the server collects; grace periods are shortened to zero for the test.
    const scanned = await backend.chunkGc('a', { action: 'scan' });
    assert.ok(scanned.status.deletedFiles.count >= 2, 'Deleted note and binary must be recorded as deleted files');
    const collected = await backend.chunkGc('a', { action: 'collect', graceMs: 0, deletedFilesGraceMs: 0 });
    assert.ok(collected.collected.files >= 2, 'Deleted files must be tombstoned');
    assert.ok(collected.collected.count > 0, 'Their chunks must be collected');
    assert.equal(collected.remaining, 0);
    result.chunkGc = collected.collected;
    await sync(a);
    await expectFile(a, 'assets/retained.png', updated);
    assert.equal((await backend.request('a', '/assets%2Fretained.png')).status, 200);
    // Re-adding the deleted binary reuses chunk hashes the server just collected; the official core must re-upload them.
    await fixture(a, 'assets/original.pdf', original);
    await sync(a);
    assert.equal((await backend.request('a', '/assets%2Foriginal.pdf')).status, 200);
    // The client that missed the collection converges.
    await sync(reader);
    await expectFile(reader, 'assets/retained.png', updated);
    await expectFile(reader, 'assets/original.pdf', original);
    await expectMissing(reader, '日本語.md');
  });
  await step('SQLite/R2 persistence after compaction and backend restart reaches a fresh official CLI client', async () => {
    await backend.compact('a');
    await backend.restart();
    const fresh = await client('fresh-after-recovery', 'a');
    await sync(fresh);
    await expectFile(fresh, 'assets/retained.png', updated);
    await expectFile(fresh, 'assets/original.pdf', original);
    await expectFile(fresh, 'reconnect.md', Buffer.from('after process restart'));
    await expectMissing(fresh, '日本語.md');
    await sync(foreign);
    await expectFile(foreign, '日本語.md', Buffer.from('foreign'));
  });
  await step('long-idle readChunksOnline client catches up without conflicts after randomized edits, chunk GC, and compaction', async () => {
    assert.equal((await backend.request('catchup', '', { method: 'PUT' })).status, 200);
    const catchupWriter = await client('catchup-writer', 'catchup');
    const catchupReader = await client('catchup-reader', 'catchup');
    const rand = mulberry32(20261212);
    const paths = [
      'notes/daily-0.md',
      'notes/daily-1.md',
      'journal/日記-2.md',
      'notes/draft-3.md',
      'notes/ref-4.md',
      'assets/blob-5.bin',
      'notes/todo-6.md',
      'journal/メモ-7.md',
    ];
    const sharedSection = '共通セクション\n' + 'あいうえお'.repeat(80) + '\n';
    const makeContent = (path, tag) => {
      if (path.endsWith('.bin')) {
        const seed = Math.floor(rand() * 251) + 1;
        return Buffer.from(Array.from({ length: 130_007 }, (_, i) => (i * seed + tag.length) % 256));
      }
      const blocks = [
        `# ${path} (${tag})\n`,
        rand() < 0.5 ? sharedSection : `unique-${tag}-${Math.floor(rand() * 1e6)}\n`,
        '本文: ' + '日本語テキスト'.repeat(20 + Math.floor(rand() * 40)) + '\n',
      ];
      return Buffer.from(blocks.join(''));
    };

    const expected = new Map();
    const everDeleted = new Set();
    const stats = { writes: 0, updates: 0, deletes: 0, recreates: 0, collectedChunks: 0 };

    // Phase 1: Initial baseline synced across both writer and reader.
    for (const path of ['notes/daily-0.md', 'journal/日記-2.md', 'notes/draft-3.md', 'assets/blob-5.bin']) {
      const bytes = makeContent(path, 'init');
      await fixture(catchupWriter, path, bytes);
      expected.set(path, bytes);
      stats.writes += 1;
    }
    await sync(catchupWriter, catchupReader);
    for (const [path, bytes] of expected) await expectFile(catchupReader, path, bytes);
    const initialBlob = expected.get('assets/blob-5.bin');
    const initialBlobDoc = await (await backend.request('catchup', '/assets%2Fblob-5.bin')).json();
    const initialBlobChunks = initialBlobDoc.children;
    assert.ok(Array.isArray(initialBlobChunks) && initialBlobChunks.length > 1, 'Expected multi-chunk initial binary');

    // Phase 2: Leave catchupReader offline while catchupWriter accumulates randomized edits across 3 GC/compact rounds.
    for (let round = 0; round < 3; round += 1) {
      for (let op = 0; op < 8; op += 1) {
        const path = paths[Math.floor(rand() * paths.length)];
        const isLive = expected.has(path);
        const roll = rand();
        if (!isLive || roll < 0.65) {
          const bytes = makeContent(path, `r${round}-op${op}`);
          await fixture(catchupWriter, path, bytes);
          expected.set(path, bytes);
          stats.writes += 1;
          if (isLive) stats.updates += 1;
          else if (everDeleted.has(path)) stats.recreates += 1;
        } else {
          await catchupWriter.run('rm', path);
          expected.delete(path);
          everDeleted.add(path);
          stats.deletes += 1;
        }
      }
      await sync(catchupWriter);
      await backend.chunkGc('catchup', { action: 'scan' });
      const collected = await backend.chunkGc('catchup', {
        action: 'collect',
        graceMs: 0,
        deletedFilesGraceMs: 0,
      });
      stats.collectedChunks += collected.collected.count;
      await backend.compact('catchup');
      // Pull GC tombstones back to the writer so recreating a previously collected chunk re-uploads it.
      await sync(catchupWriter);
    }

    assert.ok(stats.updates > 0, 'Expected randomized updates');
    assert.ok(stats.deletes > 0, 'Expected randomized deletes');
    assert.ok(stats.recreates > 0, 'Expected randomized recreates');
    assert.ok(stats.collectedChunks > 0, 'Expected GC to collect orphaned chunks');

    // Explicitly verify that deleting and GC-collecting the initial multi-chunk binary tombstones
    // its recorded chunk IDs on the server, and that re-adding the exact same bytes after pulling
    // those tombstones re-uploads every chunk so both catchupReader and a fresh client read it back.
    if (expected.has('assets/blob-5.bin')) {
      await catchupWriter.run('rm', 'assets/blob-5.bin');
      expected.delete('assets/blob-5.bin');
      await sync(catchupWriter);
    }
    await backend.chunkGc('catchup', { action: 'scan' });
    const blobCollect = await backend.chunkGc('catchup', {
      action: 'collect',
      graceMs: 0,
      deletedFilesGraceMs: 0,
    });
    stats.collectedChunks += blobCollect.collected.count;
    await backend.compact('catchup');
    const tombstonedBlobChunks = await (
      await backend.request('catchup', '/_all_docs', {
        method: 'POST',
        body: JSON.stringify({ keys: initialBlobChunks }),
      })
    ).json();
    for (const row of tombstonedBlobChunks.rows) {
      assert.equal(row.value?.deleted, true, `Expected GC tombstone on server for chunk ${row.key}`);
    }
    await sync(catchupWriter);
    await fixture(catchupWriter, 'assets/blob-5.bin', initialBlob);
    expected.set('assets/blob-5.bin', initialBlob);
    await sync(catchupWriter);
    const restoredBlobChunks = await (
      await backend.request('catchup', '/_all_docs', {
        method: 'POST',
        body: JSON.stringify({ keys: initialBlobChunks }),
      })
    ).json();
    for (const row of restoredBlobChunks.rows) {
      assert.equal(row.error, undefined, `Expected restored chunk ${row.key} on server`);
      assert.notEqual(row.value?.deleted, true, `Expected restored chunk ${row.key} not to be deleted`);
    }

    // Phase 3: Long-idle readChunksOnline reader catches up in one sync.
    await sync(catchupReader);

    // Verify every live file reconstructs exact bytes and every deleted path is missing.
    for (const path of paths) {
      const bytes = expected.get(path);
      if (bytes) await expectFile(catchupReader, path, bytes);
      else await expectMissing(catchupReader, path);
    }

    // Bidirectional sync after catch-up introduces zero conflicts on user notes or chunks,
    // and any chunk cached locally by readChunksOnline belongs only to currently live files.
    // (Independent CLI clients each seed `obsydian_livesync_version` on first boot, so skip that internal doc.)
    await sync(catchupReader, catchupWriter);
    const remoteAll = await (await backend.request('catchup', '/_all_docs?include_docs=true&conflicts=true')).json();
    const liveRemoteChunks = new Set();
    for (const row of remoteAll.rows) {
      if (row.id !== 'obsydian_livesync_version') {
        assert.deepEqual(row.doc?._conflicts ?? [], [], `No remote conflict on ${row.id}`);
      }
      if (row.doc && row.doc.deleted !== true && Array.isArray(row.doc.children)) {
        for (const chunkId of row.doc.children) liveRemoteChunks.add(chunkId);
      }
    }
    const localFinal = await inspectLocalPouch(cli, catchupReader.db);
    const localLivePaths = new Set();
    for (const row of localFinal.rows) {
      if (row.id !== 'obsydian_livesync_version') {
        assert.deepEqual(row.doc?._conflicts ?? [], [], `No final local conflict on ${row.id}`);
      }
      if (row.id.startsWith('h:')) {
        assert.ok(liveRemoteChunks.has(row.id), `Locally cached chunk ${row.id} must belong to a live file`);
      } else if (row.doc && row.doc.deleted !== true && typeof row.doc.path === 'string') {
        localLivePaths.add(row.doc.path);
      }
    }
    for (const livePath of expected.keys()) {
      assert.ok(localLivePaths.has(livePath), `Expected live note ${livePath} in local PouchDB`);
    }

    // A brand-new client with an empty local DB can also read every live file (proving recreated chunks exist on server).
    const freshCatchup = await client('catchup-fresh', 'catchup');
    await sync(freshCatchup);
    for (const path of paths) {
      const bytes = expected.get(path);
      if (bytes) await expectFile(freshCatchup, path, bytes);
      else await expectMissing(freshCatchup, path);
    }
    result.longIdleCatchup = { ...stats, liveFiles: expected.size, reUploadedBlobChunks: initialBlobChunks.length };
  });
  await step('readChunksOnline clients that pulled chunk GC tombstones read a file whose chunks another client created again', async () => {
    // Nobody is offline here: every client pulls the tombstones before the content comes back.
    const author = await client('recreate-author', 'catchup');
    const cached = await client('recreate-reader-cached', 'catchup'); // read the file once, so it holds the chunks
    const never = await client('recreate-reader-never', 'catchup'); // never fetched the chunks
    const bytes = Buffer.from(
      '# recreated\n' + Array.from({ length: 40 }, (_, i) => `段落 ${i}: ` + '作り直し'.repeat(40) + '\n').join(''),
    );
    const chunkRows = async (keys) =>
      (await (await backend.request('catchup', '/_all_docs', { method: 'POST', body: JSON.stringify({ keys }) })).json())
        .rows;

    await fixture(author, 'recreate/first.md', bytes);
    await sync(author, cached, never);
    await expectFile(cached, 'recreate/first.md', bytes);
    const chunkIds = (await (await backend.request('catchup', '/recreate%2Ffirst.md')).json()).children;
    assert.ok(Array.isArray(chunkIds) && chunkIds.length > 1, 'Expected a multi-chunk note');

    await author.run('rm', 'recreate/first.md');
    await sync(author, cached, never);
    await backend.chunkGc('catchup', { action: 'scan' });
    await backend.chunkGc('catchup', { action: 'collect', graceMs: 0, deletedFilesGraceMs: 0 });
    await backend.compact('catchup');
    for (const row of await chunkRows(chunkIds)) {
      assert.equal(row.value?.deleted, true, `Expected GC tombstone on server for chunk ${row.key}`);
    }
    await sync(author, cached, never);

    // The author holds the tombstones, so writing the same content uploads the chunks as new revisions.
    await fixture(author, 'recreate/second.md', bytes);
    await sync(author);
    for (const row of await chunkRows(chunkIds)) {
      assert.notEqual(row.value?.deleted, true, `Expected recreated chunk ${row.key} on server`);
      assert.match(row.value?.rev ?? '', /^3-/, `Expected chunk ${row.key} to be recreated over its tombstone`);
    }

    // LiveSync does not fetch a chunk whose local copy is a tombstone, so the live revisions must arrive by sync.
    await sync(cached, never);
    await expectFile(cached, 'recreate/second.md', bytes);
    await expectFile(never, 'recreate/second.md', bytes);
    result.recreatedAfterTombstone = { chunks: chunkIds.length };
  });
  await step('a client that has not pulled chunk GC tombstones re-adds the content and the server restores the chunks', async () => {
    const writer = await client('restore-writer', 'catchup');
    const holder = await client('restore-holder', 'catchup'); // pulls the tombstones before the content comes back
    const bytes = Buffer.from(
      '# restored\n' + Array.from({ length: 40 }, (_, i) => `段落 ${i}: ` + '復元テキスト'.repeat(30) + '\n').join(''),
    );
    const chunkRows = async (keys) =>
      (
        await (
          await backend.request('catchup', '/_all_docs?conflicts=true&include_docs=true', {
            method: 'POST',
            body: JSON.stringify({ keys }),
          })
        ).json()
      ).rows;

    await fixture(writer, 'restore/first.md', bytes);
    await sync(writer, holder);
    const chunkIds = (await (await backend.request('catchup', '/restore%2Ffirst.md')).json()).children;
    assert.ok(Array.isArray(chunkIds) && chunkIds.length > 1, 'Expected a multi-chunk note');
    await writer.run('rm', 'restore/first.md');
    await sync(writer, holder);

    // The server collects while the writer is away; the writer keeps its local chunks.
    await backend.chunkGc('catchup', { action: 'scan' });
    await backend.chunkGc('catchup', { action: 'collect', graceMs: 0, deletedFilesGraceMs: 0 });
    await backend.compact('catchup');
    for (const row of await chunkRows(chunkIds)) {
      assert.equal(row.value?.deleted, true, `Expected GC tombstone on server for chunk ${row.key}`);
    }
    await sync(holder);

    // Before its next sync the writer adds the same content: the official core reuses the local
    // chunks and uploads only the file. The server must bring the chunks back.
    await fixture(writer, 'restore/second.md', bytes);
    await sync(writer);
    for (const row of await chunkRows(chunkIds)) {
      assert.notEqual(row.value?.deleted, true, `Expected restored chunk ${row.key} on server`);
      assert.deepEqual(row.doc?._conflicts ?? [], [], `No conflict on restored chunk ${row.key}`);
    }
    await expectFile(writer, 'restore/second.md', bytes);
    await sync(holder);
    await expectFile(holder, 'restore/second.md', bytes);
    const fresh = await client('restore-fresh', 'catchup');
    await sync(fresh);
    await expectFile(fresh, 'restore/second.md', bytes);

    // Later syncs and edits by the writer leave the chunks without conflicts.
    await fixture(writer, 'restore/third.md', bytes);
    await sync(writer, holder);
    for (const row of await chunkRows(chunkIds)) {
      assert.notEqual(row.value?.deleted, true, `Expected chunk ${row.key} to stay live`);
      assert.deepEqual(row.doc?._conflicts ?? [], [], `No conflict on chunk ${row.key} after a later write`);
    }
    await expectFile(holder, 'restore/third.md', bytes);
    const gc = (await backend.chunkGc('catchup', { action: 'scan' })).status;
    assert.equal(gc.missing.files, 0, 'No live file may point at a missing chunk');
    result.restoredAfterCollection = { chunks: chunkIds.length };
  });
  result.status = 'passed';
} catch (error) {
  result.status = 'failed';
  result.error = redacted(error.message);
  console.error(result.error);
  process.exitCode = 1;
} finally {
  await backend?.dispose();
  if (directory) await rm(directory, { recursive: true, force: true });
  result.finishedAt = new Date().toISOString();
  await writeFile(join(evidence, 'result.json'), JSON.stringify(result, null, 2));
  await lock.close();
  await unlink(lockPath);
}
