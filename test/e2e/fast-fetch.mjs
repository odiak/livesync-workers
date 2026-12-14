import assert from 'node:assert/strict';
import { createRequire } from 'node:module';
import { join } from 'node:path';

// Use the exact Fast Fetch reader and PouchDB shipped with the pinned CLI.
export async function checkFastFetch(backend, cli, directory) {
  const req = createRequire(join(cli.source, 'src/apps/cli/package.json'));
  const PouchDB = req('pouchdb-core').plugin(req('pouchdb-adapter-leveldb'));
  const localPath = join(directory, 'fast-fetch');
  let local = new PouchDB(localPath);
  const dbUrl = backend.origin + '/livesync/vault-fast';
  const auth = 'Basic ' + Buffer.from('fast:' + backend.password).toString('base64');
  assert.ok((await backend.request('fast', '', { method: 'PUT' })).ok);
  async function put(id) {
    assert.ok((await backend.request('fast', '/' + id, {
      method: 'PUT', body: JSON.stringify({ type: 'leaf', data: id }),
    })).ok);
  }
  await put('before');

  // Insert a second change after the client's status probe has fixed the first
  // page's limit. Disconnect the second page, after the first is checkpointed.
  const realFetch = globalThis.fetch;
  let pages = 0;
  globalThis.fetch = async (url, options) => {
    if (new URL(url).searchParams.get('feed') === 'continuous') {
      pages++;
      if (pages === 1) await put('during');
      if (pages === 2) throw new TypeError('Simulated connection loss');
    }
    return realFetch(url, options);
  };
  try {
    const { fetchChangesForInitialSync } = await import(join(cli.source,
      'node_modules/@vrtmrz/livesync-commonlib/dist/pouchdb/StreamingFetch.js'));
    const checkpointId = '_local/fastFetch';
    let checkpoint = { _id: checkpointId, sequence: 0 };
    const run = () => fetchChangesForInitialSync(local, dbUrl, auth, async doc => doc,
      checkpoint.sequence, undefined, async sequence => {
        const saved = await local.put({ ...checkpoint, sequence });
        checkpoint = { _id: checkpointId, _rev: saved.rev, sequence };
      });
    await assert.rejects(run, { stage: 'transport' });
    assert.equal(pages, 2);
    assert.equal((await local.get('before')).data, 'before');
    await local.close();
    local = new PouchDB(localPath);
    checkpoint = await local.get(checkpointId);
    assert.equal(checkpoint.sequence, 1);
    await run();
    assert.equal((await local.get('during')).data, 'during');
    assert.equal(checkpoint.sequence, 2);
  } finally {
    globalThis.fetch = realFetch;
    await local.close();
  }
}
