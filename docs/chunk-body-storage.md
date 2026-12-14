# R2 chunk body storage

`VaultBindings.chunkBucket` enables R2 storage for every newly written, non-deleted
LiveSync `leaf` revision whose serialized JSON body reaches
`chunkBodyThresholdBytes` (default 65,536 UTF-8 bytes). Smaller bodies and file
metadata remain in SQLite. There is no per-vault enable switch. Omitting the
binding retains the SQLite-only mode for hosts that have never externalized data.
Keep the binding once any bodies have moved: it is required for reads and deletion.

```ts
return {
  vaultDb: env.VAULT_DB,
  bucket: env.FTS_BUCKET,
  chunkBucket: env.FTS_BUCKET,
  chunkBodyThresholdBytes: 64 * 1024,
};
```

One immutable object stores one revision's JSON body, without decoding Base64 or
applying new compression. Keys use
`chunks/{encoded tenantId}/{encoded databaseName}/{hash of id and rev}/{body hash}`.
The bucket may be shared with FTS; their prefixes are separate. Do not apply
expiry lifecycle rules to `chunks/`. R2 access stays behind the authenticated
LiveSync/host APIs.

`chunk_body_refs` maps `(id, rev)` to an object key; `chunk_objects` tracks object
bytes, including pending uploads and deletions. SHA-256-checked R2 PUT completes
before the revision and reference are committed together. Reads return the same
CouchDB document through GET, open revisions, bulk get, all docs, changes and find.
Note reconstruction and indexing also read external chunks. A missing external
body produces an error rather than a successful empty document.

Vault operations, including alarms, use an operation queue across asynchronous
storage I/O. R2 reads within a response run in batches of eight. This preserves
sequence allocation, optimistic writes and deletion ordering. A large request
can delay other requests to the same vault; benchmark real vault traffic before
raising request sizes or lowering the storage threshold substantially.

## Existing data

The host administrator calls `/internal/chunk-storage` with
`X-LiveSync-Internal: <host.internalSecret>`:

- GET returns storage totals, the effective threshold, cumulative inline-body
  size distribution, remaining migration candidates and persisted progress.
- POST starts or resumes migration and arms the Durable Object alarm. It does
  not affect the policy for new writes. Repeating it while running is idempotent.

Migration applies the current threshold to retained, non-tombstone leaf revision
bodies, including history. Each alarm moves at most eight bodies, stopping after
8 MiB (an individual larger body is processed on its own). The R2 body is read
back and compared before a SQLite transaction switches the reference, removes
the inline/split body and records progress. Document IDs, revisions and changes
sequences are untouched. Alarms continue after the UI closes or the object is
evicted. A caught failure records `failed` and waits for POST to resume.

Migration is not garbage collection. File deletion does not delete shared
chunks; see [Chunk garbage collection](#chunk-garbage-collection) for that.
Existing CouchDB compaction semantics determine when a revision body can be
discarded. An object nothing references any more is not deleted at once: the
next maintenance pass stamps it, and it is deleted in bounded alarm batches
once `chunkObjectRetentionMs` (default 30 days) has passed. That is the window
of Durable Object point-in-time recovery, so a database restored to any point
in it still finds every body its documents point at (bodies of collected
chunks kept only for [restoring](#restoring-a-collected-chunk) are the
exception); a shorter retention breaks that guarantee for the difference. Retained objects stay in `chunkStorageBytes()`
and appear in the status as `pendingCleanup` / `pendingCleanupBytes`. Database/account purge also lists and deletes the vault's entire chunk
prefix, including orphaned uploads. A partial chunk purge keeps a deletion marker,
rejects ordinary access and can be completed by retrying the purge.

Hosts enforcing quotas should add `chunkStorageBytes()` to SQLite storage usage.
This counts tracked R2 objects until their deletion succeeds, including the ones
waiting out the retention period. Migration can
transiently hold both copies. SQLite file allocation may not immediately shrink
when rows are removed, so migrated bytes are not a promise of an equal immediate
reduction in billed SQLite size.

Deploy reader support before migrating. After migration or the first external
write, rolling back to code without R2 readers is unsafe. Recovery is whole as
long as the retention period is at least the point-in-time window you intend to
use: SQLite point-in-time recovery alone cannot restore an R2 object that has
already been deleted. Reverse migration is not implemented.

## Chunk garbage collection

LiveSync stores every file as content-addressed `h:` chunk documents and never
deletes them: deleting or rewriting a file leaves its chunks behind as live
documents that compaction cannot touch. In a vault with attachments these
orphans can outweigh the live files several times over.

Two kinds of leftovers are collected, each after its own grace period:

- **Orphaned chunks**: live `leaf` chunks no current revision of any file
  points at. Grace period `graceMs`, default 7 days. It is not optional in
  practice: LiveSync uploads a file's chunks before the file document that
  points at them, so every upload passes through a moment where its chunks
  look orphaned. A scan must have seen a chunk orphaned for the whole period
  before it goes; a chunk that gains a reference in between is forgotten by
  the next scan.
- **Deleted files**: files LiveSync deleted logically (the document stays,
  marked `deleted` in its body, so a client can restore it) together with the
  chunks only they still hold. Grace period `deletedFilesGraceMs`, default 30
  days, counted from when a scan first saw the file deleted. Collecting turns
  the file into a CouchDB tombstone first, then collects its chunks, so nothing
  points at a chunk that is gone; a chunk held by several deleted files waits
  for the last of them. After this period the file is no longer restorable
  through LiveSync (the client's own trash and backups are unaffected).

`/internal/chunk-gc` (same `X-LiveSync-Internal` header) drives it:

- GET returns a `ChunkGcStatus`: the current orphans with their inline and R2
  bytes, how many an earlier scan recorded, how many are `due`, the same for
  deleted files and the chunks they hold, the collected chunks still kept for
  restoring (`restorable`), the live files pointing at chunks that are gone
  (`missing`), and the last scan and collection.
- POST `{ "action": "scan" }` records the current orphans and deleted files.
- POST `{ "action": "collect", "graceMs"?, "deletedFilesGraceMs"?, "restoreMs"?, "limit"? }`
  scans, then tombstones the deleted files past their grace period and the
  marked orphans past theirs, at most `limit` (default 1000) of each per call,
  and compacts. Deleted documents leave the clients' local databases through
  replication. A collected chunk's body is kept for `restoreMs` (default 30
  days, see below); a later collect lets it go, after which compaction drops
  it and its R2 object is deleted once the retention period above, counted
  from the collection, has passed. The response carries what was
  collected (`files` and chunk `count`/bytes), how many due items remain for a
  further call, and the status afterwards.

Nothing runs on its own unless the host sets `VaultBindings.chunkGc`:

```ts
chunkGc: {
  every: 7 * 86_400_000,
  graceMs: 7 * 86_400_000,
  deletedFilesGraceMs: 30 * 86_400_000,
  restoreMs: 30 * 86_400_000,
}
```

With it, the object's alarm scans and collects once per `every` (default 7
days) in passes of 1000, re-arming itself between runs; the first run on a
vault only records, since grace periods start at the first sighting.

A collected chunk becomes a bare tombstone, which also reaches clients that
pull without chunks (LiveSync's default `readChunksOnline`, selector
`{ "type": { "$ne": "leaf" } }`). Once a device has pulled the tombstone,
writing the same content again uploads the chunk as a new revision over it.
LiveSync does not fetch a chunk whose local copy is a tombstone, so a chunk
created again after a deletion is sent through that selector too, although it
is a leaf. Chunks that were never deleted stay on the server until a client
asks for them.

### Restoring a collected chunk

A device that writes content matching a collected chunk before it has pulled
that chunk's tombstone reuses its local copy: LiveSync's local write layer
treats the existing chunk as a duplicate (HTTP 409) and skips the upload, so
only the file arrives, pointing at a chunk the server has deleted. How long
the device was offline does not matter; missing one sync around a collection
is enough.

The body of a collected chunk is therefore kept for `restoreMs` (default 30
days; 0 keeps nothing), out of reach of compaction. When a file revision
arrives that points at such a chunk, the chunk is written back as an ordinary
new revision over its tombstone before the file is stored. Clients that hold
the tombstone receive the restored chunk like any other chunk created again.
A client that holds the tombstone and writes the same chunk itself meanwhile
arrives at a revision of its own (PouchDB hashes the parent revision in), so
the chunk can end up with two live revisions of the same content; either
reads the same. A chunk the file carries inline (`eden`) is left alone, and
so are the chunks of a file LiveSync deleted logically. The collection itself
also restores any chunk the winning revision of a live file was left pointing
at. If the kept body cannot be read from R2, the file write fails and the
client sends it again.

`restoreMs` is the limit: a device that has not synced for longer than that
after a collection can still push a file whose chunk is gone for good. Keep
it longer than the longest gap you expect between a device's syncs. Each
collection applies its own `restoreMs` to everything kept so far, however
long ago it was collected: lowering the setting lets earlier bodies go at the
next run, and a body past its time stays restorable until a collection runs.
A write that finds its chunk gone is accepted, logged (`LiveSync document
points at deleted chunks`), and counted in the status as `missing` with a few
document ids; the automatic run logs `LiveSync files point at missing chunks`
while any remain.

Kept bodies still count as storage: inline ones stay in SQLite, R2 ones stay
referenced, and the status reports both as `restorable`. Space a collection
frees therefore shows up `restoreMs` later. For R2 the wait does not add to
the retention period: nothing live points at a kept body, so its object's
retention counts from the collection. This is the one exception to the
point-in-time guarantee above: a database restored to a point at which a body
was only kept for restoring can find that object already deleted. Chunks that
were live at that point are unaffected; restoring the one whose object is
gone is skipped and logged.
