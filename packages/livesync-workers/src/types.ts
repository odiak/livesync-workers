/** Identifies one LiveSync database (an Obsidian vault) owned by one tenant. */
export type VaultRef = {
  /** Data owner. A multi-tenant host passes its user id; a single-tenant deployment a fixed value. */
  tenantId: string;
  /** CouchDB database name the LiveSync client connects to. */
  databaseName: string;
};

/** Per-vault behaviour the host decides. Loaded again on every indexing pass. */
export type VaultPolicy = {
  /**
   * Vault paths hidden from external vault operations (MCP tools, the vault
   * client). Applies to reads, search results and writes. Each entry matches
   * the path itself and everything below it, e.g. ".kuro".
   */
  reservedPaths: string[];
  /** Folders excluded from search indexing. They stay readable. */
  excludedFolders: string[];
  /** IANA time zone used to resolve "today" for daily notes. */
  timeZone: string;
  /**
   * Also leave hidden paths (any folder or file name starting with ".", such as
   * ".obsidian/" or ".trash/") out of the search indexes. They stay readable.
   * Default false.
   */
  excludeHiddenPaths?: boolean;
};

export const DEFAULT_VAULT_POLICY: VaultPolicy = {
  reservedPaths: [],
  excludedFolders: [],
  timeZone: "UTC",
};

/** Host-provided hooks: authentication and policy. */
export interface VaultHost {
  /** Verify a LiveSync Basic-auth credential and return the vault it grants. */
  verifyCredential(username: string, password: string): Promise<VaultRef | null>;
  /** Policy for a vault. Called from the Worker and from the Durable Object alarm. */
  loadVaultPolicy(ref: VaultRef): Promise<VaultPolicy>;
  /** Shared secret protecting the Worker → Durable Object internal API. */
  internalSecret: string;
  /**
   * Extra CORS origins besides the Obsidian defaults and the Worker's own origin.
   * "*" allows any origin (the request's Origin is echoed back, since LiveSync sends credentials).
   */
  allowedOrigins?: string[] | "*";
  /** Vendor name reported by the CouchDB welcome endpoint and the auth realm. */
  serverName?: string;
}

/** A note as handed to a {@link FullTextIndex}. */
export type FullTextNote = {
  path: string;
  content: string;
  /** sha256 hex of `content`. */
  contentHash: string;
  /** Obsidian mtime (ms), when the note carries one. */
  mtime: number | null;
};

export type FullTextSearchHit = {
  /** Hash of the indexed source; enables validation against the current note. */
  contentHash?: string;
  path: string;
  score: number;
  matchCount: number;
  snippets: Array<{ before: string; match: string; after: string }>;
};

/** Writes for one indexing pass. close() must publish durably before resolving; failures are retried idempotently. */
export interface FullTextIndexWriter {
  upsert(note: FullTextNote): Promise<void>;
  delete(path: string): Promise<void>;
  close(): Promise<void>;
}

/**
 * An externally stored full-text index kept up to date one note at a time
 * (e.g. a search database). Replaces the built-in R2 index, which is rebuilt
 * in full inside the Durable Object.
 */
export interface FullTextIndex {
  /** Change when tokenization/schema changes; vectors are unaffected. */
  indexVersion?: string;
  /** Keep the previous generation searchable until completeRebuild succeeds. Both hooks must be idempotent. */
  beginRebuild?(ref: VaultRef): Promise<void>;
  completeRebuild?(ref: VaultRef): Promise<void>;
  /** Apply filtering and source validation before selecting top-K results. */
  searchWithOptions?(ref: VaultRef, query: string, limit: number, options: {
    acceptPath: (path: string) => boolean;
    validate: (hits: FullTextSearchHit[]) => Promise<boolean[]>;
  }): ReturnType<FullTextIndex["search"]>;
  /** Called lazily once per indexing pass that has something to write. */
  openWriter(ref: VaultRef): Promise<FullTextIndexWriter>;
  search(
    ref: VaultRef,
    query: string,
    limit: number,
  ): Promise<{
    hits: FullTextSearchHit[];
    /** Time of the newest index write (ms); 0 when unknown. */
    builtAt: number;
    docCount: number;
  }>;
  /** Drop everything indexed for the vault (the vault is being deleted). */
  deleteVault(ref: VaultRef): Promise<void>;
}

/** Text embedding provider for semantic search. */
export interface Embedder {
  /** Change when vectors become incompatible. Existing notes are re-embedded on next access/alarm. */
  indexVersion?: string;
  embed(texts: string[], purpose?: "document" | "query"): Promise<number[][]>;
}

/**
 * How vault vectors are kept apart inside one Vectorize index.
 * - "namespace": one Vectorize namespace per vault; needs no metadata index.
 * - "metadata": default namespace filtered by `userId`; requires a metadata
 *   index on `userId` (legacy layout).
 */
export type VectorIsolation = "namespace" | "metadata";

/** Cloudflare resources the library needs. Names are the host's choice. */
/**
 * A Durable Object namespace of any class. `wrangler types` generates
 * `DurableObjectNamespace<YourVaultDO>`, which a plain `DurableObjectNamespace`
 * does not accept.
 */
// eslint-disable-next-line @typescript-eslint/no-explicit-any
export type AnyDurableObjectNamespace = DurableObjectNamespace<any>;

export interface VaultBindings {
  vaultDb: AnyDurableObjectNamespace;
  /** Optional R2 store for large LiveSync leaf revision bodies. Applies to every new write. */
  chunkBucket?: R2Bucket;
  /** UTF-8 bytes of the serialized leaf revision body. Default 64 KiB. */
  chunkBodyThresholdBytes?: number;
  /**
   * How long an R2 body is kept after nothing references it (compaction,
   * chunk collection). Default 30 days, the window of Durable Object
   * point-in-time recovery, so a restored database still finds its bodies.
   * 0 deletes on the next maintenance pass.
   */
  chunkObjectRetentionMs?: number;
  /**
   * Vector index for semantic search. Leave `vectorize` and `embedder` both
   * unset to run without semantic search: notes are still tracked and the
   * full-text index still works, `Vault.search` returns no hits, and nothing
   * is embedded (no Workers AI or Vectorize usage). Turning it back on later
   * embeds only notes that change afterwards.
   */
  vectorize?: VectorizeIndex;
  /** Holds the built-in full-text index. Required unless `fullText` is given. */
  bucket?: R2Bucket;
  embedder?: Embedder;
  vectorIsolation?: VectorIsolation;
  /**
   * External full-text index, updated per note as the vault changes. When set,
   * the built-in R2 index is not used at all.
   */
  fullText?: FullTextIndex;
  /**
   * Cap on the total note text (JS code units) the built-in full-text index
   * holds before indexing stops with an explicit error (`indexStatus().fts.error`).
   * Default 50,000,000 (about 120 MB of Japanese Markdown); the index is
   * built in segments, so the cap bounds search cost and R2 usage rather
   * than one pass's memory. Lower it for testing.
   */
  ftsMaxTotalCodeUnits?: number;
  /**
   * Run chunk garbage collection from the object's alarm: every `every` ms
   * (default 7 days) scan, then collect chunks orphaned for `graceMs` (default
   * 7 days) and files LiveSync deleted more than `deletedFilesGraceMs` ago
   * (default 30 days; they stop being restorable). A collected chunk's body is
   * kept for `restoreMs` more (default 30 days; 0 keeps nothing), so a file
   * pushed by a client that had not seen the deletion brings the chunk back.
   * Unset, nothing runs on its own; `/internal/chunk-gc` still works for hosts
   * that schedule it themselves.
   */
  chunkGc?: { every?: number; graceMs?: number; deletedFilesGraceMs?: number; restoreMs?: number };
  /**
   * Durable Object name for a vault. Default {@link vaultObjectName}
   * (`${tenantId}:${databaseName}`). A host that changes it must also override
   * `LiveSyncVaultDO.vaultRef()`, which otherwise parses the default name.
   */
  objectName?: (ref: VaultRef) => string;
}

export type DailyNoteSettings = {
  folder?: string;
  format?: string;
};

/** Whether the bindings include a vector index (see VaultBindings.vectorize). */
export function semanticSearchEnabled(
  bindings: Pick<VaultBindings, "vectorize" | "embedder">,
): bindings is Pick<VaultBindings, "vectorize" | "embedder"> & { vectorize: VectorizeIndex; embedder: Embedder } {
  return bindings.vectorize !== undefined && bindings.embedder !== undefined;
}

export function vaultObjectName(ref: VaultRef): string {
  return `${ref.tenantId}:${ref.databaseName}`;
}

export function parseVaultObjectName(name: string): VaultRef | null {
  const index = name.indexOf(":");
  if (index <= 0) return null;
  return { tenantId: name.slice(0, index), databaseName: name.slice(index + 1) };
}

/** Whether any folder or file name in the path starts with "." (".obsidian/…", ".trash/…"). */
export function isHiddenPath(path: string): boolean {
  return path.split("/").some((segment) => segment.startsWith("."));
}

/**
 * Prefix LiveSync's hidden file sync puts on the paths it carries
 * ("i:.obsidian/app.json"). Such a path names the same vault file as the one
 * without the prefix, so checks on vault paths must look through it.
 */
export const INTERNAL_FILE_PREFIX = "i:";

export function isInternalFilePath(path: string): boolean {
  return path.startsWith(INTERNAL_FILE_PREFIX);
}

/** External files recorded by affected clients do not belong to the vault. */
export function isExternalFilePath(path: string): boolean {
  return /^(?:i:)?file:/i.test(path);
}

/** Most paths one `readNotes` round trip to the vault object serves. */
export const READ_NOTES_BATCH_SIZE = 50;

export function isReservedPath(path: string, reservedPaths: string[]): boolean {
  const normalized = (isInternalFilePath(path) ? path.slice(INTERNAL_FILE_PREFIX.length) : path)
    .replace(/^\/+|\/+$/g, "");
  return reservedPaths.some((reserved) => {
    const base = reserved.replace(/^\/+|\/+$/g, "");
    return base !== "" && (normalized === base || normalized.startsWith(`${base}/`));
  });
}

/** Today's date (YYYY-MM-DD) in the given IANA time zone. */
export function dateStringIn(timeZone: string, date = new Date()): string {
  try {
    return date.toLocaleDateString("en-CA", { timeZone });
  } catch {
    return date.toLocaleDateString("en-CA", { timeZone: "UTC" });
  }
}

export function isValidTimeZone(timeZone: string): boolean {
  try {
    new Intl.DateTimeFormat("en-US", { timeZone });
    return true;
  } catch {
    return false;
  }
}
