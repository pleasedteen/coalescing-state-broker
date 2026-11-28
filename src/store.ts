import { DatabaseSync } from 'node:sqlite';
import type { SQLOutputValue } from 'node:sqlite';
import { randomUUID } from 'node:crypto';
import { mkdirSync, readFileSync, rmSync, writeFileSync } from 'node:fs';
import os from 'node:os';
import path from 'node:path';
import { errorMessage, BusError } from './errors';
import { directoryBytes } from './fsutil';
import type {
  AckResult,
  HelloResult,
  LeasedMessage,
  ProgressEntry,
  PublishResult,
  ReclaimResult,
  Stats,
  SubscribeResult,
  SubscriptionInfo,
} from './types';

export interface StoreOptions {
  /** Default lease duration in milliseconds. */
  leaseMs?: number;
  /** Maximum accepted JSON body size in bytes. */
  maxBodyBytes?: number;
  /** How often (in publishes) to sweep bodies that nothing references anymore. */
  sweepEveryPublishes?: number;
}

const DEFAULT_LEASE_MS = 30_000;
const DEFAULT_MAX_BODY_BYTES = 1024 * 1024;
const DEFAULT_SWEEP_EVERY = 64;
const MIN_LEASE_MS = 1;
const MAX_LEASE_MS = 24 * 60 * 60 * 1000;
const LOCK_FILE = 'farmbus.lock';
const GUARD_FILE = 'farmbus.guard';
const SCHEMA_VERSION = '1';

const SCHEMA = `
CREATE TABLE IF NOT EXISTS meta (
  key   TEXT PRIMARY KEY,
  value TEXT NOT NULL
) STRICT;

CREATE TABLE IF NOT EXISTS counters (
  name  TEXT PRIMARY KEY,
  value INTEGER NOT NULL
) STRICT;

CREATE TABLE IF NOT EXISTS bodies (
  seq          INTEGER PRIMARY KEY,
  node         TEXT NOT NULL,
  body         TEXT NOT NULL,
  published_at INTEGER NOT NULL
) STRICT;

CREATE TABLE IF NOT EXISTS subscriptions (
  id           TEXT PRIMARY KEY,
  boundary_seq INTEGER NOT NULL,
  created_at   INTEGER NOT NULL
) STRICT;

-- One row per (subscription, node, state).  'ready' holds the single newest
-- version that is not yet handed out for that node (versions published while a
-- lease is outstanding coalesce into it).  'leased' holds the currently
-- outstanding -- or, once the lease expired, re-deliverable -- version.  Both
-- reference a body row by publish sequence, so several subscriptions that need
-- the same version share one stored body.
CREATE TABLE IF NOT EXISTS deliveries (
  subscription_id  TEXT NOT NULL REFERENCES subscriptions(id) ON DELETE CASCADE,
  node             TEXT NOT NULL,
  state            TEXT NOT NULL CHECK (state IN ('ready', 'leased')),
  seq              INTEGER NOT NULL REFERENCES bodies(seq) ON DELETE RESTRICT,
  lease_token      TEXT,
  lease_expires_at INTEGER,
  lease_count      INTEGER NOT NULL DEFAULT 0,
  updated_at       INTEGER NOT NULL,
  PRIMARY KEY (subscription_id, node, state)
) STRICT, WITHOUT ROWID;

CREATE INDEX IF NOT EXISTS ix_deliveries_sub_seq ON deliveries(subscription_id, seq);
CREATE INDEX IF NOT EXISTS ix_deliveries_body ON deliveries(seq);

CREATE TABLE IF NOT EXISTS progress (
  subscription_id TEXT NOT NULL REFERENCES subscriptions(id) ON DELETE CASCADE,
  node            TEXT NOT NULL,
  acked_seq       INTEGER NOT NULL,
  acked_at        INTEGER NOT NULL,
  PRIMARY KEY (subscription_id, node)
) STRICT, WITHOUT ROWID;
`;

function asNumber(value: SQLOutputValue | undefined): number {
  if (typeof value === 'number') return value;
  if (typeof value === 'bigint') return Number(value);
  throw new BusError('INTERNAL', `expected a numeric column, got ${typeof value}`);
}

function asString(value: SQLOutputValue | undefined): string {
  if (typeof value === 'string') return value;
  throw new BusError('INTERNAL', `expected a text column, got ${typeof value}`);
}

/** Validates a node or subscription name received over the wire. */
export function assertName(kind: 'node' | 'subscription', value: unknown, maxLen = 512): string {
  if (typeof value !== 'string' || value.length === 0) {
    throw new BusError('INVALID_PARAMS', `${kind} must be a non-empty string`);
  }
  if (Buffer.byteLength(value, 'utf8') > maxLen) {
    throw new BusError('INVALID_PARAMS', `${kind} must be at most ${maxLen} bytes`);
  }
  return value;
}

/**
 * Durable, coalescing per-node state bus backed by one SQLite database.
 *
 * Ordering: every successful publish gets a strictly increasing `seq` from a
 * counter stored in the same transaction as the body.  Subscriptions record
 * the counter value observed at creation as their boundary; only publishes
 * with a greater seq can ever be delivered to them.
 */
export class Store {
  readonly dataDir: string;
  readonly leaseMs: number;
  readonly maxBodyBytes: number;
  private readonly db: DatabaseSync;
  private readonly lockPath: string;
  private readonly guardPath: string;
  private readonly ownerNonce: string;
  private guard: DatabaseSync | null = null;
  private readonly sweepEvery: number;
  private publishesSinceSweep = 0;
  private closed = false;

  constructor(dataDir: string, options: StoreOptions = {}) {
    this.dataDir = path.resolve(dataDir);
    this.leaseMs = clampLease(options.leaseMs ?? DEFAULT_LEASE_MS);
    this.maxBodyBytes = options.maxBodyBytes ?? DEFAULT_MAX_BODY_BYTES;
    this.sweepEvery = Math.max(1, options.sweepEveryPublishes ?? DEFAULT_SWEEP_EVERY);
    if (!Number.isFinite(this.maxBodyBytes) || this.maxBodyBytes <= 0) {
      throw new BusError('INVALID_PARAMS', 'maxBodyBytes must be a positive number');
    }
    mkdirSync(this.dataDir, { recursive: true });
    this.lockPath = path.join(this.dataDir, LOCK_FILE);
    this.guardPath = path.join(this.dataDir, GUARD_FILE);
    this.ownerNonce = randomUUID();

    // The guard is authoritative: an OS-level exclusive SQLite lock that the
    // kernel releases when this process dies, even on SIGKILL.  A losing
    // process fails here, before it can touch the owner's lock record,
    // endpoint file or socket.
    this.guard = acquireGuard(this.guardPath);

    let db: DatabaseSync | null = null;
    try {
      writeLockRecord(this.lockPath, this.ownerNonce);
      db = new DatabaseSync(path.join(this.dataDir, 'farmbus.sqlite'), {
        timeout: 5_000,
        enableForeignKeyConstraints: true,
      });
      this.db = db;
      this.ensureIncrementalVacuum();
      this.db.exec('PRAGMA journal_mode = WAL');
      // NORMAL is durable across process crashes (including SIGKILL); only an
      // OS-level crash can lose the most recent commit.
      this.db.exec('PRAGMA synchronous = NORMAL');
      this.db.exec('PRAGMA foreign_keys = ON');
      this.db.exec('PRAGMA busy_timeout = 5000');
      this.db.exec('PRAGMA wal_autocheckpoint = 1000');
      this.db.exec('PRAGMA journal_size_limit = 8388608');
      this.db.exec('PRAGMA temp_store = MEMORY');
      this.db.exec(SCHEMA);
      this.seedMeta();
      this.invalidateLeasesOnBoot();
    } catch (error) {
      // Release only what this attempt acquired; closing the half-open
      // database first, then the guard, keeps the teardown atomic from the
      // point of view of a competing process.
      if (db) {
        try {
          db.close();
        } catch {
          // Already closed.
        }
      }
      removeLockRecordIfOurs(this.lockPath, this.ownerNonce);
      releaseGuard(this.guard);
      this.guard = null;
      throw error;
    }
  }

  // ---------------------------------------------------------------- lifecycle

  close(): void {
    if (this.closed) return;
    this.closed = true;
    try {
      try {
        this.db.exec('PRAGMA wal_checkpoint(TRUNCATE)');
      } catch {
        // Best effort; closing still persists committed frames.
      }
      this.db.close();
    } finally {
      // Delete the lock record only if it is still ours, then drop the OS-level
      // guard.  A process that lost the race never reached here with a guard.
      try {
        removeLockRecordIfOurs(this.lockPath, this.ownerNonce);
      } finally {
        releaseGuard(this.guard);
        this.guard = null;
      }
    }
  }

  private assertOpen(): void {
    if (this.closed) throw new BusError('CLIENT_CLOSED', 'store is closed');
  }

  /**
   * auto_vacuum can only be switched on before the first table exists (or via
   * a VACUUM afterwards).  A fresh file already has it set; a pre-existing
   * database without it gets the one-time full VACUUM so later incremental
   * reclamation works.
   */
  private ensureIncrementalVacuum(): void {
    const mode = this.db.prepare('PRAGMA auto_vacuum').get();
    if (asNumber(mode?.auto_vacuum) === 2) return;
    if (this.tableCount() > 0) {
      this.db.exec('PRAGMA auto_vacuum = INCREMENTAL');
      this.db.exec('VACUUM');
      return;
    }
    this.db.exec('PRAGMA auto_vacuum = INCREMENTAL');
  }

  private tableCount(): number {
    const row = this.db
      .prepare("SELECT COUNT(*) AS n FROM sqlite_master WHERE type = 'table' AND name NOT LIKE 'sqlite_%'")
      .get();
    return asNumber(row?.n);
  }

  private seedMeta(): void {
    this.db
      .prepare("INSERT INTO counters(name, value) VALUES ('publish_seq', 0) ON CONFLICT(name) DO NOTHING")
      .run();
    this.db
      .prepare("INSERT INTO meta(key, value) VALUES ('schema_version', ?) ON CONFLICT(key) DO NOTHING")
      .run(SCHEMA_VERSION);
    const version = asString(
      this.db.prepare("SELECT value FROM meta WHERE key = 'schema_version'").get()?.value,
    );
    if (version !== SCHEMA_VERSION) {
      throw new BusError('CONFLICT', `unsupported schema version ${version}`);
    }
  }

  /**
   * Leases do not survive a restart: every previously handed-out but
   * unconfirmed version becomes immediately re-claimable again.  Its body and
   * seq are untouched, so the re-delivery is identical; the old token is no
   * longer valid for acknowledgements.
   */
  private invalidateLeasesOnBoot(): void {
    this.db
      .prepare(
        `UPDATE deliveries
            SET lease_token = NULL, lease_expires_at = 0, updated_at = 0
          WHERE state = 'leased'`,
      )
      .run();
  }

  // ------------------------------------------------------------------- writes

  publish(node: string, body: unknown): PublishResult {
    this.assertOpen();
    const nodeName = assertName('node', node);
    const text = JSON.stringify(body);
    if (text === undefined) {
      throw new BusError('INVALID_PARAMS', 'body must be JSON-serializable');
    }
    const bodyBytes = Buffer.byteLength(text, 'utf8');
    if (bodyBytes > this.maxBodyBytes) {
      throw new BusError(
        'BODY_TOO_LARGE',
        `body is ${bodyBytes} bytes; limit is ${this.maxBodyBytes}`,
      );
    }
    const now = Date.now();
    this.db.exec('BEGIN IMMEDIATE');
    try {
      const row = this.db
        .prepare("UPDATE counters SET value = value + 1 WHERE name = 'publish_seq' RETURNING value")
        .get();
      const seq = asNumber(row?.value);
      this.db.prepare('INSERT INTO bodies(seq, node, body, published_at) VALUES (?, ?, ?, ?)').run(
        seq,
        nodeName,
        text,
        now,
      );
      // Only subscriptions whose boundary is strictly below this seq receive
      // the version.  The select drives one upsert per matching subscription;
      // the conflicting (sub,node,'ready') row is overwritten so whatever was
      // queued before is coalesced down to this newest version.
      const result = this.db
        .prepare(
          `INSERT INTO deliveries(subscription_id, node, state, seq, updated_at)
           SELECT id, ?, 'ready', ?, ?
             FROM subscriptions
            WHERE boundary_seq < ?
           ON CONFLICT(subscription_id, node, state) DO UPDATE
             SET seq = excluded.seq, updated_at = excluded.updated_at
           RETURNING subscription_id`,
        )
        .all(nodeName, seq, now, seq);
      this.publishesSinceSweep += 1;
      if (this.publishesSinceSweep >= this.sweepEvery) {
        this.publishesSinceSweep = 0;
        this.sweepBodies(seq);
      }
      this.db.exec('COMMIT');
      return { seq, publishedAt: now, deliveries: result.length };
    } catch (error) {
      safeRollback(this.db);
      throw error;
    }
  }

  subscribe(subscription?: string): SubscribeResult {
    this.assertOpen();
    const id = subscription === undefined ? `sub_${randomUUID()}` : assertName('subscription', subscription);
    const now = Date.now();
    this.db.exec('BEGIN IMMEDIATE');
    try {
      const existing = this.db
        .prepare('SELECT boundary_seq FROM subscriptions WHERE id = ?')
        .get(id);
      if (existing) {
        this.db.exec('COMMIT');
        return { subscription: id, boundarySeq: asNumber(existing.boundary_seq), created: false };
      }
      const seqRow = this.db.prepare("SELECT value FROM counters WHERE name = 'publish_seq'").get();
      const boundarySeq = asNumber(seqRow?.value);
      this.db
        .prepare('INSERT INTO subscriptions(id, boundary_seq, created_at) VALUES (?, ?, ?)')
        .run(id, boundarySeq, now);
      this.db.exec('COMMIT');
      return { subscription: id, boundarySeq, created: true };
    } catch (error) {
      safeRollback(this.db);
      throw error;
    }
  }

  unsubscribe(subscription: string): { removed: boolean } {
    this.assertOpen();
    const id = assertName('subscription', subscription);
    const info = this.db.prepare('DELETE FROM subscriptions WHERE id = ?').run(id);
    return { removed: Number(info.changes) > 0 };
  }

  /**
   * Claims the earliest publishable version for a subscription.  A node whose
   * previous version is still leased (not expired) is skipped for that node,
   * but other nodes keep flowing.  Expired leases are re-delivered with their
   * original body and seq, under a fresh token.
   */
  lease(subscription: string, leaseMs?: number): LeasedMessage | null {
    this.assertOpen();
    const id = assertName('subscription', subscription);
    const duration = leaseMs === undefined ? this.leaseMs : clampLease(leaseMs);
    const now = Date.now();
    this.db.exec('BEGIN IMMEDIATE');
    try {
      const sub = this.db.prepare('SELECT boundary_seq FROM subscriptions WHERE id = ?').get(id);
      if (!sub) throw new BusError('SUBSCRIPTION_NOT_FOUND', `unknown subscription ${id}`);

      const candidate = this.db
        .prepare(
          `SELECT state, node, seq
             FROM deliveries d
            WHERE d.subscription_id = ?
              AND d.seq > ?
              AND (
                    (d.state = 'leased'
                     AND d.lease_expires_at IS NOT NULL
                     AND d.lease_expires_at <= ?)
                 OR (d.state = 'ready'
                     AND NOT EXISTS (
                           SELECT 1 FROM deliveries l
                            WHERE l.subscription_id = d.subscription_id
                              AND l.node = d.node
                              AND l.state = 'leased'))
                  )
            ORDER BY d.seq ASC, d.node ASC
            LIMIT 1`,
        )
        .get(id, asNumber(sub.boundary_seq), now) as
        | { state: SQLOutputValue; node: SQLOutputValue; seq: SQLOutputValue }
        | undefined;

      if (!candidate) {
        this.db.exec('COMMIT');
        return null;
      }
      const state = asString(candidate.state);
      const node = asString(candidate.node);
      const seq = asNumber(candidate.seq);
      const token = randomUUID();
      const expiresAt = now + duration;
      const updated = this.db
        .prepare(
          `UPDATE deliveries
              SET state = 'leased', lease_token = ?, lease_expires_at = ?,
                  lease_count = lease_count + 1, updated_at = ?
            WHERE subscription_id = ? AND node = ? AND state = ? AND seq = ?`,
        )
        .run(token, expiresAt, now, id, node, state, seq);
      if (Number(updated.changes) !== 1) {
        // Only reachable with a concurrent claimant; retry by letting the
        // caller poll again rather than handing out an inconsistent message.
        this.db.exec('ROLLBACK');
        return null;
      }
      const bodyRow = this.db.prepare('SELECT body, published_at FROM bodies WHERE seq = ?').get(seq);
      if (!bodyRow) {
        throw new BusError('INTERNAL', `body for seq ${seq} is missing`);
      }
      this.db.exec('COMMIT');
      return {
        seq,
        node,
        body: JSON.parse(asString(bodyRow.body)),
        publishedAt: asNumber(bodyRow.published_at),
        leaseToken: token,
        leaseExpiresAt: expiresAt,
        leaseMs: duration,
      };
    } catch (error) {
      safeRollback(this.db);
      throw error;
    }
  }

  ack(subscription: string, node: string, leaseToken: string, seq?: number): AckResult {
    this.assertOpen();
    const id = assertName('subscription', subscription);
    const nodeName = assertName('node', node);
    if (typeof leaseToken !== 'string' || leaseToken.length === 0) {
      throw new BusError('INVALID_PARAMS', 'leaseToken must be a non-empty string');
    }
    const now = Date.now();
    this.db.exec('BEGIN IMMEDIATE');
    try {
      const row = this.db
        .prepare(
          `SELECT seq, lease_token, lease_expires_at
             FROM deliveries
            WHERE subscription_id = ? AND node = ? AND state = 'leased'`,
        )
        .get(id, nodeName);
      if (!row) throw new BusError('LEASE_NOT_FOUND', `no outstanding lease for ${nodeName}`);
      const leasedSeq = asNumber(row.seq);
      const expiresAt = row.lease_expires_at === null ? 0 : asNumber(row.lease_expires_at);
      if (row.lease_token === null || expiresAt <= now) {
        throw new BusError('LEASE_EXPIRED', `lease for ${nodeName} has expired`);
      }
      if (asString(row.lease_token) !== leaseToken) {
        throw new BusError('LEASE_TOKEN_MISMATCH', `lease token does not match for ${nodeName}`);
      }
      if (seq !== undefined && seq !== leasedSeq) {
        throw new BusError('LEASE_SEQ_MISMATCH', `lease for ${nodeName} is seq ${leasedSeq}, not ${seq}`);
      }
      this.db
        .prepare("DELETE FROM deliveries WHERE subscription_id = ? AND node = ? AND state = 'leased'")
        .run(id, nodeName);
      this.db
        .prepare(
          `INSERT INTO progress(subscription_id, node, acked_seq, acked_at)
           VALUES (?, ?, ?, ?)
           ON CONFLICT(subscription_id, node) DO UPDATE
             SET acked_seq = excluded.acked_seq, acked_at = excluded.acked_at
           WHERE excluded.acked_seq > progress.acked_seq`,
        )
        .run(id, nodeName, leasedSeq, now);
      this.dropBodyIfUnreferenced(leasedSeq);
      this.db.exec('COMMIT');
      return { subscription: id, node: nodeName, ackedSeq: leasedSeq };
    } catch (error) {
      safeRollback(this.db);
      throw error;
    }
  }

  /** Hands a version back without acknowledging it: it becomes immediately claimable again. */
  release(subscription: string, node: string, leaseToken: string): { released: true; seq: number } {
    this.assertOpen();
    const id = assertName('subscription', subscription);
    const nodeName = assertName('node', node);
    const now = Date.now();
    this.db.exec('BEGIN IMMEDIATE');
    try {
      const row = this.db
        .prepare(
          `SELECT seq, lease_token, lease_expires_at
             FROM deliveries
            WHERE subscription_id = ? AND node = ? AND state = 'leased'`,
        )
        .get(id, nodeName);
      if (!row) throw new BusError('LEASE_NOT_FOUND', `no outstanding lease for ${nodeName}`);
      const expiresAt = row.lease_expires_at === null ? 0 : asNumber(row.lease_expires_at);
      if (row.lease_token === null || expiresAt <= now) {
        throw new BusError('LEASE_EXPIRED', `lease for ${nodeName} has expired`);
      }
      if (asString(row.lease_token) !== leaseToken) {
        throw new BusError('LEASE_TOKEN_MISMATCH', `lease token does not match for ${nodeName}`);
      }
      const seq = asNumber(row.seq);
      this.db
        .prepare(
          `UPDATE deliveries
              SET lease_token = NULL, lease_expires_at = 0, updated_at = ?
            WHERE subscription_id = ? AND node = ? AND state = 'leased'`,
        )
        .run(now, id, nodeName);
      this.db.exec('COMMIT');
      return { released: true, seq };
    } catch (error) {
      safeRollback(this.db);
      throw error;
    }
  }

  // -------------------------------------------------------------------- reads

  hello(): HelloResult {
    this.assertOpen();
    const seqRow = this.db.prepare("SELECT value FROM counters WHERE name = 'publish_seq'").get();
    return {
      server: 'farmbus',
      version: '1.0.0',
      publishSeq: asNumber(seqRow?.value),
      leaseMs: this.leaseMs,
      dataDir: this.dataDir,
    };
  }

  stats(): Stats {
    this.assertOpen();
    const publishSeq = asNumber(
      this.db.prepare("SELECT value FROM counters WHERE name = 'publish_seq'").get()?.value,
    );
    const counts = this.db
      .prepare(
        `SELECT
           (SELECT COUNT(*) FROM subscriptions) AS subscriptions,
           (SELECT COUNT(*) FROM deliveries) AS delivery_rows,
           (SELECT COUNT(*) FROM deliveries WHERE state = 'ready') AS ready,
           (SELECT COUNT(*) FROM deliveries WHERE state = 'leased') AS leased,
           (SELECT COUNT(*) FROM progress) AS progress_rows,
           (SELECT COUNT(*) FROM bodies) AS bodies,
           (SELECT COALESCE(SUM(length(body)), 0) FROM bodies) AS body_bytes`,
      )
      .get() as Record<string, SQLOutputValue>;
    const now = Date.now();
    const expired = this.db
      .prepare(
        `SELECT COUNT(*) AS n FROM deliveries
          WHERE state = 'leased' AND (lease_expires_at IS NULL OR lease_expires_at <= ?)`,
      )
      .get(now) as Record<string, SQLOutputValue>;
    // Ready versions held back because the same node has an outstanding lease.
    const backlog = this.db
      .prepare(
        `SELECT COUNT(*) AS n FROM deliveries r
          WHERE r.state = 'ready'
            AND EXISTS (SELECT 1 FROM deliveries l
                         WHERE l.subscription_id = r.subscription_id
                           AND l.node = r.node AND l.state = 'leased')`,
      )
      .get() as Record<string, SQLOutputValue>;
    return {
      publishSeq,
      subscriptions: asNumber(counts.subscriptions),
      deliveryRows: asNumber(counts.delivery_rows),
      ready: asNumber(counts.ready),
      leased: asNumber(counts.leased),
      backlogged: asNumber(backlog.n),
      bodies: asNumber(counts.bodies),
      bodyBytes: asNumber(counts.body_bytes),
      bodyReferences: asNumber(counts.delivery_rows),
      progressRows: asNumber(counts.progress_rows),
      dataDirBytes: directoryBytes(this.dataDir),
      leaseMs: this.leaseMs,
      expiredLeases: asNumber(expired.n),
    };
  }

  progress(subscription: string): ProgressEntry[] {
    this.assertOpen();
    const id = assertName('subscription', subscription);
    const rows = this.db
      .prepare(
        'SELECT node, acked_seq, acked_at FROM progress WHERE subscription_id = ? ORDER BY node',
      )
      .all(id);
    return rows.map((r) => ({
      node: asString(r.node),
      ackedSeq: asNumber(r.acked_seq),
      ackedAt: asNumber(r.acked_at),
    }));
  }

  listSubscriptions(): SubscriptionInfo[] {
    this.assertOpen();
    const rows = this.db
      .prepare(
        `SELECT s.id, s.boundary_seq, s.created_at,
                (SELECT COUNT(*) FROM deliveries d
                  WHERE d.subscription_id = s.id AND d.state = 'ready') AS pending_nodes,
                (SELECT COUNT(*) FROM deliveries d
                  WHERE d.subscription_id = s.id AND d.state = 'leased') AS leased_nodes
           FROM subscriptions s
          ORDER BY s.created_at, s.id`,
      )
      .all();
    return rows.map((r) => ({
      subscription: asString(r.id),
      boundarySeq: asNumber(r.boundary_seq),
      createdAt: asNumber(r.created_at),
      pendingNodes: asNumber(r.pending_nodes),
      leasedNodes: asNumber(r.leased_nodes),
    }));
  }

  // ------------------------------------------------------------------ reaping

  /**
   * Drops bodies that no delivery row references and returns the space to the
   * filesystem.  What stays is exactly every version that can still be leased
   * or re-delivered; acked and coalesced-away versions are removed.  The live
   * set is bounded by (subscriptions x nodes), independent of how many times
   * publishers ran while consumers were away.
   */
  reclaim(): ReclaimResult {
    this.assertOpen();
    const beforeBytes = directoryBytes(this.dataDir);
    this.db.exec('BEGIN IMMEDIATE');
    let deleted = 0;
    try {
      const info = this.db
        .prepare(
          `DELETE FROM bodies
            WHERE NOT EXISTS (SELECT 1 FROM deliveries d WHERE d.seq = bodies.seq)`,
        )
        .run();
      deleted = Number(info.changes);
      this.db.exec('COMMIT');
    } catch (error) {
      safeRollback(this.db);
      throw error;
    }
    this.checkpoint();
    let freelist = this.freelistPages();
    let rounds = 0;
    while (freelist > 0 && rounds < 512) {
      this.db.exec('PRAGMA incremental_vacuum(4000)');
      const next = this.freelistPages();
      rounds += 1;
      if (next >= freelist) {
        freelist = next;
        break;
      }
      freelist = next;
    }
    this.checkpoint();
    return {
      bodiesDeleted: deleted,
      beforeBytes,
      afterBytes: directoryBytes(this.dataDir),
      freelistPages: this.freelistPages(),
    };
  }

  /** Removes body rows below `belowSeq` that no delivery row references. */
  private sweepBodies(belowSeq: number): void {
    this.db
      .prepare(
        `DELETE FROM bodies
          WHERE seq < ?
            AND NOT EXISTS (SELECT 1 FROM deliveries d WHERE d.seq = bodies.seq)`,
      )
      .run(belowSeq);
  }

  private dropBodyIfUnreferenced(seq: number): void {
    this.db
      .prepare(
        `DELETE FROM bodies
          WHERE seq = ?
            AND NOT EXISTS (SELECT 1 FROM deliveries d WHERE d.seq = bodies.seq)`,
      )
      .run(seq);
  }

  private freelistPages(): number {
    const row = this.db.prepare('PRAGMA freelist_count').get();
    return asNumber(row?.freelist_count);
  }

  private checkpoint(): void {
    try {
      const row = this.db.prepare('PRAGMA wal_checkpoint(TRUNCATE)').get();
      if (row && asNumber(row.busy) !== 0) {
        // A reader kept the WAL busy; try once more, then move on.
        this.db.prepare('PRAGMA wal_checkpoint(TRUNCATE)').get();
      }
    } catch {
      // Best effort: a failed checkpoint never harms correctness.
    }
  }
}

function clampLease(ms: number): number {
  if (!Number.isFinite(ms) || ms < MIN_LEASE_MS || ms > MAX_LEASE_MS) {
    throw new BusError(
      'INVALID_PARAMS',
      `leaseMs must be between ${MIN_LEASE_MS} and ${MAX_LEASE_MS}`,
    );
  }
  return Math.floor(ms);
}

function safeRollback(db: DatabaseSync): void {
  try {
    db.exec('ROLLBACK');
  } catch {
    // Transaction may already be gone.
  }
}

interface LockRecord {
  pid: number;
  host: string;
  startedAt: number;
  nonce: string;
}

/**
 * Takes an OS-level exclusive lock on a sidecar SQLite file.  SQLite's lock is
 * held by the file descriptor and released by the kernel when the process
 * exits for any reason (including SIGKILL), so it can never be fooled by PID
 * reuse the way a "is this pid alive?" check can.  Contention fails
 * immediately (busy_timeout = 0) rather than waiting.
 *
 * The transaction is held (and never committed) for the lifetime of the
 * store; the guard database therefore stays empty.
 */
function acquireGuard(guardPath: string): DatabaseSync {
  let guard: DatabaseSync;
  try {
    guard = new DatabaseSync(guardPath, { timeout: 0 });
  } catch (error) {
    throw new BusError(
      'DATA_DIR_LOCKED',
      `could not open ownership guard ${guardPath}: ${errorMessage(error)}`,
    );
  }
  try {
    guard.exec('PRAGMA busy_timeout = 0');
    // BEGIN EXCLUSIVE takes SQLite's exclusive file lock immediately; a second
    // connection (any process) gets SQLITE_BUSY instead of silently sharing.
    guard.exec('BEGIN EXCLUSIVE');
    return guard;
  } catch (error) {
    try {
      guard.close();
    } catch {
      // Already gone.
    }
    throw new BusError(
      'DATA_DIR_LOCKED',
      `data directory is already owned by a live process (${errorMessage(error)})`,
    );
  }
}

function releaseGuard(guard: DatabaseSync | null): void {
  if (!guard) return;
  try {
    guard.close();
  } catch {
    // Rolling back the empty transaction and closing is all that is needed;
    // the OS releases the lock either way.
  }
}

/** Writes the human-readable lock record, replacing a stale one atomically. */
function writeLockRecord(lockPath: string, nonce: string): void {
  const record: LockRecord = {
    pid: process.pid,
    host: os.hostname(),
    startedAt: Date.now(),
    nonce,
  };
  // We already hold the OS guard, so nobody else can be writing this file.
  writeFileSync(lockPath, `${JSON.stringify(record)}\n`);
}

/** Removes the lock record only if it still carries this owner's nonce. */
function removeLockRecordIfOurs(lockPath: string, nonce: string): void {
  try {
    const parsed = JSON.parse(readFileSync(lockPath, 'utf8')) as Partial<LockRecord>;
    if (parsed.nonce === nonce) rmSync(lockPath, { force: true });
  } catch {
    // Missing or not ours: leave it alone.
  }
}
