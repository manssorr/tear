/**
 * The lock probe the PostgreSQL proxy's gates poll: `pg_stat_activity` and `pg_blocking_pids`,
 * scoped to the proxy's own upstream backends, through one monitor connection of its own.
 *
 * The adapter registers each backend with `track` (its process id, as a string). A snapshot is one
 * statement and is not debounced: a row counts only if the server names a blocker, which drops the
 * rows a lock release leaves behind for a moment.
 *
 * `interrupt` is `pg_cancel_backend`. Unlike the MySQL `KILL QUERY`, the cancelled statement aborts
 * its transaction and releases all of its locks at once, as a PostgreSQL `lock_timeout` does. The
 * call resolves only when the function returned: a unit sent earlier can be cancelled instead.
 */
import { connectPostgres, PostgresServerError, type PostgresClient } from "./client.ts";
import type { LockProbe, LockSnapshot } from "../types.ts";

export interface ScopedLockProbe extends LockProbe {
  /** Starts watching a backend (its process id, as a string). */
  track(serverId: string): Promise<void>;
  /** Stops watching it (the session closed). */
  untrack(serverId: string): void;
}

export interface ScopedLockProbeOptions {
  /** The server's Unix socket. */
  readonly socketPath: string;
  /** A superuser: it sees every backend's waits and can cancel it. */
  readonly user: string;
}

const CLOSED = "scopedLockProbe: the probe is closed";
const BACKEND_ID = /^[1-9][0-9]*$/;
const LOCK_WAITS = "SELECT pid, pg_blocking_pids(pid) FROM pg_stat_activity WHERE wait_event_type = 'Lock'";

/**
 * Filters the rows of one snapshot, `[pid, blockers]` as text (`{1,2}`), to the tracked ids. A
 * blocker can be outside the tracked set: it still makes the row a wait, but gives no edge.
 */
export function trackedWaits(
  rows: ReadonlyArray<readonly (string | null)[]>,
  tracked: ReadonlySet<string>,
): LockSnapshot {
  const waiting = new Set<string>();
  const edges: Array<readonly [string, string]> = [];
  for (const [pid, blockers] of rows) {
    // A lock wait with no blocker is one the server is releasing.
    if (blockers === "{}" || !tracked.has(pid!)) continue;
    waiting.add(pid!);
    // The server can name one blocker twice: as a holder and as a waiter ahead in the queue.
    for (const blocker of new Set(blockers!.slice(1, -1).split(","))) {
      if (tracked.has(blocker)) edges.push([pid!, blocker]);
    }
  }
  return { waiting, edges };
}

export function scopedLockProbe(options: ScopedLockProbeOptions): ScopedLockProbe {
  return new ScopedProbe(options);
}

class ScopedProbe implements ScopedLockProbe {
  private readonly options: ScopedLockProbeOptions;
  private readonly tracked = new Set<string>();
  /** The open monitor, if there is one. */
  private monitor: PostgresClient | undefined;
  /** The end of the queue of monitor operations; undefined once `close` was called. */
  private tail: Promise<unknown> | undefined = Promise.resolve();

  constructor(options: ScopedLockProbeOptions) {
    this.options = options;
  }

  async track(serverId: string): Promise<void> {
    // The id goes into SQL text, so only digits can ever be tracked.
    if (!BACKEND_ID.test(serverId)) throw new Error(`scopedLockProbe: "${serverId}" is not a backend id`);
    this.tracked.add(serverId);
  }

  untrack(serverId: string): void {
    this.tracked.delete(serverId);
  }

  snapshot(): Promise<LockSnapshot> {
    return this.operation(async (monitor) => {
      const [result] = await monitor.query(LOCK_WAITS);
      return trackedWaits(result!.rows, this.tracked);
    });
  }

  async interrupt(serverId: string): Promise<void> {
    if (!this.tracked.has(serverId)) {
      throw new Error(`scopedLockProbe: does not track "${serverId}", so does not cancel it`);
    }
    await this.operation((monitor) => monitor.query("SELECT pg_cancel_backend(" + serverId + ")"));
  }

  close(): void {
    const tail = this.tail;
    if (tail === undefined) return;
    this.tail = undefined;
    // The operations already queued still need the monitor.
    void tail.then(() => this.monitor?.close());
  }

  /** Runs one monitor operation after the ones before it. */
  private operation<T>(work: (monitor: PostgresClient) => Promise<T>): Promise<T> {
    if (this.tail === undefined) return Promise.reject(new Error(CLOSED));
    const result = this.tail.then(() => this.attempt(work));
    this.tail = result.catch(() => {});
    return result;
  }

  private async attempt<T>(work: (monitor: PostgresClient) => Promise<T>): Promise<T> {
    const monitor = (this.monitor ??= await this.connect());
    try {
      return await work(monitor);
    } catch (error) {
      // A server error means the monitor is alive and answered. Anything else is its connection
      // dying, so open it again and retry one time.
      if (error instanceof PostgresServerError) throw error;
      this.monitor = undefined;
      await monitor.close();
      return work((this.monitor = await this.connect()));
    }
  }

  private connect(): Promise<PostgresClient> {
    return connectPostgres({ ...this.options, database: "postgres" });
  }
}
