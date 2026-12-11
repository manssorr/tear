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
 *
 * A cancel hits whatever its backend runs when it arrives, so it is bound to one registration of
 * that backend and is sent at most once. A reply that does not come within the deadline counts as
 * lost, so that `untrack` cannot wait for ever. A snapshot only reads, so it can run again on a new
 * monitor when the old one died. The deadline also bounds each connect of the monitor and each
 * snapshot: a server that stops answering cannot hold the gates' poll.
 */
import { raw } from "../../system/raw.ts";
import { defaultIoDeadlineMs } from "../gates.ts";
import { connectPostgres, PostgresServerError, type PostgresClient } from "./client.ts";
import type { LockProbe, LockSnapshot } from "../types.ts";

/** The reply to a sent cancel was lost: the server may still run it, now or later. */
export class CancelOutcomeUnknownError extends Error {
  override readonly name = "CancelOutcomeUnknownError";

  constructor(serverId: string, cause: unknown) {
    super(`scopedLockProbe: cancel of backend ${serverId}: outcome unknown, the reply was lost`, { cause });
  }
}

export interface ScopedLockProbe extends LockProbe {
  /**
   * Starts watching a backend (its process id, as a string), as a new registration. It resolves when
   * no cancel sent for an earlier registration of the id can still arrive: wait for it before the
   * session gets a statement.
   */
  track(serverId: string): Promise<void>;
  /**
   * Stops watching it (the session closed). A cancel not yet sent is dropped at once. It resolves
   * when a cancel already sent has been answered, or its reply was lost.
   */
  untrack(serverId: string): Promise<void>;
  /**
   * Cancels the statement of a tracked backend. "not sent" means that the registration ended before
   * the cancel's turn came, so nothing was cancelled.
   *
   * It rejects with `CancelOutcomeUnknownError` when the reply is lost. The cancel is not sent
   * again, and the server may still run it later, on whatever the backend runs then: the caller must
   * fail the trial and send that backend no further unit.
   */
  interrupt(serverId: string): Promise<"sent" | "not sent">;
  /** The interrupt for this backend, including time spent queued before the socket write. */
  pendingInterrupt(serverId: string): Promise<"sent" | "not sent"> | undefined;
  /** Breaks the cancel barrier when the trial itself is ending and no more units can run. */
  stopInterrupts(): void;
}

export interface ScopedLockProbeOptions {
  /** The server's Unix socket. */
  readonly socketPath: string;
  /** A superuser: it sees every backend's waits and can cancel it. */
  readonly user: string;
  /**
   * Real ms for each of: one snapshot with its connect, the connect for a cancel, and the reply of
   * a sent cancel. Defaults to the gates' I/O deadline.
   */
  readonly ioDeadlineMs?: number;
  /** The reply of a sent cancel was lost: end the session of this backend, so it gets no more units. */
  readonly onOutcomeUnknown?: (serverId: string) => void;
}

const CLOSED = "scopedLockProbe: the probe is closed";
const BACKEND_ID = /^[1-9][0-9]*$/;
// The lock manager says who waits. The wait_event_type column does not: a backend that waits on a
// lock drops it for a moment each time it wakes (its deadlock check, a signal).
const LOCK_WAITS = "SELECT pid, pg_blocking_pids(pid) FROM pg_stat_activity WHERE backend_type = 'client backend'";

/**
 * Filters the rows of one snapshot, `[pid, blockers]` as text (`{1,2}`), to the tracked ids. A
 * blocker can be outside the tracked set: it still makes the row a wait, but gives no edge.
 */
export function trackedWaits(
  rows: ReadonlyArray<readonly (string | null)[]>,
  tracked: Pick<ReadonlySet<string>, "has">,
): LockSnapshot {
  const waiting = new Set<string>();
  const edges: Array<readonly [string, string]> = [];
  for (const [pid, blockers] of rows) {
    // No blocker is no wait: the backend does not wait on a lock, or the server is releasing it.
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
  /** Backend id to its registration: a new value for each `track`. */
  private readonly tracked = new Map<string, symbol>();
  /** The last cancel written to the monitor. Operations run one at a time, so no other is on the way. */
  private cancel: { readonly serverId: string; readonly answered: Promise<void> } | undefined;
  private readonly interrupts = new Map<string, Promise<"sent" | "not sent">>();
  private stoppingInterrupts = false;
  private openingInterrupt: AbortController | undefined;
  /** The open monitor, if there is one. */
  private monitor: PostgresClient | undefined;
  /** Gives up the snapshot in flight. */
  private reading: AbortController | undefined;
  /** The end of the queue of monitor operations; undefined once `close` was called. */
  private tail: Promise<unknown> | undefined = Promise.resolve();

  constructor(options: ScopedLockProbeOptions) {
    this.options = options;
  }

  async track(serverId: string): Promise<void> {
    // The id goes into SQL text, so only digits can ever be tracked.
    if (!BACKEND_ID.test(serverId)) throw new Error(`scopedLockProbe: "${serverId}" is not a backend id`);
    this.tracked.set(serverId, Symbol());
    await this.sentCancel(serverId);
  }

  untrack(serverId: string): Promise<void> {
    this.tracked.delete(serverId);
    return this.sentCancel(serverId);
  }

  snapshot(): Promise<LockSnapshot> {
    return this.operation(() => {
      // close() may have come while this one waited its turn: it must not open a monitor then.
      if (this.tail === undefined) throw new Error(CLOSED);
      const reading = (this.reading = new AbortController());
      return this.bounded(reading, "give a snapshot", async (signal) => {
        const monitor = await this.open(signal);
        try {
          return await this.read(monitor, signal);
        } catch (error) {
          // A server error means the monitor is alive and answered. Anything else, short of giving
          // up, is its connection dying, so open it again and read one more time.
          if (signal.aborted || error instanceof PostgresServerError) throw error;
          await this.drop(monitor);
          return this.read(await this.open(signal), signal);
        }
      });
    });
  }

  async interrupt(serverId: string): Promise<"sent" | "not sent"> {
    const registration = this.tracked.get(serverId);
    if (registration === undefined) {
      throw new Error(`scopedLockProbe: does not track "${serverId}", so does not cancel it`);
    }
    const interrupt = this.operation(async () => {
      if (this.stoppingInterrupts || this.tracked.get(serverId) !== registration) return "not sent";
      const opening = (this.openingInterrupt = new AbortController());
      let monitor: PostgresClient;
      try {
        monitor = await this.bounded(opening, "connect", (signal) => this.open(signal));
      } finally {
        this.openingInterrupt = undefined;
      }
      // No await between this check and the write: an `untrack` finds one or the other.
      if (this.stoppingInterrupts || this.tracked.get(serverId) !== registration) return "not sent";
      const reply = monitor.query("SELECT pg_cancel_backend(" + serverId + ")");
      this.cancel = { serverId, answered: reply.then(ignore, ignore) };
      // Ring 3: this bounds the host's own wait for a server that stopped answering. The raw timer
      // runs in real time under tear's virtual clock too. Closing the monitor rejects the reply.
      const deadline = raw.setTimeout(() => void this.drop(monitor), this.deadlineMs);
      try {
        await reply;
      } catch (error) {
        if (error instanceof PostgresServerError) throw error;
        await this.drop(monitor);
        this.options.onOutcomeUnknown?.(serverId);
        throw new CancelOutcomeUnknownError(serverId, error);
      } finally {
        this.cancel = undefined;
        raw.clearTimeout(deadline);
      }
      return "sent";
    });
    this.interrupts.set(serverId, interrupt);
    try {
      return await interrupt;
    } finally {
      if (this.interrupts.get(serverId) === interrupt) this.interrupts.delete(serverId);
    }
  }

  pendingInterrupt(serverId: string): Promise<"sent" | "not sent"> | undefined {
    return this.interrupts.get(serverId);
  }

  stopInterrupts(): void {
    this.stoppingInterrupts = true;
    this.openingInterrupt?.abort(new Error(CLOSED));
    if (this.cancel !== undefined) void this.monitor?.close();
  }

  close(): void {
    const tail = this.tail;
    if (tail === undefined) return;
    this.tail = undefined;
    // Nothing reads a snapshot any more, so one that still waits must not keep the monitor open.
    this.reading?.abort(new Error(CLOSED));
    // The operations already queued still need the monitor.
    void tail.then(() => this.monitor?.close());
  }

  /** Resolves when the cancel sent for this id, if there is one, was answered or lost. */
  private sentCancel(serverId: string): Promise<void> {
    return this.cancel?.serverId === serverId ? this.cancel.answered : Promise.resolve();
  }

  /** Runs one monitor operation after the ones before it. */
  private operation<T>(work: () => Promise<T>): Promise<T> {
    if (this.tail === undefined) return Promise.reject(new Error(CLOSED));
    const result = this.tail.then(work);
    this.tail = result.catch(ignore);
    return result;
  }

  private get deadlineMs(): number {
    return this.options.ioDeadlineMs ?? defaultIoDeadlineMs(process.env);
  }

  /** Runs `work` with a signal that `giveUp` aborts, also at the deadline. */
  private async bounded<T>(giveUp: AbortController, what: string, work: (signal: AbortSignal) => Promise<T>): Promise<T> {
    const ms = this.deadlineMs;
    // Ring 3: this bounds the host's own wait for a server that stopped answering. The raw timer
    // runs in real time under tear's virtual clock too.
    const deadline = raw.setTimeout(
      () => giveUp.abort(new Error(`scopedLockProbe: the monitor did not ${what} in ${ms} ms`)),
      ms,
    );
    try {
      return await work(giveUp.signal);
    } catch (error) {
      // Say why it was given up, not what the closed socket saw.
      giveUp.signal.throwIfAborted();
      throw error;
    } finally {
      raw.clearTimeout(deadline);
    }
  }

  private async open(signal: AbortSignal): Promise<PostgresClient> {
    const { socketPath, user } = this.options;
    return (this.monitor ??= await connectPostgres({ socketPath, user, database: "postgres", signal }));
  }

  /** Forgets a monitor that died, so that the next use opens a new one. */
  private async drop(monitor: PostgresClient): Promise<void> {
    this.monitor = undefined;
    await monitor.close();
  }

  private async read(monitor: PostgresClient, signal: AbortSignal): Promise<LockSnapshot> {
    const giveUp = () => void this.drop(monitor);
    signal.addEventListener("abort", giveUp);
    try {
      signal.throwIfAborted();
      const [result] = await monitor.query(LOCK_WAITS);
      return trackedWaits(result!.rows, this.tracked);
    } finally {
      signal.removeEventListener("abort", giveUp);
    }
  }
}

function ignore(): void {}
