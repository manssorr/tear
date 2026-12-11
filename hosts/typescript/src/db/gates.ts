/**
 * Statement-level gates for an app's database client (see `db/types.ts` for the adapter contract).
 *
 * Every gated statement that comes to rest at the head of its connection is a choice point on the
 * `db` decision stream: tear picks which one is sent next, so the interleaving of two transactions'
 * statements is scheduled, recorded, shrunk and replayed exactly. Statements that don't need to
 * wait (the next one on a free connection) are sent straight away, and protocol housekeeping is
 * never a choice point.
 *
 * The gates are a `HostScheduler` alongside the app's runtime scheduler. They don't run the app's
 * tasks: the app submits statements, the gates send at most one per connection at a time and use
 * the adapter's `LockProbe` to notice a sent statement blocked on a lock, so tear can release
 * another connection instead of hanging. Ids and labels come from the connection a statement
 * belongs to, never from the order statements arrived in.
 */
import { AsyncLocalStorage } from "node:async_hooks";
import type { HostScheduler, SchedulerSettle } from "../index.ts";
import type { Schedule, ScheduleLog } from "../protocol.ts";
import { StepScheduler, type StepSchedulerOptions } from "../schedule.ts";
import { raw, rawMacrotask } from "../system/raw.ts";
import { mysqlDialect } from "./mysql/sql.ts";
import type { ConnectionOptions, GatedConnection, LockProbe, LockSnapshot, SqlDialect, StatementHandle, Submission } from "./types.ts";

export { summarizeSql } from "./mysql/sql.ts";

/** Pseudo-connections (one per task name or gate name) number from here, clear of server connections. */
const PSEUDO_INDEX_BASE = 100_000;
const IDLE_QUIET_TURNS = 2;
const ACTIVE_QUIET_TURNS = 8;
const TEARDOWN_MESSAGE = "DbGates: the trial was torn down";
const ABORT_MESSAGE = "DbGates: the trial was aborted";
const CALL_TIMEOUT_ENV = "TEAR_CALL_TIMEOUT_MS";
/** Half of tear's 10 s default host call timeout. */
const DEFAULT_IO_DEADLINE_MS = 5_000;
export const DEFAULT_DEADLOCK_GRACE_MS = 250;

export interface DbGatesOptions extends StepSchedulerOptions {
  /** SQL text rules for every connection in these gates (default MySQL). */
  readonly dialect?: SqlDialect;
  /**
   * Real ms a released statement may stay in flight without the server reporting it waits on a
   * lock, before settle reports no-quiet. Default: half of tear's host call timeout
   * (`TEAR_CALL_TIMEOUT_MS`, 10 000 when unset, so 5 000), which becomes the 5 000 cap unless the
   * environment asks for a longer call timeout. A stuck statement is then named before the host
   * call times out.
   */
  readonly ioDeadlineMs?: number;
  /** When every in-flight statement waits on a lock and nothing else can run: "timeout" (default) ends one as a lock-wait timeout (tear chooses which), "fail" makes settle report no-quiet naming the blocked statements. */
  readonly onStuck?: "timeout" | "fail";
  /** Real ms between lock probes while statements are in flight (default 2). */
  readonly pollMs?: number;
  /**
   * Real ms the newest observed wait must age before a parked statement is released while two or
   * more statements wait (default 50). InnoDB publishes its CATS schedule weights asynchronously
   * within ~20 ms (spike S5); releasing sooner can grant a shared lock to a different waiter on
   * some runs, changing the grant order a replay expected.
   */
  readonly weightSettleMs?: number;
  /** Real ms a wait-for cycle may persist (the server is breaking a deadlock) before it counts as stuck (default 250; MySQL breaks a cycle in under 5 ms, spike S6). */
  readonly deadlockGraceMs?: number;
  /**
   * Real ms a parked statement is held while a lock wait exists, counted from the last observed
   * change of the wait-for edges or of the set of waiting statements (default 0: no hold).
   * PostgreSQL checks for a deadlock on a wall-clock timer (`deadlock_timeout`). The hold gives
   * the earlier waiters time to run that check before the next release can close the cycle, so
   * the server picks the same victim, the closer, on a replay (spike 09). It is in the host
   * (Ring 3), because only the gates choose when the next statement goes to the server.
   *
   * With nothing parked, the gates also end no waiter as a lock-wait timeout, and report no stuck
   * wait, until this time has passed. A statement that the app sends in that time can still close a
   * deadlock cycle. This hold ends after `ioDeadlineMs` at most, however the wait graph changes.
   *
   * A wait graph that keeps changing would hold a statement for ever, so the hold has one deadline
   * of `ioDeadlineMs` from the first time it blocks a release: past it, settle reports no-quiet.
   * With a wait-for cycle at the deadline, the deadline moves one time, `deadlockGraceMs` later.
   */
  readonly lockSettleMs?: number;
  /**
   * Real ms without gate activity that a driving request needs, on top of the turn rule, before it
   * counts as quiet (default 0: the turn rule alone; `postgresServer()` sets 50). Behind a wire
   * proxy, an actor's next statement crosses TCP after its reply and can arrive after the turns, so
   * a choice would miss it. The wire does not say whether another statement is coming. It is in the
   * host (Ring 3), because only the gates decide which statements a choice sees.
   *
   * Cost at 50 ms, measured with Prisma and a PostgreSQL relay: 51 to 54 ms median from reply to
   * choice, about 0.52 s for 10 choices. A statement that arrives later than the window still misses
   * its choice. When activity never leaves a window free, settle reports no-quiet after
   * `ioDeadlineMs` plus one window. With a wait-for cycle at that point, the bound moves one time,
   * `deadlockGraceMs` later. It must be a finite number of 0 or more. At 0 the gates neither read
   * the clock nor start a timer for it.
   */
  readonly quietWindowMs?: number;
}

/** The real time and timers the gates run on. Only `DbGatesCore` takes one. */
export interface GatesClock {
  /** Real ms, from any fixed start. */
  now(): number;
  setTimeout(run: () => void, ms: number): unknown;
  clearTimeout(timer: unknown): void;
}

const rawClock: GatesClock = {
  now: raw.dateNow,
  setTimeout: (run, ms) => raw.setTimeout(run, ms),
  clearTimeout: (timer) => raw.clearTimeout(timer as ReturnType<typeof raw.setTimeout>),
};

/** A step of the wall clock must not end or stretch a quiet window. */
const monotonicClock: GatesClock = { ...rawClock, now: raw.performanceNow };

/** One `takeEvents` entry: a statement or gate the gates released, saw waiting, or ended. */
export interface DbGateEvent {
  readonly name: "db.release" | "db.wait" | "db.done" | "db.timeout" | "db.gate";
  readonly data: { readonly label: string; readonly conn: string; readonly sql?: string; readonly error?: string };
}

type ItemState = "queued" | "parked" | "inflight" | "done" | "failed";

interface GatedItem {
  readonly kind: "statement" | "gate";
  readonly id: string;
  readonly label: string;
  readonly conn: ConnState;
  readonly gated: boolean;
  readonly sql?: string;
  state: ItemState;
  readonly submission?: Submission;
  resolveGate?: () => void;
  rejectGate?: (error: unknown) => void;
  /** The current lock probe says the server has this statement waiting. */
  waiting: boolean;
  /** The gates ended it as a lock-wait timeout; it waits for the server's error reply. */
  interrupted: boolean;
  timedOut: boolean;
  sentAt: number;
  /** When the probe first reported this statement waiting, or null when it is not waiting. */
  waitingSince: number | null;
  /** When `lockSettleMs` first held this parked statement back since the last release, or null. */
  heldSince: number | null;
  /** Whether a cycle moved the deadline of that hold. */
  holdExtended: boolean;
}

interface ConnState {
  readonly name: string;
  /** 1-based in registration order for server connections; pseudo-connections start at PSEUDO_INDEX_BASE. */
  readonly index: number;
  readonly probe?: LockProbe;
  readonly serverId?: () => string | undefined;
  readonly queue: GatedItem[];
  inflight: GatedItem | null;
  /** Gated submissions seen on this connection, for the deterministic choice-point id. */
  seq: number;
  closed: boolean;
}

interface TrackedIo {
  readonly key: string;
  readonly since: number;
  done: boolean;
}

type Outcome =
  | { readonly kind: "idle" }
  | { readonly kind: "io"; readonly pendingIo: string[] }
  | { readonly kind: "teardown" };

type QuietResult = { readonly kind: "quiet" } | { readonly kind: "paused" } | Outcome;

const messageOf = (err: unknown): string => (err instanceof Error ? err.message : String(err));

/** The default-order id of the `seq`-th gated submission on connection `index`. */
function chooseId(index: number, seq: number): string {
  return String(index * 1_000_000 + seq);
}

/** The default order between two gated items: ascending id (connection, then sequence). */
function byDefaultId(a: GatedItem, b: GatedItem): number {
  const x = BigInt(a.id);
  const y = BigInt(b.id);
  return x < y ? -1 : x > y ? 1 : 0;
}

/**
 * `DbGates` with its clock as an argument, so that a test of the gates can pass one it advances.
 * Apps use `DbGates`; `@tear/host/db` does not export this class.
 */
export class DbGatesCore implements HostScheduler {
  readonly stream = "db" as const;
  private readonly steps: StepScheduler;
  private readonly dialect: SqlDialect;
  private readonly ioDeadlineMs: number;
  private readonly onStuck: "timeout" | "fail";
  private readonly pollMs: number;
  private readonly weightSettleMs: number;
  private readonly deadlockGraceMs: number;
  private readonly lockSettleMs: number;
  private readonly quietWindowMs: number;
  private readonly clock: GatesClock;
  private readonly taskContext = new AsyncLocalStorage<string>();
  private readonly stallListeners = new Set<(outcome: SchedulerSettle | null) => void>();
  private readonly conns: ConnState[] = [];
  private readonly tracks = new Set<TrackedIo>();
  private events: DbGateEvent[] = [];
  /** Completions and waits seen since the last decision, in the order the server happened to answer. */
  private unordered: Array<{ readonly index: number; readonly event: DbGateEvent }> = [];
  private realCount = 0;
  private pseudoCount = 0;
  private activity = 0;
  private activityAt = 0;
  private activityWaiters: Array<() => void> = [];
  private readonly timerHandles = new Set<unknown>();
  private driver: Promise<Outcome> | null = null;
  private generation = 0;
  /** Bumped whenever a sent statement completes: a probe result from before then is stale. */
  private completionGen = 0;
  /** The completion generation the last applied probe snapshot started at. */
  private polledCompletionGen = 0;
  /** Whether the host is driving this step right now: no choice point is taken outside its log. */
  private driving = true;
  /**
   * Whether a read-only hook (observe, choices, check) is running. Its statements are released in
   * default order without a choice point, so a hook that reads through the app's own gated pool
   * (every model's `observe` does) finishes instead of hanging behind the pause, and nothing it
   * sends enters the step's decisions.
   */
  private observing = false;
  private lastEdges: ReadonlyArray<readonly [string, string]> = [];
  private cycle = false;
  private cycleSince: number | null = null;
  /** The waits the last snapshot showed, and when `lockSettleMs` last started over. */
  private lockWaiters: ReadonlySet<GatedItem> = new Set();
  private lockEdges: ReadonlySet<string> = new Set();
  private lockChangedAt = 0;
  /** When `lockSettleMs` first deferred a stuck decision since the last release or completion. */
  private stuckHeldSince: number | null = null;
  private tornDown = false;
  private aborted = false;
  private stalled = false;
  private readonly abortListeners = new Set<() => void>();

  constructor(opts: DbGatesOptions = {}, clock: GatesClock = (opts.quietWindowMs ?? 0) > 0 ? monotonicClock : rawClock) {
    this.steps = new StepScheduler(opts);
    this.dialect = opts.dialect ?? mysqlDialect;
    this.ioDeadlineMs = opts.ioDeadlineMs ?? defaultIoDeadlineMs(process.env);
    this.onStuck = opts.onStuck ?? "timeout";
    this.pollMs = opts.pollMs ?? 2;
    this.weightSettleMs = opts.weightSettleMs ?? 50;
    this.deadlockGraceMs = opts.deadlockGraceMs ?? DEFAULT_DEADLOCK_GRACE_MS;
    this.lockSettleMs = opts.lockSettleMs ?? 0;
    this.quietWindowMs = opts.quietWindowMs ?? 0;
    if (!Number.isFinite(this.quietWindowMs) || this.quietWindowMs < 0) {
      throw new Error(`tear: quietWindowMs must be a finite number of 0 or more, not ${this.quietWindowMs}`);
    }
    this.clock = clock;
  }

  /** Registers a physical connection; names it `c1`, `c2`, … in registration order. */
  connection(opts: ConnectionOptions): GatedConnection {
    if (this.tornDown) throw new Error(TEARDOWN_MESSAGE);
    const index = ++this.realCount;
    const conn: ConnState = {
      name: `c${index}`,
      index,
      probe: opts.probe,
      serverId: opts.serverId,
      queue: [],
      inflight: null,
      seq: 0,
      closed: false,
    };
    this.conns.push(conn);
    return {
      name: conn.name,
      submit: (submission) => this.submit(conn, submission),
      close: (error) => this.close(conn, error),
    };
  }

  /** An app-defined choice point, parked on the pseudo-connection for the current task (or its name). */
  reached(name: string): Promise<void> {
    if (this.tornDown) return Promise.reject(new Error(TEARDOWN_MESSAGE));
    if (this.aborted) return Promise.reject(new Error(ABORT_MESSAGE));
    const task = this.taskContext.getStore();
    const conn = this.pseudoConn(task === undefined ? `gate:${name}` : `task:${task}`);
    const seq = ++conn.seq;
    const item: GatedItem = {
      kind: "gate",
      id: chooseId(conn.index, seq),
      label: `gate:${name}`,
      conn,
      gated: true,
      state: "queued",
      waiting: false,
      interrupted: false,
      timedOut: false,
      sentAt: 0,
      waitingSince: null,
      heldSince: null,
      holdExtended: false,
      resolveGate: undefined,
      rejectGate: undefined,
    };
    const promise = new Promise<void>((resolve, reject) => {
      item.resolveGate = resolve;
      item.rejectGate = reject;
    });
    conn.queue.push(item);
    this.bump();
    this.advance(conn);
    this.emit({ name: "db.gate", data: { label: item.label, conn: conn.name } });
    this.kick();
    return promise;
  }

  /** Runs `fn` with `name` as its task: statements and gates it reaches carry the name in their label. */
  task<T>(name: string, fn: () => T): T {
    return this.taskContext.run(name, fn);
  }

  /** Tracks I/O the gates must wait for before any choice point (a connection handshake). */
  track<T>(key: string, work: PromiseLike<T>): Promise<T> {
    const tracked: TrackedIo = { key, since: this.clock.now(), done: false };
    this.tracks.add(tracked);
    this.bump();
    const promise = Promise.resolve(work);
    const finish = (): void => {
      if (tracked.done) return;
      tracked.done = true;
      this.tracks.delete(tracked);
      this.bump();
    };
    promise.then(finish, finish);
    return promise;
  }

  /**
   * A database backend ended, so the server freed its locks. As after a completion, no earlier lock
   * wait observation holds: the probes run again before the next choice.
   */
  locksReleased(): void {
    this.completionGen++;
    this.bump();
  }

  /**
   * Starts a step's state: connection ids number from 1 again and a previous step's wait edges
   * are forgotten. A step has several beginnings (its act, then its turn), and they share the
   * ids of every statement the step parked, so only this resets them.
   */
  beginStep(): void {
    for (const conn of this.conns) conn.seq = 0;
    this.stuckHeldSince = null;
    this.lastEdges = [];
    this.cycle = false;
    this.cycleSince = null;
  }

  /** Starts one request of a step (an act, then a turn or settle) with tear's `db` schedule. */
  begin(schedule: Schedule | undefined, continuation = false): void {
    this.steps.begin(schedule, continuation);
  }

  /**
   * Holds every choice point until `resume`: the host calls this when a request that drives the
   * step has replied, so a statement the app starts in the gap before the next request stays
   * parked. A decision taken then would be logged nowhere (the next request begins its own log)
   * and the step's token could not replay it.
   */
  pause(): void {
    this.driving = false;
    this.endHold();
  }

  /** Resumes choice points for the request that is driving the step now. */
  resume(): void {
    if (this.tornDown || this.aborted) return;
    this.driving = true;
    this.bump();
    this.kick();
  }

  /**
   * Starts a read-only hook. A statement it sends through the app's gated pool is released in
   * default order, without a `pick` and without a log entry, so the hook can read the state it
   * observes; a hook that runs before any request (open) or on a paused step is never a decision.
   */
  beginObserve(): void {
    if (this.tornDown || this.aborted) return;
    this.observing = true;
    this.bump();
    this.kick();
  }

  /** Ends a read-only hook; choice points stay held until the next request resumes them. */
  endObserve(): void {
    if (!this.observing) return;
    this.observing = false;
    this.driving = false;
    this.bump();
  }

  /**
   * Ends the trial's pending work without waiting for it: every queued or parked submission
   * fails, and each listener (the proxy drops its connections) runs once. A host's `close` can
   * then finish instead of waiting on a statement that is blocked in the server. Unlike
   * `teardown`, this leaves the gates able to tear down normally afterwards.
   */
  abort(): void {
    if (this.tornDown || this.aborted) return;
    this.aborted = true;
    this.driving = false;
    const error = new Error(ABORT_MESSAGE);
    for (const conn of this.conns) {
      for (const item of conn.queue.splice(0)) {
        item.state = "failed";
        if (item.kind === "gate") item.rejectGate?.(error);
        else item.submission?.fail(error);
      }
    }
    for (const listener of [...this.abortListeners]) {
      try {
        listener();
      } catch {
        // A listener only drops connections; the trial is ending either way.
      }
    }
    this.bump();
  }

  /**
   * Registers what releasing the trial's connections takes (the proxy drops them), run by
   * `abort`. Returns a function that unregisters the listener; a listener added after an abort
   * runs at once.
   */
  onAbort(listener: () => void): () => void {
    this.abortListeners.add(listener);
    if (this.aborted) listener();
    return () => {
      this.abortListeners.delete(listener);
    };
  }

  /** The step's decisions so far. */
  log(): ScheduleLog {
    return this.steps.log();
  }

  /**
   * Reports a lock wait the server shows right now. The host calls this at the end of an act so
   * the act's reply carries every wait the step made: the driver's own poll can fall on either
   * side of the reply, and a replay would then report the same wait in a different reply.
   */
  async flush(): Promise<void> {
    if (this.tornDown) return;
    if (this.inflightStatements().length === 0) return;
    await this.poll(this.generation);
  }

  /** Settles the gates: releases what tear picks, then waits until nothing is runnable. */
  async settle(): Promise<SchedulerSettle> {
    if (this.tornDown || this.aborted) return teardownSettle();
    if (!this.driving && !this.observing) return this.pausedSettle();
    const gen = this.generation;
    for (;;) {
      if (this.generation !== gen) return teardownSettle();
      if (!this.driving && !this.observing) return this.pausedSettle();
      const out = await this.driverFor(gen);
      if (out.kind === "teardown") return teardownSettle();
      if (out.kind === "io") return { settled: false, reason: "io", pendingIo: out.pendingIo, nextTimerNs: null };
      if (this.parkedItems().length > 0 || this.inflightStatements().length > 0 || this.tracks.size > 0) continue;
      return { settled: true, reason: "idle", pendingIo: [], nextTimerNs: null };
    }
  }

  /** Settle outside a host drive: no choice point may be taken, so pending work is reported. */
  private pausedSettle(): SchedulerSettle {
    const pending = [
      ...this.parkedItems().map((item) => item.label),
      ...this.inflightStatements().map((item) => item.label),
      ...[...this.tracks].map((tracked) => tracked.key),
    ];
    if (pending.length > 0) return { settled: false, reason: "io", pendingIo: pending, nextTimerNs: null };
    return { settled: true, reason: "idle", pendingIo: [], nextTimerNs: null };
  }

  /**
   * Watches for an outcome that can never settle: a statement unanswered past its I/O deadline,
   * or every in-flight statement waiting on a lock with `onStuck: "fail"`. The listener is
   * called once with that I/O outcome; an idle driver is never reported, so an app that is
   * merely busy between statements is not mistaken for a stuck one. If the condition clears
   * before the host acts on it, the listener is called again with `null`, so a healthy act is
   * not failed later. Returns a function that stops watching. A local host subscribes while an
   * act is pending, so a stuck statement fails the step as `no-quiet` before the host call
   * timeout.
   */
  onStall(listener: (outcome: SchedulerSettle | null) => void): () => void {
    this.stallListeners.add(listener);
    return () => {
      this.stallListeners.delete(listener);
    };
  }

  /** The events since the last call. */
  takeEvents(): DbGateEvent[] {
    this.flushUnordered();
    const out = this.events;
    this.events = [];
    return out;
  }

  /** Stops the driver, fails every queued submission and pending gate, and releases the probes. */
  teardown(): void {
    const first = !this.tornDown;
    this.tornDown = true;
    this.generation++;
    const error = new Error(TEARDOWN_MESSAGE);
    const interrupted: Array<{ probe: LockProbe; serverId: string }> = [];
    const probes = new Set<LockProbe>();
    for (const conn of this.conns) {
      conn.closed = true;
      if (conn.probe) probes.add(conn.probe);
      const inflight = conn.inflight;
      if (inflight) {
        if (inflight.waiting && conn.probe && conn.serverId) {
          const serverId = conn.serverId();
          if (serverId !== undefined) interrupted.push({ probe: conn.probe, serverId });
        }
        inflight.state = "done";
        conn.inflight = null;
      }
      for (const item of conn.queue.splice(0)) {
        item.state = "failed";
        if (item.kind === "gate") item.rejectGate?.(error);
        else item.submission?.fail(error);
      }
    }
    this.tracks.clear();
    this.stallListeners.clear();
    this.abortListeners.clear();
    this.events = [];
    this.unordered = [];
    this.lastEdges = [];
    this.cycle = false;
    this.cycleSince = null;
    this.completionGen++;
    this.clearTimers();
    this.bump();
    if (first) {
      for (const { probe, serverId } of interrupted) probe.interrupt(serverId).catch(() => {});
      for (const probe of probes) probe.close();
    }
    this.conns.length = 0;
  }

  // --- connections -------------------------------------------------------------------------

  private submit(conn: ConnState, submission: Submission): StatementHandle {
    const gatedSeq = submission.gated ? conn.seq + 1 : 0;
    if (submission.gated) conn.seq = gatedSeq;
    const task = this.taskContext.getStore();
    const summary = submission.sql === undefined ? "command" : this.dialect.summarizeSql(submission.sql);
    const item: GatedItem = {
      kind: "statement",
      id: chooseId(conn.index, gatedSeq),
      label: `${task === undefined ? "" : `${task} `}${conn.name}: ${summary}`,
      conn,
      gated: submission.gated,
      sql: submission.sql,
      state: "queued",
      submission,
      waiting: false,
      interrupted: false,
      timedOut: false,
      sentAt: 0,
      waitingSince: null,
      heldSince: null,
      holdExtended: false,
    };
    const handle: StatementHandle = {
      done: (error?: string) => this.complete(item, error),
      timedOut: () => item.timedOut,
    };
    if (conn.closed || this.tornDown || this.aborted) {
      item.state = "failed";
      submission.fail(new Error(this.aborted ? ABORT_MESSAGE : TEARDOWN_MESSAGE));
      return handle;
    }
    conn.queue.push(item);
    this.bump();
    this.advance(conn);
    this.kick();
    return handle;
  }

  private close(conn: ConnState, error: Error): void {
    conn.closed = true;
    for (const item of conn.queue.splice(0)) {
      item.state = "failed";
      if (item.kind === "gate") item.rejectGate?.(error);
      else item.submission?.fail(error);
    }
    this.bump();
  }

  /** Sends or parks the head of `conn` once its connection is free, in order. */
  private advance(conn: ConnState): void {
    while (conn.inflight === null && conn.queue.length > 0) {
      const head = conn.queue[0]!;
      if (head.gated) {
        if (head.state !== "parked") {
          head.state = "parked";
          this.bump();
        }
        return;
      }
      conn.queue.shift();
      this.sendItem(head);
      return;
    }
  }

  /** Sends a gated statement tear picked (or an ungated one that reached the head). */
  private sendItem(item: GatedItem): void {
    const conn = item.conn;
    item.state = "inflight";
    item.sentAt = this.clock.now();
    conn.inflight = item;
    if (item.gated) this.emit({ name: "db.release", data: eventData(item) });
    try {
      item.submission!.send();
    } catch (err) {
      this.complete(item, messageOf(err));
    }
  }

  private complete(item: GatedItem, error?: string): void {
    if (item.state !== "inflight") return;
    item.state = "done";
    item.waiting = false;
    item.waitingSince = null;
    this.stuckHeldSince = null;
    if (item.conn.inflight === item) item.conn.inflight = null;
    this.completionGen++;
    // A transaction end (as the dialect sees it) or a failed statement (a deadlock rolls the
    // transaction back) can have granted every lock: no earlier "waiting" observation holds, and a
    // statement that waited most of its deadline gets a fresh one to answer. Any other completion
    // leaves the other connections' waits as they are. Clearing them re-stamped a wait that was
    // already old as new, so every release paid weightSettleMs again while any statement waited: a
    // long transaction with two waiters ran at ~20 statements/s and crossed the host call timeout.
    // It also reset every in-flight statement's sentAt, which hid one that never answers from the
    // I/O deadline.
    if (error !== undefined || (item.sql !== undefined && this.dialect.endsTransaction(item.sql))) {
      const now = this.clock.now();
      for (const conn of this.conns) {
        if (conn.inflight === null) continue;
        conn.inflight.waiting = false;
        conn.inflight.waitingSince = null;
        conn.inflight.sentAt = now;
      }
      this.lastEdges = [];
      this.cycle = false;
      this.cycleSince = null;
    }
    this.emit(
      {
        name: "db.done",
        data: error === undefined ? eventData(item) : { ...eventData(item), error },
      },
      item.conn,
    );
    this.bump();
    this.advance(item.conn);
    this.kick();
  }

  /** Releases a parked statement or gate (step 2 of the driver loop). */
  private release(item: GatedItem): void {
    this.endHold();
    const conn = item.conn;
    if (conn.queue[0] === item) conn.queue.shift();
    else conn.queue.splice(conn.queue.indexOf(item), 1);
    if (item.kind === "gate") {
      item.state = "done";
      this.emit({ name: "db.release", data: { label: item.label, conn: conn.name } });
      this.bump();
      item.resolveGate?.();
      this.advance(conn);
      return;
    }
    this.sendItem(item);
  }

  private pseudoConn(key: string): ConnState {
    for (const conn of this.conns) if (!conn.serverId && conn.name === key) return conn;
    const conn: ConnState = {
      name: key,
      index: PSEUDO_INDEX_BASE + ++this.pseudoCount,
      queue: [],
      inflight: null,
      seq: 0,
      closed: false,
    };
    this.conns.push(conn);
    return conn;
  }

  // --- the driver ---------------------------------------------------------------------------

  private kick(): void {
    void this.driverFor(this.generation);
  }

  private driverFor(gen: number): Promise<Outcome> {
    if (this.driver !== null) return this.driver;
    let promise!: Promise<Outcome>;
    promise = (async () => {
      let out: Outcome;
      try {
        out = await this.loop(gen);
      } catch (err) {
        out = { kind: "io", pendingIo: [messageOf(err)] };
      }
      if (this.driver === promise) this.driver = null;
      if (out.kind === "io") {
        this.stalled = true;
        const outcome: SchedulerSettle = { settled: false, reason: "io", pendingIo: out.pendingIo, nextTimerNs: null };
        for (const listener of [...this.stallListeners]) listener(outcome);
      } else if (this.stalled) {
        // The condition that would never settle is gone (the statement answered, the wait ended,
        // or the host stopped driving): a host that is waiting to fail the act can drop it.
        this.stalled = false;
        for (const listener of [...this.stallListeners]) listener(null);
      }
      return out;
    })();
    this.driver = promise;
    return promise;
  }

  private async loop(gen: number): Promise<Outcome> {
    if (this.tornDown) return { kind: "teardown" };
    for (;;) {
      if (this.generation !== gen) return { kind: "teardown" };
      if (!this.driving && !this.observing) return { kind: "idle" };
      const quiet = await this.waitQuiet(gen);
      if (quiet.kind === "paused") return { kind: "idle" };
      if (quiet.kind !== "quiet") return quiet;
      if (!this.driving && !this.observing) return { kind: "idle" };
      this.flushUnordered();
      if (this.observing) {
        // A read-only hook's statements are released in default order at once: no pick, no
        // change point and no decision, so nothing it sends can enter the step's token or
        // consume the schedule's randomness.
        const ready = this.parkedItems();
        if (ready.length > 0) {
          for (const item of [...ready].sort(byDefaultId)) this.release(item);
          continue;
        }
        const blocked = this.waitingStatements();
        if (blocked.length > 0) {
          // Never manufacture a timeout while only observing: a genuine wait is named when its
          // deadline passes, not rewritten to a 1205 the schedule did not choose.
          const now = this.clock.now();
          const overdue = blocked.filter((item) => now - item.sentAt >= this.ioDeadlineMs);
          if (overdue.length > 0) {
            return { kind: "io", pendingIo: overdue.map((item) => this.waitDescription(item)) };
          }
          await this.waitActivityOr(this.pollMs);
          continue;
        }
      }
      // A completion may have released a lock another statement is marked waiting on. No pick or
      // stuck decision may rest on an observation from before it (see waitQuiet).
      if (
        this.inflightStatements().length > 0 &&
        this.waitingStatements().length > 0 &&
        this.completionGen !== this.polledCompletionGen
      ) {
        continue;
      }
      const parked = this.parkedItems();
      if (parked.length > 0) {
        const settle = this.weightSettleRemaining();
        if (settle > 0) {
          await this.waitActivityOr(settle);
          continue;
        }
        const hold = this.lockSettleRemaining();
        if (hold > 0) {
          const now = this.clock.now();
          // `waitQuiet`, which runs before each of these sleeps, checks the deadline that starts here.
          for (const item of parked) item.heldSince ??= now;
          // Sleep one poll interval at most, so that a change during the hold is seen when it occurs.
          await this.waitActivityOr(Math.min(hold, Math.max(1, this.pollMs)));
          continue;
        }
        const chosen = this.steps.pick(parked.map((item) => ({ id: item.id, label: item.label })));
        const item = parked.find((candidate) => candidate.id === chosen.id)!;
        this.release(item);
        continue;
      }
      // Nothing is parked, but the statement that closes a deadlock cycle may still be on its way.
      const hold = this.lockSettleRemaining();
      if (hold > 0) {
        const now = this.clock.now();
        this.stuckHeldSince ??= now;
        // A wait graph that keeps changing must not defer the decision for ever.
        if (now - this.stuckHeldSince < this.ioDeadlineMs) {
          await this.waitActivityOr(Math.min(hold, Math.max(1, this.pollMs)));
          continue;
        }
      }
      const waiting = this.waitingStatements();
      if (waiting.length > 0) {
        const out = await this.handleStuck(gen, waiting);
        if (out !== null) return out;
        continue;
      }
      if (this.inflightStatements().length > 0 || this.tracks.size > 0) continue;
      return { kind: "idle" };
    }
  }

  /**
   * Waits until every in-flight unit is done or a sent statement the server reports waiting, with
   * no wait-for cycle younger than the deadlock grace, and no activity for several raw macrotasks
   * and, in a driving request, for `quietWindowMs`. Polls the probes while statements are in flight.
   */
  private async waitQuiet(gen: number): Promise<QuietResult> {
    let seen = this.activity;
    let quiet = 0;
    let nextPoll = 0;
    // Only a window can keep this wait from its end, so at 0 the clock is not read for it.
    const bound = this.quietWindowMs > 0 ? { began: this.clock.now(), extended: false } : null;
    for (;;) {
      if (this.generation !== gen) return { kind: "teardown" };
      if (!this.driving && !this.observing) return { kind: "paused" };
      const units = this.units();
      const statements = this.inflightStatements().length;
      const now = this.clock.now();
      const overdue = units.filter((unit) => !unit.waiting && now - unit.since >= this.ioDeadlineMs);
      if (overdue.length > 0) return { kind: "io", pendingIo: overdue.map((unit) => unit.label) };
      // Before the probes: a stream of completions can make each probe stale and probe again.
      const restless = bound === null ? null : this.neverQuiet(bound, statements > 0 && now >= nextPoll);
      if (restless !== null) return { kind: "io", pendingIo: restless };
      // A completion since the last probe may have released a lock a statement is still marked
      // waiting on: an autocommit or multi-statement COMMIT, a DDL, `SET autocommit = 1`, a
      // RESET, a released user lock. Quiet, a release or a timeout must not rest on the old
      // observation, so probe again first. A still-waiting statement keeps its waitingSince
      // (poll only re-stamps a wait that has ended), and one that runs again gets a fresh
      // deadline. Skipping this poll let waitQuiet declare quiet with a waiter already running,
      // releasing a parked statement beside it or killing it with a false 1205.
      if (statements > 0 && this.waitingStatements().length > 0 && this.completionGen !== this.polledCompletionGen) {
        const out = await this.poll(gen);
        if (out.kind !== "ok") return out;
        nextPoll = this.clock.now() + this.pollMs;
        continue;
      }
      if (statements > 0 && now >= nextPoll) {
        const out = await this.poll(gen);
        if (out.kind !== "ok") return out;
        nextPoll = this.clock.now() + this.pollMs;
        continue;
      }
      // After the probes, so that it reads the current waits. Checked here, not at the hold's
      // sleep: while the waits keep changing, the gates may never become quiet again.
      const stalled = this.heldTooLong();
      if (stalled !== null) return { kind: "io", pendingIo: stalled };
      if (units.some((unit) => !unit.waiting)) {
        await this.waitActivityOr(statements === 0 ? this.pollMs : Math.max(0, nextPoll - now));
        continue;
      }
      if (this.cycleBlocked()) {
        await this.waitActivityOr(Math.max(0, nextPoll - this.clock.now()));
        continue;
      }
      const window = this.quietWindowRemaining();
      if (window > 0) {
        // One poll interval at most, so that probes, deadlines and a pause go on. The turns start
        // over: all of them must pass after the window.
        await this.waitActivityOr(Math.min(window, Math.max(1, this.pollMs)));
        quiet = 0;
        continue;
      }
      await rawMacrotask();
      if (this.generation !== gen) return { kind: "teardown" };
      if (this.activity !== seen) {
        seen = this.activity;
        quiet = 0;
        continue;
      }
      quiet++;
      if (quiet >= (units.length > 0 ? ACTIVE_QUIET_TURNS : IDLE_QUIET_TURNS)) return { kind: "quiet" };
    }
  }

  private async poll(
    gen: number,
  ): Promise<{ readonly kind: "ok" } | { readonly kind: "io"; readonly pendingIo: string[] } | { readonly kind: "teardown" }> {
    const probes = new Set<LockProbe>();
    for (const conn of this.conns) if (conn.probe !== undefined && conn.inflight !== null) probes.add(conn.probe);
    if (probes.size === 0) return { kind: "ok" };
    const before = this.completionGen;
    let snapshots: LockSnapshot[];
    try {
      snapshots = await Promise.all([...probes].map((probe) => probe.snapshot()));
    } catch (err) {
      return { kind: "io", pendingIo: [messageOf(err)] };
    }
    if (this.generation !== gen) return { kind: "teardown" };
    if (this.completionGen !== before) return { kind: "ok" };
    // This snapshot started at completion `before`: a completion after it makes it stale.
    this.polledCompletionGen = before;
    const waiting = new Set<string>();
    const edges: Array<readonly [string, string]> = [];
    for (const snapshot of snapshots) {
      for (const serverId of snapshot.waiting) waiting.add(serverId);
      for (const edge of snapshot.edges) edges.push([edge[0], edge[1]]);
    }
    for (const conn of this.conns) {
      const item = conn.inflight;
      if (item === null) continue;
      const serverId = conn.serverId?.();
      const was = item.waiting;
      item.waiting = !item.interrupted && serverId !== undefined && waiting.has(serverId);
      if (item.waiting && !was) {
        item.waitingSince = this.clock.now();
        this.emit({ name: "db.wait", data: eventData(item) }, conn);
      } else if (!item.waiting) {
        // A wait that ended (an autocommit statement or a DDL may have released its lock): the
        // statement runs again and gets a fresh I/O deadline from now.
        if (was) item.sentAt = this.clock.now();
        item.waitingSince = null;
      }
    }
    if (this.lockSettleMs > 0) this.noteWaitGraph(edges);
    this.lastEdges = edges;
    this.cycle = hasCycle(edges);
    if (!this.cycle) this.cycleSince = null;
    else if (this.cycleSince === null) this.cycleSince = this.clock.now();
    return { kind: "ok" };
  }

  private cycleBlocked(): boolean {
    return this.cycle && this.cycleSince !== null && this.clock.now() - this.cycleSince < this.deadlockGraceMs;
  }

  /**
   * How long the newest observed wait must still age before a release, while at least two statements
   * wait: the server publishes their CATS weights asynchronously (spike S5), and a release before
   * then can hand a queued lock to a different waiter on some runs.
   */
  private weightSettleRemaining(): number {
    if (this.weightSettleMs <= 0) return 0;
    const waiting = this.waitingStatements();
    if (waiting.length < 2) return 0;
    let newest = -Infinity;
    for (const item of waiting) newest = Math.max(newest, item.waitingSince ?? item.sentAt);
    const age = this.clock.now() - newest;
    return age >= this.weightSettleMs ? 0 : this.weightSettleMs - age;
  }

  /**
   * Starts the settle time over when a snapshot shows other waits than the one before. The
   * statements themselves are compared, not their `waiting` flags: a transaction end clears every
   * flag, and the same waits seen again are no change.
   */
  private noteWaitGraph(edges: ReadonlyArray<readonly [string, string]>): void {
    const waiters = new Set(this.waitingStatements());
    const members = new Set(edges.map((edge) => JSON.stringify(edge)));
    if (sameMembers(waiters, this.lockWaiters) && sameMembers(members, this.lockEdges)) return;
    this.lockWaiters = waiters;
    this.lockEdges = members;
    this.lockChangedAt = this.clock.now();
  }

  /** How long a parked statement must still be held while a statement waits on a lock. */
  private lockSettleRemaining(): number {
    if (this.lockSettleMs <= 0 || this.waitingStatements().length === 0) return 0;
    return Math.max(0, this.lockChangedAt + this.lockSettleMs - this.clock.now());
  }

  /**
   * The no-quiet report for parked statements that `lockSettleMs` has held for `ioDeadlineMs`, or
   * null. It is no stall when the hold no longer applies: no statement waits, or the wait graph
   * stopped changing. A statement that runs again then has its own I/O deadline.
   */
  private heldTooLong(): string[] | null {
    if (this.lockSettleRemaining() <= 0) return null;
    const now = this.clock.now();
    const held = this.parkedItems().filter((item) => {
      if (item.heldSince === null) return false;
      const deadline = item.heldSince + this.ioDeadlineMs;
      if (now < deadline) return false;
      // The server may be breaking this cycle. One extension, counted from the deadline and not
      // from the cycle's start, which any transaction end clears: no later event moves it.
      if (this.cycle) item.holdExtended = true;
      return now >= deadline + (item.holdExtended ? this.deadlockGraceMs : 0);
    });
    if (held.length === 0) return null;
    const blockers = this.inflightStatements()
      .map((item) => (item.waiting ? this.waitDescription(item) : `${item.label} is in flight`))
      .join("; ");
    return held.map((item) => `${item.label} is held by lockSettleMs while the lock waits keep changing: ${blockers}`);
  }

  private endHold(): void {
    this.stuckHeldSince = null;
    if (this.lockSettleMs <= 0) return;
    for (const item of this.parkedItems()) {
      item.heldSince = null;
      item.holdExtended = false;
    }
  }

  /** How long gate activity must still stay away. A read-only hook makes no choice, so none. */
  private quietWindowRemaining(): number {
    if (this.quietWindowMs <= 0 || this.observing) return 0;
    return Math.max(0, this.activityAt + this.quietWindowMs - this.clock.now());
  }

  /**
   * The no-quiet report for a wait for quiet that did not end, or null: short statements that each
   * meet their I/O deadline can restart the window for ever. The extra window is for a statement
   * that answers just inside its deadline. As for the `lockSettleMs` hold, a cycle at the bound
   * moves it one time by `deadlockGraceMs`, because the server may be breaking a deadlock.
   */
  private neverQuiet(wait: { readonly began: number; extended: boolean }, pollDue: boolean): string[] | null {
    if (this.observing) return null;
    const budget = this.ioDeadlineMs + this.quietWindowMs;
    const late = this.clock.now() - wait.began - budget;
    if (late < 0) return null;
    if (this.cycle) wait.extended = true;
    if (late < this.deadlockGraceMs) {
      if (wait.extended) return null;
      // A transaction end clears the cycle until the next snapshot: read that one first. Past the
      // grace this no longer delays the report, so completions that outrun the probes cannot.
      if (pollDue || this.completionGen !== this.polledCompletionGen) return null;
    }
    const pending = [...this.parkedItems(), ...this.units()].map((item) => item.label);
    const waited = Math.round(this.clock.now() - wait.began);
    return [`the database gates did not become quiet in ${waited} ms: ${pending.join(", ") || "activity does not stop"}`];
  }

  /** Step 3: every sent statement waits on a lock and nothing is runnable. */
  private async handleStuck(gen: number, waiting: readonly GatedItem[]): Promise<Outcome | null> {
    if (this.onStuck === "fail") {
      return { kind: "io", pendingIo: waiting.map((item) => this.waitDescription(item)) };
    }
    // Only a statement that can take a lock can be blocked on one (the dialect decides). A plain
    // read reported waiting is a probe false positive: timing it out would manufacture a lock
    // timeout in an app that never waited on a row.
    const candidates = waiting.filter((item) =>
      item.submission?.canWaitOnLock ?? (item.sql !== undefined && this.dialect.canWaitOnLock(item.sql)));
    if (candidates.length === 0) {
      return { kind: "io", pendingIo: waiting.map((item) => `${item.label} is marked waiting but its statement takes no lock`) };
    }
    const chosen = this.steps.pick(candidates.map((item) => ({ id: item.id, label: `timeout ${item.label}` })));
    const victim = candidates.find((item) => item.id === chosen.id)!;
    const conn = victim.conn;
    victim.timedOut = true;
    victim.interrupted = true;
    victim.waiting = false;
    victim.waitingSince = null;
    victim.sentAt = this.clock.now();
    this.cycle = false;
    this.cycleSince = null;
    this.lastEdges = [];
    this.emit({ name: "db.timeout", data: eventData(victim) });
    const serverId = conn.serverId?.();
    if (serverId === undefined || conn.probe === undefined) {
      return { kind: "io", pendingIo: [`${victim.label} has no server id to interrupt`] };
    }
    try {
      await conn.probe.interrupt(serverId);
    } catch (err) {
      return { kind: "io", pendingIo: [messageOf(err)] };
    }
    if (this.generation !== gen) return { kind: "teardown" };
    return null;
  }

  /** "c2: SELECT accounts FOR UPDATE waits on a lock held by c1", naming the holder where known. */
  private waitDescription(item: GatedItem): string {
    const serverId = item.conn.serverId?.();
    const holderId = serverId === undefined ? undefined : this.lastEdges.find(([waiter]) => waiter === serverId)?.[1];
    const holder = holderId === undefined ? undefined : this.conns.find((conn) => conn.serverId?.() === holderId);
    return `${item.label} waits on a lock${holder === undefined ? "" : ` held by ${holder.name}`}`;
  }

  // --- state helpers ------------------------------------------------------------------------

  private units(): Array<{ readonly label: string; readonly since: number; readonly waiting: boolean }> {
    const units: Array<{ label: string; since: number; waiting: boolean }> = [];
    for (const conn of this.conns) {
      const item = conn.inflight;
      if (item !== null) units.push({ label: item.label, since: item.sentAt, waiting: item.waiting && !item.interrupted });
    }
    for (const tracked of this.tracks) units.push({ label: tracked.key, since: tracked.since, waiting: false });
    return units;
  }

  private inflightStatements(): GatedItem[] {
    const items: GatedItem[] = [];
    for (const conn of this.conns) if (conn.inflight !== null) items.push(conn.inflight);
    return items;
  }

  private waitingStatements(): GatedItem[] {
    return this.inflightStatements().filter((item) => item.waiting && !item.interrupted);
  }

  private parkedItems(): GatedItem[] {
    const items: GatedItem[] = [];
    for (const conn of this.conns) for (const item of conn.queue) if (item.state === "parked") items.push(item);
    return items;
  }

  private bump(): void {
    this.activity++;
    if (this.quietWindowMs > 0) this.activityAt = this.clock.now();
    const waiters = this.activityWaiters;
    this.activityWaiters = [];
    for (const wake of waiters) wake();
  }

  /** Waits `ms` real milliseconds on the raw timer, or until the next activity. */
  private waitActivityOr(ms: number): Promise<void> {
    return new Promise<void>((resolve) => {
      let settled = false;
      const finish = (): void => {
        if (settled) return;
        settled = true;
        this.timerHandles.delete(timer);
        this.clock.clearTimeout(timer);
        resolve();
      };
      const timer = this.clock.setTimeout(finish, ms);
      this.timerHandles.add(timer);
      this.activityWaiters.push(finish);
    });
  }

  private clearTimers(): void {
    const waiters = this.activityWaiters;
    this.activityWaiters = [];
    for (const timer of this.timerHandles) this.clock.clearTimeout(timer);
    this.timerHandles.clear();
    for (const wake of waiters) wake();
  }

  private emit(event: DbGateEvent, conn?: ConnState): void {
    if (conn === undefined) {
      // A connection-less event (a release, a timeout, a gate) is not part of the unordered
      // batch: flush what the connections already answered first, so `db.gate` and `db.release`
      // keep their place after the events the schedule put before them.
      this.flushUnordered();
      this.events.push(event);
    } else {
      this.unordered.push({ index: conn.index, event });
    }
  }

  /**
   * Moves the completions and waits seen since the last decision into the trace, by connection:
   * two connections' replies can reach the client in either order, but the set of them between
   * two decisions is fixed by the schedule, so the trace stays the same on replay.
   */
  private flushUnordered(): void {
    if (this.unordered.length === 0) return;
    const batch = this.unordered;
    this.unordered = [];
    batch.sort((a, b) => a.index - b.index);
    for (const { event } of batch) this.events.push(event);
  }
}

/**
 * Orders an app's database statements, one at a time per connection, following tear's schedule on
 * the `db` stream. Register each physical connection with `connection`; the adapter hands every
 * command it would send to `GatedConnection.submit`. Statements and `reached` gates that are
 * ready to run are choice points, released one per `StepScheduler.pick`.
 */
export class DbGates extends DbGatesCore {
  constructor(options?: DbGatesOptions) {
    super(options);
  }
}

/** Makes a `DbGates`; sugar for `new DbGates(opts)`. */
export function dbGates(opts: DbGatesOptions = {}): DbGates {
  return new DbGates(opts);
}

/**
 * The default `ioDeadlineMs`: half the host call timeout tear is using, so a stuck statement
 * becomes a named no-quiet well before the host gives up on the call. An unset or invalid
 * `TEAR_CALL_TIMEOUT_MS` is tear's 10 s, giving the 5 s default; a longer one (the user asked for
 * more time) raises the bound with it.
 */
export function defaultIoDeadlineMs(env: Readonly<Record<string, string | undefined>>): number {
  const configured = env[CALL_TIMEOUT_ENV];
  if (configured === undefined) return DEFAULT_IO_DEADLINE_MS;
  const callTimeout = Number(configured);
  if (!Number.isFinite(callTimeout) || callTimeout <= 0) return DEFAULT_IO_DEADLINE_MS;
  return Math.max(1, Math.floor(callTimeout / 2));
}

function eventData(item: GatedItem): DbGateEvent["data"] {
  return item.sql === undefined
    ? { label: item.label, conn: item.conn.name }
    : { label: item.label, conn: item.conn.name, sql: item.sql };
}

function teardownSettle(): SchedulerSettle {
  return { settled: false, reason: "teardown", pendingIo: [], nextTimerNs: null };
}

function sameMembers<T>(a: ReadonlySet<T>, b: ReadonlySet<T>): boolean {
  if (a.size !== b.size) return false;
  for (const member of a) if (!b.has(member)) return false;
  return true;
}

/** Whether the wait-for edges contain a cycle (a deadlock the server is about to break). */
function hasCycle(edges: ReadonlyArray<readonly [string, string]>): boolean {
  const next = new Map<string, string[]>();
  for (const [waiter, holder] of edges) {
    const list = next.get(waiter);
    if (list === undefined) next.set(waiter, [holder]);
    else list.push(holder);
  }
  const visiting = new Set<string>();
  const done = new Set<string>();
  const visit = (node: string): boolean => {
    if (visiting.has(node)) return true;
    if (done.has(node)) return false;
    visiting.add(node);
    for (const holder of next.get(node) ?? []) if (visit(holder)) return true;
    visiting.delete(node);
    done.add(node);
    return false;
  };
  for (const node of next.keys()) if (visit(node)) return true;
  return false;
}
