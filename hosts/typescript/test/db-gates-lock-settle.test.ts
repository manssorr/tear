import { describe, expect, test } from "bun:test";
import { DbGatesCore, type DbGatesOptions, type GatesClock } from "../src/db/gates.ts";
import type { SchedulerSettle } from "../src/index.ts";
import type { GatedConnection, LockProbe, StatementHandle } from "../src/db/types.ts";

/**
 * `lockSettleMs`: while a statement waits on a lock, a parked statement is released only after the
 * wait graph has not changed for that long. The gates run on a clock the test advances, so each
 * boundary is exact on a loaded machine. Each check runs `ROUNDS` times.
 */

const SETTLE = 60;
const GRACE = 30;
const ROUNDS = 20;
const TIMEOUT = { timeout: 30_000 };
/** Real macrotasks per fake millisecond: more than the gates need to poll and declare quiet. */
const TURNS = 25;

type Edge = readonly [string, string];

const CYCLE: Edge[] = [["a", "c"], ["c", "a"]];

/** A clock that moves only when the test calls `to`. Its timers fire in fake time. */
function fakeClock() {
  let now = 1_000;
  let lastId = 0;
  const timers = new Map<number, { readonly at: number; readonly run: () => void }>();
  const turns = async (): Promise<void> => {
    for (let i = 0; i < TURNS; i++) await new Promise((resolve) => setImmediate(resolve));
  };
  const clock: GatesClock = {
    now: () => now,
    setTimeout: (run, ms) => {
      timers.set(++lastId, { at: now + Math.max(1, ms), run });
      return lastId;
    },
    clearTimeout: (id) => void timers.delete(id as number),
  };
  return {
    clock,
    now: () => now,
    /** Lets the gates act at the present time, then moves one millisecond at a time up to `time`. */
    async to(time: number): Promise<void> {
      await turns();
      while (now < time) {
        now++;
        for (const [id, timer] of [...timers]) {
          if (timer.at > now) continue;
          timers.delete(id);
          timer.run();
        }
        await turns();
      }
    },
  };
}

type FakeClock = ReturnType<typeof fakeClock>;

/** A probe the test scripts. It records when it first returned each wait graph it was given. */
function scriptedProbe(clock: FakeClock) {
  let waiting: string[] = [];
  let edges: Edge[] = [];
  let swapping = false;
  let calls = 0;
  let version = 0;
  const seen = new Map<number, number>();
  let interrupted: number | undefined;
  const probe: LockProbe = {
    snapshot: async () => {
      if (!seen.has(version)) seen.set(version, clock.now());
      const reversed = swapping && ++calls % 2 === 0;
      return { waiting: new Set(waiting), edges: reversed ? [...edges].reverse() : [...edges] };
    },
    interrupt: async () => {
      interrupted ??= clock.now();
    },
    close: () => {},
  };
  return {
    probe,
    /** Sets what the next snapshots report, and returns the number to ask `seenAt` for. */
    report(nextWaiting: string[], nextEdges: Edge[] = []): number {
      waiting = nextWaiting;
      edges = nextEdges;
      return ++version;
    },
    /** From now on, every second snapshot lists the same edges in the opposite order. */
    swapEdgeOrder(): void {
      swapping = true;
    },
    seenAt: (graph: number): number => seen.get(graph)!,
    /** The fake time of the first interrupt, or undefined while there is none. */
    interruptedAt: (): number | undefined => interrupted,
  };
}

interface Sent {
  readonly handle: StatementHandle;
  /** The fake time the gates sent the statement at, or undefined while they hold it. */
  at(): number | undefined;
}

/** Connections on one scripted probe and one fake clock; each is named by its server id. */
function trial(opts: DbGatesOptions) {
  const clock = fakeClock();
  const gates = new DbGatesCore({ pollMs: 1, ioDeadlineMs: 1_000, deadlockGraceMs: GRACE, weightSettleMs: 0, ...opts }, clock.clock);
  gates.begin(undefined);
  const lock = scriptedProbe(clock);
  const open = (serverId: string): GatedConnection => gates.connection({ serverId: () => serverId, probe: lock.probe });

  const submit = (
    conn: GatedConnection,
    options: { sql?: string; gated?: boolean; onSend?: () => void } = {},
  ): Sent => {
    let at: number | undefined;
    const handle = conn.submit({
      sql: options.sql ?? "SELECT * FROM k FOR UPDATE",
      gated: options.gated ?? true,
      send: () => {
        at = clock.now();
        options.onSend?.();
      },
      fail: () => {},
    });
    return { handle, at: () => at };
  };

  /** Reports a wait graph and moves one millisecond, so that a poll has read it. */
  const show = async (waiting: string[], edges: Edge[] = []): Promise<number> => {
    const graph = lock.report(waiting, edges);
    await clock.to(clock.now() + 1);
    return lock.seenAt(graph);
  };

  return { gates, clock, lock, submit, show, open, a: open("a"), b: open("b"), c: open("c") };
}

type Trial = ReturnType<typeof trial>;

const BUDGET = 150;

/** `a` waits and `b` is held, from `first`. The hold's deadline is `first + BUDGET`. */
async function startHold(t: Trial) {
  t.open("d");
  const waiter = t.submit(t.a);
  const parked = t.submit(t.b);
  await t.clock.to(t.clock.now());
  const first = await t.show(["a"], [["a", "c"]]);
  return { waiter, parked, first, deadline: first + BUDGET, settle: settling(t) };
}

/** Moves to `end` while the one waiter changes its blocker every 10 ms, so the hold goes on. */
async function churn(t: Trial, first: number, end: number): Promise<void> {
  for (let time = first + 10; time < end; time += 10) {
    await t.clock.to(time);
    t.lock.report(["a"], [["a", (time - first) % 20 === 0 ? "c" : "d"]]);
  }
  await t.clock.to(end);
}

/** What `settle` has returned so far, so that a settle that never returns fails and does not hang. */
function settling(t: Trial) {
  const state: { outcome?: SchedulerSettle } = {};
  void t.gates.settle().then((outcome) => (state.outcome = outcome));
  return state;
}

async function inRounds(opts: DbGatesOptions, body: (t: Trial) => Promise<void>): Promise<void> {
  for (let round = 0; round < ROUNDS; round++) {
    const t = trial(opts);
    try {
      await body(t);
    } finally {
      t.gates.teardown();
    }
  }
}

/** `startHold`, then a cycle between `a` and `c` that is there at the hold's deadline. */
async function startCycleHold(t: Trial) {
  const hold = await startHold(t);
  await churn(t, hold.first, hold.deadline - 24);
  const other = t.submit(t.c, { gated: false });
  await t.show(["a", "c"], CYCLE);
  return { ...hold, other, extended: hold.deadline + GRACE };
}

/** The statement is held up to the millisecond before `time` and sent at `time`. */
async function expectSentAt(t: Trial, statement: Sent, time: number): Promise<void> {
  await t.clock.to(time - 1);
  expect(statement.at()).toBeUndefined();
  await t.clock.to(time);
  expect(statement.at()).toBe(time);
}

describe("DbGates lockSettleMs", () => {
  test(
    "a parked statement waits lockSettleMs from the first snapshot that shows a waiter",
    () =>
      // Catches: settle measured from release, not from the observed wait
      inRounds({ lockSettleMs: SETTLE }, async (t) => {
        t.submit(t.a);
        const parked = t.submit(t.b);
        // The server shows the wait late. Its one blocker is not tracked, so there is no edge.
        await t.clock.to(t.clock.now() + 30);
        const seen = await t.show(["a"]);
        await expectSentAt(t, parked, seen + SETTLE);
        expect(t.gates.takeEvents().filter((event) => event.name === "db.release")).toHaveLength(2);
      }),
    TIMEOUT,
  );

  test(
    "a second wait restarts the settle time",
    () =>
      // Catches: the clock starts with the first waiter and a later waiter does not restart it
      inRounds({ lockSettleMs: SETTLE }, async (t) => {
        t.submit(t.a);
        const parked = t.submit(t.b);
        await t.clock.to(t.clock.now());
        const first = await t.show(["a"]);
        // An ungated unit is sent at once, so it is in flight while `b` is held.
        t.submit(t.c, { gated: false });
        await t.clock.to(first + 40);
        const second = await t.show(["a", "c"]);
        await expectSentAt(t, parked, second + SETTLE);
      }),
    TIMEOUT,
  );

  test(
    "a waiter that changes blockers restarts the settle time",
    () =>
      // Catches: only the set of waiting statements restarts the clock, not the wait-for edges
      inRounds({ lockSettleMs: SETTLE }, async (t) => {
        t.submit(t.a);
        const parked = t.submit(t.b);
        await t.clock.to(t.clock.now());
        t.submit(t.c, { gated: false });
        const first = await t.show(["a", "c"], [["a", "x"], ["c", "z"]]);
        await t.clock.to(first + 40);
        const moved = await t.show(["a", "c"], [["a", "y"], ["c", "z"]]);
        await expectSentAt(t, parked, moved + SETTLE);
      }),
    TIMEOUT,
  );

  test(
    "the order of the edges in a snapshot does not restart the settle time",
    () =>
      // Catches: the edges are compared as a list, so each reordered snapshot is a change
      inRounds({ lockSettleMs: SETTLE }, async (t) => {
        t.submit(t.a);
        const parked = t.submit(t.b);
        await t.clock.to(t.clock.now());
        t.submit(t.c, { gated: false });
        t.lock.swapEdgeOrder();
        const first = await t.show(["a", "c"], [["a", "x"], ["c", "z"]]);
        await expectSentAt(t, parked, first + SETTLE);
      }),
    TIMEOUT,
  );

  test(
    "a transaction end that leaves the waits as they were does not restart the settle time",
    () =>
      // Catches: a statement marked waiting again after a COMMIT counts as a new wait
      inRounds({ lockSettleMs: SETTLE }, async (t) => {
        t.submit(t.a);
        const parked = t.submit(t.b);
        await t.clock.to(t.clock.now());
        const first = await t.show(["a"]);
        // Another connection commits every 5 ms while `b` is held.
        for (let time = first + 5; time < first + SETTLE; time += 5) {
          await t.clock.to(time);
          let commit: Sent | undefined;
          commit = t.submit(t.c, { sql: "COMMIT", gated: false, onSend: () => queueMicrotask(() => commit!.handle.done()) });
        }
        await expectSentAt(t, parked, first + SETTLE);
      }),
    TIMEOUT,
  );

  test(
    "with the default options a waiter holds nothing back",
    () =>
      // Catches: a default settle time above 0
      inRounds({}, async (t) => {
        t.submit(t.a);
        const parked = t.submit(t.b);
        await t.clock.to(t.clock.now());
        const first = await t.show(["a"]);
        expect(parked.at()).toBe(first);
      }),
    TIMEOUT,
  );

  test(
    "the settle time does not delay a release when no statement waits",
    () =>
      // Catches: the hold goes on after the last wait ended, because only the time of the last
      // change is checked and not whether a statement still waits
      inRounds({ lockSettleMs: SETTLE }, async (t) => {
        const first = t.submit(t.a);
        const parked = t.submit(t.b);
        await t.clock.to(t.clock.now());
        const seen = await t.show(["a"]);
        await t.clock.to(seen + 10);
        expect(parked.at()).toBeUndefined();
        t.lock.report([]);
        first.handle.done();
        await t.clock.to(t.clock.now());
        expect(parked.at()).toBe(seen + 10);
      }),
    TIMEOUT,
  );

  test(
    "a hold on a wait graph that keeps changing ends as no-quiet after ioDeadlineMs",
    () =>
      // Catches: each change restarts the settle time and nothing bounds the hold
      inRounds({ lockSettleMs: SETTLE, ioDeadlineMs: BUDGET }, async (t) => {
        t.open("d");
        t.submit(t.a);
        const parked = t.submit(t.b);
        await t.clock.to(t.clock.now());
        const first = await t.show(["a"], [["a", "c"]]);
        const settle = settling(t);
        for (let step = 1; step * 10 < BUDGET; step++) {
          await t.clock.to(first + step * 10);
          t.lock.report(["a"], [["a", step % 2 === 0 ? "c" : "d"]]);
        }
        await t.clock.to(first + BUDGET - 1);
        expect(settle.outcome).toBeUndefined();
        await t.clock.to(first + BUDGET);
        expect(settle.outcome).toMatchObject({ settled: false, reason: "io" });
        expect(settle.outcome!.pendingIo).toHaveLength(1);
        expect(settle.outcome!.pendingIo[0]).toMatch(
          /^c2: SELECT k FOR UPDATE is held by lockSettleMs.*c1: SELECT k FOR UPDATE waits on a lock held by c[34]/,
        );
        expect(parked.at()).toBeUndefined();
      }),
    TIMEOUT,
  );

  test(
    "the hold ends as no-quiet when two statements take turns to wait",
    () =>
      // Catches: the deadline is checked only before a hold sleep. One unit always runs, so the
      // gates never become quiet, and each wait that ends gives its statement a new I/O deadline.
      inRounds({ lockSettleMs: SETTLE, ioDeadlineMs: BUDGET }, async (t) => {
        t.submit(t.a);
        t.submit(t.b);
        await t.clock.to(t.clock.now());
        const first = await t.show(["a"]);
        t.submit(t.c, { gated: false });
        const settle = settling(t);
        for (let step = 1; step * 5 < BUDGET; step++) {
          await t.clock.to(first + step * 5);
          t.lock.report([step % 2 === 0 ? "a" : "c"]);
        }
        await t.clock.to(first + BUDGET);
        expect(settle.outcome).toMatchObject({ settled: false, reason: "io" });
        expect(settle.outcome!.pendingIo[0]).toMatch(/^c2: SELECT k FOR UPDATE is held by lockSettleMs/);
      }),
    TIMEOUT,
  );

  test(
    "each release gives the next hold a full deadline",
    () =>
      // Catches: the deadline is not cleared at a release, so short holds add up to a stall
      inRounds({ lockSettleMs: SETTLE, ioDeadlineMs: BUDGET }, async (t) => {
        const parked = [t.a, t.b, t.c, t.open("d")].map((conn) => t.submit(conn));
        await t.clock.to(t.clock.now());
        const settle = settling(t);
        const waiting: string[] = [];
        for (const [index, serverId] of ["a", "b", "c"].entries()) {
          waiting.push(serverId);
          const seen = await t.show([...waiting]);
          await expectSentAt(t, parked[index + 1]!, seen + SETTLE);
        }
        expect(settle.outcome).toBeUndefined();
      }),
    TIMEOUT,
  );

  test(
    "a wait that ended long ago does not turn a running statement into a stall",
    () =>
      // Catches: the deadline of the hold still applies when the wait graph stopped changing
      inRounds({ lockSettleMs: SETTLE, ioDeadlineMs: BUDGET }, async (t) => {
        const first = t.submit(t.a);
        const parked = t.submit(t.b);
        await t.clock.to(t.clock.now());
        const seen = await t.show(["a"]);
        const settle = settling(t);
        await t.clock.to(seen + 10);
        await t.show([]);
        // `a` runs again with its own I/O deadline, past the end of the hold's deadline.
        await t.clock.to(seen + BUDGET + 5);
        expect(settle.outcome).toBeUndefined();
        first.handle.done();
        await t.clock.to(t.clock.now());
        expect(parked.at()).toBe(seen + BUDGET + 5);
      }),
    TIMEOUT,
  );

  test(
    "a pause ends the deadline of the hold",
    () =>
      // Catches: the time between two requests counts against the hold
      inRounds({ lockSettleMs: SETTLE, ioDeadlineMs: BUDGET }, async (t) => {
        t.submit(t.a);
        const parked = t.submit(t.b);
        await t.clock.to(t.clock.now());
        const first = await t.show(["a"], [["a", "x"]]);
        t.gates.pause();
        await t.clock.to(first + 2 * BUDGET);
        const graph = t.lock.report(["a"], [["a", "y"]]);
        t.gates.resume();
        const settle = settling(t);
        await t.clock.to(t.clock.now() + 1);
        const moved = t.lock.seenAt(graph);
        await expectSentAt(t, parked, moved + SETTLE);
        expect(settle.outcome?.settled).not.toBe(false);
      }),
    TIMEOUT,
  );

  test(
    "no stall when the last wait ended just before the deadline of the hold",
    () =>
      // Catches: the stall is reported for a recent graph change although no statement waits
      inRounds({ lockSettleMs: SETTLE, ioDeadlineMs: BUDGET }, async (t) => {
        const { first, deadline, settle } = await startHold(t);
        await churn(t, first, deadline - 5);
        const ended = await t.show([]);
        await t.clock.to(deadline + 20);
        expect(settle.outcome).toBeUndefined();
        // The statement that runs again has its own I/O deadline, from the end of its wait.
        await t.clock.to(ended + BUDGET - 1);
        expect(settle.outcome).toBeUndefined();
        await t.clock.to(ended + BUDGET);
        expect(settle.outcome).toMatchObject({ reason: "io", pendingIo: ["c1: SELECT k FOR UPDATE"] });
      }),
    TIMEOUT,
  );

  test(
    "a due probe runs before the deadline of the hold is checked",
    () =>
      // Catches: the deadline is checked against the graph of the poll before
      inRounds({ lockSettleMs: SETTLE, ioDeadlineMs: BUDGET }, async (t) => {
        const { first, deadline, settle } = await startHold(t);
        await churn(t, first, deadline - 1);
        t.lock.report([]);
        await t.clock.to(deadline);
        expect(settle.outcome).toBeUndefined();
      }),
    TIMEOUT,
  );

  test(
    "an unrelated COMMIT before or after the deadlock reply gives the same result",
    async () => {
      // Catches: the extension depends on the cycle's start time, which a COMMIT clears
      for (const commitFirst of [true, false]) {
        await inRounds({ lockSettleMs: SETTLE, ioDeadlineMs: BUDGET }, async (t) => {
          const unrelated = t.open("e");
          const { waiter, parked, deadline, other, settle } = await startCycleHold(t);
          await t.clock.to(deadline + 2);
          const commit = async (): Promise<void> => {
            t.submit(unrelated, { sql: "COMMIT", gated: false }).handle.done();
            await t.clock.to(t.clock.now() + 2);
          };
          // The server breaks the deadlock: `a` gets the error, and `c` gets the lock.
          const reply = async (): Promise<void> => {
            t.lock.report([]);
            waiter.handle.done("40P01");
            other.handle.done();
            await t.clock.to(t.clock.now() + 2);
          };
          for (const step of commitFirst ? [commit, reply] : [reply, commit]) await step();
          parked.handle.done();
          await t.clock.to(t.clock.now() + 2);
          expect(settle.outcome).toMatchObject({ settled: true, reason: "idle" });
        });
      }
    },
    TIMEOUT,
  );

  test(
    "a cycle at the deadline of the hold that ends inside the extension is no stall",
    () =>
      // Catches: no probe at the extended deadline, so the stall rests on a cycle that has ended
      inRounds({ lockSettleMs: SETTLE, ioDeadlineMs: BUDGET }, async (t) => {
        const { extended, settle } = await startCycleHold(t);
        await t.clock.to(extended - 1);
        expect(settle.outcome).toBeUndefined();
        t.lock.report([]);
        await t.clock.to(extended + 20);
        expect(settle.outcome).toBeUndefined();
      }),
    TIMEOUT,
  );

  test(
    "a cycle that lasts past the extension is a stall at the extended deadline",
    () =>
      // Catches: the extension counted from the cycle's start, or a second extension
      inRounds({ lockSettleMs: SETTLE, ioDeadlineMs: BUDGET }, async (t) => {
        const { extended, settle } = await startCycleHold(t);
        await t.clock.to(extended - 1);
        expect(settle.outcome).toBeUndefined();
        await t.clock.to(extended);
        expect(settle.outcome).toMatchObject({ settled: false, reason: "io" });
        expect(settle.outcome!.pendingIo[0]).toMatch(/^c2: SELECT k FOR UPDATE is held by lockSettleMs/);
      }),
    TIMEOUT,
  );

  test(
    "a cycle that appears after the extended deadline gets no further extension",
    () =>
      // Catches: each cycle extends the deadline again
      inRounds({ lockSettleMs: SETTLE, ioDeadlineMs: BUDGET }, async (t) => {
        const { deadline, extended, settle } = await startCycleHold(t);
        await t.clock.to(deadline + 20);
        t.lock.report([]);
        await t.clock.to(extended + 5);
        expect(settle.outcome).toBeUndefined();
        await t.show(["a", "c"], CYCLE);
        expect(settle.outcome).toMatchObject({ settled: false, reason: "io" });
      }),
    TIMEOUT,
  );
});

describe("DbGates lockSettleMs with nothing parked", () => {
  const LONG = 100;

  /** The one waiter is not interrupted up to the millisecond before `time`, and is at `time`. */
  async function expectInterruptedAt(t: Trial, time: number): Promise<void> {
    await t.clock.to(time - 1);
    expect(t.lock.interruptedAt()).toBeUndefined();
    await t.clock.to(time);
    expect(t.lock.interruptedAt()).toBe(time);
  }

  test(
    "a lone waiter is not stuck before lockSettleMs",
    () =>
      // Catches: the waiter is timed out before a later statement can close a deadlock cycle
      inRounds({ lockSettleMs: LONG }, async (t) => {
        const waiter = t.submit(t.a);
        await t.clock.to(t.clock.now());
        const seen = await t.show(["a"]);
        await expectInterruptedAt(t, seen + LONG);
        expect(waiter.handle.timedOut()).toBe(true);
      }),
    TIMEOUT,
  );

  test(
    "with lockSettleMs 0 a lone waiter is stuck at the snapshot that shows it",
    () =>
      // Catches: the hold applies without the option, so MySQL waits too
      inRounds({ lockSettleMs: 0 }, async (t) => {
        t.submit(t.a);
        await t.clock.to(t.clock.now());
        const seen = await t.show(["a"]);
        expect(t.lock.interruptedAt()).toBe(seen);
      }),
    TIMEOUT,
  );

  test(
    "a wait graph that keeps changing defers the stuck decision for ioDeadlineMs at most",
    () =>
      // Catches: each change restarts the settle time and nothing bounds the hold
      inRounds({ lockSettleMs: LONG, ioDeadlineMs: BUDGET }, async (t) => {
        t.submit(t.a);
        await t.clock.to(t.clock.now());
        const first = await t.show(["a"], [["a", "c"]]);
        for (let time = first + 10; time < first + BUDGET; time += 10) {
          await t.clock.to(time);
          t.lock.report(["a"], [["a", (time - first) % 20 === 0 ? "c" : "d"]]);
        }
        await expectInterruptedAt(t, first + BUDGET);
      }),
    TIMEOUT,
  );

  test(
    "a release gives the next stuck decision a full hold",
    () =>
      // Catches: the start of the hold is kept across a release, so the next hold ends early
      inRounds({ lockSettleMs: LONG, ioDeadlineMs: BUDGET }, async (t) => {
        t.submit(t.a);
        await t.clock.to(t.clock.now());
        const first = await t.show(["a"]);
        const second = t.submit(t.b);
        await expectSentAt(t, second, first + LONG);
        const both = await t.show(["a", "b"]);
        await expectInterruptedAt(t, both + LONG);
      }),
    TIMEOUT,
  );

  test(
    "a completion gives the next stuck decision a full hold",
    () =>
      // Catches: the start of the hold is kept across a completion, so the next hold ends early
      inRounds({ lockSettleMs: LONG, ioDeadlineMs: BUDGET }, async (t) => {
        // Not gated: no release comes into play, only the completion of one of two waiters.
        const first = t.submit(t.a, { gated: false });
        t.submit(t.b, { gated: false });
        await t.clock.to(t.clock.now());
        const seen = await t.show(["a", "b"]);
        await t.clock.to(seen + 60);
        first.handle.done();
        const next = await t.show(["b"]);
        await expectInterruptedAt(t, next + LONG);
      }),
    TIMEOUT,
  );
});
