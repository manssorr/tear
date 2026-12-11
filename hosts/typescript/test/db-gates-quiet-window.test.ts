import { describe, expect, test } from "bun:test";
import { DbGatesCore, type DbGatesOptions, type GatesClock } from "../src/db/gates.ts";
import type { SchedulerSettle } from "../src/index.ts";
import type { GatedConnection, LockProbe, StatementHandle } from "../src/db/types.ts";

/**
 * `quietWindowMs`: the gates choose only after that long without gate activity. The gates run on a
 * clock the test advances, so a "late" submission and each boundary are exact on a loaded machine.
 * Each check runs `ROUNDS` times.
 */

const WINDOW = 20;
const BUDGET = 150;
const ROUNDS = 20;
const TIMEOUT = { timeout: 30_000 };
/** Real macrotasks per fake millisecond: more than the gates need to poll and declare quiet. */
const TURNS = 25;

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

interface Sent {
  readonly handle: StatementHandle;
  /** The fake time the gates sent the statement at, or undefined while they hold it. */
  at(): number | undefined;
}

/** Connections on one scripted probe and one fake clock; each is named by its server id. */
function trial(opts: DbGatesOptions) {
  const clock = fakeClock();
  const gates = new DbGatesCore({ pollMs: 1, ioDeadlineMs: 1_000, weightSettleMs: 0, ...opts }, clock.clock);
  gates.begin(undefined);
  let waiting: string[] = [];
  let edges: Array<readonly [string, string]> = [];
  let polls = 0;
  const probe: LockProbe = {
    snapshot: async () => {
      polls++;
      return { waiting: new Set(waiting), edges };
    },
    interrupt: async () => {},
    close: () => {},
  };
  const open = (serverId: string): GatedConnection => gates.connection({ serverId: () => serverId, probe });
  const submit = (conn: GatedConnection, gated = true, sql = "SELECT * FROM k FOR UPDATE"): Sent => {
    let at: number | undefined;
    const handle = conn.submit({
      sql,
      gated,
      send: () => void (at = clock.now()),
      fail: () => {},
    });
    return { handle, at: () => at };
  };
  return {
    gates,
    clock,
    submit,
    open,
    /** Sets which connections the next snapshots report as waiting on a lock, and for whom. */
    report: (next: string[], nextEdges: Array<readonly [string, string]> = []) => {
      waiting = next;
      edges = nextEdges;
    },
    polls: () => polls,
    a: open("a"),
    b: open("b"),
  };
}

type Trial = ReturnType<typeof trial>;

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

/** What `settle` has returned so far, so that a settle that never returns fails and does not hang. */
function settling(t: Trial) {
  const state: { outcome?: SchedulerSettle } = {};
  void t.gates.settle().then((outcome) => (state.outcome = outcome));
  return state;
}

/**
 * Actor `a` runs one unit. Its reply arrives, it submits its next unit at once, and actor `b`
 * submits its first unit 5 ms later. Returns the two units and the time of the reply.
 */
async function lateSecondActor(t: Trial) {
  const first = t.submit(t.a);
  await t.clock.to(t.clock.now() + WINDOW);
  expect(first.at()).toBe(t.clock.now());
  first.handle.done();
  const replied = t.clock.now();
  const next = t.submit(t.a);
  await t.clock.to(replied + 5);
  const late = t.submit(t.b);
  return { next, late, replied };
}

const GRACE = 30;
/** When the never-quiet bound ends a wait that began at 0. */
const CAP = BUDGET + WINDOW;

/** `a` and `b` wait on each other, as the server shows it before it breaks the deadlock. */
function deadlock(t: Trial) {
  const first = t.submit(t.a, false);
  const second = t.submit(t.b, false);
  t.report(["a", "b"], [["a", "b"], ["b", "a"]]);
  return { first, second };
}

/** One short ungated unit after another on `conn`, up to `end`, so that no window is ever free. */
async function stream(t: Trial, conn: GatedConnection, start: number, end: number): Promise<void> {
  let unit = t.submit(conn, false);
  for (let time = start + 10; time < end; time += 10) {
    await t.clock.to(time);
    unit.handle.done();
    unit = t.submit(conn, false);
  }
  await t.clock.to(end);
}

/** A clock that counts how often the gates read it. */
function countingClock() {
  let reads = 0;
  const clock: GatesClock = {
    now: () => {
      reads++;
      return 1_000;
    },
    setTimeout: () => 0,
    clearTimeout: () => {},
  };
  return { clock, reads: () => reads };
}

describe("DbGates quietWindowMs", () => {
  test(
    "at 0 the gates read the clock as often as without a window",
    async () => {
      // Catches: a window path reads the clock at 0, which changes what MySQL runs
      for (let round = 0; round < ROUNDS; round++) {
        for (const options of [{}, { quietWindowMs: 0 }]) {
          const paused = countingClock();
          const held = new DbGatesCore(options, paused.clock);
          held.pause();
          const conn = held.connection({
            serverId: () => "a",
            probe: { snapshot: async () => ({ waiting: new Set(), edges: [] }), interrupt: async () => {}, close: () => {} },
          });
          conn.submit({ sql: "SELECT 1", gated: true, send: () => {}, fail: () => {} });
          expect(paused.reads()).toBe(0);
          held.teardown();

          const idle = countingClock();
          const gates = new DbGatesCore(options, idle.clock);
          expect(await gates.settle()).toMatchObject({ settled: true });
          expect(idle.reads()).toBe(2);
          gates.teardown();
        }
      }
    },
    TIMEOUT,
  );

  test("refuses a window that is not a finite number of 0 or more", () => {
    // Catches: a negative or non-finite window is accepted and picks the monotonic clock
    for (const quietWindowMs of [-1, Number.NaN, Number.POSITIVE_INFINITY]) {
      expect(() => new DbGatesCore({ quietWindowMs })).toThrow(/^tear: quietWindowMs/);
    }
    for (const quietWindowMs of [0, 0.5, 50]) new DbGatesCore({ quietWindowMs }).teardown();
  });

  test(
    "a deadlock that the server breaks after the never-quiet bound is no stall",
    () =>
      // Catches: the never-quiet bound cuts the deadlock grace short
      inRounds({ quietWindowMs: WINDOW, ioDeadlineMs: 40, deadlockGraceMs: 250 }, async (t) => {
        const start = t.clock.now();
        const { first, second } = deadlock(t);
        const settle = settling(t);
        await t.clock.to(start + 80);
        expect(settle.outcome).toBeUndefined();
        t.report([]);
        first.handle.done("40P01");
        second.handle.done();
        await t.clock.to(start + 80 + WINDOW);
        expect(settle.outcome).toMatchObject({ settled: true, reason: "idle" });
      }),
    TIMEOUT,
  );

  test(
    "a cycle at the never-quiet bound moves it by deadlockGraceMs one time",
    () =>
      // Catches: a cycle that stays moves the bound again and again
      inRounds({ quietWindowMs: WINDOW, ioDeadlineMs: BUDGET, deadlockGraceMs: GRACE }, async (t) => {
        const start = t.clock.now();
        const parked = t.submit(t.open("p"));
        deadlock(t);
        const settle = settling(t);
        await stream(t, t.open("c"), start, start + CAP + GRACE - 1);
        expect(settle.outcome).toBeUndefined();
        await t.clock.to(start + CAP + GRACE);
        expect(settle.outcome).toMatchObject({ settled: false, reason: "io" });
        expect(settle.outcome!.pendingIo[0]).toMatch(/did not become quiet/);
        expect(parked.at()).toBeUndefined();
      }),
    TIMEOUT,
  );

  test(
    "an unrelated COMMIT just before the never-quiet bound does not hide the cycle",
    () =>
      // Catches: the bound reads the cycle that a COMMIT cleared, before the next probe
      inRounds({ quietWindowMs: WINDOW, ioDeadlineMs: BUDGET, deadlockGraceMs: GRACE, pollMs: 5 }, async (t) => {
        const start = t.clock.now();
        const unrelated = t.open("e");
        deadlock(t);
        const settle = settling(t);
        await stream(t, t.open("c"), start, start + CAP - 1);
        t.submit(unrelated, false, "COMMIT").handle.done();
        await t.clock.to(start + CAP + 5);
        expect(settle.outcome).toBeUndefined();
      }),
    TIMEOUT,
  );

  test(
    "a unit that arrives inside the window is a candidate of the next choice",
    () =>
      // Catches: the window is ignored, so the gates choose before the second actor's unit arrives
      inRounds({ quietWindowMs: WINDOW }, async (t) => {
        const { replied } = await lateSecondActor(t);
        await t.clock.to(replied + 5 + WINDOW);
        expect(t.gates.log().decisions.map((decision) => decision.runnable)).toEqual([["1000002", "2000001"]]);
      }),
    TIMEOUT,
  );

  test(
    "with the default options the choice comes before the late unit",
    () =>
      // Catches: the shared gates get a window above 0, which changes MySQL
      inRounds({}, async (t) => {
        const first = t.submit(t.a);
        await t.clock.to(t.clock.now());
        expect(first.at()).toBe(t.clock.now());
        first.handle.done();
        const replied = t.clock.now();
        const next = t.submit(t.a);
        await t.clock.to(replied + 5);
        t.submit(t.b);
        expect(next.at()).toBe(replied);
        expect(t.gates.log().decisions).toEqual([]);
      }),
    TIMEOUT,
  );

  test(
    "a new submission starts the window again",
    () =>
      // Catches: quiet window not restarted by new activity
      inRounds({ quietWindowMs: WINDOW }, async (t) => {
        const start = t.clock.now();
        const first = t.submit(t.a);
        await t.clock.to(start + 15);
        t.submit(t.b);
        await t.clock.to(start + 15 + WINDOW - 1);
        expect(first.at()).toBeUndefined();
        await t.clock.to(start + 15 + WINDOW);
        expect(first.at()).toBe(start + 15 + WINDOW);
      }),
    TIMEOUT,
  );

  test(
    "with no late activity a choice costs one window",
    () =>
      // Catches: the window runs again after it expired, or one window per turn
      inRounds({ quietWindowMs: WINDOW }, async (t) => {
        const start = t.clock.now();
        const first = t.submit(t.a);
        await t.clock.to(start + WINDOW);
        expect(first.at()).toBe(start + WINDOW);
        first.handle.done();
        const second = t.submit(t.a);
        await t.clock.to(start + 2 * WINDOW);
        expect(second.at()).toBe(start + 2 * WINDOW);
      }),
    TIMEOUT,
  );

  test(
    "the probe is polled during the window and a lock wait lets the gates choose",
    () =>
      // Catches: the window is one sleep with no poll, so a lock wait is seen only after it
      inRounds({ quietWindowMs: WINDOW }, async (t) => {
        const holder = t.submit(t.a);
        await t.clock.to(t.clock.now() + WINDOW);
        expect(holder.at()).toBe(t.clock.now());
        const parked = t.submit(t.b);
        const start = t.clock.now();
        await t.clock.to(start + 5);
        t.report(["a"]);
        const polls = t.polls();
        await t.clock.to(start + WINDOW - 1);
        expect(t.polls() - polls).toBeGreaterThanOrEqual(WINDOW - 8);
        expect(parked.at()).toBeUndefined();
        await t.clock.to(start + WINDOW);
        expect(parked.at()).toBe(start + WINDOW);
      }),
    TIMEOUT,
  );

  test(
    "a wait that ends during the window stops the choice",
    () =>
      // Catches: after the window, the choice rests on the waits seen when the window started
      inRounds({ quietWindowMs: WINDOW }, async (t) => {
        const holder = t.submit(t.a);
        await t.clock.to(t.clock.now() + WINDOW);
        t.report(["a"]);
        const parked = t.submit(t.b);
        const start = t.clock.now();
        await t.clock.to(start + 10);
        t.report([]);
        await t.clock.to(start + 30);
        expect(parked.at()).toBeUndefined();
        holder.handle.done();
        await t.clock.to(start + 30 + WINDOW);
        expect(parked.at()).toBe(start + 30 + WINDOW);
      }),
    TIMEOUT,
  );

  test(
    "a read-only observation does not wait for the window",
    () =>
      // Catches: the window also delays the statements of a read-only hook
      inRounds({ quietWindowMs: WINDOW }, async (t) => {
        t.gates.beginObserve();
        const read = t.submit(t.a);
        await t.clock.to(t.clock.now());
        expect(read.at()).toBe(t.clock.now());
      }),
    TIMEOUT,
  );

  test(
    "a statement stream that never leaves a window free ends as no-quiet",
    () =>
      // Catches: the window restarts for ever and the parked statement is never chosen or reported
      inRounds({ quietWindowMs: WINDOW, ioDeadlineMs: BUDGET }, async (t) => {
        const start = t.clock.now();
        const parked = t.submit(t.a);
        let unit = t.submit(t.b, false);
        const settle = settling(t);
        // One short ungated unit after another: each one is well inside its own I/O deadline.
        for (let time = start + 10; time < start + BUDGET + WINDOW; time += 10) {
          await t.clock.to(time);
          unit.handle.done();
          unit = t.submit(t.b, false);
        }
        await t.clock.to(start + BUDGET + WINDOW - 1);
        expect(settle.outcome).toBeUndefined();
        await t.clock.to(start + BUDGET + WINDOW);
        expect(settle.outcome).toMatchObject({ settled: false, reason: "io" });
        expect(settle.outcome!.pendingIo[0]).toMatch(/did not become quiet.*c1: SELECT k FOR UPDATE/);
        expect(parked.at()).toBeUndefined();
      }),
    TIMEOUT,
  );

  test(
    "statements that take turns to wait before the first choice end as no-quiet",
    async () => {
      // Catches: the stall is bounded only by the lockSettleMs hold, which starts at a quiet point
      for (const lockSettleMs of [0, 60]) {
        await inRounds({ quietWindowMs: WINDOW, ioDeadlineMs: BUDGET, lockSettleMs }, async (t) => {
          const start = t.clock.now();
          const parked = t.submit(t.a);
          t.submit(t.b, false);
          t.submit(t.open("c"), false);
          t.report(["b"]);
          const settle = settling(t);
          // Each wait that ends gives its statement a new I/O deadline.
          for (let step = 1; step * 5 < BUDGET + WINDOW; step++) {
            await t.clock.to(start + step * 5);
            t.report([step % 2 === 0 ? "b" : "c"]);
          }
          await t.clock.to(start + BUDGET + WINDOW);
          expect(settle.outcome).toMatchObject({ settled: false, reason: "io" });
          expect(parked.at()).toBeUndefined();
        });
      }
    },
    TIMEOUT,
  );

  test(
    "a statement that answers just inside its I/O deadline does not stall the window",
    () =>
      // Catches: the bound on the quiet wait leaves no room for the window after a slow statement
      inRounds({ quietWindowMs: WINDOW, ioDeadlineMs: BUDGET }, async (t) => {
        const slow = t.submit(t.a, false);
        const settle = settling(t);
        const start = t.clock.now();
        await t.clock.to(start + BUDGET - 1);
        slow.handle.done();
        await t.clock.to(start + BUDGET - 1 + WINDOW);
        expect(settle.outcome).toMatchObject({ settled: true, reason: "idle" });
      }),
    TIMEOUT,
  );
});
