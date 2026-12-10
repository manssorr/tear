import { describe, expect, test } from "bun:test";
import { DbGates, type DbGatesOptions, type GatesClock } from "../src/db/gates.ts";
import type { GatedConnection, LockProbe, StatementHandle } from "../src/db/types.ts";

/**
 * `lockSettleMs`: while a statement waits on a lock, a parked statement is released only after the
 * wait graph has not changed for that long. The gates run on a clock the test advances, so each
 * boundary is exact on a loaded machine. Each check runs `ROUNDS` times.
 */

const SETTLE = 60;
const ROUNDS = 20;
const TIMEOUT = { timeout: 30_000 };
/** Real macrotasks per fake millisecond: more than the gates need to poll and declare quiet. */
const TURNS = 25;

type Edge = readonly [string, string];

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
  const probe: LockProbe = {
    snapshot: async () => {
      if (!seen.has(version)) seen.set(version, clock.now());
      const reversed = swapping && ++calls % 2 === 0;
      return { waiting: new Set(waiting), edges: reversed ? [...edges].reverse() : [...edges] };
    },
    interrupt: async () => {},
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
  const gates = new DbGates({ pollMs: 1, ioDeadlineMs: 1_000, deadlockGraceMs: 30, weightSettleMs: 0, clock: clock.clock, ...opts });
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
});
