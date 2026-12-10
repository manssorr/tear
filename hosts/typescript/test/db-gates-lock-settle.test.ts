import { describe, expect, test } from "bun:test";
import { DbGates, type DbGatesOptions } from "../src/db/gates.ts";
import type { GatedConnection, LockProbe, StatementHandle } from "../src/db/types.ts";

/**
 * `lockSettleMs`: while a statement waits on a lock, a parked statement is released only after the
 * wait graph has not changed for that long. The times here are real, so each core check runs
 * `ROUNDS` times: a rule that holds only sometimes fails here.
 */

const FAST = { pollMs: 1, ioDeadlineMs: 1_000, deadlockGraceMs: 30, weightSettleMs: 0 } as const;
const SETTLE = 60;
const ROUNDS = 20;
const TIMEOUT = { timeout: 30_000 };

type Edge = readonly [string, string];

async function until(cond: () => boolean, what: string): Promise<void> {
  const deadline = Date.now() + 2_000;
  while (!cond()) {
    if (Date.now() > deadline) throw new Error("timed out waiting for " + what);
    await new Promise((resolve) => setImmediate(resolve));
  }
}

const sleep = (ms: number): Promise<void> => new Promise((resolve) => setTimeout(resolve, ms));

/** A probe the test scripts. It records when it first returned each wait graph it was given. */
function scriptedProbe() {
  let waiting: string[] = [];
  let edges: Edge[] = [];
  let swapping = false;
  let calls = 0;
  let version = 0;
  const seen = new Map<number, number>();
  const probe: LockProbe = {
    snapshot: async () => {
      if (!seen.has(version)) seen.set(version, Date.now());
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
    seenAt: (graph: number): number | undefined => seen.get(graph),
  };
}

interface Sent {
  readonly handle: StatementHandle;
  /** `Date.now()` when the gates sent the statement, or undefined while they hold it. */
  at(): number | undefined;
}

function submit(conn: GatedConnection, opts: { sql?: string; gated?: boolean; onSend?: (handle: StatementHandle) => void } = {}): Sent {
  let at: number | undefined;
  let handle!: StatementHandle;
  handle = conn.submit({
    sql: opts.sql ?? "SELECT * FROM k FOR UPDATE",
    gated: opts.gated ?? true,
    send: () => {
      at = Date.now();
      // An ungated statement is sent inside `submit`, before `handle` is assigned.
      queueMicrotask(() => opts.onSend?.(handle));
    },
    fail: () => {},
  });
  return { handle, at: () => at };
}

/** Three connections on one scripted probe: `a` and `b` for gated statements, `c` for a second unit. */
function trial(opts: DbGatesOptions) {
  const gates = new DbGates({ ...FAST, ...opts });
  gates.begin(undefined);
  const lock = scriptedProbe();
  const open = (serverId: string): GatedConnection => gates.connection({ serverId: () => serverId, probe: lock.probe });
  return { gates, lock, a: open("a"), b: open("b"), c: open("c") };
}

async function releasedAt(statement: Sent): Promise<number> {
  await until(() => statement.at() !== undefined, "the release");
  return statement.at()!;
}

describe("DbGates lockSettleMs", () => {
  test(
    "a parked statement waits lockSettleMs from the first snapshot that shows a waiter",
    async () => {
      // Catches: settle measured from release, not from the observed wait
      for (let round = 0; round < ROUNDS; round++) {
        const { gates, lock, a, b } = trial({ lockSettleMs: SETTLE });
        try {
          let waitGraph = 0;
          // The server shows the wait late. Its one blocker is not tracked, so there is no edge.
          submit(a, { onSend: () => void sleep(30).then(() => (waitGraph = lock.report(["a"]))) });
          const parked = submit(b);
          const released = await releasedAt(parked);
          expect(released - lock.seenAt(waitGraph)!).toBeGreaterThanOrEqual(SETTLE);
          expect(gates.takeEvents().filter((event) => event.name === "db.release")).toHaveLength(2);
        } finally {
          gates.teardown();
        }
      }
    },
    TIMEOUT,
  );

  test(
    "a second wait restarts the settle time",
    async () => {
      // Catches: the clock starts with the first waiter and a later waiter does not restart it
      for (let round = 0; round < ROUNDS; round++) {
        const { gates, lock, a, b, c } = trial({ lockSettleMs: SETTLE });
        try {
          let second = 0;
          submit(a, {
            onSend: () => {
              lock.report(["a"]);
              // An ungated unit is sent at once, so it is in flight while `b` is held.
              submit(c, { gated: false });
              void sleep(40).then(() => (second = lock.report(["a", "c"])));
            },
          });
          const released = await releasedAt(submit(b));
          expect(released - lock.seenAt(second)!).toBeGreaterThanOrEqual(SETTLE);
        } finally {
          gates.teardown();
        }
      }
    },
    TIMEOUT,
  );

  test(
    "a waiter that changes blockers restarts the settle time",
    async () => {
      // Catches: only the set of waiting statements restarts the clock, not the wait-for edges
      for (let round = 0; round < ROUNDS; round++) {
        const { gates, lock, a, b, c } = trial({ lockSettleMs: SETTLE });
        try {
          let moved = 0;
          submit(a, {
            onSend: () => {
              lock.report(["a", "c"], [["a", "x"], ["c", "z"]]);
              submit(c, { gated: false });
              void sleep(40).then(() => (moved = lock.report(["a", "c"], [["a", "y"], ["c", "z"]])));
            },
          });
          const released = await releasedAt(submit(b));
          expect(released - lock.seenAt(moved)!).toBeGreaterThanOrEqual(SETTLE);
        } finally {
          gates.teardown();
        }
      }
    },
    TIMEOUT,
  );

  test(
    "the order of the edges in a snapshot does not restart the settle time",
    async () => {
      // Catches: the edges are compared as a list, so each reordered snapshot is a change
      for (let round = 0; round < ROUNDS; round++) {
        const { gates, lock, a, b, c } = trial({ lockSettleMs: SETTLE });
        try {
          let first = 0;
          submit(a, {
            onSend: () => {
              first = lock.report(["a", "c"], [["a", "x"], ["c", "z"]]);
              lock.swapEdgeOrder();
              submit(c, { gated: false });
            },
          });
          const released = await releasedAt(submit(b));
          expect(released - lock.seenAt(first)!).toBeGreaterThanOrEqual(SETTLE);
          expect(released - lock.seenAt(first)!).toBeLessThan(3 * SETTLE);
        } finally {
          gates.teardown();
        }
      }
    },
    TIMEOUT,
  );

  test(
    "a transaction end that leaves the waits as they were does not restart the settle time",
    async () => {
      // Catches: a statement marked waiting again after a COMMIT counts as a new wait
      for (let round = 0; round < ROUNDS; round++) {
        const { gates, lock, a, b, c } = trial({ lockSettleMs: SETTLE });
        let commits: ReturnType<typeof setInterval> | undefined;
        try {
          let first = 0;
          submit(a, {
            onSend: () => {
              first = lock.report(["a"]);
              // Another connection commits again and again while `b` is held.
              commits = setInterval(() => submit(c, { sql: "COMMIT", gated: false, onSend: (handle) => handle.done() }), 5);
            },
          });
          const released = await releasedAt(submit(b));
          expect(released - lock.seenAt(first)!).toBeLessThan(3 * SETTLE);
        } finally {
          clearInterval(commits);
          gates.teardown();
        }
      }
    },
    TIMEOUT,
  );

  test(
    "with the default options a waiter holds nothing back",
    async () => {
      // Catches: a default settle time above 0
      for (let round = 0; round < ROUNDS; round++) {
        const { gates, lock, a, b } = trial({});
        try {
          let first = 0;
          submit(a, { onSend: () => (first = lock.report(["a"])) });
          const released = await releasedAt(submit(b));
          expect(released - lock.seenAt(first)!).toBeLessThan(SETTLE / 2);
        } finally {
          gates.teardown();
        }
      }
    },
    TIMEOUT,
  );

  test(
    "the settle time does not delay a release when no statement waits",
    async () => {
      // Catches: the hold goes on after the last wait ended, because only the time of the last
      // change is checked and not whether a statement still waits
      for (let round = 0; round < ROUNDS; round++) {
        const { gates, lock, a, b } = trial({ lockSettleMs: SETTLE });
        try {
          let ended = 0;
          submit(a, {
            onSend: (handle) => {
              lock.report(["a"]);
              void sleep(10).then(() => {
                lock.report([]);
                ended = Date.now();
                handle.done();
              });
            },
          });
          const released = await releasedAt(submit(b));
          expect(released - ended).toBeLessThan(SETTLE / 2);
        } finally {
          gates.teardown();
        }
      }
    },
    TIMEOUT,
  );
});
