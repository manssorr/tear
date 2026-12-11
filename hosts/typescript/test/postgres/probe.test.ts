import { afterAll, afterEach, beforeAll, beforeEach, describe, expect, test } from "bun:test";
import { mkdtempSync, rmSync } from "node:fs";
import net from "node:net";
import path from "node:path";
import { connectPostgres, PostgresServerError, type PostgresClient } from "../../src/db/postgres/client.ts";
import {
  CancelOutcomeUnknownError,
  scopedLockProbe,
  trackedWaits,
  type ScopedLockProbe,
} from "../../src/db/postgres/probe.ts";
import { buildAuthenticationOk, buildReadyForQuery } from "../../src/db/postgres/protocol.ts";
import { PostgresServer, type PostgresServerTarget } from "../../src/db/postgres/server.ts";

const POSTGRES = process.env["TEAR_POSTGRES"];
const describePostgres = POSTGRES ? describe : describe.skip;

const LOCK_ROW = "SELECT v FROM probe_rows WHERE id = 1 FOR UPDATE";

describe("the lock probe's row filter", () => {
  // Catches: a wait that is being released reported as waiting
  test("counts a tracked row only with a nonempty blocker list, and an edge only between tracked ids", () => {
    const snapshot = trackedWaits(
      [
        ["11", "{}"],
        ["12", "{99}"],
        ["13", "{11,12,12}"],
        ["50", "{11}"],
      ],
      new Set(["11", "12", "13"]),
    );
    expect([...snapshot.waiting]).toEqual(["12", "13"]);
    expect(snapshot.edges).toEqual([
      ["13", "11"],
      ["13", "12"],
    ]);
  });
});

describePostgres("PostgreSQL lock probe against an owned server (requires TEAR_POSTGRES)", () => {
  let root: string;
  let server: PostgresServer;
  let target: PostgresServerTarget;
  /** Reads the server on the test's side. It stays in the monitor's database, postgres. */
  let control: PostgresClient;
  let probe: ScopedLockProbe;
  const sessions: PostgresClient[] = [];

  interface Session {
    readonly client: PostgresClient;
    readonly pid: string;
  }

  function connect(database: string): Promise<PostgresClient> {
    return connectPostgres({ socketPath: target.socketPath, user: target.user, database });
  }

  /** Client backends in the database postgres, other than the control one: the probe's monitors. */
  const MONITORS = "FROM pg_stat_activity WHERE datname = 'postgres' AND pid <> pg_backend_pid()";

  async function monitorCount(): Promise<number> {
    return (await rows("SELECT pid " + MONITORS)).length;
  }

  async function untilNoMonitor(): Promise<void> {
    const deadline = performance.now() + 5_000;
    while ((await monitorCount()) > 0) {
      if (performance.now() > deadline) throw new Error("a monitor connection stayed open");
      await Bun.sleep(5);
    }
  }

  async function session(): Promise<Session> {
    const client = await connect("probe");
    sessions.push(client);
    const [result] = await client.query("SELECT pg_backend_pid()");
    return { client, pid: result!.rows[0]![0]! };
  }

  async function rows(sql: string): Promise<(string | null)[][]> {
    const [result] = await control.query(sql);
    return result!.rows;
  }

  /** Waits until the server itself shows the backend blocked, so one snapshot must see it. */
  async function untilBlocked(pid: string): Promise<void> {
    const deadline = performance.now() + 5_000;
    const sql =
      "SELECT 1 FROM pg_stat_activity WHERE pid = " + pid +
      " AND wait_event_type = 'Lock' AND cardinality(pg_blocking_pids(pid)) > 0";
    while ((await rows(sql)).length === 0) {
      if (performance.now() > deadline) throw new Error("backend " + pid + " never waited on a lock");
      await Bun.sleep(2);
    }
  }

  /** Edges as sorted "waiter>blocker" text: the server gives rows in no fixed order. */
  function sortedEdges(edges: ReadonlyArray<readonly [string, string]>): string[] {
    return edges.map(([waiter, blocker]) => waiter + ">" + blocker).sort();
  }

  /** The error a statement ended with, or null when it succeeded. */
  function failureOf(promise: Promise<unknown>): Promise<unknown> {
    return promise.then(
      () => null,
      (error: unknown) => error,
    );
  }

  /**
   * Waits for a cancelled statement to end while its lock is still held. After the limit it returns,
   * so that a statement no cancel reached ends at the holder's COMMIT and the test fails, not hangs.
   */
  function within(ended: Promise<unknown>): Promise<unknown> {
    return Promise.race([ended, Bun.sleep(2_000)]);
  }

  interface Relay {
    readonly socketPath: string;
    /** Resolves when the first cancel arrived and was kept back. */
    readonly held: Promise<void>;
    /** The number of cancels the probe sent. */
    cancels(): number;
    /** Gives the first cancel to the server now. */
    deliver(): void;
    close(): void;
  }

  /**
   * A relay in front of the server's socket that keeps the first `pg_cancel_backend` back, as a slow
   * server would. With "drop" it also ends the probe's side, so the reply is lost.
   */
  async function cancelRelay(onHeld: "keep" | "drop"): Promise<Relay> {
    const socketPath = path.join(root, "relay-" + onHeld + ".sock");
    const sockets: net.Socket[] = [];
    let cancels = 0;
    let deliver = (): void => {};
    let arrived!: () => void;
    const held = new Promise<void>((resolve) => {
      arrived = resolve;
    });
    const listener = net.createServer((probeSide) => {
      const serverSide = net.connect({ path: target.socketPath });
      sockets.push(probeSide, serverSide);
      probeSide.on("error", () => {});
      serverSide.on("error", () => {});
      serverSide.on("data", (chunk) => {
        if (!probeSide.destroyed) probeSide.write(chunk);
      });
      serverSide.on("close", () => probeSide.destroy());
      probeSide.on("data", (chunk) => {
        if (chunk.includes("pg_cancel_backend") && ++cancels === 1) {
          deliver = () => void serverSide.write(chunk);
          if (onHeld === "drop") probeSide.destroy();
          arrived();
          return;
        }
        serverSide.write(chunk);
      });
    });
    await new Promise<void>((resolve) => listener.listen(socketPath, resolve));
    return {
      socketPath,
      held,
      cancels: () => cancels,
      deliver: () => deliver(),
      close() {
        for (const socket of sockets) socket.destroy();
        listener.close();
      },
    };
  }

  /** The SQLSTATE a cancelled statement ended with, while its lock is still held. */
  async function codeOf(ended: Promise<unknown>): Promise<string | undefined> {
    return ((await within(ended)) as PostgresServerError | undefined)?.code;
  }

  beforeAll(async () => {
    root = mkdtempSync("/tmp/tear-pg17-");
    server = new PostgresServer({ root });
    target = await server.start();
    control = await connect("postgres");
    await control.query("CREATE DATABASE probe");
    const setup = await connect("probe");
    try {
      await setup.query(
        "CREATE TABLE probe_rows (id int PRIMARY KEY, v int NOT NULL); INSERT INTO probe_rows VALUES (1, 0);" +
          " CREATE TABLE probe_table (id int)",
      );
    } finally {
      await setup.close();
    }
  });

  afterAll(async () => {
    try {
      await control?.close();
      await server?.stop();
      if (target !== undefined) expect(() => process.kill(target.pid, 0)).toThrow();
    } finally {
      rmSync(root, { recursive: true, force: true });
    }
  });

  beforeEach(() => {
    probe = scopedLockProbe({ socketPath: target.socketPath, user: target.user });
  });

  afterEach(async () => {
    probe.close();
    // A failed test can leave a statement waiting: Terminate does not end one.
    await control.query("SELECT pg_terminate_backend(pid, 5000) FROM pg_stat_activity WHERE datname = 'probe'");
    await Promise.all(sessions.splice(0).map((client) => client.close()));
    await untilNoMonitor();
  });

  // Catches: a probe that sees no wait, or loses the edge to the holder
  test("reports a row wait between two tracked sessions with its edge", async () => {
    const holder = await session();
    const waiter = await session();
    await probe.track(holder.pid);
    await probe.track(waiter.pid);
    await holder.client.query("BEGIN; " + LOCK_ROW);
    const blocked = failureOf(waiter.client.query(LOCK_ROW));
    await untilBlocked(waiter.pid);

    const snapshot = await probe.snapshot();
    expect([...snapshot.waiting]).toEqual([waiter.pid]);
    expect(snapshot.edges).toEqual([[waiter.pid, holder.pid]]);

    await holder.client.query("COMMIT");
    expect(await blocked).toBeNull();
  });

  // Catches: a probe that finds waiters by wait_event_type, which a waiting backend drops while it
  // wakes (its deadlock check, a signal), so the gates report one wait twice
  test("keeps a waiter in every snapshot while the waiting backend wakes for other work", async () => {
    const holder = await session();
    const waiter = await session();
    await probe.track(holder.pid);
    await probe.track(waiter.pid);
    await holder.client.query("BEGIN; " + LOCK_ROW);
    const blocked = failureOf(waiter.client.query(LOCK_ROW));
    await untilBlocked(waiter.pid);

    // The signal wakes the waiter, which writes its memory use to the server log and waits again.
    const missed: number[] = [];
    for (let wake = 0; wake < 200; wake++) {
      const woken = control.query("SELECT pg_log_backend_memory_contexts(" + waiter.pid + ")");
      const snapshot = await probe.snapshot();
      await woken;
      if (!snapshot.waiting.has(waiter.pid)) missed.push(wake);
    }
    expect(missed).toEqual([]);

    await holder.client.query("COMMIT");
    expect(await blocked).toBeNull();
  });

  // Catches: probe reports sessions it does not own
  test("gives an empty snapshot for a wait between sessions it does not track", async () => {
    const holder = await session();
    const waiter = await session();
    const tracked = await session();
    await probe.track(tracked.pid);
    await holder.client.query("BEGIN; " + LOCK_ROW);
    const blocked = failureOf(waiter.client.query(LOCK_ROW));
    await untilBlocked(waiter.pid);

    const snapshot = await probe.snapshot();
    expect([...snapshot.waiting]).toEqual([]);
    expect(snapshot.edges).toEqual([]);

    await holder.client.query("COMMIT");
    expect(await blocked).toBeNull();
  });

  // Catches: an edge to a session the probe does not own
  test("reports a tracked waiter behind an untracked holder with no edge", async () => {
    const holder = await session();
    const waiter = await session();
    await probe.track(waiter.pid);
    await holder.client.query("BEGIN; " + LOCK_ROW);
    const blocked = failureOf(waiter.client.query(LOCK_ROW));
    await untilBlocked(waiter.pid);

    const snapshot = await probe.snapshot();
    expect([...snapshot.waiting]).toEqual([waiter.pid]);
    expect(snapshot.edges).toEqual([]);

    await holder.client.query("COMMIT");
    expect(await blocked).toBeNull();
  });

  // Catches: a probe that reads row locks only
  test("reports an advisory wait and a table lock wait with their edges", async () => {
    const [advisoryHolder, advisoryWaiter] = [await session(), await session()];
    const [tableHolder, reader] = [await session(), await session()];
    for (const { pid } of [advisoryHolder, advisoryWaiter, tableHolder, reader]) await probe.track(pid);
    await advisoryHolder.client.query("BEGIN; SELECT pg_advisory_xact_lock(7)");
    await tableHolder.client.query("BEGIN; LOCK TABLE probe_table IN ACCESS EXCLUSIVE MODE");
    const advisory = failureOf(advisoryWaiter.client.query("SELECT pg_advisory_xact_lock(7)"));
    const read = failureOf(reader.client.query("SELECT id FROM probe_table"));
    await untilBlocked(advisoryWaiter.pid);
    await untilBlocked(reader.pid);

    const snapshot = await probe.snapshot();
    expect([...snapshot.waiting].sort()).toEqual([advisoryWaiter.pid, reader.pid].sort());
    expect(sortedEdges(snapshot.edges)).toEqual(
      [advisoryWaiter.pid + ">" + advisoryHolder.pid, reader.pid + ">" + tableHolder.pid].sort(),
    );

    await advisoryHolder.client.query("COMMIT");
    await tableHolder.client.query("COMMIT");
    expect(await advisory).toBeNull();
    expect(await read).toBeNull();
  });

  // Catches: only the first blocker of a row is reported, so a queue of waiters loses its edges
  test("reports each of three waiters on one row, with the edges of the queue", async () => {
    const holder = await session();
    const waiters = [await session(), await session(), await session()] as const;
    const [first, second, third] = waiters;
    for (const { pid } of [holder, ...waiters]) await probe.track(pid);
    await holder.client.query("BEGIN; " + LOCK_ROW);
    const blocked: Promise<unknown>[] = [];
    for (const waiter of waiters) {
      blocked.push(failureOf(waiter.client.query("UPDATE probe_rows SET v = v + 1 WHERE id = 1")));
      await untilBlocked(waiter.pid);
    }

    const snapshot = await probe.snapshot();
    expect([...snapshot.waiting].sort()).toEqual(waiters.map(({ pid }) => pid).sort());
    // Fact P3: the first waits for the holder's transaction, the later ones for the waiters before them.
    expect(sortedEdges(snapshot.edges)).toEqual(
      [
        first.pid + ">" + holder.pid,
        second.pid + ">" + first.pid,
        third.pid + ">" + first.pid,
        third.pid + ">" + second.pid,
      ].sort(),
    );

    await holder.client.query("COMMIT");
    expect(await Promise.all(blocked)).toEqual([null, null, null]);
  });

  // Catches: an interrupt that cancels nothing
  test("interrupt ends a waiting statement with 57014", async () => {
    const holder = await session();
    const waiter = await session();
    await probe.track(holder.pid);
    await probe.track(waiter.pid);
    await holder.client.query("BEGIN; " + LOCK_ROW);
    const blocked = failureOf(waiter.client.query(LOCK_ROW));
    await untilBlocked(waiter.pid);

    await probe.interrupt(waiter.pid);
    await within(blocked);
    await holder.client.query("COMMIT");
    const error = await blocked;
    expect(error).toBeInstanceOf(PostgresServerError);
    expect((error as PostgresServerError).code).toBe("57014");
    expect((await probe.snapshot()).waiting.size).toBe(0);
  });

  // Catches: an interrupt that cancels a backend the probe does not own
  test("refuses to interrupt an id it does not track, and refuses to track a non-number", async () => {
    const holder = await session();
    const waiter = await session();
    await holder.client.query("BEGIN; " + LOCK_ROW);
    const blocked = failureOf(waiter.client.query(LOCK_ROW));
    await untilBlocked(waiter.pid);

    await expect(probe.interrupt(waiter.pid)).rejects.toThrow("does not track");
    await expect(probe.interrupt("abc")).rejects.toThrow("does not track");
    await expect(probe.track("abc")).rejects.toThrow("not a backend id");
    await expect(probe.track(waiter.pid + ") OR (true")).rejects.toThrow("not a backend id");
    // A cancel that was sent has time to arrive.
    await Bun.sleep(100);

    await holder.client.query("COMMIT");
    expect(await blocked).toBeNull();
  });

  // Catches: a dead monitor connection that stays, so every later snapshot fails
  test("opens the monitor again after the server ended it", async () => {
    await probe.snapshot();
    expect(await rows("SELECT pg_terminate_backend(pid, 5000) " + MONITORS)).toEqual([["t"]]);

    expect((await probe.snapshot()).waiting.size).toBe(0);
    expect(await monitorCount()).toBe(1);
  });

  // Catches: operations that run side by side, so each one opens its own monitor connection
  test("runs ten snapshots and two interrupts at once on one monitor", async () => {
    const holder = await session();
    const waiters = [await session(), await session()];
    for (const { pid } of [holder, ...waiters]) await probe.track(pid);
    await holder.client.query("BEGIN; " + LOCK_ROW);
    const blocked: Promise<unknown>[] = [];
    for (const waiter of waiters) {
      blocked.push(failureOf(waiter.client.query(LOCK_ROW)));
      await untilBlocked(waiter.pid);
    }

    await Promise.all([
      ...Array.from({ length: 10 }, () => probe.snapshot()),
      ...waiters.map(({ pid }) => probe.interrupt(pid)),
    ]);
    expect(await monitorCount()).toBe(1);

    await within(Promise.all(blocked));
    await holder.client.query("COMMIT");
    expect((await Promise.all(blocked)).map((error) => (error as PostgresServerError | null)?.code)).toEqual([
      "57014",
      "57014",
    ]);
  });

  // Catches: close() that leaves the monitor open, so the host process cannot exit
  test("close ends the monitor, refuses a snapshot that has not run, and opens no other", async () => {
    await probe.snapshot();
    const pending = failureOf(probe.snapshot());
    probe.close();
    expect(String(await pending)).toContain("closed");
    await untilNoMonitor();

    await expect(probe.snapshot()).rejects.toThrow("closed");
    expect(await monitorCount()).toBe(0);
  });

  // Catches: a cancel queued before untrack is still sent after it
  test("does not send a queued cancel for a session that was untracked", async () => {
    const holder = await session();
    const waiter = await session();
    await probe.track(waiter.pid);
    await holder.client.query("BEGIN; " + LOCK_ROW);
    const blocked = failureOf(waiter.client.query(LOCK_ROW));
    await untilBlocked(waiter.pid);

    const ahead = probe.snapshot();
    const cancel = probe.interrupt(waiter.pid);
    await probe.untrack(waiter.pid);
    await ahead;
    expect(await cancel).toBe("not sent");
    // A cancel that was sent has time to arrive.
    await Bun.sleep(100);

    await holder.client.query("COMMIT");
    expect(await blocked).toBeNull();
  });

  // Catches: a queued cancel that only asks whether the id is tracked, so it hits a new registration
  test("does not send a queued cancel to a later registration of the same id", async () => {
    const holder = await session();
    const waiter = await session();
    await probe.track(waiter.pid);
    await holder.client.query("BEGIN; " + LOCK_ROW);
    const blocked = failureOf(waiter.client.query(LOCK_ROW));
    await untilBlocked(waiter.pid);

    const ahead = probe.snapshot();
    const cancel = probe.interrupt(waiter.pid);
    const gone = probe.untrack(waiter.pid);
    const again = probe.track(waiter.pid);
    await Promise.all([ahead, gone, again]);
    expect(await cancel).toBe("not sent");
    await Bun.sleep(100);

    await holder.client.query("COMMIT");
    expect(await blocked).toBeNull();
  });

  // Catches: untrack that returns while a sent cancel can still arrive
  test("untrack and a new track wait for a cancel that was already sent", async () => {
    const relay = await cancelRelay("keep");
    const relayed = scopedLockProbe({ socketPath: relay.socketPath, user: target.user });
    try {
      const holder = await session();
      const waiter = await session();
      await relayed.track(waiter.pid);
      await holder.client.query("BEGIN; " + LOCK_ROW);
      const blocked = failureOf(waiter.client.query(LOCK_ROW));
      await untilBlocked(waiter.pid);
      const cancel = relayed.interrupt(waiter.pid);
      await relay.held;

      const returned: string[] = [];
      const calls = [
        relayed.untrack(waiter.pid).then(() => returned.push("untrack")),
        relayed.untrack(waiter.pid).then(() => returned.push("second untrack")),
        relayed.track(waiter.pid).then(() => returned.push("track")),
      ];
      await Bun.sleep(50);
      expect(returned).toEqual([]);

      relay.deliver();
      expect(await cancel).toBe("sent");
      await Promise.all(calls);
      expect(await codeOf(blocked)).toBe("57014");
      await holder.client.query("COMMIT");
    } finally {
      relayed.close();
      relay.close();
    }
  });

  // Catches: a retry that sends a second cancel while the first can still arrive, on a later unit
  test("does not send a cancel again when its reply is lost", async () => {
    const relay = await cancelRelay("drop");
    const relayed = scopedLockProbe({ socketPath: relay.socketPath, user: target.user });
    try {
      const holder = await session();
      const waiter = await session();
      await relayed.track(waiter.pid);
      await holder.client.query("BEGIN; " + LOCK_ROW);
      const blocked = failureOf(waiter.client.query(LOCK_ROW));
      await untilBlocked(waiter.pid);

      const error = await failureOf(relayed.interrupt(waiter.pid));
      expect(error).toBeInstanceOf(CancelOutcomeUnknownError);
      expect((error as Error).message).toContain("outcome unknown");
      expect(relay.cancels()).toBe(1);
      // The next call opens a new monitor. The statement still waits: nothing cancelled it.
      expect([...(await relayed.snapshot()).waiting]).toEqual([waiter.pid]);

      // The first cancel is still alive. It ends whatever runs on the backend when it arrives.
      relay.deliver();
      expect(await codeOf(blocked)).toBe("57014");
      await holder.client.query("COMMIT");
    } finally {
      relayed.close();
      relay.close();
    }
  });

  // Catches: a server that never answers a sent cancel holds interrupt and untrack for ever
  test("gives up on an unanswered cancel at its deadline, reports the backend and lets untrack return", async () => {
    const relay = await cancelRelay("keep");
    const unknown: string[] = [];
    const relayed = scopedLockProbe({
      socketPath: relay.socketPath,
      user: target.user,
      ioDeadlineMs: 200,
      onOutcomeUnknown: (serverId) => unknown.push(serverId),
    });
    try {
      const holder = await session();
      const waiter = await session();
      await relayed.track(waiter.pid);
      await holder.client.query("BEGIN; " + LOCK_ROW);
      const blocked = failureOf(waiter.client.query(LOCK_ROW));
      await untilBlocked(waiter.pid);

      const cancel = failureOf(relayed.interrupt(waiter.pid));
      await relay.held;
      const gone = relayed.untrack(waiter.pid).then(() => "returned");
      expect(await Promise.race([cancel, Bun.sleep(2_000)])).toBeInstanceOf(CancelOutcomeUnknownError);
      expect(await Promise.race([gone, Bun.sleep(100)])).toBe("returned");
      expect(unknown).toEqual([waiter.pid]);

      await holder.client.query("COMMIT");
      expect(await blocked).toBeNull();
    } finally {
      relayed.close();
      relay.close();
    }
  }, 10_000);
});

/** A monitor's server that stops answering: before the end of the startup, or at the first query. */
async function stalledServer(stallsAt: "startup" | "query") {
  const root = mkdtempSync(path.join(process.env["TMPDIR"] || "/tmp", "peer-"));
  const socketPath = path.join(root, "pg.sock");
  const sockets: net.Socket[] = [];
  let ends = 0;
  const listener = net.createServer((socket) => {
    sockets.push(socket);
    socket.on("error", () => {});
    socket.on("close", () => ends++);
    socket.once("data", () => {
      if (stallsAt === "query") socket.write(Buffer.concat([buildAuthenticationOk(), buildReadyForQuery("I")]));
      socket.resume();
    });
  });
  await new Promise<void>((resolve) => listener.listen(socketPath, resolve));
  return {
    socketPath,
    connections: () => sockets.length,
    /** The connections that the probe let go of. */
    ends: () => ends,
    close() {
      for (const socket of sockets) socket.destroy();
      listener.close();
      rmSync(root, { recursive: true, force: true });
    },
  };
}

async function until(condition: () => boolean): Promise<void> {
  const deadline = performance.now() + 1_000;
  while (!condition() && performance.now() < deadline) await Bun.sleep(2);
  expect(condition()).toBe(true);
}

describe("the lock probe's monitor against a server that stops answering", () => {
  /** What a call rejected with, or "pending" when it did not end. */
  function outcome(call: Promise<unknown>): Promise<string> {
    return Promise.race([
      call.then(() => "resolved", (error: Error) => error.message),
      Bun.sleep(1_000).then(() => "pending"),
    ]);
  }

  for (const stallsAt of ["startup", "query"] as const) {
    // Catches: a connect or a snapshot with no deadline, which holds the gates' poll for ever
    test(`ends a snapshot that stalls at the ${stallsAt} at the deadline`, async () => {
      const server = await stalledServer(stallsAt);
      const probe = scopedLockProbe({ socketPath: server.socketPath, user: "tear_admin", ioDeadlineMs: 100 });
      try {
        expect(await outcome(probe.snapshot())).toBe("scopedLockProbe: the monitor did not give a snapshot in 100 ms");
        await until(() => server.ends() === 1);
        // The next one asks a new monitor, and only one: the first was not retried.
        expect(await outcome(probe.snapshot())).toContain("did not give a snapshot");
        expect(server.connections()).toBe(2);
      } finally {
        probe.close();
        server.close();
      }
    });

    // Catches: close() that leaves a monitor open while it waits for the server
    test(`close destroys a monitor that stalls at the ${stallsAt}`, async () => {
      const server = await stalledServer(stallsAt);
      const probe = scopedLockProbe({ socketPath: server.socketPath, user: "tear_admin", ioDeadlineMs: 60_000 });
      try {
        const snapshot = outcome(probe.snapshot());
        await until(() => server.connections() === 1);
        await Bun.sleep(20);
        probe.close();
        expect(await snapshot).toBe("scopedLockProbe: the probe is closed");
        await until(() => server.ends() === 1);
      } finally {
        probe.close();
        server.close();
      }
    });

    // Catches: a snapshot queued before close() that opens a monitor after it
    test(`opens no monitor after close for a queued snapshot, stalled at the ${stallsAt}`, async () => {
      const server = await stalledServer(stallsAt);
      const probe = scopedLockProbe({ socketPath: server.socketPath, user: "tear_admin", ioDeadlineMs: 60_000 });
      try {
        const first = outcome(probe.snapshot());
        const queued = outcome(probe.snapshot());
        await until(() => server.connections() === 1);
        await Bun.sleep(20);
        probe.close();
        expect(await first).toBe("scopedLockProbe: the probe is closed");
        expect(await queued).toBe("scopedLockProbe: the probe is closed");
        expect(server.connections()).toBe(1);
      } finally {
        probe.close();
        server.close();
      }
    });
  }

  // Catches: a cancel whose monitor connect has no deadline
  test("ends the connect for a cancel at the deadline", async () => {
    const server = await stalledServer("startup");
    const probe = scopedLockProbe({ socketPath: server.socketPath, user: "tear_admin", ioDeadlineMs: 100 });
    try {
      await probe.track("123");
      expect(await outcome(probe.interrupt("123"))).toBe("scopedLockProbe: the monitor did not connect in 100 ms");
    } finally {
      probe.close();
      server.close();
    }
  });
});
