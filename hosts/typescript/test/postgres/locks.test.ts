import { afterAll, afterEach, beforeAll, describe, expect, test } from "bun:test";
import { renameSync } from "node:fs";
import net from "node:net";
import path from "node:path";
import { Client } from "pg";
import { postgresServer, type PostgresHost, type PostgresTrial, type PostgresTrialTarget } from "../../src/db/index.ts";
import type { DbGateEvent } from "../../src/db/gates.ts";

const describePostgres = process.env["TEAR_POSTGRES"] ? describe : describe.skip;

/** Short, so that a wait the gates cannot see ends the test fast. */
const IO_DEADLINE_MS = 2_000;
const LOCK_ROW = "SELECT balance FROM accounts WHERE id = 1 FOR UPDATE";
const ADD_ONE = "UPDATE accounts SET balance = balance + 1 WHERE id = 1";

async function connect(url: string): Promise<Client> {
  const client = new Client({ connectionString: url, connectionTimeoutMillis: 2_000, query_timeout: 5_000 });
  // Closing a trial also closes its clients.
  client.on("error", () => {});
  await client.connect();
  return client;
}

async function migrate({ url }: PostgresTrialTarget): Promise<void> {
  const setup = await connect(url);
  try {
    await setup.query("CREATE TABLE accounts (id integer PRIMARY KEY, balance integer NOT NULL)");
    await setup.query("INSERT INTO accounts VALUES (1, 100), (2, 100)");
  } finally {
    await setup.end();
  }
}

/** Waits until the server itself shows `count` sessions that wait for a lock. */
async function untilLockWaits(trial: PostgresTrial, count: number): Promise<void> {
  const deadline = performance.now() + 2_000;
  let waits: string | null | undefined;
  do {
    waits = (await trial.query("SELECT count(*) FROM pg_stat_activity WHERE wait_event_type = 'Lock'")).rows[0]?.[0];
    if (waits === String(count)) return;
    await Bun.sleep(5);
  } while (performance.now() < deadline);
  expect(waits).toBe(String(count));
}

/** Waits until what a paused trial reports as pending, which includes parked statements, fits. */
async function untilPending(trial: PostgresTrial, fits: (pending: readonly string[]) => boolean): Promise<void> {
  const deadline = performance.now() + 2_000;
  let pending: readonly string[];
  do {
    pending = (await trial.gates.settle()).pendingIo;
    if (fits(pending)) return;
    await Bun.sleep(5);
  } while (performance.now() < deadline);
  throw new Error("pending: " + pending.join(", "));
}

function brief(events: DbGateEvent[]): string[] {
  return events.map(({ name, data }) => `${name} ${data.label}${data.error === undefined ? "" : ` ${data.error}`}`);
}

describePostgres("lock waits in a PostgreSQL trial (requires TEAR_POSTGRES)", () => {
  let host: PostgresHost;
  const clients: Client[] = [];

  /** A trial where a lone waiter stays until the test releases its holder. */
  function held(): Promise<PostgresTrial> {
    return host.trial({ gates: { onStuck: "fail" } });
  }

  async function open(url: string): Promise<Client> {
    const client = await connect(url);
    clients.push(client);
    return client;
  }

  /** c1 locks in a transaction, then c2 sends the same statement and the server makes it wait. */
  async function waiterBehind(trial: PostgresTrial, statement: string) {
    const holder = await open(trial.url);
    const waiter = await open(trial.url);
    await holder.query("BEGIN");
    await holder.query(statement);
    await waiter.query("BEGIN");
    let ended = false;
    const waiting = waiter.query(statement).finally(() => (ended = true));
    void waiting.catch(() => {});
    await untilLockWaits(trial, 1);
    expect(ended).toBe(false);
    return { holder, waiter, waiting };
  }

  /**
   * c2's autocommit UPDATE waits on the row that c1 holds, and the gates saw the wait. The gates
   * pause with c3's read of that row parked, so that a test can end c1's backend before the read.
   */
  async function parkedReadBehindWait(gates: { quietWindowMs: number; pollMs: number }) {
    const trial = await host.trial({ gates: { onStuck: "fail", ...gates } });
    trial.gates.begin({ strategy: "random", seed: 23n });
    const holder = await open(trial.url);
    const writer = await open(trial.url);
    const reader = await open(trial.url);
    const backend = async (client: Client): Promise<number> =>
      Number((await client.query("SELECT pg_backend_pid() AS pid")).rows[0].pid);
    const holderPid = await backend(holder);
    const writerPid = await backend(writer);
    await holder.query("BEGIN");
    await holder.query(LOCK_ROW);
    const update = writer.query(ADD_ONE);
    void update.catch(() => {});
    await untilLockWaits(trial, 1);
    await trial.gates.settle();
    trial.gates.pause();
    expect(brief(trial.gates.takeEvents())).toContain("db.wait c2: UPDATE accounts");
    const read = reader.query("SELECT balance FROM accounts WHERE id = 1");
    void read.catch(() => {});
    await untilPending(trial, (pending) => pending.includes("c3: SELECT accounts"));
    return { trial, holder, holderPid, writerPid, update, read };
  }

  /** Lets stopped backends of this test's own server run again, also those that have ended. */
  function resume(...pids: number[]): void {
    for (const pid of pids) {
      try {
        process.kill(pid, "SIGCONT");
      } catch {
        // The backend has ended.
      }
    }
  }

  /** The read comes after the UPDATE that got the lock, however the holder's backend ended. */
  const READ_AFTER_WRITE = ["db.done c2: UPDATE accounts", "db.release c3: SELECT accounts", "db.done c3: SELECT accounts"];

  beforeAll(() => {
    host = postgresServer({ setup: migrate, gates: { ioDeadlineMs: IO_DEADLINE_MS } });
  });

  afterEach(async () => {
    await Promise.all(clients.splice(0).map((client) => client.end().catch(() => {})));
  });

  afterAll(async () => {
    await host?.close();
  }, 30_000);

  const waits = [
    { what: "FOR UPDATE", statement: LOCK_ROW, label: "SELECT accounts FOR UPDATE" },
    { what: "UPDATE", statement: ADD_ONE, label: "UPDATE accounts" },
    { what: "advisory lock", statement: "SELECT pg_advisory_xact_lock(7)", label: "SELECT pg_advisory_xact_lock" },
  ];
  for (const { what, statement, label } of waits) {
    // Catches: gates cannot see the lock wait
    test(`a second transaction's ${what} waits, and the gates release the first's COMMIT`, async () => {
      const trial = await held();
      const { holder, waiter, waiting } = await waiterBehind(trial, statement);

      await holder.query("COMMIT");
      expect((await waiting).rowCount).toBe(1);
      await waiter.query("COMMIT");
      const events = brief(trial.gates.takeEvents());
      expect(events).toContain(`db.wait c2: ${label}`);
      expect(events.indexOf("db.release c1: COMMIT")).toBeGreaterThan(events.indexOf(`db.wait c2: ${label}`));
      expect(events.filter((event) => event.startsWith("db.timeout"))).toEqual([]);
    }, 15_000);
  }

  // Catches: the SKIP LOCKED clause is lost on the way, so the statement waits for the held row
  test("FOR UPDATE SKIP LOCKED on a held row ends with no row and no wait", async () => {
    const trial = await held();
    const holder = await open(trial.url);
    const other = await open(trial.url);
    await holder.query("BEGIN");
    await holder.query(LOCK_ROW);

    expect((await other.query(LOCK_ROW + " SKIP LOCKED")).rows).toEqual([]);
    expect(brief(trial.gates.takeEvents()).filter((event) => event.startsWith("db.wait"))).toEqual([]);
  }, 15_000);

  // Catches: the NOWAIT clause is lost on the way, so tear times the statement out instead
  test("FOR UPDATE NOWAIT on a held row ends with the server's 55P03", async () => {
    const trial = await held();
    const holder = await open(trial.url);
    const other = await open(trial.url);
    await holder.query("BEGIN");
    await holder.query(LOCK_ROW);

    await expect(other.query(LOCK_ROW + " NOWAIT")).rejects.toMatchObject({ code: "55P03" });
    expect(brief(trial.gates.takeEvents()).filter((event) => event.startsWith("db.wait"))).toEqual([]);
  }, 15_000);

  // Catches: gates cannot see the lock wait, so the holder's failing statement is never released
  test("an error in the holder's transaction frees the waiter before the ROLLBACK", async () => {
    const trial = await held();
    const { holder, waiting } = await waiterBehind(trial, LOCK_ROW);

    await expect(holder.query("SELECT 1 / 0")).rejects.toMatchObject({ code: "22012" });
    expect((await waiting).rows).toEqual([{ balance: 100 }]);
    await holder.query("ROLLBACK");
  }, 15_000);

  // Catches: a replay of one waiter behind one holder gives another event list
  test("gives the same db events in 20 trials", async () => {
    let first: string[] | undefined;
    for (let round = 0; round < 20; round++) {
      const trial = await held();
      const { holder, waiter, waiting } = await waiterBehind(trial, LOCK_ROW);
      await holder.query("COMMIT");
      await waiting;
      await waiter.query("COMMIT");
      const events = brief(trial.gates.takeEvents());
      first ??= events;
      expect(events).toEqual(first);
      await Promise.all(clients.splice(0).map((client) => client.end()));
    }
    expect(first).toContain("db.wait c2: SELECT accounts FOR UPDATE");
  }, 60_000);

  // Catches: the admin listener's backends are registered with the gates
  test("keeps the wait of an admin session out of the gates", async () => {
    const trial = await held();
    const holder = await open(trial.url);
    const admin = await open(trial.adminUrl);
    await holder.query("BEGIN");
    await holder.query(LOCK_ROW);
    trial.gates.takeEvents();

    const waiting = admin.query(LOCK_ROW);
    void waiting.catch(() => {});
    await untilLockWaits(trial, 1);
    expect(await trial.gates.settle()).toMatchObject({ settled: true, pendingIo: [] });
    expect(trial.gates.takeEvents()).toEqual([]);
    await holder.query("COMMIT");
    await waiting;
  }, 15_000);

  // Catches: the default weightSettleMs of 50 holds each release while two statements wait
  test("releases a statement at once while two others wait", async () => {
    const trial = await host.trial({ gates: { onStuck: "fail", quietWindowMs: 0 } });
    const holder = await open(trial.url);
    const waiters = [await open(trial.url), await open(trial.url)];
    const other = await open(trial.url);
    await holder.query("BEGIN");
    await holder.query("UPDATE accounts SET balance = balance");
    const waiting = waiters.map((client, i) => client.query(`UPDATE accounts SET balance = 0 WHERE id = ${i + 1}`));
    for (const update of waiting) void update.catch(() => {});
    await untilLockWaits(trial, 2);

    const began = performance.now();
    // A transaction end makes the gates observe each wait again, as new. With 40
    // releases the wrong 50 ms default costs 2 s even before I/O and scheduling.
    for (let i = 0; i < 40; i++) await other.query("COMMIT");
    expect(performance.now() - began).toBeLessThan(1_500);
    await holder.query("COMMIT");
    await Promise.all(waiting);
  }, 15_000);

  // Catches: the gates free the connection of a client that left while its statement still runs
  test("keeps the statement of a client that left until the server ends it", async () => {
    const trial = await held();
    const holder = await open(trial.url);
    const leaving = await open(trial.url);
    await holder.query("BEGIN");
    await holder.query(LOCK_ROW);
    const update = leaving.query(ADD_ONE);
    void update.catch(() => {});
    await untilLockWaits(trial, 1);
    // The gates' own view of the wait, before the client leaves.
    await trial.gates.settle();
    trial.gates.takeEvents();

    await leaving.end();
    expect((await trial.gates.settle()).pendingIo).toEqual(["c2: UPDATE accounts waits on a lock held by c1"]);
    await holder.query("COMMIT");
    expect(await trial.gates.settle()).toMatchObject({ settled: true, pendingIo: [] });
    // As on a direct connection, the autocommit UPDATE of the client that left commits.
    expect((await trial.query("SELECT balance FROM accounts WHERE id = 1")).rows).toEqual([["101"]]);
    expect(brief(trial.gates.takeEvents())).toEqual([
      "db.release c1: COMMIT",
      "db.done c1: COMMIT",
      "db.done c2: UPDATE accounts",
    ]);
  }, 15_000);

  // Catches: the gates choose while the backend of a client that left still holds its locks
  test("waits for the backend of a client that left to end before the next choice", async () => {
    const trial = await held();
    const holder = await open(trial.url);
    const pid = Number((await holder.query("SELECT pg_backend_pid() AS pid")).rows[0].pid);
    const waiter = await open(trial.url);
    await holder.query("BEGIN");
    await holder.query(LOCK_ROW);
    const waiting = waiter.query(LOCK_ROW);
    void waiting.catch(() => {});
    await untilLockWaits(trial, 1);

    // The backend of this test's own server stays, with its lock, until it runs again.
    process.kill(pid, "SIGSTOP");
    try {
      await holder.end();
      const settle = trial.gates.settle();
      expect(await Promise.race([settle, Bun.sleep(200).then(() => "pending")])).toBe("pending");
      process.kill(pid, "SIGCONT");
      expect((await waiting).rows).toEqual([{ balance: 100 }]);
      expect(await settle).toMatchObject({ settled: true, pendingIo: [] });
    } finally {
      try {
        process.kill(pid, "SIGCONT");
      } catch {
        // The backend has ended.
      }
    }
  }, 15_000);

  // Catches: a backend's exit leaves the last lock snapshot in use, so the gates release a read
  // beside a statement that they still see waiting, in a replay that has another exit time
  test("gives one event order and one read for an early and a delayed backend exit", async () => {
    const run = async (exit: "early" | "delayed") => {
      const { trial, holder, holderPid, writerPid, update, read } = await parkedReadBehindWait({
        quietWindowMs: 0,
        pollMs: 300,
      });
      try {
        // Delayed: the holder's backend exits only after the gates read the waits. The writer gets
        // the lock but stays stopped, so that its answer cannot tell the gates first.
        if (exit === "delayed") for (const pid of [holderPid, writerPid]) process.kill(pid, "SIGSTOP");
        await holder.end();
        if (exit === "early") {
          await update;
          await untilPending(trial, (pending) => !pending.includes("c1: disconnect"));
        } else {
          await untilPending(trial, (pending) => pending.includes("c1: disconnect"));
        }
        trial.gates.resume();
        const settled = trial.gates.settle();
        if (exit === "delayed") {
          await Bun.sleep(50);
          resume(holderPid);
          await Bun.sleep(100);
          resume(writerPid);
        }
        const rows = (await read).rows;
        await settled;
        return { rows, events: brief(trial.gates.takeEvents()) };
      } finally {
        resume(holderPid, writerPid);
        await Promise.all(clients.splice(0).map((client) => client.end().catch(() => {})));
      }
    };

    const expected = { rows: [{ balance: 101 }], events: READ_AFTER_WRITE };
    expect(await run("early")).toEqual(expected);
    expect(await run("delayed")).toEqual(expected);
  }, 20_000);

  // Catches: only a client that left makes the lock view stale, not a backend the server ended
  test("reads the waits again after the server ends the holder's backend", async () => {
    // The window holds the parked read until after the backend ended, and the next timed poll is
    // later than the window: only a stale view makes the gates read the waits again in between.
    const { trial, holderPid, writerPid, read } = await parkedReadBehindWait({ quietWindowMs: 300, pollMs: 1_000 });
    try {
      process.kill(writerPid, "SIGSTOP");
      trial.gates.resume();
      const settled = trial.gates.settle();
      await Bun.sleep(50);
      await trial.query(`SELECT pg_terminate_backend(${holderPid})`);
      await Bun.sleep(500);
      resume(writerPid);
      expect((await read).rows).toEqual([{ balance: 101 }]);
      await settled;
      expect(brief(trial.gates.takeEvents())).toEqual(READ_AFTER_WRITE);
    } finally {
      resume(writerPid);
    }
  }, 20_000);
});

/** Stands in front of the owned server's socket and never passes a cancel on. */
async function dropCancels(trial: PostgresTrial): Promise<{ cancels(): number; close(): void }> {
  const datadir = (await trial.query("SHOW data_directory")).rows[0]![0]!;
  const socketPath = path.join(path.dirname(datadir), ".s.PGSQL.5432");
  const real = path.join(path.dirname(datadir), ".s.real");
  renameSync(socketPath, real);
  const sockets: net.Socket[] = [];
  let cancels = 0;
  const relay = net.createServer((near) => {
    const far = net.connect({ path: real });
    sockets.push(near, far);
    near.on("error", () => far.destroy());
    far.on("error", () => near.destroy());
    near.on("close", () => far.destroy());
    far.on("close", () => near.destroy());
    far.on("data", (chunk) => void near.write(chunk));
    near.on("data", (chunk) => {
      if (chunk.includes("pg_cancel_backend")) cancels++;
      else far.write(chunk);
    });
  });
  await new Promise<void>((resolve) => relay.listen(socketPath, resolve));
  return {
    cancels: () => cancels,
    close() {
      for (const socket of sockets) socket.destroy();
      relay.close();
    },
  };
}

describePostgres("a lock timeout whose cancel gets no reply (requires TEAR_POSTGRES)", () => {
  // Catches: the host keeps the connection of a backend whose cancel outcome is unknown
  test("fails the trial and retires the connection", async () => {
    const host = postgresServer({ setup: migrate, gates: { ioDeadlineMs: IO_DEADLINE_MS } });
    const clients: Client[] = [];
    let relay: Awaited<ReturnType<typeof dropCancels>> | undefined;
    try {
      const trial = await host.trial();
      relay = await dropCancels(trial);
      const stalls: string[] = [];
      trial.gates.onStall((outcome) => stalls.push(...(outcome?.pendingIo ?? [])));
      for (let i = 0; i < 2; i++) clients.push(await connect(trial.url));
      const [holder, waiter] = clients as [Client, Client];
      await holder.query("BEGIN");
      await holder.query(ADD_ONE);

      const failure = await waiter.query(ADD_ONE).then(() => "committed", (error: Error) => error.message);
      expect(stalls).toEqual([expect.stringContaining("outcome unknown")]);
      expect(failure).toContain("Connection terminated");
      expect(relay.cancels()).toBe(1);
      expect(brief(trial.gates.takeEvents()).slice(-3)).toEqual([
        "db.wait c2: UPDATE accounts",
        "db.timeout c2: UPDATE accounts",
        "db.done c2: UPDATE accounts 08006",
      ]);
    } finally {
      await Promise.all(clients.map((client) => client.end().catch(() => {})));
      try {
        // The host still needs the relay to confirm the retired backend's exit.
        await host.close();
      } finally {
        relay?.close();
      }
    }
  }, 30_000);
});
