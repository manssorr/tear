import { afterAll, afterEach, beforeAll, describe, expect, test } from "bun:test";
import { once } from "node:events";
import { renameSync } from "node:fs";
import net from "node:net";
import path from "node:path";
import { Client } from "pg";
import { postgresServer, type PostgresHost, type PostgresTrial, type PostgresTrialTarget } from "../../src/db/index.ts";
import {
  buildParse,
  buildPasswordMessage,
  buildQuery,
  buildStartupMessage,
  buildSync,
  readDataRow,
  readErrorResponse,
} from "../../src/db/postgres/protocol.ts";
import { Wire } from "./wire.ts";

const describePostgres = process.env["TEAR_POSTGRES"] ? describe : describe.skip;
const LOCK_FIRST = "SELECT id FROM accounts WHERE id = 1 FOR UPDATE";
const LOCK_SECOND = "SELECT id FROM accounts WHERE id = 2 FOR UPDATE";
const TIMEOUT = { code: "55P03", message: "canceling statement due to lock timeout" };

async function connect(url: string): Promise<Client> {
  const client = new Client({ connectionString: url, connectionTimeoutMillis: 2_000, query_timeout: 5_000 });
  client.on("error", () => {});
  await client.connect();
  return client;
}

async function setup({ url }: PostgresTrialTarget): Promise<void> {
  const client = await connect(url);
  try {
    await client.query("CREATE TABLE accounts (id integer PRIMARY KEY)");
    await client.query("INSERT INTO accounts VALUES (1), (2)");
  } finally {
    await client.end();
  }
}

/** Holds the real monitor's cancel request at the owned server's socket. */
async function holdCancel(trial: PostgresTrial) {
  const { rows: [[dataDirectory, port]] } = await trial.query(
    "SELECT current_setting('data_directory'), current_setting('port')",
  );
  const directory = path.dirname(dataDirectory!);
  const socketPath = path.join(directory, ".s.PGSQL." + port);
  const real = path.join(directory, ".s.real");
  const sockets = new Set<net.Socket>();
  let release!: (send: () => void) => void;
  const requested = new Promise<() => void>((resolve) => (release = resolve));
  const relay = net.createServer((near) => {
    const far = net.connect({ path: real });
    sockets.add(near);
    sockets.add(far);
    for (const [a, b] of [[near, far], [far, near]]) {
      a.on("error", () => b.destroy());
      a.on("close", () => {
        sockets.delete(a);
        b.destroy();
      });
    }
    far.on("data", (chunk) => void near.write(chunk));
    near.on("data", (chunk) => {
      if (chunk.includes("pg_cancel_backend(")) release(() => far.write(chunk));
      else far.write(chunk);
    });
  });
  renameSync(socketPath, real);
  try {
    relay.listen(socketPath);
    await once(relay, "listening");
  } catch (error) {
    renameSync(real, socketPath);
    throw error;
  }
  return {
    requested,
    async close() {
      for (const socket of sockets) socket.destroy();
      await new Promise<void>((resolve) => relay.close(() => resolve()));
      renameSync(real, socketPath);
    },
  };
}

async function reply(wire: Wire) {
  let types = "";
  const codes: string[] = [];
  let data: (string | null)[] | undefined;
  for (;;) {
    const { type, body } = await wire.next();
    types += type;
    if (type === "D") data = readDataRow(body);
    if (type === "E") codes.push(readErrorResponse(body).find((field) => field.type === "C")!.value);
    if (type === "Z") return { types, codes, data };
  }
}

/** Gives a wrongly sent Parse time to reach its table lock before the cancel is sent. */
async function parseIsWaiting(trial: PostgresTrial, pid: string): Promise<boolean> {
  const deadline = performance.now() + 150;
  do {
    const { rows } = await trial.query(`SELECT cardinality(pg_blocking_pids(${pid})) > 0`);
    if (rows[0]?.[0] === "t") return true;
    await Bun.sleep(5);
  } while (performance.now() < deadline);
  return false;
}

describePostgres("tear-chosen PostgreSQL lock timeouts (requires TEAR_POSTGRES)", () => {
  let host: PostgresHost;
  const clients: Client[] = [];

  beforeAll(() => {
    host = postgresServer({ setup, gates: { ioDeadlineMs: 2_000, quietWindowMs: 0 } });
  });

  afterEach(async () => {
    await Promise.all(clients.splice(0).map((client) => client.end().catch(() => {})));
  });

  afterAll(async () => {
    await host?.close();
  }, 30_000);

  async function open(url: string): Promise<Client> {
    const client = await connect(url);
    clients.push(client);
    return client;
  }

  async function pair(trial: PostgresTrial) {
    const holder = await open(trial.url);
    const waiter = await open(trial.url);
    await holder.query("BEGIN");
    await holder.query(LOCK_FIRST);
    await waiter.query("BEGIN");
    return { holder, waiter };
  }

  function waitWithStallReport(trial: PostgresTrial, waiter: Client) {
    let report!: (pending: readonly string[]) => void;
    const reported = new Promise<readonly string[]>((resolve) => (report = resolve));
    const unsubscribe = trial.gates.onStall((outcome) => {
      if (outcome !== null) report(outcome.pendingIo);
    });
    const waiting = waiter.query(LOCK_FIRST);
    const stalled = Promise.race([
      reported,
      waiting.then(() => ["the waiter completed before the stall report"]),
    ]).finally(unsubscribe);
    return { waiting, stalled };
  }

  // Catches: a tear-chosen timeout keeps the server's cancel code or loses it on db.done
  test("reports 55P03 to the client and on db.done", async () => {
    const trial = await host.trial();
    const { waiter } = await pair(trial);
    await expect(waiter.query(LOCK_FIRST)).rejects.toMatchObject({
      ...TIMEOUT,
      severity: "ERROR",
      routine: expect.any(String),
    });
    expect(await trial.gates.settle()).toMatchObject({ settled: true });
    expect(trial.gates.takeEvents().slice(-2)).toEqual([
      { name: "db.timeout", data: expect.objectContaining({ conn: "c2" }) },
      { name: "db.done", data: expect.objectContaining({ conn: "c2", error: "55P03" }) },
    ]);
  }, 15_000);

  // Catches: the connection clears the aborted transaction before the app rolls back
  test("requires ROLLBACK before the waiter can run another statement", async () => {
    const { waiter } = await pair(await host.trial());
    await expect(waiter.query(LOCK_FIRST)).rejects.toMatchObject(TIMEOUT);
    await expect(waiter.query("SELECT 1 AS value")).rejects.toMatchObject({ code: "25P02" });
    await waiter.query("ROLLBACK");
    expect((await waiter.query("SELECT 1 AS value")).rows).toEqual([{ value: 1 }]);
  }, 15_000);

  // Catches: the timeout leaves the waiter's earlier row lock held
  test("releases the waiter's earlier row lock before ROLLBACK", async () => {
    const { holder, waiter } = await pair(await host.trial());
    await waiter.query(LOCK_SECOND);
    await expect(waiter.query(LOCK_FIRST)).rejects.toMatchObject(TIMEOUT);
    expect((await holder.query(LOCK_SECOND + " NOWAIT")).rows).toEqual([{ id: 2 }]);
  }, 15_000);

  // Catches: a user cancel shown as a lock timeout
  test("keeps the 57014 from an admin cancel", async () => {
    const trial = await host.trial({ gates: { onStuck: "fail" } });
    const { waiter } = await pair(trial);
    const pid = (await waiter.query("SELECT pg_backend_pid() AS pid")).rows[0].pid as number;
    const { waiting, stalled } = waitWithStallReport(trial, waiter);
    await stalled;
    expect((await trial.query(`SELECT pg_cancel_backend(${pid})`)).rows).toEqual([["t"]]);
    await expect(waiting).rejects.toMatchObject({ code: "57014", message: "canceling statement due to user request" });
    expect(await trial.gates.settle()).toMatchObject({ settled: true });
    expect(trial.gates.takeEvents().at(-1)).toEqual({
      name: "db.done", data: expect.objectContaining({ conn: "c2", error: "57014" }),
    });
  }, 15_000);

  // Catches: fail mode interrupts the waiter instead of reporting the stuck wait
  test("reports a stuck wait in fail mode and leaves it running", async () => {
    const trial = await host.trial({ gates: { onStuck: "fail" } });
    const { holder, waiter } = await pair(trial);
    const { waiting, stalled } = waitWithStallReport(trial, waiter);
    expect(await stalled).toEqual(["c2: SELECT accounts FOR UPDATE waits on a lock held by c1"]);
    await holder.query("COMMIT");
    expect((await waiting).rows).toEqual([{ id: 1 }]);
    expect(trial.gates.takeEvents().filter(({ name }) => name === "db.timeout")).toEqual([]);
  }, 15_000);

  // Catches: a cancel reaches a later statement on the same connection after ROLLBACK
  test("runs SELECT 1 after 50 timeouts and rollbacks", async () => {
    const trial = await host.trial();
    const { waiter } = await pair(trial);
    for (let run = 0; run < 50; run++) {
      if (run > 0) await waiter.query("BEGIN");
      await expect(waiter.query(LOCK_FIRST)).rejects.toMatchObject(TIMEOUT);
      await waiter.query("ROLLBACK");
      expect((await waiter.query("SELECT 1 AS value")).rows).toEqual([{ value: 1 }]);
    }
    expect(trial.gates.takeEvents().filter(({ name }) => name === "db.timeout")).toHaveLength(50);
  }, 30_000);

  // Catches: late cancel hits the next statement
  test("holds a pipelined prepare-only unit while a late cancel is pending", async () => {
    const trial = await host.trial();
    await trial.query("CREATE TABLE extra_accounts (id integer)");
    const relay = await holdCancel(trial);
    let wire: Wire | undefined;
    try {
      const holder = await open(trial.adminUrl);
      await holder.query("BEGIN");
      await holder.query(LOCK_FIRST);
      const blocker = await open(trial.adminUrl);
      await blocker.query("BEGIN; LOCK TABLE extra_accounts IN ACCESS EXCLUSIVE MODE");

      const { port, username, password, pathname } = new URL(trial.url);
      wire = await Wire.connect(Number(port));
      wire.send(buildStartupMessage([["user", username], ["database", pathname.slice(1)]]));
      expect((await wire.next()).type).toBe("R");
      wire.send(buildPasswordMessage(password));
      await reply(wire);
      wire.send(buildQuery("SELECT pg_backend_pid()"));
      const pid = (await reply(wire)).data?.[0];
      if (pid == null || !/^[0-9]+$/.test(pid)) throw new Error("no PostgreSQL backend PID");

      wire.send(Buffer.concat([
        buildQuery(LOCK_FIRST),
        buildParse("next_read", "SELECT id FROM extra_accounts"),
        buildSync(),
      ]));
      const firstReply = reply(wire);
      const sendCancel = await Promise.race([
        relay.requested,
        firstReply.then(() => { throw new Error("the waiting unit ended before the cancel request"); }),
      ]);
      await holder.query("COMMIT");
      expect(await firstReply).toEqual({ types: "TDCZ", codes: [], data: ["1"] });

      const sentEarly = await parseIsWaiting(trial, pid);
      // Keep an early Parse on its lock until the cancel reaches it. Otherwise free the table
      // now, so the Parse can finish without another lock wait after the cancel returns.
      if (!sentEarly) await blocker.query("COMMIT");
      sendCancel();
      expect(await reply(wire)).toEqual({ types: "1Z", codes: [], data: undefined });
      expect(sentEarly).toBe(false);
    } finally {
      wire?.destroy();
      try {
        await trial.close();
      } finally {
        await relay.close();
      }
    }
  }, 15_000);
});
