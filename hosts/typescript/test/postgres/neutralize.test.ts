import { afterAll, afterEach, beforeAll, describe, expect, test } from "bun:test";
import { Client } from "pg";
import { postgresServer, type PostgresHost, type PostgresTrial } from "../../src/db/index.ts";
import {
  buildBind,
  buildExecute,
  buildParse,
  buildPasswordMessage,
  buildQuery,
  buildStartupMessage,
  buildSync,
  readDataRow,
  readErrorResponse,
  readReadyForQuery,
} from "../../src/db/postgres/protocol.ts";
import { Wire } from "./wire.ts";

async function readUnit(wire: Wire) {
  let row: (string | null)[] | undefined;
  const errors: string[] = [];
  for (;;) {
    const { type, body } = await wire.next();
    if (type === "D") row = readDataRow(body);
    if (type === "E") errors.push(readErrorResponse(body).find((field) => field.type === "C")!.value);
    if (type === "Z") return { status: readReadyForQuery(body), row, errors };
  }
}

const describePostgres = process.env["TEAR_POSTGRES"] ? describe : describe.skip;
const LOCK_ROW = "SELECT id FROM items WHERE id = 1 FOR UPDATE";

describePostgres("PostgreSQL timeout neutralization (requires TEAR_POSTGRES)", () => {
  let host: PostgresHost;
  const clients: Client[] = [];

  async function open(url: string): Promise<Client> {
    const client = new Client({ connectionString: url, connectionTimeoutMillis: 2_000, query_timeout: 5_000 });
    client.on("error", () => {});
    clients.push(client);
    await client.connect();
    return client;
  }

  async function openWire(url: string): Promise<Wire> {
    const { port, username, password, pathname } = new URL(url);
    const wire = await Wire.connect(Number(port));
    try {
      wire.send(buildStartupMessage([["user", username], ["database", pathname.slice(1)]]));
      expect((await wire.next()).type).toBe("R");
      wire.send(buildPasswordMessage(password));
      expect((await readUnit(wire)).status).toBe("I");
      return wire;
    } catch (error) {
      wire.destroy();
      throw error;
    }
  }

  beforeAll(() => {
    host = postgresServer({
      gates: { onStuck: "fail", quietWindowMs: 0 },
      setup: async ({ url }) => {
        const client = await open(url);
        try {
          await client.query("CREATE TABLE items (id integer PRIMARY KEY)");
          await client.query("INSERT INTO items VALUES (1)");
          await client.query("ALTER ROLE app SET lock_timeout = '50ms'");
        } finally {
          await client.end();
        }
      },
    });
  });

  afterEach(async () => {
    await Promise.all(clients.splice(0).map((client) => client.end()));
  });

  afterAll(async () => {
    await host?.close();
  }, 30_000);

  async function holdRow(trial: PostgresTrial): Promise<Client> {
    const holder = await open(trial.url);
    await holder.query("BEGIN");
    await holder.query(LOCK_ROW);
    return holder;
  }

  async function expectRowAfterWait(trial: PostgresTrial, holder: Client, waiter: Client): Promise<void> {
    const waiting = waiter.query(LOCK_ROW).then(({ rows }) => ({ rows }), (error) => ({ error }));
    expect(await Promise.race([waiting, Bun.sleep(300).then(() => "waiting")])).toBe("waiting");
    await trial.gates.flush();
    expect(trial.gates.takeEvents()).toContainEqual({
      name: "db.wait", data: expect.objectContaining({ conn: "c2", sql: LOCK_ROW }),
    });
    await holder.query("COMMIT");
    expect(await waiting).toEqual({ rows: [{ id: 1 }] });
  }

  // Catches: SET LOCAL lock_timeout keeps its wall-clock effect
  test("keeps waiting for a row lock after SET LOCAL lock_timeout", async () => {
    const trial = await host.trial();
    const holder = await holdRow(trial);
    const waiter = await open(trial.url);
    await waiter.query("BEGIN");
    await waiter.query("SET LOCAL lock_timeout = '50ms'");

    await expectRowAfterWait(trial, holder, waiter);
  });

  for (const sql of [
    "SET lock_timeout = '50ms'",
    "SELECT set_config('lock_timeout', '50ms', false)",
  ]) {
    // Catches: a session timeout set outside a transaction takes effect on the next unit
    test(`keeps waiting for a row lock after ${sql}`, async () => {
      const trial = await host.trial();
      const holder = await holdRow(trial);
      const waiter = await open(trial.url);
      await waiter.query(sql);
      await expectRowAfterWait(trial, holder, waiter);
    });
  }

  // Catches: a SET executed through the extended protocol is missed
  test("keeps waiting for a row lock after extended SET LOCAL", async () => {
    const trial = await host.trial();
    const holder = await holdRow(trial);
    const waiter = await open(trial.url);
    await waiter.query("BEGIN");
    // A named query uses Parse, Bind, Execute and Sync even without parameters.
    await waiter.query({ name: "local_timeout", text: "SET LOCAL lock_timeout = '50ms'" });
    await expectRowAfterWait(trial, holder, waiter);
  });

  // Catches: the assert clears lock_timeout but leaves statement_timeout active
  test("clears statement_timeout before the next query", async () => {
    const client = await open((await host.trial()).url);
    await client.query("SET statement_timeout = '50ms'");
    expect((await client.query("SELECT pg_sleep(0.3)")).rowCount).toBe(1);
  });

  for (const [setting, inTransaction] of [
    ["idle_in_transaction_session_timeout", true],
    ["idle_session_timeout", false],
  ] as const) {
    // Catches: a lazy re-assert lets the idle timeout end the connection before the next unit
    test(`keeps the connection alive after setting ${setting}`, async () => {
      const client = await open((await host.trial()).url);
      const errors: { message: string; code?: unknown }[] = [];
      client.on("error", (error) => errors.push({ message: error.message, code: "code" in error ? error.code : undefined }));
      if (inTransaction) await client.query("BEGIN");
      await client.query(`SET ${inTransaction ? "LOCAL " : ""}${setting} = '50ms'`);
      await Bun.sleep(300);
      expect(errors).toEqual([]);
      expect((await client.query("SELECT 1 AS value")).rows).toEqual([{ value: 1 }]);
    });
  }

  // Catches: RESET brings back the timeout from the role
  test("clears the role timeout again after RESET", async () => {
    const trial = await host.trial();
    const client = await open(trial.url);
    expect((await trial.query("SELECT rolconfig::text FROM pg_roles WHERE rolname = 'app'")).rows)
      .toEqual([["{lock_timeout=50ms}"]]);
    await client.query("RESET lock_timeout");
    expect((await client.query("SHOW lock_timeout")).rows).toEqual([{ lock_timeout: "0" }]);
  });

  // Catches: the admin listener re-asserts after an extended SET
  test("keeps the timeout set through the admin listener", async () => {
    const admin = await open((await host.trial()).adminUrl);
    await admin.query({ name: "admin_timeout", text: "SET lock_timeout = '125ms'" });
    expect((await admin.query("SHOW lock_timeout")).rows).toEqual([{ lock_timeout: "125ms" }]);
  });

  // Catches: a re-assert in an aborted transaction prevents ROLLBACK TO SAVEPOINT
  test("recovers from a failing extended batch that set a timeout", async () => {
    const trial = await host.trial();
    const holder = await holdRow(trial);
    const wire = await openWire(trial.url);
    try {
      wire.send(buildQuery("BEGIN"));
      expect((await readUnit(wire)).status).toBe("T");
      wire.send(buildQuery("SAVEPOINT a"));
      expect((await readUnit(wire)).status).toBe("T");
      wire.send(Buffer.concat([
        buildParse("set_timeout", "SET LOCAL lock_timeout = '50ms'"),
        buildBind("", "set_timeout"),
        buildExecute(""),
        buildParse("fail", "SELECT 1 / 0"),
        buildBind("", "fail"),
        buildExecute(""),
        buildSync(),
      ]));
      expect(await readUnit(wire)).toEqual({ status: "E", row: undefined, errors: ["22012"] });

      wire.send(buildQuery("ROLLBACK TO SAVEPOINT a"));
      expect(await readUnit(wire)).toEqual({ status: "T", row: undefined, errors: [] });
      wire.send(buildQuery(LOCK_ROW));
      const waiting = readUnit(wire);
      expect(await Promise.race([waiting, Bun.sleep(300).then(() => "waiting")])).toBe("waiting");
      await holder.query("COMMIT");
      expect(await waiting).toEqual({ status: "T", row: ["1"], errors: [] });
    } finally {
      wire.destroy();
    }
  });

  for (const sql of [LOCK_ROW, "SAVEPOINT a", "RELEASE a", "ROLLBACK WORK TO SAVEPOINT a"]) {
    // Catches: a later Execute can wait or change a savepoint before the assert runs
    test(`refuses an extended SET LOCAL followed by ${sql}`, async () => {
      const wire = await openWire((await host.trial()).url);
      try {
        wire.send(buildQuery("BEGIN"));
        expect((await readUnit(wire)).status).toBe("T");
        wire.send(buildQuery("SAVEPOINT a"));
        expect((await readUnit(wire)).status).toBe("T");
        wire.send(Buffer.concat([
          buildParse("set_timeout", "SET LOCAL lock_timeout = '50ms'"),
          buildBind("", "set_timeout"),
          buildExecute(""),
          buildParse("later", sql),
          buildBind("", "later"),
          buildExecute(""),
          buildSync(),
        ]));
        const { type, body } = await wire.next();
        expect(type).toBe("E");
        const fields = new Map(readErrorResponse(body).map(({ type, value }) => [type, value]));
        expect([fields.get("S"), fields.get("C")]).toEqual(["FATAL", "0A000"]);
        expect(fields.get("M")).toMatch(/^tear: .*send the SET in its own batch.*Sync/);
        expect(await wire.nextOrClose()).toBeNull();
      } finally {
        wire.destroy();
      }
    });
  }

  // Catches: two simple statements run with no space for the assert between them
  test("refuses a simple Query with a trigger and a second statement", async () => {
    const client = await open((await host.trial()).url);
    await expect(client.query("SET lock_timeout = '50ms'; SELECT 1")).rejects.toMatchObject({
      code: "0A000",
      severity: "FATAL",
      message: expect.stringMatching(/^tear: .*send the SET as its own query/),
    });
  });

  // Catches: the re-assert enters the gates and adds a db event
  test("makes db events only for client units", async () => {
    const trial = await host.trial();
    const client = await open(trial.url);
    const set = "SET lock_timeout = '50ms'";
    const show = "SHOW lock_timeout";
    await client.query(set);
    await client.query(show);
    expect(trial.gates.takeEvents().map(({ name, data }) => [name, data.sql])).toEqual([
      ["db.release", set], ["db.done", set], ["db.release", show], ["db.done", show],
    ]);
  });

  // Catches: assert sent as a SELECT takes the snapshot
  test("can still set the isolation level after the re-assert", async () => {
    const client = await open((await host.trial()).url);
    await client.query("BEGIN");
    await client.query("SET LOCAL lock_timeout = '50ms'");
    await client.query("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ");
    expect((await client.query("SHOW transaction_isolation")).rows)
      .toEqual([{ transaction_isolation: "repeatable read" }]);
  });
});
