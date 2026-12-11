import { afterAll, afterEach, beforeAll, describe, expect, test } from "bun:test";
import { once } from "node:events";
import { mkdtempSync, rmSync } from "node:fs";
import net from "node:net";
import { join } from "node:path";
import { Client } from "pg";
import { postgresServer, type PostgresHost, type PostgresTrial } from "../../src/db/index.ts";
import { DbGates } from "../../src/db/gates.ts";
import {
  buildAuthenticationOk,
  buildBackendKeyData,
  buildBind,
  buildClose,
  buildDescribe,
  buildErrorResponse,
  buildExecute,
  buildParameterStatus,
  buildParse,
  buildPasswordMessage,
  buildQuery,
  buildReadyForQuery,
  buildStartupMessage,
  buildSync,
  buildTerminate,
  readErrorResponse,
  readParameterStatus,
  readQuery,
  readStartupPacket,
} from "../../src/db/postgres/protocol.ts";
import { PostgresProxyListener } from "../../src/db/postgres/proxy.ts";
import { postgresDialect } from "../../src/db/postgres/sql.ts";
import { Wire } from "./wire.ts";

const describePostgres = process.env["TEAR_POSTGRES"] ? describe : describe.skip;

async function connect(url: string): Promise<Client> {
  const client = new Client({ connectionString: url, connectionTimeoutMillis: 2_000, query_timeout: 3_000 });
  // Closing a trial also closes its clients.
  client.on("error", () => {});
  await client.connect();
  return client;
}

async function waitForPending(gates: DbGates, labels: string[]): Promise<void> {
  const deadline = performance.now() + 1_000;
  let pending: readonly string[];
  do {
    pending = (await gates.settle()).pendingIo;
    if (labels.every((label) => pending.includes(label))) return;
    await Bun.sleep(1);
  } while (performance.now() < deadline);
  expect(pending).toEqual(labels);
}

describePostgres("PostgreSQL simple query gates (requires TEAR_POSTGRES)", () => {
  let host: PostgresHost;
  const clients: Client[] = [];

  async function open(url: string): Promise<Client> {
    const client = await connect(url);
    clients.push(client);
    return client;
  }

  beforeAll(() => {
    host = postgresServer({
      setup: async ({ url }) => {
        const setup = await connect(url);
        try {
          await setup.query("CREATE TABLE accounts (id integer PRIMARY KEY, balance integer NOT NULL)");
          await setup.query("INSERT INTO accounts VALUES (1, 0)");
        } finally {
          await setup.end();
        }
      },
    });
  });

  afterEach(async () => {
    await Promise.all(clients.splice(0).map((client) => client.end()));
  });

  afterAll(async () => {
    await host?.close();
  });

  // Catches: statement reaches the server before its release
  test("holds an UPDATE until the gates release it", async () => {
    const trial = await host.trial();
    const client = await open(trial.url);
    trial.gates.pause();
    const updated = client.query("UPDATE accounts SET balance = 1");
    void updated.catch(() => {});

    await waitForPending(trial.gates, ["c1: UPDATE accounts"]);
    // A send before release can finish on the server while its gate still shows it as parked.
    await Promise.race([updated, Bun.sleep(50)]);
    expect((await trial.query("SELECT balance FROM accounts")).rows).toEqual([["0"]]);

    trial.gates.begin(undefined);
    trial.gates.resume();
    expect((await updated).rowCount).toBe(1);
    expect((await trial.query("SELECT balance FROM accounts")).rows).toEqual([["1"]]);
  });

  // Catches: the relay uses arrival order instead of the schedule
  test("releases two parked queries in schedule order", async () => {
    const trial = await host.trial();
    const first = await open(trial.url);
    const second = await open(trial.url);
    trial.gates.pause();
    const replies = Promise.all([
      first.query("UPDATE accounts SET balance = 1"),
      second.query("SELECT * FROM accounts FOR UPDATE"),
    ]);
    void replies.catch(() => {});

    await waitForPending(trial.gates, ["c1: UPDATE accounts", "c2: SELECT accounts FOR UPDATE"]);
    trial.gates.begin({ replay: [{ at: 0, pick: 1 }] });
    trial.gates.resume();
    const [, selected] = await replies;
    expect(selected.rows).toEqual([{ id: 1, balance: 0 }]);
    expect(trial.gates.takeEvents().filter(({ name }) => name === "db.release").map(({ data }) => data.conn))
      .toEqual(["c2", "c1"]);
  });

  // Catches: the gates summarize PostgreSQL text with the MySQL dialect
  test("uses PostgreSQL labels on the db stream", async () => {
    const trial = await host.trial();
    const first = await open(trial.url);
    const second = await open(trial.url);
    await first.query('UPDATE "public"."accounts" SET balance = 1');
    await second.query('SELECT * FROM "public"."accounts" FOR UPDATE');
    await second.query('SELECT * FROM "public"."accounts" FOR NO KEY UPDATE');

    const labels = trial.gates.takeEvents().filter(({ name }) => name === "db.release").map(({ data }) => data.label);
    expect(labels).toEqual([
      "c1: UPDATE accounts",
      "c2: SELECT accounts FOR UPDATE",
      "c2: SELECT accounts FOR NO KEY UPDATE",
    ]);
  });

  // Catches: a SQLSTATE reaches the client but is lost from db.done
  test("reports the same unique violation to the client and the gates", async () => {
    const trial = await host.trial();
    const client = await open(trial.url);
    await expect(client.query("INSERT INTO accounts VALUES (1, 8)")).rejects.toMatchObject({ code: "23505" });

    const done = trial.gates.takeEvents().filter(({ name }) => name === "db.done");
    expect(done).toEqual([expect.objectContaining({ data: expect.objectContaining({ conn: "c1", error: "23505" }) })]);
  });

  // Catches: connection names keep counting across trials
  test("starts connection names at c1 in each trial", async () => {
    for (let i = 0; i < 2; i++) {
      const trial = await host.trial();
      const client = await open(trial.url);
      await client.query("SELECT 2");

      const names = trial.gates.takeEvents().filter(({ name }) => name === "db.release").map(({ data }) => data.conn);
      expect(names).toEqual(["c1"]);
    }
  });

  // Catches: the admin listener submits to the trial's gates
  test("answers the admin URL while an app query is parked", async () => {
    const trial = await host.trial();
    const app = await open(trial.url);
    const admin = await open(trial.adminUrl);
    trial.gates.pause();
    const updated = app.query("UPDATE accounts SET balance = 1");
    void updated.catch(() => {});

    await waitForPending(trial.gates, ["c1: UPDATE accounts"]);
    expect((await admin.query("SELECT balance FROM accounts")).rows).toEqual([{ balance: 0 }]);
    expect(trial.gates.takeEvents()).toEqual([]);
    trial.gates.resume();
    await updated;
  });

  // Catches: an app query skipped as a health check
  test("gates an exact SELECT 1 as the first query on an idle connection", async () => {
    const trial = await host.trial();
    const client = await open(trial.url);
    trial.gates.pause();
    const selected = client.query("SELECT 1");
    void selected.catch(() => {});

    await waitForPending(trial.gates, ["c1: SELECT"]);
    expect(trial.gates.takeEvents().filter(({ name }) => name === "db.release")).toEqual([]);
    trial.gates.resume();
    expect((await selected).rows).toEqual([{ "?column?": 1 }]);
    const released = trial.gates.takeEvents().filter(({ name }) => name === "db.release");
    expect(released).toEqual([expect.objectContaining({ data: expect.objectContaining({ sql: "SELECT 1" }) })]);
  });

  // Catches: an empty query waits for a choice point
  test("runs empty queries as housekeeping while the gates are paused", async () => {
    const trial = await host.trial();
    const client = await open(trial.url);
    trial.gates.pause();
    await client.query("");
    await client.query("/* empty */ ; -- empty");

    expect(trial.gates.takeEvents().map(({ name }) => name)).toEqual(["db.done", "db.done"]);
  });

  // Catches: closing the relay leaves a parked submission in the gates
  test("removes a parked query when the trial aborts", async () => {
    const trial = await host.trial();
    const client = await open(trial.url);
    trial.gates.pause();
    const updated = client.query("UPDATE accounts SET balance = 1");
    void updated.catch(() => {});

    await waitForPending(trial.gates, ["c1: UPDATE accounts"]);
    await trial.abort();
    await expect(updated).rejects.toThrow();
    expect(await trial.gates.settle()).toMatchObject({ settled: true, pendingIo: [] });
  });
});

describePostgres("PostgreSQL quiet window (requires TEAR_POSTGRES)", () => {
  const ROUNDS = 20;
  const QUERIES = 5;
  /** Real ms of client work after a reply: more than the turn rule waits, less than the window. */
  const CLIENT_WORK_MS = 5;
  let host: PostgresHost;

  beforeAll(() => {
    host = postgresServer();
  });

  afterAll(async () => {
    await host?.close();
  });

  /** Two actors, each with awaited queries one after the other. Returns what each choice saw. */
  async function choices(gates?: { quietWindowMs: number }): Promise<{ runnable: string[][]; released: string }> {
    const trial = await host.trial({ gates });
    const clients: Client[] = [];
    try {
      for (let i = 0; i < 2; i++) clients.push(await connect(trial.url));
      // Both first queries are parked before the first choice.
      trial.gates.pause();
      const actors = Promise.all(
        clients.map(async (client) => {
          for (let query = 0; query < QUERIES; query++) {
            await client.query("SELECT 1");
            await Bun.sleep(CLIENT_WORK_MS);
          }
        }),
      );
      void actors.catch(() => {});
      await waitForPending(trial.gates, ["c1: SELECT", "c2: SELECT"]);
      trial.gates.begin(undefined);
      trial.gates.resume();
      await actors;
      const released = trial.gates.takeEvents().filter(({ name }) => name === "db.release");
      return {
        runnable: trial.gates.log().decisions.map((decision) => decision.runnable),
        released: released.map(({ data }) => data.conn).join(" "),
      };
    } finally {
      await Promise.all(clients.map((client) => client.end()));
      await trial.close();
    }
  }

  // The default order takes c1 while it has a unit, so c2's first unit stays a candidate.
  const expected = {
    runnable: Array.from({ length: QUERIES }, (_, query) => [String(1_000_001 + query), "2000001"]),
    released: [...Array(QUERIES).fill("c1"), ...Array(QUERIES).fill("c2")].join(" "),
  };

  // Catches: postgresServer() leaves the shared window of 0, so an actor's next unit misses a choice
  test("has both actors at each choice with the host default", async () => {
    for (let round = 0; round < ROUNDS; round++) expect(await choices()).toEqual(expected);
  }, 60_000);

  // Catches: an explicit quietWindowMs of 0 is replaced by the host default
  test("misses units with an explicit quiet window of 0", async () => {
    let missed = 0;
    for (let round = 0; round < ROUNDS; round++) {
      if (!Bun.deepEquals(await choices({ quietWindowMs: 0 }), expected)) missed++;
    }
    expect(missed).toBeGreaterThan(0);
  }, 60_000);
});

/** A logged-in raw connection to a trial URL, for batches that `pg` does not produce. */
async function openWire(url: string): Promise<Wire> {
  const { port, username, password, pathname } = new URL(url);
  const wire = await Wire.connect(Number(port));
  wire.send(buildStartupMessage([["user", username], ["database", pathname.slice(1)]]));
  expect((await wire.next()).type).toBe("R");
  wire.send(buildPasswordMessage(password));
  while ((await wire.next()).type !== "Z");
  return wire;
}

/** Sends one unit and reads its reply up to ReadyForQuery. */
async function unit(wire: Wire, ...messages: Buffer[]): Promise<{ types: string; codes: string[] }> {
  wire.send(Buffer.concat(messages));
  let types = "";
  const codes: string[] = [];
  for (;;) {
    const { type, body } = await wire.next();
    types += type;
    if (type === "E") codes.push(...readErrorResponse(body).filter((field) => field.type === "C").map(({ value }) => value));
    if (type === "Z") return { types, codes };
  }
}

/** One extended unit that runs the statement with no parameters through the unnamed portal. */
function run(statement: string): Buffer {
  return Buffer.concat([buildBind("", statement), buildExecute(""), buildSync()]);
}

/** Waits until the server shows `count` sessions that wait for a lock. */
async function waitForLockWaits(trial: PostgresTrial, count: number): Promise<void> {
  const deadline = performance.now() + 1_000;
  let waits: string | null | undefined;
  do {
    waits = (await trial.query("SELECT count(*) FROM pg_stat_activity WHERE wait_event_type = 'Lock'")).rows[0]?.[0];
    if (waits === String(count)) return;
    await Bun.sleep(5);
  } while (performance.now() < deadline);
  expect(waits).toBe(String(count));
}

function released(gates: DbGates): (string | undefined)[] {
  return gates.takeEvents().filter(({ name }) => name === "db.release").map(({ data }) => data.label);
}

describePostgres("PostgreSQL extended query gates (requires TEAR_POSTGRES)", () => {
  let host: PostgresHost;
  const clients: Client[] = [];
  const wires: Wire[] = [];

  async function open(url: string): Promise<Client> {
    const client = await connect(url);
    clients.push(client);
    return client;
  }

  async function raw(url: string): Promise<Wire> {
    const wire = await openWire(url);
    wires.push(wire);
    return wire;
  }

  beforeAll(() => {
    host = postgresServer({
      setup: async ({ url }) => {
        const setup = await connect(url);
        try {
          await setup.query("CREATE TABLE accounts (id integer PRIMARY KEY, balance integer NOT NULL)");
          await setup.query("INSERT INTO accounts VALUES (1, 0)");
        } finally {
          await setup.end();
        }
      },
    });
  });

  afterEach(async () => {
    for (const wire of wires.splice(0)) wire.destroy();
    await Promise.all(clients.splice(0).map((client) => client.end()));
  });

  afterAll(async () => {
    await host?.close();
  });

  // Catches: a batch reaches the server before its release
  test("holds a parameter query until the gates release it", async () => {
    const trial = await host.trial();
    const client = await open(trial.url);
    trial.gates.pause();
    const updated = client.query("UPDATE accounts SET balance = $1 WHERE id = $2", [5, 1]);
    void updated.catch(() => {});

    await waitForPending(trial.gates, ["c1: UPDATE accounts"]);
    await Promise.race([updated, Bun.sleep(50)]);
    expect((await trial.query("SELECT balance FROM accounts")).rows).toEqual([["0"]]);

    trial.gates.begin(undefined);
    trial.gates.resume();
    expect((await updated).rowCount).toBe(1);
    expect((await trial.query("SELECT balance FROM accounts")).rows).toEqual([["5"]]);
    expect(released(trial.gates)).toEqual(["c1: UPDATE accounts"]);
  });

  // Catches: a statement name is forgotten when the unit of its Parse ends
  test("labels each run of a named statement the same", async () => {
    const trial = await host.trial();
    const client = await open(trial.url);
    const lock = { name: "lock", text: "SELECT balance FROM accounts WHERE id = $1 FOR UPDATE", values: [1] };
    await client.query(lock);
    await client.query(lock);

    expect(released(trial.gates)).toEqual(["c1: SELECT accounts FOR UPDATE", "c1: SELECT accounts FOR UPDATE"]);
  });

  // Catches: label of the wrong prepared statement
  test("labels an execution with the statement of its portal", async () => {
    const trial = await host.trial();
    const client = await open(trial.url);
    const add = { name: "add", text: "UPDATE accounts SET balance = balance + $1", values: [1] };
    await client.query(add);
    await client.query({ name: "read", text: "SELECT balance FROM accounts WHERE id = $1", values: [1] });
    trial.gates.takeEvents();
    await client.query(add);

    expect(released(trial.gates)).toEqual(["c1: UPDATE accounts"]);
  });

  // Catches: a prepare-only batch waits for a choice point
  test("runs a prepare-only batch while another connection is parked", async () => {
    const trial = await host.trial();
    const parked = await open(trial.url);
    const wire = await raw(trial.url);
    trial.gates.pause();
    const updated = parked.query("UPDATE accounts SET balance = 1");
    void updated.catch(() => {});
    await waitForPending(trial.gates, ["c1: UPDATE accounts"]);

    const reply = await unit(
      wire,
      buildParse("read", "SELECT balance FROM accounts WHERE id = $1"),
      buildDescribe("S", "read"),
      buildSync(),
    );

    // ParseComplete, ParameterDescription, RowDescription, ReadyForQuery
    expect(reply.types).toBe("1tTZ");
    expect(released(trial.gates)).toEqual([]);
    trial.gates.resume();
    await updated;
  });

  // Catches: only a Parse in the same unit names the statement that runs
  test("labels a later unit with a statement prepared in an earlier one", async () => {
    const trial = await host.trial();
    const wire = await raw(trial.url);
    await unit(wire, buildParse("share", "SELECT balance FROM accounts FOR SHARE"), buildSync());
    expect(released(trial.gates)).toEqual([]);

    expect((await unit(wire, run("share"))).types).toBe("2DCZ");
    expect(released(trial.gates)).toEqual(["c1: SELECT accounts FOR SHARE"]);
  });

  // Catches: the SQLSTATE of a batch is lost from db.done
  test("reports the unique violation of a parameter query to the gates", async () => {
    const trial = await host.trial();
    const client = await open(trial.url);
    await expect(client.query("INSERT INTO accounts VALUES ($1, $2)", [1, 8])).rejects.toMatchObject({ code: "23505" });

    const done = trial.gates.takeEvents().filter(({ name }) => name === "db.done");
    expect(done.map(({ data }) => data.error)).toEqual(["23505"]);
  });

  // Catches: an ungated listener refuses or gates an extended batch
  test("relays a parameter query on the admin URL with no gate", async () => {
    const trial = await host.trial();
    const admin = await open(trial.adminUrl);
    trial.gates.pause();

    expect((await admin.query("SELECT balance FROM accounts WHERE id = $1", [1])).rows).toEqual([{ balance: 0 }]);
    expect(trial.gates.takeEvents()).toEqual([]);
  });

  // Catches: connections share one map of statement names
  test("keeps statement names apart for each connection", async () => {
    const trial = await host.trial();
    const first = await raw(trial.url);
    const second = await raw(trial.url);
    await unit(first, buildParse("s", "UPDATE accounts SET balance = balance"), buildSync());
    await unit(second, buildParse("s", "SELECT balance FROM accounts"), buildSync());
    await unit(first, run("s"));

    expect(released(trial.gates)).toEqual(["c1: UPDATE accounts"]);
  });

  // Catches: a closed statement or portal keeps its label
  test("forgets a closed statement and a closed portal", async () => {
    const trial = await host.trial();
    const wire = await raw(trial.url);
    await unit(wire, buildQuery("BEGIN"));
    await unit(wire, buildParse("s", "SELECT balance FROM accounts"), buildBind("p", "s"), buildSync());
    await unit(wire, buildClose("S", "s"), buildSync());
    trial.gates.takeEvents();

    // The server keeps the portal when its statement closes.
    expect((await unit(wire, buildExecute("p"), buildSync())).types).toBe("DCZ");
    expect(released(trial.gates)).toEqual(["c1: SELECT accounts"]);
    await unit(wire, buildClose("P", "p"), buildSync());
    expect((await unit(wire, buildExecute("p"), buildSync())).codes).toEqual(["34000"]);
    expect(released(trial.gates)).toEqual(["c1: command"]);

    await unit(wire, buildQuery("ROLLBACK"));
    trial.gates.takeEvents();
    expect((await unit(wire, run("s"))).codes).toEqual(["26000"]);
    expect(released(trial.gates)).toEqual(["c1: command"]);
  });

  // Catches: a portal takes the text of a Parse that came after its Bind
  test("keeps the label of a portal when the unnamed statement is replaced", async () => {
    const trial = await host.trial();
    const wire = await raw(trial.url);
    await unit(wire, buildQuery("BEGIN"));
    await unit(wire, buildParse("", "SELECT balance FROM accounts FOR UPDATE"), buildBind("p", ""), buildSync());
    await unit(wire, buildParse("", "UPDATE accounts SET balance = 9"), buildSync());
    trial.gates.takeEvents();

    expect((await unit(wire, buildExecute("p"), buildSync())).types).toBe("DCZ");
    expect(released(trial.gates)).toEqual(["c1: SELECT accounts FOR UPDATE"]);
  });

  // Catches: a prepare that waits on a table lock is not a lock wait, so the gates cannot end it
  test("times out a prepare that waits on a table lock", async () => {
    const trial = await host.trial();
    const holder = await open(trial.url);
    const wire = await raw(trial.url);
    await holder.query("BEGIN");
    await holder.query("LOCK TABLE accounts IN ACCESS EXCLUSIVE MODE");
    trial.gates.takeEvents();
    const prepare = [buildParse("read", "SELECT balance FROM accounts"), buildDescribe("S", "read"), buildSync()];

    expect((await unit(wire, ...prepare)).codes).toEqual(["55P03"]);
    const timeouts = trial.gates.takeEvents().filter(({ name }) => name === "db.timeout");
    expect(timeouts.map(({ data }) => data.label)).toEqual(["c2: command"]);
    await holder.query("COMMIT");
    expect((await unit(wire, ...prepare)).types).toBe("1tTZ");
  });

  // Catches: a prepare that waits on a table lock does not end when the holder commits
  test("ends a waiting prepare after the holder commits", async () => {
    const trial = await host.trial();
    const holder = await open(trial.url);
    const wire = await raw(trial.url);
    await holder.query("BEGIN");
    await holder.query("LOCK TABLE accounts IN ACCESS EXCLUSIVE MODE");
    trial.gates.pause();
    const committed = holder.query("COMMIT");
    void committed.catch(() => {});
    await waitForPending(trial.gates, ["c1: COMMIT"]);
    let ended = false;
    const prepared = unit(wire, buildParse("read", "SELECT balance FROM accounts"), buildSync())
      .finally(() => (ended = true));
    void prepared.catch(() => {});
    await waitForLockWaits(trial, 1);
    expect(ended).toBe(false);
    trial.gates.takeEvents();

    trial.gates.begin(undefined);
    trial.gates.resume();
    expect((await prepared).types).toBe("1Z");
    await committed;
    const events = trial.gates.takeEvents().map(({ name, data }) => `${name} ${data.label}`);
    expect(events).toContain("db.wait c2: command");
    expect(events.filter((event) => event.startsWith("db.timeout"))).toEqual([]);
  });

  // Catches: a refused Parse replaces the statement, so its row lock wait looks like a plain read
  test("times out the statement that the server kept after a refused Parse", async () => {
    const trial = await host.trial();
    const holder = await open(trial.url);
    const wire = await raw(trial.url);
    await unit(wire, buildParse("s", "UPDATE accounts SET balance = balance + 1"), buildSync());
    expect((await unit(wire, buildParse("s", "SELECT 1"), buildSync())).codes).toEqual(["42P05"]);
    await holder.query("BEGIN");
    await holder.query("UPDATE accounts SET balance = 5");
    trial.gates.takeEvents();

    expect((await unit(wire, run("s"))).codes).toEqual(["55P03"]);
    const timeouts = trial.gates.takeEvents().filter(({ name }) => name === "db.timeout");
    expect(timeouts.map(({ data }) => data.label)).toEqual(["c2: UPDATE accounts"]);
    await holder.query("ROLLBACK");
  });

  // Catches: a Parse or a Close that the server skipped after an error changes what the proxy knows
  test("ignores the messages that the server skips after an error", async () => {
    const trial = await host.trial();
    const wire = await raw(trial.url);
    await unit(wire, buildParse("s", "SELECT balance FROM accounts"), buildSync());
    const refused = await unit(
      wire,
      buildParse("s", "SELECT 1"),
      buildClose("S", "s"),
      buildParse("t", "SELECT 2"),
      buildSync(),
    );
    expect(refused.codes).toEqual(["42P05"]);
    trial.gates.takeEvents();

    expect((await unit(wire, run("t"))).codes).toEqual(["26000"]);
    expect(released(trial.gates)).toEqual(["c1: command"]);
    expect((await unit(wire, run("s"))).types).toBe("2DCZ");
    expect(released(trial.gates)).toEqual(["c1: SELECT accounts"]);
  });

  // Catches: a Bind that the server refused changes what the proxy knows of the portal
  test("keeps the portal that the server kept after a refused Bind", async () => {
    const trial = await host.trial();
    const wire = await raw(trial.url);
    await unit(wire, buildQuery("BEGIN"));
    await unit(wire, buildParse("u", "UPDATE accounts SET balance = 7"), buildBind("p", "u"), buildSync());
    await unit(wire, buildParse("r", "SELECT balance FROM accounts"), buildSync());
    await unit(wire, buildQuery("SAVEPOINT before_bind"));
    expect((await unit(wire, buildBind("p", "r"), buildSync())).codes).toEqual(["42P03"]);
    await unit(wire, buildQuery("ROLLBACK TO SAVEPOINT before_bind"));
    trial.gates.takeEvents();

    expect((await unit(wire, buildExecute("p"), buildSync())).types).toBe("CZ");
    expect(released(trial.gates)).toEqual(["c1: UPDATE accounts"]);
  });

  // Catches: the label is read before the server confirmed the Parse of the unit in front
  test("labels a pipelined execution with the statement of the unit in front", async () => {
    const trial = await host.trial();
    const wire = await raw(trial.url);
    const first = await unit(wire, buildParse("v", "SELECT balance FROM accounts FOR SHARE"), buildSync(), run("v"));
    const second = await unit(wire);

    expect([first.types, second.types]).toEqual(["1Z", "2DCZ"]);
    expect(released(trial.gates)).toEqual(["c1: SELECT accounts FOR SHARE"]);
  });

  // Catches: a batch with two Execute messages is labelled with one of them
  test("labels a batch with each executed statement in order", async () => {
    const trial = await host.trial();
    const wire = await raw(trial.url);
    const reply = await unit(
      wire,
      buildParse("u", "UPDATE accounts SET balance = 1 -- first"),
      buildParse("r", "SELECT balance FROM accounts"),
      buildBind("a", "u"),
      buildExecute("a"),
      buildBind("b", "r"),
      buildExecute("b"),
      buildSync(),
    );

    expect(reply.types).toBe("112C2DCZ");
    expect(released(trial.gates)).toEqual(["c1: UPDATE accounts; SELECT accounts"]);
  });
});

/** A PostgreSQL peer whose replies the test controls at each unit boundary. */
async function withPeer(
  run: (client: Wire, peer: Wire, socket: net.Socket, gates: DbGates) => Promise<void>,
  options: {
    readonly waiting?: () => boolean;
    readonly interrupted?: (serverId: string) => void;
    readonly quietWindowMs?: number;
  } = {},
): Promise<void> {
  const dir = mkdtempSync(join(process.env["TMPDIR"] || "/tmp", "peer-"));
  const socketPath = join(dir, "pg.sock");
  const upstream = net.createServer();
  const gates = new DbGates({ dialect: postgresDialect, quietWindowMs: options.quietWindowMs });
  const proxy = new PostgresProxyListener({ socketPath, user: "app", database: "app", password: "test" });
  let client: Wire | undefined;
  let socket: net.Socket | undefined;
  try {
    upstream.listen(socketPath);
    await once(upstream, "listening");
    const accepted = once(upstream, "connection");
    proxy.beginTrial({
      gates,
      probe: {
        track: async () => {},
        untrack: async () => {},
        snapshot: async () => ({ waiting: new Set(options.waiting?.() ? ["4321"] : []), edges: [] }),
        interrupt: async (serverId) => {
          options.interrupted?.(serverId);
          return "sent";
        },
        pendingInterrupt: () => undefined,
        close: () => {},
      },
    });
    client = await Wire.connect(await proxy.listen());
    client.send(buildStartupMessage([["user", "app"], ["database", "app"]]));
    expect((await client.next()).type).toBe("R");
    client.send(buildPasswordMessage("test"));

    [socket] = await accepted as [net.Socket];
    socket.setTimeout(2_500, () => socket?.destroy(new Error("Peer: socket timed out")));
    const peer = new Wire(socket);
    expect(readStartupPacket(await peer.startup())?.packet.kind).toBe("StartupMessage");
    peer.send(Buffer.concat([
      buildAuthenticationOk(),
      buildBackendKeyData({ processId: 4321, secret: 84 }),
      buildReadyForQuery("I"),
    ]));
    // The proxy's session-start assert: the client is ready when the server answered it.
    await readPeerQuery(peer);
    peer.send(buildReadyForQuery("I"));
    for (const type of ["R", "K", "Z"]) expect((await client.next()).type).toBe(type);

    await run(client, peer, socket, gates);
  } finally {
    client?.destroy();
    socket?.destroy();
    await proxy.close();
    gates.teardown();
    await new Promise<void>((resolve) => upstream.close(() => resolve()));
    rmSync(dir, { recursive: true, force: true });
  }
}

async function readPeerQuery(peer: Wire): Promise<string> {
  const { type, body } = await peer.next();
  expect(type).toBe("Q");
  return readQuery(body);
}

const COMMAND_COMPLETE = Buffer.from("430000000d53454c454354203100", "hex");

describe("PostgreSQL query relay against a scripted peer", () => {
  // Catches: a pipelined query replaces the active unit before its ReadyForQuery
  test("submits a pipelined query only when the first unit ends", async () => {
    await withPeer(async (client, peer, _socket, gates) => {
      client.send(Buffer.concat([buildQuery("SELECT 2"), buildQuery("SELECT 3")]));
      expect(await readPeerQuery(peer)).toBe("SELECT 2");
      gates.pause();
      peer.send(COMMAND_COMPLETE);
      expect((await client.next()).type).toBe("C");
      expect((await gates.settle()).pendingIo).toEqual(["c1: SELECT"]);

      peer.send(buildReadyForQuery("I"));
      expect((await client.next()).type).toBe("Z");
      expect(gates.takeEvents().map(({ name, data }) => [name, data.sql])).toEqual([
        ["db.release", "SELECT 2"],
        ["db.done", "SELECT 2"],
      ]);
      gates.resume();
      expect(await readPeerQuery(peer)).toBe("SELECT 3");
      peer.send(Buffer.concat([COMMAND_COMPLETE, buildReadyForQuery("I")]));
      expect((await client.next()).type).toBe("C");
      expect((await client.next()).type).toBe("Z");
      expect(gates.takeEvents().map(({ name, data }) => [name, data.sql])).toEqual([
        ["db.release", "SELECT 3"],
        ["db.done", "SELECT 3"],
      ]);
    });
  });

  // Catches: the relay drops NoticeResponse or ParameterStatus between query units
  test("forwards notices and parameter changes between units", async () => {
    await withPeer(async (client, peer, _socket, gates) => {
      client.send(buildQuery("SELECT 2"));
      expect(await readPeerQuery(peer)).toBe("SELECT 2");
      peer.send(Buffer.concat([COMMAND_COMPLETE, buildReadyForQuery("I")]));
      expect((await client.next()).type).toBe("C");
      expect((await client.next()).type).toBe("Z");

      gates.pause();
      client.send(buildQuery("SELECT 3"));
      await waitForPending(gates, ["c1: SELECT"]);
      const notice = buildErrorResponse({ severity: "NOTICE", code: "00000", message: "peer notice" });
      notice[0] = "N".charCodeAt(0);
      peer.send(Buffer.concat([notice, buildParameterStatus("application_name", "peer"), notice]));

      const note = await client.next();
      expect(note.type).toBe("N");
      expect(readErrorResponse(note.body)).toContainEqual({ type: "M", value: "peer notice" });
      const setting = await client.next();
      expect(setting.type).toBe("S");
      expect(readParameterStatus(setting.body)).toEqual(["application_name", "peer"]);
      expect((await client.next()).type).toBe("N");
      expect(gates.takeEvents().map(({ name, data }) => [name, data.sql, data.error])).toEqual([
        ["db.release", "SELECT 2", undefined],
        ["db.done", "SELECT 2", undefined],
      ]);
      gates.resume();
      expect(await readPeerQuery(peer)).toBe("SELECT 3");
    });
  });

  // Catches: a later ErrorResponse overwrites the unit's first SQLSTATE
  test("keeps the first SQLSTATE until ReadyForQuery", async () => {
    await withPeer(async (client, peer, _socket, gates) => {
      client.send(buildQuery("SELECT 2"));
      expect(await readPeerQuery(peer)).toBe("SELECT 2");
      peer.send(Buffer.concat([
        buildErrorResponse({ severity: "ERROR", code: "23505", message: "first error" }),
        buildErrorResponse({ severity: "ERROR", code: "25P02", message: "second error" }),
      ]));
      expect((await client.next()).type).toBe("E");
      expect((await client.next()).type).toBe("E");
      expect(gates.takeEvents().map(({ name }) => name)).toEqual(["db.release"]);
      peer.send(buildReadyForQuery("E"));
      expect((await client.next()).type).toBe("Z");
      expect(gates.takeEvents().map(({ name, data }) => [name, data.error])).toEqual([["db.done", "23505"]]);
    });
  });

  // Catches: a sent unit remains in flight if the connection ends without ReadyForQuery
  test("clears a sent unit when the peer closes without ReadyForQuery", async () => {
    await withPeer(async (client, peer, _socket, gates) => {
      client.send(buildQuery("SELECT 2"));
      expect(await readPeerQuery(peer)).toBe("SELECT 2");
      gates.pause();
      peer.destroy();
      expect(await client.nextOrClose()).toBeNull();
      expect(await gates.settle()).toMatchObject({ settled: true, pendingIo: [] });
    });
  });

  // Catches: the relay keeps reading the upstream while the client write buffer is full
  test("limits upstream bytes accepted while a client stops reading", async () => {
    await withPeer(async (client, peer, socket, gates) => {
      client.send(buildQuery("SELECT 2"));
      expect(await readPeerQuery(peer)).toBe("SELECT 2");

      const mib = 1024 * 1024;
      const valueBytes = 32 * mib;
      const header = Buffer.alloc(11);
      header[0] = "D".charCodeAt(0);
      header.writeInt32BE(10 + valueBytes, 1);
      header.writeInt16BE(1, 5);
      header.writeInt32BE(valueBytes, 7);
      peer.send(header);

      let written = 0;
      let progressed!: () => void;
      const firstChunk = new Promise<void>((resolve) => (progressed = resolve));
      const chunk = Buffer.alloc(64 * 1024, "x");
      const stream = (async () => {
        while (written < valueBytes) {
          await new Promise<void>((resolve, reject) => {
            socket.write(chunk, (error) => error ? reject(error) : resolve());
          });
          written += chunk.length;
          if (written === chunk.length) progressed();
        }
        peer.send(Buffer.concat([COMMAND_COMPLETE, buildReadyForQuery("I")]));
      })();
      void stream.catch(() => {});

      const started = await Promise.race([
        firstChunk.then(() => true), stream.then(() => true), Bun.sleep(1_000).then(() => false),
      ]);
      expect(started).toBe(true);
      await Promise.race([stream, Bun.sleep(400)]);
      // Counts data accepted by the upstream socket while the client reads none of the row.
      // The allowance covers the socket buffers on both legs, with room for the relay's chunk.
      expect(written).toBeLessThan(16 * mib);

      const row = await client.next();
      expect(row.type).toBe("D");
      expect(row.body.length).toBe(6 + valueBytes);
      expect((await client.next()).type).toBe("C");
      expect((await client.next()).type).toBe("Z");
      await stream;
      expect((await gates.settle()).settled).toBe(true);
    });
  }, 10_000);
});

const EXTENDED = [buildParse("", "SELECT 2"), buildBind("", ""), buildExecute(""), buildSync()];

async function readPeerTypes(peer: Wire, count: number): Promise<string> {
  let types = "";
  for (let i = 0; i < count; i++) types += (await peer.next()).type;
  return types;
}

describe("PostgreSQL extended relay against a scripted peer", () => {
  // Catches: a unit is submitted before its Sync
  test("submits an extended unit only after its Sync", async () => {
    await withPeer(async (client, peer, _socket, gates) => {
      client.send(Buffer.concat(EXTENDED.slice(0, 3)));
      await Bun.sleep(30);
      expect(gates.takeEvents()).toEqual([]);

      client.send(EXTENDED[3]);
      expect(await readPeerTypes(peer, 4)).toBe("PBES");
      expect(gates.takeEvents().map(({ name, data }) => [name, data.sql])).toEqual([["db.release", "SELECT 2"]]);
    });
  });

  // Catches: a later unit reaches the server before the ReadyForQuery of the current one
  test("buffers a second extended unit until the first one ends", async () => {
    await withPeer(async (client, peer, _socket, gates) => {
      client.send(Buffer.concat([...EXTENDED, run("")]));
      expect(await readPeerTypes(peer, 4)).toBe("PBES");
      gates.pause();
      await Bun.sleep(30);
      expect((await gates.settle()).pendingIo).toEqual(["c1: SELECT"]);
      expect(gates.takeEvents().map(({ name }) => name)).toEqual(["db.release"]);

      peer.send(Buffer.concat([COMMAND_COMPLETE, buildReadyForQuery("I")]));
      expect((await client.next()).type).toBe("C");
      expect((await client.next()).type).toBe("Z");
      gates.resume();
      expect(await readPeerTypes(peer, 3)).toBe("BES");
    });
  });

  // Catches: a unit with an unknown portal is never a timeout candidate
  test("lets the gates time out a unit with an unknown portal", async () => {
    let waiting = false;
    const interrupted: string[] = [];
    await withPeer(async (client, peer, _socket, gates) => {
      client.send(Buffer.concat([buildExecute("never_bound"), buildSync()]));
      expect(await readPeerTypes(peer, 2)).toBe("ES");
      waiting = true;
      const deadline = performance.now() + 1_000;
      while (interrupted.length === 0 && performance.now() < deadline) await Bun.sleep(2);
      waiting = false;
      expect(interrupted).toEqual(["4321"]);
      peer.send(Buffer.concat([
        buildErrorResponse({ severity: "ERROR", code: "57014", message: "canceled" }),
        buildReadyForQuery("I"),
      ]));
      expect((await client.next()).type).toBe("E");
      expect((await client.next()).type).toBe("Z");
      expect(gates.takeEvents().filter(({ name }) => name !== "db.wait").map(({ name, data }) => [name, data.label]))
        .toEqual([["db.release", "c1: command"], ["db.timeout", "c1: command"], ["db.done", "c1: command"]]);
    }, { waiting: () => waiting, interrupted: (serverId) => interrupted.push(serverId) });
  });

  // Catches: a simple Query overtakes the unsent part of an extended batch
  test("refuses a simple Query inside an extended batch", async () => {
    await withPeer(async (client, peer) => {
      client.send(Buffer.concat([EXTENDED[0], buildQuery("SELECT 3")]));
      const { type, body } = await client.next();
      expect(type).toBe("E");
      expect(readErrorResponse(body)).toContainEqual({ type: "C", value: "0A000" });
      expect(readErrorResponse(body).find((field) => field.type === "M")?.value).toStartWith("tear: ");
      expect(await client.nextOrClose()).toBeNull();
      expect(await peer.nextOrClose()).toBeNull();
    });
  });

  // Catches: a FATAL is appended inside a partial backend message
  test("closes with no FATAL when the client errs inside a backend message", async () => {
    await withPeer(async (client, peer) => {
      client.send(buildQuery("SELECT 2"));
      expect(await readPeerQuery(peer)).toBe("SELECT 2");
      const partial = Buffer.alloc(100, "x");
      partial[0] = "D".charCodeAt(0);
      partial.writeInt32BE(1_000, 1);
      peer.send(partial);
      expect(await client.bytes(partial.length)).toEqual(partial);

      client.send(Buffer.from("5100000003", "hex"));
      expect((await client.remainder()).toString("latin1")).toBe("");
    });
  });

  // Catches: the FATAL is dropped although the client got no part of the held message
  test("sends the FATAL while the proxy holds a partial ErrorResponse", async () => {
    await withPeer(async (client, peer) => {
      client.send(buildQuery("SELECT 2"));
      expect(await readPeerQuery(peer)).toBe("SELECT 2");
      const error = buildErrorResponse({ severity: "ERROR", code: "23505", message: "held" });
      peer.send(error.subarray(0, 8));
      await Bun.sleep(30);

      client.send(Buffer.from("5100000003", "hex"));
      const { type, body } = await client.next();
      expect(type).toBe("E");
      expect(readErrorResponse(body)).toContainEqual({ type: "C", value: "08P01" });
    });
  });
});

describe("PostgreSQL timeout re-assert on the wire", () => {
  const set = "SET lock_timeout = '50ms'";
  const select = "SELECT 1";

  // Catches: a later unit passes an in-flight re-assert, or its ReadyForQuery leaks to the client
  test("holds a unit queued while the re-assert is at the server", async () => {
    await withPeer(async (client, peer, _socket, gates) => {
      client.send(Buffer.concat([buildQuery(set), buildQuery(select)]));
      expect(await readPeerQuery(peer)).toBe(set);
      peer.send(buildReadyForQuery("T"));
      expect((await client.next()).type).toBe("Z");
      expect(await readPeerQuery(peer)).toMatch(/^SET statement_timeout = 0;/);

      client.send(buildQuery("SELECT 2"));
      const next = readPeerQuery(peer);
      expect(await Promise.race([next, Bun.sleep(50).then(() => "held")])).toBe("held");
      expect(gates.takeEvents().map(({ data }) => data.sql)).toEqual([set, set]);

      peer.send(Buffer.concat([
        COMMAND_COMPLETE,
        buildReadyForQuery("T"),
        buildParameterStatus("application_name", "app"),
      ]));
      expect(await next).toBe(select);
      const status = await client.next();
      expect(status.type).toBe("S");
      expect(readParameterStatus(status.body)).toEqual(["application_name", "app"]);
      peer.send(buildReadyForQuery("T"));
      expect((await client.next()).type).toBe("Z");
      expect(await readPeerQuery(peer)).toBe("SELECT 2");
    });
  });

  // Catches: gates report idle while an assert holds a pipelined unit
  test("tracks a re-assert until the peer replies", async () => {
    await withPeer(async (client, peer, _socket, gates) => {
      client.send(Buffer.concat([buildQuery(set), buildQuery(select)]));
      expect(await readPeerQuery(peer)).toBe(set);
      peer.send(buildReadyForQuery("I"));
      expect(await readPeerQuery(peer)).toContain("SET lock_timeout = 0");

      const settled = gates.settle();
      expect(await Promise.race([settled, Bun.sleep(125).then(() => "pending")])).toBe("pending");
      peer.send(buildReadyForQuery("I"));
      expect(await readPeerQuery(peer)).toBe(select);
      peer.send(buildReadyForQuery("I"));
      expect(await settled).toMatchObject({ settled: true, reason: "idle", pendingIo: [] });
    }, { quietWindowMs: 50 });
  });

  // Catches: closing the upstream leg leaves a re-assert tracked
  test("releases the tracked re-assert when the peer closes", async () => {
    await withPeer(async (client, peer, _socket, gates) => {
      client.send(Buffer.concat([buildQuery(set), buildQuery(select)]));
      expect(await readPeerQuery(peer)).toBe(set);
      peer.send(buildReadyForQuery("I"));
      expect((await client.next()).type).toBe("Z");
      expect(await readPeerQuery(peer)).toContain("SET lock_timeout = 0");

      peer.destroy();
      expect(await client.nextOrClose()).toBeNull();
      expect(await Promise.race([gates.settle(), Bun.sleep(500).then(() => "pending")]))
        .toMatchObject({ settled: true, reason: "idle", pendingIo: [] });
    }, { quietWindowMs: 50 });
  });

  // Catches: closing the client leg keeps the re-assert tracked while the backend exits
  test("releases the tracked re-assert when the client terminates", async () => {
    await withPeer(async (client, peer, _socket, gates) => {
      client.send(buildQuery(set));
      expect(await readPeerQuery(peer)).toBe(set);
      peer.send(buildReadyForQuery("I"));
      expect(await readPeerQuery(peer)).toContain("SET lock_timeout = 0");

      client.send(buildTerminate());
      expect((await peer.next()).type).toBe("X");
      gates.pause();
      expect(await gates.settle()).toMatchObject({ settled: false, pendingIo: ["c1: disconnect"] });
      peer.destroy();
    });
  });

  // Catches: a re-assert starts before the relay forwards the rest of a split notice
  test("forwards a split notice before sending the re-assert", async () => {
    await withPeer(async (client, peer) => {
      const notice = buildErrorResponse({ severity: "NOTICE", code: "00000", message: "peer notice" });
      notice[0] = "N".charCodeAt(0);
      const split = 9;
      client.send(Buffer.concat([buildQuery(set), buildQuery(select)]));
      expect(await readPeerQuery(peer)).toBe(set);
      peer.send(Buffer.concat([buildReadyForQuery("I"), notice.subarray(0, split)]));
      expect((await client.next()).type).toBe("Z");
      expect(await client.bytes(split)).toEqual(notice.subarray(0, split));

      const assertion = readPeerQuery(peer);
      expect(await Promise.race([assertion, Bun.sleep(50).then(() => "held")])).toBe("held");
      peer.send(notice.subarray(split));
      expect(await client.bytes(notice.length - split)).toEqual(notice.subarray(split));
      expect(await assertion).toContain("SET lock_timeout = 0");

      peer.send(buildReadyForQuery("I"));
      expect(await readPeerQuery(peer)).toBe(select);
    });
  });

  // Catches: the mark is lost in an aborted transaction or the assert runs before it recovers
  test("defers the re-assert until ROLLBACK TO restores transaction status", async () => {
    await withPeer(async (client, peer) => {
      const rollback = "ROLLBACK TO SAVEPOINT a";
      client.send(Buffer.concat([buildQuery(set), buildQuery(rollback), buildQuery(select)]));
      expect(await readPeerQuery(peer)).toBe(set);
      peer.send(buildReadyForQuery("E"));
      expect(await readPeerQuery(peer)).toBe(rollback);
      peer.send(buildReadyForQuery("T"));
      expect(await readPeerQuery(peer)).toMatch(/^SET statement_timeout = 0;/);
      peer.send(buildReadyForQuery("T"));
      expect(await readPeerQuery(peer)).toBe(select);
    });
  });

  // Catches: a literal for an unwatched setting adds an upstream round trip
  test("sends only one assert for extended set_config on an unwatched setting", async () => {
    await withPeer(async (client, peer) => {
      // withPeer already read and answered the one startup assert.
      client.send(Buffer.concat([
        buildParse("", "SELECT set_config('app.audit', $1, true)"),
        buildBind("", "", { values: [Buffer.from("on")] }),
        buildExecute(""),
        buildSync(),
        buildQuery(select),
      ]));
      expect(await readPeerTypes(peer, 4)).toBe("PBES");
      peer.send(buildReadyForQuery("I"));
      const after = await readPeerQuery(peer);
      const asserts = 1 + Number(after.startsWith("SET statement_timeout = 0;"));
      expect(asserts).toBe(1);
      expect(after).toBe(select);
    });
  });
});
