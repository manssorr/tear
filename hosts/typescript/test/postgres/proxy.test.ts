import { afterAll, afterEach, beforeAll, describe, expect, test } from "bun:test";
import { once } from "node:events";
import { mkdtempSync, rmSync } from "node:fs";
import net from "node:net";
import { join } from "node:path";
import { Client } from "pg";
import { postgresServer, type PostgresHost } from "../../src/db/index.ts";
import { DbGates } from "../../src/db/gates.ts";
import {
  buildAuthenticationOk,
  buildBackendKeyData,
  buildErrorResponse,
  buildParameterStatus,
  buildPasswordMessage,
  buildQuery,
  buildReadyForQuery,
  buildStartupMessage,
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

/** A PostgreSQL peer whose replies the test controls at each unit boundary. */
async function withPeer(
  run: (client: Wire, peer: Wire, socket: net.Socket, gates: DbGates) => Promise<void>,
): Promise<void> {
  const dir = mkdtempSync(join(process.env["TMPDIR"] || "/tmp", "peer-"));
  const socketPath = join(dir, "pg.sock");
  const upstream = net.createServer();
  const gates = new DbGates({ dialect: postgresDialect });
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
        snapshot: async () => ({ waiting: new Set(), edges: [] }),
        interrupt: async () => "sent",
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
