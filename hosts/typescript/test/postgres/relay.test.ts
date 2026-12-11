import { afterAll, afterEach, beforeAll, describe, expect, test } from "bun:test";
import { existsSync, mkdtempSync, rmSync } from "node:fs";
import { Client } from "pg";
import { connectPostgres, type PostgresClient } from "../../src/db/postgres/client.ts";
import {
  buildParse,
  buildPasswordMessage,
  buildQuery,
  buildStartupMessage,
  buildTerminate,
  readAuthentication,
  readBackendKeyData,
  readCommandComplete,
  readDataRow,
  readErrorResponse,
  readParameterStatus,
  readReadyForQuery,
  type BackendKey,
  type StartupParameter,
} from "../../src/db/postgres/protocol.ts";
import { PostgresProxyListener } from "../../src/db/postgres/proxy.ts";
import { PostgresServer, type PostgresServerTarget } from "../../src/db/postgres/server.ts";

import { Wire } from "./wire.ts";

const POSTGRES = process.env["TEAR_POSTGRES"];
const describePostgres = POSTGRES ? describe : describe.skip;
const USER = "tear_app";
const DATABASE = "tear_trial";
const PASSWORD = "tear_test_secret";
// SSLRequest and GSSENCRequest wire bytes from the protocol fixtures.
const SSL_REQUEST = Buffer.from("0000000804d2162f", "hex");
const GSS_REQUEST = Buffer.from("0000000804d21630", "hex");

function startup(user = USER, database = DATABASE, extra: readonly StartupParameter[] = [], minor = 0): Buffer {
  return buildStartupMessage([["user", user], ["database", database], ...extra], { minor });
}

async function fatal(wire: Wire, code: string): Promise<string | undefined> {
  const { type, body } = await wire.next();
  expect(type).toBe("E");
  const fields = new Map(readErrorResponse(body).map(({ type, value }) => [type, value]));
  expect(fields.get("S")).toBe("FATAL");
  expect(fields.get("C")).toBe(code);
  expect(await wire.nextOrClose()).toBeNull();
  return fields.get("M");
}

async function login(wire: Wire): Promise<{ key: BackendKey; parameters: Map<string, string> }> {
  const request = await wire.next();
  expect(request.type).toBe("R");
  expect(readAuthentication(request.body)).toBe(3);
  wire.send(buildPasswordMessage(PASSWORD));

  const auth = await wire.next();
  expect(auth.type).toBe("R");
  expect(readAuthentication(auth.body)).toBe(0);

  const parameters = new Map<string, string>();
  let key: BackendKey | undefined;
  for (;;) {
    const { type, body } = await wire.next();
    switch (type) {
      case "S":
        parameters.set(...readParameterStatus(body));
        break;
      case "K":
        key = readBackendKeyData(body);
        break;
      case "Z":
        expect(readReadyForQuery(body)).toBe("I");
        if (key === undefined) throw new Error("no BackendKeyData");
        return { key, parameters };
      case "E":
        throw new Error(readErrorResponse(body).find(({ type }) => type === "M")?.value);
      default:
        throw new Error(`unexpected startup message ${type}`);
    }
  }
}

async function singleColumn(wire: Wire): Promise<string | null> {
  expect((await wire.next()).type).toBe("T");
  const row = await wire.next();
  expect(row.type).toBe("D");
  const [value] = readDataRow(row.body);
  expect((await wire.next()).type).toBe("C");
  const ready = await wire.next();
  expect(ready.type).toBe("Z");
  expect(readReadyForQuery(ready.body)).toBe("I");
  return value;
}

describePostgres("PostgreSQL ungated relay (requires TEAR_POSTGRES)", () => {
  let root: string | undefined;
  let server: PostgresServer;
  let target: PostgresServerTarget;
  let proxy: PostgresProxyListener;
  let port: number;
  let wire: Wire | undefined;

  async function openWire(): Promise<Wire> {
    wire = await Wire.connect(port);
    return wire;
  }

  async function withAdmin<T>(run: (admin: PostgresClient) => Promise<T>): Promise<T> {
    const admin = await connectPostgres({ socketPath: target.socketPath, database: DATABASE, user: target.user });
    try {
      return await run(admin);
    } finally {
      await admin.close();
    }
  }

  afterEach(() => {
    wire?.destroy();
    wire = undefined;
  });

  beforeAll(async () => {
    root = mkdtempSync("/tmp/tear-pg18-");
    server = new PostgresServer({ root });
    target = await server.start();
    console.info(`Owned PostgreSQL PID ${target.pid}, directory ${target.directory}`);
    await server.createAppRole(USER);
    await server.createTemplate(USER);
    await server.resetDatabase(DATABASE, USER);
    proxy = new PostgresProxyListener({ socketPath: target.socketPath, user: USER, database: DATABASE, password: PASSWORD });
    port = await proxy.listen();
  }, 30_000);

  afterAll(async () => {
    try {
      await proxy?.close();
    } finally {
      try {
        await server?.stop();
        if (target !== undefined) {
          expect(() => process.kill(target.pid, 0)).toThrow();
          expect(existsSync(target.directory)).toBe(false);
        }
      } finally {
        if (root !== undefined) rmSync(root, { recursive: true, force: true });
      }
    }
  });

  // Catches: a simple query is changed before it reaches PostgreSQL
  test("a default pg client connects and gets SELECT 1", async () => {
    const client = new Client({ host: "127.0.0.1", port, user: USER, database: DATABASE, password: PASSWORD });
    try {
      await client.connect();
      expect((await client.query("SELECT 1 AS value")).rows).toEqual([{ value: 1 }]);
    } finally {
      await client.end();
    }
  });

  // Catches: SSLRequest or GSSENCRequest gets an encryption reply instead of plaintext fallback
  test("refuses GSS and SSL, then accepts a plaintext startup", async () => {
    const client = await openWire();
    client.send(GSS_REQUEST);
    expect(await client.byte()).toBe(0x4e);
    client.send(SSL_REQUEST);
    expect(await client.byte()).toBe(0x4e);
    client.send(startup());
    await login(client);
    client.send(buildQuery("SELECT 1"));
    expect(await singleColumn(client)).toBe("1");
  });

  // Catches: a wrong password reaches the upstream server
  test("rejects a wrong password with 28P01 and closes", async () => {
    const client = await openWire();
    client.send(startup());
    expect(readAuthentication((await client.next()).body)).toBe(3);
    client.send(buildPasswordMessage("wrong_secret"));
    await fatal(client, "28P01");
  });

  // Catches: a different database is accepted or diagnosed as an upstream error
  test("rejects a different database with 3D000 and a tear message", async () => {
    const client = await openWire();
    client.send(startup(USER, "postgres"));
    expect(await fatal(client, "3D000")).toContain("tear:");
  });

  // Catches: a different role is accepted on the listener
  test("rejects a different role with 28000 and a tear message", async () => {
    const client = await openWire();
    client.send(startup(target.user));
    expect(await fatal(client, "28000")).toContain("tear:");
  });

  // Catches: real backend key leaks to the client
  test("sends a synthetic PID that differs from the real backend PID", async () => {
    const client = await openWire();
    client.send(startup());
    const { key } = await login(client);
    client.send(buildQuery("SELECT pg_backend_pid()"));
    const backendPid = Number(await singleColumn(client));
    expect(backendPid).toBeGreaterThan(0);
    expect(key.processId).toBeGreaterThanOrEqual(2 ** 30);
    expect(key.processId).not.toBe(backendPid);
  });

  // Catches: a partial startup header or Query frame is discarded
  test("accepts startup and query frames written one byte at a time", async () => {
    const client = await openWire();
    await client.sendBytes(startup());
    await login(client);
    await client.sendBytes(buildQuery("SELECT 42"));
    expect(await singleColumn(client)).toBe("42");
  });

  // Catches: the proxy holds the backend open after a client disconnect
  test("removes the backend when a client disconnects without Terminate", async () => {
    const client = await openWire();
    client.send(startup());
    await login(client);
    client.send(buildQuery("SELECT pg_backend_pid()"));
    const pid = Number(await singleColumn(client));

    await withAdmin(async (admin) => {
      const count = async () => {
        const [result] = await admin.query(`SELECT count(*) FROM pg_stat_activity WHERE pid = ${pid}`);
        return result?.rows[0][0];
      };
      expect(await count()).toBe("1");
      client.destroy();
      const deadline = performance.now() + 2_000;
      while (await count() === "1" && performance.now() < deadline) await Bun.sleep(5);
      expect(await count()).toBe("0");
    });
  });

  // Catches: a server FATAL is discarded on upstream close
  test("relays a FATAL and closes when the server terminates an idle backend", async () => {
    const client = await openWire();
    client.send(startup());
    await login(client);
    client.send(buildQuery("SELECT pg_backend_pid()"));
    const pid = Number(await singleColumn(client));
    await withAdmin(async (admin) => {
      const [result] = await admin.query(`SELECT pg_terminate_backend(${pid})`);
      expect(result?.rows).toEqual([["t"]]);
    });
    await fatal(client, "57P01");
  });

  // Catches: rows from a large result are lost in transit
  test("relays all 100,000 rows in order", async () => {
    const client = await openWire();
    client.send(startup());
    await login(client);
    client.send(buildQuery("SELECT i FROM generate_series(1, 100000) AS i"));
    expect((await client.next()).type).toBe("T");
    let rows = 0;
    let firstMismatch: number | undefined;
    for (;;) {
      const { type, body } = await client.next();
      if (type === "C") {
        expect(readCommandComplete(body)).toBe("SELECT 100000");
        break;
      }
      if (type !== "D") throw new Error(`unexpected message ${type}`);
      rows++;
      if (readDataRow(body)[0] !== String(rows)) firstMismatch ??= rows;
    }
    expect(rows).toBe(100_000);
    expect(firstMismatch).toBeUndefined();
    const ready = await client.next();
    expect(ready.type).toBe("Z");
    expect(readReadyForQuery(ready.body)).toBe("I");
  });

  // Catches: protocol 3.2 startup skips negotiation or forwards reserved _pq_. options
  test("negotiates protocol 3.2 down to 3.0 and reports unknown protocol options", async () => {
    const client = await openWire();
    client.send(startup(USER, DATABASE, [["_pq_.x", "1"]], 2));
    const response = await client.next();
    expect(response.type).toBe("v");
    // The full 3.0 version field and option list match the PostgreSQL 16.16 capture.
    expect(response.body.toString("hex")).toBe("00030000000000015f70715f2e7800");
    await login(client);
    client.send(buildQuery("SELECT 1"));
    expect(await singleColumn(client)).toBe("1");
  });

  // Catches: a nonfatal SQL error closes the connection or loses the failed transaction status
  test("relays notices and keeps the connection after a transaction error", async () => {
    const client = await openWire();
    client.send(startup());
    await login(client);
    client.send(buildQuery("BEGIN; DO $$ BEGIN RAISE NOTICE 'relay notice'; END $$"));
    expect((await client.next()).type).toBe("C");
    const notice = await client.next();
    expect(notice.type).toBe("N");
    expect(readErrorResponse(notice.body)).toContainEqual({ type: "M", value: "relay notice" });
    expect((await client.next()).type).toBe("C");
    expect(readReadyForQuery((await client.next()).body)).toBe("T");

    client.send(buildQuery("SELECT 1/0"));
    const error = await client.next();
    expect(error.type).toBe("E");
    expect(readErrorResponse(error.body)).toContainEqual({ type: "C", value: "22012" });
    expect(readReadyForQuery((await client.next()).body)).toBe("E");

    client.send(buildQuery("ROLLBACK; SELECT 42"));
    expect((await client.next()).type).toBe("C");
    expect(await singleColumn(client)).toBe("42");
  });

  // Catches: a malformed header leaves the connection open for later writes
  test("closes the connection after a ProtocolError", async () => {
    const client = await openWire();
    client.send(startup());
    await login(client);
    client.send(Buffer.from("5100000003", "hex"));
    await fatal(client, "08P01");
  });

  // Catches: watched startup options reach PostgreSQL or harmless options are lost
  test("forwards startup parameters and strips watched timeouts from options", async () => {
    const client = await openWire();
    client.send(startup(USER, DATABASE, [
      ["application_name", "relay-test"],
      ["client_encoding", "UTF8"],
      ["options", "-c lock_timeout=10s --statement-timeout=10s -cidle_session_timeout=10s -c search_path=public,\\ pg_catalog"],
    ]));
    const { parameters } = await login(client);
    expect(parameters.get("application_name")).toBe("relay-test");
    expect(parameters.get("client_encoding")).toBe("UTF8");
    client.send(buildQuery(`
      SELECT current_setting('lock_timeout') || '/' || current_setting('statement_timeout')
        || '/' || current_setting('idle_session_timeout') || '/' || current_setting('search_path')
    `));
    expect(await singleColumn(client)).toBe("0/0/0/public, pg_catalog");
  });

  // Catches: Terminate is ignored and the TCP connection stays open
  test("closes on Terminate", async () => {
    const client = await openWire();
    client.send(startup());
    await login(client);
    client.send(buildTerminate());
    expect(await client.nextOrClose()).toBeNull();
  });

  // Catches: a replication startup reaches the upstream server
  test("refuses a replication startup with a tear message", async () => {
    const client = await openWire();
    client.send(startup(USER, DATABASE, [["replication", "database"]]));
    expect(await fatal(client, "0A000")).toContain("tear:");
  });

  // Catches: Parse is silently forwarded or dropped while extended units are unsupported
  test("refuses an extended message with a tear message", async () => {
    const client = await openWire();
    client.send(startup());
    await login(client);
    client.send(buildParse("", "SELECT 1"));
    expect(await fatal(client, "0A000")).toContain("tear:");
  });

  /** A listener of the same server with a probe whose calls the test answers. */
  async function probedListener(options: { readonly startupDeadlineMs?: number } = {}) {
    const listener = new PostgresProxyListener({
      socketPath: target.socketPath,
      user: USER,
      database: DATABASE,
      password: PASSWORD,
      ...options,
    });
    const tracked: string[] = [];
    const untracked: string[] = [];
    let admit!: () => void;
    let release!: () => void;
    const admitted = new Promise<void>((resolve) => (admit = resolve));
    const released = new Promise<void>((resolve) => (release = resolve));
    listener.beginTrial({
      probe: {
        track(serverId) {
          tracked.push(serverId);
          return admitted;
        },
        untrack(serverId) {
          untracked.push(serverId);
          return released;
        },
      },
    });
    return { listener, port: await listener.listen(), tracked, untracked, admit, release };
  }

  async function backendPid(client: Wire): Promise<string> {
    client.send(buildQuery("SELECT pg_backend_pid()"));
    return (await singleColumn(client))!;
  }

  // Catches: a session gets a statement while a cancel of an older registration can still arrive
  test("holds the first ReadyForQuery until the probe watches the backend", async () => {
    const { listener, port, tracked, admit, release } = await probedListener();
    const client = await Wire.connect(port);
    try {
      client.send(startup());
      expect((await client.next()).type).toBe("R");
      client.send(buildPasswordMessage(PASSWORD));
      let ready = false;
      const login = (async () => {
        while ((await client.next()).type !== "Z");
        ready = true;
      })();
      const deadline = performance.now() + 2_000;
      while (tracked.length === 0 && performance.now() < deadline) await Bun.sleep(5);
      await Bun.sleep(50);
      expect(ready).toBe(false);
      admit();
      await login;
      expect(tracked).toEqual([await backendPid(client)]);
    } finally {
      admit();
      release();
      client.destroy();
      await listener.close();
    }
  });

  // Catches: the trial ends while the probe still holds a backend of it
  test("ends a trial only after the probe let go of each backend, and then refuses connections", async () => {
    const { listener, port, untracked, admit, release } = await probedListener();
    const client = await Wire.connect(port);
    try {
      admit();
      client.send(startup());
      await login(client);
      const pid = await backendPid(client);
      let ended = false;
      const end = listener.endTrial().then(() => (ended = true));
      expect(await client.nextOrClose()).toBeNull();
      await Bun.sleep(50);
      expect(ended).toBe(false);
      expect(untracked).toEqual([pid]);
      release();
      await end;
      const refused = await Wire.connect(port);
      expect(await refused.nextOrClose()).toBeNull();
    } finally {
      release();
      client.destroy();
      await listener.close();
    }
  });

  // Catches: a backend whose cancel outcome is unknown gets another unit
  test("retire closes the connection of that backend and no other", async () => {
    const { listener, port, admit, release } = await probedListener();
    const [first, second] = [await Wire.connect(port), await Wire.connect(port)];
    try {
      admit();
      release();
      for (const client of [first, second]) {
        client.send(startup());
        await login(client);
      }
      listener.retire(await backendPid(first));
      expect(await first.nextOrClose()).toBeNull();
      expect(await backendPid(second)).toMatch(/^[0-9]+$/);
    } finally {
      first.destroy();
      second.destroy();
      await listener.close();
    }
  });

  // Catches: a client that never finishes the startup keeps its connection for ever
  test("ends a startup that passes its deadline, and no connection that finished one", async () => {
    const { listener, port, admit, release } = await probedListener({ startupDeadlineMs: 300 });
    const silent = await Wire.connect(port);
    const client = await Wire.connect(port);
    try {
      admit();
      release();
      client.send(startup());
      await login(client);
      await fatal(silent, "08006");
      await Bun.sleep(100);
      expect(await backendPid(client)).toMatch(/^[0-9]+$/);
    } finally {
      silent.destroy();
      client.destroy();
      await listener.close();
    }
  });

  // Catches: a client without the password makes the proxy buffer a message of any size
  test("refuses a PasswordMessage above 10,000 bytes before it arrives", async () => {
    const client = await openWire();
    client.send(startup());
    expect(readAuthentication((await client.next()).body)).toBe(3);
    const header = Buffer.from("p\0\0\0\0");
    header.writeInt32BE(10_001, 1);
    client.send(header);
    await fatal(client, "08P01");
  });
});
