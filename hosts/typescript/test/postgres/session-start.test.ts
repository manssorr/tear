import { afterAll, afterEach, beforeAll, describe, expect, test } from "bun:test";
import { once } from "node:events";
import { mkdtempSync, rmSync } from "node:fs";
import net from "node:net";
import { join } from "node:path";
import { Client, type ClientConfig } from "pg";
import { postgresServer, type PostgresHost } from "../../src/db/index.ts";
import { DbGates } from "../../src/db/gates.ts";
import {
  buildAuthenticationOk,
  buildBackendKeyData,
  buildErrorResponse,
  buildParameterStatus,
  buildPasswordMessage,
  buildReadyForQuery,
  buildStartupMessage,
  readErrorResponse,
  readParameterStatus,
  readQuery,
} from "../../src/db/postgres/protocol.ts";
import { PostgresProxyListener } from "../../src/db/postgres/proxy.ts";
import { Wire } from "./wire.ts";

const describePostgres = process.env["TEAR_POSTGRES"] ? describe : describe.skip;

const clients: Client[] = [];

async function open(url: string, config: ClientConfig = {}): Promise<Client> {
  const client = new Client({ connectionString: url, connectionTimeoutMillis: 2_000, query_timeout: 3_000, ...config });
  // A server timeout or a trial close ends the connection under the client.
  client.on("error", () => {});
  clients.push(client);
  await client.connect();
  return client;
}

async function show(client: Client, setting: string): Promise<string> {
  return (await client.query("SHOW " + setting)).rows[0][setting];
}

afterEach(async () => {
  await Promise.all(clients.splice(0).map((client) => client.end().catch(() => {})));
});

describePostgres("PostgreSQL session start over role and database settings (requires TEAR_POSTGRES)", () => {
  let host: PostgresHost;

  beforeAll(() => {
    host = postgresServer({
      setup: async ({ url }) => {
        const setup = await open(url);
        await setup.query("ALTER ROLE app SET lock_timeout = '50ms'");
        await setup.query("ALTER ROLE app SET idle_in_transaction_session_timeout = '100ms'");
        await setup.query("ALTER DATABASE tear_template SET statement_timeout = '50ms'");
        await setup.end();
      },
    });
  });

  afterAll(async () => {
    await host?.close();
  });

  // Catches: role-level lock_timeout stays active
  test("turns off a lock_timeout of the role", async () => {
    const trial = await host.trial();
    expect((await trial.query("SELECT rolconfig::text FROM pg_roles WHERE rolname = 'app'")).rows[0]![0])
      .toContain("lock_timeout=50ms");

    expect(await show(await open(trial.url), "lock_timeout")).toBe("0");
  });

  // Catches: a database-level statement_timeout stays active, or the admin listener runs the assert
  test("turns off a statement_timeout of the database, and leaves it to admin sessions", async () => {
    const trial = await host.trial();
    // The copy of the template keeps the setting, and an admin session gets it.
    const admin = await open(trial.adminUrl);
    expect(await show(admin, "statement_timeout")).toBe("50ms");
    await admin.query("ALTER DATABASE app SET statement_timeout = '50ms'");

    expect(await show(await open(trial.url), "statement_timeout")).toBe("0");
  });

  // Catches: an idle_in_transaction_session_timeout ends a transaction that waits for its turn
  test("keeps an idle transaction alive past the timeout of the role", async () => {
    const trial = await host.trial();
    const client = await open(trial.url);
    await client.query("BEGIN");
    // Ring 3: the server's timer under test is a wall-clock timer.
    await Bun.sleep(300);
    expect((await client.query("SELECT 1 AS alive")).rows).toEqual([{ alive: 1 }]);
    await client.query("COMMIT");
  });
});

describePostgres("PostgreSQL session start (requires TEAR_POSTGRES)", () => {
  let host: PostgresHost;

  beforeAll(() => {
    host = postgresServer();
  });

  afterAll(async () => {
    await host?.close();
  });

  // Catches: a startup option keeps its timeout, now or as the value that RESET returns to
  test("turns off the timeouts of the options startup parameter", async () => {
    const trial = await host.trial();
    const client = await open(trial.url, { options: "-c lock_timeout=50ms -c idle_in_transaction_session_timeout=50ms" });
    for (const setting of ["lock_timeout", "idle_in_transaction_session_timeout"]) {
      expect(await show(client, setting)).toBe("0");
      await client.query("RESET " + setting);
      expect(await show(client, setting)).toBe("0");
    }
  });

  // Catches: a replication startup reaches the server
  test("refuses a replication startup with 0A000", async () => {
    const trial = await host.trial();
    await expect(open(trial.url, { replication: "database" } as ClientConfig)).rejects.toMatchObject({
      code: "0A000",
      severity: "FATAL",
      message: expect.stringMatching(/^tear: /),
    });
  });

  // Catches: postgresArgs turns on a wall-clock timer or opens a network listener
  test("refuses postgresArgs that set a watched timeout or a listener", () => {
    for (const setting of ["lock_timeout=5s", "listen_addresses=*"]) {
      expect(() => postgresServer({ postgresArgs: ["-c", setting] })).toThrow("tear controls it");
    }
  });

  // Catches: the assert goes through the gates, so it is a choice point or an event
  test("makes no event and no choice point for the assert", async () => {
    const trial = await host.trial();
    trial.gates.pause();
    const client = await open(trial.url);
    expect(trial.gates.takeEvents()).toEqual([]);
    expect(await trial.gates.settle()).toMatchObject({ settled: true, pendingIo: [] });

    trial.gates.resume();
    await client.query("SELECT 1");
    expect(trial.gates.takeEvents().map(({ name, data }) => [name, data.label]))
      .toEqual([["db.release", "c1: SELECT"], ["db.done", "c1: SELECT"]]);
  });
});

/** A server that completes the upstream startup and leaves the assert for the test to answer. */
async function heldAssert(
  serverVersion: string,
  options: { readonly startupDeadlineMs?: number; readonly admitted?: Promise<void> } = {},
) {
  const directory = mkdtempSync("/tmp/tear-pg25-");
  const sockets: net.Socket[] = [];
  let asked!: (query: { readonly sql: string; readonly reply: (message: Buffer) => void }) => void;
  const assert = new Promise<Parameters<typeof asked>[0]>((resolve) => (asked = resolve));
  /** Resolves when the proxy asks the probe to watch the backend: the assert ended by then. */
  let tracking!: () => void;
  const tracked = new Promise<void>((resolve) => (tracking = resolve));
  const upstream = net.createServer((socket) => {
    sockets.push(socket);
    socket.once("data", () => {
      socket.once("data", (query: Buffer) => {
        asked({ sql: readQuery(query.subarray(5)), reply: (message) => socket.write(message) });
      });
      socket.write(Buffer.concat([
        buildAuthenticationOk(),
        buildParameterStatus("server_version", serverVersion),
        buildBackendKeyData({ processId: 7, secret: 7 }),
        buildReadyForQuery("I"),
      ]));
    });
  });
  const socketPath = join(directory, ".s.PGSQL.5432");
  upstream.listen(socketPath);
  await once(upstream, "listening");
  const proxy = new PostgresProxyListener({
    socketPath,
    user: "app",
    database: "app",
    password: "secret",
    startupDeadlineMs: options.startupDeadlineMs,
  });
  const gates = new DbGates();
  const track = () => {
    tracking();
    return options.admitted ?? Promise.resolve();
  };
  proxy.beginTrial({ gates, probe: { track, async untrack() {}, close() {} } as never });
  const wire = await Wire.connect(await proxy.listen());
  wire.send(buildStartupMessage([["user", "app"], ["database", "app"]]));
  await wire.next();
  wire.send(buildPasswordMessage("secret"));

  return {
    wire,
    assert,
    tracked,
    async close() {
      wire.destroy();
      await proxy.close();
      gates.teardown();
      for (const socket of sockets) socket.destroy();
      upstream.close();
      rmSync(directory, { recursive: true, force: true });
    },
  };
}

describe("PostgreSQL session-start assert on the wire", () => {
  const SETS = [
    "SET lock_timeout = 0",
    "SET statement_timeout = 0",
    "SET idle_in_transaction_session_timeout = 0",
    "SET idle_session_timeout = 0",
  ];

  // Catches: the client is ready before the assert ended, or the wrong settings for the server version
  for (const [version, sets] of [
    ["16.9 (Debian 16.9-1)", SETS],
    ["17.0", [...SETS, "SET transaction_timeout = 0"]],
  ] as const) {
    test(`holds the startup reply until the assert ends on server ${version}`, async () => {
      const { wire, assert, close } = await heldAssert(version);
      try {
        const query = await assert;
        expect(query.sql).toBe(sets.join("; "));
        const first = wire.next();
        expect(await Promise.race([first, Bun.sleep(50).then(() => "held")])).toBe("held");

        query.reply(buildReadyForQuery("I"));
        const replies = [await first, await wire.next(), await wire.next(), await wire.next()];
        expect(replies.map(({ type }) => type)).toEqual(["R", "S", "K", "Z"]);
      } finally {
        await close();
      }
    });
  }

  // Catches: an error of the assert is dropped, and the session starts with a live timeout
  test("closes the connection with a FATAL tear: message when the assert fails", async () => {
    const { wire, assert, close } = await heldAssert("16.9");
    try {
      (await assert).reply(Buffer.concat([
        buildErrorResponse({ severity: "ERROR", code: "42704", message: "unrecognized parameter" }),
        buildReadyForQuery("I"),
      ]));
      const { type, body } = await wire.next();
      expect(type).toBe("E");
      const fields = new Map(readErrorResponse(body).map(({ type, value }) => [type, value]));
      expect([fields.get("S"), fields.get("C")]).toEqual(["FATAL", "08006"]);
      expect(fields.get("M")).toMatch(/^tear: .*unrecognized parameter.*42704/);
      expect(await wire.nextOrClose()).toBeNull();
    } finally {
      await close();
    }
  });
});

// A ParameterStatus can arrive at any time. The proxy drops the reply of its own Query, and nothing else.
describe("PostgreSQL messages around the session-start assert", () => {
  const status = (zone: string) => buildParameterStatus("TimeZone", zone);

  async function startupTypes(wire: Wire): Promise<string[]> {
    const types: string[] = [];
    for (let i = 0; i < 4; i++) types.push((await wire.next()).type);
    return types;
  }

  async function nextZone(wire: Wire): Promise<readonly [string, string]> {
    const { type, body } = await wire.next();
    expect(type).toBe("S");
    return readParameterStatus(body);
  }

  // Catches: the bytes after the assert's ReadyForQuery in the same read are dropped
  test("delivers a status that came with the assert's ReadyForQuery", async () => {
    const { wire, assert, close } = await heldAssert("16.9");
    try {
      (await assert).reply(Buffer.concat([buildReadyForQuery("I"), status("Europe/Paris")]));
      expect(await startupTypes(wire)).toEqual(["R", "S", "K", "Z"]);
      expect(await nextZone(wire)).toEqual(["TimeZone", "Europe/Paris"]);
    } finally {
      await close();
    }
  });

  // Catches: the proxy stays in the assert after its ReadyForQuery and drops a later status
  test("delivers a status that came in a later read", async () => {
    const { wire, assert, close } = await heldAssert("16.9");
    try {
      const { reply } = await assert;
      reply(buildReadyForQuery("I"));
      expect(await startupTypes(wire)).toEqual(["R", "S", "K", "Z"]);
      reply(status("Europe/Paris"));
      expect(await nextZone(wire)).toEqual(["TimeZone", "Europe/Paris"]);
    } finally {
      await close();
    }
  });

  // Catches: a status before the ReadyForQuery is dropped, a split one is cut, or later data overtakes
  test("keeps each status and their order while the probe registers the backend", async () => {
    let admit!: () => void;
    const admitted = new Promise<void>((resolve) => (admit = resolve));
    const { wire, assert, tracked, close } = await heldAssert("16.9", { admitted });
    try {
      const { reply } = await assert;
      const split = status("Africa/Cairo");
      reply(Buffer.concat([status("Asia/Tokyo"), buildReadyForQuery("I"), split.subarray(0, 8)]));
      await tracked;
      reply(Buffer.concat([split.subarray(8), status("Europe/Paris")]));
      await Bun.sleep(30);
      admit();
      expect(await startupTypes(wire)).toEqual(["R", "S", "K", "Z"]);
      for (const zone of ["Asia/Tokyo", "Africa/Cairo", "Europe/Paris"]) {
        expect(await nextZone(wire)).toEqual(["TimeZone", zone]);
      }
    } finally {
      admit();
      await close();
    }
  });

  // Catches: the startup deadline ends before the assert, so an unanswered SET holds the client
  test("ends a startup whose assert the server never answers", async () => {
    const { wire, assert, close } = await heldAssert("16.9", { startupDeadlineMs: 300 });
    try {
      await assert;
      const { type, body } = await wire.next();
      expect(type).toBe("E");
      const fields = new Map(readErrorResponse(body).map(({ type, value }) => [type, value]));
      expect([fields.get("S"), fields.get("C")]).toEqual(["FATAL", "08006"]);
      expect(fields.get("M")).toBe("tear: the startup did not complete in 300 ms");
      expect(await wire.nextOrClose()).toBeNull();
    } finally {
      await close();
    }
  });
});
