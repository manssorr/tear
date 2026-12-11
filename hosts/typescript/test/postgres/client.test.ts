import { afterAll, beforeAll, describe, expect, test } from "bun:test";
import { mkdtempSync, readdirSync, rmSync } from "node:fs";
import path from "node:path";
import {
  connectPostgres,
  PostgresServerError,
  quoteIdentifier,
  quoteLiteral,
  type PostgresClient,
} from "../../src/db/postgres/client.ts";
import {
  buildAuthenticationCleartextPassword,
  buildAuthenticationOk,
  buildReadyForQuery,
  buildTerminate,
} from "../../src/db/postgres/protocol.ts";
import { PostgresServer, type PostgresServerTarget } from "../../src/db/postgres/server.ts";

const POSTGRES = process.env["TEAR_POSTGRES"];
const describePostgres = POSTGRES ? describe : describe.skip;

describePostgres("PostgreSQL client against an owned server (requires TEAR_POSTGRES)", () => {
  let root: string;
  let server: PostgresServer;
  let target: PostgresServerTarget;
  let client: PostgresClient;
  const clients: PostgresClient[] = [];

  async function connect(): Promise<PostgresClient> {
    const opened = await connectPostgres({ socketPath: target.socketPath, user: target.user, database: "postgres" });
    clients.push(opened);
    return opened;
  }

  beforeAll(async () => {
    root = mkdtempSync("/tmp/tear-pg15-");
    server = new PostgresServer({ root });
    target = await server.start();
    client = await connect();
  });

  afterAll(async () => {
    try {
      await Promise.all(clients.map((opened) => opened.close()));
      await server?.stop();
      if (target !== undefined) {
        expect(() => process.kill(target.pid, 0)).toThrow();
        for (const entry of readdirSync(root)) expect(readdirSync(path.join(root, entry))).toEqual([]);
      }
    } finally {
      rmSync(root, { recursive: true, force: true });
    }
  });

  // Catches: SQL NULL arrives as an empty string
  test("returns column names, text values, null and the command tag", async () => {
    expect(await client.query("SELECT 1 AS a, NULL AS b")).toEqual([
      { columns: ["a", "b"], rows: [["1", null]], command: "SELECT 1" },
    ]);
  });

  // Catches: query resolved before ReadyForQuery
  test("returns each statement in order, and a queued call gets its own result", async () => {
    const first = client.query("SELECT 1; SELECT 2");
    const second = client.query("SELECT 3");
    expect((await first).map((result) => result.rows)).toEqual([[["1"]], [["2"]]]);
    expect((await second).map((result) => result.rows)).toEqual([[["3"]]]);
    expect(await client.query("")).toEqual([]);

    // The NOTICE sends the first reply at once, and the lock keeps ReadyForQuery back.
    const holder = await connect();
    await holder.query("SELECT pg_advisory_lock(15)");
    let settled = false;
    const held = client
      .query("SELECT 1; DO $$ BEGIN RAISE NOTICE 'flush'; END $$; SELECT pg_advisory_xact_lock(15); SELECT 2")
      .finally(() => {
        settled = true;
      });
    const next = client.query("SELECT 3");
    const waiting = "SELECT 1 FROM pg_locks WHERE locktype = 'advisory' AND NOT granted";
    while ((await holder.query(waiting))[0]!.rows.length === 0) await Bun.sleep(10);
    await Bun.sleep(20);
    expect(settled).toBe(false);
    await holder.query("SELECT pg_advisory_unlock(15)");
    expect((await held).map((result) => result.command)).toEqual(["SELECT 1", "DO", "SELECT 1", "SELECT 1"]);
    expect((await next).map((result) => result.rows)).toEqual([[["3"]]]);
  });

  // Catches: a server error loses its SQLSTATE or leaves the connection out of step
  test("rejects a server error with its SQLSTATE and stays usable", async () => {
    const failure = client.query("SELECT * FROM no_such_table");
    await expect(failure).rejects.toBeInstanceOf(PostgresServerError);
    await expect(failure).rejects.toMatchObject({ code: "42P01", message: 'relation "no_such_table" does not exist' });
    expect((await client.query("SELECT 1"))[0]!.rows).toEqual([["1"]]);
  });

  // Catches: a server setting that adds a TCP listener, a wall-clock timer or background work
  test("sees the owned server settings", async () => {
    const show = async (name: string) => (await client.query("SHOW " + name))[0]!.rows[0]![0];
    expect(await show("listen_addresses")).toBe("");
    expect(await show("fsync")).toBe("off");
    expect(await show("lock_timeout")).toBe("0");
    expect(await show("autovacuum")).toBe("off");
    expect(await show("TimeZone")).toBe("UTC");
  });

  // Catches: a dead connection leaves a query pending forever
  test("rejects the pending and each later query when its backend is terminated", async () => {
    const victim = await connect();
    const pid = (await victim.query("SELECT pg_backend_pid()"))[0]!.rows[0]![0];
    const pending = victim.query("SELECT pg_sleep(10)").then(() => "resolved", (error: Error) => error);
    const queued = victim.query("SELECT 1").then(() => "resolved", (error: Error) => error);
    const sleeping = "SELECT 1 FROM pg_stat_activity WHERE pid = " + pid + " AND wait_event = 'PgSleep'";
    while ((await client.query(sleeping))[0]!.rows.length === 0) await Bun.sleep(10);
    await client.query("SELECT pg_terminate_backend(" + pid + ")");
    for (const outcome of [await pending, await queued, await victim.query("SELECT 2").catch((error) => error)]) {
      expect((outcome as Error).message).toMatch(/connection closed.*terminating connection/);
      expect((outcome as Error).cause).toMatchObject({ code: "57P01" });
    }
  });

  // Catches: a row split across socket reads is cut or lost
  test("returns every row of a 100,000 row result", async () => {
    const [result] = await client.query("SELECT i, repeat('x', i % 40) FROM generate_series(1, 100000) AS i");
    expect(result!.command).toBe("SELECT 100000");
    expect(result!.rows.length).toBe(100000);
    const wrong = result!.rows.findIndex(([i, pad], at) => i !== String(at + 1) || pad !== "x".repeat((at + 1) % 40));
    expect(wrong).toBe(-1);
  });

  // Catches: the session takes its client_encoding from a database or role default
  test("asks for UTF8 whatever the database default is", async () => {
    await client.query("DROP DATABASE IF EXISTS latin_default WITH (FORCE)");
    await client.query("CREATE DATABASE latin_default");
    await client.query("ALTER DATABASE latin_default SET client_encoding = 'LATIN1'");
    const opened = await connectPostgres({ socketPath: target.socketPath, user: target.user, database: "latin_default" });
    clients.push(opened);
    expect((await opened.query("SELECT chr(233)"))[0]!.rows).toEqual([["\u00e9"]]);
  });

  // Catches: the server changes client_encoding and later text is read or sent in the wrong one
  test.each(["SET client_encoding = 'LATIN1'", "SELECT set_config('client_encoding', 'SQL_ASCII', false)"])(
    "fails the connection after %s",
    async (sql) => {
      const switched = await connect();
      await expect(switched.query(sql)).rejects.toThrow(/client_encoding.*UTF8 only/);
      await expect(switched.query("SELECT 1")).rejects.toThrow(/client_encoding/);
    },
  );

  // Catches: bytes in another encoding decode to U+FFFD when the server reports no change
  test.each([
    ["a value", "SELECT chr(233)"],
    ["a column name", 'SELECT 1 AS "\u00e9"'],
    ["an error message", 'SELECT * FROM "\u00e9"'],
  ])("rejects %s that is not UTF-8 after a switch inside one batch", async (_, sql) => {
    const switched = await connect();
    const batch = "SET client_encoding = 'LATIN1'; " + sql + "; SET client_encoding = 'UTF8'";
    await expect(switched.query(batch)).rejects.toThrow(/invalid UTF-8.*UTF8 only/);
  });

  // Catches: a quote character or a backslash ends an identifier or a literal early
  test("keeps quotes safe in identifiers and literals", async () => {
    const name = 'a "quoted" \\ name';
    for (const value of ["it's", "'); SELECT 2; --", "back\\slash", "\\' OR 1=1; --", "é\n$$"]) {
      for (const standard of ["on", "off"]) {
        await client.query("SET standard_conforming_strings = " + standard);
        const results = await client.query("SELECT " + quoteLiteral(value) + " AS " + quoteIdentifier(name));
        expect(results).toEqual([{ columns: [name], rows: [[value]], command: "SELECT 1" }]);
      }
    }
    await client.query("RESET standard_conforming_strings");
  });

  // Catches: close waits for the running statement, or later queries hang or reach a closed socket
  test("close sends Terminate and rejects the pending and later queries", async () => {
    const closing = await connect();
    const pid = (await closing.query("SELECT pg_backend_pid()"))[0]!.rows[0]![0];
    const pending = closing.query("SELECT pg_sleep(10)").catch((error: Error) => error.message);
    const sleeping = "SELECT 1 FROM pg_stat_activity WHERE pid = " + pid + " AND wait_event = 'PgSleep'";
    while ((await client.query(sleeping))[0]!.rows.length === 0) await Bun.sleep(10);
    await Promise.all([closing.close(), closing.close()]);
    expect(await pending).toMatch(/the connection is closed/);
    await expect(closing.query("SELECT 1")).rejects.toThrow(/the connection is closed/);
    await client.query("SELECT pg_terminate_backend(" + pid + ")");
  });

  // Catches: a refused startup loses its SQLSTATE
  test("rejects connect with the SQLSTATE of a refused startup", async () => {
    const refused = connectPostgres({ socketPath: target.socketPath, user: target.user, database: "no_such_db" });
    await expect(refused).rejects.toMatchObject({ name: "PostgresServerError", code: "3D000" });
  });

  // Catches: the connect signal still closes the connection after the handshake
  test("detaches the connect signal after the handshake", async () => {
    const abort = new AbortController();
    const opened = await connectPostgres({
      socketPath: target.socketPath,
      user: target.user,
      database: "postgres",
      signal: abort.signal,
    });
    clients.push(opened);
    abort.abort();
    expect((await opened.query("SELECT 1"))[0]!.rows).toEqual([["1"]]);
  });

  // Catches: COPY leaves the server and the client waiting for each other
  test.each(["COPY (SELECT 1) TO STDOUT", "CREATE TEMP TABLE c (a int); COPY c FROM STDIN"])(
    "fails the connection on %s",
    async (sql) => {
      const copying = await connect();
      await expect(copying.query(sql)).rejects.toThrow(/COPY is not supported/);
      await expect(copying.query("SELECT 1")).rejects.toThrow(/COPY is not supported/);
    },
  );
});

describe("PostgreSQL client against a stand-in peer", () => {
  async function withPeer(
    reply: Buffer | undefined,
    check: (socketPath: string, received: Buffer[], opened: () => number) => Promise<void>,
  ): Promise<void> {
    const received: Buffer[] = [];
    let opened = 0;
    const directory = mkdtempSync("/tmp/tear-pg15-peer-");
    const socketPath = path.join(directory, "sock");
    const peer = Bun.listen({
      unix: socketPath,
      socket: {
        open() {
          opened += 1;
        },
        data(socket, bytes) {
          received.push(Buffer.from(bytes));
          if (reply !== undefined) socket.write(reply);
        },
      },
    });
    try {
      await check(socketPath, received, () => opened);
    } finally {
      peer.stop(true);
      rmSync(directory, { recursive: true, force: true });
    }
  }

  const options = { user: "u", database: "d" };

  // Catches: a startup packet that cannot be built leaves an open socket behind
  test.each([
    ["a NUL byte in the user", { user: "a\0b", database: "d" }, /NUL/],
    ["a NUL byte in the database", { user: "u", database: "a\0b" }, /NUL/],
    ["a user too long for a startup packet", { user: "u".repeat(10_000), database: "d" }, /startup packet length/],
  ])("opens no connection for %s", async (_, input, message) => {
    const ready = Buffer.concat([buildAuthenticationOk(), buildReadyForQuery("I")]);
    await withPeer(ready, async (socketPath, _received, opened) => {
      await expect(connectPostgres({ ...input, socketPath })).rejects.toThrow(message);
      // The peer accepts in order: once this later client is ready, an earlier one would be counted.
      const later = await connectPostgres({ ...options, socketPath });
      await later.close();
      expect(opened()).toBe(1);
    });
  });

  // Catches: close drops the socket without Terminate
  test("sends Terminate on close", async () => {
    const ready = Buffer.concat([buildAuthenticationOk(), buildReadyForQuery("I")]);
    await withPeer(ready, async (socketPath, received) => {
      const client = await connectPostgres({ ...options, socketPath });
      await client.close();
      const deadline = performance.now() + 2_000;
      while (!Buffer.concat(received).subarray(-5).equals(buildTerminate()) && performance.now() < deadline) {
        await Bun.sleep(5);
      }
      expect(Buffer.concat(received).subarray(-5).toString("hex")).toBe(buildTerminate().toString("hex"));
    });
  });

  // Catches: a peer that never answers holds connect forever
  test("rejects connect when its signal aborts", async () => {
    await withPeer(undefined, async (socketPath) => {
      const connecting = connectPostgres({ ...options, socketPath, signal: AbortSignal.timeout(50) });
      await expect(connecting).rejects.toThrow(/aborted/);
    });
  });

  // Catches: a bad length or another authentication method escapes the data handler
  test.each([
    ["a bad message length", Buffer.from("5a00000001", "hex"), /invalid typed message length/],
    ["a password request", buildAuthenticationCleartextPassword(), /trust authentication/],
  ])("rejects connect on %s", async (_, reply, message) => {
    await withPeer(reply, async (socketPath) => {
      await expect(connectPostgres({ ...options, socketPath })).rejects.toThrow(message);
    });
  });

  // Catches: a missing socket leaves connect pending
  test("rejects connect when there is no socket", async () => {
    await expect(connectPostgres({ ...options, socketPath: "/tmp/tear-pg15-none/sock" })).rejects.toThrow(/ENOENT/);
  });
});

// Catches: an unpaired surrogate goes to the server as U+FFFD, so the quoted text changes
test.each([
  ["quoteIdentifier", quoteIdentifier],
  ["quoteLiteral", quoteLiteral],
])("%s refuses an unpaired surrogate", (_, quote) => {
  for (const value of ["a\ud800", "\udc00b", "\udc00\ud800"]) {
    expect(() => quote(value)).toThrow(/unpaired UTF-16 surrogate/);
  }
  expect(quote("\u{1f600}")).toContain("\u{1f600}");
});
