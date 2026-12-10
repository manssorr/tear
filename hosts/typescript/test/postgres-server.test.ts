import { afterEach, beforeEach, describe, expect, test } from "bun:test";
import { existsSync, mkdtempSync, readdirSync, readFileSync, rmSync, statSync, writeFileSync } from "node:fs";
import path from "node:path";
import { PostgresServer, type PostgresServerOptions, type PostgresServerTarget } from "../src/db/postgres/server.ts";

const POSTGRES = process.env["TEAR_POSTGRES"];
const describePostgres = POSTGRES ? describe : describe.skip;

function shellArg(value: string): string {
  return "'" + value.replaceAll("'", "'\\''") + "'";
}

function alive(pid: number): boolean {
  try {
    process.kill(pid, 0);
    return true;
  } catch (error) {
    if ((error as NodeJS.ErrnoException).code !== "ESRCH") throw error;
    return false;
  }
}

describePostgres("owned PostgreSQL server (requires TEAR_POSTGRES)", () => {
  let root: string;
  const servers: PostgresServer[] = [];
  const pids = new Set<number>();

  beforeEach(() => {
    root = mkdtempSync("/tmp/tear-pg14-");
  });

  afterEach(async () => {
    try {
      await Promise.all(servers.map((server) => server.stop()));
      for (const pid of pids) expect(alive(pid)).toBe(false);
      for (const entry of readdirSync(root)) {
        if (entry.startsWith("tear-pg-")) expect(readdirSync(path.join(root, entry))).toEqual([]);
      }
    } finally {
      pids.clear();
      servers.length = 0;
      rmSync(root, { recursive: true, force: true });
      expect(existsSync(root)).toBe(false);
    }
  });

  function makeServer(options: PostgresServerOptions = {}): PostgresServer {
    const server = new PostgresServer({ root, ...options });
    servers.push(server);
    return server;
  }

  function fakeBinary(name: string, script: string): string {
    const binary = path.join(root, name);
    writeFileSync(binary, "#!/bin/sh\n" + script + "\n", { mode: 0o700 });
    return binary;
  }

  async function start(server: PostgresServer) {
    const target = await server.start();
    pids.add(target.pid);
    return target;
  }

  // Catches: postgres starts with a TCP listener
  test("starts a live postgres with a Unix socket in a private directory and no TCP listener", async () => {
    const { pid, directory, socketPath } = await start(makeServer());
    expect(alive(pid)).toBe(true);
    expect(path.dirname(socketPath)).toBe(directory);
    expect(statSync(directory).mode & 0o777).toBe(0o700);
    expect(statSync(socketPath).isSocket()).toBe(true);
    expect(statSync(socketPath).mode & 0o777).toBe(0o700);
    const settings = readFileSync(path.join(directory, "data", "postgresql.conf"), "utf8");
    expect(settings.split("\n").filter((line) => line.startsWith("listen_addresses"))).toEqual(["listen_addresses = ''"]);
  });

  // Catches: stop returns while postgres still runs
  test("stop waits for postgres to exit and removes its run directory", async () => {
    const server = makeServer();
    const { directory, pid } = await start(server);
    await server.stop();
    expect(alive(pid)).toBe(false);
    expect(existsSync(directory)).toBe(false);
  });

  // Catches: a missing binary falls through to a spawn error without naming TEAR_POSTGRES
  test("names TEAR_POSTGRES when the configured binary is missing", async () => {
    const binary = path.join(root, "missing", "postgres");
    await expect(makeServer({ binary }).start()).rejects.toThrow(/TEAR_POSTGRES.*not an executable file/);
  });

  // Catches: postgres 15 bypasses the version check
  test("reports the minimum version for PostgreSQL 15.4", async () => {
    const binary = fakeBinary("postgres", "echo 'postgres (PostgreSQL) 15.4'");
    await expect(makeServer({ binary }).start()).rejects.toThrow(/requires PostgreSQL 16 or newer.*15\.4/);
  });

  // Catches: a missing sibling initdb falls through to a low-level spawn error
  test("reports that initdb must be beside postgres", async () => {
    const binary = fakeBinary("postgres", "echo 'postgres (PostgreSQL) 16.16'");
    await expect(makeServer({ binary }).start()).rejects.toThrow(/requires an executable initdb beside postgres/);
  });

  // Catches: two owned servers try to bind the same socket
  test("two servers have separate sockets and both stop cleanly", async () => {
    const first = makeServer();
    const second = makeServer();
    const [a, b] = await Promise.all([start(first), start(second)]);
    expect(a.pid).not.toBe(b.pid);
    expect(a.socketPath).not.toBe(b.socketPath);
    expect(alive(a.pid)).toBe(true);
    expect(alive(b.pid)).toBe(true);
    await first.stop();
    expect(alive(a.pid)).toBe(false);
    expect(alive(b.pid)).toBe(true);
    expect(existsSync(a.directory)).toBe(false);
    await second.stop();
    expect(alive(b.pid)).toBe(false);
    expect(existsSync(b.directory)).toBe(false);
  });

  // Catches: stop during startup returns before the new postgres exits
  test("shares concurrent calls and stops a server that is still starting", async () => {
    const server = makeServer();
    let target: PostgresServerTarget | undefined;
    const firstStart = start(server).then((opened) => (target = opened));
    const secondStart = start(server);
    const firstStop = server.stop();
    try {
      await server.stop();
      expect(target).toBeDefined();
      const { pid, directory } = await firstStart;
      expect((await secondStart).pid).toBe(pid);
      expect(alive(pid)).toBe(false);
      expect(existsSync(directory)).toBe(false);
      await server.stop();
      await expect(server.start()).rejects.toThrow(/stopped/);
    } finally {
      await Promise.allSettled([firstStart, secondStart, firstStop]);
    }
  });

  // Catches: PGHOST, PGPORT or TEAR_* leak into the owned server's child environment
  test("scrubs the child environment for every PostgreSQL command", async () => {
    const versionEnv = path.join(root, "version.env");
    const initEnv = path.join(root, "init.env");
    const serverEnv = path.join(root, "server.env");
    const recordEnv = (file: string) => "/usr/bin/env | /usr/bin/cut -d= -f1 > " + shellArg(file);
    const binary = fakeBinary(
      "postgres",
      [
        'if [ "$1" = "--version" ]; then',
        "  " + recordEnv(versionEnv),
        "else",
        "  " + recordEnv(serverEnv),
        "fi",
        "exec " + shellArg(POSTGRES!) + ' "$@"',
      ].join("\n"),
    );
    fakeBinary(
      "initdb",
      recordEnv(initEnv) + "\nexec " + shellArg(path.join(path.dirname(POSTGRES!), "initdb")) + ' "$@"',
    );

    const markers = { PGHOST: "/tmp/tear-pg14-unused", PGPORT: "49999", TEAR_PG14_MARKER: "private" };
    const before = Object.keys(markers).map((key) => [key, process.env[key]] as const);
    try {
      Object.assign(process.env, markers);
      await start(makeServer({ binary }));
      for (const file of [versionEnv, initEnv, serverEnv]) {
        const names = readFileSync(file, "utf8").split("\n");
        expect(names.filter((name) => /^(PG|TEAR_)/.test(name))).toEqual([]);
      }
    } finally {
      for (const [key, value] of before) {
        if (value === undefined) delete process.env[key];
        else process.env[key] = value;
      }
    }
  });

  // Catches: an overlong socket path gets as far as launching postgres
  test("refuses Unix socket paths over 100 bytes with a clear error", async () => {
    // This fits within 100 characters. Its UTF-8 byte length exceeds the limit.
    const longRoot = path.join(root, "é".repeat(40));
    await expect(makeServer({ root: longRoot }).start()).rejects.toThrow(/socket path exceeds 100 bytes/);
  });
});
