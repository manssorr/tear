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

  // Catches: postgres opens a TCP listener, even if the configuration file disables it
  test("starts a live postgres with a Unix socket in a private directory and no TCP listener", async () => {
    const { pid, directory, socketPath } = await start(makeServer());
    expect(alive(pid)).toBe(true);
    expect(path.dirname(socketPath)).toBe(directory);
    expect(statSync(directory).mode & 0o777).toBe(0o700);
    expect(statSync(socketPath).isSocket()).toBe(true);
    expect(statSync(socketPath).mode & 0o777).toBe(0o700);
    const settings = readFileSync(path.join(directory, "data", "postgresql.conf"), "utf8");
    expect(settings.split("\n").filter((line) => line.startsWith("listen_addresses"))).toEqual(["listen_addresses = ''"]);
    const pidFile = readFileSync(path.join(directory, "data", "postmaster.pid"), "utf8").split("\n");
    expect(pidFile[5]).toBe(""); // Line 6 records the effective TCP listen address.
  });

  // Catches: stop returns while postgres still runs
  test("stop waits for postgres to exit and removes its run directory", async () => {
    const server = makeServer();
    const { directory, pid } = await start(server);
    await server.stop();
    expect(alive(pid)).toBe(false);
    expect(existsSync(directory)).toBe(false);
  });

  async function waitUntil(check: () => boolean, message: string): Promise<void> {
    const deadline = performance.now() + 5_000;
    while (!check()) {
      if (performance.now() >= deadline) throw new Error(message);
      await Bun.sleep(10);
    }
  }

  async function withHost(
    afterStart: string,
    check: (host: Bun.Subprocess<"ignore", "ignore", "pipe">, file: string, stderr: Promise<string>) => Promise<void>,
    options: { readonly binary?: string; readonly env?: Record<string, string> } = {},
  ): Promise<void> {
    const file = path.join(root, "target.json");
    const args = JSON.stringify({ root, binary: options.binary ?? POSTGRES });
    const host = Bun.spawn({
      cmd: [process.execPath, "-e", [
        "import { writeFileSync } from 'node:fs';",
        "import { PostgresServer } from " + JSON.stringify(new URL("../src/db/postgres/server.ts", import.meta.url).href) + ";",
        "const server = new PostgresServer(" + args + ");",
        "const target = await server.start();",
        "writeFileSync(" + JSON.stringify(file) + ", JSON.stringify(target));",
        afterStart,
      ].join("\n")],
      env: options.env,
      stdin: "ignore",
      stdout: "ignore",
      stderr: "pipe",
      timeout: 8_000,
      killSignal: "SIGKILL",
    });
    const stderr = new Response(host.stderr).text();
    try {
      await check(host, file, stderr);
    } finally {
      if (host.exitCode === null && host.signalCode === null) host.kill("SIGTERM");
      await host.exited;
      const target = readTarget(file);
      if (target !== undefined) {
        try {
          // Keep the planted host-exit failures from leaving a real postmaster behind.
          const pidFile = path.join(target.directory, "data", "postmaster.pid");
          if (existsSync(pidFile) && readFileSync(pidFile, "utf8").split("\n")[0] === String(target.pid)) {
            process.kill(target.pid, "SIGQUIT");
          }
          await waitUntil(() => !alive(target.pid), "Fixture postmaster is still alive");
        } finally {
          rmSync(target.directory, { recursive: true, force: true });
        }
      }
    }
  }

  function readTarget(file: string): PostgresServerTarget | undefined {
    if (existsSync(file)) return JSON.parse(readFileSync(file, "utf8")) as PostgresServerTarget;
  }

  // Catches: process.exit leaves the owned postmaster and its run directory behind
  test("cleans up the postmaster when the host calls process.exit", async () => {
    await withHost("process.exit(0);", async (host, file, stderr) => {
      const code = await host.exited;
      expect({ code, stderr: await stderr }).toEqual({ code: 0, stderr: "" });
      const target = readTarget(file)!;
      expect(alive(target.pid)).toBe(false);
      expect(existsSync(target.directory)).toBe(false);
    });
  }, 15_000);

  // Catches: SIGTERM exits the host before the owned postmaster is stopped
  test("stops the postmaster before the host re-raises SIGTERM", async () => {
    await withHost("setInterval(() => {}, 1_000);", async (host, file) => {
      await waitUntil(() => existsSync(file), "Fixture host did not start PostgreSQL");
      host.kill("SIGTERM");
      await host.exited;
      expect(host.signalCode).toBe("SIGTERM");
      const target = readTarget(file)!;
      expect(alive(target.pid)).toBe(false);
      expect(existsSync(target.directory)).toBe(false);
    });
  }, 15_000);

  // Catches: the host registers signal cleanup only after initdb finishes
  test("finishes cleanup when SIGTERM arrives during initdb", async () => {
    const marker = path.join(root, "initdb-start");
    const release = path.join(root, "initdb-release");
    const binary = fakeBinary("postgres", "exec " + shellArg(POSTGRES!) + ' "$@"');
    fakeBinary("initdb", [
      'printf "%s\n%s\n" "$$" "$2" > ' + shellArg(marker + ".tmp"),
      "/bin/mv " + shellArg(marker + ".tmp") + " " + shellArg(marker),
      "while [ ! -f " + shellArg(release) + " ]; do /bin/sleep 0.02; done",
      "exec " + shellArg(path.join(path.dirname(POSTGRES!), "initdb")) + ' "$@"',
    ].join("\n"));

    let initPid: number | undefined;
    let datadir: string | undefined;
    try {
      await withHost("setInterval(() => {}, 1_000);", async (host) => {
        try {
          await waitUntil(() => existsSync(marker), "Fixture initdb did not start");
          const [pid, directory] = readFileSync(marker, "utf8").trimEnd().split("\n");
          initPid = Number(pid);
          datadir = directory;
          expect(alive(initPid)).toBe(true);
          host.kill("SIGTERM");
        } finally {
          writeFileSync(release, "");
        }
        await host.exited;
        expect(host.signalCode).toBe("SIGTERM");
        expect(alive(initPid!)).toBe(false);
        expect(existsSync(path.dirname(datadir!))).toBe(false);
      }, { binary });
    } finally {
      if (initPid !== undefined) await waitUntil(() => !alive(initPid!), "Fixture initdb is still alive");
      if (datadir !== undefined) rmSync(path.dirname(datadir), { recursive: true, force: true });
    }
  }, 15_000);

  // Catches: the postmaster keeps a host alive after its script is complete
  test("exits when the host script ends without an explicit stop", async () => {
    await withHost("", async (host, file, stderr) => {
      await waitUntil(() => existsSync(file), "Fixture host did not start PostgreSQL");
      let timer: ReturnType<typeof setTimeout> | undefined;
      try {
        const code = await Promise.race([
          host.exited,
          new Promise<string>((resolve) => {
            timer = setTimeout(() => resolve("host did not exit"), 1_500);
          }),
        ]);
        expect(code).toBe(0);
      } finally {
        clearTimeout(timer);
      }
      expect(await stderr).toBe("");
      const target = readTarget(file)!;
      expect(alive(target.pid)).toBe(false);
      expect(existsSync(target.directory)).toBe(false);
    });
  }, 15_000);

  // Catches: a missing binary falls through to a spawn error without naming TEAR_POSTGRES
  test("names TEAR_POSTGRES when the configured binary is missing", async () => {
    const binary = path.join(root, "missing", "postgres");
    await expect(makeServer({ binary }).start()).rejects.toThrow(/TEAR_POSTGRES.*not an executable file/);
  });

  // Catches: start returns the previous target after its postmaster dies
  test("reports postgres.log if the postmaster dies before a second start call", async () => {
    // Use a stand-in for this one case. SIGKILL of real PostgreSQL can leave macOS shared memory.
    const postmaster = path.join(root, "postmaster.ts");
    writeFileSync(postmaster, [
      "import { writeFileSync } from 'node:fs';",
      "import path from 'node:path';",
      "const data = Bun.argv[2];",
      "const socket = path.join(path.dirname(data), '.s.PGSQL.5432');",
      "Bun.listen({ unix: socket, socket: { data() {} } });",
      "writeFileSync(path.join(data, 'postmaster.pid'), [process.pid, '', '', '', '', '', '', 'ready'].join('\\n'));",
    ].join("\n"));
    const binary = fakeBinary("postgres", [
      'if [ "$1" = "--version" ]; then echo "postgres (PostgreSQL) 16.16"; exit; fi',
      "exec " + shellArg(process.execPath) + " " + shellArg(postmaster) + ' "$2"',
    ].join("\n"));
    fakeBinary("initdb", 'mkdir -m 700 "$2"');
    const server = makeServer({ binary });
    const { pid } = await start(server);
    process.kill(pid, "SIGKILL");
    await waitUntil(() => !alive(pid), "Fixture postmaster did not exit");
    await expect(server.start()).rejects.toThrow(/postgres.log/);
  });

  // Catches: postgres 15 bypasses the version check
  test("reports the minimum version for PostgreSQL 15.4", async () => {
    const binary = fakeBinary("postgres", "echo 'postgres (PostgreSQL) 15.4'");
    await expect(makeServer({ binary }).start()).rejects.toThrow(/requires PostgreSQL 16 or newer.*15\.4/);
  });

  // Catches: a prerelease suffix hides a supported PostgreSQL major version
  test.each(["17beta1", "18devel"])("accepts prerelease banner %s", async (version) => {
    const binary = fakeBinary("postgres", [
      'if [ "$1" = "--version" ]; then echo ' + shellArg("postgres (PostgreSQL) " + version) + '; exit; fi',
      "exec " + shellArg(POSTGRES!) + ' "$@"',
    ].join("\n"));
    fakeBinary("initdb", "exec " + shellArg(path.join(path.dirname(POSTGRES!), "initdb")) + ' "$@"');
    expect(alive((await start(makeServer({ binary }))).pid)).toBe(true);
  });

  // Catches: a missing sibling initdb falls through to a low-level spawn error
  test("reports that initdb must be beside postgres", async () => {
    const binary = fakeBinary("postgres", "echo 'postgres (PostgreSQL) 16.16'");
    await expect(makeServer({ binary }).start()).rejects.toThrow(/requires an executable initdb beside postgres/);
  });

  // Catches: a setup child inherits the pipes and keeps start and stop pending past the deadline
  test("bounds hung setup commands even when a child holds the pipes", async () => {
    const marker = path.join(root, "sleep-pid");
    const slowVersion = fakeBinary("slow-version", "exec /bin/sleep 41");
    const slowInit = fakeBinary("postgres", "echo 'postgres (PostgreSQL) 16.16'");
    fakeBinary("initdb", [
      "/bin/sleep 41 &",
      'printf "%s\n" "$!" > ' + shellArg(marker + ".tmp"),
      "/bin/mv " + shellArg(marker + ".tmp") + " " + shellArg(marker),
      "wait",
    ].join("\n"));
    const setupResults = Promise.all([slowVersion, slowInit].map(async (binary) => {
      const server = makeServer({ binary });
      const starting = server.start().catch((error: Error) => error.message);
      await server.stop();
      return starting;
    }));
    let timer: ReturnType<typeof setTimeout> | undefined;
    try {
      const messages = await Promise.race([
        setupResults,
        new Promise<string>((resolve) => {
          timer = setTimeout(() => resolve("setup still pending at 35 s"), 35_000);
        }),
      ]);
      expect(messages).toEqual([
        expect.stringMatching(/slow-version.*SIGKILL/),
        expect.stringMatching(/initdb.*SIGKILL/),
      ]);
      const pid = Number(readFileSync(marker, "utf8"));
      await waitUntil(() => !alive(pid), "Fixture sleep process survived the setup timeout");
    } finally {
      clearTimeout(timer);
      if (existsSync(marker)) {
        const pid = Number(readFileSync(marker, "utf8"));
        if (alive(pid)) process.kill(pid, "SIGKILL");
        await waitUntil(() => !alive(pid), "Fixture sleep process is still alive");
      }
      await setupResults;
    }
  }, 45_000);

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

  // Catches: postgres inherits an unspecified locale and fails to start on macOS
  test("starts PostgreSQL from a host with an empty environment", async () => {
    await withHost("await server.stop();", async (host, file, stderr) => {
      const code = await host.exited;
      expect({ code, stderr: await stderr }).toEqual({ code: 0, stderr: "" });
      const target = readTarget(file)!;
      expect(alive(target.pid)).toBe(false);
      expect(existsSync(target.directory)).toBe(false);
    }, { env: {} });
  }, 15_000);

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
