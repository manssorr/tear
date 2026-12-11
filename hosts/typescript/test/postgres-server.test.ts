import { afterEach, beforeEach, describe, expect, test } from "bun:test";
import { existsSync, mkdirSync, mkdtempSync, readdirSync, readFileSync, rmSync, statSync, symlinkSync, writeFileSync } from "node:fs";
import path from "node:path";
import {
  PostgresServer,
  signalSetupGroup,
  type PostgresServerOptions,
  type PostgresServerTarget,
} from "../src/db/postgres/server.ts";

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

describe("the signal to a setup process group", () => {
  function failsWith(code: string): () => true {
    return () => {
      throw Object.assign(new Error("kill " + code), { code });
    };
  }

  // Catches: EPERM from a group that holds only zombies replaces the timeout message on macOS
  test("treats EPERM and ESRCH as a group that is gone, and nothing else", () => {
    expect(signalSetupGroup(4242, 0, failsWith("EPERM"))).toBe(false);
    expect(signalSetupGroup(4242, 0, failsWith("ESRCH"))).toBe(false);
    expect(() => signalSetupGroup(4242, 0, failsWith("EINVAL"))).toThrow("kill EINVAL");
  });
});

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

  function standInPostgres(
    beforeListen: readonly string[] = [],
    beforeReply: readonly string[] = [],
    afterListen: readonly string[] = [],
  ): string {
    const postmaster = path.join(root, "postmaster.ts");
    writeFileSync(postmaster, [
      "import { appendFileSync, existsSync, writeFileSync } from 'node:fs';",
      "import path from 'node:path';",
      "import * as pg from " + JSON.stringify(new URL("../src/db/postgres/protocol.ts", import.meta.url).href) + ";",
      "const data = Bun.argv[2];",
      ...beforeListen,
      "const socket = path.join(path.dirname(data), '.s.PGSQL.5432');",
      "function reply(socket, bytes) {",
      "  if (bytes[0] !== 0) return;", // Only a startup packet starts with a zero byte.
      ...beforeReply,
      "  socket.write(Buffer.concat([pg.buildAuthenticationOk(), pg.buildReadyForQuery('I')]));",
      "}",
      "Bun.listen({ unix: socket, socket: { data: reply } });",
      "writeFileSync(path.join(data, 'postmaster.pid'), [process.pid, '', '', '', '', '', '', 'ready'].join('\\n'));",
      ...afterListen,
    ].join("\n"));
    fakeBinary("initdb", 'mkdir -m 700 "$2"');
    return fakeBinary("postgres", [
      'if [ "$1" = "--version" ]; then echo "postgres (PostgreSQL) 16.16"; exit; fi',
      "exec " + shellArg(process.execPath) + " " + shellArg(postmaster) + ' "$2"',
    ].join("\n"));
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

  // Catches: ready means only that the socket and the PID file exist, or one refused handshake fails the start
  test("is ready only when a startup handshake completes", async () => {
    const release = path.join(root, "release");
    const refused = path.join(root, "refused");
    const binary = standInPostgres([], [
      "if (!existsSync(" + JSON.stringify(release) + ")) {",
      "  appendFileSync(" + JSON.stringify(refused) + ", 'x');",
      "  socket.write(pg.buildErrorResponse({ severity: 'FATAL', code: '57P03', message: 'starting up' }));",
      "  socket.end();",
      "  return;",
      "}",
    ]);
    let ready = false;
    const starting = start(makeServer({ binary })).then(() => {
      ready = true;
    });
    try {
      await waitUntil(
        () => existsSync(refused) && statSync(refused).size >= 2,
        "start did not try the handshake again",
      );
      expect(ready).toBe(false);
    } finally {
      writeFileSync(release, "");
      await starting;
    }
    expect(ready).toBe(true);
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
    options: {
      readonly binary?: string;
      readonly env?: Record<string, string>;
      readonly beforeStart?: string;
      readonly detached?: boolean;
      readonly setupMayBeInterrupted?: boolean;
    } = {},
  ): Promise<void> {
    const file = path.join(root, "target.json");
    const args = JSON.stringify({ root, binary: options.binary ?? POSTGRES });
    const allowInterruption = options.setupMayBeInterrupted
      ? ".catch((error) => { if (!/interrupted by a host signal/.test(error.message)) throw error; })"
      : "";
    const host = Bun.spawn({
      cmd: [process.execPath, "-e", [
        "import { existsSync, renameSync, writeFileSync } from 'node:fs';",
        "import { PostgresServer } from " + JSON.stringify(new URL("../src/db/postgres/server.ts", import.meta.url).href) + ";",
        options.beforeStart ?? "",
        "const server = new PostgresServer(" + args + ");",
        "const target = await server.start()" + allowInterruption + ";",
        "if (target !== undefined) {",
        "writeFileSync(" + JSON.stringify(file + ".tmp") + ", JSON.stringify(target));",
        "renameSync(" + JSON.stringify(file + ".tmp") + ", " + JSON.stringify(file) + ");",
        afterStart,
        "}",
      ].join("\n")],
      env: options.env,
      detached: options.detached,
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
      await cleanFixtureTarget(file);
    }
  }

  async function cleanFixtureTarget(file: string): Promise<void> {
    const target = readTarget(file);
    if (target === undefined) return;
    // Recover the stand-in or real postmaster if a planted host-exit fault leaves it running.
    const pidFile = path.join(target.directory, "data", "postmaster.pid");
    if (existsSync(pidFile) && readFileSync(pidFile, "utf8").split("\n")[0] === String(target.pid)) {
      try {
        process.kill(target.pid, "SIGQUIT");
      } catch (error) {
        if ((error as NodeJS.ErrnoException).code !== "ESRCH") throw error;
      }
    }
    await waitUntil(() => !alive(target.pid), "Fixture postmaster is still alive");
    rmSync(target.directory, { recursive: true, force: true });
  }

  function readTarget(file: string): PostgresServerTarget | undefined {
    if (existsSync(file)) return JSON.parse(readFileSync(file, "utf8")) as PostgresServerTarget;
  }

  // Catches: a stale-initdb sweep leaves old files, or removes a run still in use
  test("sweeps abandoned runs but keeps open runs and paths outside its root", async () => {
    const privateRoot = path.join(root, "tear-pg-" + process.getuid!());
    mkdirSync(privateRoot, { mode: 0o700 });
    const abandoned = path.join(privateRoot, "run-abandoned");
    const open = path.join(privateRoot, "run-open");
    const livePid = path.join(privateRoot, "run-live");
    const outside = path.join(root, "outside");
    for (const dir of [abandoned, open, livePid, outside]) mkdirSync(path.join(dir, "data"), { recursive: true });
    const linked = path.join(privateRoot, "run-link");
    symlinkSync(outside, linked);
    const holder = Bun.spawn([process.execPath, "-e", "console.log('ready'); setInterval(() => {}, 1_000)"], {
      cwd: open,
      stdout: "pipe",
      stderr: "inherit",
    });
    try {
      const line = await holder.stdout.getReader().read();
      expect(new TextDecoder().decode(line.value)).toBe("ready\n");
      writeFileSync(path.join(livePid, "data", "postmaster.pid"), String(holder.pid) + "\n");
      const server = makeServer();
      await start(server);
      expect(existsSync(abandoned)).toBe(false);
      for (const dir of [open, livePid, linked, outside]) expect(existsSync(dir)).toBe(true);
    } finally {
      holder.kill("SIGTERM");
      await holder.exited;
      for (const dir of [abandoned, open, livePid, linked, outside]) rmSync(dir, { recursive: true, force: true });
    }
  }, 15_000);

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

  function sharedMemorySegments(): string[] {
    const snapshot = Bun.spawnSync(["ipcs", "-m"]);
    if (snapshot.exitCode !== 0) throw new Error("ipcs failed: " + snapshot.stderr.toString());
    return snapshot.stdout.toString().split("\n").flatMap((line) => {
      const match = /^\s*(?:m|0x[\da-f]+)\s+(\d+)\s/i.exec(line);
      return match ? [match[1]!] : [];
    });
  }

  function sharedMemoryCount(): number {
    return sharedMemorySegments().length;
  }

  // This fixture creates one private segment and deliberately leaves it on exit.
  function standInWithSharedMemory(record: string): string {
    return standInPostgres([], [], [
      "import { dlopen, FFIType } from 'bun:ffi';",
      "const libc = dlopen('/usr/lib/libSystem.B.dylib', {",
      "  shmget: { args: [FFIType.i32, FFIType.u64, FFIType.i32], returns: FFIType.i32 },",
      "});",
      "const segment = libc.symbols.shmget(0, 4096n, 0o600);",
      "if (segment < 0) throw new Error('fixture could not create its own shared memory');",
      "writeFileSync(" + JSON.stringify(record) + ", String(segment));",
      "writeFileSync(path.join(data, 'postmaster.pid'),",
      "  [process.pid, data, '', '', '', '', '0 ' + segment, 'ready'].join('\\n'));",
    ]);
  }

  function cleanFixtureSegment(record: string): void {
    if (!existsSync(record)) return;
    const segment = readFileSync(record, "utf8");
    if (sharedMemorySegments().includes(segment)) {
      const removed = Bun.spawnSync(["ipcrm", "-m", segment]);
      expect(removed.exitCode).toBe(0);
    }
    expect(sharedMemorySegments()).not.toContain(segment);
  }

  const testSharedMemory = process.platform === "darwin" ? test : test.skip;

  // Catches: the guard only removes shared memory after SIGKILL
  testSharedMemory("removes an owned segment after a postmaster exits with SIGTERM", async () => {
    const record = path.join(root, "segment");
    const server = makeServer({ binary: standInWithSharedMemory(record) });
    try {
      const { pid } = await start(server);
      const segment = readFileSync(record, "utf8");
      expect(sharedMemorySegments()).toContain(segment);
      process.kill(pid, "SIGTERM");
      await waitUntil(() => !alive(pid), "The stand-in postmaster did not exit");
      await waitUntil(() => !sharedMemorySegments().includes(segment), "The guard left the owned segment");
    } finally {
      try {
        await server.stop();
      } finally {
        cleanFixtureSegment(record);
      }
    }
  }, 15_000);

  // Catches: removing a stale run first loses the identity of its owned shared memory
  testSharedMemory("removes an abandoned run's segment before deleting the PID file", async () => {
    const directory = path.join(root, "tear-pg-" + process.getuid!(), "run-stale");
    const datadir = path.join(directory, "data");
    const record = path.join(root, "segment");
    const binary = standInWithSharedMemory(record);
    mkdirSync(datadir, { recursive: true, mode: 0o700 });
    const stale = Bun.spawn([binary, "-D", datadir], { stdin: "ignore", stdout: "ignore", stderr: "inherit" });
    try {
      await waitUntil(() => (
        existsSync(record) && readFileSync(path.join(datadir, "postmaster.pid"), "utf8").includes("0 " + readFileSync(record, "utf8"))
      ), "The stand-in postmaster did not record its segment");
      const segment = readFileSync(record, "utf8");
      stale.kill("SIGTERM");
      await stale.exited;
      expect(sharedMemorySegments()).toContain(segment);

      await start(makeServer());
      expect(existsSync(directory)).toBe(false);
      expect(sharedMemorySegments()).not.toContain(segment);
    } finally {
      if (stale.exitCode === null && stale.signalCode === null) stale.kill("SIGTERM");
      await stale.exited;
      cleanFixtureSegment(record);
      rmSync(directory, { recursive: true, force: true });
    }
  }, 15_000);

  function signalFixtureGroup(pgid: number, signal: NodeJS.Signals): void {
    try {
      process.kill(-pgid, signal);
    } catch (error) {
      if ((error as NodeJS.ErrnoException).code !== "ESRCH") throw error;
    }
  }

  function fixtureGroupIsAlive(pgid: number): boolean {
    const ps = Bun.spawnSync(["ps", "-axo", "pgid=,stat="]);
    if (ps.exitCode !== 0) throw new Error("ps failed: " + ps.stderr.toString());
    return ps.stdout.toString().trim().split("\n").some((line) => {
      const [group, status] = line.trim().split(/\s+/);
      return Number(group) === pgid && !status?.startsWith("Z");
    });
  }

  // Catches: host exit removes files from under real initdb and leaves its setup group running
  test.each(["process.exit", "host SIGINT listener"])("interrupts real initdb when the host exits via %s", async (exitMode) => {
    const marker = path.join(root, "real-initdb");
    const initdb = path.join(path.dirname(POSTGRES!), "initdb");
    const log = path.join(root, "initdb.log");
    const binary = fakeBinary("postgres", "exec " + shellArg(POSTGRES!) + ' "$@"');
    fakeBinary("initdb", [
      'printf "%s\n%s\n" "$$" "$2" > ' + shellArg(marker + ".tmp"),
      "/bin/mv " + shellArg(marker + ".tmp") + " " + shellArg(marker),
      "exec " + shellArg(initdb) + ' "$@" > ' + shellArg(log) + " 2>&1",
    ].join("\n"));
    const baseline = sharedMemoryCount();
    const trigger = path.join(root, "exit-now");
    const signalSent = path.join(root, "setup-sigint");
    const beforeStart = [
      "const sendSignal = process.kill.bind(process);",
      "process.kill = (pid, signal) => {",
      "  const sent = sendSignal(pid, signal);",
      "  if (pid < 0 && signal === 'SIGINT') writeFileSync(" + JSON.stringify(signalSent) + ", String(pid));",
      "  return sent;",
      "};",
      exitMode === "process.exit"
        ? "setInterval(() => { if (existsSync(" + JSON.stringify(trigger) + ")) process.exit(0); }, 10);"
        : "process.on('SIGINT', () => process.exit(0));",
    ].join("\n");
    let setupGroup: number | undefined;
    let directory: string | undefined;
    try {
      await withHost("", async (host) => {
        await waitUntil(() => existsSync(marker), "Fixture initdb did not start");
        const [pid, data] = readFileSync(marker, "utf8").trimEnd().split("\n");
        const initPid = Number(pid);
        await waitUntil(() => {
          const info = Bun.spawnSync(["ps", "-ww", "-p", pid!, "-o", "pgid=,command="]).stdout.toString().trim();
          return info.startsWith(initPid + " ") && info.includes(initdb + " -D " + data) && existsSync(path.join(data!, "PG_VERSION"));
        }, "The real initdb process did not create PG_VERSION");
        directory = path.dirname(data!);
        setupGroup = initPid;

        // Hold the real setup group in place so the host exits while initdb is using the directory.
        process.kill(-setupGroup, "SIGSTOP");
        if (exitMode === "process.exit") {
          writeFileSync(trigger, "");
        } else {
          const group = Bun.spawnSync(["ps", "-p", String(host.pid), "-o", "pgid="]);
          expect(Number(group.stdout.toString().trim())).toBe(host.pid);
          process.kill(-host.pid, "SIGINT");
        }
        expect(await host.exited).toBe(0);
        expect(existsSync(directory)).toBe(true);
        expect(existsSync(signalSent)).toBe(true);
        expect(readFileSync(signalSent, "utf8")).toBe(String(-setupGroup));
        signalFixtureGroup(setupGroup, "SIGCONT");
        await waitUntil(() => !fixtureGroupIsAlive(initPid), "Real initdb group survived host exit");
        expect(sharedMemoryCount()).toBe(baseline);
      }, {
        binary,
        detached: true,
        beforeStart,
      });
    } finally {
      if (setupGroup !== undefined) {
        // Restore the stopped fixture to a runnable state so it can release its own shared memory.
        signalFixtureGroup(setupGroup, "SIGINT");
        signalFixtureGroup(setupGroup, "SIGCONT");
        await waitUntil(() => !fixtureGroupIsAlive(setupGroup!), "Fixture initdb group is still alive");
      }
      if (directory !== undefined) rmSync(directory, { recursive: true, force: true });
    }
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

  // Catches: cleanup re-raises SIGTERM after the host's earlier once listener removes itself
  test("lets a once SIGTERM listener registered before tear finish its cleanup", async () => {
    const count = path.join(root, "sigterm-count");
    const beforeStart = [
      "let received = 0;",
      "process.once('SIGTERM', () => {",
      "  received += 1;",
      "  if (received !== 1) return;",
      "  setTimeout(() => {",
      "    writeFileSync(" + JSON.stringify(count) + ", String(received));",
      "    process.exit(0);",
      "  }, 750);",
      "});",
      "setInterval(() => {}, 1_000);",
    ].join("\n");
    await withHost("", async (host, file, stderr) => {
      await waitUntil(() => existsSync(file), "Fixture host did not start PostgreSQL");
      host.kill("SIGTERM");
      const code = await host.exited;
      expect({ code, stderr: await stderr }).toEqual({ code: 0, stderr: "" });
      expect(readFileSync(count, "utf8")).toBe("1");
      const target = readTarget(file)!;
      expect(alive(target.pid)).toBe(false);
      expect(existsSync(target.directory)).toBe(false);
    }, { binary: standInPostgres(), beforeStart });
  }, 15_000);

  // Catches: a once listener re-sends SIGTERM during the drain and the host stays alive
  test("re-raises a once listener's repeat SIGTERM after the drain", async () => {
    const binary = standInPostgres([
      "process.on('SIGINT', () => setTimeout(() => process.exit(0), 250));",
    ]);
    const beforeStart = [
      "process.once('SIGTERM', () => process.kill(process.pid, 'SIGTERM'));",
      "setInterval(() => {}, 1_000);",
    ].join("\n");
    await withHost("", async (host, file) => {
      await waitUntil(() => existsSync(file), "Fixture host did not start PostgreSQL");
      host.kill("SIGTERM");
      let timer: ReturnType<typeof setTimeout> | undefined;
      try {
        expect(await Promise.race([
          host.exited.then(() => host.signalCode),
          new Promise<string>((resolve) => { timer = setTimeout(() => resolve("host stayed alive"), 2_000); }),
        ])).toBe("SIGTERM");
      } finally {
        clearTimeout(timer);
      }
      const target = readTarget(file)!;
      expect(alive(target.pid)).toBe(false);
      expect(existsSync(target.directory)).toBe(false);
    }, { binary, beforeStart });
  }, 15_000);

  // Catches: SIGHUP to the host's process group leaves PostgreSQL and its files behind
  test("cleans up after SIGHUP to the host process group", async () => {
    await withHost("setInterval(() => {}, 1_000);", async (host, file) => {
      await waitUntil(() => existsSync(file), "Fixture host did not start PostgreSQL");
      const group = Bun.spawnSync(["ps", "-p", String(host.pid), "-o", "pgid="]);
      expect(Number(group.stdout.toString().trim())).toBe(host.pid);
      process.kill(-host.pid, "SIGHUP");
      await host.exited;
      expect(host.signalCode).toBe("SIGHUP");
      const target = readTarget(file)!;
      expect(alive(target.pid)).toBe(false);
      expect(existsSync(target.directory)).toBe(false);
    }, { detached: true });
  }, 15_000);

  // Catches: the signal drain waits for initdb without asking it to stop
  test("interrupts initdb when SIGTERM drains the host", async () => {
    const marker = path.join(root, "initdb-start");
    const gotSIGINT = path.join(root, "initdb-sigint");
    const release = path.join(root, "initdb-release");
    const binary = standInPostgres();
    fakeBinary("initdb", [
      "trap " + shellArg("echo SIGINT > " + shellArg(gotSIGINT) + "; exit 130") + " INT",
      'printf "%s\n%s\n" "$$" "$2" > ' + shellArg(marker + ".tmp"),
      "/bin/mv " + shellArg(marker + ".tmp") + " " + shellArg(marker),
      "while [ ! -f " + shellArg(release) + " ]; do /bin/sleep 0.02; done",
      'mkdir -m 700 "$2"',
    ].join("\n"));

    let initPid: number | undefined;
    let datadir: string | undefined;
    try {
      await withHost("", async (host, file) => {
        try {
          await waitUntil(() => existsSync(marker), "Fixture initdb did not start");
          const [pid, directory] = readFileSync(marker, "utf8").trimEnd().split("\n");
          initPid = Number(pid);
          datadir = directory;
          expect(alive(initPid)).toBe(true);
          host.kill("SIGTERM");
          await waitUntil(() => existsSync(gotSIGINT), "Fixture initdb did not receive SIGINT");
        } finally {
          writeFileSync(release, "");
        }
        await host.exited;
        expect(host.signalCode).toBe("SIGTERM");
        expect(alive(initPid!)).toBe(false);
        expect(existsSync(path.dirname(datadir!))).toBe(false);
        expect(existsSync(file)).toBe(false);
      }, { binary, beforeStart: "setInterval(() => {}, 1_000);", setupMayBeInterrupted: true });
    } finally {
      if (initPid !== undefined) await waitUntil(() => !alive(initPid!), "Fixture initdb is still alive");
      if (datadir !== undefined) rmSync(path.dirname(datadir), { recursive: true, force: true });
    }
  }, 15_000);

  // Catches: the first signal snapshot misses a server that registers during cleanup
  test.each(["checking its version", "not started"])("drains a late server during SIGTERM when it is %s", async (state) => {
    const versionPending = state === "checking its version";
    const startingPostmaster = path.join(root, "postmaster-start");
    const finishPostmaster = path.join(root, "postmaster-release");
    const checkingVersion = path.join(root, "version-start");
    const finishVersion = path.join(root, "version-release");
    const gotSignal = path.join(root, "got-signal");
    const lateFile = path.join(root, "late-target.json");
    const lateError = path.join(root, "late-interruption");
    const waitForFile = (file: string) => "while [ ! -f " + shellArg(file) + " ]; do /bin/sleep 0.02; done";
    const binary = standInPostgres([
      "if (!data.includes('/late/')) {",
      "  writeFileSync(" + JSON.stringify(startingPostmaster) + ", '');",
      "  while (!(await Bun.file(" + JSON.stringify(finishPostmaster) + ").exists())) await Bun.sleep(10);",
      "}",
    ]);
    const lateBinary = fakeBinary("late-postgres", [
      'if [ "$1" = "--version" ]; then',
      "  : > " + shellArg(checkingVersion),
      "  " + waitForFile(finishVersion),
      "fi",
      "exec " + shellArg(binary) + ' "$@"',
    ].join("\n"));
    const lateOptions = JSON.stringify({ binary: lateBinary, root: path.join(root, "late") });
    const beforeStart = [
      "function startLate() {",
      "  const late = new PostgresServer(" + lateOptions + ");",
      "  void late.start().then((target) => {",
      "    writeFileSync(" + JSON.stringify(lateFile + ".tmp") + ", JSON.stringify(target));",
      "    renameSync(" + JSON.stringify(lateFile + ".tmp") + ", " + JSON.stringify(lateFile) + ");",
      "  }, (error) => writeFileSync(" + JSON.stringify(lateError) + ", error.message));",
      "}",
      "process.prependOnceListener('SIGTERM', () => {",
      "  writeFileSync(" + JSON.stringify(gotSignal) + ", '');",
      versionPending ? "" : "  setTimeout(startLate, 0);",
      "});",
      versionPending ? "startLate();" : "",
    ].join("\n");

    try {
      await withHost("", async (host, file) => {
        try {
          await waitUntil(() => existsSync(startingPostmaster), "First server did not reach postmaster startup");
          if (versionPending) await waitUntil(() => existsSync(checkingVersion), "Late server did not reach the version check");
          host.kill("SIGTERM");
          await waitUntil(() => existsSync(gotSignal), "Host did not receive SIGTERM");
          if (versionPending) {
            await waitUntil(() => existsSync(lateError), "Late version check was not interrupted");
          } else {
            writeFileSync(finishVersion, "");
            await waitUntil(() => existsSync(lateFile), "Late server did not start during cleanup");
          }
        } finally {
          writeFileSync(finishVersion, "");
          writeFileSync(finishPostmaster, "");
        }
        expect(await host.exited).toBe(0);
        if (versionPending) {
          expect(readFileSync(lateError, "utf8")).toContain("interrupted by a host signal");
          expect(existsSync(path.join(root, "late"))).toBe(false);
        }
        for (const targetFile of versionPending ? [file] : [lateFile, file]) {
          const target = readTarget(targetFile)!;
          expect(alive(target.pid)).toBe(false);
          expect(existsSync(target.directory)).toBe(false);
        }
      }, { binary, beforeStart });
    } finally {
      await cleanFixtureTarget(lateFile);
    }
  }, 15_000);

  // Catches: each server adds listeners, or cleanup leaves a listener after the last stop
  test("shares one set of host listeners across 12 servers and removes it after stop", async () => {
    const binary = standInPostgres();
    const args = JSON.stringify({ root, binary });
    const reportFile = path.join(root, "listeners.json");
    const script = [
      "const events = ['exit', 'SIGINT', 'SIGTERM', 'SIGHUP'];",
      "const listenerCounts = () => events.map((event) => process.listenerCount(event));",
      "const others = Array.from({ length: 11 }, () => new PostgresServer(" + args + "));",
      "let during;",
      "try {",
      "  for (const other of others) await other.start();",
      "  during = listenerCounts();",
      "} finally {",
      "  await Promise.all([server, ...others].map((owned) => owned.stop()));",
      "}",
      "writeFileSync(" + JSON.stringify(reportFile) + ", JSON.stringify({ during, after: listenerCounts() }));",
    ].join("\n");
    await withHost(script, async (host, _, stderr) => {
      expect(await host.exited).toBe(0);
      const report = JSON.parse(readFileSync(reportFile, "utf8"));
      expect(report.during).toEqual([1, 1, 1, 1]);
      expect(report.after).toEqual([0, 0, 0, 0]);
      expect(await stderr).toBe("");
    }, { binary });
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

  // Catches: the guard dies when its watched file disappears and leaves the postmaster alive
  test("stops its postmaster when the watched run file disappears", async () => {
    const server = makeServer({ binary: standInPostgres() });
    const { directory, pid } = await start(server);
    try {
      rmSync(path.join(directory, "exit-request"));
      await waitUntil(() => !alive(pid), "The postmaster survived removal of the watched file");
      await server.stop();
      expect(existsSync(directory)).toBe(false);
    } finally {
      if (alive(pid)) process.kill(pid, "SIGQUIT");
      await waitUntil(() => !alive(pid), "The fixture postmaster did not stop");
      rmSync(directory, { recursive: true, force: true });
    }
  }, 15_000);

  // Catches: start returns the previous target after its postmaster dies
  test("reports postgres.log if the postmaster dies before a second start call", async () => {
    // Use a stand-in for this one case. SIGKILL of real PostgreSQL can leave macOS shared memory.
    const server = makeServer({ binary: standInPostgres() });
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

  // Catches: setup timeout skips SIGINT or leaves inherited pipes open past the grace period
  test("bounds hung setup commands even when a child holds the pipes", async () => {
    const marker = path.join(root, "sleep-pid");
    const gotSIGINT = path.join(root, "timeout-sigint");
    const slowVersion = fakeBinary("slow-version", "exec /bin/sleep 41");
    const slowInit = fakeBinary("postgres", "echo 'postgres (PostgreSQL) 16.16'");
    fakeBinary("initdb", [
      "trap " + shellArg("echo SIGINT > " + shellArg(gotSIGINT)) + " INT",
      "/bin/sleep 41 &",
      "sleeper=$!",
      'printf "%s\n" "$sleeper" > ' + shellArg(marker + ".tmp"),
      "/bin/mv " + shellArg(marker + ".tmp") + " " + shellArg(marker),
      'while kill -0 "$sleeper" 2>/dev/null; do wait "$sleeper"; done',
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
        expect.stringMatching(/slow-version.*SIG(?:INT|KILL)/),
        expect.stringMatching(/initdb.*SIGKILL/),
      ]);
      expect(existsSync(gotSIGINT)).toBe(true);
      expect(readFileSync(gotSIGINT, "utf8").trim()).toBe("SIGINT");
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
