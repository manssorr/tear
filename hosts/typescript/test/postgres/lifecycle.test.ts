import { afterEach, describe, expect, test } from "bun:test";
import { existsSync, mkdtempSync, readFileSync, readdirSync, rmSync } from "node:fs";
import path from "node:path";
import { Client } from "pg";
import { postgresServer, type PostgresHost, type PostgresTrial } from "../../src/db/index.ts";
import { buildPasswordMessage, buildQuery, buildStartupMessage } from "../../src/db/postgres/protocol.ts";
import { Wire } from "./wire.ts";

const describePostgres = process.env["TEAR_POSTGRES"] ? describe : describe.skip;
const LOCK_ROW = "SELECT id FROM items WHERE id = 1 FOR UPDATE";
// After getting the row lock, the backend still has work before it checks its closed socket.
const WAIT_FOR_ROW = `WITH locked AS MATERIALIZED (${LOCK_ROW}) SELECT pg_sleep(30) FROM locked`;

async function until(check: () => boolean | Promise<boolean>, message: string, ms = 2_000): Promise<void> {
  const deadline = performance.now() + ms;
  do {
    if (await check()) return;
    await Bun.sleep(10);
  } while (performance.now() < deadline);
  throw new Error(message);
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

async function locate(trial: PostgresTrial): Promise<{ directory: string; pid: number }> {
  const datadir = (await trial.query("SHOW data_directory")).rows[0]![0]!;
  const [pid] = readFileSync(path.join(datadir, "postmaster.pid"), "utf8").split("\n");
  return { directory: path.dirname(datadir), pid: Number(pid) };
}

describePostgres("PostgreSQL trial end", () => {
  let host: PostgresHost | undefined;
  const clients: Client[] = [];

  afterEach(async () => {
    try {
      await host?.close();
    } finally {
      host = undefined;
      await Promise.all(clients.splice(0).map((client) => client.end().catch(() => {})));
    }
  }, 30_000);

  async function open(options: ConstructorParameters<typeof Client>[0]): Promise<Client> {
    const client = new Client(options);
    client.on("error", () => {});
    clients.push(client);
    await client.connect();
    return client;
  }

  async function trialWithRow() {
    host = postgresServer({ gates: { onStuck: "fail", quietWindowMs: 0 } });
    const trial = await host.trial();
    await trial.query("CREATE TABLE items (id integer PRIMARY KEY); ALTER TABLE items OWNER TO app; INSERT INTO items VALUES (1)");
    return { trial, ...await locate(trial) };
  }

  function actor(trial: PostgresTrial): Promise<Client> {
    return open({ connectionString: trial.url, connectionTimeoutMillis: 2_000 });
  }

  function observer(directory: string): Promise<Client> {
    return open({ host: directory, port: 5432, user: "tear_admin", database: "postgres", connectionTimeoutMillis: 2_000 });
  }

  async function appBackends(directory: string): Promise<number[]> {
    const admin = await observer(directory);
    try {
      const { rows } = await admin.query<{ pid: number }>("SELECT pid FROM pg_stat_activity WHERE usename = 'app' ORDER BY pid");
      return rows.map(({ pid }) => pid);
    } finally {
      await admin.end();
    }
  }

  // Catches: a backend with an open transaction still owns its row lock after close
  test("closes a trial with an open transaction that holds a row lock", async () => {
    const { trial, directory } = await trialWithRow();
    const holder = await actor(trial);
    await holder.query("BEGIN");
    await holder.query(LOCK_ROW);
    expect(await appBackends(directory)).toHaveLength(1);

    const began = performance.now();
    await trial.close();
    expect(performance.now() - began).toBeLessThan(3_000);
    expect(await appBackends(directory)).toEqual([]);
  }, 15_000);

  // Catches: a backend in a lock wait outlives the trial
  test("closes a trial while c2 waits for c1's row lock", async () => {
    const { trial, directory } = await trialWithRow();
    const holder = await actor(trial);
    const waiter = await actor(trial);
    const { rows: [{ pid }] } = await waiter.query<{ pid: number }>("SELECT pg_backend_pid() AS pid");
    await holder.query("BEGIN");
    await holder.query(LOCK_ROW);
    const waiting = waiter.query(WAIT_FOR_ROW);
    void waiting.catch(() => {});
    await until(async () => {
      const { rows } = await trial.query(`SELECT cardinality(pg_blocking_pids(${pid})) > 0`);
      return rows[0]?.[0] === "t";
    }, "c2 did not wait for the row lock");

    const began = performance.now();
    await trial.close();
    expect(performance.now() - began).toBeLessThan(3_000);
    expect(await appBackends(directory)).toEqual([]);
    await expect(waiting).rejects.toThrow(/connection terminated/i);
  }, 15_000);

  // Catches: abort leaves a parked statement waiting for its turn
  test("aborts two parked statements and closes their connections", async () => {
    const { trial, directory } = await trialWithRow();
    const actors = [await actor(trial), await actor(trial)];
    trial.gates.pause();
    const parked = actors.map((client) => client.query("SELECT 1"));
    for (const query of parked) void query.catch(() => {});
    await until(async () => (await trial.gates.settle()).pendingIo.length === 2, "the two statements did not park");

    await trial.abort();
    for (const query of parked) await expect(query).rejects.toThrow(/connection terminated/i);
    expect(await appBackends(directory)).toEqual([]);
  }, 15_000);

  // Catches: closing a client leaves its parked unit eligible for release
  test("drops one parked client's statement and keeps the other client usable", async () => {
    const { trial } = await trialWithRow();
    const leaving = await actor(trial);
    const peer = await actor(trial);
    trial.gates.pause();
    const parked = leaving.query("DELETE FROM items");
    void parked.catch(() => {});
    await until(async () => (await trial.gates.settle()).pendingIo.includes("c1: DELETE items"), "the statement did not park");

    await leaving.end();
    await expect(parked).rejects.toThrow(/connection terminated/i);
    trial.gates.resume();
    expect((await peer.query("SELECT id FROM items")).rows).toEqual([{ id: 1 }]);
    expect(await trial.gates.settle()).toMatchObject({ settled: true, pendingIo: [] });
  }, 15_000);

  // Catches: a client disconnect frees a gate while the backend still runs its in-flight unit
  test("keeps one disconnected client's in-flight unit until its backend exits", async () => {
    const { trial, directory } = await trialWithRow();
    const holder = await actor(trial);
    const leaving = await actor(trial);
    const { rows: [{ pid }] } = await leaving.query<{ pid: number }>("SELECT pg_backend_pid() AS pid");
    await holder.query("BEGIN");
    await holder.query(LOCK_ROW);
    const query = leaving.query("UPDATE items SET id = 2 WHERE id = 1");
    void query.catch(() => {});
    await until(async () => {
      const { rows } = await trial.query(`SELECT cardinality(pg_blocking_pids(${pid})) > 0`);
      return rows[0]?.[0] === "t";
    }, "the statement did not reach its row lock");

    await leaving.end();
    await expect(query).rejects.toThrow(/connection terminated/i);
    expect(await appBackends(directory)).toContain(pid);
    await holder.query("COMMIT");
    expect(await trial.gates.settle()).toMatchObject({ settled: true, pendingIo: [] });
    expect(await appBackends(directory)).not.toContain(pid);
    expect((await holder.query("SELECT id FROM items")).rows).toEqual([{ id: 2 }]);
  }, 15_000);

  // Catches: a timed-out retirement poisons every later trial or lets the next trial open too soon
  test.each(["close", "abort"] as const)("can open a new trial after a failed %s", async (end) => {
    const { trial, directory } = await trialWithRow();
    await actor(trial);
    const [pid] = await appBackends(directory);
    expect(pid).toBeGreaterThan(0);

    process.kill(pid!, "SIGSTOP");
    try {
      const began = performance.now();
      await expect(trial[end]()).rejects.toThrow(/did not exit within 2000 ms/);
      expect(performance.now() - began).toBeLessThan(3_000);
      expect(await appBackends(directory)).toEqual([pid!]);
      await expect(trial[end]()).resolves.toBeUndefined();
      await expect(host!.trial()).rejects.toThrow(/previous PostgreSQL trial.*could not retire/i);
    } finally {
      if (alive(pid!)) process.kill(pid!, "SIGCONT");
    }

    const next = await host!.trial();
    expect(await appBackends(directory)).toEqual([]);
    expect((await (await actor(next)).query("SELECT 2 AS value")).rows).toEqual([{ value: 2 }]);
    await host!.close();
  }, 15_000);

  // Catches: end of trial tries to open an admin socket after the owned postmaster exited
  test.each(["close", "abort", "host.close"] as const)("can call %s after the owned postmaster exits", async (end) => {
    const { trial, directory, pid } = await trialWithRow();
    await actor(trial);
    process.kill(pid, "SIGINT");
    await until(() => !alive(pid), "the owned postmaster did not exit");
    if (end === "host.close") await host!.close();
    else await trial[end]();
    await host!.close();
    expect(existsSync(directory)).toBe(false);
  }, 15_000);

  // Catches: failing many parked units opens more retirement connections than the server can admit
  test.each(["trial.abort", "gates.abort"] as const)("ends 40 parked statements at %s", async (end) => {
    host = postgresServer({
      gates: { quietWindowMs: 0 },
      postgresArgs: ["-c", "max_connections=45", "-c", "log_statement=all"],
    });
    const trial = await host.trial();
    const { directory } = await locate(trial);
    const actors: Client[] = [];
    for (let i = 0; i < 40; i++) actors.push(await actor(trial));
    const control = await observer(directory);
    expect(await appBackends(directory)).toHaveLength(40);

    trial.gates.pause();
    const parked = actors.map((client) => client.query("SELECT 1"));
    for (const query of parked) void query.catch(() => {});
    await until(async () => (await trial.gates.settle()).pendingIo.length === 40, "the 40 statements did not park");

    const log = path.join(directory, "postgres.log");
    const before = readFileSync(log, "utf8").length;
    const began = performance.now();
    if (end === "gates.abort") trial.gates.abort();
    await trial.abort();
    for (const query of parked) await expect(query).rejects.toThrow(/connection terminated/i);
    expect(performance.now() - began).toBeLessThan(3_000);
    const { rows } = await control.query("SELECT pid FROM pg_stat_activity WHERE usename = 'app'");
    expect(rows).toEqual([]);
    expect(readFileSync(log, "utf8").slice(before).match(/SELECT pg_terminate_backend\(pid\)/g)).toHaveLength(1);
    expect((await host.trial()).url).toBe(trial.url);
  }, 15_000);

  // Catches: a fatal proxy reply reports a lock release while the backend still holds its locks
  test("keeps a fatal connection tracked while its backend exits", async () => {
    const { trial, directory } = await trialWithRow();
    const { port, username, password, pathname } = new URL(trial.url);
    const wire = await Wire.connect(Number(port));
    let stopped: number | undefined;
    try {
      wire.send(buildStartupMessage([["user", username], ["database", pathname.slice(1)]]));
      expect((await wire.next()).type).toBe("R");
      wire.send(buildPasswordMessage(password));
      while ((await wire.next()).type !== "Z") {}
      wire.send(buildQuery("BEGIN; " + LOCK_ROW));
      while ((await wire.next()).type !== "Z") {}
      const [pid] = await appBackends(directory);
      expect(pid).toBeGreaterThan(0);
      trial.gates.pause();
      process.kill(pid!, "SIGSTOP");
      stopped = pid;

      // FunctionCall is unsupported. The proxy has to close while the backend holds a lock.
      wire.send(Buffer.from([0x46, 0, 0, 0, 4]));
      expect((await wire.next()).type).toBe("E");
      expect(await wire.nextOrClose()).toBeNull();
      expect(await trial.gates.settle()).toMatchObject({ settled: false, pendingIo: ["c1: retire"] });
      expect(await appBackends(directory)).toEqual([pid!]);
      process.kill(pid!, "SIGCONT");
      stopped = undefined;
      trial.gates.resume();
      expect(await trial.gates.settle()).toMatchObject({ settled: true, pendingIo: [] });
      expect(await appBackends(directory)).toEqual([]);
    } finally {
      if (stopped !== undefined && alive(stopped)) process.kill(stopped, "SIGCONT");
      wire.destroy();
    }
  }, 15_000);

  // Catches: a second end call throws or reopens a closed trial
  test("allows two close calls and an abort after close", async () => {
    const { trial } = await trialWithRow();
    await actor(trial);
    await Promise.all([trial.close(), trial.close()]);
    await trial.abort();
    await expect(actor(trial)).rejects.toThrow();
  });

  // Catches: a new trial inherits the previous trial's connection names
  test.each(["close", "abort"] as const)("starts fresh at c1 after %s", async (end) => {
    const { trial } = await trialWithRow();
    await (await actor(trial)).query("SELECT 1");
    await trial[end]();

    const next = await host!.trial();
    expect((await (await actor(next)).query("SELECT 2 AS value")).rows).toEqual([{ value: 2 }]);
    expect(next.gates.takeEvents()).toContainEqual({
      name: "db.done", data: expect.objectContaining({ conn: "c1" }),
    });
  }, 15_000);

  // Catches: stopping a host after abort leaves its postmaster or its run directory
  test("stops the postmaster and removes its run directory after abort", async () => {
    const { trial, directory, pid } = await trialWithRow();
    expect(alive(pid)).toBe(true);
    await trial.abort();
    await host!.close();
    expect(alive(pid)).toBe(false);
    expect(existsSync(directory)).toBe(false);
  }, 15_000);

  function sharedMemoryExists(id: string): boolean {
    const snapshot = Bun.spawnSync(["ipcs", "-m"]);
    if (snapshot.exitCode !== 0) throw new Error(snapshot.stderr.toString());
    return snapshot.stdout.toString().split("\n").some((line) => {
      const [typeOrKey, shmid] = line.trim().split(/\s+/);
      return (typeOrKey === "m" || /^0x[\da-f]+$/i.test(typeOrKey!)) && shmid === id;
    });
  }

  // Catches: a postmaster or its shared memory outlives a host killed with SIGKILL
  test.each(["fast shutdown", "SIGKILL fallback"])("cleans up after SIGKILL of the host with %s", async (mode) => {
    const root = mkdtempSync("/tmp/tear-pg30-");
    const target = path.join(root, "target");
    const ready = path.join(root, "ready");
    const child = Bun.spawn({
      cmd: [process.execPath, "-e", [
        "import { writeFileSync } from 'node:fs';",
        "import { postgresServer } from " + JSON.stringify(new URL("../../src/db/index.ts", import.meta.url).href) + ";",
        "const host = postgresServer({ setup: async ({ socketDir }) => {",
        "  writeFileSync(" + JSON.stringify(target) + ", socketDir);",
        "} });",
        "const trial = await host.trial();",
        "await trial.query('SELECT 1');",
        "writeFileSync(" + JSON.stringify(ready) + ", '');",
      ].join("\n")],
      env: { ...process.env, TMPDIR: root },
      stdin: "ignore",
      stdout: "ignore",
      stderr: "inherit",
    });
    const runs = () => {
      if (existsSync(target)) return [readFileSync(target, "utf8")];
      const privateRoot = path.join(root, "tear-pg-" + process.getuid!());
      if (!existsSync(privateRoot)) return [];
      return readdirSync(privateRoot).map((entry) => path.join(privateRoot, entry));
    };
    function readPidFile(directory: string): string[] {
      try {
        return readFileSync(path.join(directory, "data", "postmaster.pid"), "utf8").split("\n");
      } catch (error) {
        if ((error as NodeJS.ErrnoException).code !== "ENOENT") throw error;
        return [];
      }
    }
    let pid: number | undefined;
    try {
      await until(() => existsSync(ready), "the child did not open its trial", 8_000);
      const [directory] = runs();
      const [pidText, , , , , , shm] = readPidFile(directory!);
      pid = Number(pidText);
      expect(pid).toBeGreaterThan(0);
      const [, segment] = shm!.trim().split(/\s+/);
      expect(sharedMemoryExists(segment!)).toBe(true);
      if (mode === "SIGKILL fallback") process.kill(pid, "SIGSTOP");
      child.kill("SIGKILL");
      await child.exited;
      expect(child.signalCode).toBe("SIGKILL");
      await until(
        () => !alive(pid!) && !existsSync(directory!) && !sharedMemoryExists(segment!),
        "the postmaster, run directory or shared memory survived SIGKILL",
        10_000,
      );
    } finally {
      if (child.exitCode === null && child.signalCode === null) child.kill("SIGKILL");
      await child.exited;
      try {
        for (const directory of runs()) {
          const [pidText, datadir] = readPidFile(directory);
          if (/^[1-9]\d*$/.test(pidText ?? "") && datadir === path.join(directory, "data")) {
            const owned = Number(pidText);
            if (alive(owned)) {
              try {
                process.kill(owned, "SIGCONT");
                process.kill(owned, "SIGQUIT");
              } catch (error) {
                if ((error as NodeJS.ErrnoException).code !== "ESRCH") throw error;
              }
              await until(() => !alive(owned), "the fixture postmaster did not exit after SIGQUIT", 5_000);
            }
          }
          rmSync(directory, { recursive: true, force: true });
        }
        if (pid !== undefined) expect(alive(pid)).toBe(false);
      } finally {
        rmSync(root, { recursive: true, force: true });
      }
    }
  }, 30_000);
});
