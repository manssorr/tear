import {
  accessSync,
  appendFileSync,
  chmodSync,
  constants,
  existsSync,
  lstatSync,
  mkdirSync,
  mkdtempSync,
  readFileSync,
  rmSync,
  statSync,
  writeFileSync,
} from "node:fs";
import os from "node:os";
import path from "node:path";
import { raw } from "../../system/raw.ts";
import { Postmaster, sweepRuns } from "./postmaster.ts";
import {
  connectPostgres,
  PostgresServerError,
  quoteIdentifier,
  quoteLiteral,
  type PostgresClient,
  type PostgresResult,
} from "./client.ts";

export interface PostgresServerOptions {
  /** Path to postgres. Defaults to TEAR_POSTGRES. */
  readonly binary?: string;
  /** Parent of the per-user private root. Defaults to tmpfs when present. */
  readonly root?: string;
  /** How long reset waits for template sessions to exit. Defaults to 5,000 ms. */
  readonly templateWaitMs?: number;
  /** Extra `-c name=value` settings. See `checkPostgresArgs` for the ones that are refused. */
  readonly postgresArgs?: readonly string[];
}

export interface PostgresServerTarget {
  readonly pid: number;
  readonly directory: string;
  readonly socketDir: string;
  readonly socketPath: string;
  readonly port: number;
  readonly user: string;
}

const ADMIN_USER = "tear_admin";
export const POSTGRES_TEMPLATE_DATABASE = "tear_template";
const TEMPLATE_BUSY = "Close all connections to tear_template in setup() before you reset the trial database.";
// This names the socket within each private directory. The server opens no TCP listener.
const SOCKET_PORT = 5432;
const SOCKET_PATH_LIMIT = 100;
// One app connection per actor, plus the monitor, admin and observation sessions. Three slots stay
// reserved for superusers, so the app role gets at most 61.
const MAX_CONNECTIONS = 64;
/**
 * Ring 3: PostgreSQL looks for a deadlock on a wall-clock timer, this long after a statement starts
 * to wait. `DbGatesOptions.lockSettleMs` holds each release until the earlier waiters have run that
 * check, so `postgresServer()` sets and bounds it from this value.
 */
export const POSTGRES_DEADLOCK_TIMEOUT_MS = 20;
const REFUSED_SETTINGS = new Set([
  // Wall-clock timers: the schedule decides each lock timeout.
  "lock_timeout",
  "statement_timeout",
  "idle_in_transaction_session_timeout",
  "idle_session_timeout",
  "transaction_timeout",
  "deadlock_timeout",
  // tear owns how the server is reached.
  "listen_addresses",
  "port",
  "unix_socket_directories",
  "unix_socket_group",
  "unix_socket_permissions",
  // Each of these can replace the settings and access rules that tear wrote.
  "config_file",
  "data_directory",
  "hba_file",
  // Keep shared memory files in the run directory so the guard can remove them.
  "dynamic_shared_memory_type",
]);
// Ring 3: these deadlines bound host-owned process startup and teardown outside the trial schedule.
const START_TIMEOUT_MS = 30_000;
const SETUP_STOP_GRACE_MS = 2_000;
const TEMPLATE_WAIT_MS = 5_000;
const TEMPLATE_POLL_MS = 20;
const RETIRE_TIMEOUT_MS = 2_000;
const RETIRE_POLL_MS = 20;

interface SetupCommand {
  readonly pgid: number;
  readonly interrupt: (reason: string) => void;
}

interface RunningServer {
  readonly target: PostgresServerTarget;
  readonly postmaster: Postmaster;
  readonly unregisterHostRun: () => void;
}

type Lifecycle =
  | { readonly phase: "idle" }
  | { readonly phase: "starting"; readonly done: Promise<RunningServer> }
  | { readonly phase: "running"; readonly server: RunningServer }
  | { readonly phase: "stopping"; readonly done: Promise<void> }
  | { readonly phase: "stopped" };

/** Starts one private PostgreSQL server, on demand, and owns it until stop. */
export class PostgresServer {
  private readonly options: PostgresServerOptions;
  private lifecycle: Lifecycle = { phase: "idle" };
  private lastReset: Promise<void> = Promise.resolve();
  private postmaster: Postmaster | undefined;
  private retirement: { readonly pids: Set<number>; readonly done: Promise<void> } | undefined;
  private lastRetirement: Promise<void> = Promise.resolve();
  private readonly unretired = new Set<number>();

  constructor(options: PostgresServerOptions = {}) {
    checkPostgresArgs(options.postgresArgs ?? []);
    this.options = options;
  }

  async start(): Promise<PostgresServerTarget> {
    const state = this.lifecycle;
    switch (state.phase) {
      case "running":
        if (!state.server.postmaster.running) {
          const log = path.join(state.server.target.directory, "postgres.log");
          throw new Error("PostgreSQL server: postgres exited; see " + log);
        }
        return state.server.target;
      case "starting":
        return (await state.done).target;
      case "stopping":
      case "stopped":
        throw new Error("PostgreSQL server is " + state.phase + "; create a new server to start again");
      case "idle": {
        const done = this.launch().then(
          (server) => {
            if (this.lifecycle.phase === "starting") this.lifecycle = { phase: "running", server };
            return server;
          },
          (error: unknown) => {
            if (this.lifecycle.phase === "starting") this.lifecycle = { phase: "stopped" };
            throw error;
          },
        );
        this.lifecycle = { phase: "starting", done };
        return (await done).target;
      }
    }
  }

  /** Creates the login role that owns the template and the trial databases. */
  async createAppRole(user: string): Promise<void> {
    await this.withAdmin(async (admin) => {
      await admin.query(`CREATE ROLE ${quoteIdentifier(user)} LOGIN NOSUPERUSER`);
    });
  }

  /** Creates the database that setup will fill, after the app role exists. */
  async createTemplate(user: string): Promise<void> {
    await this.withAdmin(async (admin) => {
      await admin.query(`CREATE DATABASE ${quoteIdentifier(POSTGRES_TEMPLATE_DATABASE)} OWNER ${quoteIdentifier(user)}`);
    });
  }

  /**
   * Makes a trial database from the template, in call order. The copy has the template's data and
   * settings. It does not have the template's database `GRANT`s or its `CONNECTION LIMIT`: those
   * start from the server's defaults.
   */
  async resetDatabase(name: string, user: string): Promise<void> {
    if (name === POSTGRES_TEMPLATE_DATABASE) throw new Error("The template database cannot be reset.");
    const database = quoteIdentifier(name);
    const owner = quoteIdentifier(user);

    const reset = this.lastReset.then(() => this.withAdmin(async (admin) => {
      const deadline = performance.now() + (this.options.templateWaitMs ?? TEMPLATE_WAIT_MS);
      const sessions = await waitForTemplateSessions(admin, deadline);
      if (sessions.length > 0) throw new Error(TEMPLATE_BUSY + describeTemplateSessions(sessions));

      await admin.query(`DROP DATABASE IF EXISTS ${database} WITH (FORCE)`);
      const create = `CREATE DATABASE ${database} TEMPLATE ${quoteIdentifier(POSTGRES_TEMPLATE_DATABASE)} OWNER ${owner}`;
      for (;;) {
        try {
          await admin.query(create);
          break;
        } catch (error) {
          // A connection can reach the template after the first check and before CREATE locks it.
          if (!(error instanceof PostgresServerError) || error.code !== "55006") throw error;
          const remaining = await waitForTemplateSessions(admin, deadline);
          if (performance.now() >= deadline) {
            throw new Error(
              `The trial database ${database} is gone. The next reset will rebuild it. ` +
                TEMPLATE_BUSY + describeTemplateSessions(remaining),
              { cause: error },
            );
          }
        }
      }
      await copyTemplateSettings(admin, name);
    }));
    this.lastReset = reset.catch(() => {});
    await reset;
  }

  /** Collects all retirements from the same turn and uses one admin connection at a time. */
  retireBackends(pids: readonly number[]): Promise<void> {
    if (pids.length === 0) return Promise.resolve();
    if (this.retirement === undefined) {
      const batch = new Set<number>();
      const done = this.lastRetirement.then(async () => {
        // Let the two listeners and the direct query connection add their PIDs first.
        await new Promise<void>((resolve) => raw.setTimeout(resolve, 0));
        this.retirement = undefined;
        try {
          await this.terminateBackends([...batch]);
          for (const pid of batch) this.unretired.delete(pid);
        } catch (error) {
          for (const pid of batch) this.unretired.add(pid);
          throw error;
        }
      });
      this.retirement = { pids: batch, done };
      this.lastRetirement = done.catch(() => {});
    }
    for (const pid of pids) this.retirement.pids.add(pid);
    return this.retirement.done;
  }

  /** A failed end may have dropped the sockets before its backends exited. */
  async retryRetiredBackends(): Promise<void> {
    await this.lastRetirement;
    try {
      await this.retireBackends([...this.unretired]);
    } catch (cause) {
      throw new Error("tear: the previous PostgreSQL trial could not retire all backends: " + (cause as Error).message, { cause });
    }
  }

  private async terminateBackends(pids: readonly number[]): Promise<void> {
    if (pids.some((pid) => !Number.isSafeInteger(pid) || pid <= 0)) {
      throw new Error("PostgreSQL server: invalid backend PID");
    }
    if (this.postmaster?.exited) return;
    const backends = "FROM pg_stat_activity WHERE backend_type = 'client backend' " +
      "AND pid <> pg_backend_pid() AND pid IN (" + pids.join(", ") + ")";
    const deadline = new AbortController();
    const timer = raw.setTimeout(() => deadline.abort(
      new Error("PostgreSQL server: backends " + pids.join(", ") + " did not exit within " + RETIRE_TIMEOUT_MS + " ms"),
    ), RETIRE_TIMEOUT_MS);
    try {
      await this.withAdmin(async (admin) => {
        const disconnect = () => void admin.close();
        deadline.signal.addEventListener("abort", disconnect);
        try {
          deadline.signal.throwIfAborted();
          await admin.query("SELECT pg_terminate_backend(pid) " + backends);
          for (;;) {
            deadline.signal.throwIfAborted();
            const [live] = await admin.query("SELECT pid " + backends);
            if (live!.rows.length === 0) return;
            await new Promise<void>((resolve) => raw.setTimeout(resolve, RETIRE_POLL_MS));
          }
        } finally {
          deadline.signal.removeEventListener("abort", disconnect);
        }
      }, deadline.signal);
    } catch (error) {
      if (this.postmaster?.exited) return;
      const socketCode = ((error as Error).cause as NodeJS.ErrnoException | undefined)?.code;
      const shuttingDown = error instanceof PostgresServerError && error.code === "57P03";
      if (shuttingDown || socketCode === "ENOENT" || socketCode === "ECONNREFUSED") {
        // PostgreSQL can refuse the admin connection before its postmaster exits.
        while (!deadline.signal.aborted && !this.postmaster?.exited) {
          await new Promise<void>((resolve) => raw.setTimeout(resolve, RETIRE_POLL_MS));
        }
        if (this.postmaster?.exited) return;
        throw error;
      }
      deadline.signal.throwIfAborted();
      throw error;
    } finally {
      raw.clearTimeout(timer);
    }
  }

  private async withAdmin(run: (admin: PostgresClient) => Promise<void>, signal?: AbortSignal): Promise<void> {
    const state = this.lifecycle;
    if (state.phase !== "running") throw new Error("PostgreSQL server is not running: call start() first");
    const admin = await connectPostgres({ socketPath: state.server.target.socketPath, user: ADMIN_USER, database: "postgres", signal });
    try {
      await run(admin);
    } finally {
      await admin.close();
    }
  }

  async stop(): Promise<void> {
    const state = this.lifecycle;
    switch (state.phase) {
      case "idle":
        this.lifecycle = { phase: "stopped" };
        return;
      case "stopped":
        return;
      case "stopping":
        return state.done;
      case "starting":
        // Launch already cleans up on failure. Let the caller of start receive that error.
        return this.finishStop(state.done.then(shutdown, () => {}));
      case "running":
        return this.finishStop(shutdown(state.server));
    }
  }

  private finishStop(stopping: Promise<void>): Promise<void> {
    const done = stopping.finally(() => {
      this.lifecycle = { phase: "stopped" };
    });
    this.lifecycle = { phase: "stopping", done };
    return done;
  }

  private async launch(): Promise<RunningServer> {
    let directory: string | undefined;
    let postmaster: Postmaster | undefined;
    let setup: SetupCommand | undefined;
    const trackSetup = (active: SetupCommand | undefined) => {
      setup = active;
    };
    const unregisterHostRun = watchHost(
      () => {
        setup?.interrupt("interrupted by a host signal");
        return this.stop();
      },
      () => stopOnExit(postmaster, directory, setup?.pgid),
    );
    try {
      const configured = this.options.binary ?? process.env["TEAR_POSTGRES"];
      if (!configured) throw new Error("PostgreSQL server: set TEAR_POSTGRES or binary to a postgres executable");
      const binary = path.resolve(configured);
      if (!isExecutable(binary)) {
        throw new Error(
          "PostgreSQL server: TEAR_POSTGRES or binary points at " + binary + ", which is not an executable file",
        );
      }
      const initdb = path.join(path.dirname(binary), "initdb");
      const env = childEnv();
      const banner = (await runCommand([binary, "--version"], env, trackSetup)).trim();
      const version = /^postgres \(PostgreSQL\) (\d+)/.exec(banner);
      if (version === null || Number(version[1]) < 16) {
        throw new Error("PostgreSQL server: tear requires PostgreSQL 16 or newer; " + binary + " reported " + banner);
      }
      if (!isExecutable(initdb)) {
        throw new Error("PostgreSQL server: tear requires an executable initdb beside postgres at " + initdb);
      }

      const uid = typeof process.getuid === "function" ? process.getuid() : "user";
      const defaultRoot = existsSync("/dev/shm") ? "/dev/shm" : os.tmpdir();
      const root = path.resolve(this.options.root ?? defaultRoot, "tear-pg-" + uid);
      ensurePrivateRoot(root);
      sweepRuns(root);
      directory = mkdtempSync(path.join(root, "run-" + raw.pid + "-"));
      const datadir = path.join(directory, "data");
      const socketPath = path.join(directory, ".s.PGSQL." + SOCKET_PORT);
      const log = path.join(directory, "postgres.log");
      if (Buffer.byteLength(socketPath) > SOCKET_PATH_LIMIT) {
        throw new Error(
          "PostgreSQL server: socket path exceeds " + SOCKET_PATH_LIMIT + " bytes; set root to a shorter directory: " + socketPath,
        );
      }
      await runCommand(
        [
          initdb,
          "-D",
          datadir,
          "--no-sync",
          "--no-instructions",
          "--auth=trust",
          "--locale=C",
          "--encoding=UTF8",
          "--username=" + ADMIN_USER,
        ],
        env,
        trackSetup,
        directory,
      );
      writeFileSync(path.join(datadir, "pg_hba.conf"), "local all all trust\n");
      appendFileSync(path.join(datadir, "postgresql.conf"), `
listen_addresses = ''
port = ${SOCKET_PORT}
unix_socket_permissions = 0700
fsync = off
synchronous_commit = off
full_page_writes = off
autovacuum = off
jit = off
max_parallel_workers = 0
max_parallel_workers_per_gather = 0
dynamic_shared_memory_type = mmap
lock_timeout = 0
statement_timeout = 0
idle_in_transaction_session_timeout = 0
idle_session_timeout = 0
timezone = 'UTC'
max_connections = ${MAX_CONNECTIONS}
max_wal_senders = 0
deadlock_timeout = '${POSTGRES_DEADLOCK_TIMEOUT_MS}ms'
`);

      // PostgreSQL parses this setting as a list. Quote the whole private directory as one entry.
      const socketDir = '"' + directory.replaceAll('"', '""') + '"';
      postmaster = this.postmaster = new Postmaster(
        directory,
        [binary, "-D", datadir, "-c", "unix_socket_directories=" + socketDir, ...(this.options.postgresArgs ?? [])],
        env,
      );
      const pid = await postmaster.pid();
      await waitReady(postmaster, socketPath, log);
      return {
        postmaster,
        unregisterHostRun,
        target: { pid, directory, socketDir: directory, socketPath, port: SOCKET_PORT, user: ADMIN_USER },
      };
    } catch (error) {
      try {
        if (postmaster !== undefined) await postmaster.stop().catch(() => {});
        else if (directory !== undefined) rmSync(directory, { recursive: true, force: true });
      } finally {
        unregisterHostRun();
      }
      throw error;
    }
  }
}

/** Refuses all but `-c name=value` settings that leave tear's timers, socket and access rules alone. */
export function checkPostgresArgs(args: readonly string[]): void {
  for (let i = 0; i < args.length; i++) {
    const flag = args[i]!;
    if (!flag.startsWith("-c")) {
      throw new Error("PostgreSQL server: postgresArgs takes only -c name=value settings, not " + flag);
    }
    const setting = flag === "-c" ? (args[++i] ?? "") : flag.slice(2);
    const equals = setting.indexOf("=");
    if (equals === -1) throw new Error("PostgreSQL server: postgresArgs needs name=value after -c, got " + setting);
    // PostgreSQL reads a dash in a setting name as an underscore, and ignores the letter case.
    const name = setting.slice(0, equals).trim().toLowerCase().replaceAll("-", "_");
    if (REFUSED_SETTINGS.has(name)) {
      throw new Error("PostgreSQL server: postgresArgs cannot set " + name + ": tear controls it");
    }
  }
}

// CREATE DATABASE ... TEMPLATE does not copy the rows of ALTER DATABASE ... SET and
// ALTER ROLE ... IN DATABASE ... SET. Copy them as they are, so that no value is quoted again. The
// next DROP DATABASE removes them.
async function copyTemplateSettings(admin: PostgresClient, database: string): Promise<void> {
  await admin.query(
    `INSERT INTO pg_catalog.pg_db_role_setting (setdatabase, setrole, setconfig)
     SELECT trial.oid, setting.setrole, setting.setconfig
     FROM pg_catalog.pg_db_role_setting AS setting
     JOIN pg_catalog.pg_database AS template ON template.oid = setting.setdatabase
     CROSS JOIN pg_catalog.pg_database AS trial
     WHERE template.datname = ${quoteLiteral(POSTGRES_TEMPLATE_DATABASE)} AND trial.datname = ${quoteLiteral(database)}`,
  );
}

async function waitForTemplateSessions(admin: PostgresClient, deadline: number): Promise<PostgresResult["rows"]> {
  // A client can disconnect before its backend finishes dropping temporary tables.
  for (;;) {
    const [sessions] = await admin.query(
      `SELECT pid, application_name FROM pg_catalog.pg_stat_activity
       WHERE datname = ${quoteLiteral(POSTGRES_TEMPLATE_DATABASE)} ORDER BY pid`,
    );
    const remaining = deadline - performance.now();
    if (sessions!.rows.length === 0 || remaining <= 0) return sessions!.rows;
    await Bun.sleep(Math.min(TEMPLATE_POLL_MS, remaining));
  }
}

function describeTemplateSessions(sessions: PostgresResult["rows"]): string {
  if (sessions.length === 0) return "";
  const details = sessions.map(([pid, application]) => `PID ${pid} (application_name=${JSON.stringify(application)})`);
  return ` Remaining sessions: ${details.join(", ")}.`;
}

async function runCommand(
  cmd: string[],
  env: Record<string, string>,
  trackSetup: (active: SetupCommand | undefined) => void,
  cwd?: string,
): Promise<string> {
  const child = Bun.spawn({
    cmd,
    env,
    cwd,
    stdin: "ignore",
    stdout: "pipe",
    stderr: "pipe",
    detached: true,
  });
  const name = path.basename(cmd[0]!);
  const output = Promise.all([
    child.exited,
    new Response(child.stdout).text(),
    new Response(child.stderr).text(),
  ]);
  let stopping: Promise<never> | undefined;
  let notifyInterrupted!: (done: Promise<never>) => void;
  const interrupted = new Promise<never>((resolve) => {
    notifyInterrupted = resolve;
  });
  const interrupt = (reason: string): void => {
    if (stopping !== undefined) return;
    stopping = stopSetupGroup(child.pid).then((signal) => {
      throw new Error("PostgreSQL server: " + name + " " + reason + " (" + signal + ")");
    });
    notifyInterrupted(stopping);
  };
  trackSetup({ pgid: child.pid, interrupt });
  const timer = setTimeout(() => interrupt("timed out after " + START_TIMEOUT_MS + " ms"), START_TIMEOUT_MS);
  try {
    const [code, stdout, stderr] = await Promise.race([output, interrupted]);
    if (stopping !== undefined) await stopping;
    if (code !== 0) {
      const status = child.signalCode ?? code;
      throw new Error("PostgreSQL server: " + name + " exited with " + status + "\n" + (stdout + stderr).trim());
    }
    return stdout;
  } finally {
    clearTimeout(timer);
    try {
      await child.exited;
    } finally {
      trackSetup(undefined);
    }
  }
}

async function stopSetupGroup(pgid: number): Promise<"SIGINT" | "SIGKILL"> {
  // Real initdb must have time to release its shared memory and clean up its files.
  signalSetupGroup(pgid, "SIGINT");
  const deadline = performance.now() + SETUP_STOP_GRACE_MS;
  while (signalSetupGroup(pgid, 0)) {
    if (performance.now() >= deadline) {
      signalSetupGroup(pgid, "SIGKILL");
      return "SIGKILL";
    }
    await Bun.sleep(20);
  }
  return "SIGINT";
}

export function signalSetupGroup(
  pgid: number,
  signal: NodeJS.Signals | 0,
  kill: (pid: number, signal: NodeJS.Signals | 0) => boolean = (pid, sent) => process.kill(pid, sent),
): boolean {
  try {
    return kill(-pgid, signal);
  } catch (error) {
    // macOS answers EPERM, not ESRCH, for a group that holds only zombies.
    const { code } = error as NodeJS.ErrnoException;
    if (code !== "ESRCH" && code !== "EPERM") throw error;
    return false;
  }
}

function isExecutable(file: string): boolean {
  try {
    if (!statSync(file).isFile()) return false;
    accessSync(file, constants.X_OK);
    return true;
  } catch {
    return false;
  }
}

function childEnv(): Record<string, string> {
  const env: Record<string, string> = {};
  for (const [key, value] of Object.entries(process.env)) {
    if (value === undefined) continue;
    if (/^(LD_|DYLD_|TEAR_|PG)/.test(key) && key !== "LD_LIBRARY_PATH") continue;
    env[key] = value;
  }
  env["LC_ALL"] = "C";
  return env;
}

function ensurePrivateRoot(root: string): void {
  let stats;
  try {
    stats = lstatSync(root);
  } catch (error) {
    if ((error as NodeJS.ErrnoException).code !== "ENOENT") throw error;
    mkdirSync(root, { recursive: true, mode: 0o700 });
    stats = lstatSync(root);
  }
  if (stats.isSymbolicLink()) throw new Error("PostgreSQL server: private root is a symbolic link: " + root);
  if (!stats.isDirectory()) throw new Error("PostgreSQL server: private root is not a directory: " + root);
  if (typeof process.getuid === "function" && stats.uid !== process.getuid()) {
    throw new Error("PostgreSQL server: private root is owned by another user: " + root);
  }
  if ((stats.mode & 0o7777) !== 0o700) chmodSync(root, 0o700);
}

/** Ready means that a client completes the startup handshake on the socket. */
async function waitReady(postmaster: Postmaster, socketPath: string, log: string): Promise<void> {
  const deadline = raw.performanceNow() + START_TIMEOUT_MS;
  let refusal = "";
  while (postmaster.running && raw.performanceNow() < deadline) {
    try {
      const signal = raw.abortSignalTimeout(Math.max(1, Math.ceil(deadline - raw.performanceNow())));
      const client = await connectPostgres({ socketPath, user: ADMIN_USER, database: "postgres", signal });
      await client.close();
      return;
    } catch (error) {
      // No socket yet, or the server is still starting.
      refusal = (error as Error).message;
    }
    await new Promise<void>((resolve) => raw.setTimeout(resolve, 20));
  }
  const reason = postmaster.running ? "did not become ready" : "exited during startup";
  const output = readFileSync(log, "utf8").slice(-4000);
  throw new Error("PostgreSQL server: postgres " + reason + " (" + refusal + ")\n" + output);
}

async function shutdown(server: RunningServer): Promise<void> {
  try {
    await server.postmaster.stop();
  } finally {
    server.unregisterHostRun();
  }
}

const HOST_SIGNALS = ["SIGINT", "SIGTERM", "SIGHUP"] as const;

const hostRuns = new Set<{ readonly stop: () => Promise<void>; readonly exit: () => void }>();
let handlingHostSignal = false;
let signalRepeated = false;

function watchHost(stop: () => Promise<void>, exit: () => void): () => void {
  if (hostRuns.size === 0 && !handlingHostSignal) {
    process.on("exit", onHostExit);
    for (const signal of HOST_SIGNALS) process.prependListener(signal, onHostSignal);
  }
  const run = { stop, exit };
  hostRuns.add(run);
  return () => {
    hostRuns.delete(run);
    if (hostRuns.size === 0 && !handlingHostSignal) removeHostHandlers();
  };
}

function onHostExit(): void {
  for (const run of hostRuns) run.exit();
}

async function onHostSignal(signal: NodeJS.Signals): Promise<void> {
  if (handlingHostSignal) {
    signalRepeated = true;
    return;
  }
  handlingHostSignal = true;
  signalRepeated = false;
  const handledByHost = process.listenerCount(signal) > 1;
  // New servers can register while another server is still starting or stopping.
  while (hostRuns.size > 0) {
    await Promise.allSettled(Array.from(hostRuns, (run) => run.stop()));
  }
  removeHostHandlers();
  handlingHostSignal = false;
  // A once listener can finish and re-send the signal while our drain is still in progress.
  if ((!handledByHost || signalRepeated) && process.listenerCount(signal) === 0) raw.kill(raw.pid, signal);
}

function removeHostHandlers(): void {
  process.off("exit", onHostExit);
  for (const signal of HOST_SIGNALS) process.off(signal, onHostSignal);
}

function stopOnExit(postmaster: Postmaster | undefined, directory: string | undefined, setupPgid: number | undefined): void {
  try {
    if (setupPgid !== undefined) {
      signalSetupGroup(setupPgid, "SIGINT");
      // Initdb can still be using the directory. Leave it for the stale-run sweep.
    } else if (postmaster !== undefined) {
      postmaster.stopOnExit();
    } else if (directory !== undefined) {
      rmSync(directory, { recursive: true, force: true });
    }
  } catch {
    // The pipe will close even when the exit event cannot notify the guard.
  }
}
