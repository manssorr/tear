/**
 * The public PostgreSQL host: one owned server per host, a gated and an ungated (admin) listener
 * whose ports stay put for the life of the host, and a reset database and fresh gates per trial.
 *
 * `postgresServer()` is lazy: the first `trial()` starts the server and runs the setup callback once
 * against the template database. Every later `trial()` closes the previous one, resets the app's
 * database to the template and makes new gates. The app connects to `trial.url`; seeding and
 * observation use `trial.adminUrl` or `trial.query`, which are never a choice point.
 */
import { randomBytes } from "node:crypto";
import { declareExtraProcesses } from "../../processes.ts";
import { raw } from "../../system/raw.ts";
import { DbGates, DEFAULT_DEADLOCK_GRACE_MS, defaultIoDeadlineMs, type DbGatesOptions } from "../gates.ts";
import { connectPostgres, type PostgresClient, type PostgresResult } from "./client.ts";
import { scopedLockProbe, type ScopedLockProbe } from "./probe.ts";
import { PostgresProxyListener } from "./proxy.ts";
import { postgresDialect } from "./sql.ts";
import {
  checkPostgresArgs,
  POSTGRES_DEADLOCK_TIMEOUT_MS,
  POSTGRES_TEMPLATE_DATABASE,
  PostgresServer,
  type PostgresServerTarget,
} from "./server.ts";

/** What the setup callback is given: an ungated way into the template database. */
export interface PostgresTrialTarget {
  /** An ungated URL to the template database, for the app's migrations. Close what you open. */
  readonly url: string;
  /** The directory of the server's Unix socket, and the port number that names the socket. */
  readonly socketDir: string;
  readonly port: number;
  /** The app role: it owns the template and is not a superuser. */
  readonly user: string;
  readonly database: string;
}

export interface PostgresHostOptions {
  /** Builds the template database once per host (the app's migrations and seed data). */
  readonly setup?: (target: PostgresTrialTarget) => Promise<void>;
  /** The database each trial gets (default `app`). */
  readonly database?: string;
  /** The role the app logs in as (default `app`). */
  readonly user?: string;
  /**
   * Gate options shared by every trial (a trial may add its own). Here `quietWindowMs` defaults to
   * 50 and `lockSettleMs` to 100. `lockSettleMs` must be at least 60, and `deadlockGraceMs` more
   * than the server's `deadlock_timeout` of 20 ms.
   */
  readonly gates?: DbGatesOptions;
  /** Path to `postgres`, with `initdb` beside it. Defaults to `TEAR_POSTGRES`. */
  readonly binary?: string;
  /**
   * Extra `-c name=value` settings for the server. A watched timeout, `deadlock_timeout`, and the
   * settings for the network, socket, shared memory or configuration files are refused.
   */
  readonly postgresArgs?: readonly string[];
}

export interface PostgresTrialOptions {
  readonly gates?: DbGatesOptions;
}

/** One trial's app-facing endpoints and scheduler. */
export interface PostgresTrial {
  /** What the app connects to: the gated listener. */
  readonly url: string;
  /** The same database as the superuser, through the ungated listener (seeding, observation). */
  readonly adminUrl: string;
  /** The scheduler to return from the host's `scheduler`. */
  readonly gates: DbGates;
  /**
   * An ungated query against the trial database. With several statements, the last result. It
   * rejects after `close()`, after `abort()` and after a later trial replaced this one.
   */
  query(sql: string): Promise<PostgresResult>;
  /** Closes the trial's connections and tears the gates down. */
  close(): Promise<void>;
  /** Ends the trial connections and probe without waiting for parked statements. Idempotent. */
  abort(): Promise<void>;
}

const DEFAULT_DATABASE = "app";
const DEFAULT_USER = "app";
/** `quietWindowMs` for a wire proxy: see the option in `DbGatesOptions`. */
const DEFAULT_QUIET_WINDOW_MS = 50;
/**
 * `lockSettleMs` for PostgreSQL: see the option in `DbGatesOptions`. Ring 3: the server looks for a
 * deadlock on a wall-clock timer, `deadlock_timeout` after a statement starts to wait. A release
 * that waits much longer than that lets each earlier waiter finish its check first, so the
 * statement that closes a cycle is the victim on each run. A lone waiter is also not timed out for
 * that long, so that the statement that closes its cycle can still arrive.
 */
const DEFAULT_LOCK_SETTLE_MS = 100;
/** Three times `deadlock_timeout` leaves room for a late check; 30 ms is the least that passed. */
const MIN_LOCK_SETTLE_MS = Math.max(3 * POSTGRES_DEADLOCK_TIMEOUT_MS, 30);

/** The gate options of a trial: the PostgreSQL defaults under the user's, checked. */
function postgresGatesOptions(options: DbGatesOptions): DbGatesOptions {
  const lockSettleMs = options.lockSettleMs ?? DEFAULT_LOCK_SETTLE_MS;
  if (!Number.isFinite(lockSettleMs) || lockSettleMs < MIN_LOCK_SETTLE_MS) {
    throw new Error(
      `tear: gates.lockSettleMs must be a finite number of at least ${MIN_LOCK_SETTLE_MS} ms for ` +
        `deadlock_timeout = ${POSTGRES_DEADLOCK_TIMEOUT_MS} ms, not ${lockSettleMs}`,
    );
  }
  const grace = options.deadlockGraceMs ?? DEFAULT_DEADLOCK_GRACE_MS;
  // The server must break a deadlock before the gates may treat the wait as stuck.
  if (!(grace > POSTGRES_DEADLOCK_TIMEOUT_MS)) {
    throw new Error(
      `tear: gates.deadlockGraceMs must be more than deadlock_timeout (${POSTGRES_DEADLOCK_TIMEOUT_MS} ms), not ${grace}`,
    );
  }
  return {
    ...options,
    lockSettleMs,
    quietWindowMs: options.quietWindowMs ?? DEFAULT_QUIET_WINDOW_MS,
    // The shared default is a wait for MySQL's victim weights. PostgreSQL has no such weights.
    weightSettleMs: options.weightSettleMs ?? 0,
    dialect: postgresDialect,
  };
}

interface Running {
  readonly server: PostgresServer;
  readonly target: PostgresServerTarget;
  /** The setup callback's way into the template. It refuses connections after setup. */
  readonly template: PostgresProxyListener;
  readonly gated: PostgresProxyListener;
  readonly admin: PostgresProxyListener;
  readonly url: string;
  readonly adminUrl: string;
}

/** Makes a lazy PostgreSQL proxy host; sugar for `new PostgresHost(options)`. */
export function postgresServer(options: PostgresHostOptions = {}): PostgresHost {
  return new PostgresHost(options);
}

export class PostgresHost {
  private readonly options: PostgresHostOptions;
  private readonly database: string;
  private readonly user: string;
  /** The password the app must send to the listeners, one per host. Its characters are URL-safe. */
  private readonly secret = randomBytes(24).toString("base64url");
  private starting: Promise<Running> | undefined;
  private current: PostgresTrialSession | undefined;
  /** The end of the queue of `trial` calls, so that one trial opens at a time. */
  private lastTrial: Promise<unknown> = Promise.resolve();
  /** The number of the trial that owns the listeners. */
  private generation = 0;

  constructor(options: PostgresHostOptions = {}) {
    checkPostgresArgs(options.postgresArgs ?? []);
    postgresGatesOptions(options.gates ?? {});
    this.options = options;
    this.database = options.database ?? DEFAULT_DATABASE;
    this.user = options.user ?? DEFAULT_USER;
    // The owned postmaster and its guard.
    declareExtraProcesses(2);
  }

  /** Opens a trial: closes a previous one, resets the database and makes new gates. */
  trial(options: PostgresTrialOptions = {}): Promise<PostgresTrial> {
    // Closing the previous trial and recording the new one must be one step for each caller.
    const opened = this.lastTrial.then(() => this.openTrial(options));
    this.lastTrial = opened.catch(() => {});
    return opened;
  }

  private async openTrial(options: PostgresTrialOptions): Promise<PostgresTrial> {
    // Before anything else: bad options must not close the previous trial.
    const gatesOptions = postgresGatesOptions({ ...this.options.gates, ...options.gates });
    const running = await this.start();
    // A close can report a timeout. The next trial may proceed only after the old backends exit.
    await this.current?.close().catch(() => {});
    await running.server.retryRetiredBackends();
    await running.server.resetDatabase(this.database, this.user);
    // The reset saw no session on the template. Setup is over, so none can come after this.
    await running.template.endTrial();

    const gates = new DbGates(gatesOptions);
    const deadlineMs = gatesOptions.ioDeadlineMs ?? defaultIoDeadlineMs(process.env);
    const probe = scopedLockProbe({
      socketPath: running.target.socketPath,
      user: running.target.user,
      ioDeadlineMs: deadlineMs,
      onOutcomeUnknown: (serverId) => running.gated.retire(serverId),
    });
    running.gated.beginTrial({ gates, probe });
    running.admin.beginTrial();

    const generation = ++this.generation;
    const trial = new PostgresTrialSession({
      url: running.url,
      adminUrl: running.adminUrl,
      gates,
      probe,
      connectDeadlineMs: deadlineMs,
      retireBackends: (pids) => running.server.retireBackends(pids),
      replaced: () => generation !== this.generation,
      connect: (signal) =>
        connectPostgres({
          socketPath: running.target.socketPath,
          user: running.target.user,
          database: this.database,
          signal,
        }),
      disconnect: async () => {
        // The listeners of a replaced trial belong to the trial that replaced it.
        if (generation !== this.generation) return;
        await Promise.all([running.gated.endTrial(), running.admin.endTrial()]);
      },
    });
    this.current = trial;
    return trial;
  }

  /** Closes the trial and the listeners, ends the server and removes its directory. Idempotent. */
  async close(): Promise<void> {
    const starting = this.starting;
    // A start that failed has cleaned up after itself, and its caller has the error.
    const running = await starting?.catch(() => undefined);
    if (running === undefined) return;
    try {
      // A trial close that does not end must not keep the server alive.
      await within(this.current?.close(), this.options.gates?.ioDeadlineMs ?? defaultIoDeadlineMs(process.env));
    } finally {
      if (this.starting === starting) this.starting = undefined;
      try {
        await Promise.all([running.template.close(), running.gated.close(), running.admin.close()]);
      } finally {
        await running.server.stop();
      }
    }
  }

  private start(): Promise<Running> {
    return (this.starting ??= this.launch().catch((error: unknown) => {
      this.starting = undefined;
      throw error;
    }));
  }

  private async launch(): Promise<Running> {
    const server = new PostgresServer({ binary: this.options.binary, postgresArgs: this.options.postgresArgs });
    const listeners: PostgresProxyListener[] = [];
    try {
      const target = await server.start();
      await server.createAppRole(this.user);
      await server.createTemplate(this.user);

      const listen = async (database: string, role: string) => {
        const listener = new PostgresProxyListener({
          socketPath: target.socketPath,
          user: role,
          database,
          password: this.secret,
          retireBackends: (pids) => server.retireBackends(pids),
        });
        listeners.push(listener);
        const port = await listener.listen();
        const url =
          "postgresql://" + encodeURIComponent(role) + ":" + this.secret + "@127.0.0.1:" + port + "/" +
          encodeURIComponent(database) + "?sslmode=disable";
        return { listener, url };
      };
      const template = await listen(POSTGRES_TEMPLATE_DATABASE, this.user);
      const gated = await listen(this.database, this.user);
      const admin = await listen(this.database, target.user);
      // No trial is open yet.
      await Promise.all([gated.listener.endTrial(), admin.listener.endTrial()]);

      await this.options.setup?.({
        url: template.url,
        socketDir: target.socketDir,
        port: target.port,
        user: this.user,
        database: POSTGRES_TEMPLATE_DATABASE,
      });
      return {
        server,
        target,
        template: template.listener,
        gated: gated.listener,
        admin: admin.listener,
        url: gated.url,
        adminUrl: admin.url,
      };
    } catch (error) {
      try {
        await Promise.all(listeners.map((listener) => listener.close()));
      } finally {
        await server.stop();
      }
      throw error;
    }
  }
}

/** Waits for `work`, but no longer than `ms` real milliseconds. */
async function within(work: Promise<void> | undefined, ms: number): Promise<void> {
  if (work === undefined) return;
  let timer: ReturnType<typeof raw.setTimeout> | undefined;
  try {
    // Ring 3: this bounds the host's own teardown, outside the trial schedule.
    await Promise.race([work, new Promise<void>((resolve) => (timer = raw.setTimeout(resolve, ms)))]);
  } finally {
    raw.clearTimeout(timer);
  }
}

class PostgresTrialSession implements PostgresTrial {
  readonly url: string;
  readonly adminUrl: string;
  readonly gates: DbGates;
  private readonly probe: ScopedLockProbe;
  private readonly connect: (signal: AbortSignal) => Promise<PostgresClient>;
  private readonly connectDeadlineMs: number;
  private readonly disconnect: () => Promise<void>;
  private readonly retireBackends: (pids: readonly number[]) => Promise<void>;
  private readonly replaced: () => boolean;
  private readonly unregisterAbort: () => void;
  /** The connection of `query`, and what destroys it while it is still opening. */
  private session: Promise<PostgresClient> | undefined;
  private opening: AbortController | undefined;
  private aborting: Promise<void> | undefined;
  private closing: Promise<void> | undefined;

  constructor(options: {
    readonly url: string;
    readonly adminUrl: string;
    readonly gates: DbGates;
    readonly probe: ScopedLockProbe;
    readonly connect: (signal: AbortSignal) => Promise<PostgresClient>;
    readonly connectDeadlineMs: number;
    readonly disconnect: () => Promise<void>;
    readonly retireBackends: (pids: readonly number[]) => Promise<void>;
    readonly replaced: () => boolean;
  }) {
    this.url = options.url;
    this.adminUrl = options.adminUrl;
    this.gates = options.gates;
    this.probe = options.probe;
    this.connect = options.connect;
    this.connectDeadlineMs = options.connectDeadlineMs;
    this.disconnect = options.disconnect;
    this.retireBackends = options.retireBackends;
    this.replaced = options.replaced;
    this.unregisterAbort = this.gates.onAbort(() => void this.abort().catch(() => {}));
  }

  async query(sql: string): Promise<PostgresResult> {
    this.refuseIfEnded();
    this.session ??= this.open().catch((error: unknown) => {
      this.session = undefined;
      throw error;
    });
    try {
      const client = await this.session;
      this.refuseIfEnded();
      const results = await client.query(sql);
      return results.at(-1) ?? { columns: [], rows: [], command: "" };
    } catch (error) {
      // An end of the trial closes the connection under a call. Say that, not what the socket saw.
      this.refuseIfEnded(error);
      throw error;
    }
  }

  abort(): Promise<void> {
    // One time only: the listeners then belong to the next trial.
    // Dropping each connection removes its parked units. Leave the gates available to settle
    // until close() tears them down.
    if (this.aborting !== undefined) return this.aborting;
    const ending = this.drop();
    this.aborting = ending.catch(() => {});
    return ending;
  }

  close(): Promise<void> {
    if (this.closing !== undefined) return this.closing;
    const ending = this.finish();
    this.closing = ending.catch(() => {});
    return ending;
  }

  private refuseIfEnded(cause?: unknown): void {
    if (this.aborting === undefined && !this.replaced()) return;
    throw new Error("tear: this PostgreSQL trial was closed, aborted or replaced; query the current trial", { cause });
  }

  private async open(): Promise<PostgresClient> {
    const opening = (this.opening = new AbortController());
    let late = false;
    // Ring 3: this bounds the host's own connection to a server that does not answer.
    const deadline = raw.setTimeout(() => {
      late = true;
      opening.abort();
    }, this.connectDeadlineMs);
    try {
      return await this.connect(opening.signal);
    } catch (error) {
      if (!late) throw error;
      const message = "tear: the trial's query connection did not open in " + this.connectDeadlineMs + " ms";
      throw new Error(message, { cause: error });
    } finally {
      raw.clearTimeout(deadline);
    }
  }

  private async drop(): Promise<void> {
    // Destroys a socket whose handshake has not ended, so that nothing here waits for the server.
    this.opening?.abort();
    const session = this.session?.then(
      async (client) => {
        client.destroy();
        if (client.backendPid !== undefined) await this.retireBackends([client.backendPid]);
      },
      () => {},
    );
    const disconnected = this.disconnect();
    // With no more units on these connections, a stalled cancel reply must not hold the trial open.
    this.probe.stopInterrupts();
    const results = await Promise.allSettled([disconnected, session]);
    this.probe.close();
    const failed = results.find((result) => result.status === "rejected");
    if (failed !== undefined) throw failed.reason;
  }

  private async finish(): Promise<void> {
    this.unregisterAbort();
    try {
      await this.abort();
    } finally {
      this.gates.teardown();
    }
  }
}
