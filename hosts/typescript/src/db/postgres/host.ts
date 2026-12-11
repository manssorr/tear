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
import { DbGates, defaultIoDeadlineMs, type DbGatesOptions } from "../gates.ts";
import { connectPostgres, type PostgresClient, type PostgresResult } from "./client.ts";
import { scopedLockProbe, type ScopedLockProbe } from "./probe.ts";
import { PostgresProxyListener } from "./proxy.ts";
import { checkPostgresArgs, POSTGRES_TEMPLATE_DATABASE, PostgresServer, type PostgresServerTarget } from "./server.ts";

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
  /** Gate options shared by every trial (a trial may add its own). */
  readonly gates?: DbGatesOptions;
  /** Path to `postgres`, with `initdb` beside it. Defaults to `TEAR_POSTGRES`. */
  readonly binary?: string;
  /**
   * Extra `-c name=value` settings for the server. A watched timeout, `deadlock_timeout`, and the
   * settings for the network, the socket or the configuration files are refused.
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
  /** An ungated query against the trial database. With several statements, the last result. */
  query(sql: string): Promise<PostgresResult>;
  /** Closes the trial's connections and tears the gates down. */
  close(): Promise<void>;
  /** Closes the trial's connections and leaves the gates up. Idempotent. */
  abort(): Promise<void>;
}

const DEFAULT_DATABASE = "app";
const DEFAULT_USER = "app";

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

  constructor(options: PostgresHostOptions = {}) {
    checkPostgresArgs(options.postgresArgs ?? []);
    this.options = options;
    this.database = options.database ?? DEFAULT_DATABASE;
    this.user = options.user ?? DEFAULT_USER;
    // The owned postgres: tear counts each test this process serves as two processes.
    declareExtraProcesses(1);
  }

  /** Opens a trial: closes a previous one, resets the database and makes new gates. */
  async trial(options: PostgresTrialOptions = {}): Promise<PostgresTrial> {
    const running = await this.start();
    await this.current?.close();
    await running.server.resetDatabase(this.database, this.user);
    // The reset saw no session on the template. Setup is over, so none can come after this.
    await running.template.endTrial();

    const gatesOptions = { ...this.options.gates, ...options.gates };
    const gates = new DbGates(gatesOptions);
    const probe = scopedLockProbe({
      socketPath: running.target.socketPath,
      user: running.target.user,
      cancelDeadlineMs: gatesOptions.ioDeadlineMs ?? defaultIoDeadlineMs(process.env),
      onOutcomeUnknown: (serverId) => running.gated.retire(serverId),
    });
    running.gated.beginTrial({ probe });
    running.admin.beginTrial();

    const trial = new PostgresTrialSession({
      url: running.url,
      adminUrl: running.adminUrl,
      gates,
      probe,
      connect: () =>
        connectPostgres({
          socketPath: running.target.socketPath,
          user: running.target.user,
          database: this.database,
        }),
      disconnect: async () => {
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
    await this.current?.close();
    if (this.starting === starting) this.starting = undefined;
    await Promise.all([running.template.close(), running.gated.close(), running.admin.close()]);
    await running.server.stop();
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
      await Promise.all(listeners.map((listener) => listener.close()));
      await server.stop();
      throw error;
    }
  }
}

class PostgresTrialSession implements PostgresTrial {
  readonly url: string;
  readonly adminUrl: string;
  readonly gates: DbGates;
  private readonly probe: ScopedLockProbe;
  private readonly connect: () => Promise<PostgresClient>;
  private readonly disconnect: () => Promise<void>;
  private readonly unregisterAbort: () => void;
  private session: Promise<PostgresClient> | undefined;
  private aborting: Promise<void> | undefined;
  private closing: Promise<void> | undefined;

  constructor(options: {
    readonly url: string;
    readonly adminUrl: string;
    readonly gates: DbGates;
    readonly probe: ScopedLockProbe;
    readonly connect: () => Promise<PostgresClient>;
    readonly disconnect: () => Promise<void>;
  }) {
    this.url = options.url;
    this.adminUrl = options.adminUrl;
    this.gates = options.gates;
    this.probe = options.probe;
    this.connect = options.connect;
    this.disconnect = options.disconnect;
    this.unregisterAbort = this.gates.onAbort(() => void this.abort());
  }

  async query(sql: string): Promise<PostgresResult> {
    if (this.closing !== undefined) throw new Error("PostgresTrial: the trial is closed");
    this.session ??= this.connect().catch((error: unknown) => {
      this.session = undefined;
      throw error;
    });
    const results = await (await this.session).query(sql);
    return results.at(-1) ?? { columns: [], rows: [], command: "" };
  }

  abort(): Promise<void> {
    // One time only: the listeners then belong to the next trial.
    return (this.aborting ??= this.disconnect());
  }

  close(): Promise<void> {
    return (this.closing ??= this.finish());
  }

  private async finish(): Promise<void> {
    this.unregisterAbort();
    await this.abort();
    this.gates.teardown();
    this.probe.close();
    const session = await this.session?.catch(() => undefined);
    await session?.close();
  }
}
