import { afterAll, beforeAll, describe, expect, test } from "bun:test";
import { existsSync, readFileSync } from "node:fs";
import path from "node:path";
import { Client } from "pg";
import {
  postgresServer,
  type PostgresHost,
  type PostgresTrial,
  type PostgresTrialTarget,
} from "../../src/db/index.ts";
import { extraProcesses } from "../../src/processes.ts";

const POSTGRES = process.env["TEAR_POSTGRES"];
const describePostgres = POSTGRES ? describe : describe.skip;

let setups = 0;

/** The app's schema, built once by the host's setup callback and copied into every trial. */
async function migrate({ url, socketDir, port, user, database }: PostgresTrialTarget): Promise<void> {
  setups++;
  await withClient(url, (client) => client.query("CREATE TABLE items (id serial PRIMARY KEY, name text NOT NULL)"));
  // The socket fields of the target reach the same database.
  const client = new Client({ host: socketDir, port, user, database });
  await client.connect();
  try {
    await client.query("INSERT INTO items (name) VALUES ('seed')");
  } finally {
    await client.end();
  }
}

async function connect(url: string): Promise<Client> {
  const client = new Client({ connectionString: url, connectionTimeoutMillis: 5_000 });
  // A trial that ends closes the connection under the client. The next query reports it.
  client.on("error", () => {});
  await client.connect();
  return client;
}

async function withClient<T>(url: string, run: (client: Client) => Promise<T>): Promise<T> {
  const client = await connect(url);
  try {
    return await run(client);
  } finally {
    await client.end().catch(() => {});
  }
}

/** The postmaster's process id and run directory, as the server itself names them. */
async function serverProcess(query: (sql: string) => Promise<string>): Promise<{ pid: number; directory: string }> {
  const datadir = await query("SHOW data_directory");
  const [pid] = readFileSync(path.join(datadir, "postmaster.pid"), "utf8").split("\n");
  return { pid: Number(pid), directory: path.dirname(datadir) };
}

async function trialProcess(trial: PostgresTrial): Promise<{ pid: number; directory: string }> {
  return serverProcess(async (sql) => (await trial.query(sql)).rows[0]![0]!);
}

describePostgres("the PostgreSQL proxy host (requires TEAR_POSTGRES)", () => {
  let host: PostgresHost;

  beforeAll(async () => {
    host = postgresServer({ setup: migrate });
    // Starts the owned server and runs setup once for the whole group.
    await (await host.trial()).close();
  }, 60_000);

  afterAll(async () => {
    await host?.close();
  }, 30_000);

  // Catches: each trial runs setup again, or the trial database is not a copy of the template
  test("runs setup once for three trials, and a pg client reads its table", async () => {
    for (let n = 0; n < 3; n++) {
      const trial = await host.trial();
      await withClient(trial.url, async (client) => {
        expect((await client.query("SELECT name FROM items")).rows).toEqual([{ name: "seed" }]);
      });
    }
    expect(setups).toBe(1);
  });

  // Catches: trial starts on the previous trial's data
  test("gives each trial the same rows and the same sequence values", async () => {
    const insert = async () => {
      const trial = await host.trial();
      return withClient(trial.url, async (client) => {
        const inserted = await client.query("INSERT INTO items (name) VALUES ('new') RETURNING id");
        const all = await client.query("SELECT name FROM items ORDER BY id");
        return { id: inserted.rows[0].id, names: all.rows.map((row) => row.name) };
      });
    };
    const first = await insert();
    expect(first).toEqual({ id: 2, names: ["seed", "new"] });
    expect(await insert()).toEqual(first);
  });

  // Catches: trial.query reads another database, or loses the row
  test("answers trial.query with text rows from the trial database", async () => {
    const trial = await host.trial();
    expect(await trial.query("SELECT 1 AS a")).toEqual({ columns: ["a"], rows: [["1"]], command: "SELECT 1" });
    expect((await trial.query("SELECT current_database(); SELECT name FROM items")).rows).toEqual([["seed"]]);
    await trial.close();
    await expect(trial.query("SELECT 1")).rejects.toThrow("closed");
  });

  // Catches: the app runs as a superuser, or the admin URL does not
  test("gives the app role on url and tear_admin on adminUrl", async () => {
    const trial = await host.trial();
    const role = "SELECT current_user AS role, rolsuper FROM pg_roles WHERE rolname = current_user";
    await withClient(trial.url, async (client) => {
      expect((await client.query(role)).rows).toEqual([{ role: "app", rolsuper: false }]);
    });
    await withClient(trial.adminUrl, async (client) => {
      expect((await client.query(role)).rows).toEqual([{ role: "tear_admin", rolsuper: true }]);
    });
  });

  // Catches: the gated listener lets the app reach a database that no reset covers
  test("refuses another database on the trial URL with 3D000", async () => {
    const trial = await host.trial();
    const url = new URL(trial.url);
    url.pathname = "/postgres";
    await expect(connect(url.href)).rejects.toMatchObject({ code: "3D000" });
  });

  // Catches: a client of the last trial works on in the next trial
  test("closes the first trial's connections at the second trial", async () => {
    const first = await host.trial();
    const old = await connect(first.url);
    try {
      await old.query("SELECT 1");
      const second = await host.trial();
      await expect(old.query("SELECT 1")).rejects.toThrow();
      // The reset alone drops the old connections. The first trial itself must be closed too.
      await expect(first.query("SELECT 1")).rejects.toThrow("closed");
      await withClient(second.url, async (client) => {
        expect((await client.query("SELECT 1 AS a")).rows).toEqual([{ a: 1 }]);
      });
      // An old trial that ends late must not close the connections of the new one.
      const current = await connect(second.url);
      try {
        await first.abort();
        await first.close();
        expect((await current.query("SELECT 1 AS a")).rows).toEqual([{ a: 1 }]);
      } finally {
        await current.end().catch(() => {});
      }
    } finally {
      await old.end().catch(() => {});
    }
  });

  // Catches: close or abort leaves the app's connections open, or lets new ones in
  for (const end of ["close", "abort", "gates.abort"] as const) {
    test(`ends the trial's connections at ${end} and refuses new ones`, async () => {
      const trial = await host.trial();
      const app = await connect(trial.url);
      const admin = await connect(trial.adminUrl);
      try {
        await app.query("SELECT 1");
        await admin.query("SELECT 1");
        if (end === "close") await trial.close();
        else if (end === "abort") await trial.abort();
        else trial.gates.abort();
        await expect(app.query("SELECT 1")).rejects.toThrow();
        await expect(admin.query("SELECT 1")).rejects.toThrow();
        await expect(connect(trial.url)).rejects.toThrow();
        await expect(connect(trial.adminUrl)).rejects.toThrow();
      } finally {
        await app.end().catch(() => {});
        await admin.end().catch(() => {});
      }
    });
  }

  // Catches: the server has too few connection slots for a trial with many actors
  test("holds 40 app connections in one trial", async () => {
    const trial = await host.trial();
    const clients: Client[] = [];
    try {
      for (let actor = 0; actor < 40; actor++) clients.push(await connect(trial.url));
      expect((await trial.query("SELECT count(*) FROM pg_stat_activity WHERE usename = 'app'")).rows).toEqual([["40"]]);
    } finally {
      await Promise.all(clients.map((client) => client.end().catch(() => {})));
    }
  });
});

describePostgres("the life of a PostgreSQL host (requires TEAR_POSTGRES)", () => {
  const hosts: PostgresHost[] = [];

  function makeHost(options: Parameters<typeof postgresServer>[0] = {}): PostgresHost {
    const host = postgresServer(options);
    hosts.push(host);
    return host;
  }

  afterAll(async () => {
    await Promise.all(hosts.map((host) => host.close()));
  }, 30_000);

  // Catches: a trial with too many actors fails with an error that names no way out
  test("says how to get more connection slots when the server has none left", async () => {
    // Three slots are reserved for superusers, so the app role gets two of these five.
    const host = makeHost({ postgresArgs: ["-c", "max_connections=5"] });
    const trial = await host.trial();
    const clients = [await connect(trial.url), await connect(trial.url)];
    try {
      await expect(connect(trial.url)).rejects.toMatchObject({
        code: "53300",
        message: expect.stringMatching(/^tear: .*max_connections with postgresArgs/),
      });
    } finally {
      await Promise.all(clients.map((client) => client.end()));
      await host.close();
    }
  }, 30_000);

  // Catches: postgresArgs turns on a wall-clock timer or opens a network listener
  test("refuses postgresArgs that tear controls", () => {
    for (const args of [
      ["-c", "lock_timeout=5s"],
      ["-clisten-addresses=*"],
      ["-c", "Deadlock_Timeout=1s"],
      ["-c", "config_file=/tmp/other.conf"],
      ["-c", "dynamic_shared_memory_type=posix"],
      ["-h", "0.0.0.0"],
      ["--lock_timeout=5s"],
      ["-c"],
    ]) {
      expect(() => postgresServer({ postgresArgs: args })).toThrow(/postgresArgs/);
    }
  });

  // Catches: tear omits the owned postmaster or guard from the process budget
  test("counts the postmaster and guard for each host", () => {
    const before = extraProcesses();
    expect(() => postgresServer({ postgresArgs: ["-c", "port=1"] })).toThrow();
    expect(extraProcesses()).toBe(before);
    makeHost();
    expect(extraProcesses()).toBe(before + 2);
  });

  // Catches: the database or user option is ignored
  test("names the trial database and the app role from the options", async () => {
    const host = makeHost({ database: "bank", user: "bank_app" });
    const trial = await host.trial();
    await withClient(trial.url, async (client) => {
      const identity = await client.query("SELECT current_database() AS database, current_user AS role");
      expect(identity.rows).toEqual([{ database: "bank", role: "bank_app" }]);
    });
    await host.close();
  }, 30_000);

  // Catches: the gates of a trial do not get the host's options, or not the trial's own
  test("makes the gates of a trial from the host options and then the trial options", async () => {
    /** The time the gates wait before they report a tracked call that never ends. */
    async function stall({ gates }: PostgresTrial): Promise<number> {
      gates.begin(undefined);
      void gates.track("hung", new Promise<never>(() => {}));
      const start = performance.now();
      expect(await gates.settle()).toMatchObject({ settled: false, reason: "io", pendingIo: ["hung"] });
      return performance.now() - start;
    }
    const host = makeHost({ gates: { ioDeadlineMs: 300 } });
    const fromHost = await stall(await host.trial());
    expect(fromHost).toBeGreaterThanOrEqual(250);
    expect(fromHost).toBeLessThan(2_000);
    expect(await stall(await host.trial({ gates: { ioDeadlineMs: 20 } }))).toBeLessThan(250);
    await host.close();
  }, 30_000);

  /** A host whose server the test can watch and pause: the socket directory is the run directory. */
  async function watchedHost(options: Parameters<typeof postgresServer>[0] = {}) {
    let socketDir = "";
    const host = makeHost({
      ...options,
      setup: async (target) => {
        socketDir = target.socketDir;
      },
    });
    const trial = await host.trial();
    const [line] = readFileSync(path.join(socketDir, "data", "postmaster.pid"), "utf8").split("\n");
    return { host, trial, socketDir, pid: Number(line) };
  }

  /** The backends of the trial database, as the server counts them. */
  async function trialSessions(socketDir: string): Promise<number> {
    const client = new Client({ host: socketDir, port: 5432, user: "tear_admin", database: "postgres" });
    await client.connect();
    try {
      const result = await client.query("SELECT count(*)::int AS n FROM pg_stat_activity WHERE datname = 'app'");
      return result.rows[0].n;
    } finally {
      await client.end();
    }
  }

  async function untilNoTrialSession(socketDir: string): Promise<void> {
    const deadline = performance.now() + 5_000;
    while ((await trialSessions(socketDir)) > 0) {
      if (performance.now() > deadline) throw new Error("a backend of the trial database stayed");
      await Bun.sleep(10);
    }
  }

  /** The value of `work`, or "pending" when it takes longer than `ms`. */
  function soon<T>(work: Promise<T>, ms = 2_000): Promise<T | "pending"> {
    return Promise.race([work, Bun.sleep(ms).then(() => "pending" as const)]);
  }

  const ENDED = /^tear: this PostgreSQL trial was closed, aborted or replaced/;

  // Catches: abort leaves the query connection open, or an ended trial opens one
  test("closes the query connection at abort and close, and opens none after them", async () => {
    const { host, trial: used, socketDir } = await watchedHost();
    await used.query("SELECT 1");
    expect(await trialSessions(socketDir)).toBe(1);
    await used.abort();
    await expect(used.query("SELECT pg_backend_pid()")).rejects.toThrow(ENDED);
    await untilNoTrialSession(socketDir);

    const unused = await host.trial();
    await unused.abort();
    await expect(unused.query("SELECT 42")).rejects.toThrow(ENDED);
    expect(await trialSessions(socketDir)).toBe(0);

    const closed = await host.trial();
    await closed.query("SELECT 1");
    await closed.close();
    await expect(closed.query("SELECT 1")).rejects.toThrow(ENDED);
    await untilNoTrialSession(socketDir);

    const busy = await host.trial();
    const running = busy.query("SELECT pg_sleep(3)").then(
      () => "answered",
      (error: Error) => error.message,
    );
    const deadline = performance.now() + 2_000;
    while ((await trialSessions(socketDir)) === 0 && performance.now() < deadline) await Bun.sleep(10);
    await busy.abort();
    expect(await soon(running, 1_000)).toMatch(ENDED);
    expect(await trialSessions(socketDir)).toBe(0);
    await host.close();
  }, 30_000);

  // Catches: two trial calls at once leave both handles live, so one can close the other's clients
  test("opens one trial at a time, and the replaced handle cannot touch the current one", async () => {
    const host = makeHost();
    const [first, second] = await Promise.all([host.trial(), host.trial()]);
    await expect(first.query("SELECT 1")).rejects.toThrow(ENDED);
    await expect(first.gates.reached("after the next trial")).rejects.toThrow("torn down");
    const client = await connect(second.url);
    try {
      await first.close();
      await first.abort();
      expect((await client.query("SELECT 1 AS a")).rows).toEqual([{ a: 1 }]);
      expect((await second.query("SELECT 1 AS a")).rows).toEqual([["1"]]);
    } finally {
      await client.end().catch(() => {});
      await host.close();
    }
  }, 30_000);

  // Catches: a trial close or a host close waits for a query connection that is still opening
  test("closes at once while the query connection is still opening", async () => {
    const { host, trial, pid } = await watchedHost({ gates: { ioDeadlineMs: 60_000 } });
    let hostClosed: Promise<void> | undefined;
    // The paused postmaster takes the connection into its backlog and never answers the startup.
    process.kill(pid, "SIGSTOP");
    try {
      const query = trial.query("SELECT 42").then(
        () => "answered",
        (error: Error) => error.message,
      );
      await Bun.sleep(50);
      const closing = trial.close();
      hostClosed = host.close();
      expect(await soon(closing.then(() => "closed"))).toBe("closed");
      expect(await soon(query, 100)).toMatch(ENDED);
    } finally {
      process.kill(pid, "SIGCONT");
    }
    await hostClosed;
    expect(() => process.kill(pid, 0)).toThrow();
  }, 30_000);

  // Catches: a query waits for ever for a server that does not answer its startup
  test("gives up on a query connection that does not open within the I/O deadline", async () => {
    const { host, trial, pid } = await watchedHost({ gates: { ioDeadlineMs: 300 } });
    process.kill(pid, "SIGSTOP");
    try {
      const query = trial.query("SELECT 42").then(
        () => "answered",
        (error: Error) => error.message,
      );
      expect(await soon(query)).toBe("tear: the trial's query connection did not open in 300 ms");
    } finally {
      process.kill(pid, "SIGCONT");
    }
    // A failed connection is not kept.
    expect((await trial.query("SELECT 42")).rows).toEqual([["42"]]);
    await host.close();
  }, 30_000);

  // Catches: a trial close that never ends keeps the server alive after the host closed
  test("stops the server when a trial close does not end", async () => {
    const { host, trial, socketDir, pid } = await watchedHost({ gates: { ioDeadlineMs: 200 } });
    const close = trial.close.bind(trial);
    trial.close = () => new Promise<void>(() => {});
    try {
      expect(await soon(host.close().then(() => "closed"), 8_000)).toBe("closed");
      expect(() => process.kill(pid, 0)).toThrow();
      expect(existsSync(socketDir)).toBe(false);
    } finally {
      trial.close = close;
      await host.close();
    }
  }, 30_000);

  // Catches: a trial starts while setup still holds a connection to the template
  test("rejects the trial while a connection to the template is open", async () => {
    let leaked: Client | undefined;
    const host = makeHost({
      setup: async ({ url }) => {
        leaked = await connect(url);
      },
    });
    try {
      await expect(host.trial()).rejects.toThrow("Close all connections to tear_template in setup()");
    } finally {
      await leaked?.end().catch(() => {});
      await host.close();
    }
  }, 30_000);

  // Catches: setup's URL still opens the template after the first trial, so a client can change it
  test("refuses the setup URL after the first trial", async () => {
    let setupUrl = "";
    const host = makeHost({
      setup: async ({ url }) => {
        setupUrl = url;
      },
    });
    await host.trial();
    await expect(connect(setupUrl)).rejects.toThrow();
    await host.close();
  }, 30_000);

  // Catches: a failed setup leaves its server running, or the host never starts again
  test("stops the server when setup fails, and starts a new one at the next trial", async () => {
    const servers: { pid: number; directory: string }[] = [];
    const host = makeHost({
      setup: async ({ socketDir }) => {
        const [pid] = readFileSync(path.join(socketDir, "data", "postmaster.pid"), "utf8").split("\n");
        servers.push({ pid: Number(pid), directory: socketDir });
        if (servers.length === 1) throw new Error("planned setup failure");
      },
    });
    await expect(host.trial()).rejects.toThrow("planned setup failure");
    expect(() => process.kill(servers[0]!.pid, 0)).toThrow();
    expect(existsSync(servers[0]!.directory)).toBe(false);
    await host.trial();
    expect(servers).toHaveLength(2);
    await host.close();
  }, 30_000);

  // Catches: close leaves the server process or its directory behind
  test("ends the server process and removes its directory at close", async () => {
    const host = makeHost();
    const { pid, directory } = await trialProcess(await host.trial());
    expect(() => process.kill(pid, 0)).not.toThrow();
    await Promise.all([host.close(), host.close()]);
    expect(() => process.kill(pid, 0)).toThrow();
    expect(existsSync(directory)).toBe(false);
  }, 30_000);
});
