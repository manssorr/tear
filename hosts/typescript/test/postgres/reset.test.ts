import { afterAll, beforeAll, describe, expect, test } from "bun:test";
import { existsSync, mkdtempSync, rmSync } from "node:fs";
import { connectPostgres, type PostgresClient } from "../../src/db/postgres/client.ts";
import { PostgresServer, type PostgresServerTarget } from "../../src/db/postgres/server.ts";

const POSTGRES = process.env["TEAR_POSTGRES"];
const describePostgres = POSTGRES ? describe : describe.skip;
const APP = "tear_app";
const TEMPLATE = "tear_template";
const TRIAL = "tear_trial";
const TEMPLATE_WAIT_MS = 200;

describePostgres("PostgreSQL trial reset (requires TEAR_POSTGRES)", () => {
  let root: string | undefined;
  let server: PostgresServer;
  let target: PostgresServerTarget;
  /** The server reads this at each reset. A short wait keeps the refusal tests fast. */
  let templateWaitMs: number | undefined = TEMPLATE_WAIT_MS;

  async function withClient<T>(
    database: string,
    run: (client: PostgresClient) => Promise<T>,
    user = APP,
  ): Promise<T> {
    const client = await connectPostgres({ socketPath: target.socketPath, user, database });
    try {
      return await run(client);
    } finally {
      await client.close();
    }
  }

  beforeAll(async () => {
    root = mkdtempSync("/tmp/tear-pg16-");
    server = new PostgresServer({
      root,
      get templateWaitMs() {
        return templateWaitMs;
      },
    });
    target = await server.start();
    console.info(`Owned PostgreSQL PID ${target.pid}, directory ${target.directory}`);
    await server.createAppRole(APP);
    await server.createTemplate(APP);
    await withClient(TEMPLATE, (client) => client.query(`
      CREATE TABLE items (id integer PRIMARY KEY);
      INSERT INTO items VALUES (7);
      CREATE SEQUENCE item_seq START WITH 31;
    `));
  }, 30_000);

  afterAll(async () => {
    try {
      await server?.stop();
      if (target !== undefined) {
        expect(() => process.kill(target.pid, 0)).toThrow();
        expect(existsSync(target.directory)).toBe(false);
      }
    } finally {
      if (root !== undefined) rmSync(root, { recursive: true, force: true });
    }
  });

  // Catches: reset creates an empty database instead of copying the template
  test("copies the template table, seeded row and sequence", async () => {
    await server.resetDatabase(TRIAL, APP);
    await withClient(TRIAL, async (client) => {
      const [items, sequence] = await client.query("SELECT id FROM items; SELECT last_value FROM item_seq");
      expect(items?.rows).toEqual([["7"]]);
      expect(sequence?.rows).toEqual([["31"]]);
    });
  });

  // Catches: reset keeps the previous trial database
  test("removes trial rows and restores the seed rows", async () => {
    await server.resetDatabase(TRIAL, APP);
    await withClient(TRIAL, (client) => client.query("INSERT INTO items VALUES (42)"));
    await server.resetDatabase(TRIAL, APP);
    await withClient(TRIAL, async (client) => {
      const [items] = await client.query("SELECT id FROM items ORDER BY id");
      expect(items?.rows).toEqual([["7"]]);
    });
  });

  // Catches: a reset leaves the trial sequence at the last trial's position
  test("starts the sequence at the same value in three trials", async () => {
    for (let trial = 0; trial < 3; trial++) {
      await server.resetDatabase("sequence_trial", APP);
      await withClient("sequence_trial", async (client) => {
        const [sequence] = await client.query("SELECT nextval('item_seq')");
        expect(sequence?.rows).toEqual([["31"]]);
      });
    }
  });

  // Catches: reset fails while a session is connected
  test("forces a trial session to disconnect before it replaces the trial database", async () => {
    await server.resetDatabase(TRIAL, APP);
    await withClient(TRIAL, async (client) => {
      await client.query("BEGIN; INSERT INTO items VALUES (99)");
      await server.resetDatabase(TRIAL, APP);
      await expect(client.query("SELECT 1")).rejects.toThrow(/PostgresClient: the connection/);
    });
    await withClient(TRIAL, async (client) => {
      const [items] = await client.query("SELECT id FROM items");
      expect(items?.rows).toEqual([["7"]]);
    });
  }, 15_000);

  // Catches: reset refuses while a disconnected setup backend removes its temporary tables
  test("resets after setup closes a session with 300 temporary tables", async () => {
    const ddl = Array.from({ length: 300 }, (_, i) => `CREATE TEMP TABLE setup_${i} (id integer)`).join(";\n");
    // The production budget: under load the backend can need more than the short fixture wait.
    templateWaitMs = undefined;
    try {
      for (let attempt = 0; attempt < 10; attempt++) {
        await withClient(TEMPLATE, (template) => template.query(ddl));
        await server.resetDatabase(TRIAL, APP);
        await withClient(TRIAL, async (client) => {
          const [items] = await client.query("SELECT id FROM items");
          expect(items?.rows).toEqual([["7"]]);
        });
      }
    } finally {
      templateWaitMs = TEMPLATE_WAIT_MS;
    }
  }, 30_000);

  // Catches: reset refuses too soon, omits the leaked session, or destroys the current trial
  test("asks setup to close its template connections and lets the caller retry", async () => {
    await server.resetDatabase(TRIAL, APP);
    await withClient(TRIAL, async (trial) => {
      await withClient(TEMPLATE, async (template) => {
        const [, backend] = await template.query("SET application_name = 'ticket 16 setup'; SELECT pg_backend_pid()");
        const pid = backend!.rows[0]![0];
        const start = performance.now();
        await expect(server.resetDatabase(TRIAL, APP)).rejects.toThrow(
          `Close all connections to tear_template in setup() before you reset the trial database. Remaining sessions: PID ${pid} (application_name="ticket 16 setup").`,
        );
        expect(performance.now() - start).toBeGreaterThanOrEqual(TEMPLATE_WAIT_MS);
        expect((await template.query("SELECT 1"))[0]?.rows).toEqual([["1"]]);
        await trial.query("INSERT INTO items VALUES (42)");
      });
      await server.resetDatabase(TRIAL, APP);
    });
    await withClient(TRIAL, async (client) => {
      const [items] = await client.query("SELECT id FROM items");
      expect(items?.rows).toEqual([["7"]]);
    });
  }, 15_000);

  // Catches: a template session that arrives during reset gets no rebuild instructions
  test("reports that the next reset will rebuild a trial dropped before the template became busy", async () => {
    await server.resetDatabase(TRIAL, APP);
    await withClient("postgres", async (lock) => {
      // A SHARE lock lets the session check read pg_database but makes DROP wait.
      await lock.query("BEGIN; LOCK TABLE pg_catalog.pg_database IN SHARE MODE");
      const reset = server.resetDatabase(TRIAL, APP);
      void reset.catch(() => {});
      try {
        const deadline = performance.now() + 2_000;
        for (;;) {
          const [blocked] = await lock.query(`
            SELECT EXISTS (SELECT 1 FROM pg_catalog.pg_locks
              WHERE relation = 'pg_catalog.pg_database'::regclass AND mode = 'RowExclusiveLock' AND NOT granted)
          `);
          if (blocked!.rows[0]![0] === "t") break;
          if (performance.now() >= deadline) throw new Error("Reset did not reach DROP DATABASE.");
          await Bun.sleep(10);
        }
        await withClient(TEMPLATE, async () => {
          await lock.query("COMMIT");
          await expect(reset).rejects.toThrow('The trial database "tear_trial" is gone. The next reset will rebuild it.');
          await expect(withClient(TRIAL, async () => {})).rejects.toMatchObject({ code: "3D000" });
        });
      } finally {
        await lock.query("ROLLBACK");
        await reset.catch(() => {});
      }
    }, target.user);
    await server.resetDatabase(TRIAL, APP);
    await withClient(TRIAL, async (client) => {
      const [items] = await client.query("SELECT id FROM items");
      expect(items?.rows).toEqual([["7"]]);
    });
  }, 15_000);

  // Catches: the app role gets superuser rights or does not own both databases
  test("lets the app role log in as the owner without superuser rights", async () => {
    await server.resetDatabase(TRIAL, APP);
    await withClient(TRIAL, async (client) => {
      const [role, owners] = await client.query(`
        SELECT rolname, rolsuper, rolcanlogin FROM pg_roles WHERE rolname = current_user;
        SELECT datname, pg_get_userbyid(datdba) FROM pg_database
          WHERE datname IN ('tear_template', 'tear_trial') ORDER BY datname;
      `);
      expect(role?.rows).toEqual([[APP, "f", "t"]]);
      expect(owners?.rows).toEqual([[TEMPLATE, APP], [TRIAL, APP]]);
    });
  });

  // Catches: a quote in a role or database name ends the SQL identifier early
  test("accepts a double quote in the role and database names", async () => {
    const user = 'tear"actor';
    const database = 'tear"trial';
    await server.createAppRole(user);
    await server.resetDatabase(database, user);
    await server.resetDatabase(database, user);
    await withClient(database, async (client) => {
      const [identity] = await client.query("SELECT current_user, current_database()");
      expect(identity?.rows).toEqual([[user, database]]);
    }, user);
  });

  // Catches: a reset aimed at the template drops the template itself
  test("rejects a reset of the template database", async () => {
    await expect(server.resetDatabase(TEMPLATE, APP)).rejects.toThrow("The template database cannot be reset.");
    await withClient(TEMPLATE, async (client) => {
      const [items] = await client.query("SELECT id FROM items");
      expect(items?.rows).toEqual([["7"]]);
    });
  });

  // Catches: a setting that setup() put on the template database is lost in the trial database
  test("copies the template database settings, also those of one role", async () => {
    await withClient(TEMPLATE, (client) => client.query(`
      ALTER DATABASE tear_template SET search_path = public, pg_catalog;
      ALTER DATABASE tear_template SET work_mem = '1234kB';
      ALTER ROLE ${APP} IN DATABASE tear_template SET application_name = 'from setup';
    `));
    try {
      await server.resetDatabase(TRIAL, APP);
      await server.resetDatabase(TRIAL, APP);
      await withClient(TRIAL, async (client) => {
        const [settings] = await client.query(`
          SELECT current_setting('search_path'), current_setting('work_mem'), current_setting('application_name')
        `);
        expect(settings?.rows).toEqual([["public, pg_catalog", "1234kB", "from setup"]]);
      });
    } finally {
      await withClient(TEMPLATE, (client) => client.query(`
        ALTER DATABASE tear_template RESET ALL;
        ALTER ROLE ${APP} IN DATABASE tear_template RESET ALL;
      `));
    }
  });

  // Catches: concurrent resets race to create the same trial database
  test("runs concurrent resets in order", async () => {
    await server.resetDatabase(TRIAL, APP);
    const reset = await Promise.allSettled([
      server.resetDatabase(TRIAL, APP),
      server.resetDatabase(TRIAL, APP),
    ]);
    expect(reset).toEqual([
      { status: "fulfilled", value: undefined },
      { status: "fulfilled", value: undefined },
    ]);
    await withClient(TRIAL, async (client) => {
      const [items] = await client.query("SELECT id FROM items");
      expect(items?.rows).toEqual([["7"]]);
    });
  });
});
