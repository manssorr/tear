import { afterAll, beforeAll, describe, expect, test } from "bun:test";
import { existsSync, mkdtempSync, rmSync } from "node:fs";
import { connectPostgres, type PostgresClient } from "../../src/db/postgres/client.ts";
import { PostgresServer, type PostgresServerTarget } from "../../src/db/postgres/server.ts";

const POSTGRES = process.env["TEAR_POSTGRES"];
const describePostgres = POSTGRES ? describe : describe.skip;
const APP = "tear_app";
const TEMPLATE = "tear_template";
const TRIAL = "tear_trial";

describePostgres("PostgreSQL trial reset (requires TEAR_POSTGRES)", () => {
  let root: string | undefined;
  let server: PostgresServer;
  let target: PostgresServerTarget;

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
    server = new PostgresServer({ root });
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

  // Catches: a leaked setup session gets a generic error and destroys the current trial
  test("asks setup to close its template connections and lets the caller retry", async () => {
    await server.resetDatabase(TRIAL, APP);
    await withClient(TRIAL, async (trial) => {
      await withClient(TEMPLATE, async (template) => {
        await expect(server.resetDatabase(TRIAL, APP)).rejects.toThrow(
          "Close all connections to tear_template in setup() before you reset the trial database.",
        );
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
