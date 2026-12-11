import { afterAll, afterEach, beforeAll, describe, expect, test } from "bun:test";
import { Client } from "pg";
import { postgresServer, type DbGatesOptions, type PostgresHost, type PostgresTrial, type PostgresTrialTarget } from "../../src/db/index.ts";
import type { DbGateEvent } from "../../src/db/gates.ts";

const describePostgres = process.env["TEAR_POSTGRES"] ? describe : describe.skip;

const lockRow = (id: number): string => `SELECT id FROM items WHERE id = ${id} FOR UPDATE`;
const LOCK_LABEL = "SELECT items FOR UPDATE";

async function connect(url: string): Promise<Client> {
  const client = new Client({ connectionString: url, connectionTimeoutMillis: 2_000, query_timeout: 5_000 });
  // Closing a trial also closes its clients.
  client.on("error", () => {});
  await client.connect();
  return client;
}

async function migrate({ url }: PostgresTrialTarget): Promise<void> {
  const setup = await connect(url);
  try {
    await setup.query("CREATE TABLE items (id integer PRIMARY KEY, n integer NOT NULL)");
    await setup.query("INSERT INTO items VALUES (1, 0), (2, 0), (3, 0)");
  } finally {
    await setup.end();
  }
}

/** Waits until the server itself shows `count` sessions that wait for a lock. */
async function untilLockWaits(trial: PostgresTrial, count: number): Promise<void> {
  const deadline = performance.now() + 2_000;
  let waits: string | null | undefined;
  do {
    waits = (await trial.query("SELECT count(*) FROM pg_stat_activity WHERE wait_event_type = 'Lock'")).rows[0]?.[0];
    if (waits === String(count)) return;
    await Bun.sleep(5);
  } while (performance.now() < deadline);
  expect(waits).toBe(String(count));
}

/** The id of the row a statement locked, or the SQLSTATE it failed with. */
function outcome(query: Promise<{ rows: Array<{ id: number }> }>): Promise<number | string> {
  return query.then(
    (result) => result.rows[0]!.id,
    (error: { code?: string; message: string }) => error.code ?? error.message,
  );
}

function brief(events: DbGateEvent[]): string[] {
  return events.map(({ name, data }) => `${name} ${data.label}${data.error === undefined ? "" : ` ${data.error}`}`);
}

describePostgres("deadlocks in a PostgreSQL trial (requires TEAR_POSTGRES)", () => {
  let host: PostgresHost;
  const clients: Client[] = [];

  beforeAll(() => {
    // "fail": a lone waiter stays until another statement closes the cycle, with no timeout.
    // No quiet window: its 50 ms would space the releases by itself and hide a settle time that
    // is too short.
    host = postgresServer({ setup: migrate, gates: { onStuck: "fail", quietWindowMs: 0, ioDeadlineMs: 2_000 } });
  });

  afterEach(async () => {
    await endClients();
  });

  afterAll(async () => {
    await host?.close();
  }, 30_000);

  async function endClients(): Promise<void> {
    await Promise.all(clients.splice(0).map((client) => client.end().catch(() => {})));
  }

  async function open(url: string): Promise<Client> {
    const client = await connect(url);
    clients.push(client);
    return client;
  }

  /** A fresh trial where each of `count` transactions holds the row of its connection's number. */
  async function holders(count: number): Promise<{ trial: PostgresTrial; held: Client[] }> {
    await endClients();
    const trial = await host.trial();
    const held: Client[] = [];
    for (let row = 1; row <= count; row++) {
      const client = await open(trial.url);
      await client.query("BEGIN");
      await client.query(lockRow(row));
      held.push(client);
    }
    return { trial, held };
  }

  /** `waiter` asks for the other's row and waits, then `closer` asks for the waiter's row. */
  async function twoPartyCycle(waiterRow: 1 | 2) {
    const { trial, held } = await holders(2);
    const closerRow = waiterRow === 1 ? 2 : 1;
    const waiter = held[waiterRow - 1]!;
    const closer = held[closerRow - 1]!;
    const waiting = outcome(waiter.query(lockRow(closerRow)));
    await untilLockWaits(trial, 1);
    const closing = outcome(closer.query(lockRow(waiterRow)));
    return { trial, closer, results: { waiter: await waiting, closer: await closing } };
  }

  // Catches: deadlock victim depends on wall-clock order
  test("c2, which closes the cycle, is the victim with the same db events, 30 times", async () => {
    let first: string[] | undefined;
    for (let run = 0; run < 30; run++) {
      const { trial, results } = await twoPartyCycle(1);
      expect({ run, ...results }).toEqual({ run, waiter: 2, closer: "40P01" });
      await trial.gates.settle();
      const events = brief(trial.gates.takeEvents());
      first ??= events;
      expect({ run, events }).toEqual({ run, events: first });
    }
    expect(first).toContain(`db.done c2: ${LOCK_LABEL} 40P01`);
  }, 60_000);

  // Catches: deadlock victim depends on wall-clock order
  test("c1 is the victim when c2 waits first, 30 times", async () => {
    for (let run = 0; run < 30; run++) {
      const { results } = await twoPartyCycle(2);
      expect({ run, ...results }).toEqual({ run, waiter: 1, closer: "40P01" });
    }
  }, 60_000);

  // Catches: a release that does not give each earlier waiter time to check for a deadlock
  test("the statement that closes a three-party cycle is the victim, 20 times", async () => {
    for (let run = 0; run < 20; run++) {
      const { trial, held } = await holders(3);
      const [c1, c2, c3] = held as [Client, Client, Client];
      const first = outcome(c1.query(lockRow(2)));
      await untilLockWaits(trial, 1);
      const second = outcome(c2.query(lockRow(3)));
      await untilLockWaits(trial, 2);
      const third = outcome(c3.query(lockRow(1)));
      expect({ run, c3: await third, c2: await second }).toEqual({ run, c3: "40P01", c2: 3 });
      await c2.query("COMMIT");
      expect(await first).toBe(2);
    }
  }, 60_000);

  // Catches: the proxy changes the server's 40P01, or ends the victim's aborted transaction itself
  test("the victim gives 25P02 until its ROLLBACK", async () => {
    const { closer, results } = await twoPartyCycle(1);
    expect(results.closer).toBe("40P01");
    for (let i = 0; i < 2; i++) await expect(closer.query("SELECT 1 AS value")).rejects.toMatchObject({ code: "25P02" });
    await closer.query("ROLLBACK");
    expect((await closer.query("SELECT 1 AS value")).rows).toEqual([{ value: 1 }]);
  }, 15_000);

  // Catches: a settle time too short for the server's deadlock check, or a grace that ends first
  test("refuses a settle time and a grace that do not fit deadlock_timeout", async () => {
    const create = (gates: DbGatesOptions) => () => postgresServer({ gates });
    for (const lockSettleMs of [59, 0, -1, Number.NaN, Number.POSITIVE_INFINITY]) {
      expect(create({ lockSettleMs })).toThrow(/gates\.lockSettleMs .*60 ms.*deadlock_timeout/);
    }
    expect(create({ lockSettleMs: 60 })).not.toThrow();
    for (const deadlockGraceMs of [20, Number.NaN]) {
      expect(create({ deadlockGraceMs })).toThrow(/gates\.deadlockGraceMs .*deadlock_timeout/);
    }
    expect(create({ deadlockGraceMs: 250 })).not.toThrow();
    expect(create({})).not.toThrow();
    // A trial's own options replace the host's, so they are checked too.
    await expect(host.trial({ gates: { lockSettleMs: 59 } })).rejects.toThrow(/gates\.lockSettleMs/);
    await expect(host.trial({ gates: { deadlockGraceMs: 20 } })).rejects.toThrow(/gates\.deadlockGraceMs/);
  }, 15_000);

  // Catches: the gates report the completions of one batch in the order the replies arrived
  test("reports the two statements that one COMMIT frees in connection order, 20 times", async () => {
    await endClients();
    const trial = await host.trial();
    const holder = await open(trial.url);
    const waiters = [await open(trial.url), await open(trial.url)];
    for (let run = 0; run < 20; run++) {
      await holder.query("BEGIN");
      await holder.query("UPDATE items SET n = n + 1");
      const waiting: Array<Promise<unknown>> = [];
      for (const [i, waiter] of waiters.entries()) {
        waiting.push(waiter.query(`UPDATE items SET n = n + 1 WHERE id = ${i + 1}`));
        await untilLockWaits(trial, i + 1);
      }
      await holder.query("COMMIT");
      await Promise.all(waiting);
      await trial.gates.settle();
      const events = brief(trial.gates.takeEvents());
      const after = events.slice(events.indexOf("db.release c1: COMMIT") + 1);
      expect({ run, after }).toEqual({
        run,
        after: ["db.done c1: COMMIT", "db.done c2: UPDATE items", "db.done c3: UPDATE items"],
      });
    }
  }, 60_000);
});
