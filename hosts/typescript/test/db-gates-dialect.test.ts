import { expect, test } from "bun:test";
import { DbGates, type GatedConnection, type LockProbe, type SqlDialect } from "../src/db/index.ts";

const noWaitProbe: LockProbe = {
  snapshot: async () => ({ waiting: new Set(), edges: [] }),
  interrupt: async () => {},
  close: () => {},
};

function submitAndFinish(conn: GatedConnection, sql: string): void {
  const handle = conn.submit({
    sql,
    gated: true,
    send: () => queueMicrotask(() => handle.done()),
    fail: () => {},
  });
}

test("the supplied dialect sets the labels on db events", async () => {
  // Catches: gates ignore the dialect option
  const dialect: SqlDialect = {
    summarizeSql: () => "custom label",
    canWaitOnLock: () => true,
    endsTransaction: () => false,
  };
  const gates = new DbGates({ dialect });
  try {
    const conn = gates.connection({ serverId: () => "s1", probe: noWaitProbe });
    submitAndFinish(conn, "SELECT * FROM accounts");
    expect(await gates.settle()).toMatchObject({ settled: true });
    expect(gates.takeEvents().map(({ name, data }) => [name, data.label])).toEqual([
      ["db.release", "c1: custom label"],
      ["db.done", "c1: custom label"],
    ]);
  } finally {
    gates.teardown();
  }
});

test("a statement the dialect marks as unable to wait is not a timeout candidate", async () => {
  // Catches: the timeout filter uses MySQL rules instead of the supplied dialect
  const gates = new DbGates({
    dialect: {
      summarizeSql: () => "custom update",
      canWaitOnLock: () => false,
      endsTransaction: () => false,
    },
  });
  try {
    const probe: LockProbe = {
      snapshot: async () => ({ waiting: new Set(["s1"]), edges: [] }),
      interrupt: async () => handle.done("timeout"),
      close: () => {},
    };
    const conn = gates.connection({ serverId: () => "s1", probe });
    const handle = conn.submit({ sql: "UPDATE accounts SET balance = 0", gated: true, send: () => {}, fail: () => {} });
    expect(await gates.settle()).toMatchObject({
      settled: false,
      reason: "io",
      pendingIo: ["c1: custom update is marked waiting but its statement takes no lock"],
    });
    expect(handle.timedOut()).toBe(false);
    expect(gates.takeEvents().map(({ name }) => name)).toEqual(["db.release", "db.wait"]);
  } finally {
    gates.teardown();
  }
});

test("a transaction end named by the dialect lets the gates see a new wait", async () => {
  // Catches: only MySQL transaction ends clear the gates' prior lock observations
  const gates = new DbGates({
    onStuck: "fail",
    dialect: {
      summarizeSql: (sql) => sql,
      canWaitOnLock: () => true,
      endsTransaction: (sql) => sql === "FINISH_TX",
    },
  });
  try {
    let holderId = "s2";
    const probe: LockProbe = {
      snapshot: async () => ({ waiting: new Set(["s1"]), edges: [["s1", holderId]] }),
      interrupt: async () => {},
      close: () => {},
    };
    const waiter = gates.connection({ serverId: () => "s1", probe });
    const firstHolder = gates.connection({ serverId: () => "s2", probe });
    gates.connection({ serverId: () => "s3", probe });
    waiter.submit({ sql: "LOCK accounts", gated: true, send: () => {}, fail: () => {} });
    const end = firstHolder.submit({
      sql: "FINISH_TX",
      gated: true,
      send: () => {
        // The first holder releases its lock. The waiter now waits on the second holder.
        holderId = "s3";
        end.done();
      },
      fail: () => {},
    });

    expect(await gates.settle()).toMatchObject({
      settled: false,
      reason: "io",
      pendingIo: ["c1: LOCK accounts waits on a lock held by c3"],
    });
    const waits = gates.takeEvents().filter(({ name }) => name === "db.wait");
    expect(waits.map(({ data }) => data.label)).toEqual(["c1: LOCK accounts", "c1: LOCK accounts"]);
  } finally {
    gates.teardown();
  }
});

test("gates without a dialect option keep the MySQL labels", async () => {
  // Catches: the default dialect stops using the MySQL summary rules
  const statements = [
    ["select id from accounts where id = 7", "SELECT accounts"],
    ["SELECT * FROM `shop`.`accounts` WHERE x = 'FROM nope'", "SELECT accounts"],
    ["SELECT * FROM accounts FOR UPDATE", "SELECT accounts FOR UPDATE"],
    ["SELECT * FROM accounts LOCK IN SHARE MODE", "SELECT accounts LOCK IN SHARE MODE"],
    ["UPDATE LOW_PRIORITY accounts SET a = 'x'", "UPDATE accounts"],
    ["START TRANSACTION", "BEGIN"],
    ["ROLLBACK TO SAVEPOINT s1", "ROLLBACK"],
    ["(SELECT 1)", "STATEMENT"],
  ] as const;
  const gates = new DbGates();
  try {
    const conn = gates.connection({ serverId: () => "s1", probe: noWaitProbe });
    for (const [sql] of statements) submitAndFinish(conn, sql);

    expect(await gates.settle()).toMatchObject({ settled: true });
    const releases = gates.takeEvents().filter(({ name }) => name === "db.release");
    expect(releases.map(({ data }) => data.label)).toEqual(statements.map(([, summary]) => `c1: ${summary}`));
  } finally {
    gates.teardown();
  }
});
