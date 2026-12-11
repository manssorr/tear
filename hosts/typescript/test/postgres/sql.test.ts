import { describe, expect, test } from "bun:test";
import { DbGates, type LockProbe } from "../../src/db/index.ts";
import { isTimeoutTrigger, postgresDialect, splitStatements, tokenizeSql } from "../../src/db/postgres/sql.ts";

const { summarizeSql, canWaitOnLock, endsTransaction } = postgresDialect;

/** Compares one dialect method over a table, so that a failure shows each wrong row. */
function expectTable<T>(method: (sql: string) => T, rows: readonly (readonly [string, T])[]): void {
  expect(rows.map(([sql]) => [sql, method(sql)])).toEqual(rows.map((row) => [...row]));
}

test("summaries keep the main relation and the lock clause", () => {
  // Catches: the lock clause is cut to FOR UPDATE or FOR SHARE, and loses SKIP LOCKED or NOWAIT
  expectTable(summarizeSql, [
    [`SELECT "public"."Shipment"."id" FROM "public"."Shipment" WHERE id = $1 FOR UPDATE`, "SELECT Shipment FOR UPDATE"],
    ["SELECT * FROM jobs s FOR UPDATE OF s SKIP LOCKED", "SELECT jobs FOR UPDATE SKIP LOCKED"],
    ["SELECT * FROM jobs FOR UPDATE OF public.jobs, runs NOWAIT", "SELECT jobs FOR UPDATE NOWAIT"],
    ["select * from only accounts for no key update", "SELECT accounts FOR NO KEY UPDATE"],
    ["SELECT * FROM accounts FOR SHARE", "SELECT accounts FOR SHARE"],
    ["SELECT * FROM accounts FOR KEY SHARE SKIP LOCKED", "SELECT accounts FOR KEY SHARE SKIP LOCKED"],
    ["SELECT * FROM audit.entry", "SELECT audit.entry"],
    ["SELECT a IS DISTINCT FROM b FROM pairs", "SELECT pairs"],
    ["(SELECT * FROM accounts FOR UPDATE)", "SELECT accounts FOR UPDATE"],
  ]);
});

test("summaries use the main verb and relation, or the first function name", () => {
  // Catches: a WITH query is labelled with its first CTE, not with its main statement
  expectTable(summarizeSql, [
    [`INSERT INTO "LedgerEntry" ("id") VALUES ($1) RETURNING "id"`, "INSERT LedgerEntry"],
    [`UPDATE ONLY "public"."Shipment" SET "status" = $1`, "UPDATE Shipment"],
    [`DELETE FROM "public"."Shipment" WHERE id = $1`, "DELETE Shipment"],
    ["MERGE INTO accounts a USING t ON t.id = a.id WHEN MATCHED THEN DELETE", "MERGE accounts"],
    ["LOCK TABLE ONLY accounts IN ACCESS EXCLUSIVE MODE", "LOCK accounts"],
    ["TRUNCATE accounts", "TRUNCATE accounts"],
    ["ALTER TABLE IF EXISTS accounts ADD COLUMN n int", "ALTER accounts"],
    ["SELECT * FROM only (accounts) FOR SHARE", "SELECT accounts FOR SHARE"],
    ["WITH x AS (SELECT id FROM s FOR UPDATE) UPDATE t SET a = 1", "UPDATE t"],
    ["WITH RECURSIVE a (n) AS (SELECT 1), delete AS (SELECT 2) SELECT * FROM delete", "SELECT delete"],
    ["SELECT pg_advisory_xact_lock(hashtext($1))", "SELECT pg_advisory_xact_lock"],
    ["SELECT pg_catalog.set_config('app.audit', $1, true)", "SELECT set_config"],
    ["SELECT count(*) FROM accounts", "SELECT accounts"],
    ["SELECT * FROM (SELECT 1) AS one", "SELECT"],
    ["SELECT 1", "SELECT"],
  ]);
});

test("summaries name transaction statements as the server's command tags do", () => {
  // Catches: END and ABORT keep their own names, so one operation has two labels
  expectTable(summarizeSql, [
    ["BEGIN", "BEGIN"],
    ["BEGIN ISOLATION LEVEL REPEATABLE READ", "BEGIN"],
    ["start transaction read only", "BEGIN"],
    ["COMMIT", "COMMIT"],
    ["END", "COMMIT"],
    ["ROLLBACK", "ROLLBACK"],
    ["ABORT", "ROLLBACK"],
    ["SAVEPOINT a", "SAVEPOINT"],
    ["ROLLBACK TO SAVEPOINT a", "ROLLBACK TO SAVEPOINT"],
    ["ROLLBACK WORK TO a", "ROLLBACK TO SAVEPOINT"],
    ["SET LOCAL lock_timeout = '5s'", "SET"],
  ]);
});

test("the ten Prisma raw-query texts have readable labels", () => {
  // Catches: a SELECT with no FROM is labelled SELECT only
  expectTable(summarizeSql, [
    ["SELECT id, balance FROM accounts WHERE id = $1", "SELECT accounts"],
    ["SELECT balance FROM accounts WHERE id = $1 FOR UPDATE", "SELECT accounts FOR UPDATE"],
    ["UPDATE accounts SET balance = $1 WHERE id = $2", "UPDATE accounts"],
    ["SELECT balance FROM accounts WHERE id = $1 ORDER BY id", "SELECT accounts"],
    ["BEGIN", "BEGIN"],
    ["COMMIT", "COMMIT"],
    ["SET TRANSACTION ISOLATION LEVEL REPEATABLE READ", "SET"],
    ["SELECT current_setting('transaction_isolation') AS isolation", "SELECT current_setting"],
    ["UPDATE accounts SET balance = $1 WHERE id = $2 RETURNING id", "UPDATE accounts"],
    ["ROLLBACK", "ROLLBACK"],
  ]);
});

test("a lock clause inside a string, a comment or a quoted name is not a lock clause", () => {
  // Catches: block comments do not nest
  expectTable(summarizeSql, [
    ["SELECT 'FOR UPDATE' FROM accounts", "SELECT accounts"],
    ["SELECT 'it''s; FOR UPDATE' FROM accounts", "SELECT accounts"],
    ["SELECT $$ FOR UPDATE $$ FROM accounts", "SELECT accounts"],
    ["SELECT $tag$ $$ FOR UPDATE $x$ $tag$ FROM accounts", "SELECT accounts"],
    ["SELECT 1 FROM accounts -- FOR UPDATE", "SELECT accounts"],
    ["SELECT 1 FROM accounts /* /* */ FOR UPDATE */", "SELECT accounts"],
    ['SELECT 1 AS "FOR", update FROM accounts', "SELECT accounts"],
    [`SELECT E'\\'' FROM accounts FOR UPDATE`, "SELECT accounts FOR UPDATE"],
    [`SELECT e'a' -- c\n'\\'; FOR SHARE' FROM accounts`, "SELECT accounts"],
    ["SELECT 1 AS a$tag$ FROM accounts FOR UPDATE", "SELECT accounts FOR UPDATE"],
    ["SELECT # FROM accounts FOR UPDATE", "SELECT accounts FOR UPDATE"],
  ]);
});

test("a backslash does not escape inside a standard string", () => {
  // Catches: backslash escape in a standard string
  expect(summarizeSql("SELECT 'C:\\' FROM accounts FOR UPDATE")).toBe("SELECT accounts FOR UPDATE");
});

test("tokens follow the PostgreSQL rules", () => {
  // Catches: $1 starts a dollar-quoted string
  expect(tokenizeSql(`$1 $$a;b$$ E'\\'' "a""b" 'c'\n'd' é`)).toEqual([
    { kind: "param", text: "$1" },
    { kind: "string", text: "a;b" },
    { kind: "string", text: "\\'" },
    { kind: "quoted", text: 'a"b' },
    { kind: "string", text: "cd" },
    { kind: "word", text: "é" },
  ]);
});

test("a text splits into statements at top-level semicolons", () => {
  // Catches: the split reads the text, not the tokens, and cuts a string at its semicolon
  const statements = (sql: string) => splitStatements(sql).map((tokens) => tokens.map((token) => token.text).join(" "));
  expectTable(statements, [
    ["SELECT 1; SELECT 'a;b';", ["SELECT 1", "SELECT a;b"]],
    ["SELECT $$;$$ /* ; */ -- ;\n", ["SELECT ;"]],
    ["CREATE RULE r AS ON INSERT TO t DO (SELECT 1; SELECT 2)", ["CREATE RULE r AS ON INSERT TO t DO ( SELECT 1 ; SELECT 2 )"]],
    [";;", []],
    ["", []],
  ]);
  expectTable(summarizeSql, [
    ["UPDATE t SET a = ';'; COMMIT", "UPDATE t; COMMIT"],
    ["", "STATEMENT"],
  ]);
});

test("only a plain SELECT and the statements that take no lock cannot wait", () => {
  // Catches: a SELECT is a plain read when it has no lock clause outside parentheses
  expectTable(canWaitOnLock, [
    ["SELECT * FROM accounts", false],
    ["SELECT 'FOR UPDATE' FROM accounts", false],
    ["(SELECT 1) UNION (SELECT 2)", false],
    ["WITH x AS (SELECT 1) SELECT * FROM x", false],
    ["SELECT current_setting('transaction_isolation') AS isolation", false],
    ["SELECT set_config('app.audit', $1, true)", false],
    ["BEGIN", false],
    ["START TRANSACTION", false],
    ["SET LOCAL lock_timeout = '5s'", false],
    ["SET TRANSACTION ISOLATION LEVEL REPEATABLE READ", false],
    ["SHOW lock_timeout", false],
    ["SAVEPOINT a", false],
    ["RELEASE SAVEPOINT a", false],
    ["BEGIN; SELECT 1", false],

    ["SELECT * FROM accounts FOR SHARE", true],
    ["SELECT * FROM (SELECT * FROM accounts FOR SHARE) AS locked", true],
    ["SELECT pg_advisory_lock(1)", true],
    [`SELECT "pg_catalog"."pg_advisory_xact_lock"(1)`, true],
    ["WITH x AS (DELETE FROM t RETURNING id) SELECT * FROM x", true],
    ["SELECT * INTO copy FROM accounts", true],
    ["UPDATE t SET a = 1", true],
    ["INSERT INTO t VALUES (1)", true],
    ["DELETE FROM t", true],
    ["LOCK TABLE t", true],
    ["ALTER TABLE t ADD COLUMN n int", true],
    ["TRUNCATE t", true],
    ["SET CONSTRAINTS ALL IMMEDIATE", true],
    ["COMMIT", true],
    ["SELECT 1; UPDATE t SET a = 1", true],
    ["FROBNICATE", true],
    ["", true],
  ]);
});

test("a text ends a transaction when any of its statements does", () => {
  // Catches: only the first statement of a simple query is read
  // One simple Query can hold `UPDATE ...; COMMIT`. Its success released the locks, so it counts.
  expectTable(endsTransaction, [
    ["COMMIT", true],
    ["END", true],
    ["ROLLBACK", true],
    ["ABORT", true],
    ["ROLLBACK TO SAVEPOINT a", true],
    ["/* done */ commit and chain", true],
    ["UPDATE t SET a = 1; COMMIT", true],
    ["COMMIT; BEGIN", true],
    ["BEGIN", false],
    ["SAVEPOINT a", false],
    ["RELEASE SAVEPOINT a", false],
    ["SELECT 'COMMIT'", false],
    ["UPDATE t SET a = 1", false],
    ["", false],
  ]);
});

test("each method returns a value for malformed and random text", () => {
  // Catches: a name is read past the end of the tokens
  const texts = [
    "'", '"', "$", "$tag$ x", "/* x", "E'\\", "((((", "))))", "x.", "WITH", "WITH a AS (", "UPDATE", "DELETE FROM",
    "SELECT * FROM", "SELECT * FROM ONLY (", "SELECT FOR UPDATE OF", "ROLLBACK TO",
  ];
  let state = 0x13;
  const next = (bound: number) => {
    state ^= state << 13;
    state ^= state >>> 17;
    state ^= state << 5;
    return (state >>> 0) % bound;
  };
  for (let n = 0; n < 2000; n++) {
    const bytes = Buffer.from(Array.from({ length: next(64) }, () => next(256)));
    texts.push(bytes.toString(n % 2 === 0 ? "latin1" : "utf8"));
  }
  for (const sql of texts) {
    expect(typeof summarizeSql(sql)).toBe("string");
    expect(typeof canWaitOnLock(sql)).toBe("boolean");
    expect(typeof endsTransaction(sql)).toBe("boolean");
  }
});

test("the gates accept the PostgreSQL dialect", async () => {
  // Catches: the dialect value is built with the MySQL summary
  const probe: LockProbe = {
    snapshot: async () => ({ waiting: new Set(), edges: [] }),
    interrupt: async () => {},
    close: () => {},
  };
  const gates = new DbGates({ dialect: postgresDialect });
  try {
    const conn = gates.connection({ serverId: () => "1", probe });
    const handle = conn.submit({
      sql: "SELECT * FROM jobs FOR UPDATE SKIP LOCKED",
      gated: true,
      send: () => queueMicrotask(() => handle.done()),
      fail: () => {},
    });
    expect(await gates.settle()).toMatchObject({ settled: true });
    expect(gates.takeEvents().map(({ data }) => data.label)).toEqual([
      "c1: SELECT jobs FOR UPDATE SKIP LOCKED",
      "c1: SELECT jobs FOR UPDATE SKIP LOCKED",
    ]);
  } finally {
    gates.teardown();
  }
});

test("a long comment after a string does not stall the tokenizer", () => {
  // Catches: the string continuation pattern can split a run of dashes in many ways
  const started = performance.now();
  expect(summarizeSql(`SELECT 'a' ${"-".repeat(60)}`)).toBe("SELECT");
  expect(performance.now() - started).toBeLessThan(500);
});

test("a lock clause after a parenthesized query counts", () => {
  // Catches: the outer parentheses are cut off together with the words after them
  const clauses = ["FOR UPDATE", "FOR NO KEY UPDATE", "FOR SHARE", "FOR KEY SHARE"];
  expectTable(canWaitOnLock, clauses.flatMap((clause) => [
    [`(SELECT * FROM accounts) ${clause}`, true],
    [`((SELECT * FROM accounts)) ${clause}`, true],
  ]));
  expectTable(summarizeSql, [
    ...clauses.map((clause) => [`(SELECT * FROM accounts) ${clause}`, `SELECT accounts ${clause}`] as const),
    ["((SELECT * FROM accounts)) FOR UPDATE SKIP LOCKED", "SELECT accounts FOR UPDATE SKIP LOCKED"],
    ["(SELECT * FROM accounts FOR SHARE) ORDER BY 1", "SELECT accounts FOR SHARE"],
  ]);
});

test("only a call of a blocking advisory lock function can wait", () => {
  // Catches: any name that starts with pg_advisory counts, also where it is not called
  expectTable(canWaitOnLock, [
    ["SELECT pg_advisory_lock(1)", true],
    ["SELECT pg_advisory_lock_shared(1)", true],
    ["SELECT PG_Advisory_Xact_Lock (1) FROM accounts", true],
    ["SELECT pg_advisory_xact_lock_shared(1)", true],
    [`SELECT "pg_advisory_xact_lock"(1)`, true],
    [`SELECT U&"pg\\005fadvisory_xact_lock"(13)`, true],
    [`SELECT u&"pg\\+00005fadvisory_lock"(13)`, true],
    [`SELECT U&"pg!005fadvisory_xact_lock" /* c */ UESCAPE '!' (13)`, true],

    ["SELECT 1 AS pg_advisory_lock", false],
    ["SELECT pg_advisory_lock FROM accounts", false],
    [`SELECT "PG_ADVISORY_LOCK"(1)`, false],
    ["SELECT pg_try_advisory_lock(1)", false],
    ["SELECT pg_try_advisory_xact_lock_shared(1)", false],
    ["SELECT pg_advisory_unlock(1), pg_advisory_unlock_all()", false],
  ]);
  expectTable(summarizeSql, [[`SELECT U&"pg\\005fadvisory_xact_lock"(13)`, "SELECT pg_advisory_xact_lock"]]);
});

test("a BEGIN ATOMIC routine body stays in one statement through its END", () => {
  // Catches: the split cuts the routine body at its semicolons and reads its END as COMMIT
  const routine = "CREATE FUNCTION f() RETURNS int LANGUAGE sql BEGIN ATOMIC SELECT CASE WHEN true THEN 1 END; SELECT 1; END";
  const empty = "create or replace procedure p() language sql begin atomic end";
  expectTable((sql) => splitStatements(sql).length, [
    [routine, 1],
    [`${empty};`, 1],
    [`${routine}; COMMIT; BEGIN`, 3],
    // Only a routine definition has such a body.
    ["SELECT begin atomic FROM t; END", 2],
    ["BEGIN; SELECT 1; END", 3],
  ]);
  expectTable(endsTransaction, [
    [`${routine};`, false],
    [`${empty};`, false],
    [`${routine}; COMMIT`, true],
  ]);
  expectTable(summarizeSql, [[`${routine}; COMMIT`, "CREATE; COMMIT"]]);
});

test("a name that spells a command is not read as a command", () => {
  // Catches: the verb scan takes the first command word after WITH, also when it names a column
  const cycle = "WITH RECURSIVE t(id) AS (SELECT 1 UNION ALL SELECT id FROM t) CYCLE id SET delete USING path SELECT * FROM t";
  const search = "WITH RECURSIVE t(id, n) AS (SELECT 1, 1 UNION ALL SELECT id + 1, n FROM t WHERE id < 3) " +
    "SEARCH DEPTH FIRST BY id, n SET update CYCLE id SET c TO 'y' DEFAULT 'n' USING insert SELECT * FROM t";
  expectTable(summarizeSql, [
    [cycle, "SELECT t"],
    [search, "SELECT t"],
    ["WITH x AS (SELECT 1) (SELECT * FROM x)", "SELECT x"],
    ["WITH x AS NOT MATERIALIZED (SELECT 1) (SELECT * FROM x) FOR UPDATE", "SELECT x FOR UPDATE"],
  ]);
  expectTable(canWaitOnLock, [
    [cycle, false],
    [search, false],
    ["SELECT 1 AS delete", false],
    ["SELECT t.into, 1 AS into, update, insert, merge FROM t", false],
    ["WITH update AS (VALUES (1)) SELECT * FROM update", false],
    ["WITH x AS (SELECT 1) (SELECT * FROM x)", false],

    ["WITH a AS (SELECT 1), b AS (UPDATE t SET n = 1 RETURNING n) SELECT * FROM a", true],
    ["WITH a AS (SELECT 1), b AS (WITH c AS (DELETE FROM t RETURNING id) SELECT * FROM c) SELECT * FROM b", true],
    ["WITH a AS (SELECT 1) DELETE FROM t", true],
    [`SELECT 1 AS "delete" INTO copy`, true],
    ["(SELECT 1 INTO copy)", true],
  ]);
});

test("a statement whose parse is not certain can wait", () => {
  // Catches: a text that the parser cannot follow is taken as a plain read
  const deep = 50_000;
  expectTable(canWaitOnLock, [
    ["SELECT 'open", true],
    [`SELECT 1 AS "open`, true],
    ["SELECT $$open", true],
    ["SELECT 1 /* open", true],
    ["SELECT 1)", true],
    ["SELECT (1", true],
    [`SELECT U&"\\zz" FROM accounts`, true],
    [`SELECT U&"x" UESCAPE 'ab' FROM accounts`, true],
    ["SET lock_timeout = '1s", true],
    ["WITH x AS SELECT 1 SELECT 2", true],
    ["WITH x (SELECT 1) SELECT 2", true],
    ["WITH x AS (SELECT 1) SEARCH SIDEWAYS SELECT 2", true],
    ["WITH x AS (SELECT 1) FROBNICATE", true],

    // A line comment that runs to the end of the text is closed.
    ["SELECT 1 -- open (", false],
    // Deep nesting is a certain plain read, and no method overflows on it.
    ["(".repeat(deep) + "SELECT 1" + ")".repeat(deep), false],
    ["WITH a AS (".repeat(deep) + "SELECT 1" + ") SELECT 1".repeat(deep), false],
  ]);
});

test("a label keeps each lock clause with its wait policy", () => {
  // Catches: only the first lock clause of a statement is in its label
  expectTable(summarizeSql, [
    ["SELECT * FROM a, b FOR UPDATE OF a SKIP LOCKED FOR SHARE OF b NOWAIT", "SELECT a FOR UPDATE SKIP LOCKED FOR SHARE NOWAIT"],
    ["(SELECT * FROM a FOR KEY SHARE) FOR UPDATE NOWAIT", "SELECT a FOR KEY SHARE FOR UPDATE NOWAIT"],
  ]);
});

test("a table definition is labelled with its relation", () => {
  // Catches: CREATE TABLE and DROP TABLE are labelled with the verb only
  expectTable(summarizeSql, [
    ["CREATE TABLE accounts (id int)", "CREATE accounts"],
    [`CREATE TEMP TABLE IF NOT EXISTS "public"."accounts" (id int)`, "CREATE accounts"],
    ["CREATE UNLOGGED TABLE audit.entry AS SELECT 1", "CREATE audit.entry"],
    ["DROP TABLE IF EXISTS accounts, jobs", "DROP accounts"],
    ["CREATE INDEX i ON accounts (id)", "CREATE"],
    ["DROP VIEW v", "DROP"],
    // These words are table names after other verbs.
    ["UPDATE temp SET a = 1", "UPDATE temp"],
    ["TRUNCATE local", "TRUNCATE local"],
  ]);
});

test("a SELECT modifier is not read as a function name", () => {
  // Catches: DISTINCT before a parenthesis is the first call
  expectTable(summarizeSql, [
    ["SELECT DISTINCT (1)", "SELECT"],
    ["SELECT ALL (1)", "SELECT"],
    ["SELECT DISTINCT ON (lower(a)) upper(b)", "SELECT upper"],
    ["SELECT DISTINCT count(*)", "SELECT count"],
  ]);
});

test("the tokenizer decodes many UESCAPE names in linear time", () => {
  // Catches: each UESCAPE clause shifts all the tokens after it
  const count = 100_000;
  const sql = "SELECT " + `U&"d!0061t" UESCAPE '!', `.repeat(count) + "1";
  const started = performance.now();
  const tokens = tokenizeSql(sql);
  // One pass takes a small part of this bound. A shift for each clause takes several times the bound.
  expect(performance.now() - started).toBeLessThan(1000);
  // The first word, a name and a comma for each clause, and the last number.
  expect(tokens.length).toBe(2 * count + 2);
  expect(tokens.at(-3)).toEqual({ kind: "quoted", text: "dat" });
});

describe("PostgreSQL timeout triggers", () => {
  // Catches: a trigger verb or a call that can set a watched timeout is missed
  test("finds statements that can change a watched timeout", () => {
    expectTable((sql) => splitStatements(sql).some(isTimeoutTrigger), [
      ["SET lock_timeout = '5s'", true],
      ["SET LOCAL statement_timeout = '120s'", true],
      ["RESET lock_timeout", true],
      ["RESET ALL", true],
      ["DISCARD ALL", true],
      ["SELECT set_config('lock_timeout', '5s', true)", true],
      ["SELECT set_config($1, $2, true)", true],
      [`SELECT pg_catalog."set_config"('LOCK_TIMEOUT', '5s', true)`, true],
      ["SELECT set_config('app.audit' || $1, '5s', true)", true],
      ["SELECT set_config($$statement_timeout$$, '5s', true)", true],
      [String.raw`SELECT set_config(E'lock\x5ftimeout', '5s', true)`, true],
    ]);
  });

  // Catches: text, comments and an unwatched literal add an assert
  test("ignores statements that cannot change a watched timeout", () => {
    expectTable((sql) => splitStatements(sql).some(isTimeoutTrigger), [
      ["SELECT set_config('app.audit', $1, true)", false],
      ["SELECT 'SET lock_timeout'", false],
      ["UPDATE t SET lock_timeout = 1", false],
      ["SELECT 1 /* SET lock_timeout; SELECT set_config($1, $2, true) */", false],
      ["SELECT $$set_config('lock_timeout', '5s', true)$$", false],
    ]);
  });
});
