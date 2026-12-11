/** PostgreSQL SQL text rules for the database gates. Pure functions on strings; none of them throws. */
import type { SqlDialect } from "../types.ts";

export interface SqlToken {
  /**
   * `word` is a keyword or an unquoted identifier; `quoted` is a `"..."` identifier; `param` is `$1`.
   * `invalid` marks text that PostgreSQL rejects: it does not close, or it has a bad escape.
   */
  readonly kind: "word" | "quoted" | "string" | "param" | "punct" | "invalid";
  /** The content, without quotes. A string keeps its backslash sequences as written. */
  readonly text: string;
}

// A `$` can continue a word (`a$b$`), but at the start it opens a parameter or a dollar quote.
const WORD = /[A-Za-z0-9_\u0080-\uffff][A-Za-z0-9_$\u0080-\uffff]*/y;
const PARAM = /\$[0-9]+/y;
const DOLLAR_QUOTE = /\$(?:[A-Za-z_\u0080-\uffff][A-Za-z0-9_\u0080-\uffff]*)?\$/y;
// A string continues in the next quoted part when only blanks and `--` comments, with at least one
// new line, stand between them. An `E` string keeps its backslash rule there. Each comment ends at a
// new line, so the pattern can match in one way only and does not backtrack over a run of dashes.
const STRING_CONTINUES = /[ \t\f\v]*(?:--[^\n\r]*)?[\n\r](?:[ \t\n\r\f\v]|--[^\n\r]*[\n\r])*'/y;

function matchAt(pattern: RegExp, sql: string, at: number): string | undefined {
  pattern.lastIndex = at;
  return pattern.exec(sql)?.[0];
}

const INVALID: SqlToken = { kind: "invalid", text: "" };

/** The text of the string or quoted name that opens at `at`, and the index after it. */
function readQuoted(sql: string, at: number, escapes: boolean): { text: string; end: number; closed: boolean } {
  const quote = sql[at]!;
  let text = "";
  let i = at + 1;
  while (i < sql.length) {
    if (escapes && sql[i] === "\\") {
      text += sql.slice(i, i + 2);
      i += 2;
    } else if (sql[i] !== quote) {
      text += sql[i++];
    } else if (sql[i + 1] === quote) {
      text += quote;
      i += 2;
    } else {
      const next = quote === "'" ? matchAt(STRING_CONTINUES, sql, i + 1) : undefined;
      if (next === undefined) return { text, end: i + 1, closed: true };
      i += 1 + next.length;
    }
  }
  return { text, end: sql.length, closed: false };
}

/** The index after the block comment that opens at `at`. Block comments nest. */
function skipComment(sql: string, at: number): { end: number; closed: boolean } {
  let depth = 0;
  let i = at;
  while (i < sql.length) {
    const pair = sql.slice(i, i + 2);
    if (pair === "/*") depth++;
    else if (pair === "*/") depth--;
    else {
      i++;
      continue;
    }
    i += 2;
    if (depth === 0) break;
  }
  return { end: i, closed: depth === 0 };
}

/** The name that a `U&"..."` identifier spells, or undefined when an escape in it is bad. */
function decodeUnicode(text: string, escape: string): string | undefined {
  if (escape.length !== 1 || /[0-9A-Fa-f+'"\s]/.test(escape)) return undefined;
  const mark = escape.replace(/[^A-Za-z0-9]/, "\\$&");
  const sequence = new RegExp(`${mark}(?:(${mark})|([0-9A-Fa-f]{4})|\\+([0-9A-Fa-f]{6}))?`, "g");
  let bad = false;
  const name = text.replace(sequence, (_written, itself?: string, short?: string, long?: string) => {
    if (itself !== undefined) return itself;
    const code = Number.parseInt(short ?? long ?? "", 16);
    // NaN is a lone escape character.
    if (code <= 0x10ffff) return String.fromCodePoint(code);
    bad = true;
    return "";
  });
  return bad ? undefined : name;
}

/** Splits SQL into tokens and drops blanks and comments. Text that does not close runs to the end. */
export function tokenizeSql(sql: string): SqlToken[] {
  const tokens: SqlToken[] = [];
  const unicodeNames: number[] = [];
  let i = 0;
  while (i < sql.length) {
    const char = sql[i]!;
    if (char === "-" && sql[i + 1] === "-") {
      while (i < sql.length && sql[i] !== "\n" && sql[i] !== "\r") i++;
      continue;
    }
    if (char === "/" && sql[i + 1] === "*") {
      const { end, closed } = skipComment(sql, i);
      if (!closed) tokens.push(INVALID);
      i = end;
      continue;
    }
    if ((char === "u" || char === "U") && sql[i + 1] === "&" && sql[i + 2] === '"') {
      const { text, end, closed } = readQuoted(sql, i + 2, false);
      unicodeNames.push(tokens.length);
      tokens.push({ kind: "quoted", text });
      if (!closed) tokens.push(INVALID);
      i = end;
      continue;
    }
    const escaped = (char === "e" || char === "E") && sql[i + 1] === "'";
    if (escaped || char === "'" || char === '"') {
      const { text, end, closed } = readQuoted(sql, escaped ? i + 1 : i, escaped);
      tokens.push({ kind: char === '"' ? "quoted" : "string", text });
      if (!closed) tokens.push(INVALID);
      i = end;
      continue;
    }
    if (char === "$") {
      const quote = matchAt(DOLLAR_QUOTE, sql, i);
      if (quote !== undefined) {
        const close = sql.indexOf(quote, i + quote.length);
        tokens.push({ kind: "string", text: sql.slice(i + quote.length, close < 0 ? sql.length : close) });
        if (close < 0) tokens.push(INVALID);
        i = close < 0 ? sql.length : close + quote.length;
        continue;
      }
    }
    const param = matchAt(PARAM, sql, i);
    const word = param ?? matchAt(WORD, sql, i);
    if (word !== undefined) {
      tokens.push({ kind: param === undefined ? "word" : "param", text: word });
      i += word.length;
      continue;
    }
    if (!" \t\n\r\f\v".includes(char)) tokens.push({ kind: "punct", text: char });
    i++;
  }
  return decodeNames(tokens, unicodeNames);
}

/**
 * Decodes the `U&"..."` names at the positions in `names`. `UESCAPE 'c'` follows its name, so this
 * runs after the scan. It writes each token one time, to stay linear in the text.
 */
function decodeNames(tokens: SqlToken[], names: readonly number[]): SqlToken[] {
  if (names.length === 0) return tokens;
  const decoded: SqlToken[] = [];
  let pending = 0;
  for (let at = 0; at < tokens.length; at++) {
    if (at !== names[pending]) {
      decoded.push(tokens[at]!);
      continue;
    }
    pending++;
    const given = upper(tokens[at + 1]) === "UESCAPE" && tokens[at + 2]?.kind === "string";
    const text = decodeUnicode(tokens[at]!.text, given ? tokens[at + 2]!.text : "\\");
    decoded.push(text === undefined ? INVALID : { kind: "quoted", text });
    if (given) at += 2;
  }
  return decoded;
}

/** True when the statement at `start` creates a function or a procedure. */
function definesRoutine(tokens: readonly SqlToken[], start: number): boolean {
  if (upper(tokens[start]) !== "CREATE") return false;
  const kind = upper(tokens[start + 1]) === "OR" ? start + 3 : start + 1;
  return upper(tokens[kind]) === "FUNCTION" || upper(tokens[kind]) === "PROCEDURE";
}

/**
 * The tokens of each statement in a text, split at the `;` outside all parentheses. A routine's
 * `BEGIN ATOMIC ... END` body holds statements of its own and stays whole.
 */
export function splitStatements(sql: string): SqlToken[][] {
  const tokens = tokenizeSql(sql);
  const statements: SqlToken[][] = [];
  let start = 0;
  let inBody = false;
  for (const [i, token] of topLevel(tokens)) {
    if (inBody) {
      // Every statement in the body ends with `;`, so the body's `END` follows one. A `CASE ... END`
      // does not.
      const before = tokens[i - 1];
      if (upper(token) === "END" && (isPunct(before, ";") || upper(before) === "ATOMIC")) inBody = false;
    } else if (upper(token) === "ATOMIC" && upper(tokens[i - 1]) === "BEGIN") {
      inBody = definesRoutine(tokens, start);
    } else if (isPunct(token, ";")) {
      if (i > start) statements.push(tokens.slice(start, i));
      start = i + 1;
    }
  }
  if (tokens.length > start) statements.push(tokens.slice(start));
  return statements;
}

const upper = (token: SqlToken | undefined): string => (token?.kind === "word" ? token.text.toUpperCase() : "");
const isPunct = (token: SqlToken | undefined, text: string): boolean => token?.kind === "punct" && token.text === text;
const isName = (token: SqlToken | undefined): boolean => token?.kind === "word" || token?.kind === "quoted";
/** The name that the server looks up: it folds an unquoted name to lower case. */
const nameOf = (token: SqlToken): string => (token.kind === "word" ? token.text.toLowerCase() : token.text);

/** For each `(`, the index of its `)`, or the token count when it has none. */
function matchParens(tokens: readonly SqlToken[]): number[] {
  const close: number[] = [];
  const open: number[] = [];
  tokens.forEach((token, i) => {
    if (isPunct(token, "(")) {
      open.push(i);
      close[i] = tokens.length;
    } else if (isPunct(token, ")")) {
      const from = open.pop();
      if (from !== undefined) close[from] = i;
    }
  });
  return close;
}

/** The tokens from `start` to `end` outside all parentheses, with their positions in `tokens`. */
function* topLevel(
  tokens: readonly SqlToken[],
  close = matchParens(tokens),
  start = 0,
  end = tokens.length,
): Iterable<[number, SqlToken]> {
  for (let i = start; i < end; i++) {
    if (isPunct(tokens[i], "(")) i = close[i]!;
    else yield [i, tokens[i]!];
  }
}

/** A dotted name at `start`, and the index after it. The `public` schema and the quotes are dropped. */
function qualifiedName(tokens: readonly SqlToken[], start: number): { name: string; end: number } | undefined {
  if (!isName(tokens[start])) return undefined;
  const parts = [tokens[start]!];
  let end = start + 1;
  while (isPunct(tokens[end], ".") && isName(tokens[end + 1])) {
    parts.push(tokens[end + 1]!);
    end += 2;
  }
  if (parts.length > 1 && nameOf(parts[0]!) === "public") parts.shift();
  return { name: parts.map((part) => part.text).join("."), end };
}

/** The row lock strengths, as the words that follow `FOR`. */
const LOCK_STRENGTHS = [["UPDATE"], ["NO", "KEY", "UPDATE"], ["SHARE"], ["KEY", "SHARE"]];

/** The lock clause that starts at `at`, with its wait policy and without its `OF` list. */
function lockClauseAt(tokens: readonly SqlToken[], at: number): string | undefined {
  if (upper(tokens[at]) !== "FOR") return undefined;
  const strength = LOCK_STRENGTHS.find((words) => words.every((word, n) => upper(tokens[at + 1 + n]) === word));
  if (strength === undefined) return undefined;
  let next = at + 1 + strength.length;
  if (upper(tokens[next]) === "OF") {
    do {
      const name = qualifiedName(tokens, next + 1);
      if (name === undefined) break;
      next = name.end;
    } while (isPunct(tokens[next], ","));
  }
  const clause = ["FOR", ...strength].join(" ");
  if (upper(tokens[next]) === "NOWAIT") return `${clause} NOWAIT`;
  if (upper(tokens[next]) === "SKIP" && upper(tokens[next + 1]) === "LOCKED") return `${clause} SKIP LOCKED`;
  return clause;
}

/** The words that can stand between a verb and its relation. */
const BEFORE_RELATION = new Set(["INTO", "FROM", "TABLE", "IF", "NOT", "EXISTS", "ONLY"]);
const RELATION_VERBS = new Set(["INSERT", "UPDATE", "DELETE", "MERGE", "LOCK", "TRUNCATE", "ALTER"]);

/** The relation named at `start`, after the words and the `ONLY (` that can precede it. */
function relationAt(tokens: readonly SqlToken[], start: number): string | undefined {
  let i = start;
  while (BEFORE_RELATION.has(upper(tokens[i])) || isPunct(tokens[i], "(")) i++;
  return qualifiedName(tokens, i)?.name;
}

/** The words that can stand between `CREATE` or `DROP` and `TABLE`. */
const TABLE_KINDS = new Set(["TEMP", "TEMPORARY", "UNLOGGED", "GLOBAL", "LOCAL", "FOREIGN"]);

/** Where the `TABLE` of `CREATE ... TABLE` or `DROP ... TABLE` stands, or undefined for other statements. */
function tableDdlAt(tokens: readonly SqlToken[]): number | undefined {
  if (upper(tokens[0]) !== "CREATE" && upper(tokens[0]) !== "DROP") return undefined;
  let at = 1;
  while (TABLE_KINDS.has(upper(tokens[at]))) at++;
  return upper(tokens[at]) === "TABLE" ? at : undefined;
}

/** The name of the first function that the statement calls after its verb. */
function firstCall(tokens: readonly SqlToken[]): string | undefined {
  // `DISTINCT (a)`, `DISTINCT ON (a)` and `ALL (a)` are not calls.
  let from = 1;
  if (upper(tokens[from]) === "ALL") from++;
  else if (upper(tokens[from]) === "DISTINCT") {
    from++;
    if (upper(tokens[from]) === "ON" && isPunct(tokens[from + 1], "(")) from = matchParens(tokens)[from + 1]! + 1;
  }
  for (let i = from; i < tokens.length - 1; i++) {
    if (isName(tokens[i]) && isPunct(tokens[i + 1], "(")) return tokens[i]!.text;
  }
  return undefined;
}

function summarizeSelect(tokens: readonly SqlToken[]): string {
  let hasFrom = false;
  let relation: string | undefined;
  const locks: string[] = [];
  for (const [i, token] of topLevel(tokens)) {
    if (upper(token) === "FROM" && upper(tokens[i - 1]) !== "DISTINCT") {
      hasFrom = true;
      // A subquery gives no name here: `FROM (SELECT ...)`.
      if (!isPunct(tokens[i + 1], "(")) relation ??= relationAt(tokens, i + 1);
    }
    const lock = lockClauseAt(tokens, i);
    if (lock !== undefined) locks.push(lock);
  }
  const subject = hasFrom ? relation : firstCall(tokens);
  return ["SELECT", subject].filter((part) => part !== undefined).concat(locks).join(" ");
}

/**
 * Reads the `WITH` list at `at`: where each CTE statement starts, and where the main statement
 * starts. Returns undefined when the list does not have the grammar's shape. The words are read by
 * their position, because a column can be named `delete`, `set` or `using`.
 */
function parseWith(
  tokens: readonly SqlToken[],
  close: number[],
  at: number,
): { bodies: number[]; main: number } | undefined {
  let i = at + 1;
  const take = (...words: string[]) => words.includes(upper(tokens[i])) && ++i > 0;
  const name = () => isName(tokens[i]) && ++i > 0;
  const comma = () => isPunct(tokens[i], ",") && ++i > 0;
  const names = () => {
    do if (!name()) return false;
    while (comma());
    return true;
  };
  const group = () => {
    if (!isPunct(tokens[i], "(") || close[i] === tokens.length) return false;
    i = close[i]! + 1;
    return true;
  };

  const bodies: number[] = [];
  take("RECURSIVE");
  do {
    if (!name() || (isPunct(tokens[i], "(") && !group()) || !take("AS")) return undefined;
    take("NOT");
    take("MATERIALIZED");
    bodies.push(i + 1);
    if (!group()) return undefined;
    if (take("SEARCH") && !(take("BREADTH", "DEPTH") && take("FIRST") && take("BY") && names() && take("SET") && name())) {
      return undefined;
    }
    if (take("CYCLE")) {
      if (!(names() && take("SET") && name())) return undefined;
      // `TO value DEFAULT value`: the values are constants of any type.
      if (take("TO")) while (i < tokens.length && upper(tokens[i]) !== "USING") i++;
      if (!(take("USING") && name())) return undefined;
    }
  } while (comma());
  return { bodies, main: i };
}

/** The index of the first token at or after `i` that does not open a parenthesis. */
function afterParens(tokens: readonly SqlToken[], i = 0): number {
  while (isPunct(tokens[i], "(")) i++;
  return i;
}

/** The summary of a statement that starts with its verb. */
function summarizeVerb(tokens: readonly SqlToken[]): string {
  const keyword = upper(tokens[0]);
  if (keyword === "") return "STATEMENT";
  if (keyword === "SELECT") return summarizeSelect(tokens);
  const from = RELATION_VERBS.has(keyword) ? 1 : tableDdlAt(tokens);
  if (from !== undefined) {
    const relation = relationAt(tokens, from);
    return relation === undefined ? keyword : `${keyword} ${relation}`;
  }
  if (keyword === "START") return "BEGIN";
  if (keyword === "END") return "COMMIT";
  if (keyword === "ROLLBACK" || keyword === "ABORT") {
    return tokens.some((token) => upper(token) === "TO") ? "ROLLBACK TO SAVEPOINT" : "ROLLBACK";
  }
  return keyword;
}

/** The lock clauses outside all parentheses between `start` and `end`. */
function lockClauses(tokens: readonly SqlToken[], close: number[], start: number, end: number): string[] {
  const clauses: string[] = [];
  for (const [i] of topLevel(tokens, close, start, end)) {
    const clause = lockClauseAt(tokens, i);
    if (clause !== undefined) clauses.push(clause);
  }
  return clauses;
}

function summarizeStatement(tokens: readonly SqlToken[]): string {
  const close = matchParens(tokens);
  let start = 0;
  let end = tokens.length;
  // `(SELECT ...) FOR UPDATE`: the clauses after a query group belong to the query in it.
  const outer: string[][] = [];
  for (;;) {
    if (isPunct(tokens[start], "(")) {
      const closed = Math.min(close[start]!, end);
      outer.push(lockClauses(tokens, close, closed + 1, end));
      end = closed;
      start++;
      continue;
    }
    const list = upper(tokens[start]) === "WITH" ? parseWith(tokens, close, start) : undefined;
    if (list === undefined) break;
    start = list.main;
  }
  const summary = summarizeVerb(tokens.slice(start, end));
  return [summary].concat(outer.reverse().flat()).join(" ");
}

/** One summary for each statement, in order. */
function summarizeSql(sql: string): string {
  return splitStatements(sql).map(summarizeStatement).join("; ") || "STATEMENT";
}

/** The statements that take no lock. `SET CONSTRAINTS` is not one: it can run deferred checks. */
const NO_LOCK_VERBS = new Set(["BEGIN", "START", "SET", "SHOW", "SAVEPOINT", "RELEASE"]);
/** The advisory lock functions that wait. The `try` and unlock functions never do. */
const BLOCKING_LOCKS = new Set(
  ["pg_advisory_lock", "pg_advisory_lock_shared", "pg_advisory_xact_lock", "pg_advisory_xact_lock_shared"],
);

function callsBlockingLock(tokens: readonly SqlToken[], at: number): boolean {
  const token = tokens[at]!;
  return isName(token) && isPunct(tokens[at + 1], "(") && BLOCKING_LOCKS.has(nameOf(token));
}

/**
 * True when the statement and each CTE statement start as a read. A CTE statement can also be
 * `VALUES` or `TABLE`. A write can stand only at one of these starts, or in `SELECT INTO`.
 */
function startsAsRead(tokens: readonly SqlToken[]): boolean {
  const close = matchParens(tokens);
  const pending: [at: number, isCte: boolean][] = [[0, false]];
  for (let next = pending.pop(); next !== undefined; next = pending.pop()) {
    const [at, isCte] = next;
    const start = afterParens(tokens, at);
    const verb = upper(tokens[start]);
    if (verb === "WITH") {
      const list = parseWith(tokens, close, start);
      if (list === undefined) return false;
      for (const body of list.bodies) pending.push([body, true]);
      pending.push([list.main, isCte]);
    } else if (verb !== "SELECT" && !(isCte && (verb === "VALUES" || verb === "TABLE"))) {
      return false;
    }
  }
  return true;
}

function parensBalance(tokens: readonly SqlToken[]): boolean {
  let depth = 0;
  for (const token of tokens) {
    if (isPunct(token, "(")) depth++;
    else if (isPunct(token, ")") && --depth < 0) return false;
  }
  return depth === 0;
}

/** `INTO` after `AS` or `.` is a name. Anywhere else in a read, it creates a table. */
function selectsInto(tokens: readonly SqlToken[], at: number): boolean {
  return upper(tokens[at]) === "INTO" && upper(tokens[at - 1]) !== "AS" && !isPunct(tokens[at - 1], ".");
}

/** False when in doubt. A false "can wait" costs little, and a false "cannot wait" hangs a trial. */
function takesNoLock(statement: readonly SqlToken[]): boolean {
  if (statement.some((token) => token.kind === "invalid") || !parensBalance(statement)) return false;
  const keyword = upper(statement[0]);
  if (NO_LOCK_VERBS.has(keyword)) return upper(statement[1]) !== "CONSTRAINTS";
  // The lock scan reads the whole statement: a clause can follow a closing parenthesis.
  return startsAsRead(statement) && !statement.some((_token, i) =>
    selectsInto(statement, i) ||
    lockClauseAt(statement, i) !== undefined ||
    callsBlockingLock(statement, i));
}

/** True when a prior timeout trigger in the batch must be followed by its own Sync. */
export function needsNeutralTimeouts(statement: readonly SqlToken[]): boolean {
  const verb = upper(statement[0]);
  // The lock-wait rule already covers ROLLBACK TO.
  return verb === "SAVEPOINT" || verb === "RELEASE" || !takesNoLock(statement);
}

/** True when in doubt: only a plain `SELECT` and the statements that take no lock are ruled out. */
function canWaitOnLock(sql: string): boolean {
  const statements = splitStatements(sql);
  return statements.length === 0 || !statements.every(takesNoLock);
}

const END_VERBS = new Set(["COMMIT", "END", "ROLLBACK", "ABORT"]);

/**
 * True when any statement of the text ends a transaction or rolls back to a savepoint. The gates ask
 * after the whole simple `Query` succeeded, so `UPDATE ...; COMMIT` and `COMMIT; BEGIN` both
 * released locks.
 */
function endsTransaction(sql: string): boolean {
  return splitStatements(sql).some((tokens) => END_VERBS.has(upper(tokens[0])));
}

export const postgresDialect: SqlDialect = { summarizeSql, canWaitOnLock, endsTransaction };

export const WATCHED_TIMEOUTS: ReadonlySet<string> = new Set([
  "statement_timeout",
  "lock_timeout",
  "idle_in_transaction_session_timeout",
  "idle_session_timeout",
  "transaction_timeout",
]);

export function watchedTimeout(name: string): boolean {
  return WATCHED_TIMEOUTS.has(name.toLowerCase().replaceAll("-", "_"));
}

const TIMEOUT_TRIGGER_VERBS = new Set(["SET", "RESET", "DISCARD"]);

/** True when the statement must be followed by an assert of the watched timeouts. */
export function isTimeoutTrigger(tokens: readonly SqlToken[]): boolean {
  // UPDATE pg_settings and calls through SQL-level PREPARE and EXECUTE are outside this rule.
  if (TIMEOUT_TRIGGER_VERBS.has(upper(tokens[0]))) return true;
  return tokens.some((token, at) => {
    if (!isName(token) || nameOf(token) !== "set_config" || !isPunct(tokens[at + 1], "(")) return false;
    const name = tokens[at + 2];
    // A backslash can encode part of a setting's name in an escape string.
    return name?.kind !== "string" || !isPunct(tokens[at + 3], ",") ||
      name.text.includes("\\") || watchedTimeout(name.text);
  });
}
