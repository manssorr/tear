import type { SqlDialect } from "../types.ts";

/**
 * Whether a statement can be blocked on a lock another session holds. Only a statement that is
 * certainly a plain read is ruled out: every top-level statement is a SELECT, SHOW, DESCRIBE,
 * EXPLAIN, VALUES or TABLE (a CTE over a plain SELECT counts), with no FOR UPDATE, FOR SHARE or
 * LOCK IN SHARE MODE at any depth and no CTE wrapping DML. A plain read takes no row lock, so a
 * probe that reports one waiting is a false positive or a metadata-lock wait (behind
 * `LOCK TABLES ... WRITE` or a pending ALTER), which tear never turns into a 1205. Everything
 * else, including multi-statement COM_QUERY, CTEs over DML, CALL, FLUSH/OPTIMIZE/ANALYZE/XA/LOAD
 * and SQL this cannot parse, may be a real waiter.
 */
function canWaitOnLock(sql: string): boolean {
  const statements = splitStatements(tokenizeSql(sql));
  if (statements.length === 0) return true;
  return statements.some((tokens) => !isCertainlyPlainRead(tokens));
}

const PLAIN_READ_VERBS = new Set(["SELECT", "SHOW", "DESCRIBE", "DESC", "EXPLAIN", "VALUES", "TABLE"]);

/** Whether one top-level statement is certainly a plain read that can never take a row lock. */
function isCertainlyPlainRead(input: readonly SqlToken[]): boolean {
  const tokens = stripOuterParens(input);
  if (tokens.length === 0) return false;
  if (hasLockingClause(tokens)) return false;
  if (tokens.some((token) => token.kind === "word" && token.text.toUpperCase() === "GET_LOCK")) return false;
  const verb = mainVerbIndex(tokens);
  if (verb < 0) return false;
  const keyword = tokens[verb]!.text.toUpperCase();
  if (!PLAIN_READ_VERBS.has(keyword)) return false;
  if (keyword === "EXPLAIN" || keyword === "DESCRIBE" || keyword === "DESC") {
    // EXPLAIN ANALYZE runs its statement; only ANALYZE of a plain read is still a plain read.
    const analyze = wordIndexAtDepth0(tokens, "ANALYZE", verb + 1);
    if (analyze < 0) return true;
    let start = analyze + 1;
    if (wordAt(tokens, start, "FORMAT")) start += punctAt(tokens, start + 1, "=") ? 3 : 2;
    const inner = mainVerbIndex(tokens.slice(start));
    return inner >= 0 && PLAIN_READ_VERBS.has(tokens[start + inner]!.text.toUpperCase());
  }
  return true;
}

function hasLockingClause(tokens: readonly SqlToken[]): boolean {
  return (
    hasWordsAtAnyDepth(tokens, ["FOR", "UPDATE"]) ||
    hasWordsAtAnyDepth(tokens, ["FOR", "SHARE"]) ||
    hasWordsAtAnyDepth(tokens, ["LOCK", "IN", "SHARE", "MODE"])
  );
}

/** Splits a COM_QUERY into its top-level statements on `;`. */
function splitStatements(tokens: readonly SqlToken[]): SqlToken[][] {
  const statements: SqlToken[][] = [];
  let current: SqlToken[] = [];
  let depth = 0;
  for (const token of tokens) {
    if (token.kind === "punct" && token.text === "(") depth++;
    else if (token.kind === "punct" && token.text === ")") depth = Math.max(0, depth - 1);
    if (depth === 0 && token.kind === "punct" && token.text === ";") {
      if (current.length > 0) statements.push(current);
      current = [];
      continue;
    }
    current.push(token);
  }
  if (current.length > 0) statements.push(current);
  return statements;
}

/** Drops parentheses that wrap the whole statement: `(SELECT ...)` reads like `SELECT ...`. */
function stripOuterParens(tokens: readonly SqlToken[]): readonly SqlToken[] {
  let out = tokens;
  while (out.length >= 2 && punctAt(out, 0, "(")) {
    const close = skipParen(out, 0);
    if (close !== out.length - 1) break;
    out = out.slice(1, -1);
  }
  return out;
}

/** The index of the statement's main verb at depth 0, after any `WITH` CTE list. */
function mainVerbIndex(tokens: readonly SqlToken[]): number {
  if (!wordAt(tokens, 0, "WITH")) {
    for (let i = 0; i < tokens.length; i++) if (tokens[i]!.kind === "word") return i;
    return -1;
  }
  const afterCtes = skipCtes(tokens, 1);
  if (afterCtes < 0) return -1;
  for (let i = afterCtes; i < tokens.length; i++) if (tokens[i]!.kind === "word") return i;
  return -1;
}

/** The index after a `WITH [RECURSIVE] name [(cols)] AS (body) [, ...]` list, or -1. */
function skipCtes(tokens: readonly SqlToken[], start: number): number {
  let i = start;
  if (wordAt(tokens, i, "RECURSIVE")) i++;
  for (;;) {
    const name = tokens[i];
    if (name === undefined || (name.kind !== "word" && name.kind !== "quoted")) return -1;
    i++;
    if (punctAt(tokens, i, "(")) {
      const close = skipParen(tokens, i);
      if (close < 0) return -1;
      i = close + 1;
    }
    if (!wordAt(tokens, i, "AS")) return -1;
    i++;
    if (!punctAt(tokens, i, "(")) return -1;
    const close = skipParen(tokens, i);
    if (close < 0) return -1;
    i = close + 1;
    if (punctAt(tokens, i, ",")) {
      i++;
      continue;
    }
    return i;
  }
}

/** The index of the `)` matching the `(` at `open`, or -1. */
function skipParen(tokens: readonly SqlToken[], open: number): number {
  let depth = 0;
  for (let i = open; i < tokens.length; i++) {
    const token = tokens[i]!;
    if (token.kind === "punct" && token.text === "(") depth++;
    else if (token.kind === "punct" && token.text === ")") {
      depth--;
      if (depth === 0) return i;
    }
  }
  return -1;
}

function wordAt(tokens: readonly SqlToken[], index: number, word: string): boolean {
  const token = tokens[index];
  return token !== undefined && token.kind === "word" && token.text.toUpperCase() === word;
}

function punctAt(tokens: readonly SqlToken[], index: number, text: string): boolean {
  const token = tokens[index];
  return token !== undefined && token.kind === "punct" && token.text === text;
}

function wordIndexAtDepth0(tokens: readonly SqlToken[], word: string, start: number): number {
  let depth = 0;
  for (let i = 0; i < tokens.length; i++) {
    const token = tokens[i]!;
    if (token.kind === "punct" && token.text === "(") {
      depth++;
      continue;
    }
    if (token.kind === "punct" && token.text === ")") {
      depth = Math.max(0, depth - 1);
      continue;
    }
    if (i >= start && depth === 0 && token.kind === "word" && token.text.toUpperCase() === word) return i;
  }
  return -1;
}

/** Whether consecutive words appear at any depth (a locking clause inside a subquery counts). */
function hasWordsAtAnyDepth(tokens: readonly SqlToken[], words: readonly string[]): boolean {
  for (let i = 0; i < tokens.length; i++) {
    if (tokens[i]!.kind !== "word") continue;
    let matched = true;
    for (let j = 0; j < words.length; j++) {
      const next = tokens[i + j];
      if (next === undefined || next.kind !== "word" || next.text.toUpperCase() !== words[j]) {
        matched = false;
        break;
      }
    }
    if (matched) return true;
  }
  return false;
}

function endsTransaction(sql: string): boolean {
  const summary = summarizeSql(sql);
  return summary === "COMMIT" || summary === "ROLLBACK";
}

export interface SqlToken {
  readonly kind: "word" | "quoted" | "string" | "punct";
  readonly text: string;
}

const WORD_CHAR = /[A-Za-z0-9_$]/;
const NOT_TABLE = new Set(["SELECT", "VALUES", "SET", "DEFAULT", "INTO", "FROM"]);

/**
 * A short, normalized description of a statement for its label: the leading keyword(s) and the
 * first table, with quoted identifiers unquoted and any schema prefix dropped. Literal values,
 * comments and column lists never appear.
 */
export function summarizeSql(sql: string): string {
  const tokens = tokenizeSql(sql);
  const first = tokens[0];
  if (first === undefined || first.kind !== "word") return "STATEMENT";
  const keyword = first.text.toUpperCase();
  switch (keyword) {
    case "SELECT": {
      const table = tableAfter(tokens, 0, ["FROM"]);
      let summary = table === null ? "SELECT" : `SELECT ${table}`;
      if (hasWords(tokens, ["FOR", "UPDATE"])) summary += " FOR UPDATE";
      else if (hasWords(tokens, ["FOR", "SHARE"])) summary += " FOR SHARE";
      else if (hasWords(tokens, ["LOCK", "IN", "SHARE", "MODE"])) summary += " LOCK IN SHARE MODE";
      return summary;
    }
    case "UPDATE":
      return withTable("UPDATE", tokens, 1, ["LOW_PRIORITY", "IGNORE"], []);
    case "INSERT":
    case "REPLACE":
      return withTable(keyword, tokens, 1, ["LOW_PRIORITY", "DELAYED", "HIGH_PRIORITY", "IGNORE"], ["INTO"]);
    case "DELETE":
      return withTable("DELETE", tokens, 1, ["LOW_PRIORITY", "QUICK", "IGNORE"], ["FROM"]);
    case "BEGIN":
      return "BEGIN";
    case "START":
      return tokens[1]?.kind === "word" && tokens[1].text.toUpperCase() === "TRANSACTION" ? "BEGIN" : "START";
    case "COMMIT":
      return "COMMIT";
    case "ROLLBACK":
      return "ROLLBACK";
    case "SAVEPOINT":
      return "SAVEPOINT";
    case "SET":
      return "SET";
    default:
      return keyword;
  }
}

/**
 * Splits SQL into words, quoted identifiers, string values and punctuation; comments are dropped,
 * but the contents of MySQL's executable `/*!` comments are read as SQL, since the server runs them.
 */
export function tokenizeSql(sql: string): SqlToken[] {
  const tokens: SqlToken[] = [];
  let i = 0;
  while (i < sql.length) {
    const char = sql[i]!;
    if (/\s/.test(char)) {
      i++;
      continue;
    }
    // MySQL starts a `--` comment only when the second dash is followed by whitespace or a
    // control character (or the input ends): `a--1` is `a - (-1)`, not a comment.
    if (char === "-" && sql[i + 1] === "-" && (i + 2 >= sql.length || /[\s\x00-\x1f\x7f]/.test(sql[i + 2]!))) {
      i += 2;
      while (i < sql.length && sql[i] !== "\n") i++;
      continue;
    }
    if (char === "#") {
      while (i < sql.length && sql[i] !== "\n") i++;
      continue;
    }
    if (char === "/" && sql[i + 1] === "*") {
      if (sql[i + 2] === "!") {
        // MySQL executes the contents of `/*! ... */` and of a version-gated `/*!80000 ... */`
        // (8.4 runs every gate up to its own version), so a `FOR UPDATE` or `SET` inside one is
        // SQL, not a comment. Lex the contents in place; a gate newer than the server is still
        // read as SQL, which can only make the gates more conservative.
        i += 3;
        while (i < sql.length && sql[i]! >= "0" && sql[i]! <= "9") i++;
        const close = sql.indexOf("*/", i);
        tokens.push(...tokenizeSql(sql.slice(i, close < 0 ? sql.length : close)));
        i = close < 0 ? sql.length : close + 2;
        continue;
      }
      i += 2;
      while (i < sql.length && !(sql[i] === "*" && sql[i + 1] === "/")) i++;
      i = Math.min(sql.length, i + 2);
      continue;
    }
    if (char === "`" || char === '"') {
      const close = char;
      let text = "";
      i++;
      while (i < sql.length) {
        const inner = sql[i]!;
        if (inner === close) {
          if (sql[i + 1] === close) {
            text += close;
            i += 2;
            continue;
          }
          i++;
          break;
        }
        if (inner === "\\" && i + 1 < sql.length) {
          text += sql[i + 1];
          i += 2;
          continue;
        }
        text += inner;
        i++;
      }
      tokens.push({ kind: "quoted", text });
      continue;
    }
    if (char === "'") {
      i++;
      while (i < sql.length) {
        if (sql[i] === "\\") {
          i += 2;
          continue;
        }
        if (sql[i] === "'") {
          if (sql[i + 1] === "'") {
            i += 2;
            continue;
          }
          i++;
          break;
        }
        i++;
      }
      tokens.push({ kind: "string", text: "" });
      continue;
    }
    if (WORD_CHAR.test(char)) {
      let end = i;
      while (end < sql.length && WORD_CHAR.test(sql[end]!)) end++;
      tokens.push({ kind: "word", text: sql.slice(i, end) });
      i = end;
      continue;
    }
    tokens.push({ kind: "punct", text: char });
    i++;
  }
  return tokens;
}

/** The last identifier of the table after the first depth-0 occurrence of `keyword`. */
function tableAfter(tokens: readonly SqlToken[], start: number, keywords: readonly string[]): string | null {
  let depth = 0;
  for (let i = start; i < tokens.length; i++) {
    const token = tokens[i]!;
    if (token.kind === "punct" && token.text === "(") depth++;
    else if (token.kind === "punct" && token.text === ")") depth = Math.max(0, depth - 1);
    else if (depth === 0 && token.kind === "word" && token.text.toUpperCase() === keywords[0]) {
      const chain = identifierChain(tokens, i + 1);
      if (chain !== null) return chain;
    }
  }
  return null;
}

function withTable(
  prefix: string,
  tokens: readonly SqlToken[],
  start: number,
  modifiers: readonly string[],
  optional: readonly string[],
): string {
  let i = start;
  for (;;) {
    const token = tokens[i];
    if (token === undefined || token.kind !== "word") break;
    const upper = token.text.toUpperCase();
    if (modifiers.includes(upper) || optional.includes(upper)) {
      i++;
      continue;
    }
    break;
  }
  const table = identifierChain(tokens, i);
  return table === null ? prefix : `${prefix} ${table}`;
}

/** An identifier, dot-separated with any schema qualifier dropped (the last part is the table). */
function identifierChain(tokens: readonly SqlToken[], start: number): string | null {
  const first = tokens[start];
  if (first === undefined || (first.kind !== "word" && first.kind !== "quoted")) return null;
  if (first.kind === "word" && NOT_TABLE.has(first.text.toUpperCase())) return null;
  let name = first.text;
  let i = start + 1;
  while (tokens[i]?.kind === "punct" && tokens[i]!.text === ".") {
    const part = tokens[i + 1];
    if (part === undefined || (part.kind !== "word" && part.kind !== "quoted")) break;
    name = part.text;
    i += 2;
  }
  return name;
}

/** Whether the depth-0 tokens contain the given consecutive words. */
function hasWords(tokens: readonly SqlToken[], words: readonly string[]): boolean {
  let depth = 0;
  for (let i = 0; i < tokens.length; i++) {
    const token = tokens[i]!;
    if (token.kind === "punct" && token.text === "(") depth++;
    else if (token.kind === "punct" && token.text === ")") depth = Math.max(0, depth - 1);
    if (depth !== 0 || token.kind !== "word") continue;
    let matched = true;
    for (let j = 0; j < words.length; j++) {
      const next = tokens[i + j];
      if (next === undefined || next.kind !== "word" || next.text.toUpperCase() !== words[j]) {
        matched = false;
        break;
      }
    }
    if (matched) return true;
  }
  return false;
}

export const mysqlDialect: SqlDialect = { summarizeSql, canWaitOnLock, endsTransaction };
