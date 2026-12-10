/**
 * The MySQL wire-protocol proxy: a loopback listener that relays every client connection to one
 * session on the owned `mysqld`'s Unix socket, and hands each command to `DbGates` when a trial is
 * bound to it.
 *
 * The relay terminates auth on both legs: it greets the client with the upstream's version and the
 * capabilities it can forward, reads the client's credentials, logs in upstream as the same user
 * with an empty password over the Unix socket, and answers the client only once upstream is ready.
 * Then it relays bytes verbatim and parses only where a command or a response starts and ends, so
 * any client that speaks the protocol works unchanged.
 *
 * Each connection is one explicit lifecycle: handshake, commands, closed. In the command phase a
 * command is a `Task`; the gates (or, on the ungated admin listener, this file's own queue) send at
 * most one at a time, and a response is complete only when `ResponseTracker` says so. Three
 * rewrites happen here and nowhere else: a tear-chosen lock-wait timeout's `1317` becomes `1205`,
 * the app's `KILL` of a synthetic id targets the real one, and the server's own lock-wait timers
 * are re-asserted after any statement that lowers them.
 */
import net from "node:net";
import type { DbGates } from "../gates.ts";
import type { GatedConnection, StatementHandle } from "../types.ts";
import {
  COM,
  ER,
  PacketReader,
  buildErr,
  buildOk,
  encodePacket,
  nextSequence,
  rewriteErr,
  type Packet,
} from "./protocol.ts";
import {
  CACHING_SHA2_FAST_AUTH_SUCCESS,
  PROXY_AUTH_PLUGIN,
  VERIFIABLE_AUTH_PLUGINS,
  buildAuthSwitchRequest,
  buildGreeting,
  buildHandshakeResponse41,
  greetingCapabilities,
  parseClientHandshake,
  parseGreeting,
  startUpstreamLogin,
  stepUpstreamLogin,
  upstreamCapabilities,
  verifyClientAuth,
} from "./handshake.ts";
import { tokenizeSql, type SqlToken } from "./sql.ts";
import { ResponseTracker, classifyCommand, type Command, type ResponseSummary } from "./response.ts";
import type { ScopedLockProbe } from "./probe.ts";

/** The gates and probe a trial binds to the gated listener. */
export interface ProxyBinding {
  readonly gates: DbGates;
  readonly probe: ScopedLockProbe;
}

export interface ProxyListenerOptions {
  /** The owned `mysqld`'s Unix socket; read when a connection is accepted. */
  socketPath(): string;
  /** The password the app must send; auth terminates here, so its response token is checked. */
  password(): string;
  /** A gated listener serves only while a trial is bound; an ungated one (admin) always serves. */
  readonly gated: boolean;
}

const LOCK_WAIT_TIMEOUT_MESSAGE = "Lock wait timeout exceeded; try restarting transaction";
const SESSION_MAX_TIMEOUTS = "SESSION innodb_lock_wait_timeout = 1073741824, SESSION lock_wait_timeout = 31536000";
const GLOBAL_MAX_TIMEOUTS = "GLOBAL innodb_lock_wait_timeout = 1073741824, GLOBAL lock_wait_timeout = 31536000";
const TIMEOUT_VARIABLES = new Set(["innodb_lock_wait_timeout", "lock_wait_timeout"]);
const KILL_STATEMENT = /^(\s*KILL\s+(?:(?:QUERY|CONNECTION)\s+)?)(\d+)(\s*;?\s*)$/i;
const CONNECTION_CLOSING = "MysqlProxy: the connection closed";
/**
 * The first synthetic connection id. mysqld's own thread ids start at 1, so an id in this range
 * can never name a real session; a KILL for one is ours to answer.
 */
export const SYNTHETIC_ID_BASE = 1_000_000;

/** A reply the proxy writes itself instead of forwarding the command upstream. */
interface LocalError {
  readonly errno: number;
  readonly sqlState: string;
  readonly message: string;
}

function unknownThread(id: number): LocalError {
  return { errno: ER.NO_SUCH_THREAD, sqlState: "HY000", message: "Unknown thread id: " + id };
}

/** The SQL with leading whitespace and comments removed, for matching a command's keyword. */
function withoutLeadingComments(sql: string): string {
  let rest = sql;
  for (;;) {
    const trimmed = rest.replace(/^\s+/, "");
    if (trimmed.startsWith("/*!")) {
      // MySQL executes an executable comment's contents, so `/*!80000 KILL QUERY 1000001 */` is
      // a KILL; what follows the comment runs after its contents.
      const end = trimmed.indexOf("*/", 3);
      if (end < 0) return trimmed;
      rest = trimmed.slice(3, end).replace(/^\d{5,6}/, "") + trimmed.slice(end + 2);
      continue;
    }
    if (trimmed.startsWith("/*")) {
      const end = trimmed.indexOf("*/", 2);
      if (end < 0) return trimmed;
      rest = trimmed.slice(end + 2);
      continue;
    }
    if (trimmed.startsWith("--") && (trimmed.length === 2 || /\s/.test(trimmed[2]!))) {
      const newline = trimmed.indexOf("\n");
      if (newline < 0) return "";
      rest = trimmed.slice(newline + 1);
      continue;
    }
    if (trimmed.startsWith("#")) {
      const newline = trimmed.indexOf("\n");
      if (newline < 0) return "";
      rest = trimmed.slice(newline + 1);
      continue;
    }
    return trimmed;
  }
}

/** mysql2's names for the errnos a scheduler or a test is likely to see. */
const ERROR_CODES: Readonly<Record<number, string>> = {
  1062: "ER_DUP_ENTRY",
  1205: "ER_LOCK_WAIT_TIMEOUT",
  1213: "ER_LOCK_DEADLOCK",
  1317: "ER_QUERY_INTERRUPTED",
};

/** The deterministic 20-byte greeting nonce for connection `index` (auth is terminated here). */
function nonceFor(index: number): Buffer {
  return Buffer.from(("tear" + index.toString(16).padStart(8, "0") + "mysqlproxy").slice(0, 20), "latin1");
}

function errorCode(errno: number): string {
  return ERROR_CODES[errno] ?? "ER_" + errno;
}

/** Which scopes of the server's lock-wait timers a statement assigns. */
interface TimeoutScope {
  readonly global: boolean;
}

/** The scopes that assign the server's global variable: SET GLOBAL, PERSIST and PERSIST_ONLY. */
function isGlobalScope(token: SqlToken | undefined): boolean {
  if (token?.kind !== "word") return false;
  const scope = token.text.toUpperCase();
  return scope === "GLOBAL" || scope === "PERSIST" || scope === "PERSIST_ONLY";
}

/** Whether the token is the assignment operator, `=` or the two-token `:=`. */
function isAssignment(statement: readonly SqlToken[], index: number): boolean {
  const next = statement[index + 1];
  if (next?.kind !== "punct") return false;
  if (next.text === "=") return true;
  const after = statement[index + 2];
  return next.text === ":" && after?.kind === "punct" && after.text === "=";
}

/**
 * The lock-timeout scopes a statement assigns, or null. Only a top-level statement that starts
 * with SET counts, and only a name in assignment position (`name = ...` or `name := ...` after an
 * optional SESSION/GLOBAL/PERSIST/@@ scope); a string, a comment or `UPDATE ... SET` never
 * matches. The session is always re-asserted, and GLOBAL too when that statement touched it, so a
 * GLOBAL elsewhere in a multi-statement query does not make an unrelated session SET global.
 */
function assignedTimeouts(sql: string): TimeoutScope | null {
  const tokens = tokenizeSql(sql);
  let global = false;
  let found = false;
  let statement: SqlToken[] = [];
  let depth = 0;

  const consider = (): void => {
    if (statement[0]?.kind !== "word" || statement[0].text.toUpperCase() !== "SET") return;
    // `SET GLOBAL a = 1, b = 2` scopes every unqualified assignment in the statement as GLOBAL.
    let statementGlobal = isGlobalScope(statement[1]);
    let statementFound = false;
    for (let i = 1; i < statement.length; i++) {
      const token = statement[i]!;
      const name = token.kind === "word" || token.kind === "quoted" ? token.text.toLowerCase() : null;
      if (name === null || !TIMEOUT_VARIABLES.has(name)) continue;
      if (!isAssignment(statement, i)) continue;
      const previous = statement[i - 1];
      const before = statement[i - 2];
      // `@name` is a user variable; `@@name` (previous is the second @) is the system variable.
      if (previous?.kind === "punct" && previous.text === "@" && !(before?.kind === "punct" && before.text === "@")) {
        continue;
      }
      statementFound = true;
      if (isGlobalScope(previous)) statementGlobal = true;
      else if (previous?.kind === "punct" && previous.text === "." && isGlobalScope(before)) {
        statementGlobal = true;
      }
    }
    if (statementFound) {
      found = true;
      if (statementGlobal) global = true;
    }
  };

  for (const token of tokens) {
    if (token.kind === "punct" && token.text === "(") depth++;
    else if (token.kind === "punct" && token.text === ")") depth = Math.max(0, depth - 1);
    else if (token.kind === "punct" && token.text === ";") {
      if (depth === 0) {
        consider();
        statement = [];
        continue;
      }
    }
    statement.push(token);
  }
  consider();
  return found ? { global } : null;
}

/** One client connection relaying to one upstream session. */
export class RelayConnection {
  readonly id: number;
  private readonly client: net.Socket;
  private readonly socketPath: string;
  private readonly password: () => string;
  private readonly binding: ProxyBinding | null;
  private readonly registry: ProxyRegistry | null;
  private readonly clientQueue: PacketQueue;
  private upstream: net.Socket | null = null;
  private lifecycle: Lifecycle = { phase: "handshake" };
  private gated: GatedConnection | null = null;
  private probe: ScopedLockProbe | null = null;
  private realThreadId: number | null = null;
  private readonly statements = new Map<number, string>();
  /** Commands waiting for the connection to be free (the ungated listener's own queue). */
  private readonly queue: Task[] = [];
  private inFlight: Task | null = null;
  private closing = false;

  constructor(options: {
    readonly id: number;
    readonly client: net.Socket;
    readonly socketPath: string;
    readonly password: () => string;
    readonly binding: ProxyBinding | null;
    readonly registry: ProxyRegistry | null;
  }) {
    this.id = options.id;
    this.client = options.client;
    this.socketPath = options.socketPath;
    this.password = options.password;
    this.binding = options.binding;
    this.registry = options.registry;
    this.client.setNoDelay(true);
    this.clientQueue = new PacketQueue(this.client);
    this.client.on("close", () => this.destroy());
    this.client.on("error", () => this.destroy());
  }

  /** Runs the handshake on both legs, then relays commands until either socket closes. */
  async open(): Promise<void> {
    let settleHandshake: () => void = () => {};
    if (this.binding !== null) {
      const handshake = new Promise<void>((resolve) => {
        settleHandshake = resolve;
      });
      try {
        const probe = this.binding.probe;
        this.probe = probe;
        this.gated = this.binding.gates.connection({
          serverId: () => (this.realThreadId === null ? undefined : String(this.realThreadId)),
          probe,
        });
        // No choice point runs while the connection is opening.
        this.binding.gates.track("connect " + this.gated.name, handshake);
      } catch {
        settleHandshake();
        this.destroy();
        return;
      }
    }

    try {
      const upstream = net.connect({ path: this.socketPath });
      upstream.setNoDelay(true);
      this.upstream = upstream;
      upstream.on("close", () => this.destroy());
      upstream.on("error", () => this.destroy());
      const upstreamQueue = new PacketQueue(upstream);

      const greeting = parseGreeting((await upstreamQueue.next()).payload);
      const capabilities = greetingCapabilities(greeting.capabilities);
      this.client.write(
        buildGreeting({
          serverVersion: greeting.serverVersion,
          connectionId: this.id,
          nonce: nonceFor(this.id),
          capabilities,
          charset: greeting.charset,
          status: greeting.status,
        }),
      );

      let responsePacket = await this.clientQueue.next();
      let response = parseClientHandshake(responsePacket.payload);
      if (response.kind === "ssl-request") {
        this.rejectClient(
          buildErr(
            nextSequence(responsePacket.seq),
            ER.ACCESS_DENIED,
            "08004",
            "MySQL proxy: TLS is not supported; connect without SSL",
          ),
        );
        return;
      }

      // A client that names a plugin we cannot check (sha256_password, mysql_clear_password, an
      // unknown one) is asked to switch to ours once, and the switched response is verified.
      if (response.authPluginName !== null && !VERIFIABLE_AUTH_PLUGINS.includes(response.authPluginName)) {
        this.client.write(
          buildAuthSwitchRequest(nextSequence(responsePacket.seq), PROXY_AUTH_PLUGIN, nonceFor(this.id)),
        );
        responsePacket = await this.clientQueue.next();
        response = { ...response, authPluginName: PROXY_AUTH_PLUGIN, authResponse: responsePacket.payload };
      }

      const mechanism = verifyClientAuth({
        password: this.password(),
        nonce: nonceFor(this.id),
        plugin: response.authPluginName ?? greeting.authPluginName,
        response: response.authResponse,
      });
      if (mechanism === null) {
        this.rejectClient(
          buildErr(
            nextSequence(responsePacket.seq),
            ER.ACCESS_DENIED,
            "28000",
            "Access denied for user '" + response.user + "'@'localhost' (using password: YES)",
          ),
        );
        return;
      }

      upstream.write(
        buildHandshakeResponse41(1, {
          capabilities: upstreamCapabilities(response.capabilities, capabilities),
          charset: response.charset,
          user: response.user,
          database: response.database,
          authPluginName: greeting.authPluginName,
          connectAttrs: response.connectAttrs,
        }),
      );

      let login = startUpstreamLogin("");
      while (login.phase === "authenticating") {
        const step = stepUpstreamLogin(login, await upstreamQueue.next());
        login = step.state;
        if (step.reply !== null) upstream.write(step.reply);
      }
      if (login.phase === "failed") {
        const error = login.error;
        this.rejectClient(buildErr(nextSequence(responsePacket.seq), error.errno, error.sqlState, error.message));
        return;
      }

      this.realThreadId = greeting.connectionId;
      if (this.probe !== null) await this.probe.track(String(this.realThreadId));
      // The client or the upstream may have closed while that track was in flight: the connection
      // is then already `closed`, and writing an OK or moving back to `commands` would break the
      // state machine (and, before the probe forgets a session, leak the thread id).
      if (this.closing || this.lifecycle.phase !== "handshake") return;
      const replySeq = nextSequence(responsePacket.seq);
      // A non-empty caching_sha2_password fast-auth login announces its success with
      // AuthMoreData(0x03) before the OK; libmysqlclient-based clients reject an immediate OK.
      if (mechanism === "caching_sha2_password") {
        this.client.write(encodePacket(replySeq, CACHING_SHA2_FAST_AUTH_SUCCESS));
      }
      this.client.write(
        buildOk(mechanism === "caching_sha2_password" ? nextSequence(replySeq) : replySeq, {
          status: login.ok.status,
          warnings: login.ok.warnings,
        }),
      );
      this.lifecycle = { phase: "commands" };
      upstreamQueue.attach((packet) => this.onUpstreamPacket(packet));
      this.clientQueue.attach((packet) => this.onClientPacket(packet));
    } catch {
      this.destroy();
    } finally {
      settleHandshake();
    }
  }

  /** The server's connection id for this relay's upstream session, once it logged in. */
  get serverThreadId(): number | null {
    return this.realThreadId;
  }

  /** Ends the connection: queued commands fail, the gates forget it, and the server rolls back. */
  destroy(): void {
    if (this.lifecycle.phase === "closed") return;
    this.lifecycle = { phase: "closed" };
    this.closing = true;
    this.registry?.remove(this);
    if (this.gated !== null) {
      this.gated.close(new Error(CONNECTION_CLOSING));
      if (this.realThreadId !== null) this.probe?.untrack(String(this.realThreadId));
    }
    for (const task of this.queue.splice(0)) task.state = "failed";
    // A command whose reply will never come still frees its connection in the gates.
    const inFlight = this.inFlight;
    this.inFlight = null;
    if (inFlight !== null && inFlight.state === "sent") {
      inFlight.state = "done";
      inFlight.finish("PROTOCOL_CONNECTION_LOST");
    }
    this.client.destroy();
    this.upstream?.destroy();
  }

  // --- commands -------------------------------------------------------------------------------

  private onClientPacket(packet: Packet): void {
    if (this.lifecycle.phase !== "commands" || this.closing) return;
    let command: Command;
    try {
      command = classifyCommand(packet.payload);
    } catch {
      this.destroy();
      return;
    }
    const task = this.makeTask(packet, command);
    if (this.gated !== null) this.submitGated(task);
    else this.submitDirect(task);
  }

  private makeTask(packet: Packet, command: Command): Task {
    let sql = command.sql;
    if (
      (command.command === COM.STMT_EXECUTE || command.command === COM.STMT_FETCH) &&
      command.statementId !== undefined
    ) {
      sql = this.statements.get(command.statementId) ?? sql;
    }
    let raw = packet.raw;
    if (command.kind === "gated" && command.command === COM.QUERY && sql !== undefined) {
      const rewritten = this.rewriteKill(sql);
      if (rewritten !== null) {
        raw = encodePacket(packet.seq, Buffer.concat([Buffer.from([COM.QUERY]), Buffer.from(rewritten, "utf8")]));
      }
    }
    const tracks = command.kind === "gated" || command.kind === "housekeeping";
    return {
      command,
      sequence: packet.seq,
      raw,
      sql,
      tracker: tracks ? new ResponseTracker(command) : null,
      reassert:
        command.command === COM.QUERY || command.command === COM.STMT_EXECUTE
          ? sql === undefined
            ? null
            : assignedTimeouts(sql)
          : null,
      localError: command.kind === "gated" && command.command === COM.QUERY && sql !== undefined ? this.killError(sql) : null,
      state: "queued",
      handle: null,
      finish: () => {},
      pendingCode: undefined,
      reassertTracker: null,
    };
  }

  /** A synthetic id the app read from our greeting names the connection that owns it (Effect's KILL). */
  private rewriteKill(sql: string): string | null {
    if (this.binding === null) return null;
    const code = withoutLeadingComments(sql);
    const match = KILL_STATEMENT.exec(code);
    if (match === null) return null;
    const id = Number(match[2]);
    if (id < SYNTHETIC_ID_BASE) return null;
    const target = this.registry?.lookup(id);
    if (target === undefined || target.realThreadId === null) return null;
    return match[1] + target.realThreadId + match[3];
  }

  /** A KILL naming an unknown or already-closed synthetic id never reaches a real session. */
  private killError(sql: string): LocalError | null {
    if (this.binding === null) return null;
    const match = KILL_STATEMENT.exec(withoutLeadingComments(sql));
    if (match === null) return null;
    const id = Number(match[2]);
    if (id < SYNTHETIC_ID_BASE) return null;
    const target = this.registry?.lookup(id);
    if (target !== undefined && target.realThreadId !== null) return null;
    return unknownThread(id);
  }

  private submitGated(task: Task): void {
    let handle: StatementHandle | undefined;
    let finished = false;
    let finishedCode: string | undefined;
    task.finish = (code?: string) => {
      if (handle === undefined) {
        finished = true;
        finishedCode = code;
      } else {
        handle.done(code);
      }
    };
    let submitted: StatementHandle;
    try {
      submitted = this.gated!.submit({
        sql: task.sql,
        gated: task.command.kind === "gated",
        send: () => this.sendTask(task),
        fail: () => this.failTask(task),
      });
    } catch {
      this.destroy();
      return;
    }
    handle = submitted;
    task.handle = submitted;
    if (finished) submitted.done(finishedCode);
  }

  private submitDirect(task: Task): void {
    this.queue.push(task);
    this.pump();
  }

  private pump(): void {
    if (this.gated !== null || this.inFlight !== null || this.closing) return;
    const task = this.queue.shift();
    if (task !== undefined) this.sendTask(task);
  }

  /** Sends one command upstream (or answers it locally when it has no upstream form). */
  private sendTask(task: Task): void {
    const upstream = this.upstream;
    if (this.lifecycle.phase !== "commands" || this.closing || upstream === null) {
      this.failTask(task);
      return;
    }
    this.inFlight = task;
    task.state = "sent";
    switch (task.command.kind) {
      case "refused":
        this.client.write(
          buildErr(
            nextSequence(task.sequence),
            ER.UNKNOWN_COM_ERROR,
            "08S01",
            "MySQL proxy: " + task.command.name + " is not supported",
          ),
        );
        this.finishTask(task);
        return;
      case "noreply":
        upstream.write(task.raw);
        if (task.command.command === COM.STMT_CLOSE && task.command.statementId !== undefined) {
          this.statements.delete(task.command.statementId);
        }
        this.finishTask(task);
        return;
      case "quit":
        // The quit goes out before the FIN, or the server answers ERR 1159 to a half-closed socket.
        this.closing = true;
        this.client.end();
        upstream.end(task.raw);
        this.finishTask(task);
        return;
      default:
        if (task.localError !== null) {
          this.client.write(
            buildErr(nextSequence(task.sequence), task.localError.errno, task.localError.sqlState, task.localError.message),
          );
          this.finishTask(task);
          return;
        }
        upstream.write(task.raw);
        return;
    }
  }

  private finishTask(task: Task, code?: string): void {
    if (task.state === "done" || task.state === "failed") return;
    task.state = "done";
    if (this.inFlight === task) this.inFlight = null;
    task.finish(code);
    if (this.gated === null) this.pump();
  }

  private failTask(task: Task): void {
    if (task.state === "done" || task.state === "failed") return;
    task.state = "failed";
    if (this.inFlight === task) this.inFlight = null;
  }

  // --- responses ------------------------------------------------------------------------------

  private onUpstreamPacket(packet: Packet): void {
    if (this.lifecycle.phase !== "commands" || this.closing) return;
    const task = this.inFlight;
    if (task === null) {
      this.destroy();
      return;
    }

    // The injected timeout re-assertion: swallowed, and the original command is reported done once
    // the server answered it.
    if (task.reassertTracker !== null) {
      let summary: ResponseSummary | null;
      try {
        summary = task.reassertTracker.push(packet);
      } catch {
        this.destroy();
        return;
      }
      if (summary !== null) {
        task.reassertTracker = null;
        this.finishTask(task, task.pendingCode);
      }
      return;
    }

    const tracker = task.tracker;
    if (tracker === null) {
      this.destroy();
      return;
    }
    let summary: ResponseSummary | null;
    try {
      summary = tracker.push(packet);
    } catch {
      this.destroy();
      return;
    }

    let code: string | undefined;
    let out = packet.raw;
    if (summary !== null && summary.kind === "err") {
      code = errorCode(summary.errno);
      if (task.handle !== null && task.handle.timedOut() && summary.errno === ER.QUERY_INTERRUPTED) {
        out = rewriteErr(packet, ER.LOCK_WAIT_TIMEOUT, "HY000", LOCK_WAIT_TIMEOUT_MESSAGE);
        code = "ER_LOCK_WAIT_TIMEOUT";
      }
    }
    this.client.write(out);

    if (summary === null) return;
    if (summary.kind === "prepared" && task.command.sql !== undefined) {
      this.statements.set(summary.statementId, task.command.sql);
    }
    // A successful reset closes every server-side statement on the session.
    if (summary.kind === "ok" && task.command.command === COM.RESET_CONNECTION) this.statements.clear();
    // Re-assert even when a later statement of a multi-statement query failed: the first one may
    // already have lowered the timer. Never inject a SET into a LOCAL INFILE request, which is
    // waiting for the client's file bytes.
    if (task.reassert !== null && summary.kind !== "local-infile") {
      this.startReassert(task, code);
      return;
    }
    this.finishTask(task, code);
  }

  /** Re-asserts the max lock timeouts upstream after a statement lowered them, before reporting done. */
  private startReassert(task: Task, code: string | undefined): void {
    const sql = "SET " + SESSION_MAX_TIMEOUTS + (task.reassert?.global === true ? ", " + GLOBAL_MAX_TIMEOUTS : "");
    const payload = Buffer.concat([Buffer.from([COM.QUERY]), Buffer.from(sql, "utf8")]);
    task.pendingCode = code;
    task.reassertTracker = new ResponseTracker(classifyCommand(payload));
    this.upstream?.write(encodePacket(0, payload));
  }

  /** Fails the client-side handshake with a protocol error and closes both legs politely. */
  private rejectClient(errorPacket: Buffer): void {
    this.closing = true;
    this.client.end(errorPacket);
    this.upstream?.end();
  }
}

type Lifecycle =
  | { readonly phase: "handshake" }
  | { readonly phase: "commands" }
  | { readonly phase: "closed" };

/** One command (or the injected re-assertion) as the relay follows it to its end. */
interface Task {
  readonly command: Command;
  readonly sequence: number;
  readonly raw: Buffer;
  readonly sql: string | undefined;
  readonly tracker: ResponseTracker | null;
  readonly reassert: TimeoutScope | null;
  readonly localError: LocalError | null;
  state: "queued" | "sent" | "done" | "failed";
  handle: StatementHandle | null;
  finish(code?: string): void;
  pendingCode: string | undefined;
  reassertTracker: ResponseTracker | null;
}

interface ProxyRegistry {
  lookup(id: number): RelayConnection | undefined;
  remove(connection: RelayConnection): void;
}

/** A loopback listener; one per trial (gated) and one for admin work (ungated). */
export class MysqlProxyListener implements ProxyRegistry {
  private readonly options: ProxyListenerOptions;
  private readonly server: net.Server;
  private readonly live = new Map<number, RelayConnection>();
  private trial: ProxyBinding | null = null;
  private nextIndex = 0;
  private portValue: number | null = null;

  constructor(options: ProxyListenerOptions) {
    this.options = options;
    this.server = net.createServer({ allowHalfOpen: false }, (socket) => this.accept(socket));
    this.server.on("error", () => {});
  }

  /** Listens on 127.0.0.1:0 and resolves its stable port. */
  listen(): Promise<number> {
    return new Promise<number>((resolve, reject) => {
      const failed = (error: Error): void => reject(error);
      this.server.once("error", failed);
      this.server.listen(0, "127.0.0.1", () => {
        this.server.off("error", failed);
        const address = this.server.address();
        if (address === null || typeof address === "string") {
          reject(new Error("MysqlProxy: the listener has no port"));
          return;
        }
        this.portValue = address.port;
        resolve(address.port);
      });
    });
  }

  /** The port the listener bound; throws before `listen`. */
  get port(): number {
    if (this.portValue === null) throw new Error("MysqlProxy: call listen() first");
    return this.portValue;
  }

  /** Binds a trial: connections are accepted and numbered from the synthetic base in accept order. */
  beginTrial(binding: ProxyBinding): void {
    if (!this.options.gated) throw new Error("MysqlProxy: the admin listener has no trial");
    this.trial = binding;
    this.nextIndex = 0;
  }

  /**
   * Refuses new connections and closes the trial's live ones, returning the upstream sessions it
   * closed so the server can wait until they are really gone (a socket close is not instant).
   */
  endTrial(): readonly number[] {
    this.trial = null;
    this.nextIndex = 0;
    const sessions: number[] = [];
    for (const connection of [...this.live.values()]) {
      const threadId = connection.serverThreadId;
      if (threadId !== null) sessions.push(threadId);
      connection.destroy();
    }
    this.live.clear();
    return sessions;
  }

  /** Stops listening and closes every live connection (idempotent). */
  async close(): Promise<void> {
    this.endTrial();
    if (this.portValue === null) return;
    this.portValue = null;
    await new Promise<void>((resolve) => this.server.close(() => resolve()));
  }

  lookup(id: number): RelayConnection | undefined {
    return this.live.get(id);
  }

  remove(connection: RelayConnection): void {
    if (this.live.get(connection.id) === connection) this.live.delete(connection.id);
  }

  private accept(socket: net.Socket): void {
    if (this.options.gated && this.trial === null) {
      socket.destroy();
      return;
    }
    let socketPath: string;
    try {
      socketPath = this.options.socketPath();
    } catch {
      socket.destroy();
      return;
    }
    const id = SYNTHETIC_ID_BASE + ++this.nextIndex;
    const connection = new RelayConnection({
      id,
      client: socket,
      socketPath,
      password: this.options.password,
      binding: this.options.gated ? this.trial : null,
      // Every connection is registered so destroy() can remove it; only a gated one rewrites KILLs.
      registry: this,
    });
    this.live.set(id, connection);
    void connection.open().catch(() => connection.destroy());
  }
}

/** Reassembles packets and delivers them to a one-at-a-time waiter, then to a listener. */
class PacketQueue {
  private readonly socket: net.Socket;
  private readonly parser = new PacketReader();
  private readonly packets: Packet[] = [];
  private readonly waiters: Array<{ readonly resolve: (packet: Packet) => void; readonly reject: (error: Error) => void }> = [];
  private listener: ((packet: Packet) => void) | null = null;
  private failure: Error | null = null;

  constructor(socket: net.Socket) {
    this.socket = socket;
    socket.on("data", (chunk: Buffer) => this.feed(chunk));
    socket.on("error", (error: Error) => this.fail(error));
    socket.on("close", () => this.fail(new Error(CONNECTION_CLOSING)));
  }

  /** The next packet, waiting for one if none is buffered. */
  next(): Promise<Packet> {
    const packet = this.packets.shift();
    if (packet !== undefined) return Promise.resolve(packet);
    if (this.failure !== null) return Promise.reject(this.failure);
    return new Promise<Packet>((resolve, reject) => this.waiters.push({ resolve, reject }));
  }

  /** Delivers every buffered packet and all later ones to `listener`. */
  attach(listener: (packet: Packet) => void): void {
    this.listener = listener;
    for (const packet of this.packets.splice(0)) listener(packet);
  }

  private feed(chunk: Buffer): void {
    if (this.failure !== null) return;
    let packets: Packet[];
    try {
      packets = this.parser.push(chunk);
    } catch (error) {
      this.fail(error instanceof Error ? error : new Error(String(error)));
      this.socket.destroy();
      return;
    }
    for (const packet of packets) this.deliver(packet);
  }

  private deliver(packet: Packet): void {
    if (this.listener !== null) {
      this.listener(packet);
      return;
    }
    const waiter = this.waiters.shift();
    if (waiter !== undefined) waiter.resolve(packet);
    else this.packets.push(packet);
  }

  private fail(error: Error): void {
    if (this.failure === null) this.failure = error;
    for (const waiter of this.waiters.splice(0)) waiter.reject(error);
  }
}