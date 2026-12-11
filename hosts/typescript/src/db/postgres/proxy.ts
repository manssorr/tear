import { createHash, randomBytes, timingSafeEqual } from "node:crypto";
import net from "node:net";
import { raw } from "../../system/raw.ts";
import type { DbGates } from "../gates.ts";
import type { GatedConnection, StatementHandle } from "../types.ts";
import { ExtendedBatches, type BatchChange, type UnitSubmission, type ExtendedUnit } from "./extended.ts";
import type { ScopedLockProbe } from "./probe.ts";
import {
  MessageFramer,
  ProtocolError,
  buildAuthenticationCleartextPassword,
  buildBackendKeyData,
  buildErrorResponse,
  buildNegotiateProtocolVersion,
  buildQuery,
  buildStartupMessage,
  buildTerminate,
  readAuthentication,
  readBackendKeyData,
  readErrorResponse,
  readParameterStatus,
  readPasswordMessage,
  readQuery,
  readReadyForQuery,
  readStartupPacket,
  rewriteErrorResponse,
  type BackendKey,
  type MessageSpan,
  type StartupParameter,
  type TransactionStatus,
} from "./protocol.ts";
import { isTimeoutTrigger, splitStatements, watchedTimeout, WATCHED_TIMEOUTS } from "./sql.ts";

const SYNTHETIC_PID_BASE = 2 ** 30;
const REFUSE_ENCRYPTION = Buffer.from("N");
const MAX_PASSWORD_MESSAGE = 10_000;
// Ring 3: this bounds a client or a server that never finishes the startup, outside the schedule.
const STARTUP_DEADLINE_MS = 30_000;

/** One plain `SET` for each watched timeout the server knows: a `SELECT` would take a snapshot. */
function timeoutAssert(serverMajor: number): string {
  return Array.from(WATCHED_TIMEOUTS)
    .filter((name) => name !== "transaction_timeout" || serverMajor >= 17)
    .map((name) => "SET " + name + " = 0")
    .join("; ");
}

// PostgreSQL splits options on ASCII whitespace and uses backslash to escape the next
// byte. Keep the original spelling of options that survive so escaped values stay intact.
function stripTimeoutOptions(options: string): string {
  const tokens = options.match(/(?:\\[\s\S]?|[^\\ \t\r\n\f\v])+/g) ?? [];
  const unescape = (token: string) => token.replace(/\\([\s\S])/g, "$1");
  const kept: string[] = [];

  for (let i = 0; i < tokens.length; i++) {
    const flag = unescape(tokens[i]);
    const next = flag === "-c" && i + 1 < tokens.length ? tokens[i + 1] : undefined;
    const assignment = next !== undefined ? unescape(next)
      : flag.startsWith("-c") || flag.startsWith("--") ? flag.slice(2)
      : "";
    const equals = assignment.indexOf("=");
    if (equals === -1 || !watchedTimeout(assignment.slice(0, equals))) {
      kept.push(tokens[i]);
      if (next !== undefined) kept.push(next);
    }
    if (next !== undefined) i++;
  }

  return kept.join(" ");
}

function upstreamParameters(parameters: readonly StartupParameter[]): StartupParameter[] {
  const forwarded: StartupParameter[] = [];
  for (const [name, value] of parameters) {
    if (name.startsWith("_pq_.") || watchedTimeout(name)) continue;
    if (name === "options") {
      const options = stripTimeoutOptions(value);
      if (options !== "") forwarded.push([name, options]);
    } else {
      forwarded.push([name, value]);
    }
  }
  return forwarded;
}

function digest(password: string): Buffer {
  return createHash("sha256").update(password).digest();
}

/** Collects only the messages whose contents the relay needs before it forwards them. */
class WholeMessage {
  private parts: Buffer[] = [];

  push(span: MessageSpan): Buffer | undefined {
    if (span.header !== undefined) this.parts.push(span.header);
    if (span.body.length > 0) this.parts.push(span.body);
    if (!span.end) return undefined;
    const message = Buffer.concat(this.parts, span.length + 1);
    this.parts = [];
    return message;
  }
}

export interface PostgresProxyOptions {
  readonly socketPath: string;
  readonly user: string;
  readonly database: string;
  readonly password: string;
  /** Real ms from accept to the end of the startup. Defaults to 30,000. */
  readonly startupDeadlineMs?: number;
  /** Ends these backends on the owned server, and resolves after their exit. */
  readonly retireBackends?: (pids: readonly number[]) => Promise<void>;
}

/** What the connections of one trial are registered with. */
export type PostgresProxyBinding =
  | { readonly gates: DbGates; readonly probe: Omit<ScopedLockProbe, "stopInterrupts"> }
  | { readonly gates?: undefined; readonly probe?: Pick<ScopedLockProbe, "track" | "untrack"> };

/** A unit that waits for its turn: a batch with its steps, or a simple `Query`. */
interface QueuedUnit {
  readonly message: Buffer;
  readonly steps?: ExtendedUnit["steps"];
  /** What the gates get for a `Query`. Absent on an ungated listener. */
  readonly query?: UnitSubmission;
}

interface QueryUnit {
  state: "parked" | "sent" | "awaiting-interrupt";
  /** The changes of its batch that the server did not confirm yet, in message order. */
  readonly changes: BatchChange[];
  readonly timeoutTrigger: boolean;
  handle?: StatementHandle;
  error?: string;
}

interface RelayPhase {
  readonly kind: "relay";
  readonly upstream: net.Socket;
  readonly realKey: BackendKey;
  status: TransactionStatus;
  ready: boolean;
  readonly serverMajor: number;
  needsTimeoutAssert: boolean;
  /** The proxy's own assert. Set while it is at the server. */
  asserted?: {
    /** The messages that are not part of its reply, for the client. */
    readonly held: Buffer[];
    /** Gets the server's bytes that the client did not get, as they arrived. */
    readonly done: (rest: Buffer) => void;
    release?: () => void;
  };
  unit?: QueryUnit;
  gated?: GatedConnection;
}

type Phase =
  | { kind: "startup"; bytes: Buffer }
  | { kind: "password"; packet: Buffer }
  | { kind: "upstream-startup"; upstream: net.Socket; realKey?: BackendKey; serverMajor?: number }
  | RelayPhase
  | { kind: "closed" };

class RelayConnection {
  private phase: Phase = { kind: "startup", bytes: Buffer.alloc(0) };
  private readonly frontend = new MessageFramer();
  private backend = new MessageFramer();
  private readonly frontendMessage = new WholeMessage();
  private readonly backendMessage = new WholeMessage();
  private readonly queued: QueuedUnit[] = [];
  private readonly batches = new ExtendedBatches();
  /** Whether the client got only a part of the last backend message. */
  private partialReply = false;
  private readonly client: net.Socket;
  private readonly options: PostgresProxyOptions;
  private readonly passwordDigest: Buffer;
  private readonly syntheticPid: number;
  private readonly binding: PostgresProxyBinding;
  /** Keeps an untrack that has not returned, so that the listener can wait for it. */
  private readonly leaving: (untracked: Promise<void>) => void;
  private startupDeadline: ReturnType<typeof raw.setTimeout> | undefined;
  /** The backend that the probe watches for this connection. */
  private tracked: string | undefined;
  /** The client is gone, and the upstream stays until its backend exits. */
  private left = false;
  /** Ends the gates' wait for that exit. */
  private exited: (() => void) | undefined;
  private readonly gone: () => void;
  private readonly confirmExit: (pid: number) => Promise<void> | undefined;

  constructor(
    client: net.Socket,
    options: PostgresProxyOptions,
    passwordDigest: Buffer,
    syntheticPid: number,
    binding: PostgresProxyBinding,
    leaving: (untracked: Promise<void>) => void,
    gone: () => void,
    confirmExit: (pid: number) => Promise<void> | undefined,
  ) {
    this.gone = gone;
    this.confirmExit = confirmExit;
    this.client = client;
    this.binding = binding;
    this.leaving = leaving;
    const startupMs = options.startupDeadlineMs ?? STARTUP_DEADLINE_MS;
    this.startupDeadline = raw.setTimeout(
      () => this.fatal("08006", "the startup did not complete in " + startupMs + " ms"),
      startupMs,
    );
    this.options = options;
    this.passwordDigest = passwordDigest;
    this.syntheticPid = syntheticPid;
    this.client.setNoDelay(true);
    this.client.on("data", (chunk: Buffer) => this.onClientData(chunk));
    this.client.on("drain", () => {
      const phase = this.phase;
      if (phase.kind !== "relay" || phase.ready) this.upstream()?.resume();
    });
    this.client.on("end", () => this.leave());
    this.client.on("error", () => this.leave());
    this.client.on("close", () => this.leave());
  }

  destroy(backendExit?: Promise<void>): void {
    this.stopUpstream(backendExit);
    this.client.destroy();
  }

  /** Whether nothing of the upstream is left. */
  get closed(): boolean {
    return this.phase.kind === "closed";
  }

  /** The real process id of this connection's backend, as soon as startup reports it. */
  get backendPid(): number | undefined {
    const phase = this.phase;
    return phase.kind === "relay" || phase.kind === "upstream-startup" ? phase.realKey?.processId : undefined;
  }

  private upstream(): net.Socket | undefined {
    const phase = this.phase;
    if (phase.kind === "upstream-startup" || phase.kind === "relay") return phase.upstream;
    return undefined;
  }

  private stopUpstream(backendExit?: Promise<void>): void {
    const phase = this.phase;
    if (phase.kind === "closed") return;
    const upstream = this.upstream();
    const pid = this.backendPid;
    this.phase = { kind: "closed" };
    if (phase.kind === "relay") {
      phase.asserted?.release?.();
      phase.gated?.close(new Error("tear: PostgreSQL connection closed"));
      // A unit awaiting the interrupt already got its result. A sent unit may never get one.
      const { unit } = phase;
      unit?.handle?.done(unit.state === "awaiting-interrupt" ? unit.error : unit.error ?? "08006");
    }
    this.queued.length = 0;
    this.batches.clear();
    raw.clearTimeout(this.startupDeadline);
    if (this.tracked !== undefined) {
      this.leaving(this.binding.probe!.untrack(this.tracked));
      this.tracked = undefined;
    }
    upstream?.destroy();
    const released = () => {
      if (phase.kind === "relay" && phase.gated !== undefined) this.binding.gates?.locksReleased();
      this.exited?.();
    };
    const confirmed = backendExit ?? (pid === undefined ? undefined : this.confirmExit(pid));
    if (confirmed === undefined) {
      released();
    } else {
      // A socket we destroyed cannot tell us the backend exited. Hold choices until the
      // admin connection confirms it, even if the connection had no statement in flight.
      const pending = confirmed.then(released, () => this.exited?.());
      if (this.exited === undefined && phase.kind === "relay" && phase.gated !== undefined) {
        void this.binding.gates?.track(phase.gated.name + ": retire", pending);
      }
    }
    this.gone();
  }

  /**
   * The client ended its connection. The server does not stop a statement for that: it runs the
   * sent unit to its end, and the backend holds its locks until it exits. A gated connection stays,
   * so that the gates see both: first the unit in flight, then the exit as I/O they wait for.
   */
  private leave(): void {
    const phase = this.phase;
    if (phase.kind !== "relay" || phase.gated === undefined) {
      this.destroy();
      return;
    }
    if (this.left) return;
    this.left = true;
    phase.asserted?.release?.();
    this.queued.length = 0;
    // Fails the units that the gates did not send.
    phase.gated.close(new Error("tear: PostgreSQL connection closed"));
    this.client.end(() => this.client.destroy());
    phase.upstream.resume();
    if (phase.unit === undefined || phase.unit.state === "parked") this.terminate(phase);
  }

  /** Ends the backend, and holds each choice until it exited. */
  private terminate(phase: RelayPhase): void {
    const exit = new Promise<void>((resolve) => (this.exited = resolve));
    void this.binding.gates?.track(phase.gated!.name + ": disconnect", exit);
    // No end() here: Bun then closes the socket without a wait for the server. The backend closes it
    // when it exits. The owned server also confirms the exit before releasing the gates.
    phase.upstream.write(buildTerminate());
  }

  /** Finish pending writes to the client, then close both halves of its socket. */
  private finish(): void {
    if (this.phase.kind === "closed") return;
    this.stopUpstream();
    this.client.end(() => this.client.destroy());
  }

  private fatal(code: string, message: string): void {
    if (this.phase.kind === "closed") return;
    // Inside a backend message the client would read the FATAL as part of that message.
    if (this.partialReply) {
      this.destroy();
      return;
    }
    this.client.write(buildErrorResponse({ severity: "FATAL", code, message: "tear: " + message }));
    this.finish();
  }

  private onClientData(chunk: Buffer): void {
    try {
      if (this.phase.kind === "startup") {
        const remainder = this.readStartup(chunk);
        if (remainder === undefined) return;
        chunk = remainder;
      }
      if (this.phase.kind === "closed") return;
      for (const span of this.frontend.push(chunk)) {
        this.onFrontendSpan(span);
        if (this.client.writableEnded || this.left) return;
      }
    } catch (error) {
      // A framer can accept later chunks after a ProtocolError. Never reuse it.
      if (error instanceof ProtocolError) this.fatal("08P01", error.message);
      else this.destroy();
    }
  }

  private readStartup(chunk: Buffer): Buffer | undefined {
    const phase = this.phase;
    if (phase.kind !== "startup") return;
    let bytes = Buffer.concat([phase.bytes, chunk]);

    for (;;) {
      const result = readStartupPacket(bytes);
      if (result === undefined) {
        phase.bytes = bytes;
        return;
      }
      const { packet, end } = result;
      bytes = bytes.subarray(end);
      if (packet.kind === "SSLRequest" || packet.kind === "GSSENCRequest") {
        this.client.write(REFUSE_ENCRYPTION);
        continue;
      }
      if (packet.kind !== "StartupMessage" || packet.major !== 3) {
        this.fatal("0A000", "unsupported PostgreSQL startup packet");
        return;
      }

      const { parameters } = packet;
      const values = new Map(parameters);
      if (values.has("replication")) {
        this.fatal("0A000", "replication is not supported");
        return;
      }
      if ((values.get("database") || values.get("user")) !== this.options.database) {
        this.fatal("3D000", "this listener accepts only database " + this.options.database);
        return;
      }
      if (values.get("user") !== this.options.user) {
        this.fatal("28000", "this listener accepts only role " + this.options.user);
        return;
      }

      const reserved = parameters.map(([name]) => name).filter((name) => name.startsWith("_pq_."));
      if (packet.minor > 0 || reserved.length > 0) {
        this.client.write(buildNegotiateProtocolVersion(0, reserved));
      }
      this.phase = { kind: "password", packet: buildStartupMessage(upstreamParameters(parameters)) };
      this.client.write(buildAuthenticationCleartextPassword());
      return bytes;
    }
  }

  private onFrontendSpan(span: MessageSpan): void {
    const phase = this.phase;
    if (phase.kind === "password") {
      if (span.type !== "p") throw new ProtocolError("expected PasswordMessage");
      if (span.length > MAX_PASSWORD_MESSAGE) throw new ProtocolError("PasswordMessage is too long");
      const message = this.frontendMessage.push(span);
      if (message === undefined) return;
      const supplied = readPasswordMessage(message.subarray(5));
      // Both inputs have the same fixed size regardless of the password lengths.
      if (!timingSafeEqual(this.passwordDigest, digest(supplied))) {
        this.fatal("28P01", "password authentication failed");
        return;
      }
      this.openUpstream(phase.packet);
      return;
    }

    if (phase.kind !== "upstream-startup" && phase.kind !== "relay") return;
    switch (span.type) {
      case "X":
        if (span.length !== 4) throw new ProtocolError("invalid Terminate length");
        this.leave();
        break;
      case "Q": {
        const message = this.frontendMessage.push(span);
        if (message === undefined) break;
        if (this.batches.open) {
          this.fatal("0A000", "a simple Query inside an extended batch is not supported; send Sync first");
          break;
        }
        let query: QueuedUnit["query"];
        if (this.binding.gates !== undefined) {
          const sql = readQuery(message.subarray(5));
          const statements = splitStatements(sql);
          const timeoutTrigger = statements.some(isTimeoutTrigger);
          if (timeoutTrigger && statements.length > 1) {
            this.fatal("0A000", "a multi-statement Query with a timeout trigger is not supported; send the SET as its own query");
            break;
          }
          query = { sql, gated: statements.length > 0, timeoutTrigger };
        }
        this.enqueue({ message, query });
        break;
      }
      case "P":
      case "B":
      case "D":
      case "E":
      case "C": {
        const message = this.frontendMessage.push(span);
        if (message !== undefined) this.batches.add(span.type, message);
        break;
      }
      case "S": {
        const sync = this.frontendMessage.push(span);
        if (sync === undefined) break;
        this.enqueue(this.batches.end(sync));
        break;
      }
      default:
        this.fatal("0A000", "only Query, Parse, Bind, Describe, Execute, Close, Sync and Terminate messages are supported");
    }
  }

  private enqueue(unit: QueuedUnit): void {
    this.queued.push(unit);
    this.sendNext();
  }

  private openUpstream(packet: Buffer): void {
    const upstream = net.connect({ path: this.options.socketPath });
    this.phase = { kind: "upstream-startup", upstream };
    upstream.once("connect", () => upstream.write(packet));
    upstream.on("data", (chunk: Buffer) => this.onUpstreamData(chunk));
    upstream.on("error", () => {
      if (this.phase.kind === "upstream-startup") this.fatal("08006", "could not connect to the owned server");
      else this.finish();
    });
    upstream.on("close", () => this.finish());
  }

  private sendNext(): void {
    const phase = this.phase;
    if (phase.kind !== "relay" || !phase.ready || this.left || phase.unit !== undefined || phase.asserted !== undefined) return;
    // Only the free connection can re-assert. In particular, a late cancel must have returned.
    // In status E, an idle timeout can still fire until the client rolls back.
    if (phase.needsTimeoutAssert && phase.status !== "E") {
      if (this.partialReply) return;
      phase.needsTimeoutAssert = false;
      this.assertTimeouts(phase, (rest) => this.onUpstreamData(rest));
      return;
    }
    const next = this.queued.shift();
    if (next === undefined) return;
    const { message, steps, query } = next;

    // No unit is in flight now, so the batch is read against what the server holds.
    const batch = steps !== undefined && phase.gated !== undefined ? this.batches.submission(steps) : undefined;
    if (batch?.unsafeAfterTimeoutTrigger) {
      this.fatal("0A000", "an extended batch runs another statement that can wait or change a savepoint after a timeout trigger; " +
        "send the SET in its own batch, with its own Sync");
      return;
    }
    const submission = query ?? batch;
    const changes = steps?.filter((step): step is BatchChange => step.type !== "E") ?? [];
    const unit: QueryUnit = { state: "parked", changes, timeoutTrigger: submission?.timeoutTrigger ?? false };
    const send = () => {
      unit.state = "sent";
      phase.upstream.write(message);
    };
    phase.unit = unit;
    if (phase.gated === undefined || submission === undefined) {
      send();
    } else {
      unit.handle = phase.gated.submit({
        sql: submission.sql,
        gated: submission.gated,
        canWaitOnLock: submission.canWaitOnLock,
        send,
        fail: () => {
          if (this.phase === phase && !this.left) this.destroy();
        },
      });
    }
  }

  /**
   * Sends the proxy's own `Query` that sets each watched timeout to 0. Call it only when no unit is
   * at the server, and send none before `done` runs. `done` must pass `rest` to `onUpstreamData`.
   */
  private assertTimeouts(phase: RelayPhase, done: (rest: Buffer) => void): void {
    const asserted: NonNullable<RelayPhase["asserted"]> = { held: [], done };
    phase.asserted = asserted;
    if (phase.gated !== undefined) {
      const pending = new Promise<void>((resolve) => { asserted.release = resolve; });
      void this.binding.gates?.track(phase.gated.name + ": timeout assert", pending);
    }
    // A simple Query discards any unnamed statement and portal the client kept across Sync.
    phase.upstream.write(buildQuery(timeoutAssert(phase.serverMajor)));
  }

  /** The reply to the assert. The client gets none of it. */
  private onAssertReply(phase: RelayPhase, chunk: Buffer): void {
    try {
      for (const span of this.backend.push(chunk)) {
        const message = this.backendMessage.push(span);
        if (message === undefined) continue;
        const body = message.subarray(5);
        if (span.type === "E") {
          const fields = new Map(readErrorResponse(body).map(({ type, value }) => [type, value]));
          const reason = fields.get("M") + " (" + fields.get("C") + ")";
          this.fatal("08006", "could not set the session timeouts to 0: " + reason);
          return;
        }
        if (span.type === "Z") {
          phase.status = readReadyForQuery(body);
          const { held, done, release } = phase.asserted!;
          phase.asserted = undefined;
          release?.();
          // The framer read the whole chunk. Start again at this message boundary.
          this.backend = new MessageFramer();
          done(Buffer.concat([...held, chunk.subarray(span.body.byteOffset + span.body.length - chunk.byteOffset)]));
          return;
        }
        // A ParameterStatus or a notice can arrive at any time.
        if (span.type !== "C") phase.asserted!.held.push(message);
      }
    } catch {
      this.fatal("08006", "could not read the reply to the session timeout assert");
    }
  }

  /** Between the upstream startup and the client's `ReadyForQuery`: the assert, then the probe. */
  private startSession(phase: RelayPhase, writes: Buffer[]): void {
    const admit = (rest: Buffer = Buffer.alloc(0)) => {
      raw.clearTimeout(this.startupDeadline);
      if (this.binding.probe === undefined) this.deliver(writes, false);
      else this.register(writes, rest);
    };
    // Only the gated listener has gates. Admin and setup sessions keep the server's settings.
    if (this.binding.gates === undefined) admit();
    else this.assertTimeouts(phase, admit);
  }

  private onUpstreamData(chunk: Buffer): void {
    if (this.phase.kind === "closed") return;
    if (this.phase.kind === "relay" && this.phase.asserted !== undefined) {
      this.onAssertReply(this.phase, chunk);
      return;
    }
    const writes: Buffer[] = [];
    let close = false;
    let partial = this.partialReply;
    const starting = this.phase.kind === "upstream-startup";
    try {
      for (const span of this.backend.push(chunk)) {
        switch (span.type) {
          case "G":
          case "H":
          case "W":
            writes.push(buildErrorResponse({ severity: "FATAL", code: "0A000", message: "tear: COPY is not supported" }));
            close = true;
            break;
          case "R":
          case "S":
          case "K":
          case "Z":
          case "E": {
            const message = this.backendMessage.push(span);
            if (message === undefined) break;
            const reply = this.inspectReply(span.type, message);
            writes.push(reply.message);
            close = reply.fatal;
            break;
          }
          default:
            if (span.header !== undefined) writes.push(span.header);
            if (span.body.length > 0) writes.push(span.body);
            partial = !span.end;
            // ParseComplete, BindComplete and CloseComplete confirm the changes in order.
            if (span.end && (span.type === "1" || span.type === "2" || span.type === "3")) this.confirmChange();
        }
        if (close) break;
      }
    } catch {
      // The upstream stream might already end in a partial frame. Close without injecting bytes.
      close = true;
    }
    this.partialReply = partial;
    if (!close && starting && this.phase.kind === "relay") this.startSession(this.phase, writes);
    else this.deliver(writes, close);
  }

  private confirmChange(): void {
    const change = this.phase.kind === "relay" ? this.phase.unit?.changes.shift() : undefined;
    if (change !== undefined) this.batches.commit(change);
  }

  /** Holds the first ReadyForQuery, and each queued unit, until the probe watches the backend. */
  private register(writes: Buffer[], rest: Buffer): void {
    const phase = this.phase;
    const { binding } = this;
    if (phase.kind !== "relay" || binding.probe === undefined) return;
    phase.upstream.pause();
    const serverId = String(phase.realKey.processId);
    this.tracked = serverId;
    void binding.probe.track(serverId).then(() => {
      if (this.phase !== phase) return;
      if (binding.gates !== undefined) {
        phase.gated = binding.gates.connection({ serverId: () => serverId, probe: binding.probe });
      }
      phase.ready = true;
      phase.upstream.resume();
      this.deliver(writes, false);
      // Before the stream gives new data: what the server sent behind the assert's reply.
      this.onUpstreamData(rest);
    }).catch(() => this.fatal("08006", "could not register the backend for lock waits"));
  }

  private deliver(writes: Buffer[], close: boolean): void {
    // Coalesce at most one read's spans, not a result. Forward large bodies in pieces.
    if (writes.length > 0 && !this.left) {
      const bytes = writes.length === 1 ? writes[0] : Buffer.concat(writes);
      if (!this.client.write(bytes)) this.upstream()?.pause();
    }
    if (close) this.finish();
    else this.sendNext();
  }

  private endUnit(phase: RelayPhase, unit: QueryUnit): void {
    const complete = () => {
      phase.needsTimeoutAssert ||= unit.timeoutTrigger;
      phase.unit = undefined;
      // Before `done`, so that the gates make no choice between the two.
      if (this.left) this.terminate(phase);
      unit.handle?.done(unit.error);
    };
    const { binding } = this;
    const interrupt = binding.gates !== undefined && unit.handle?.timedOut()
      ? binding.probe.pendingInterrupt(String(phase.realKey.processId))
      : undefined;
    if (interrupt === undefined) {
      complete();
      return;
    }

    // Forward ReadyForQuery, but keep the next unit queued until the monitor answers. The
    // statement can finish successfully while the cancel is still on its way.
    unit.state = "awaiting-interrupt";
    void interrupt.then(() => {
      if (this.phase !== phase) return;
      complete();
      this.sendNext();
    }, () => {
      if (this.phase === phase) this.destroy();
    });
  }

  private inspectReply(type: string, message: Buffer): { message: Buffer; fatal: boolean } {
    const phase = this.phase;
    const body = message.subarray(5);
    switch (type) {
      case "R":
        if (phase.kind !== "upstream-startup" || readAuthentication(body) !== 0) {
          return {
            message: buildErrorResponse({ severity: "FATAL", code: "08006", message: "tear: the owned server must use trust authentication" }),
            fatal: true,
          };
        }
        break;
      case "S": {
        const [name, value] = readParameterStatus(body);
        if (phase.kind === "upstream-startup" && name === "server_version") phase.serverMajor = parseInt(value, 10);
        break;
      }
      case "K":
        if (phase.kind !== "upstream-startup") throw new ProtocolError("unexpected BackendKeyData");
        phase.realKey = readBackendKeyData(body);
        message = buildBackendKeyData({ processId: this.syntheticPid, secret: randomBytes(4).readInt32BE() });
        break;
      case "Z": {
        const status = readReadyForQuery(body);
        if (phase.kind === "upstream-startup" && phase.realKey !== undefined) {
          this.phase = {
            kind: "relay", upstream: phase.upstream, realKey: phase.realKey, status,
            ready: this.binding.probe === undefined, serverMajor: phase.serverMajor ?? 0,
            needsTimeoutAssert: false,
          };
        } else if (phase.kind === "relay") {
          phase.status = status;
          const unit = phase.unit;
          if (unit?.state === "sent") this.endUnit(phase, unit);
        } else {
          throw new ProtocolError("ReadyForQuery without BackendKeyData");
        }
        break;
      }
      case "E": {
        const fields = readErrorResponse(body);
        let code = fields.find(({ type }) => type === "C")?.value;
        if (phase.kind === "relay" && phase.unit?.state === "sent") {
          if (code === "57014" && phase.unit.handle?.timedOut()) {
            code = "55P03";
            message = rewriteErrorResponse(body, code, "canceling statement due to lock timeout");
          }
          phase.unit.error ??= code;
        }
        const severity = fields.find(({ type }) => type === "V") ?? fields.find(({ type }) => type === "S");
        if (phase.kind === "upstream-startup" && code === "53300") {
          const reason = fields.find(({ type }) => type === "M")?.value;
          message = buildErrorResponse({
            severity: "FATAL",
            code: "53300",
            message: "tear: the owned server has no free connection slot (" + reason + "). " +
              "Open fewer connections in a trial, or raise max_connections with postgresArgs.",
          });
        }
        return { message, fatal: severity?.value === "FATAL" || severity?.value === "PANIC" };
      }
    }
    return { message, fatal: false };
  }
}

/** A loopback listener for one database and one role on the owned server. */
export class PostgresProxyListener {
  private readonly server: net.Server;
  private readonly connections = new Set<RelayConnection>();
  private nextPid = SYNTHETIC_PID_BASE;
  private listening: Promise<number> | undefined;
  private closing: Promise<void> | undefined;
  /** Undefined while no trial is open: the listener then refuses each connection. */
  private binding: PostgresProxyBinding | undefined = {};
  private readonly leaving = new Set<Promise<void>>();
  private readonly retireBackends: PostgresProxyOptions["retireBackends"];
  private retirementError: unknown;

  constructor(options: PostgresProxyOptions) {
    this.retireBackends = options.retireBackends;
    const passwordDigest = digest(options.password);
    this.server = net.createServer({ allowHalfOpen: true }, (socket) => {
      const binding = this.binding;
      if (binding === undefined || this.closing !== undefined || this.nextPid > 0x7fff_ffff) {
        socket.destroy();
        return;
      }
      let socketClosed = false;
      const relay: RelayConnection = new RelayConnection(
        socket,
        options,
        passwordDigest,
        this.nextPid++,
        binding,
        (untracked) => this.trackExit(untracked),
        () => {
          if (socketClosed) this.connections.delete(relay);
        },
        (pid) => {
          const work = this.retireBackends?.([pid]);
          if (work !== undefined) this.trackExit(work);
          return work;
        },
      );
      this.connections.add(relay);
      // It stays until both legs are gone, so that the end of the trial reaches either one.
      socket.once("close", () => {
        socketClosed = true;
        if (relay.closed) this.connections.delete(relay);
      });
    });
  }

  listen(): Promise<number> {
    if (this.closing !== undefined) return Promise.reject(new Error("PostgresProxy: listener closed"));
    return this.listening ??= new Promise<number>((resolve, reject) => {
      this.server.once("error", reject);
      this.server.listen(0, "127.0.0.1", () => {
        this.server.off("error", reject);
        const address = this.server.address();
        if (address === null || typeof address === "string") {
          reject(new Error("PostgresProxy: listener has no port"));
        } else {
          resolve(address.port);
        }
      });
    });
  }

  /** Accepts connections for a trial, and registers them with what the trial gives. */
  beginTrial(binding: PostgresProxyBinding = {}): void {
    this.binding = binding;
  }

  /** Refuses new connections, closes both legs, then waits for the backends to exit. */
  async endTrial(): Promise<void> {
    this.binding = undefined;
    this.trackExit(this.retireConnections([...this.connections]));
    await Promise.allSettled(this.leaving);
    const error = this.retirementError;
    this.retirementError = undefined;
    if (error !== undefined) throw error;
  }

  /** Ends a backend whose cancel outcome is unknown, so it cannot get any more units. */
  retire(serverId: string): void {
    for (const relay of this.connections) {
      if (String(relay.backendPid) === serverId) {
        relay.destroy();
        return;
      }
    }
  }

  private retireConnections(relays: readonly RelayConnection[]): Promise<void> {
    const pids = relays.flatMap((relay) => {
      const pid = relay.backendPid;
      return pid === undefined ? [] : [pid];
    });
    const retire = this.retireBackends;
    // Drop all sockets and untrack each backend before the admin operation sends a signal.
    const exited = pids.length > 0 && retire !== undefined ? Promise.resolve().then(() => retire(pids)) : undefined;
    for (const relay of relays) relay.destroy(exited);
    return exited ?? Promise.resolve();
  }

  private trackExit(work: Promise<void>): void {
    this.leaving.add(work);
    void work.then(
      () => this.leaving.delete(work),
      (error: unknown) => {
        this.retirementError ??= error;
        this.leaving.delete(work);
      },
    );
  }

  close(): Promise<void> {
    return this.closing ??= this.stop();
  }

  private async stop(): Promise<void> {
    await this.listening?.catch(() => {});
    try {
      await this.endTrial();
    } finally {
      if (this.server.listening) await new Promise<void>((resolve) => this.server.close(() => resolve()));
    }
  }
}
