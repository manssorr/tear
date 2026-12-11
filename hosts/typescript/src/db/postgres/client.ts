/**
 * A minimal PostgreSQL client over a Unix socket, for tear's own admin and monitor sessions. It
 * speaks the simple protocol only, with trust authentication. It is not a driver for users.
 */
import { isUtf8 } from "node:buffer";
import net from "node:net";
import {
  MessageFramer,
  ProtocolError,
  buildQuery,
  buildStartupMessage,
  buildTerminate,
  readAuthentication,
  readBackendKeyData,
  readCommandComplete,
  readDataRow,
  readErrorResponse,
  readParameterStatus,
  readRowDescription,
} from "./protocol.ts";

/** An error the server answered with: its SQLSTATE and message are preserved. */
export class PostgresServerError extends Error {
  override readonly name = "PostgresServerError";
  readonly code: string;

  constructor(code: string, message: string) {
    super(message);
    this.code = code;
  }
}

function serverError(body: Buffer): PostgresServerError {
  // The codec reads any bytes here, so the check is this client's own.
  if (!isUtf8(body)) throw new ProtocolError("invalid UTF-8 in ErrorResponse; client_encoding must be UTF8 only");
  const fields = new Map(readErrorResponse(body).map((field) => [field.type, field.value]));
  return new PostgresServerError(fields.get("C") ?? "", fields.get("M") ?? "");
}

export interface PostgresConnectOptions {
  readonly socketPath: string;
  readonly user: string;
  readonly database: string;
  /** Aborts the handshake. It has no effect on a connected client. */
  readonly signal?: AbortSignal;
}

/** The result of one statement. Values are text, or null for SQL NULL. */
export interface PostgresResult {
  readonly columns: string[];
  readonly rows: (string | null)[][];
  /** The command tag, such as "SELECT 1" or "UPDATE 2". */
  readonly command: string;
}

/**
 * COPY is not supported: it fails the connection.
 *
 * UTF-8 only: callers keep client_encoding at UTF8. A change that the server reports, or text that
 * is not UTF-8, fails the connection. A switch and a switch back inside one text is not reported,
 * so bytes that another encoding shares with valid UTF-8 pass unseen.
 */
export interface PostgresClient {
  /** The backend PostgreSQL named in its startup reply. */
  readonly backendPid: number | undefined;
  /** One result for each statement in the text. Calls run one at a time, in call order. */
  query(sql: string): Promise<PostgresResult[]>;
  /** Sends Terminate. It does not wait for a running statement, which the server still finishes. */
  close(): Promise<void>;
  /** Drops the socket when the host will terminate this backend itself. */
  destroy(): void;
}

/** An unpaired surrogate has no UTF-8 form: the wire would carry U+FFFD in its place. */
function requireWellFormed(text: string): void {
  // With the u flag a surrogate pair is one code point, so only an unpaired one matches.
  if (/\p{Surrogate}/u.test(text)) throw new Error("PostgresClient: cannot quote an unpaired UTF-16 surrogate");
}

export function quoteIdentifier(name: string): string {
  requireWellFormed(name);
  return '"' + name.replaceAll('"', '""') + '"';
}

/** A backslash needs the E form, which reads the same under both standard_conforming_strings values. */
export function quoteLiteral(value: string): string {
  requireWellFormed(value);
  const quoted = "'" + value.replaceAll("'", "''") + "'";
  return value.includes("\\") ? " E" + quoted.replaceAll("\\", "\\\\") : quoted;
}

interface Exchange {
  readonly receive: (type: string, body: Buffer) => void;
  readonly resolve: () => void;
  readonly reject: (error: Error) => void;
}

/** One socket. It runs one exchange at a time: a message out, then replies up to ReadyForQuery. */
class Connection {
  private readonly socket: net.Socket;
  private readonly framer = new MessageFramer();
  private parts: Buffer[] = [];
  private exchanging: Exchange | undefined;
  /** The ErrorResponse that no ReadyForQuery followed yet. */
  private failure: PostgresServerError | undefined;
  private dead: Error | undefined;

  constructor(socketPath: string) {
    this.socket = net.connect({ path: socketPath });
    this.socket.on("data", (chunk: Buffer) => this.feed(chunk));
    this.socket.on("error", (error) => this.die("the connection failed: " + error.message, error));
    this.socket.on("close", () => {
      const reason = this.failure === undefined ? "" : ": " + this.failure.message;
      this.die("the connection closed" + reason, this.failure);
    });
  }

  exchange(message: Buffer, receive: Exchange["receive"]): Promise<void> {
    if (this.dead !== undefined) return Promise.reject(this.dead);
    return new Promise((resolve, reject) => {
      this.exchanging = { receive, resolve, reject };
      this.socket.write(message);
    });
  }

  die(reason: string, cause?: Error): void {
    if (this.dead !== undefined) return;
    this.fail(reason, cause);
    this.socket.destroy();
  }

  close(): Promise<void> {
    this.fail("the connection is closed");
    return new Promise((resolve) => {
      if (this.socket.closed) return resolve();
      this.socket.once("close", () => resolve());
      if (!this.socket.writableEnded) this.socket.end(buildTerminate(), () => this.socket.destroy());
    });
  }

  private fail(reason: string, cause?: Error): void {
    this.dead ??= new Error("PostgresClient: " + reason, { cause });
    this.exchanging?.reject(this.dead);
    this.exchanging = undefined;
  }

  private feed(chunk: Buffer): void {
    try {
      for (const span of this.framer.push(chunk)) {
        if (this.dead !== undefined) return;
        this.parts.push(span.body);
        if (!span.end) continue;
        const body = this.parts.length === 1 ? this.parts[0]! : Buffer.concat(this.parts);
        this.parts = [];
        this.dispatch(span.type, body);
      }
    } catch (error) {
      this.die((error as Error).message, error as Error);
    }
  }

  private dispatch(type: string, body: Buffer): void {
    switch (type) {
      case "E":
        this.failure = serverError(body);
        return;
      case "Z": {
        const { exchanging, failure } = this;
        this.exchanging = undefined;
        this.failure = undefined;
        if (failure === undefined) exchanging?.resolve();
        else exchanging?.reject(failure);
        return;
      }
      case "S": {
        const [name, value] = readParameterStatus(body);
        if (name === "client_encoding" && value !== "UTF8") {
          this.die("the server changed client_encoding to " + value + "; this client reads and writes UTF8 only");
        }
        return;
      }
      // NoticeResponse and NotificationResponse can arrive at any time.
      case "N":
      case "A":
        return;
      default:
        this.exchanging?.receive(type, body);
    }
  }
}

export async function connectPostgres(options: PostgresConnectOptions): Promise<PostgresClient> {
  // Invalid input throws here, before there is a socket or a listener to leave behind.
  const startup = buildStartupMessage([
    ["user", options.user],
    ["database", options.database],
    ["client_encoding", "UTF8"],
  ]);
  const connection = new Connection(options.socketPath);
  const abort = () => connection.die("connect was aborted", options.signal?.reason);
  options.signal?.addEventListener("abort", abort);
  let backendPid: number | undefined;
  try {
    const handshake = connection.exchange(startup, (type, body) => {
      if (type === "R" && readAuthentication(body) !== 0) {
        connection.die("the server asked for a password; this client uses trust authentication only");
      }
      if (type === "K") backendPid = readBackendKeyData(body).processId;
    });
    if (options.signal?.aborted) abort();
    await handshake;
  } catch (error) {
    // A refused startup ends with FATAL and no ReadyForQuery. Keep its SQLSTATE.
    const cause = (error as Error).cause;
    connection.die("connect failed");
    throw cause instanceof PostgresServerError ? cause : error;
  } finally {
    options.signal?.removeEventListener("abort", abort);
  }

  async function run(sql: string): Promise<PostgresResult[]> {
    const results: PostgresResult[] = [];
    let columns: string[] = [];
    let rows: (string | null)[][] = [];
    await connection.exchange(buildQuery(sql), (type, body) => {
      if (type === "T") columns = readRowDescription(body);
      else if (type === "D") rows.push(readDataRow(body));
      else if (type === "C") {
        results.push({ columns, rows, command: readCommandComplete(body) });
        columns = [];
        rows = [];
      } else if (type === "G" || type === "H" || type === "W") {
        connection.die("COPY is not supported");
      } else if (type !== "I") {
        // "I" is EmptyQueryResponse: a text with no statement has no result.
        connection.die("unexpected message type " + type);
      }
    });
    return results;
  }

  let chain: Promise<unknown> = Promise.resolve();
  return {
    backendPid,
    query(sql) {
      const result = chain.then(() => run(sql));
      chain = result.catch(() => {});
      return result;
    },
    close: () => connection.close(),
    destroy: () => connection.die("the connection is closed"),
  };
}
