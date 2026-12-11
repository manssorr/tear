/** PostgreSQL 3.0 wire bytes and UTF-8 strings. The caller supplies chunks and owns all I/O. */
import { isUtf8 } from "node:buffer";

const CANCEL_REQUEST = 80877102;
const SSL_REQUEST = 80877103;
const GSSENC_REQUEST = 80877104;
const MAX_STARTUP_BYTES = 10_000;

export class ProtocolError extends Error {
  override readonly name = "ProtocolError";
}

export interface BackendKey {
  readonly processId: number;
  /** Signed Int32 representation of the four protocol bytes. */
  readonly secret: number;
}

export type StartupParameter = readonly [name: string, value: string];

export type StartupPacket =
  | { readonly kind: "SSLRequest" }
  | { readonly kind: "GSSENCRequest" }
  | ({ readonly kind: "CancelRequest" } & BackendKey)
  | {
    readonly kind: "StartupMessage";
    readonly major: number;
    readonly minor: number;
    readonly parameters: readonly StartupParameter[];
  };

function requireSize(bytes: Buffer, size: number, context: string): void {
  if (bytes.length !== size) throw new ProtocolError(`invalid ${context} length`);
}

function cstringEnd(bytes: Buffer, start: number): number {
  const end = bytes.indexOf(0, start);
  if (end < 0) throw new ProtocolError("unterminated PostgreSQL string");
  return end + 1;
}

function readCString(bytes: Buffer, start = 0): { readonly value: string; readonly end: number } {
  const end = cstringEnd(bytes, start);
  return { value: bytes.toString("utf8", start, end - 1), end };
}

/** Result text is strict: a byte that is not UTF-8 throws and is never replaced. */
function resultText(bytes: Buffer, message: string): string {
  if (!isUtf8(bytes)) throw new ProtocolError("invalid UTF-8 in " + message + "; client_encoding must be UTF8 only");
  return bytes.toString("utf8");
}

function cstring(value: string): Buffer {
  if (value.includes("\0")) throw new ProtocolError("NUL in PostgreSQL string");
  return Buffer.from(value + "\0", "utf8");
}

function keyBytes(key: BackendKey): Buffer {
  const bytes = Buffer.allocUnsafe(8);
  bytes.writeInt32BE(key.processId, 0);
  bytes.writeInt32BE(key.secret, 4);
  return bytes;
}

function int32(value: number): Buffer {
  const bytes = Buffer.allocUnsafe(4);
  bytes.writeInt32BE(value, 0);
  return bytes;
}

function readKey(bytes: Buffer, offset = 0): BackendKey {
  return { processId: bytes.readInt32BE(offset), secret: bytes.readInt32BE(offset + 4) };
}

/**
 * Reads the first untagged packet, or returns undefined until it is complete.
 * end is the offset of the next byte. An invalid length throws as soon as it is available.
 */
export function readStartupPacket(bytes: Buffer): { readonly packet: StartupPacket; readonly end: number } | undefined {
  if (bytes.length < 4) return undefined;
  const end = bytes.readInt32BE(0);
  requireStartupLength(end);
  if (bytes.length < end) return undefined;
  const packet = bytes.subarray(0, end);
  const code = packet.readInt32BE(4);
  if (code === SSL_REQUEST || code === GSSENC_REQUEST) {
    requireSize(packet, 8, "encryption request");
    return { packet: { kind: code === SSL_REQUEST ? "SSLRequest" : "GSSENCRequest" }, end };
  }
  if (code === CANCEL_REQUEST) {
    requireSize(packet, 16, "CancelRequest");
    return { packet: { kind: "CancelRequest", ...readKey(packet, 8) }, end };
  }

  const parameters: StartupParameter[] = [];
  let offset = 8;
  while (offset < end && packet[offset] !== 0) {
    const name = readCString(packet, offset);
    const value = readCString(packet, name.end);
    parameters.push([name.value, value.value]);
    offset = value.end;
  }
  if (offset !== end - 1 || packet[offset] !== 0) {
    throw new ProtocolError("invalid StartupMessage terminator");
  }
  return {
    packet: {
      kind: "StartupMessage",
      major: packet.readUInt16BE(4),
      minor: packet.readUInt16BE(6),
      parameters,
    },
    end,
  };
}

export function buildStartupMessage(
  parameters: readonly StartupParameter[],
  { major = 3, minor = 0 }: { readonly major?: number; readonly minor?: number } = {},
): Buffer {
  const version = Buffer.allocUnsafe(4);
  version.writeUInt16BE(major, 0);
  version.writeUInt16BE(minor, 2);
  const parts: Buffer[] = [version];
  for (const [name, value] of parameters) {
    if (name === "") throw new ProtocolError("empty StartupMessage parameter name");
    parts.push(cstring(name), cstring(value));
  }
  return buildStartupPacket([...parts, cstring("")]);
}

export function buildCancelRequest(key: BackendKey): Buffer {
  return buildStartupPacket([int32(CANCEL_REQUEST), keyBytes(key)]);
}

function buildStartupPacket(parts: readonly Buffer[]): Buffer {
  const length = 4 + parts.reduce((sum, part) => sum + part.length, 0);
  requireStartupLength(length);
  return Buffer.concat([int32(length), ...parts], length);
}

function requireStartupLength(length: number): void {
  if (length < 8 || length > MAX_STARTUP_BYTES) throw new ProtocolError("invalid startup packet length");
}

const HEADER_BYTES = 5;

/** One span of a typed message. A body reader takes the complete body, without the header. */
export interface MessageSpan {
  readonly type: string;
  /** Wire length, including the four length bytes but excluding the type byte. */
  readonly length: number;
  /** The five wire header bytes, present only on the first span. */
  readonly header: Buffer | undefined;
  /** A view of the input chunk. It can be empty when the header ends a chunk. */
  readonly body: Buffer;
  /** True if this span ends the message, including messages with empty bodies. */
  readonly end: boolean;
}

/**
 * Finds message boundaries without retaining body bytes. A split header needs at most five
 * bytes of scratch space. Returned spans can be relayed at once or collected by the caller.
 */
export class MessageFramer {
  private splitHeader: Buffer | undefined;
  private headerBytes = 0;
  private type = "";
  private length = 0;
  private remaining = 0;

  push(chunk: Uint8Array): MessageSpan[] {
    const bytes = Buffer.isBuffer(chunk) ? chunk : Buffer.from(chunk.buffer, chunk.byteOffset, chunk.byteLength);
    const spans: MessageSpan[] = [];
    let offset = 0;
    while (offset < bytes.length) {
      let header: Buffer | undefined;
      if (this.remaining === 0) {
        if (this.splitHeader === undefined && bytes.length - offset >= HEADER_BYTES) {
          header = bytes.subarray(offset, offset + HEADER_BYTES);
          offset += HEADER_BYTES;
        } else {
          const pending = this.splitHeader ??= Buffer.allocUnsafe(HEADER_BYTES);
          const count = Math.min(HEADER_BYTES - this.headerBytes, bytes.length - offset);
          bytes.copy(pending, this.headerBytes, offset, offset + count);
          offset += count;
          this.headerBytes += count;
          if (this.headerBytes < HEADER_BYTES) break;
          header = pending;
          this.splitHeader = undefined;
          this.headerBytes = 0;
        }

        this.type = String.fromCharCode(header[0]);
        this.length = header.readInt32BE(1);
        if (this.length < 4) throw new ProtocolError("invalid typed message length");
        this.remaining = this.length - 4;
      }

      const count = Math.min(this.remaining, bytes.length - offset);
      const body = bytes.subarray(offset, offset + count);
      offset += count;
      this.remaining -= count;
      spans.push({ type: this.type, length: this.length, header, body, end: this.remaining === 0 });
    }
    return spans;
  }
}

function buildMessage(type: string, parts: readonly Uint8Array[] = []): Buffer {
  const length = 4 + parts.reduce((sum, part) => sum + part.length, 0);
  const header = Buffer.allocUnsafe(HEADER_BYTES);
  header[0] = type.charCodeAt(0);
  header.writeInt32BE(length, 1);
  return Buffer.concat([header, ...parts], length + 1);
}

export function buildAuthenticationOk(): Buffer {
  return buildMessage("R", [int32(0)]);
}

export function buildAuthenticationCleartextPassword(): Buffer {
  return buildMessage("R", [int32(3)]);
}

export function buildParameterStatus(name: string, value: string): Buffer {
  return buildMessage("S", [cstring(name), cstring(value)]);
}

/**
 * The version field is the full protocol version the server offers, `(3 << 16) | minor`, not the
 * bare minor number: PostgreSQL 16.16 sends 00030000, and libpq rejects 00000000 as a downgrade to
 * a pre-3.0 protocol.
 */
export function buildNegotiateProtocolVersion(minor: number, unrecognizedOptions: readonly string[]): Buffer {
  const version = (3 << 16) | minor;
  return buildMessage("v", [int32(version), int32(unrecognizedOptions.length), ...unrecognizedOptions.map(cstring)]);
}

export function readParameterStatus(body: Buffer): readonly [name: string, value: string] {
  const name = readCString(body);
  return [name.value, readFinalCString(body, "ParameterStatus", name.end)];
}

export function readBackendKeyData(body: Buffer): BackendKey {
  requireSize(body, 8, "BackendKeyData");
  return readKey(body);
}

export function buildBackendKeyData(key: BackendKey): Buffer {
  return buildMessage("K", [keyBytes(key)]);
}

export type TransactionStatus = "I" | "T" | "E";

export function readReadyForQuery(body: Buffer): TransactionStatus {
  requireSize(body, 1, "ReadyForQuery");
  const status = String.fromCharCode(body[0]);
  if (status !== "I" && status !== "T" && status !== "E") {
    throw new ProtocolError("invalid ReadyForQuery status");
  }
  return status;
}

/** The authentication request code: 0 is AuthenticationOk. Method data stays unread. */
export function readAuthentication(body: Buffer): number {
  if (body.length < 4) throw new ProtocolError("invalid Authentication length");
  return body.readInt32BE(0);
}

// Table OID, column number, type OID, type size, type modifier and format code.
const FIELD_BYTES = 18;

/** Reads the column names of a RowDescription. */
export function readRowDescription(body: Buffer): string[] {
  if (body.length < 2) throw new ProtocolError("invalid RowDescription length");
  const names: string[] = [];
  let offset = 2;
  for (let left = body.readUInt16BE(0); left > 0; left--) {
    const end = cstringEnd(body, offset);
    names.push(resultText(body.subarray(offset, end - 1), "RowDescription"));
    offset = end + FIELD_BYTES;
  }
  requireSize(body, offset, "RowDescription");
  return names;
}

/** Reads a text-format DataRow. NULL is null. */
export function readDataRow(body: Buffer): (string | null)[] {
  if (body.length < 2) throw new ProtocolError("invalid DataRow length");
  const values: (string | null)[] = [];
  let offset = 2;
  for (let left = body.readUInt16BE(0); left > 0; left--) {
    if (offset + 4 > body.length) throw new ProtocolError("truncated DataRow");
    const length = body.readInt32BE(offset);
    offset += 4;
    if (length === -1) {
      values.push(null);
      continue;
    }
    if (length < 0 || offset + length > body.length) throw new ProtocolError("invalid DataRow value length");
    values.push(resultText(body.subarray(offset, offset + length), "DataRow"));
    offset += length;
  }
  requireSize(body, offset, "DataRow");
  return values;
}

export function readCommandComplete(body: Buffer): string {
  return readFinalCString(body, "CommandComplete");
}

export function buildReadyForQuery(status: TransactionStatus): Buffer {
  return buildMessage("Z", [Buffer.from(status, "ascii")]);
}

function readFinalCString(body: Buffer, message: string, start = 0): string {
  const text = readCString(body, start);
  requireSize(body, text.end, message);
  return text.value;
}

/** Reads the statement and SQL prefix. The caller can relay parameter OIDs as received. */
export function readParse(body: Buffer): { readonly statement: string; readonly sql: string } {
  const statement = readCString(body);
  const sql = readCString(body, statement.end);
  return { statement: statement.value, sql: sql.value };
}

export function buildParse(statement: string, sql: string, parameterOids: readonly number[] = []): Buffer {
  const types = Buffer.allocUnsafe(2 + parameterOids.length * 4);
  types.writeUInt16BE(parameterOids.length, 0);
  for (const [index, oid] of parameterOids.entries()) types.writeUInt32BE(oid, 2 + index * 4);
  return buildMessage("P", [cstring(statement), cstring(sql), types]);
}

/** Reads the portal and statement prefix. Parameter and result data stay opaque. */
export function readBind(body: Buffer): { readonly portal: string; readonly statement: string } {
  const portal = readCString(body);
  const statement = readCString(body, portal.end);
  return { portal: portal.value, statement: statement.value };
}

type FormatCode = 0 | 1;

export interface BindOptions {
  readonly parameterFormats?: readonly FormatCode[];
  readonly values?: readonly (Uint8Array | null)[];
  readonly resultFormats?: readonly FormatCode[];
}

function formatCodes(formats: readonly FormatCode[]): Buffer {
  const bytes = Buffer.allocUnsafe(2 + formats.length * 2);
  bytes.writeUInt16BE(formats.length, 0);
  for (const [index, format] of formats.entries()) bytes.writeUInt16BE(format, 2 + index * 2);
  return bytes;
}

export function buildBind(
  portal: string,
  statement: string,
  { parameterFormats = [], values = [], resultFormats = [] }: BindOptions = {},
): Buffer {
  const count = Buffer.allocUnsafe(2);
  count.writeUInt16BE(values.length, 0);
  const parts: Uint8Array[] = [cstring(portal), cstring(statement), formatCodes(parameterFormats), count];
  for (const value of values) {
    parts.push(int32(value === null ? -1 : value.length));
    if (value !== null) parts.push(value);
  }
  parts.push(formatCodes(resultFormats));
  return buildMessage("B", parts);
}

export function readExecute(body: Buffer): { readonly portal: string; readonly rowLimit: number } {
  const portal = readCString(body);
  requireSize(body, portal.end + 4, "Execute");
  return { portal: portal.value, rowLimit: body.readInt32BE(portal.end) };
}

export function buildExecute(portal: string, rowLimit = 0): Buffer {
  return buildMessage("E", [cstring(portal), int32(rowLimit)]);
}

export type TargetKind = "S" | "P";

function readTarget(body: Buffer, message: string): { readonly kind: TargetKind; readonly name: string } {
  const kind = String.fromCharCode(body[0]);
  if (kind !== "S" && kind !== "P") throw new ProtocolError(`invalid ${message} target`);
  return { kind, name: readFinalCString(body, message, 1) };
}

export function readDescribe(body: Buffer): { readonly kind: TargetKind; readonly name: string } {
  return readTarget(body, "Describe");
}

export function buildDescribe(kind: TargetKind, name: string): Buffer {
  return buildMessage("D", [Buffer.from(kind, "ascii"), cstring(name)]);
}

export function readClose(body: Buffer): { readonly kind: TargetKind; readonly name: string } {
  return readTarget(body, "Close");
}

export function buildClose(kind: TargetKind, name: string): Buffer {
  return buildMessage("C", [Buffer.from(kind, "ascii"), cstring(name)]);
}

export function readPasswordMessage(body: Buffer): string {
  return readFinalCString(body, "PasswordMessage");
}

export function buildPasswordMessage(password: string): Buffer {
  return buildMessage("p", [cstring(password)]);
}

export function readQuery(body: Buffer): string {
  return readFinalCString(body, "Query");
}

export function buildQuery(sql: string): Buffer {
  return buildMessage("Q", [cstring(sql)]);
}

export function buildFlush(): Buffer {
  return buildMessage("H");
}

export function buildSync(): Buffer {
  return buildMessage("S");
}

export function buildTerminate(): Buffer {
  return buildMessage("X");
}

function* errorFields(body: Buffer): Iterable<Buffer> {
  let offset = 0;
  while (offset < body.length && body[offset] !== 0) {
    const end = cstringEnd(body, offset + 1);
    yield body.subarray(offset, end);
    offset = end;
  }
  if (offset !== body.length - 1 || body[offset] !== 0) {
    throw new ProtocolError("invalid ErrorResponse terminator");
  }
}

export interface ErrorField {
  readonly type: string;
  readonly value: string;
}

/** Preserves field order and includes fields with unknown type bytes. */
export function readErrorResponse(body: Buffer): ErrorField[] {
  return Array.from(errorFields(body), (field) => ({
    type: String.fromCharCode(field[0]),
    value: field.toString("utf8", 1, field.length - 1),
  }));
}

export function buildErrorResponse(options: {
  readonly severity: string;
  readonly code: string;
  readonly message: string;
}): Buffer {
  return buildMessage("E", [
    cstring("S" + options.severity),
    cstring("C" + options.code),
    cstring("M" + options.message),
    cstring(""),
  ]);
}

/** Takes the body and returns a complete ErrorResponse with the updated wire length. */
export function rewriteErrorResponse(body: Buffer, code: string, message: string): Buffer {
  const parts: Buffer[] = [];
  for (const field of errorFields(body)) {
    switch (field[0]) {
      case 0x43:
        parts.push(cstring("C" + code));
        break;
      case 0x4d:
        parts.push(cstring("M" + message));
        break;
      default:
        parts.push(field);
    }
  }
  parts.push(cstring(""));
  return buildMessage("E", parts);
}
