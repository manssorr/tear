import { expect, test } from "bun:test";
import * as pg from "../../src/db/postgres/protocol.ts";
import { randomChunks } from "./helpers.ts";

function hex(bytes: string): Buffer {
  return Buffer.from(bytes.replace(/\s/g, ""), "hex");
}

test("untagged packets match PostgreSQL's startup layouts", () => {
  // Catches: reading the protocol minor as the major.
  // Fixed fixtures from the layouts in PostgreSQL 16 Message Formats.
  // https://www.postgresql.org/docs/16/protocol-message-formats.html
  const startup = hex("0000001d 00030000 7573657200 61646100 646174616261736500 6400 00");
  const parameters = [["user", "ada"], ["database", "d"]] as const;
  expect(pg.readStartupPacket(startup)).toEqual({
    packet: { kind: "StartupMessage", major: 3, minor: 0, parameters },
    end: 29,
  });
  expect(pg.buildStartupMessage(parameters)).toEqual(startup);

  const forwarded = [["user", "ada"], ["application_name", ""], ["user", "zoë"]] as const;
  const newer = pg.buildStartupMessage(forwarded, { minor: 2 });
  expect(pg.readStartupPacket(newer)).toEqual({
    packet: { kind: "StartupMessage", major: 3, minor: 2, parameters: forwarded },
    end: newer.length,
  });
  expect(pg.readStartupPacket(newer.subarray(0, newer.length - 1))).toBeUndefined();

  const ssl = hex("00000008 04d2162f"); // SSLRequest code 80877103
  expect(pg.readStartupPacket(Buffer.concat([ssl, startup]))).toEqual({
    packet: { kind: "SSLRequest" },
    end: 8,
  });
  expect(pg.readStartupPacket(hex("00000008 04d21630"))).toEqual({
    packet: { kind: "GSSENCRequest" },
    end: 8,
  });

  const cancel = hex("00000010 04d2162e 40000001 89abcdef"); // CancelRequest code 80877102
  const key = { processId: 1_073_741_825, secret: -1_985_229_329 };
  expect(pg.readStartupPacket(cancel)).toEqual({ packet: { kind: "CancelRequest", ...key }, end: 16 });
  expect(pg.buildCancelRequest(key)).toEqual(cancel);
});

function frameList(chunks: Iterable<Uint8Array>): { type: string; length: number; wire: string }[] {
  const framer = new pg.MessageFramer();
  const messages: { type: string; length: number; wire: string }[] = [];
  let parts: Buffer[] = [];
  for (const chunk of chunks) {
    for (const frame of framer.push(chunk)) {
      if (frame.header) parts.push(frame.header);
      parts.push(frame.body);
      if (frame.end) {
        messages.push({ type: frame.type, length: frame.length, wire: Buffer.concat(parts).toString("hex") });
        parts = [];
      }
    }
  }
  expect(parts).toEqual([]);
  return messages;
}

test("200 mixed messages have the same boundaries in random and single-byte chunks", () => {
  // Catches: header split across chunks
  const samples = [
    hex("50 00000016 7100 53454c45435420243100 0001 00000017"), // Parse named statement
    hex("44 00000007 537100"), // Describe statement
    hex("53 00000004"), // Sync
    hex("42 00000019 00 7100 0001 0001 0001 00000004 0000002a 0001 0001"), // Bind unnamed portal
    hex("45 00000009 00 00000000"), // Execute without a row limit
    hex("44 0000000e 0001 00000004 0000002a"), // DataRow
    hex("5a 00000005 49"), // ReadyForQuery
    hex("43 00000007 537100"), // Close statement
    hex("51 0000000a 424547494e00"), // Query
  ];
  const messages = Array.from({ length: 200 }, (_, i) => samples[i % samples.length]);
  const stream = Buffer.concat(messages);
  const whole = frameList([stream]);
  expect(whole).toEqual(messages.map((message) => ({
    type: String.fromCharCode(message[0]),
    length: message.length - 1,
    wire: message.toString("hex"),
  })));
  for (const seed of [1, 0x51, 0x99, 0x1234]) {
    expect(frameList(randomChunks(stream, seed))).toEqual(whole);
  }
  expect(frameList(randomChunks(stream, 1, 1))).toEqual(whole);
});

test("a 64 MiB DataRow passes through in views of 64 KiB chunks", () => {
  // Catches: copying a body span instead of returning a view of the input.
  const size = 64 * 1024 * 1024;
  const chunkSize = 64 * 1024;
  const framer = new pg.MessageFramer();
  const header = hex("44 04000004");
  expect(framer.push(header)).toEqual([{ type: "D", length: size + 4, header, body: Buffer.alloc(0), end: false }]);

  const first = new Uint8Array(new ArrayBuffer(chunkSize + 2), 1, chunkSize);
  const column = new DataView(first.buffer, first.byteOffset, first.byteLength);
  column.setUint16(0, 1);
  column.setInt32(2, size - 6);
  const rest = Buffer.alloc(chunkSize, 0x61);
  let received = 0;
  for (let offset = 0; offset < size; offset += chunkSize) {
    const chunk = offset === 0 ? first : rest;
    const spans = framer.push(chunk);
    expect(spans).toHaveLength(1);
    const [span] = spans;
    expect(span.type).toBe("D");
    expect(span.length).toBe(size + 4);
    expect(span.header).toBeUndefined();
    expect(span.body.buffer).toBe(chunk.buffer);
    expect(span.body.byteOffset).toBe(chunk.byteOffset);
    expect(span.body.length).toBe(chunkSize);
    received += span.body.length;
    expect(span.end).toBe(received === size);
  }
  expect(received).toBe(size);
});

test("invalid lengths fail at the header instead of waiting for a body", () => {
  // Catches: accepting an oversized startup length until all the claimed bytes arrive.
  const limit = 10_000;
  const parameters = [["user", "a".repeat(limit - 15)]] as const;
  const startup = pg.buildStartupMessage(parameters);
  expect(startup.length).toBe(limit);
  expect(pg.readStartupPacket(startup)?.packet).toEqual({
    kind: "StartupMessage", major: 3, minor: 0, parameters,
  });

  expect(() => pg.readStartupPacket(hex("00002711"))).toThrow(pg.ProtocolError);
  expect(() => pg.buildStartupMessage([["user", "a".repeat(limit - 14)]])).toThrow(pg.ProtocolError);
  expect(() => pg.readStartupPacket(hex("00000003"))).toThrow(pg.ProtocolError);
  for (const length of ["00000000", "00000003", "ffffffff"]) {
    const framer = new pg.MessageFramer();
    expect(framer.push(hex("44"))).toEqual([]);
    expect(() => framer.push(hex(length))).toThrow(pg.ProtocolError);
  }
});

function bodyOf(message: Buffer, expectedWire: string): Buffer {
  expect(message).toEqual(hex(expectedWire));
  const spans = new pg.MessageFramer().push(message);
  expect(spans).toHaveLength(1);
  expect(spans[0].end).toBe(true);
  return spans[0].body;
}

test("backend startup and status messages use their PostgreSQL wire fields", () => {
  // Catches: writing auth code 0 for a cleartext password request.
  bodyOf(pg.buildAuthenticationOk(), "52 00000008 00000000");
  bodyOf(pg.buildAuthenticationCleartextPassword(), "52 00000008 00000003");
  bodyOf(pg.buildParameterStatus("client_encoding", "UTF8"),
    "53 00000019 636c69656e745f656e636f64696e6700 5554463800");
  // Catches: writing the bare minor number. PostgreSQL 16.16 sends 00030000 here (probed).
  bodyOf(pg.buildNegotiateProtocolVersion(0, ["_pq_.x"]), "76 00000013 00030000 00000001 5f70715f2e7800");

  const key = { processId: 1_073_741_825, secret: -1_985_229_329 };
  expect(pg.readBackendKeyData(bodyOf(pg.buildBackendKeyData(key), "4b 0000000c 40000001 89abcdef"))).toEqual(key);

  for (const [status, wire] of [["I", "49"], ["T", "54"], ["E", "45"]] as const) {
    const sample = hex("5a 00000005 " + wire); // ReadyForQuery status from PostgreSQL 16 Message Formats.
    expect(pg.readReadyForQuery(new pg.MessageFramer().push(sample)[0].body)).toBe(status);
    expect(pg.readReadyForQuery(bodyOf(pg.buildReadyForQuery(status), "5a 00000005 " + wire))).toBe(status);
  }
});

test("extended messages preserve statement and portal names", () => {
  // Catches: writing the statement name before the portal in Bind.
  expect(pg.readParse(bodyOf(pg.buildParse("q", "SELECT $1", [23]),
    "50 00000016 7100 53454c45435420243100 0001 00000017"))).toEqual({ statement: "q", sql: "SELECT $1" });
  expect(pg.readBind(bodyOf(pg.buildBind("", "q", {
    parameterFormats: [1, 0], values: [hex("0000002a"), null], resultFormats: [1],
  }), "42 0000001f 00 7100 0002 0001 0000 0002 00000004 0000002a ffffffff 0001 0001")))
    .toEqual({ portal: "", statement: "q" });
  expect(pg.readBind(bodyOf(pg.buildBind("p", ""), "42 0000000d 7000 00 0000 0000 0000")))
    .toEqual({ portal: "p", statement: "" });
  expect(pg.readExecute(bodyOf(pg.buildExecute("p", 257), "45 0000000a 7000 00000101")))
    .toEqual({ portal: "p", rowLimit: 257 });

  expect(pg.readDescribe(bodyOf(pg.buildDescribe("S", "q"), "44 00000007 537100")))
    .toEqual({ kind: "S", name: "q" });
  expect(pg.readClose(bodyOf(pg.buildClose("P", ""), "43 00000006 5000")))
    .toEqual({ kind: "P", name: "" });
});

test("password, query and control messages match their documented wire layouts", () => {
  // Catches: writing Flush with the Sync type byte.
  expect(pg.readPasswordMessage(bodyOf(pg.buildPasswordMessage("local-only"),
    "70 0000000f 6c6f63616c2d6f6e6c7900"))).toBe("local-only");
  expect(() => pg.readPasswordMessage(hex("61006200"))).toThrow(pg.ProtocolError);
  expect(() => pg.readPasswordMessage(hex("61"))).toThrow(pg.ProtocolError);
  expect(pg.readQuery(bodyOf(pg.buildQuery("SELECT 'é'"),
    "51 00000010 53454c4543542027c3a92700"))).toBe("SELECT 'é'");
  bodyOf(pg.buildFlush(), "48 00000004");
  bodyOf(pg.buildSync(), "53 00000004");
  bodyOf(pg.buildTerminate(), "58 00000004");
});

test("ErrorResponse rewrite changes C and M and preserves every other wire byte", () => {
  // Catches: decoding and re-encoding unknown fields while rewriting an ErrorResponse.
  const built = pg.buildErrorResponse({ severity: "ERROR", code: "57014", message: "canceled" });
  expect(pg.readErrorResponse(bodyOf(built, "45 0000001d 534552524f5200 43353730313400 4d63616e63656c656400 00")))
    .toEqual([{ type: "S", value: "ERROR" }, { type: "C", value: "57014" }, { type: "M", value: "canceled" }]);

  const fields = "564552524f5200 4d63616e63656c656400 78ff8000 43353730313400 5345525245555200 786e6f746500 4400 00";
  const original = hex(fields); // Includes repeated unknown fields and bytes that cannot round-trip through UTF-8.
  const rewritten = pg.rewriteErrorResponse(original, "55P03", "lock timeout");
  const body = bodyOf(rewritten,
    "45 00000035 564552524f5200 4d6c6f636b2074696d656f757400 78ff8000 43353550303300 5345525245555200 786e6f746500 4400 00");
  expect(pg.readErrorResponse(body).filter(({ type }) => type === "C" || type === "M"))
    .toEqual([{ type: "M", value: "lock timeout" }, { type: "C", value: "55P03" }]);
  expect(original).toEqual(hex(fields));
  expect(() => pg.readErrorResponse(hex("4d00"))).toThrow(pg.ProtocolError);
});

test("query result messages match their documented wire layouts", () => {
  // Catches: reading a NULL column length as an empty value, or a field block of the wrong width.
  const field = (name: string) => name + "00 00000000 0000 00000019 ffff ffffffff 0000 ";
  expect(pg.readRowDescription(hex("0002" + field("61") + field("c3a9")))).toEqual(["a", "é"]);
  expect(pg.readDataRow(hex("0003 00000001 31 ffffffff 00000000"))).toEqual(["1", null, ""]);
  expect(pg.readCommandComplete(hex("53454c454354203100"))).toBe("SELECT 1");
  expect(pg.readAuthentication(hex("00000000"))).toBe(0);
  expect(pg.readAuthentication(hex("00000005 01020304"))).toBe(5);
});

test("truncated or oversized query result messages raise ProtocolError", () => {
  // Catches: a short body read as a shorter value, or a raw RangeError that escapes the codec.
  for (const body of ["", "0001", "0001 00000002 31", "0001 fffffffe", "0001 00000001 31 00"]) {
    expect(() => pg.readDataRow(hex(body))).toThrow(pg.ProtocolError);
  }
  for (const body of ["", "0001 6100", "0001 61", "0000 00"]) {
    expect(() => pg.readRowDescription(hex(body))).toThrow(pg.ProtocolError);
  }
  expect(() => pg.readCommandComplete(hex("53"))).toThrow(pg.ProtocolError);
  expect(() => pg.readAuthentication(hex("0000"))).toThrow(pg.ProtocolError);
});

test("query result text is strict UTF-8", () => {
  // Catches: replacing bad bytes with U+FFFD, or dropping a leading byte order mark.
  expect(pg.readDataRow(hex("0001 00000004 efbbbf61"))).toEqual(["\ufeffa"]);
  expect(() => pg.readDataRow(hex("0001 00000001 e9"))).toThrow(pg.ProtocolError);
  const field = "0001 e900 00000000 0000 00000019 ffff ffffffff 0000";
  expect(() => pg.readRowDescription(hex(field))).toThrow(pg.ProtocolError);
  const status = pg.buildParameterStatus("client_encoding", "UTF8");
  expect(pg.readParameterStatus(status.subarray(5))).toEqual(["client_encoding", "UTF8"]);
});
