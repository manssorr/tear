/** Splits a byte stream at reproducible xorshift32 boundaries. */
export function* randomChunks(bytes: Buffer, seed: number, maxChunk = 32): Iterable<Buffer> {
  let state = seed >>> 0 || 1;
  let offset = 0;
  while (offset < bytes.length) {
    state ^= state << 13;
    state ^= state >>> 17;
    state ^= state << 5;
    const size = 1 + Math.floor(((state >>> 0) / 0x1_0000_0000) * maxChunk);
    const end = Math.min(bytes.length, offset + size);
    yield bytes.subarray(offset, end);
    offset = end;
  }
}
