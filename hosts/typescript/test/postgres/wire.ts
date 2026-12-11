import { once } from "node:events";
import net from "node:net";

export interface BackendMessage {
  readonly type: string;
  readonly body: Buffer;
}

/** Reads one PostgreSQL message at a time. The caller supplies the frontend wire bytes. */
export class Wire {
  private readonly socket: net.Socket;
  private readonly chunks: AsyncIterator<Buffer>;
  private pending: Buffer = Buffer.alloc(0);

  constructor(socket: net.Socket) {
    this.socket = socket;
    this.chunks = socket[Symbol.asyncIterator]();
  }

  static async connect(port: number): Promise<Wire> {
    const socket = net.connect({ host: "127.0.0.1", port });
    await once(socket, "connect");
    socket.setNoDelay(true);
    socket.setTimeout(2_500, () => socket.destroy(new Error("Wire: socket timed out")));
    return new Wire(socket);
  }

  async startup(): Promise<Buffer> {
    const header = await this.read(4);
    if (header === null) throw new Error("Wire: closed before startup packet");
    const body = await this.read(header.readUInt32BE(0) - 4);
    if (body === null) throw new Error("Wire: closed inside startup packet");
    return Buffer.concat([header, body]);
  }

  send(packet: Buffer): void {
    this.socket.write(packet);
  }

  async sendBytes(packet: Buffer): Promise<void> {
    for (let offset = 0; offset < packet.length; offset++) {
      const byte = packet.subarray(offset, offset + 1);
      await new Promise<void>((resolve, reject) => {
        this.socket.write(byte, (error) => error ? reject(error) : resolve());
      });
      await new Promise<void>((resolve) => setImmediate(resolve));
    }
  }

  async byte(): Promise<number> {
    const bytes = await this.read(1);
    if (bytes === null) throw new Error("Wire: closed before the reply byte");
    return bytes[0];
  }

  async nextOrClose(): Promise<BackendMessage | null> {
    const header = await this.read(5);
    if (header === null) return null;
    const length = header.readInt32BE(1);
    if (length < 4) throw new Error("Wire: invalid message length");
    const body = await this.read(length - 4);
    if (body === null) throw new Error("Wire: closed before the message body");
    return { type: String.fromCharCode(header[0]), body };
  }

  async next(): Promise<BackendMessage> {
    const message = await this.nextOrClose();
    if (message === null) throw new Error("Wire: connection closed");
    return message;
  }

  /** The next `size` bytes, whatever message they are part of. */
  async bytes(size: number): Promise<Buffer> {
    const bytes = await this.read(size);
    if (bytes === null) throw new Error("Wire: connection closed");
    return bytes;
  }

  /** All bytes that arrive before the connection closes. */
  async remainder(): Promise<Buffer> {
    const parts = [this.pending];
    this.pending = Buffer.alloc(0);
    for (;;) {
      const chunk = await this.chunks.next();
      if (chunk.done) return Buffer.concat(parts);
      parts.push(chunk.value);
    }
  }

  destroy(): void {
    this.socket.destroy();
  }

  private async read(size: number): Promise<Buffer | null> {
    if (this.pending.length >= size) {
      const bytes = this.pending.subarray(0, size);
      this.pending = this.pending.subarray(size);
      return bytes;
    }

    let total = this.pending.length;
    const parts = [this.pending];
    while (total < size) {
      const chunk = await this.chunks.next();
      if (chunk.done) {
        if (total === 0) return null;
        throw new Error("Wire: connection closed mid-message");
      }
      const part = chunk.value.subarray(0, size - total);
      parts.push(part);
      total += part.length;
      this.pending = chunk.value.subarray(part.length);
    }
    return Buffer.concat(parts, size);
  }
}
