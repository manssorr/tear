import { readBind, readClose, readExecute, readParse } from "./protocol.ts";

/** One extended-protocol batch up to and including `Sync`, as the server gets it. */
export interface ExtendedUnit {
  readonly message: Buffer;
  /** Whether the batch holds an `Execute`. A batch with none is housekeeping. */
  readonly executes: boolean;
  /** The text of each executed statement. Undefined with no `Execute`, or with an unknown portal. */
  readonly sql?: string;
}

/**
 * Collects the batches of one connection and keeps what its statements and portals name.
 * The maps change when a message arrives, so a later batch sees an earlier one that is still queued.
 */
export class ExtendedBatches {
  private readonly statements = new Map<string, string>();
  /**
   * A portal keeps the text it was bound with: on the server it runs that statement also after a
   * later `Parse` or a `Close` of the statement (PostgreSQL 16).
   */
  private readonly portals = new Map<string, string>();
  private parts: Buffer[] = [];
  private executed: (string | undefined)[] = [];

  /** Whether messages wait for their `Sync`. */
  get open(): boolean {
    return this.parts.length > 0;
  }

  /** Adds one complete `Parse`, `Bind`, `Describe`, `Execute` or `Close` message. */
  add(type: string, message: Buffer): void {
    const body = message.subarray(5);
    switch (type) {
      case "P": {
        const { statement, sql } = readParse(body);
        this.statements.set(statement, sql);
        break;
      }
      case "B": {
        const { portal, statement } = readBind(body);
        const sql = this.statements.get(statement);
        if (sql === undefined) this.portals.delete(portal);
        else this.portals.set(portal, sql);
        break;
      }
      case "E":
        this.executed.push(this.portals.get(readExecute(body).portal));
        break;
      case "C": {
        const { kind, name } = readClose(body);
        (kind === "S" ? this.statements : this.portals).delete(name);
        break;
      }
    }
    this.parts.push(message);
  }

  /** Ends the batch with its `Sync` message. */
  end(sync: Buffer): ExtendedUnit {
    const message = Buffer.concat([...this.parts, sync]);
    const executed = this.executed;
    this.parts = [];
    this.executed = [];
    // The line breaks keep a `--` comment at the end of one statement from hiding the next one.
    const sql = executed.length > 0 && executed.every((text) => text !== undefined)
      ? executed.join("\n;\n")
      : undefined;
    return { message, executes: executed.length > 0, sql };
  }

  clear(): void {
    this.statements.clear();
    this.portals.clear();
    this.parts = [];
    this.executed = [];
  }
}
