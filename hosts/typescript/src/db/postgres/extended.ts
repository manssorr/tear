import { readBind, readClose, readExecute, readParse, type TargetKind } from "./protocol.ts";
import { isTimeoutTrigger, needsNeutralTimeouts, splitStatements } from "./sql.ts";

/** A change that one message makes on the server. The server confirms each one it applied. */
export type BatchChange =
  | { readonly type: "P"; readonly statement: string; readonly sql: string }
  | { readonly type: "B"; readonly portal: string; readonly statement: string }
  | { readonly type: "C"; readonly kind: TargetKind; readonly name: string };

type BatchStep = BatchChange | { readonly type: "E"; readonly portal: string };

/** One extended-protocol batch up to and including `Sync`, as the server gets it. */
export interface ExtendedUnit {
  readonly message: Buffer;
  readonly steps: readonly BatchStep[];
}

/** SQL and scheduling information for one unit. */
export interface UnitSubmission {
  /** Whether the batch holds an `Execute`. A batch with none is housekeeping. */
  readonly gated: boolean;
  /** The text of each executed statement. Undefined with no `Execute`, or with an unknown portal. */
  readonly sql?: string;
  /** True when the text cannot rule a lock wait out. Undefined leaves that to the text. */
  readonly canWaitOnLock?: true;
  readonly timeoutTrigger: boolean;
}

/**
 * Collects the batches of one connection and keeps what its statements and portals name. A map
 * changes only when the server confirms the message: it refuses some, and skips the rest up to
 * `Sync` after an error.
 */
export class ExtendedBatches {
  private readonly statements = new Map<string, string>();
  /**
   * A portal keeps the text it was bound with: on the server it runs that statement also after a
   * later `Parse` or a `Close` of the statement (PostgreSQL 16).
   */
  private readonly portals = new Map<string, string>();
  private parts: Buffer[] = [];
  private steps: BatchStep[] = [];

  /** Whether messages wait for their `Sync`. */
  get open(): boolean {
    return this.parts.length > 0;
  }

  /** Adds one complete `Parse`, `Bind`, `Describe`, `Execute` or `Close` message. */
  add(type: string, message: Buffer): void {
    const body = message.subarray(5);
    switch (type) {
      case "P":
        this.steps.push({ type, ...readParse(body) });
        break;
      case "B":
        this.steps.push({ type, ...readBind(body) });
        break;
      case "E":
        this.steps.push({ type, portal: readExecute(body).portal });
        break;
      case "C":
        this.steps.push({ type, ...readClose(body) });
        break;
    }
    this.parts.push(message);
  }

  /** Ends the batch with its `Sync` message. */
  end(sync: Buffer): ExtendedUnit {
    const unit = { message: Buffer.concat([...this.parts, sync]), steps: this.steps };
    this.parts = [];
    this.steps = [];
    return unit;
  }

  /**
   * Reads a batch against what the server holds. Call it when the batch goes to the server, so
   * that the units in front of it have ended.
   */
  submission(steps: readonly BatchStep[]): UnitSubmission & { readonly unsafeAfterTimeoutTrigger: boolean } {
    // What this batch itself names or closes, if the server accepts all of it.
    const statements = new Map<string, string | undefined>();
    const portals = new Map<string, string | undefined>();
    const statement = (name: string) => statements.has(name) ? statements.get(name) : this.statements.get(name);
    const portal = (name: string) => portals.has(name) ? portals.get(name) : this.portals.get(name);
    const executed: (string | undefined)[] = [];
    let parses = false;
    for (const step of steps) {
      switch (step.type) {
        case "P":
          parses = true;
          statements.set(step.statement, step.sql);
          break;
        case "B":
          portals.set(step.portal, statement(step.statement));
          break;
        case "E":
          executed.push(portal(step.portal));
          break;
        case "C":
          (step.kind === "S" ? statements : portals).set(step.name, undefined);
          break;
      }
    }
    const gated = executed.length > 0;
    const unknown = executed.some((text) => text === undefined);
    let timeoutTrigger = false;
    let unsafeAfterTimeoutTrigger = false;
    for (const text of executed) {
      const statements = text === undefined ? undefined : splitStatements(text);
      unsafeAfterTimeoutTrigger ||= timeoutTrigger &&
        (statements === undefined || statements.some(needsNeutralTimeouts));
      // A Parse that fails can still mark the connection for an extra assert.
      timeoutTrigger ||= statements?.some(isTimeoutTrigger) ?? false;
    }
    return {
      gated,
      // The line breaks keep a `--` comment at the end of one statement from hiding the next one.
      sql: gated && !unknown ? executed.join("\n;\n") : undefined,
      // Parse analysis locks each relation that the statement names. A portal that the proxy does
      // not know can run anything.
      canWaitOnLock: parses || unknown ? true : undefined,
      timeoutTrigger,
      unsafeAfterTimeoutTrigger,
    };
  }

  /** Applies a change that the server confirmed. */
  commit(change: BatchChange): void {
    switch (change.type) {
      case "P":
        this.statements.set(change.statement, change.sql);
        break;
      case "B": {
        const sql = this.statements.get(change.statement);
        if (sql === undefined) this.portals.delete(change.portal);
        else this.portals.set(change.portal, sql);
        break;
      }
      case "C":
        (change.kind === "S" ? this.statements : this.portals).delete(change.name);
        break;
    }
  }

  clear(): void {
    this.statements.clear();
    this.portals.clear();
    this.parts = [];
    this.steps = [];
  }
}
