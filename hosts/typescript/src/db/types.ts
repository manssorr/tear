/**
 * The contract between `DbGates` (the database-agnostic statement scheduler in `gates.ts`) and a
 * driver adapter (`mysql2.ts`; a `pg` adapter would implement the same interfaces).
 *
 * An adapter intercepts every command a database client sends on each physical connection and
 * hands it to `GatedConnection.submit`. The gates decide when each one is sent: one command in
 * flight per connection, in the connection's own order, and every gated statement at the head of
 * its connection is a choice point tear picks among (the `db` decision stream). A released
 * statement may block on a lock the server holds; the adapter's `LockProbe` tells the gates which
 * connections are waiting, so tear chooses another connection instead of hanging.
 */

/**
 * The SQL text rules for the database that the gates control. Each method must be a pure function
 * that never throws: the gates call them while they settle a statement, and a throw there would
 * leave the statement unsettled.
 */
export interface SqlDialect {
  /** Returns the short SQL summary in a statement's label. */
  summarizeSql(sql: string): string;
  /** Returns true if the SQL is eligible for a lock-wait timeout. */
  canWaitOnLock(sql: string): boolean;
  /** Returns true if successful completion can release transaction locks and invalidate prior waits. */
  endsTransaction(sql: string): boolean;
}

/** Which connections the server has waiting on a lock right now. */
export interface LockSnapshot {
  /** Server connection ids (as strings) waiting on a row, table or metadata lock. */
  readonly waiting: ReadonlySet<string>;
  /** Wait-for edges `[waiter, holder]` between server connection ids, where the server knows them. */
  readonly edges: ReadonlyArray<readonly [string, string]>;
}

/** The server-side view the gates poll while released statements are in flight. */
export interface LockProbe {
  /** A live snapshot of lock waits (never a cached one). */
  snapshot(): Promise<LockSnapshot>;
  /**
   * Ends the statement running on server connection `serverId` the way a lock-wait timeout would:
   * the connection stays open. MySQL rolls back the statement and keeps the transaction open.
   * PostgreSQL aborts the active transaction or subtransaction and releases its locks. The submitter sees
   * `timedOut()` true and reports the driver's lock-wait-timeout error.
   * A probe may resolve with whether it sent the cancel. A rejection fails the trial.
   */
  interrupt(serverId: string): Promise<void | "sent" | "not sent">;
  /** Releases the probe's own resources (its monitor connection). Best effort, never throws. */
  close(): void;
}

/** One command an adapter hands to the gates. */
export interface Submission {
  /** The SQL text, when the command has one (used for the label). */
  readonly sql?: string;
  /**
   * Whether this command is a choice point. Data statements (queries, executes, BEGIN, COMMIT,
   * ROLLBACK) are; protocol housekeeping (prepare, ping, quit, close-statement, change-user) is
   * not: it is sent as soon as it reaches the head of its connection, still in order.
   */
  readonly gated: boolean;
  /** Overrides what the dialect says about `sql`, for a command whose text the adapter does not know. */
  readonly canWaitOnLock?: boolean;
  /** Sends the command to the server now. The adapter calls `handle.done()` when it finished. */
  send(): void;
  /** Fails the command without sending it (teardown, or the connection closing). */
  fail(error: Error): void;
}

/** What `submit` returns: the adapter reports completion through it. */
export interface StatementHandle {
  /**
   * The server answered (a result or an error): the next command on the connection may go. Pass
   * the driver's error code (mysql2's `err.code`, say) when it answered with one; the gates put
   * it on the statement's `db.done` trace event.
   */
  done(error?: string): void;
  /** True once the gates ended this statement as a lock-wait timeout (see `LockProbe.interrupt`). */
  timedOut(): boolean;
}

/** A physical connection the gates order commands on. */
export interface GatedConnection {
  /** A stable logical name in creation order: `c1`, `c2`, … (never the server's thread id). */
  readonly name: string;
  /** Queues a command behind the connection's earlier ones. */
  submit(submission: Submission): StatementHandle;
  /** Fails every queued, unsent command with `error` (the connection is ending). */
  close(error: Error): void;
}

/** How an adapter registers a connection with the gates. */
export interface ConnectionOptions {
  /** The server's id for this connection once known (mysql2's `threadId`), as a string. */
  serverId(): string | undefined;
  /** The probe for the server this connection talks to. */
  readonly probe: LockProbe;
}
