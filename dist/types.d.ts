export type OutboxStatus = 'pending' | 'dead';
export type OutboxEntry<P = unknown> = {
    /** Idempotency key. Send it to the server so a replay is a no-op. */
    readonly id: string;
    readonly type: string;
    readonly payload: P;
    readonly createdAt: number;
    readonly attempts: number;
    readonly nextAttemptAt: number;
    readonly lastError: string | null;
    readonly status: OutboxStatus;
};
export type OutboxCounts = {
    readonly pending: number;
    readonly dead: number;
};
/**
 * Where entries live. Every method is one atomic write or read; the outbox
 * never holds a transaction across a network call.
 */
export type OutboxStore = {
    insert(entry: OutboxEntry): Promise<void>;
    /** Pending entries with nextAttemptAt <= now, oldest first. */
    due(now: number, limit: number): Promise<OutboxEntry[]>;
    /** Delivered: the entry is gone. */
    remove(id: string): Promise<void>;
    /** Failed, try again at nextAttemptAt. */
    reschedule(id: string, attempts: number, nextAttemptAt: number, lastError: string): Promise<void>;
    /** Failed for good: kept as dead for a person to inspect or retry. */
    markDead(id: string, attempts: number, lastError: string): Promise<void>;
    /** Dead entries back to pending, due now. Returns how many. */
    revive(now: number): Promise<number>;
    counts(): Promise<OutboxCounts>;
};
/**
 * What one delivery attempt achieved. `retry` is temporary (no signal, 5xx,
 * timeout); `reject` is permanent (validation, 4xx) and dead-letters the
 * entry instead of retrying it forever.
 */
export type SendOutcome = {
    readonly status: 'sent';
} | {
    readonly status: 'retry';
    readonly error: string;
} | {
    readonly status: 'reject';
    readonly error: string;
};
export type FlushReport = {
    readonly sent: number;
    readonly retried: number;
    readonly dead: number;
    /** Stopped early: a `retry` with `stopOnRetry` (no signal, so stop). */
    readonly stopped: boolean;
};
//# sourceMappingURL=types.d.ts.map