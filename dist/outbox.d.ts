import type { FlushReport, OutboxCounts, OutboxEntry, OutboxStore, SendOutcome } from './types.js';
export type OutboxOptions = {
    readonly store: OutboxStore;
    /** Deliver one entry. Must not throw for a network failure: return retry. */
    readonly send: (entry: OutboxEntry) => Promise<SendOutcome>;
    /** Attempts before an entry is dead-lettered. Default 10. */
    readonly maxAttempts?: number;
    /** Backoff base and cap in ms. Defaults 2000 and 300000 (5 minutes). */
    readonly baseDelayMs?: number;
    readonly maxDelayMs?: number;
    /** Entries per flush. Default 50. */
    readonly batchSize?: number;
    /**
     * Stop the flush at the first `retry`. Default true: with no signal, every
     * later send fails too, and trying them only burns battery.
     */
    readonly stopOnRetry?: boolean;
    /** UUID source. Default crypto.randomUUID; on React Native pass expo-crypto's. */
    readonly newId?: () => string;
    readonly now?: () => number;
    readonly random?: () => number;
};
export type Outbox = {
    /** Save an event locally. Returns its id, the idempotency key. */
    enqueue(type: string, payload: unknown, options?: {
        readonly id?: string;
    }): Promise<string>;
    /**
     * Send what is due. Calls run one at a time: a flush that starts while
     * another runs waits for it, then sends whatever is still due.
     */
    flush(): Promise<FlushReport>;
    /** Move dead entries back to pending, e.g. from a "retry failed" button. */
    retryDead(): Promise<number>;
    counts(): Promise<OutboxCounts>;
};
export declare function createOutbox(options: OutboxOptions): Outbox;
//# sourceMappingURL=outbox.d.ts.map