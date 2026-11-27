import { backoffDelay, WriteMutex } from '@bitclaw/mutex';
import type {
  FlushReport,
  OutboxCounts,
  OutboxEntry,
  OutboxStore,
  SendOutcome
} from './types.js';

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
  enqueue(
    type: string,
    payload: unknown,
    options?: { readonly id?: string }
  ): Promise<string>;
  /**
   * Send what is due. Calls run one at a time: a flush that starts while
   * another runs waits for it, then sends whatever is still due.
   */
  flush(): Promise<FlushReport>;
  /** Move dead entries back to pending, e.g. from a "retry failed" button. */
  retryDead(): Promise<number>;
  counts(): Promise<OutboxCounts>;
};

function defaultNewId(): string {
  const uuid = globalThis.crypto?.randomUUID;
  if (!uuid) {
    throw new Error(
      'crypto.randomUUID is unavailable here; pass newId (on React Native, expo-crypto randomUUID)'
    );
  }
  return uuid.call(globalThis.crypto);
}

const describe = (error: unknown): string =>
  error instanceof Error ? error.message : String(error);

export function createOutbox(options: OutboxOptions): Outbox {
  const {
    store,
    send,
    maxAttempts = 10,
    baseDelayMs = 2000,
    maxDelayMs = 300_000,
    batchSize = 50,
    stopOnRetry = true,
    newId = defaultNewId,
    now = Date.now,
    random = Math.random
  } = options;
  const flushing = new WriteMutex();

  async function deliver(
    entry: OutboxEntry
  ): Promise<'sent' | 'retried' | 'dead'> {
    let outcome: SendOutcome;
    try {
      outcome = await send(entry);
    } catch (error) {
      // A throwing send is a bug or an unexpected failure; treat it as
      // temporary so one bad deploy cannot dead-letter the whole queue.
      outcome = { status: 'retry', error: describe(error) };
    }

    if (outcome.status === 'sent') {
      await store.remove(entry.id);
      return 'sent';
    }

    const attempts = entry.attempts + 1;
    if (outcome.status === 'reject' || attempts >= maxAttempts) {
      await store.markDead(entry.id, attempts, outcome.error);
      return 'dead';
    }
    const delay = backoffDelay(attempts - 1, baseDelayMs, maxDelayMs, random);
    await store.reschedule(entry.id, attempts, now() + delay, outcome.error);
    return 'retried';
  }

  async function drain(): Promise<FlushReport> {
    let sent = 0;
    let retried = 0;
    let dead = 0;
    for (const entry of await store.due(now(), batchSize)) {
      const result = await deliver(entry);
      if (result === 'sent') sent++;
      else if (result === 'dead') dead++;
      else {
        retried++;
        if (stopOnRetry) return { sent, retried, dead, stopped: true };
      }
    }
    return { sent, retried, dead, stopped: false };
  }

  return {
    async enqueue(type, payload, enqueueOptions) {
      const id = enqueueOptions?.id ?? newId();
      const at = now();
      await store.insert({
        id,
        type,
        payload,
        createdAt: at,
        attempts: 0,
        nextAttemptAt: at,
        lastError: null,
        status: 'pending'
      });
      return id;
    },
    flush: () => flushing.acquire(drain),
    retryDead: () => store.revive(now()),
    counts: () => store.counts()
  };
}
