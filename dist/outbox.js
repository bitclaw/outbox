import { backoffDelay, WriteMutex } from '@bitclaw/mutex';
function defaultNewId() {
    const uuid = globalThis.crypto?.randomUUID;
    if (!uuid) {
        throw new Error('crypto.randomUUID is unavailable here; pass newId (on React Native, expo-crypto randomUUID)');
    }
    return uuid.call(globalThis.crypto);
}
const describe = (error) => error instanceof Error ? error.message : String(error);
export function createOutbox(options) {
    const { store, send, maxAttempts = 10, baseDelayMs = 2000, maxDelayMs = 300_000, batchSize = 50, stopOnRetry = true, newId = defaultNewId, now = Date.now, random = Math.random } = options;
    const flushing = new WriteMutex();
    async function deliver(entry) {
        let outcome;
        try {
            outcome = await send(entry);
        }
        catch (error) {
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
    async function drain() {
        let sent = 0;
        let retried = 0;
        let dead = 0;
        for (const entry of await store.due(now(), batchSize)) {
            const result = await deliver(entry);
            if (result === 'sent')
                sent++;
            else if (result === 'dead')
                dead++;
            else {
                retried++;
                if (stopOnRetry)
                    return { sent, retried, dead, stopped: true };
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
