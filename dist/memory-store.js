/** An in-memory store for tests and demos. Nothing survives a restart. */
export function createMemoryStore() {
    const entries = new Map();
    const update = (id, change) => {
        const entry = entries.get(id);
        if (entry)
            entries.set(id, { ...entry, ...change });
    };
    return {
        async insert(entry) {
            if (!entries.has(entry.id))
                entries.set(entry.id, entry);
        },
        async due(now, limit) {
            return [...entries.values()]
                .filter(e => e.status === 'pending' && e.nextAttemptAt <= now)
                .sort((a, b) => a.createdAt - b.createdAt)
                .slice(0, limit);
        },
        async remove(id) {
            entries.delete(id);
        },
        async reschedule(id, attempts, nextAttemptAt, lastError) {
            update(id, { attempts, nextAttemptAt, lastError });
        },
        async markDead(id, attempts, lastError) {
            update(id, { attempts, lastError, status: 'dead' });
        },
        async revive(now) {
            let revived = 0;
            for (const entry of entries.values()) {
                if (entry.status !== 'dead')
                    continue;
                entries.set(entry.id, {
                    ...entry,
                    status: 'pending',
                    attempts: 0,
                    nextAttemptAt: now
                });
                revived++;
            }
            return revived;
        },
        async counts() {
            let pending = 0;
            let dead = 0;
            for (const entry of entries.values()) {
                if (entry.status === 'dead')
                    dead++;
                else
                    pending++;
            }
            return { pending, dead };
        }
    };
}
