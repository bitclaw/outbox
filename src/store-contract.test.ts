import { Database } from 'bun:sqlite';
import { describe, expect, test } from 'bun:test';
import { createMemoryStore } from './memory-store.js';
import { createSqliteStore, type SqliteDatabase } from './sqlite-store.js';
import type { OutboxEntry, OutboxStore } from './types.js';

// The async surface expo-sqlite exposes, over bun:sqlite, so the SQL the
// phone runs is the SQL under test.
function bunDriver(): SqliteDatabase {
  const db = new Database(':memory:');
  return {
    execAsync: async source => void db.exec(source),
    runAsync: async (source, params) => db.query(source).run(...params),
    getAllAsync: async <T>(
      source: string,
      params: (string | number | null)[]
    ) => db.query(source).all(...params) as T[]
  };
}

const entry = (
  id: string,
  createdAt: number,
  change: Partial<OutboxEntry> = {}
): OutboxEntry => ({
  id,
  type: 'job.started',
  payload: { jobId: id, at: createdAt },
  createdAt,
  attempts: 0,
  nextAttemptAt: createdAt,
  lastError: null,
  status: 'pending',
  ...change
});

const stores: Array<[string, () => Promise<OutboxStore>]> = [
  ['memory', async () => createMemoryStore()],
  ['sqlite', () => createSqliteStore(bunDriver())]
];

for (const [name, make] of stores) {
  describe(`${name} store`, () => {
    test('returns due entries oldest first, with the payload intact', async () => {
      const store = await make();
      await store.insert(entry('b', 20));
      await store.insert(entry('a', 10));
      await store.insert(entry('later', 5, { nextAttemptAt: 1000 }));

      const due = await store.due(100, 10);
      expect(due.map(e => e.id)).toEqual(['a', 'b']);
      expect(due[0]?.payload).toEqual({ jobId: 'a', at: 10 });
    });

    test('keeps the first insert of an id', async () => {
      const store = await make();
      await store.insert(entry('a', 10, { type: 'first' }));
      await store.insert(entry('a', 10, { type: 'second' }));
      expect((await store.due(100, 10)).map(e => e.type)).toEqual(['first']);
    });

    test('limits the batch', async () => {
      const store = await make();
      for (const i of [1, 2, 3]) await store.insert(entry(`e${i}`, i));
      expect(await store.due(100, 2)).toHaveLength(2);
    });

    test('reschedules, removes, dead-letters and revives', async () => {
      const store = await make();
      await store.insert(entry('retry', 1));
      await store.insert(entry('gone', 2));
      await store.insert(entry('dead', 3));

      await store.reschedule('retry', 1, 500, 'timeout');
      await store.remove('gone');
      await store.markDead('dead', 4, 'rejected');

      expect(await store.due(100, 10)).toEqual([]);
      expect(await store.counts()).toEqual({ pending: 1, dead: 1 });
      expect((await store.due(500, 10))[0]).toMatchObject({
        id: 'retry',
        attempts: 1,
        lastError: 'timeout'
      });

      expect(await store.revive(600)).toBe(1);
      expect(await store.counts()).toEqual({ pending: 2, dead: 0 });
      expect(
        (await store.due(600, 10)).find(e => e.id === 'dead')
      ).toMatchObject({
        attempts: 0,
        status: 'pending'
      });
    });
  });
}

test('sqlite store refuses an unsafe table name', async () => {
  await expect(
    createSqliteStore(bunDriver(), { table: 'x; DROP TABLE y' })
  ).rejects.toThrow('Invalid table name');
});
