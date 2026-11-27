# @bitclaw/outbox

Offline-first outbox. Save each event locally the moment it happens, then deliver it when the network allows, with backoff, idempotency keys and a dead-letter state. Built for field apps that lose signal: a technician taps "start job" in a basement, and the start time reaches the server when the phone is back online.

> Part of [Warpkit](https://warpkit.dev/?utm_source=github&utm_medium=readme), my TypeScript SaaS starter.
> I'm open for consulting on this kind of work: [bitclaw.com/hire](https://bitclaw.com/hire?utm_source=github&utm_medium=readme).

## Install

```bash
npm install @bitclaw/outbox
```

## Use it with expo-sqlite

`createSqliteStore` takes any database with `execAsync`, `runAsync` and `getAllAsync`, which is expo-sqlite's `SQLiteDatabase` as-is. No Expo dependency in this package.

```ts
import { createOutbox, createSqliteStore } from '@bitclaw/outbox';
import { randomUUID } from 'expo-crypto';
import { openDatabaseAsync } from 'expo-sqlite';

const db = await openDatabaseAsync('app.db');

const outbox = createOutbox({
  store: await createSqliteStore(db),
  newId: randomUUID,
  send: async entry => {
    try {
      const res = await fetch(`${API_URL}/v1/events`, {
        method: 'POST',
        headers: { 'content-type': 'application/json', 'idempotency-key': entry.id },
        body: JSON.stringify({ type: entry.type, payload: entry.payload })
      });
      if (res.ok) return { status: 'sent' };
      if (res.status >= 500 || res.status === 429) return { status: 'retry', error: `${res.status}` };
      return { status: 'reject', error: `${res.status}` };
    } catch {
      return { status: 'retry', error: 'no signal' };
    }
  }
});

await outbox.enqueue('job.started', { jobId, at: Date.now(), location });
void outbox.flush();
```

Call `flush()` when it is likely to work: after `enqueue`, when the app comes to the foreground, when connectivity returns.

## How delivery works

| `send` returns | What happens |
|---|---|
| `{ status: 'sent' }` | The entry is removed. |
| `{ status: 'retry', error }` | Temporary failure (no signal, 5xx, timeout). Retried later with exponential backoff and jitter. The flush stops here by default: with no signal, the rest would fail too. |
| `{ status: 'reject', error }` | Permanent failure (validation, 4xx). The entry is dead-lettered at once instead of retried forever. |
| throws | Treated as `retry`, so one bad release cannot dead-letter the queue. |

After `maxAttempts` (default 10) a retried entry is dead-lettered too. Dead entries stay in the store; `retryDead()` puts them back, and `counts()` reports `{ pending, dead }` for a sync indicator.

## The server must deduplicate

Delivery is at least once: a request can reach the server and the phone can lose signal before the response arrives. The next flush sends the same entry again. Every entry has an `id` (a UUID); send it as an idempotency key and have the server ignore an id it has already processed.

## Guarantees

- `flush()` calls run one at a time. A flush that starts while another runs waits for it, then sends whatever is still due. An entry is never sent twice by overlapping flushes.
- Each store method is one atomic statement. No transaction is held across a network call.
- Enqueueing an id that already exists keeps the first entry.
- Entries are delivered oldest first.

## Options

| Option | Default |
|---|---|
| `store` | required: `createSqliteStore(db)` or `createMemoryStore()` (tests) |
| `send` | required |
| `newId` | `crypto.randomUUID`; on React Native pass `expo-crypto`'s `randomUUID` |
| `maxAttempts` | `10` |
| `baseDelayMs`, `maxDelayMs` | `2000`, `300000` (5 minutes) |
| `batchSize` | `50` per flush |
| `stopOnRetry` | `true` |
| `now`, `random` | `Date.now`, `Math.random`; inject them to test without waiting |

## Other drivers

Wrap a synchronous driver in three async methods. For `bun:sqlite`:

```ts
import { Database } from 'bun:sqlite';

const db = new Database('app.db');
const store = await createSqliteStore({
  execAsync: async sql => void db.exec(sql),
  runAsync: async (sql, params) => db.query(sql).run(...params),
  getAllAsync: async (sql, params) => db.query(sql).all(...params)
});
```

## License

MIT
