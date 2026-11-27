import { describe, expect, test } from 'bun:test';
import { createMemoryStore } from './memory-store.js';
import { createOutbox } from './outbox.js';
import type { OutboxEntry, SendOutcome } from './types.js';

// A clock the test moves by hand; no real time passes.
function setup(
  outcomes: (entry: OutboxEntry) => SendOutcome | Promise<SendOutcome>,
  options: { maxAttempts?: number; stopOnRetry?: boolean } = {}
) {
  let clock = 1000;
  let ids = 0;
  const sent: string[] = [];
  const store = createMemoryStore();
  const outbox = createOutbox({
    store,
    send: async entry => {
      const outcome = await outcomes(entry);
      if (outcome.status === 'sent') sent.push(entry.id);
      return outcome;
    },
    newId: () => `id-${++ids}`,
    now: () => clock,
    random: () => 0,
    baseDelayMs: 100,
    ...options
  });
  const advance = (ms: number) => {
    clock += ms;
  };
  return { outbox, store, sent, advance };
}

describe('createOutbox', () => {
  test('sends what was enqueued, then forgets it', async () => {
    const { outbox, sent } = setup(() => ({ status: 'sent' }));
    const id = await outbox.enqueue('job.started', { jobId: 7 });

    expect(await outbox.flush()).toEqual({
      sent: 1,
      retried: 0,
      dead: 0,
      stopped: false
    });
    expect(sent).toEqual([id]);
    expect(await outbox.counts()).toEqual({ pending: 0, dead: 0 });
  });

  test('hands send the id as the idempotency key', async () => {
    const seen: string[] = [];
    const { outbox } = setup(entry => {
      seen.push(entry.id);
      return { status: 'sent' };
    });
    await outbox.enqueue('job.started', {}, { id: 'client-uuid' });
    await outbox.flush();
    expect(seen).toEqual(['client-uuid']);
  });

  test('backs off after a temporary failure and sends once due', async () => {
    let online = false;
    const { outbox, advance } = setup(() =>
      online ? { status: 'sent' } : { status: 'retry', error: 'no signal' }
    );
    await outbox.enqueue('job.started', {});

    expect(await outbox.flush()).toMatchObject({ retried: 1, stopped: true });
    online = true;
    expect(await outbox.flush()).toMatchObject({ sent: 0 });
    advance(100);
    expect(await outbox.flush()).toMatchObject({ sent: 1 });
  });

  test('stops at the first temporary failure', async () => {
    const tried: string[] = [];
    const { outbox } = setup(entry => {
      tried.push(entry.id);
      return { status: 'retry', error: 'no signal' };
    });
    await outbox.enqueue('a', {});
    await outbox.enqueue('b', {});
    await outbox.flush();
    expect(tried).toEqual(['id-1']);
  });

  test('dead-letters a permanent rejection right away', async () => {
    const { outbox } = setup(() => ({
      status: 'reject',
      error: '422 invalid'
    }));
    await outbox.enqueue('job.started', {});
    expect(await outbox.flush()).toMatchObject({ dead: 1 });
    expect(await outbox.counts()).toEqual({ pending: 0, dead: 1 });
  });

  test('dead-letters after maxAttempts, and retryDead sends it again', async () => {
    let online = false;
    const { outbox, advance } = setup(
      () => (online ? { status: 'sent' } : { status: 'retry', error: '503' }),
      { maxAttempts: 2 }
    );
    await outbox.enqueue('job.started', {});
    await outbox.flush();
    advance(10_000);
    expect(await outbox.flush()).toMatchObject({ dead: 1 });

    online = true;
    expect(await outbox.retryDead()).toBe(1);
    expect(await outbox.flush()).toMatchObject({ sent: 1 });
  });

  test('treats a throwing send as temporary', async () => {
    const { outbox } = setup(() => {
      throw new Error('bug');
    });
    await outbox.enqueue('job.started', {});
    expect(await outbox.flush()).toMatchObject({ retried: 1, dead: 0 });
  });

  test('overlapping flushes never send an entry twice', async () => {
    let release!: () => void;
    const gate = new Promise<void>(resolve => {
      release = resolve;
    });
    let calls = 0;
    const { outbox, sent } = setup(async () => {
      calls++;
      await gate;
      return { status: 'sent' };
    });
    await outbox.enqueue('job.started', {});

    const first = outbox.flush();
    const second = outbox.flush();
    release();
    await Promise.all([first, second]);

    expect(calls).toBe(1);
    expect(sent).toEqual(['id-1']);
  });
});
