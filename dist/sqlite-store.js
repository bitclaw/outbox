const TABLE_NAME = /^[A-Za-z_][A-Za-z0-9_]*$/;
const toEntry = (row) => ({
    id: row.id,
    type: row.type,
    payload: JSON.parse(row.payload),
    createdAt: row.created_at,
    attempts: row.attempts,
    nextAttemptAt: row.next_attempt_at,
    lastError: row.last_error,
    status: row.status
});
/**
 * A store in one SQLite table, created if missing. Turns on WAL so reads
 * never wait on a write. Each method is a single statement, so each is
 * atomic without an explicit transaction.
 */
export async function createSqliteStore(db, options = {}) {
    const table = options.table ?? 'outbox';
    if (!TABLE_NAME.test(table))
        throw new Error(`Invalid table name: ${table}`);
    await db.execAsync(`
    PRAGMA journal_mode = WAL;
    CREATE TABLE IF NOT EXISTS ${table} (
      id TEXT PRIMARY KEY NOT NULL,
      type TEXT NOT NULL,
      payload TEXT NOT NULL,
      created_at INTEGER NOT NULL,
      attempts INTEGER NOT NULL DEFAULT 0,
      next_attempt_at INTEGER NOT NULL,
      last_error TEXT,
      status TEXT NOT NULL DEFAULT 'pending'
    );
    CREATE INDEX IF NOT EXISTS ${table}_due ON ${table} (status, next_attempt_at);
  `);
    return {
        async insert(entry) {
            // OR IGNORE: enqueueing the same id twice keeps the first, so a
            // caller that retries enqueue cannot create a duplicate.
            await db.runAsync(`INSERT OR IGNORE INTO ${table}
          (id, type, payload, created_at, attempts, next_attempt_at, last_error, status)
         VALUES (?, ?, ?, ?, ?, ?, ?, ?)`, [
                entry.id,
                entry.type,
                JSON.stringify(entry.payload),
                entry.createdAt,
                entry.attempts,
                entry.nextAttemptAt,
                entry.lastError,
                entry.status
            ]);
        },
        async due(now, limit) {
            const rows = await db.getAllAsync(`SELECT * FROM ${table}
         WHERE status = 'pending' AND next_attempt_at <= ?
         ORDER BY created_at, rowid LIMIT ?`, [now, limit]);
            return rows.map(toEntry);
        },
        async remove(id) {
            await db.runAsync(`DELETE FROM ${table} WHERE id = ?`, [id]);
        },
        async reschedule(id, attempts, nextAttemptAt, lastError) {
            await db.runAsync(`UPDATE ${table} SET attempts = ?, next_attempt_at = ?, last_error = ? WHERE id = ?`, [attempts, nextAttemptAt, lastError, id]);
        },
        async markDead(id, attempts, lastError) {
            await db.runAsync(`UPDATE ${table} SET attempts = ?, last_error = ?, status = 'dead' WHERE id = ?`, [attempts, lastError, id]);
        },
        async revive(now) {
            const dead = await db.getAllAsync(`SELECT COUNT(*) AS n FROM ${table} WHERE status = 'dead'`, []);
            await db.runAsync(`UPDATE ${table} SET status = 'pending', attempts = 0, next_attempt_at = ? WHERE status = 'dead'`, [now]);
            return dead[0]?.n ?? 0;
        },
        async counts() {
            const rows = await db.getAllAsync(`SELECT status, COUNT(*) AS n FROM ${table} GROUP BY status`, []);
            const count = (status) => rows.find(r => r.status === status)?.n ?? 0;
            return { pending: count('pending'), dead: count('dead') };
        }
    };
}
