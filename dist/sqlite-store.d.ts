import type { OutboxStore } from './types.js';
type BindValue = string | number | null;
/**
 * The async SQLite surface the store needs. expo-sqlite's SQLiteDatabase
 * (openDatabaseAsync) has these methods as-is; another driver needs a
 * thin wrapper.
 */
export type SqliteDatabase = {
    execAsync(source: string): Promise<void>;
    runAsync(source: string, params: BindValue[]): Promise<unknown>;
    getAllAsync<T>(source: string, params: BindValue[]): Promise<T[]>;
};
/**
 * A store in one SQLite table, created if missing. Turns on WAL so reads
 * never wait on a write. Each method is a single statement, so each is
 * atomic without an explicit transaction.
 */
export declare function createSqliteStore(db: SqliteDatabase, options?: {
    readonly table?: string;
}): Promise<OutboxStore>;
export {};
//# sourceMappingURL=sqlite-store.d.ts.map