import type { DatabaseSync } from 'node:sqlite';

export function withSQLiteTransaction<T>(
  db: DatabaseSync,
  work: () => T,
  mode: 'deferred' | 'immediate' = 'immediate',
): T {
  db.exec(mode === 'immediate' ? 'BEGIN IMMEDIATE' : 'BEGIN');
  try {
    const result = work();
    db.exec('COMMIT');
    return result;
  } catch (error) {
    try {
      db.exec('ROLLBACK');
    } catch {
      // SQLite can roll back failed statements itself.
    }
    throw error;
  }
}
