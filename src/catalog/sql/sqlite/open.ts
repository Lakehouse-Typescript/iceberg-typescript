import { fileURLToPath } from 'node:url';
import type { DatabaseSync } from 'node:sqlite';
import { catalogError } from '../../errors.js';

export const defaultSQLiteBusyTimeoutMs = 0;

export function validateSQLiteBusyTimeout(
  value: number,
  label: string,
): number {
  if (
    !Number.isSafeInteger(value) || value < 0 || value > 0x7fffffff
  ) {
    throw catalogError(
      'INVALID_ARGUMENT', `Invalid SQLite ${label} busy timeout`,
    );
  }
  return value;
}

export async function openSQLiteDatabase(
  database: string | URL,
): Promise<{ db: DatabaseSync; filename: string }> {
  const { DatabaseSync } = await import('node:sqlite');
  const filename = database instanceof URL
    ? fileURLToPath(database)
    : database;
  return { db: new DatabaseSync(filename), filename };
}
