import { setTimeout as delay } from 'node:timers/promises';
import type { DatabaseSync } from 'node:sqlite';
import { sqliteBusy } from './database.js';

interface AsyncTransactionState {
  active: boolean;
  pending: number;
  queue: Promise<void>;
}

const asyncTransactions = new WeakMap<DatabaseSync, AsyncTransactionState>();

function transactionState(db: DatabaseSync): AsyncTransactionState {
  let state = asyncTransactions.get(db);
  if (!state) {
    state = { active: false, pending: 0, queue: Promise.resolve() };
    asyncTransactions.set(db, state);
  }
  return state;
}

export async function retrySQLiteBusy<T>(
  work: () => T,
  busyTimeoutMs: number,
): Promise<T> {
  const deadline = Date.now() + busyTimeoutMs;
  let waitMs = Math.min(10, busyTimeoutMs);
  for (;;) {
    try {
      return work();
    } catch (error) {
      if (!sqliteBusy(error) || Date.now() >= deadline) {
        throw error;
      }
      await delay(Math.min(waitMs, Math.max(1, deadline - Date.now())));
      waitMs = Math.min(waitMs * 2, 100);
    }
  }
}

export async function beginSQLiteTransaction(
  db: DatabaseSync,
  busyTimeoutMs: number,
): Promise<void> {
  db.exec('PRAGMA busy_timeout = 0');
  try {
    await retrySQLiteBusy(() => db.exec('BEGIN IMMEDIATE'), busyTimeoutMs);
  } finally {
    db.exec('PRAGMA busy_timeout = ' + busyTimeoutMs);
  }
}

export function hasPendingSQLiteAsyncTransaction(db: DatabaseSync): boolean {
  return transactionState(db).pending > 0;
}

export function isSQLiteAsyncTransactionActive(db: DatabaseSync): boolean {
  return transactionState(db).active;
}

export function withSQLiteAsyncTransaction<T>(
  db: DatabaseSync,
  work: () => Promise<T>,
): Promise<T> {
  const state = transactionState(db);
  const previous = state.queue;
  state.pending += 1;
  const transaction = previous.then(async () => {
    state.active = true;
    try {
      return await work();
    } finally {
      state.active = false;
      state.pending -= 1;
    }
  });
  state.queue = transaction.then(() => undefined, () => undefined);
  return transaction;
}
