import assert from 'node:assert/strict';
import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { DatabaseSync } from 'node:sqlite';
import { test } from 'node:test';
import { SQLiteCatalog } from '../../../dist/entrypoints/sql.js';
import { RestCatalogError } from '../../../dist/error-definitions.js';

test('classifies a locked SQLite catalog during open', async (t) => {
  const root = await mkdtemp(join(tmpdir(), 'iceberg-open-busy-'));
  t.after(() => rm(root, { recursive: true, force: true }));
  const database = join(root, 'catalog.sqlite');
  const warehouse = join(root, 'warehouse');
  const catalog = await SQLiteCatalog.open(database, { warehouse });
  catalog.close();
  const lock = new DatabaseSync(database);
  try {
    lock.exec('BEGIN IMMEDIATE');
    await assert.rejects(SQLiteCatalog.open(database, {
      warehouse, busyTimeoutMs: 0,
    }), {
      icebergCode: 'COMMIT_CONFLICT',
    });
  } finally {
    lock.exec('ROLLBACK');
    lock.close();
  }
  const reopened = await SQLiteCatalog.open(database, { warehouse });
  reopened.close();
});

for (const mode of ['WAL', 'DELETE']) {
  test(`opening waits for a SQLite writer in ${mode} mode`, async (t) => {
    const root = await mkdtemp(join(tmpdir(), 'iceberg-open-wait-'));
    t.after(() => rm(root, { recursive: true, force: true }));
    const database = join(root, 'catalog.sqlite');
    const warehouse = join(root, 'warehouse');
    const catalog = await SQLiteCatalog.open(database, { warehouse });
    catalog.close();
    const lock = new DatabaseSync(database);
    lock.exec(`PRAGMA journal_mode = ${mode}; BEGIN IMMEDIATE`);
    let locked = true;
    const release = setTimeout(() => {
      lock.exec('ROLLBACK');
      locked = false;
    }, 50);
    try {
      const opened = await SQLiteCatalog.open(database, { warehouse });
      opened.close();
    } finally {
      clearTimeout(release);
      if (locked) {
        lock.exec('ROLLBACK');
      }
      lock.close();
    }
  });
}

test('preserves an explicit commit conflict on a REST create', () => {
  const error = new RestCatalogError(
    409,
    'CommitFailedException',
    'busy',
    'create',
  );
  assert.equal(error.icebergCode, 'COMMIT_CONFLICT');
  assert.equal(
    new RestCatalogError(409, 'AlreadyExistsException', 'exists', 'create')
      .icebergCode,
    'CATALOG_ALREADY_EXISTS',
  );
});
