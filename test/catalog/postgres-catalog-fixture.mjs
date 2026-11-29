import { randomBytes } from 'node:crypto';
import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { Pool } from 'pg';

const connectionString = process.env.ICEBERG_POSTGRES_TEST_URL;

const schema = {
  type: 'struct',
  'schema-id': 0,
  fields: [{ id: 1, name: 'id', type: 'long', required: true }],
};

async function fixture(t) {
  const warehouse = await mkdtemp(join(tmpdir(), 'iceberg-postgres-'));
  const pool = new Pool({ connectionString });
  const name = 'test_' + randomBytes(8).toString('hex');
  t.after(async () => {
    try {
      await pool.query('DROP SCHEMA IF EXISTS ' + name + ' CASCADE');
    } finally {
      await pool.end();
      await rm(warehouse, { force: true, recursive: true });
    }
  });
  await pool.query('CREATE SCHEMA ' + name);
  const db = new Pool({ connectionString, options: '-c search_path=' + name });
  t.after(() => db.end());
  return { db, warehouse };
}

const readRows = async (table) =>
  (await Array.fromAsync(table.scan())).map((row) => row.id).sort();

export { connectionString, fixture, readRows, schema };
