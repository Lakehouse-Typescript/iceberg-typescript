import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { LocalTable } from '../../dist/entrypoints/table.js';

const field = (id, name, type, required = false) => ({
  id,
  name,
  type,
  required,
});

const schema = (fields) => ({ type: 'struct', 'schema-id': 0, fields });

async function local(t, fields, props) {
  const dir = await mkdtemp(join(tmpdir(), 'iceberg-arrow-'));
  t.after(() => rm(dir, { recursive: true, force: true }));
  return LocalTable.create(dir, schema(fields), {
    formatVersion: 3,
    properties: props,
  });
}

export { field, local, schema };
