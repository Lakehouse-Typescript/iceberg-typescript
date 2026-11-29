import assert from 'node:assert/strict';
import { join } from 'node:path';
import { IcebergTable } from '../../dist/index.js';
import { LocalTable } from '../../dist/entrypoints/table.js';

const [mode, warehouse, outside] = process.argv.slice(2);
const schema = {
  type: 'struct',
  'schema-id': 0,
  fields: [{ id: 1, name: 'id', type: 'int', required: true }],
};
const create = (directory) =>
  LocalTable.create(directory, schema, { durability: 'buffered' });

if (mode === 'seed') {
  await create(join(warehouse, 'table'));
} else {
  assert.ok(process.versions.deno);

  const table = await create(join(warehouse, 'table'));
  const opened = await IcebergTable.fromMetadata(
    (await table.append([{ id: 1 }])).metadataLocation,
  );
  assert.deepEqual(await Array.fromAsync(opened.scan()), [{ id: 1 }]);
  await assert.rejects(
    IcebergTable.fromMetadata(
      join(outside, 'table', 'metadata', 'v1.metadata.json'),
    ),
    { name: 'NotCapable' },
  );
  await assert.rejects(create(join(outside, 'write')), { name: 'NotCapable' });
}
