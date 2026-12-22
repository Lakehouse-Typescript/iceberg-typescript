import assert from 'node:assert/strict';
import { test } from 'node:test';
import {
  createMetadata,
  defineSchema,
  parseMetadata,
  required,
  stringifyIcebergJson,
} from '../../dist/entrypoints/metadata.js';

const limit = { icebergCode: 'DATA_SIZE_LIMIT' };

test('deep schema definitions and metadata report a size limit', () => {
  let definition = 'int';
  let type = 'int';
  for (let id = 5001; id > 1; id--) {
    definition = { type: 'struct', fields: [required('child', definition)] };
    type = {
      type: 'struct',
      fields: [{ id, name: 'child', required: true, type }],
    };
  }
  assert.throws(() => defineSchema([required('root', definition)]), limit);
  const schema = {
    type: 'struct',
    'schema-id': 0,
    fields: [{ id: 1, name: 'root', required: true, type }],
  };
  assert.throws(() => createMetadata('file:///table', schema), limit);

  const base = createMetadata('file:///table', {
    type: 'struct',
    'schema-id': 0,
    fields: [{ id: 1, name: 'root', required: true, type: 'int' }],
  });
  base['last-column-id'] = 5001;
  const open = Array.from(
    { length: 5000 },
    (_, index) =>
      `{"type":"struct","fields":[{"id":${index + 2},` +
      '"name":"child","required":true,"type":',
  ).join('');
  const nested = open + '"int"' + '}]}'.repeat(5000);
  const json = stringifyIcebergJson(base).replace(
    '"type":"int"',
    '"type":' + nested,
  );
  assert.throws(() => parseMetadata(json), limit);
});
