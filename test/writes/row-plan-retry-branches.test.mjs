import assert from 'node:assert/strict';
import test from 'node:test';
import { buildInitialMetadata } from '../../dist/metadata/index.js';
import { ENCRYPTION_KEY_ID } from '../../dist/table/properties.js';
import { validateRowChangeRetry } from '../../dist/write/rows/plan.js';

const schema = {
  type: 'struct',
  'schema-id': 0,
  fields: [{ id: 1, name: 'id', type: 'long', required: true }],
};
const table = () => buildInitialMetadata(
  'file:///warehouse/table', schema, { formatVersion: 2 },
).metadata;

test('accepts a refreshed table with the same row-write metadata', () => {
  const metadata = table();
  assert.doesNotThrow(() => validateRowChangeRetry(metadata, metadata));
});

test('rejects a replaced table UUID', () => {
  const initial = table();
  assert.throws(
    () => validateRowChangeRetry(initial, {
      ...initial,
      'table-uuid': '00000000-0000-0000-0000-000000000000',
    }),
    /Table UUID changed during row change/,
  );
});

test('rejects a changed table location', () => {
  const initial = table();
  assert.throws(
    () => validateRowChangeRetry(initial, {
      ...initial,
      location: 'file:///warehouse/other',
    }),
    /Table location changed during row change/,
  );
});

test('rejects a changed table format version', () => {
  const initial = table();
  assert.throws(
    () => validateRowChangeRetry(initial, {
      ...initial,
      'format-version': 3,
    }),
    /Table format version changed during row change/,
  );
});

test('rejects a changed current schema', () => {
  const initial = table();
  const evolved = { ...schema, 'schema-id': 1 };
  assert.throws(
    () => validateRowChangeRetry(initial, {
      ...initial,
      schemas: [...initial.schemas, evolved],
      'current-schema-id': 1,
    }),
    /Schema or partition spec changed during row change/,
  );
});

test('rejects a changed default partition spec', () => {
  const initial = table();
  assert.throws(
    () => validateRowChangeRetry(initial, {
      ...initial,
      'partition-specs': [
        ...initial['partition-specs'], { 'spec-id': 1, fields: [] },
      ],
      'default-spec-id': 1,
    }),
    /Schema or partition spec changed during row change/,
  );
});

test('rejects a changed table encryption key', () => {
  const initial = table();
  assert.throws(
    () => validateRowChangeRetry(initial, {
      ...initial,
      properties: { [ENCRYPTION_KEY_ID]: 'kms-key-2' },
    }),
    /Table encryption key changed during row change/,
  );
});

test('rejects a changed ORC table encryption policy', () => {
  const initial = table();
  assert.throws(
    () => validateRowChangeRetry(initial, {
      ...initial,
      properties: {
        'write.orc.column-encryption': JSON.stringify({
          provider: 0,
          keys: [{
            fieldId: 1,
            name: 'key',
            version: 1,
            algorithm: 'aes-128-ctr',
          }],
        }),
      },
    }),
    /ORC table encryption policy changed during row change/,
  );
});
