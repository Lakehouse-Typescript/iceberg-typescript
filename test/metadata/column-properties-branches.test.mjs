import assert from 'node:assert/strict';
import test from 'node:test';
import {
  planColumnPropertyChanges,
  parquetDictionaryPrefix,
} from '../../dist/metadata/schema/column-properties.js';

function schema(fields) {
  return { type: 'struct', 'schema-id': 0, fields };
}

function field(id, name) {
  return { id, name, type: 'int', required: false };
}

test('rejects conflicting settings mapped to the same renamed path', () => {
  const before = schema([field(1, 'left'), field(2, 'right')]);
  const after = schema([field(1, 'merged'), field(2, 'merged')]);
  assert.throws(() => planColumnPropertyChanges(before, after, {
    [parquetDictionaryPrefix + 'left']: 'true',
    [parquetDictionaryPrefix + 'right']: 'false',
  }), {
    icebergCode: 'INVALID_ARGUMENT',
    message: 'Conflicting column settings for ' +
      parquetDictionaryPrefix + 'merged',
  });
});
