import assert from 'node:assert/strict';
import { test } from 'node:test';
import { clonePredicate } from '../dist/predicate/clone.js';
import { bindPredicate } from '../dist/predicate/index.js';

const schema = {
  type: 'struct',
  'schema-id': 0,
  fields: [{ id: 1, name: 'id', type: 'int', required: true }],
};

test('reports malformed compound predicates as invalid arguments', () => {
  for (const predicate of [
    null,
    { op: 'and' },
    { op: 'or', predicates: null },
    { op: 'and', predicates: [null] },
    { op: 'not' },
    { op: 'not', predicate: { op: 'and' } },
  ]) {
    assert.throws(() => clonePredicate(predicate), {
      icebergCode: 'INVALID_ARGUMENT',
    });
    assert.throws(() => bindPredicate(schema, predicate), {
      icebergCode: 'INVALID_ARGUMENT',
    });
  }
});
