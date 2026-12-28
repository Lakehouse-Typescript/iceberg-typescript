import assert from 'node:assert/strict';
import test from 'node:test';
import { bindPredicate } from '../../dist/predicate/index.js';
import { compareValues } from '../../dist/metrics/bounds-values.js';

const schema = { type: 'struct', 'schema-id': 0, fields: [
  { id: 1, name: 'key', type: 'uuid', required: false },
] };
const low = '7fffffff-ffff-ffff-ffff-ffffffffffff';
const middle = '80000000-0000-0000-7fff-ffffffffffff';
const high = '80000000-0000-0000-8000-000000000000';
const invalid = { icebergCode: 'INVALID_ARGUMENT' };
const ref = { type: 'reference', name: 'key' };
const literal = (value) => ({ type: 'literal', value, 'data-type': 'uuid' });

test('compares UUIDs in unsigned byte order across both sign bits', () => {
  const upper = middle.toUpperCase();
  assert.equal(compareValues('uuid', upper, middle), 0);
  assert.equal(compareValues('uuid', low, upper), -1);
  assert.equal(compareValues('uuid', high, middle), 1);
  assert.throws(() => compareValues('uuid', low, 'bad'), invalid);
  const keys = [low.toUpperCase(), middle, high, null];
  for (const [op, expected] of [
    ['eq', [false, true, false, false]],
    ['neq', [true, false, true, true]],
    ['lt', [true, false, false, false]],
    ['lte', [true, true, false, false]],
    ['gt', [false, false, true, false]],
    ['gte', [false, true, true, false]],
  ]) {
    const filter = bindPredicate(schema, { op, column: 'key', value: upper });
    const batch = filter.bindColumns(() => (values) => values[0]);
    assert.deepEqual(keys.map((key) => filter.evaluate({ key })), expected, op);
    assert.deepEqual(keys.map((key) => batch([key])), expected, op);
    assert.throws(() => filter.evaluate({ key: 'bad' }), invalid);
  }
});

test('matches UUID sets with mixed case, duplicates and nulls', () => {
  const extra = Array.from({ length: 8 }, (_, i) => i + high.slice(1));
  for (const values of [
    [low.toUpperCase(), low, middle.toUpperCase()],
    [low, middle, ...extra],
  ]) {
    for (const predicate of [
      { op: 'in', column: 'key', values },
      { op: 'in', child: ref, values: values.map(literal) },
    ]) {
      const filter = bindPredicate(schema, predicate);
      const inverse = bindPredicate(schema, { op: 'not', predicate });
      for (const [key, expected] of [
        [low, true], [middle.toUpperCase(), true], [high, false], [null, false],
      ]) {
        assert.equal(filter.evaluate({ key }), expected);
        assert.equal(inverse.evaluate({ key }), !expected);
      }
      assert.throws(() => filter.evaluate({ key: 'bad' }), invalid);
    }
  }
  assert.throws(() => bindPredicate(schema, {
    op: 'in', column: 'key', values: [middle, 'bad'],
  }), invalid);
});
