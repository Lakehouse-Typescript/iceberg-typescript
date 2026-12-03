import assert from 'node:assert/strict';
import { test } from 'node:test';
import { requirePredicate } from '../../dist/cli/predicate.js';

const literal = (value) => ({ type: 'literal', value });
const reference = (name) => ({ type: 'reference', name });

function accepts(predicate) {
  assert.strictEqual(requirePredicate(predicate), predicate);
}

function rejects(predicate) {
  assert.throws(() => requirePredicate(predicate), {
    icebergCode: 'INVALID_ARGUMENT',
  });
}

test('accepts supported predicate, reference, extract, and apply shapes', () => {
  const nestedReference = reference(['meta', 'id']);
  const extract = {
    type: 'extract',
    source: nestedReference,
    path: ['payload', 'score'],
    'data-type': 'long',
  };
  const apply = {
    type: 'apply',
    name: 'coalesce',
    arguments: [
      literal(1),
      { type: 'reference', name: 7, id: 3 },
      extract,
      { op: 'not', predicate: { op: 'eq', column: 'id', value: 1 } },
    ],
  };

  for (const predicate of [
    { op: 'eq', column: 'id', value: 1 },
    { op: 'neq', column: ['meta', 'id'], value: null, transform: 'identity' },
    { op: 'lt', left: nestedReference, right: literal(10) },
    { op: 'gte', left: apply, right: literal(0) },
    { op: 'is-null', column: 'id' },
    { op: 'not-nan', child: extract },
    { op: 'and', predicates: [] },
    { op: 'or', predicates: [{ op: 'eq', column: 'id', value: 1 }] },
    { op: 'not', predicate: { op: 'eq', column: 'id', value: 1 } },
    { op: 'starts-with', column: 'name', value: 'ice' },
    {
      op: 'not-starts-with',
      left: nestedReference,
      right: literal('ice'),
    },
    { op: 'in', column: 'id', values: [1, 2] },
    { op: 'in', child: nestedReference, values: [literal(1), literal(2)] },
    { op: 'bbox-intersects', column: 'shape', bounds: { xmin: 0 } },
  ]) {
    accepts(predicate);
  }
});

test('rejects invalid predicate and value shapes', () => {
  const invalidValues = [
    undefined,
    null,
    [],
    { op: 'eq', column: [], value: 1 },
    { op: 'eq', column: ['meta', 1], value: 1 },
    { op: 'eq', column: 1, value: 1 },
    { op: 'eq', column: 'id', transform: 1, value: 1 },
    { op: 'eq', column: 'id' },
    { op: 'eq', left: reference('id') },
    { op: 'is-null', child: { type: 'literal' } },
    { op: 'and', predicates: [{ op: 'unknown' }] },
    { op: 'and', predicates: {} },
    { op: 'not' },
    { op: 'starts-with', column: 'name', value: 1 },
    { op: 'not-starts-with', left: reference('name') },
    { op: 'in', column: 'id', values: 1 },
    { op: 'in', child: { type: 'unknown' }, values: [] },
    { op: 'in', child: literal(1), values: [null] },
    { op: 'bbox-intersects', column: 'shape', bounds: [] },
    { op: 'bbox-intersects', bounds: {} },
    { op: 'unknown', column: 'id', value: 1 },
    { op: 'eq', left: { type: 'literal' }, right: literal(1) },
    { op: 'eq', left: reference(['meta', 1]), right: literal(1) },
    {
      op: 'eq',
      left: { type: 'reference', id: Number.MAX_VALUE },
      right: literal(1),
    },
    {
      op: 'eq',
      left: { type: 'extract', source: literal(1), path: ['x'] },
      right: literal(1),
    },
    {
      op: 'eq',
      left: {
        type: 'extract',
        source: literal(1),
        path: ['x', 1],
        'data-type': 'long',
      },
      right: literal(1),
    },
    {
      op: 'eq',
      left: {
        type: 'extract',
        source: literal(1),
        path: ['x'],
        'data-type': 1,
      },
      right: literal(1),
    },
    {
      op: 'eq',
      left: { type: 'apply', arguments: [literal(1), { type: 'unknown' }] },
      right: literal(1),
    },
    { op: 'eq', left: { type: 'apply', arguments: {} }, right: literal(1) },
  ];

  for (const value of invalidValues) {
    rejects(value);
  }
});
