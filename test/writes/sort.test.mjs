import assert from 'node:assert/strict';
import test from 'node:test';
import {
  rowOrdering, sortRows, verifySortedRows,
} from '../../dist/write/sort.js';

function ordering(type, transform = 'identity') {
  return rowOrdering({
    type: 'struct',
    'schema-id': 0,
    fields: [
      { id: 1, name: 'key', type, required: false },
      { id: 2, name: 'id', type: 'int', required: true },
    ],
  }, {
    'order-id': 1,
    fields: [
      { 'source-id': 1, transform, direction: 'desc',
        'null-order': 'nulls-first' },
      { 'source-id': 2, transform: 'identity', direction: 'asc',
        'null-order': 'nulls-last' },
    ],
  });
}

function checkOrder(order, expected) {
  const actual = sortRows(expected.toReversed(), order);
  assert.deepEqual(actual, expected);
  const previous = verifySortedRows(actual.slice(0, 3), order);
  verifySortedRows(actual.slice(3), order, previous);
  assert.throws(() => verifySortedRows([actual[1]], order, previous),
    /do not follow the table sort order/);
}

test('sorts both signed UUID halves and resolves mixed-case ties', () => {
  checkOrder(ordering('uuid'), [
    { key: null, id: 7 },
    { key: '7fffffff-ffff-ffff-0000-000000000000', id: 6 },
    { key: '00000000-0000-0000-7fff-ffffffffffff', id: 5 },
    { key: '00000000-0000-0000-ffff-ffffffffffff', id: 1 },
    { key: '00000000-0000-0000-FFFF-FFFFFFFFFFFF', id: 2 },
    { key: '00000000-0000-0000-8000-000000000000', id: 4 },
    { key: '80000000-0000-0000-7fff-ffffffffffff', id: 3 },
  ]);
});

test('sorts decimal coefficients beyond 64 bits and keeps equal scales exact',
  () => {
    checkOrder(ordering('decimal(38,2)'), [
      { key: null, id: 4 },
      { key: '999999999999999999999999999999999999.99', id: 8 },
      { key: '999999999999999999999999999999999999.98', id: 7 },
      { key: '1.2e1', id: 1 },
      { key: 12n, id: 2 },
      { key: '12.00', id: 3 },
      { key: '-0.01', id: 5 },
    ]);
    checkOrder(ordering('decimal(10, -2)'), [
      { key: '12E+2', id: 1 }, { key: '1100', id: 2 },
      { key: '100', id: 3 }, { key: '-100', id: 4 },
    ]);
  });

test('sorts by the truncated decimal before applying the tie breaker', () => {
  checkOrder(ordering('decimal(8,2)', 'truncate[10]'), [
    { key: '1.10', id: 4 }, { key: '1.00', id: 1 },
    { key: '1.09', id: 2 }, { key: '-0.09', id: 3 },
    { key: '-0.01', id: 5 },
  ]);
});

test('sorts truncated decimals below the minimum source value', () => {
  for (const precision of [3, 38]) {
    const order = ordering(`decimal(${precision},2)`, 'truncate[10]');
    const whole = '9'.repeat(precision - 2);
    checkOrder(order, [
      { key: null, id: 4 },
      { key: `-${whole}.90`, id: 3 },
      { key: `-${whole}.99`, id: 1 },
      { key: `-${whole}.91`, id: 2 },
    ]);
    const outside = `-1${'0'.repeat(precision - 2)}.00`;
    assert.throws(() => sortRows([{ key: outside, id: 5 }], order),
      { icebergCode: 'INVALID_ARGUMENT' });
  }
});

test('sorts by UTC month with ties across days and the epoch', () => {
  checkOrder(ordering('timestamp_ns', 'month'), [
    { key: null, id: 6 },
    { key: 86_400_000_000_000n, id: 1 },
    { key: 1n, id: 2 },
    { key: 0n, id: 3 },
    { key: -1n, id: 4 },
    { key: -2n, id: 5 },
  ]);
});

test('rejects invalid sort keys even for a single row', () => {
  for (const [type, key] of [
    ['uuid', 'invalid'], ['decimal(3,2)', '10.00'], ['decimal(3,2)', '1.001'],
  ]) {
    assert.throws(() => sortRows([{ key, id: 1 }], ordering(type)),
      { icebergCode: 'INVALID_ARGUMENT' });
  }
});
