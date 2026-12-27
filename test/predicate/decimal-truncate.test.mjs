import assert from 'node:assert/strict';
import test from 'node:test';
import { bindScanPredicate } from '../../dist/predicate/index.js';

function bind(predicate, type = 'decimal(3,2)') {
  return bindScanPredicate({
    type: 'struct',
    'schema-id': 0,
    fields: [
      { id: 1, name: 'amount', type, required: false },
      { id: 2, name: 'width', type: 'int', required: false },
    ],
  }, predicate);
}

const term = { column: 'amount', transform: 'truncate[10]' };
const literal = (value) => ({ type: 'literal', value });
const truncate = (width) => ({
  type: 'apply',
  function: 'truncate',
  arguments: [width, { type: 'reference', name: 'amount' }],
});

test('compares decimal floors below the source minimum in rows and batches',
  () => {
    for (const [op, expected] of [
      ['lt', true], ['lte', true], ['gt', false], ['gte', false],
      ['eq', false], ['neq', true],
    ]) {
      const predicate = bind({ ...term, op, value: '-9.90' });
      const batch = predicate.bindColumns(() => (values) => values[0]);
      assert.equal(predicate.evaluate({ amount: '-9.99' }), expected, op);
      assert.equal(batch(['-9.91']), expected, op);
      assert.equal(batch([null]), op === 'neq', op);
    }
    const filter = bind({ ...term, op: 'lt', value: '-9.90' });
    assert.equal(filter.evaluate({ amount: '-9.90' }), false);
    assert.throws(() => filter.evaluate({ amount: '-10.00' }),
      { icebergCode: 'INVALID_ARGUMENT' });
    assert.throws(() => bind({ ...term, op: 'eq', value: '-10.00' }),
      { icebergCode: 'INVALID_ARGUMENT' });
  });

test('tests truncated decimals against short and indexed sets', () => {
  for (const values of [
    ['-9.90'], ['-9.90', '0', '1', '2', '3', '4', '5', '6'],
  ]) {
    for (const predicate of [
      { ...term, op: 'in', values },
      { op: 'in', child: truncate(literal(10)), values: values.map(literal) },
    ]) {
      assert.equal(bind(predicate).evaluate({ amount: '-9.99' }), false);
      assert.equal(bind(predicate).evaluate({ amount: '-9.89' }), true);
      assert.equal(bind({ op: 'not', predicate }).evaluate({ amount: '-9.91' }),
        true);
    }
  }
});

test('compares decimal truncation with varying widths at precision 38',
  () => {
    const left = truncate({ type: 'reference', name: 'width' });
    const right = truncate(literal(10));
    const amount = '-' + '9'.repeat(36) + '.99';
    const check = (op, width) => bind(
      { op, left, right }, 'decimal(38,2)',
    ).evaluate({ amount, width });
    assert.equal(check('eq', 10), true);
    assert.equal(check('gt', 1), true);
    assert.equal(check('lt', null), false);
    assert.throws(() => check('eq', 0), { icebergCode: 'INVALID_ARGUMENT' });
    assert.equal(bind({ op: 'gt', left: literal('-9.90'), right })
      .evaluate({ amount: '-9.99' }), true);
  });

test('retains the full coefficient through nested decimal expressions', () => {
  const amount = { type: 'reference', name: 'amount' };
  const floor = truncate(literal(10));
  const condition = { op: 'not-null', column: 'width' };
  const apply = (name, ...args) => ({
    type: 'apply', function: name, arguments: args,
  });
  for (const left of [
    apply('identity', floor),
    apply('truncate', literal(50), floor),
    apply('if_else', condition, floor, amount),
  ]) {
    const test = bind({ op: 'lt', left, right: literal('-9.99') });
    assert.equal(test.evaluate({ amount: '-9.99', width: 10 }), true);
    assert.equal(test.evaluate({ amount: null, width: 10 }), false);
  }
});
