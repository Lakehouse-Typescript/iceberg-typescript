import assert from 'node:assert/strict';
import { test } from 'node:test';
import { encodeSingleValue } from '../dist/metrics/bounds-values.js';
import { bindPredicate } from '../dist/predicate/index.js';

const schema = {
  type: 'struct',
  'schema-id': 0,
  fields: [
    { id: 1, name: 'name', type: 'string', required: false },
    { id: 2, name: 'score', type: 'double', required: false },
    { id: 3, name: 'other', type: 'double', required: false },
    { id: 4, name: 'unknown', type: 'unknown', required: false },
    { id: 5, name: 'payload', type: 'variant', required: false },
    { id: 6, name: 'scoreFloat', type: 'float', required: false },
    {
      id: 7,
      name: 'amount',
      type: { type: 'decimal', precision: 9, scale: 2 },
      required: false,
    },
  ],
};
const ref = (name) => ({ type: 'reference', name });
const apply = (name, ...args) => ({
  type: 'apply',
  function: { catalog: 'iceberg_functions', identifier: [name] },
  arguments: args,
});
const literal = (value, type) => ({
  type: 'literal',
  value,
  ...(type !== undefined && { 'data-type': type }),
});
const expression = (op, left, right) => ({ op, left, right });
const metrics = (overrides = {}) => ({
  recordCount: 2n,
  valueCounts: new Map([[1, 2n], [2, 2n], [3, 2n]]),
  nullCounts: new Map([[1, 0n], [2, 0n], [3, 0n]]),
  nanCounts: new Map([[2, 0n], [3, 0n]]),
  lowerBounds: new Map([
    [1, Buffer.from('alpha')],
    [2, encodeSingleValue('double', 1)],
    [3, encodeSingleValue('double', 5)],
  ]),
  upperBounds: new Map([
    [1, Buffer.from('alpine')],
    [2, encodeSingleValue('double', 3)],
    [3, encodeSingleValue('double', 6)],
  ]),
  tightStats: true,
  ...overrides,
});

test('binds expression comparisons with literals on either side and no literal',
  () => {
    const byRightLiteral = bindPredicate(schema, expression(
      'eq', ref('score'), literal(2, 'double'),
    ));
    assert.equal(byRightLiteral.evaluate({ score: 2 }), true);
    assert.equal(byRightLiteral.evaluate({ score: 1 }), false);
    assert.deepEqual(
      byRightLiteral.bloomFields?.(),
      [2],
    );
    assert.deepEqual(byRightLiteral.bloomFields?.(true), []);
    assert.equal(byRightLiteral.mightMatch(metrics()), true);
    assert.equal(byRightLiteral.mightMatch(metrics({
      mightContain: () => false,
    })), false);
    assert.equal(
      byRightLiteral.mightMatch(metrics({ recordCount: 0n })),
      false,
    );

    const byLeftLiteral = bindPredicate(schema, expression(
      'eq', literal(2, 'double'), ref('score'),
    ));
    assert.equal(byLeftLiteral.evaluate({ score: 2 }), true);
    assert.deepEqual(byLeftLiteral.bloomFields?.(), [2]);
    assert.equal(byLeftLiteral.mightMatch(metrics()), true);

    const twoReferences = bindPredicate(schema, expression(
      'eq', ref('score'), ref('other'),
    ));
    assert.deepEqual(twoReferences.bloomFields?.(), []);
    assert.equal(twoReferences.mightMatch(metrics()), false);
    assert.equal(twoReferences.evaluate({ score: 5, other: 5 }), true);

    assert.throws(() => bindPredicate(schema, expression(
      'eq', ref('amount'), ref('amount'),
    )), { icebergCode: 'INVALID_ARGUMENT' });
  },
);

test('binds string prefixes and conservatively checks scalar and variant ranges',
  () => {
    const starts = bindPredicate(schema, expression(
      'starts-with', ref('name'), literal('al', 'string'),
    ));
    const notStarts = bindPredicate(schema, expression(
      'not-starts-with', ref('name'), literal('al', 'string'),
    ));
    assert.equal(starts.evaluate({ name: 'alpine' }), true);
    assert.equal(starts.evaluate({ name: null }), false);
    assert.equal(notStarts.evaluate({ name: 'alpine' }), false);
    assert.equal(notStarts.evaluate({ name: null }), true);
    assert.equal(starts.mightMatch(metrics({
      lowerBounds: new Map([[1, Buffer.from('zulu')]]),
      upperBounds: new Map([[1, Buffer.from('zulu')]]),
    })), false);
    assert.equal(notStarts.mightMatch(metrics()), false);
    assert.equal(notStarts.mightMatch(metrics({
      nullCounts: new Map([[1, 1n]]),
    })), true);
    assert.equal(starts.mightMatch(metrics({ recordCount: 0n })), false);
    const derivedStarts = bindPredicate(schema, expression(
      'starts-with', apply('identity', ref('name')), literal('al', 'string'),
    ));
    assert.equal(derivedStarts.mightMatch({ recordCount: 1n }), true);
    assert.equal(starts.mightMatch(metrics({
      lowerBounds: new Map([[1, Buffer.from([0xff])]]),
      upperBounds: new Map([[1, Buffer.from([0xff])]]),
    })), true);
    assert.throws(() => bindPredicate(schema, expression(
      'starts-with', ref('score'), literal(1, 'double'),
    )), { icebergCode: 'INVALID_ARGUMENT' });
    assert.throws(() => bindPredicate(schema, expression(
      'starts-with', ref('name'), ref('name'),
    )), { icebergCode: 'INVALID_ARGUMENT' });

    const extracted = {
      type: 'extract',
      source: ref('payload'),
      path: ['name'],
      'data-type': 'string',
    };
    const variantStarts = bindPredicate(schema, expression(
      'starts-with', extracted, literal('al', 'string'),
    ));
    const variantNotStarts = bindPredicate(schema, expression(
      'not-starts-with', extracted, literal('al', 'string'),
    ));
    const rangeFile = (range) => ({
      recordCount: 1n,
      variantFieldRange: () => range,
    });
    assert.equal(variantStarts.mightMatch(rangeFile({
      ordinary: true,
      nulls: false,
      nans: false,
      lower: 'zulu',
      upper: 'zulu',
    })), false);
    assert.equal(variantStarts.mightMatch(rangeFile({
      ordinary: true,
      nulls: false,
      nans: false,
      lower: 1,
    })), true);
    assert.equal(variantNotStarts.mightMatch(rangeFile({
      ordinary: true,
      nulls: false,
      nans: false,
      lower: 'zulu',
      upper: 'zulu',
    })), true);
    assert.equal(variantNotStarts.mightMatch(rangeFile({
      ordinary: true,
      nulls: false,
      nans: false,
      lower: 'alpine',
      upper: 'alpine',
    })), false);
    assert.equal(variantNotStarts.mightMatch(rangeFile({
      ordinary: false,
      nulls: true,
      nans: false,
    })), true);
    assert.equal(variantStarts.mightMatch(rangeFile({
      ordinary: false,
      nulls: false,
      nans: false,
    })), false);
  },
);

test('handles expression sets, empty lists, promotions, and bloom filters', () => {
  const inside = bindPredicate(schema, {
    op: 'in',
    child: ref('score'),
    values: [literal(2, 'double'), literal(4, 'double')],
  });
  assert.equal(inside.evaluate({ score: 2 }), true);
  assert.equal(inside.evaluate({ score: null }), false);
  assert.equal(inside.evaluate({ score: NaN }), false);
  assert.deepEqual(inside.bloomFields?.(), [2]);
  assert.deepEqual(inside.bloomFields?.(true), []);
  assert.equal(inside.mightMatch(metrics()), true);
  assert.equal(inside.mightMatch({ recordCount: 1n }), true);
  assert.equal(inside.mightMatch(metrics(), true), true);

  const derived = bindPredicate(schema, {
    op: 'in',
    child: apply('identity', ref('score')),
    values: [literal(2, 'double')],
  });
  assert.equal(derived.mightMatch({ recordCount: 1n }), true);
  assert.equal(inside.mightMatch(metrics({
    mightContain: () => false,
  })), false);
  assert.equal(inside.mightMatch(metrics({ recordCount: 0n })), false);

  const empty = bindPredicate(schema, {
    op: 'in', child: ref('score'), values: [],
  });
  assert.equal(empty.evaluate({ score: 2 }), false);
  assert.equal(empty.mightMatch(metrics()), false);
  assert.deepEqual(empty.bloomFields?.(), []);

  const inferred = bindPredicate(schema, {
    op: 'in', child: ref('score'), values: [literal(2)],
  });
  assert.deepEqual(inferred.bloomFields?.(), [2]);

  const promoted = bindPredicate(schema, {
    op: 'in',
    child: ref('scoreFloat'),
    values: [literal(2.5, 'double')],
  });
  assert.equal(promoted.evaluate({ scoreFloat: 2.5 }), true);
  assert.deepEqual(promoted.bloomFields?.(), []);

  assert.throws(() => bindPredicate(schema, {
    op: 'in',
    child: ref('score'),
    values: [literal(2, 'double'), literal('two', 'string')],
  }), { icebergCode: 'INVALID_ARGUMENT' });
  assert.throws(() => bindPredicate(schema, {
    op: 'in', child: ref('unknown'), values: [literal(1)],
  }), { icebergCode: 'INVALID_ARGUMENT' });
  assert.throws(() => bindPredicate(schema, {
    op: 'in', child: ref('score'), values: [literal(null, 'double')],
  }), { icebergCode: 'INVALID_ARGUMENT' });
});

test('binds special predicates for unknown, floating-point, and variant values',
  () => {
    const isNull = bindPredicate(schema, {
      op: 'is-null', child: ref('unknown'),
    });
    assert.equal(isNull.evaluate({}), true);
    const notNull = bindPredicate(schema, {
      op: 'not-null', child: literal(null),
    });
    assert.equal(notNull.evaluate({}), false);
    assert.equal(notNull.mightMatch(metrics()), true);

    const isNan = bindPredicate(schema, {
      op: 'is-nan', child: ref('score'),
    });
    const notNan = bindPredicate(schema, {
      op: 'not-nan', child: ref('score'),
    });
    assert.equal(isNan.evaluate({ score: NaN }), true);
    assert.equal(notNan.evaluate({ score: 2 }), true);
    assert.equal(isNan.mightMatch(metrics({
      nanCounts: new Map([[2, 1n]]),
    })), true);
    assert.equal(isNan.mightMatch(metrics({ recordCount: 0n })), false);
    assert.throws(() => bindPredicate(schema, {
      op: 'is-nan', child: ref('name'),
    }), { icebergCode: 'INVALID_ARGUMENT' });

    const variantNan = bindPredicate(schema, {
      op: 'is-nan',
      child: {
        type: 'extract',
        source: ref('payload'),
        path: ['score'],
        'data-type': 'double',
      },
    });
    assert.equal(variantNan.mightMatch({
      recordCount: 1n,
      variantFieldRange: () => ({
        ordinary: true,
        nulls: false,
        nans: true,
      }),
    }), true);
  },
);
