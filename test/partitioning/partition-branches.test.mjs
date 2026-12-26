import assert from 'node:assert/strict';
import test from 'node:test';
import { partitionSummary } from '../../dist/metrics/index.js';
import {
  projectField,
  projectPrefix,
} from '../../dist/predicate/partition.js';

const field = (type, id = 1) => ({
  id,
  name: 'value',
  type,
  required: false,
});

const spec = (transform, sourceId = 1, name = 'part') => ({
  'spec-id': 0,
  fields: [{
    'source-id': sourceId,
    'field-id': 1000,
    name,
    transform,
  }],
});

const comparison = (op, literals) => ({
  op,
  literals,
  matchesNull: false,
  matchesNaN: false,
});

test('projects prefixes through identity and truncate partitions', () => {
  const stringField = field('string');
  const identity = projectPrefix(stringField, 'al', true)(
    spec('identity'), new Set(),
  );
  assert.equal(identity({ part: 'alpine' }), true);
  assert.equal(identity({ part: 'beta' }), false);
  assert.equal(identity({}), true);

  const truncated = projectPrefix(stringField, 'alpha', true)(
    spec('truncate[2]'), new Set(),
  );
  assert.equal(truncated({ part: 'alpine' }), true);
  assert.equal(truncated([partitionSummary('string', ['aa', 'az'])]), true);
  assert.equal(
    truncated([partitionSummary('string', ['beta', 'zulu'])]),
    false,
  );

  const nullOnly = {
    containsNull: true,
    containsNaN: null,
    lowerBound: null,
    upperBound: null,
  };
  assert.equal(truncated([nullOnly]), false);
  assert.equal(
    truncated([{ ...nullOnly, boundsOmitted: true }]),
    true,
  );
  assert.equal(truncated([]), true);

  const negated = projectPrefix(stringField, 'al', true)(
    spec('identity'), new Set(), true,
  );
  assert.equal(negated({ part: null }), true);
  assert.equal(negated([partitionSummary('string', [null])]), true);
  assert.equal(negated({ part: 'alpha' }), false);

  const malformed = {
    containsNull: false,
    containsNaN: null,
    lowerBound: Uint8Array.of(0xc3),
    upperBound: Uint8Array.of(0xc3),
  };
  assert.equal(identity([malformed]), true);
});

test('projects Unicode prefixes at and beyond the truncation width', () => {
  const partition = spec('truncate[2]');
  const project = (prefix, positive) => projectPrefix(
    field('string'), prefix, positive,
  )(partition, new Set());
  const matching = { part: 'a🧊' };
  const summary = [partitionSummary('string', [matching.part])];
  const longer = project('a🧊b', true);
  assert.equal(longer(matching), true);
  assert.equal(longer(summary), true);
  assert.equal(longer({ part: 'a🗻' }), false);
  for (const values of [matching, summary]) {
    assert.equal(project('a🧊', false)(values), false);
    assert.equal(project('a🧊b', false)(values), true);
  }
});

test('skips prefix partitions that cannot constrain the source', () => {
  const stringField = field('string');
  const unsupported = projectPrefix(stringField, 'a', true)(
    spec('bucket[8]'), new Set(),
  );
  assert.equal(unsupported({ part: 'other' }), true);

  const unrelated = projectPrefix(stringField, 'a', true)(
    spec('identity', 2), new Set(),
  );
  assert.equal(unrelated({ part: 'other' }), true);

  const changed = projectPrefix(stringField, 'a', true)(
    spec('identity'), new Set([1]),
  );
  assert.equal(changed({ part: 'other' }), true);
  let promoted = false;
  const allowed = projectPrefix(stringField, 'a', true)(
    spec('identity'),
    new Set([1]),
    false,
    () => {
      promoted = true;
      return true;
    },
  );
  assert.equal(allowed({ part: 'apple' }), true);
  assert.equal(promoted, true);

  const noLongNegativeMatch = projectPrefix(stringField, 'abc', false)(
    spec('truncate[2]'), new Set(),
  );
  assert.equal(noLongNegativeMatch({ part: 'ab' }), true);
});

test('projects value, special, promoted, and sorted partition tests', () => {
  const intField = field('int');
  const identity = (condition, options = {}) => projectField(
    intField,
    condition,
  )(
    spec(options.transform ?? 'identity'),
    new Set(options.changed ?? []),
    options.negated,
    options.canProject,
  );

  const equal = identity(comparison('eq', [3]));
  assert.equal(equal({ part: 3 }), true);
  assert.equal(equal({ part: 4 }), false);
  assert.equal(equal([partitionSummary('int', [3])]), true);
  assert.equal(equal([partitionSummary('int', [])]), true);

  const notIn = identity(comparison('eq', [3, 4]), { negated: true });
  assert.equal(notIn({ part: 3 }), false);
  assert.equal(notIn({ part: 5 }), true);
  assert.equal(notIn({ part: null }), true);
  assert.equal(notIn([partitionSummary('int', [3])]), false);
  assert.equal(notIn([partitionSummary('int', [3, 4])]), true);
  assert.equal(notIn([]), true);
  const notInTruncated = projectField(
    intField,
    comparison('eq', [3, 4]),
  )(spec('truncate[3]'), new Set(), true);
  assert.equal(notInTruncated({ part: 3 }), true);

  const sorted = identity(comparison('eq', [8, 7, 6, 5, 4, 3, 2, 1]));
  assert.equal(sorted({ part: 4 }), true);
  assert.equal(sorted({ part: 9 }), false);

  const isNull = projectField(intField, { op: 'is-null' })(
    spec('identity'), new Set(),
  );
  assert.equal(isNull({ part: null }), true);
  assert.equal(isNull({ part: 1 }), false);

  const floatField = field('double');
  const isNan = projectField(floatField, { op: 'is-nan' })(
    spec('identity'), new Set(),
  );
  assert.equal(isNan({ part: NaN }), true);
  assert.equal(isNan({ part: 1 }), false);
  assert.equal(isNan([partitionSummary('double', [NaN])]), true);
  assert.equal(isNan([partitionSummary('double', [1])]), false);

  const gt = projectField(field('date'), comparison('gt', [1]))(
    spec('day'), new Set(),
  );
  assert.equal(gt({ part: 2 }), true);

  const promoted = identity(comparison('eq', [3]), { changed: [1] });
  assert.equal(promoted({ part: 3 }), true);
  const allowedPromotion = identity(comparison('eq', [3]), {
    changed: [1],
    canProject: () => true,
  });
  assert.equal(allowedPromotion({ part: 3 }), true);

  const voided = identity(comparison('eq', [3]), { transform: 'void' });
  assert.equal(voided({ part: 3 }), true);
  const invalid = identity(comparison('eq', [3]), { transform: 'unknown' });
  assert.equal(invalid({ part: 3 }), true);
  const unknownField = projectField(field('unknown'), comparison('eq', [3]))(
    spec('identity'), new Set(),
  );
  assert.equal(unknownField({ part: 3 }), true);
});

test('checks source ranges, null summaries, and legacy int truncation', () => {
  const intField = field('int');
  const afterFive = projectField(intField, comparison('gt', [5]))(
    spec('truncate[3]'), new Set(),
  );
  assert.equal(afterFive({ part: 6 }), true);
  assert.equal(afterFive({ part: 6 }), true);
  assert.equal(afterFive({ part: 0 }), false);
  assert.equal(afterFive({ part: null }), false);
  assert.equal(
    afterFive([partitionSummary('int', [6, 9])]),
    true,
  );
  assert.equal(afterFive([partitionSummary('int', [0])]), false);
  assert.equal(afterFive([]), true);
  assert.equal(
    afterFive([partitionSummary('int', [null])]),
    false,
  );

  const nullable = projectField(intField, {
    ...comparison('gt', [5]),
    matchesNull: true,
  })(spec('truncate[3]'), new Set());
  assert.equal(nullable([partitionSummary('int', [null])]), true);

  const truncated = projectField(
    intField,
    comparison('eq', [1_073_741_825]),
  )(spec('truncate[2147483647]'), new Set());
  assert.equal(truncated({ part: 0 }), true);
  const regularTruncate = projectField(intField, comparison('eq', [10]))(
    spec('truncate[3]'), new Set(),
  );
  assert.equal(regularTruncate({ part: 9 }), true);

  const identityRange = projectField(intField, comparison('gt', [5]))(
    spec('identity'), new Set(),
  );
  assert.equal(identityRange({ part: 0 }), false);
  const unrelated = projectField(intField, comparison('eq', [3]))(
    spec('identity', 2), new Set(),
  );
  assert.equal(unrelated({ part: 3 }), true);
  const deniedPromotion = projectField(intField, comparison('eq', [3]))(
    spec('identity'), new Set([1]), false, () => false,
  );
  assert.equal(deniedPromotion({ part: 3 }), true);

  const sorted = projectField(
    intField,
    comparison('eq', [8, 7, 6, 5, 4, 3, 2, 1]),
  )(spec('identity'), new Set());
  assert.equal(sorted([partitionSummary('int', [4])]), true);

  const special = projectField(intField, { op: 'is-null' })(
    spec('identity'), new Set(), true,
  );
  assert.equal(special({ part: null }), false);
  assert.equal(special({ part: 1 }), true);
  const nullSummary = projectField(intField, { op: 'is-null' })(
    spec('identity'), new Set(),
  );
  assert.equal(nullSummary([partitionSummary('int', [null])]), true);
  assert.equal(nullSummary([partitionSummary('int', [1])]), false);

  const nonNull = projectField(intField, { op: 'not-null' })(
    spec('truncate[3]'), new Set(),
  );
  assert.equal(nonNull({ part: 1 }), true);
  assert.equal(nonNull([partitionSummary('int', [null])]), false);
});

test('handles floating specials, absent values, and malformed summaries', () => {
  const intField = field('int');
  const equality = projectField(intField, comparison('eq', [4]))(
    spec('identity'), new Set(),
  );
  assert.equal(equality({}), true);
  assert.equal(equality([partitionSummary('int', [null])]), false);

  const includesNull = projectField(intField, {
    ...comparison('eq', [4]),
    matchesNull: true,
  })(spec('identity'), new Set());
  assert.equal(includesNull([partitionSummary('int', [null])]), true);
  assert.equal(includesNull({ part: null }), true);

  const doubleField = field('double');
  const includesNaN = projectField(doubleField, {
    ...comparison('eq', [1]),
    matchesNaN: true,
  })(spec('identity'), new Set());
  assert.equal(includesNaN([partitionSummary('double', [NaN])]), true);
  assert.equal(includesNaN({ part: NaN }), true);

  const notNan = projectField(doubleField, { op: 'not-nan' })(
    spec('identity'), new Set(),
  );
  assert.equal(notNan([partitionSummary('double', [1])]), true);
  assert.equal(notNan([partitionSummary('double', [NaN])]), false);

  const wrappedHour = projectField(
    field('timestamptz'),
    comparison('gt', [-3_600_000_000n]),
  )(spec('hour'), new Set());
  assert.equal(wrappedHour([partitionSummary('int', [0, 1])]), true);

  const notIn = projectField(
    doubleField,
    comparison('eq', [1, 2]),
  )(spec('identity'), new Set(), true);
  assert.equal(notIn([partitionSummary('double', [3])]), true);
  assert.equal(notIn([partitionSummary('double', [2])]), false);
  assert.equal(notIn([partitionSummary('double', [NaN])]), true);

  const malformedUpper = '\u{10ffff}x';
  const stringRange = projectField(
    field('string'),
    comparison('gt', [malformedUpper]),
  )(spec('truncate[1]'), new Set());
  assert.equal(stringRange({ part: malformedUpper }), true);

  const malformed = {
    containsNull: false,
    containsNaN: false,
    lowerBound: Uint8Array.of(1),
    upperBound: Uint8Array.of(2),
  };
  assert.equal(equality([malformed]), true);
  assert.equal(notIn([malformed]), true);
  const throwing = new Proxy({}, {
    getOwnPropertyDescriptor() {
      throw new Error('unavailable partition');
    },
  });
  assert.equal(equality(throwing), true);
});
