import assert from 'node:assert/strict';
import { test } from 'node:test';
import {
  Expressions,
  alwaysFalse,
  alwaysTrue,
  and,
  equal,
  greaterThan,
  greaterThanOrEqual,
  inSet,
  isNaN,
  isNull,
  lessThan,
  lessThanOrEqual,
  not,
  notEqual,
  notIn,
  notNaN,
  notNull,
  notStartsWith,
  or,
  startsWith,
} from '../../dist/predicate/builders.js';

test('builds comparison, set, null, and logical predicates', () => {
  const column = { fieldId: 7, name: 'id' };
  const value = 12;

  assert.deepEqual(equal(column, value), { op: 'eq', column, value });
  assert.deepEqual(notEqual(column, value), { op: 'neq', column, value });
  assert.deepEqual(lessThan(column, value), { op: 'lt', column, value });
  assert.deepEqual(lessThanOrEqual(column, value), {
    op: 'lte', column, value,
  });
  assert.deepEqual(greaterThan(column, value), { op: 'gt', column, value });
  assert.deepEqual(greaterThanOrEqual(column, value), {
    op: 'gte', column, value,
  });
  assert.deepEqual(inSet(column, [1, 2]), {
    op: 'in', column, values: [1, 2],
  });
  assert.deepEqual(inSet(column, []), { op: 'or', predicates: [] });
  assert.deepEqual(notIn(column, [1, 2]), {
    op: 'not', predicate: { op: 'in', column, values: [1, 2] },
  });
  assert.deepEqual(notIn(column, []), { op: 'and', predicates: [] });
  assert.deepEqual(startsWith(column, 'ice'), {
    op: 'starts-with', column, value: 'ice',
  });
  assert.deepEqual(notStartsWith(column, 'ice'), {
    op: 'not-starts-with', column, value: 'ice',
  });
  assert.deepEqual(isNull(column), { op: 'is-null', column });
  assert.deepEqual(notNull(column), { op: 'not-null', column });
  assert.deepEqual(isNaN(column), { op: 'is-nan', column });
  assert.deepEqual(notNaN(column), { op: 'not-nan', column });
  assert.deepEqual(and(equal(column, value), isNull(column)), {
    op: 'and', predicates: [equal(column, value), isNull(column)],
  });
  assert.deepEqual(or(), { op: 'or', predicates: [] });
  assert.deepEqual(not(isNull(column)), {
    op: 'not', predicate: isNull(column),
  });
  assert.deepEqual(alwaysTrue(), { op: 'and', predicates: [] });
  assert.deepEqual(alwaysFalse(), { op: 'or', predicates: [] });
  assert.equal(Object.isFrozen(Expressions), true);
  assert.equal(Expressions.in, inSet);
  assert.equal(Expressions.equal, equal);
});
