import assert from 'node:assert/strict';
import test from 'node:test';
import { createMetadata } from '../../dist/index.js';
import {
  assertWritableConstraints,
  identifierFields,
  planConstraintEdits,
  unvalidatedConstraints,
  upgradeIdentifierConstraints,
  validateTableConstraints,
} from '../../dist/metadata/schema/constraints.js';
import {
  check,
  constraint,
  equal,
  field,
  id,
  reference,
  schema,
  struct,
} from './constraints-defaults-fixture.mjs';

const location = 'file:/warehouse/table';
const validTable = createMetadata(location, schema(id), { formatVersion: 4 });
const makeConstraint = (constraintId, name, type, attributes = {}) => ({
  ...constraint(type, attributes),
  'constraint-id': constraintId,
  name,
});
const withConstraints = (table, constraints) => ({
  ...table,
  'last-constraint-id': Math.max(
    0,
    ...constraints.map((item) => item['constraint-id']),
  ),
  constraints,
});

test('validates constraint IDs, names, enforcement, and key field shapes', () => {
  assert.throws(
    () => validateTableConstraints(withConstraints(validTable, [
      makeConstraint(0, 'unique', 'unique', { 'field-ids': [1] }),
    ])),
    /constraint-id/,
  );
  assert.throws(
    () => validateTableConstraints({
      ...validTable,
      'last-constraint-id': 2_147_483_648,
    }),
    /last-constraint-id/,
  );
  for (const name of ['', '\uD800']) {
    assert.throws(
      () => validateTableConstraints(withConstraints(validTable, [
        makeConstraint(1, name, 'unique', { 'field-ids': [1] }),
      ])),
      /constraint name/,
    );
  }
  assert.throws(
    () => validateTableConstraints(withConstraints(validTable, [
      makeConstraint(1, 'duplicate', 'unique', { 'field-ids': [1] }),
      makeConstraint(2, 'duplicate', 'unique', { 'field-ids': [1] }),
    ])),
    /duplicate constraint name/,
  );
  assert.throws(
    () => validateTableConstraints(withConstraints(validTable, [
      {
        ...makeConstraint(1, 'unique', 'unique', { 'field-ids': [1] }),
        enforced: 1,
      },
    ])),
    /enforcement flag/,
  );
  assert.throws(
    () => validateTableConstraints(withConstraints(validTable, [
      makeConstraint(1, 'unique', 'unique', { 'field-ids': [] }),
    ])),
    /at least one field/,
  );
  assert.throws(
    () => validateTableConstraints(withConstraints(validTable, [
      makeConstraint(1, 'unique', 'unique', { 'field-ids': [1, 1] }),
    ])),
    /field for key constraint 1/,
  );

  const nestedSchema = schema(
    id,
    field(2, 'amount', 'float'),
    field(3, 'nested', struct(field(4, 'value'))),
    field(5, 'shape', 'geometry'),
    field(6, 'optional', 'int'),
  );
  for (const [name, type, fieldIds] of [
    ['missing', 'unique', [99]],
    ['float', 'unique', [2]],
    ['struct', 'unique', [3]],
    ['geometry', 'unique', [5]],
    ['nullable', 'primary-key', [6]],
  ]) {
    assert.throws(
      () => validateTableConstraints(withConstraints(validTable, [
        makeConstraint(1, name, type, { 'field-ids': fieldIds }),
      ]), nestedSchema),
      /field for key constraint/,
    );
  }
  assert.doesNotThrow(() => validateTableConstraints(
    withConstraints(validTable, [
      makeConstraint(1, 'unique', 'unique', { 'field-ids': [1] }),
    ]),
    nestedSchema,
  ));
});

test('validates constraint variants and snapshot status assignments', () => {
  const expression = equal(reference(1), 1);
  assert.doesNotThrow(() => validateTableConstraints(
    withConstraints(validTable, [
      check(expression),
      makeConstraint(2, 'another_check', 'check', { expression }),
    ]),
  ));
  assert.throws(
    () => validateTableConstraints(withConstraints(validTable, [
      makeConstraint(1, 'bad_check', 'check', {
        expression,
        'field-ids': [],
      }),
    ])),
    /cannot declare field-ids/,
  );
  assert.throws(
    () => validateTableConstraints(withConstraints(validTable, [
      makeConstraint(1, 'bad_unique', 'unique', {
        'field-ids': [1],
        expression,
      }),
    ])),
    /cannot declare an expression/,
  );
  assert.throws(
    () => validateTableConstraints(withConstraints(validTable, [
      makeConstraint(1, 'primary_one', 'primary-key', { 'field-ids': [1] }),
      makeConstraint(2, 'primary_two', 'primary-key', { 'field-ids': [1] }),
    ])),
    /only one primary key/,
  );
  assert.throws(
    () => validateTableConstraints(withConstraints(validTable, [
      makeConstraint(1, 'unknown', 'foreign-key'),
    ])),
    /Unknown constraint type/,
  );
  assert.throws(
    () => validateTableConstraints({
      ...validTable,
      snapshots: [{ 'constraint-statuses': { unknown: [1] } }],
    }),
    /Unknown constraint status/,
  );
  assert.throws(
    () => validateTableConstraints({
      ...validTable,
      snapshots: [{
        'constraint-statuses': { unvalidated: [1], invalid: [1] },
      }],
    }),
    /Duplicate snapshot constraint status ID/,
  );
  assert.doesNotThrow(() => validateTableConstraints({
    ...validTable,
    snapshots: [
      {},
      { 'constraint-statuses': { valid: [1], unvalidated: [2] } },
    ],
  }));
  assert.doesNotThrow(() => validateTableConstraints({
    ...validTable,
    snapshots: undefined,
  }));
  const v3 = createMetadata(location, schema(id), { formatVersion: 3 });
  assert.doesNotThrow(() => validateTableConstraints(v3));
  assert.throws(
    () => validateTableConstraints({ ...v3, 'last-constraint-id': 0 }),
    /Constraints require Iceberg format version 4/,
  );
  assert.throws(
    () => validateTableConstraints({
      ...v3,
      snapshots: [{ 'constraint-statuses': {} }],
    }),
    /Constraints require Iceberg format version 4/,
  );
});

test('plans constraint edits and exposes identifier/status helpers', () => {
  const existing = makeConstraint(
    1,
    'unique_id',
    'unique',
    { 'field-ids': [1] },
  );
  const table = withConstraints(validTable, [existing]);
  assert.throws(
    () => assertWritableConstraints(withConstraints(validTable, [
      { ...existing, enforced: true },
    ])),
    /enforced constraints/,
  );
  assert.doesNotThrow(() => assertWritableConstraints(table));
  assert.deepEqual(identifierFields(table, schema(id)), undefined);
  const primary = withConstraints(validTable, [
    makeConstraint(1, 'primary', 'primary-key', { 'field-ids': [1] }),
  ]);
  assert.deepEqual(identifierFields(primary, schema(id)), [1]);
  assert.deepEqual(
    identifierFields({ 'format-version': 3 }, { 'identifier-field-ids': [1] }),
    [1],
  );
  assert.equal(unvalidatedConstraints(validTable), undefined);
  assert.equal(
    unvalidatedConstraints({ ...validTable, constraints: [] }),
    undefined,
  );
  assert.deepEqual(unvalidatedConstraints(table), { unvalidated: [1] });

  assert.throws(
    () => planConstraintEdits({ ...validTable, 'format-version': 3 }, [], 2n),
    /Constraints require Iceberg format version 4/,
  );
  assert.equal(planConstraintEdits(table, [], 2n), undefined);
  assert.throws(
    () => planConstraintEdits(table, [{ action: 'unknown' }], 2n),
    /Unknown constraint edit/,
  );
  assert.throws(
    () => planConstraintEdits(table, [{
      action: 'update',
      name: 'missing',
      constraint: existing,
    }], 2n),
    /Unknown constraint missing/,
  );
  assert.throws(
    () => planConstraintEdits(
      table,
      [{ action: 'add', constraint: existing }],
      2n,
    ),
    /Duplicate constraint name unique_id/,
  );
  assert.throws(
    () => planConstraintEdits(withConstraints(validTable, [
      existing,
      makeConstraint(2, 'other', 'unique', { 'field-ids': [1] }),
    ]), [{
      action: 'update',
      name: 'unique_id',
      constraint: { ...existing, name: 'other' },
    }], 2n),
    /Duplicate constraint name other/,
  );
  assert.equal(planConstraintEdits(table, [{
    action: 'update',
    name: 'unique_id',
    constraint: existing,
  }], 2n), undefined);
  const checked = makeConstraint(2, 'check_id', 'check', {
    expression: equal(reference(1), 1),
  });
  const checkTable = withConstraints(validTable, [checked]);
  assert.equal(planConstraintEdits(checkTable, [{
    action: 'update',
    name: 'check_id',
    constraint: { ...checked },
  }], 2n), undefined);
  const changedCheck = planConstraintEdits(checkTable, [{
    action: 'update',
    name: 'check_id',
    constraint: { ...checked, expression: equal(reference(1), 2) },
  }], 3n);
  assert.equal(changedCheck.constraints[0]['constraint-id'], 3);
  const renamed = planConstraintEdits(table, [{
    action: 'update',
    name: 'unique_id',
    constraint: { ...existing, name: 'renamed', 'field-ids': [1] },
  }], 2n);
  assert.equal(renamed.constraints[0]['constraint-id'], 1);
  assert.equal(renamed.constraints[0]['timestamp-ms'], 2n);
  const changed = planConstraintEdits(table, [{
    action: 'update',
    name: 'unique_id',
    constraint: { ...existing, type: 'primary-key' },
  }], 3n);
  assert.equal(changed.constraints[0]['constraint-id'], 2);
  assert.deepEqual(planConstraintEdits(table, [{
    action: 'remove',
    name: 'unique_id',
  }], 4n).constraints, []);
});

test('upgrades identifier fields and preserves existing primary keys', () => {
  const definition = { ...schema(id), 'identifier-field-ids': [1] };
  const v3 = createMetadata(location, definition, { formatVersion: 3 });
  const upgraded = upgradeIdentifierConstraints(v3, 10n);
  assert.deepEqual(upgraded.constraints[0]['field-ids'], [1]);
  assert.equal(upgraded.constraints[0].name, 'primary_key');
  assert.equal(upgraded.schemas[0]['identifier-field-ids'], undefined);

  const collision = withConstraints(v3, [
    makeConstraint(1, 'primary_key', 'unique', { 'field-ids': [1] }),
  ]);
  const renamed = upgradeIdentifierConstraints(collision, 11n);
  assert.equal(renamed.constraints[1].name, 'primary_key_');

  const existingPrimary = withConstraints(v3, [
    makeConstraint(1, 'primary', 'primary-key', { 'field-ids': [1] }),
  ]);
  assert.equal(
    upgradeIdentifierConstraints(existingPrimary, 12n).constraints.length,
    1,
  );
  const noIdentifier = createMetadata(
    location,
    schema(id),
    { formatVersion: 3 },
  );
  assert.equal(upgradeIdentifierConstraints(noIdentifier, 13n), noIdentifier);

  const invalidIdentifiers = {
    ...v3,
    schemas: [{
      ...schema(field(1, 'nullable', 'int')),
      'identifier-field-ids': [1],
    }],
  };
  assert.deepEqual(
    upgradeIdentifierConstraints(invalidIdentifiers, 14n).constraints,
    undefined,
  );

  const v1 = {
    ...v3,
    'format-version': 1,
    schemas: undefined,
    schema: definition,
  };
  const upgradedV1 = upgradeIdentifierConstraints(v1, 15n);
  assert.equal(upgradedV1.schema['identifier-field-ids'], undefined);
  assert.deepEqual(upgradedV1.constraints[0]['field-ids'], [1]);
});
