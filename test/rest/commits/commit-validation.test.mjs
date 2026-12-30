import assert from 'node:assert/strict';
import { test } from 'node:test';
import { createMetadata } from '../../../dist/index.js';
import {
  sameLong,
  validateTableCommitRequirements,
} from '../../../dist/catalog/rest/commit-validation.js';

const schema = {
  type: 'struct',
  'schema-id': 0,
  fields: [{ id: 1, name: 'id', type: 'long', required: true }],
};

function table(formatVersion = 3) {
  return createMetadata('file:///warehouse/table', schema, { formatVersion });
}

test('accepts matching table, schema, layout, and reference assertions', () => {
  const metadata = table();
  metadata.refs = {
    audit: { type: 'branch', 'snapshot-id': 12n },
  };

  assert.doesNotThrow(() => validateTableCommitRequirements(metadata, [
    { type: 'assert-table-uuid', uuid: metadata['table-uuid'].toUpperCase() },
    { type: 'assert-ref-snapshot-id', ref: 'main', 'snapshot-id': null },
    { type: 'assert-ref-snapshot-id', ref: 'audit', 'snapshot-id': 12 },
    { type: 'assert-ref-snapshot-id', ref: 'missing', 'snapshot-id': null },
    { type: 'assert-last-assigned-field-id', 'last-assigned-field-id': 1 },
    { type: 'assert-current-schema-id', 'current-schema-id': 0 },
    {
      type: 'assert-last-assigned-partition-id',
      'last-assigned-partition-id': 999,
    },
    { type: 'assert-default-spec-id', 'default-spec-id': 0 },
    { type: 'assert-default-sort-order-id', 'default-sort-order-id': 0 },
  ]));
});

test('uses legacy defaults and the current snapshot when refs are absent', () => {
  const metadata = table();
  delete metadata['last-partition-id'];
  delete metadata['default-spec-id'];
  delete metadata['default-sort-order-id'];
  metadata['current-snapshot-id'] = 14n;

  assert.doesNotThrow(() => validateTableCommitRequirements(metadata, [
    { type: 'assert-ref-snapshot-id', ref: 'main', 'snapshot-id': 14n },
    {
      type: 'assert-last-assigned-partition-id',
      'last-assigned-partition-id': 999,
    },
    { type: 'assert-default-spec-id', 'default-spec-id': 0 },
    { type: 'assert-default-sort-order-id', 'default-sort-order-id': 0 },
  ]));

  const legacy = table(1);
  delete legacy['table-uuid'];
  assert.throws(
    () => validateTableCommitRequirements(legacy, [{
      type: 'assert-table-uuid',
      uuid: '3c7f5e7d-06fc-4b83-a3c7-e01e55f71f90',
    }]),
    /Table UUID changed/,
  );
});

test('rejects stale and unsupported commit requirements', () => {
  const metadata = table();
  const stale = [
    [{ type: 'assert-create' }],
    [{
      type: 'assert-table-uuid',
      uuid: '3c7f5e7d-06fc-4b83-a3c7-e01e55f71f90',
    }],
    [{ type: 'assert-ref-snapshot-id', ref: 'main', 'snapshot-id': 1n }],
    [{ type: 'assert-ref-snapshot-id', ref: 'audit', 'snapshot-id': 'bad' }],
    [{ type: 'assert-last-assigned-field-id', 'last-assigned-field-id': 2 }],
    [{ type: 'assert-current-schema-id', 'current-schema-id': 1 }],
    [{
      type: 'assert-last-assigned-partition-id',
      'last-assigned-partition-id': 1,
    }],
    [{ type: 'assert-default-spec-id', 'default-spec-id': 1 }],
    [{ type: 'assert-default-sort-order-id', 'default-sort-order-id': 1 }],
    [{ type: 'unsupported-requirement' }],
  ];

  for (const requirements of stale) {
    assert.throws(
      () => validateTableCommitRequirements(metadata, requirements),
    );
  }
});

test('compares optional and malformed long values safely', () => {
  assert.equal(sameLong(null, null), true);
  assert.equal(sameLong(undefined, undefined), true);
  assert.equal(sameLong(null, undefined), false);
  assert.equal(sameLong(12, 12n), true);
  assert.equal(sameLong('bad', 12n), false);
});
