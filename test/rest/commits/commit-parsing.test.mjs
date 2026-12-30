import assert from 'node:assert/strict';
import { test } from 'node:test';
import {
  hasCreateRequirement,
  hasFileBearingUpdate,
  parseCommitRequirement,
  parseTableUpdate,
} from '../../../dist/catalog/server/rest/commit/parsing.js';

const schema = {
  'schema-id': 0,
  type: 'struct',
  fields: [{ id: 1, name: 'id', required: true, type: 'long' }],
};

test('commit classifiers identify create and file-bearing operations', () => {
  assert.equal(hasCreateRequirement(null), false);
  assert.equal(hasCreateRequirement([{ type: 'other' }]), false);
  assert.equal(hasCreateRequirement([{ type: 'assert-create' }]), true);
  assert.equal(hasCreateRequirement([
    null,
    { type: 'assert-create' },
  ]), true);
  assert.equal(hasFileBearingUpdate(undefined), false);
  assert.equal(hasFileBearingUpdate([{ action: 'set-properties' }]), false);
  for (const action of [
    'add-snapshot', 'set-statistics', 'set-partition-statistics',
  ]) {
    assert.equal(hasFileBearingUpdate([{ action }]), true);
  }
});

test('commit requirements parse IDs and reject unsupported forms', () => {
  const requirements = [
    { type: 'assert-create' },
    { type: 'assert-table-uuid', uuid: 'table-uuid' },
    { type: 'assert-ref-snapshot-id', ref: 'main', 'snapshot-id': null },
    { type: 'assert-ref-snapshot-id', ref: 'dev', 'snapshot-id': 12 },
    { type: 'assert-last-assigned-field-id', 'last-assigned-field-id': 5 },
    { type: 'assert-current-schema-id', 'current-schema-id': 0 },
    {
      type: 'assert-last-assigned-partition-id',
      'last-assigned-partition-id': 1000,
    },
    { type: 'assert-default-spec-id', 'default-spec-id': 1 },
    {
      type: 'assert-default-sort-order-id',
      'default-sort-order-id': 2,
    },
  ];
  assert.deepEqual(requirements.map(parseCommitRequirement), [
    ...requirements.slice(0, 3),
    { ...requirements[3], 'snapshot-id': 12n },
    ...requirements.slice(4),
  ]);
  assert.throws(
    () => parseCommitRequirement({ type: 'assert-unknown' }),
    { icebergCode: 'UNSUPPORTED_FEATURE' },
  );
  assert.throws(() => parseCommitRequirement(null), {
    icebergCode: 'INVALID_ARGUMENT',
  });
});

test('table updates parse metadata, snapshot, and layout actions', () => {
  const updates = [
    { action: 'assign-uuid', uuid: 'table-uuid' },
    { action: 'upgrade-format-version', 'format-version': 4 },
    { action: 'add-schema', schema },
    { action: 'set-location', location: 's3://lake/table' },
    { action: 'set-properties', updates: { owner: 'warehouse' } },
    { action: 'remove-properties', removals: ['owner'] },
    { action: 'set-current-schema', 'schema-id': 0 },
    { action: 'remove-schemas', 'schema-ids': [1, 2] },
    { action: 'add-spec', spec: { 'spec-id': 1, fields: [] } },
    { action: 'set-default-spec', 'spec-id': 1 },
    { action: 'remove-partition-specs', 'spec-ids': [0] },
    {
      action: 'add-sort-order',
      'sort-order': { 'order-id': 1, fields: [] },
    },
    { action: 'set-default-sort-order', 'sort-order-id': 1 },
    {
      action: 'set-snapshot-ref',
      'ref-name': 'branch',
      type: 'branch',
      'snapshot-id': 8,
      'min-snapshots-to-keep': 3,
      'max-snapshot-age-ms': 1000,
      'max-ref-age-ms': 2000,
    },
    { action: 'remove-snapshot-ref', 'ref-name': 'branch' },
    {
      action: 'add-snapshot',
      snapshot: {
        'snapshot-id': 8,
        'timestamp-ms': 50,
        'manifest-list': 'file:///warehouse/manifest-list.avro',
        summary: { operation: 'append' },
        'schema-id': 0,
        'first-row-id': 10,
        'added-rows': 2,
        'key-id': 'key-1',
        'constraint-statuses': {
          validated: [1],
          valid: [2],
          invalid: [3],
          unvalidated: [4],
        },
      },
    },
    { action: 'remove-snapshots', 'snapshot-ids': [8, 9] },
    {
      action: 'set-statistics',
      statistics: {
        'snapshot-id': 8,
        'statistics-path': 'file:///warehouse/stats.puffin',
        'file-size-in-bytes': 64,
        'file-footer-size-in-bytes': 20,
        'blob-metadata': [],
      },
    },
    { action: 'remove-statistics', 'snapshot-id': 8 },
    {
      action: 'set-partition-statistics',
      'partition-statistics': {
        'snapshot-id': 8,
        'statistics-path': 'file:///warehouse/partition-stats.puffin',
        'file-size-in-bytes': 128,
      },
    },
    { action: 'remove-partition-statistics', 'snapshot-id': 8 },
    {
      action: 'add-encryption-key',
      'encryption-key': {
        'key-id': 'key-1',
        'encrypted-key-metadata': 'base64-metadata',
        'encrypted-by-id': 'provider',
        properties: { purpose: 'table' },
      },
    },
    { action: 'remove-encryption-key', 'key-id': 'key-1' },
  ];
  const parsed = updates.map(parseTableUpdate);
  assert.deepEqual(parsed.map(({ action }) => action),
    updates.map(({ action }) => action));
  assert.equal(parsed[1]['format-version'], 4);
  assert.equal(parsed[13]['snapshot-id'], 8n);
  assert.equal(parsed[14]['ref-name'], 'branch');
  assert.equal(parsed[15].snapshot['timestamp-ms'], 50n);
  assert.deepEqual(parsed[15].snapshot['constraint-statuses'], {
    validated: [1], valid: [2], invalid: [3], unvalidated: [4],
  });
  assert.equal(parsed[17].statistics['file-size-in-bytes'], 64n);
  assert.equal(parsed[18]['snapshot-id'], 8n);
  assert.equal(parsed[19]['partition-statistics']['snapshot-id'], 8n);
  assert.equal(parsed[21]['encryption-key']['encrypted-by-id'], 'provider');
});

test('table update parsing rejects malformed and unsupported inputs', () => {
  assert.throws(() => parseTableUpdate({ action: 'future-action' }), {
    icebergCode: 'UNSUPPORTED_FEATURE',
  });
  assert.throws(() => parseTableUpdate({
    action: 'upgrade-format-version',
    'format-version': 5,
  }), { icebergCode: 'INVALID_ARGUMENT' });
  assert.throws(() => parseTableUpdate({
    action: 'set-snapshot-ref',
    'ref-name': 'branch',
    type: 'tagged',
    'snapshot-id': 2,
  }), { icebergCode: 'INVALID_ARGUMENT' });
  assert.throws(() => parseTableUpdate({
    action: 'add-snapshot',
    snapshot: { 'snapshot-id': 1, 'timestamp-ms': 1 },
  }), { icebergCode: 'INVALID_ARGUMENT' });
  assert.throws(() => parseTableUpdate({
    action: 'add-snapshot',
    snapshot: {
      'snapshot-id': 1,
      'timestamp-ms': 1,
      manifests: [],
      'constraint-statuses': { future: [1] },
    },
  }), { icebergCode: 'INVALID_ARGUMENT' });
  assert.throws(() => parseTableUpdate({
    action: 'set-statistics',
    statistics: {
      'snapshot-id': 1,
      'statistics-path': 'stats.puffin',
      'file-size-in-bytes': 16,
      'file-footer-size-in-bytes': 16,
      'blob-metadata': [],
    },
  }), { icebergCode: 'INVALID_METADATA' });
});
