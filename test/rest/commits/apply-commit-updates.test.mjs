import assert from 'node:assert/strict';
import { test } from 'node:test';
import { createMetadata } from '../../../dist/index.js';
import {
  applyTableCommitUpdates,
} from '../../../dist/catalog/rest/apply-commit.js';
import {
  applyTableCreateCommit,
} from '../../../dist/catalog/rest/apply-create-commit.js';
import { applyTableCommit } from '../../../dist/entrypoints/rest.js';

const schema = {
  type: 'struct',
  'schema-id': 0,
  fields: [{ id: 1, name: 'id', type: 'long', required: true }],
};

function table(formatVersion = 3) {
  return createMetadata('file:///warehouse/table', schema, { formatVersion });
}

function snapshot(id, firstRowId, addedRows) {
  return {
    action: 'add-snapshot',
    snapshot: {
      'snapshot-id': BigInt(id),
      'timestamp-ms': id,
      'sequence-number': BigInt(id),
      ...(id > 1 && { 'parent-snapshot-id': BigInt(id - 1) }),
      'first-row-id': BigInt(firstRowId),
      'added-rows': BigInt(addedRows),
      'manifest-list': `file:///warehouse/table/metadata/${id}.avro`,
    },
  };
}

function statistics(id, path) {
  return {
    action: 'set-statistics',
    statistics: {
      'snapshot-id': BigInt(id),
      'statistics-path': path,
      'file-size-in-bytes': 64n,
      'file-footer-size-in-bytes': 16n,
      'blob-metadata': [{
        type: 'apache-iceberg-v1',
        fields: [1],
        'snapshot-id': BigInt(id),
        'sequence-number': BigInt(id),
      }],
    },
  };
}

function partitionStatistics(id) {
  return {
    action: 'set-partition-statistics',
    'partition-statistics': {
      'snapshot-id': BigInt(id),
      'statistics-path': `file:///warehouse/table/partition-${id}.avro`,
      'file-size-in-bytes': 32n,
    },
  };
}

test('applies identity, schema, layout, and property updates together', () => {
  const extraSchema = {
    type: 'struct',
    'schema-id': 1,
    fields: [
      { id: 1, name: 'id', type: 'long', required: true },
      { id: 2, name: 'label', type: 'string', required: false },
    ],
  };
  const spec = {
    'spec-id': 1,
    fields: [{
      'field-id': 1000,
      'source-id': 1,
      name: 'id',
      transform: 'identity',
    }],
  };
  const sortOrder = {
    'order-id': 1,
    fields: [{
      transform: 'identity',
      'source-id': 1,
      direction: 'asc',
      'null-order': 'nulls-first',
    }],
  };
  const initial = table();
  const updated = applyTableCommit(initial, [], [
    { action: 'assign-uuid', uuid: initial['table-uuid'] },
    { action: 'set-location', location: 'file:///warehouse/renamed' },
    {
      action: 'set-properties',
      updates: { retained: 'yes', removed: 'later' },
    },
    { action: 'remove-properties', removals: ['removed'] },
    { action: 'add-schema', schema: extraSchema },
    { action: 'set-current-schema', 'schema-id': -1 },
    { action: 'add-spec', spec },
    { action: 'set-default-spec', 'spec-id': -1 },
    { action: 'add-sort-order', 'sort-order': sortOrder },
    { action: 'set-default-sort-order', 'sort-order-id': -1 },
    { action: 'remove-schemas', 'schema-ids': [0] },
    { action: 'remove-partition-specs', 'spec-ids': [0] },
  ]);

  assert.equal(updated['table-uuid'], initial['table-uuid']);
  assert.equal(updated.location, 'file:///warehouse/renamed');
  assert.deepEqual(updated.properties, { retained: 'yes' });
  assert.equal(updated['current-schema-id'], 1);
  assert.deepEqual(updated.schemas.map(({ 'schema-id': id }) => id), [1]);
  assert.equal(updated['last-column-id'], 2);
  assert.deepEqual(updated['partition-specs'].map(({ 'spec-id': id }) => id), [
    1,
  ]);
  assert.equal(updated['default-spec-id'], 1);
  assert.equal(updated['last-partition-id'], 1000);
  assert.equal(updated['default-sort-order-id'], 1);
  assert.deepEqual(updated['sort-orders'].at(-1), sortOrder);
});

test(
  'updates snapshot references, statistics, and encryption key metadata',
  () => {
  const updated = applyTableCommit(table(), [], [
    snapshot(1, 0, 1),
    {
      action: 'set-snapshot-ref',
      'ref-name': 'main',
      type: 'branch',
      'snapshot-id': 1n,
    },
    snapshot(2, 1, 1),
    {
      action: 'set-snapshot-ref',
      'ref-name': 'main',
      type: 'branch',
      'snapshot-id': 2n,
      'min-snapshots-to-keep': 2,
      'max-snapshot-age-ms': 1000n,
      'max-ref-age-ms': 2000n,
    },
    {
      action: 'set-snapshot-ref',
      'ref-name': 'stable',
      type: 'tag',
      'snapshot-id': 1n,
    },
    statistics(1, 'file:///warehouse/table/stats-1.avro'),
    statistics(1, 'file:///warehouse/table/stats-1-new.avro'),
    statistics(2, 'file:///warehouse/table/stats-2.avro'),
    partitionStatistics(1),
    partitionStatistics(2),
    {
      action: 'add-encryption-key',
      'encryption-key': {
        'key-id': 'key-1',
        'encrypted-key-metadata': 'wrapped-1',
        'encrypted-by-id': 'kms-a',
      },
    },
    {
      action: 'add-encryption-key',
      'encryption-key': {
        'key-id': 'key-2',
        'encrypted-key-metadata': 'wrapped-2',
      },
    },
    { action: 'remove-encryption-key', 'key-id': 'key-1' },
    { action: 'remove-snapshot-ref', 'ref-name': 'stable' },
    { action: 'remove-snapshots', 'snapshot-ids': [1n] },
  ]);

  assert.deepEqual(updated.snapshots.map(({ 'snapshot-id': id }) => id), [2n]);
  assert.equal(updated['current-snapshot-id'], 2n);
  assert.equal(updated['next-row-id'], 2n);
  assert.deepEqual(updated.refs, {
    main: {
      type: 'branch',
      'snapshot-id': 2n,
      'min-snapshots-to-keep': 2,
      'max-snapshot-age-ms': 1000n,
      'max-ref-age-ms': 2000n,
    },
  });
  assert.deepEqual(updated['snapshot-log'], [{
    'snapshot-id': 2n,
    'timestamp-ms': 2,
  }]);
  assert.ok(updated['last-updated-ms'] > 2);
  assert.deepEqual(
    updated.statistics.map(({ 'snapshot-id': id }) => id),
    [2n],
  );
  assert.deepEqual(
    updated['partition-statistics'].map(({ 'snapshot-id': id }) => id),
    [2n],
  );
  assert.deepEqual(updated['encryption-keys'], [{
    'key-id': 'key-2',
    'encrypted-key-metadata': 'wrapped-2',
  }]);
  },
);

test('removes the main reference and upgrades legacy table metadata', () => {
  const withSnapshot = applyTableCommit(table(), [], [
    snapshot(1, 0, 1),
    {
      action: 'set-snapshot-ref',
      'ref-name': 'main',
      type: 'branch',
      'snapshot-id': 1n,
    },
  ]);
  const withoutMain = applyTableCommit(withSnapshot, [], [
    { action: 'remove-snapshot-ref', 'ref-name': 'main' },
  ]);
  assert.equal(withoutMain['current-snapshot-id'], null);
  assert.deepEqual(withoutMain.refs, {});

  const upgraded = applyTableCommit(table(1), [], [
    { action: 'upgrade-format-version', 'format-version': 2 },
  ]);
  assert.equal(upgraded['format-version'], 2);
  assert.ok(upgraded.schemas?.length);
});

test('applies legacy updates when optional metadata collections are absent', () => {
  const legacy = table(1);
  delete legacy.schemas;
  delete legacy['last-partition-id'];
  delete legacy['sort-orders'];
  delete legacy.snapshots;
  delete legacy.statistics;
  delete legacy['partition-statistics'];
  delete legacy['encryption-keys'];
  delete legacy['snapshot-log'];
  const extraSchema = {
    type: 'struct',
    'schema-id': 1,
    fields: [
      { id: 1, name: 'id', type: 'long', required: true },
      { id: 2, name: 'label', type: 'string', required: false },
    ],
  };
  const sortOrder = {
    'order-id': 1,
    fields: [{
      transform: 'identity',
      'source-id': 1,
      direction: 'asc',
      'null-order': 'nulls-first',
    }],
  };

  const updated = applyTableCommitUpdates(legacy, [
    { action: 'set-current-schema', 'schema-id': 0 },
    { action: 'add-schema', schema: extraSchema },
    { action: 'set-current-schema', 'schema-id': 1 },
    { action: 'set-default-spec', 'spec-id': 0 },
    { action: 'add-spec', spec: { 'spec-id': 1, fields: [] } },
    { action: 'set-default-spec', 'spec-id': 1 },
    { action: 'add-sort-order', 'sort-order': sortOrder },
    { action: 'set-default-sort-order', 'sort-order-id': 1 },
    {
      action: 'add-snapshot',
      snapshot: {
        'snapshot-id': 1n,
        'timestamp-ms': 1,
        'manifest-list': 'file:///warehouse/table/metadata/1.avro',
      },
    },
    { action: 'remove-statistics', 'snapshot-id': 99n },
    statistics(1, 'file:///warehouse/table/stats-1.avro'),
    { action: 'remove-statistics', 'snapshot-id': 99n },
    { action: 'remove-partition-statistics', 'snapshot-id': 99n },
    partitionStatistics(1),
    { action: 'remove-partition-statistics', 'snapshot-id': 99n },
    {
      action: 'set-snapshot-ref',
      'ref-name': 'main',
      type: 'branch',
      'snapshot-id': 1n,
    },
    { action: 'remove-snapshot-ref', 'ref-name': 'main' },
    {
      action: 'set-snapshot-ref',
      'ref-name': 'main',
      type: 'branch',
      'snapshot-id': 1n,
    },
    { action: 'remove-encryption-key', 'key-id': 'missing' },
  ]);

  assert.equal(updated['current-schema-id'], 1);
  assert.equal(updated.schema?.['schema-id'], 1);
  assert.equal(updated['current-snapshot-id'], 1n);
  assert.equal(updated['last-partition-id'], 999);
  assert.equal(updated['default-spec-id'], 1);
  assert.equal(updated['default-sort-order-id'], 1);
  assert.equal(updated.snapshots?.length, 1);
  assert.equal(updated.statistics?.length, 1);
  assert.equal(updated['partition-statistics']?.length, 1);
  assert.equal(updated['snapshot-log']?.length, 1);
});

test('removes schemas from legacy metadata without a schemas array', () => {
  const legacy = table(1);
  delete legacy.schemas;

  const updated = applyTableCommitUpdates(legacy, [
    { action: 'remove-schemas', 'schema-ids': [] },
  ]);

  assert.deepEqual(updated.schemas, [schema]);
});

test('accepts v1 metadata without a table UUID', () => {
  const legacy = table(1);
  delete legacy['table-uuid'];

  const updated = applyTableCommit(legacy, [], []);

  assert.equal(updated['table-uuid'], undefined);
});

test('validates schema changes from legacy metadata without a current ID', () => {
  const legacy = table(1);
  delete legacy['current-schema-id'];
  delete legacy.schemas;
  const extraSchema = {
    type: 'struct',
    'schema-id': 1,
    fields: [
      { id: 1, name: 'id', type: 'long', required: true },
      { id: 2, name: 'label', type: 'string', required: false },
    ],
  };

  const updated = applyTableCommitUpdates(legacy, [
    { action: 'add-schema', schema: extraSchema },
    { action: 'set-current-schema', 'schema-id': 1 },
  ]);

  assert.equal(updated.schema?.['schema-id'], 1);
});

test('validates creation from empty table metadata', () => {
  const uuid = '3c7f5e7d-06fc-4b83-a3c7-e01e55f71f90';
  const updated = applyTableCreateCommit([{ type: 'assert-create' }], [
    { action: 'upgrade-format-version', 'format-version': 2 },
    { action: 'assign-uuid', uuid },
    { action: 'add-schema', schema },
    { action: 'set-current-schema', 'schema-id': -1 },
    { action: 'add-spec', spec: { 'spec-id': 0, fields: [] } },
    { action: 'set-default-spec', 'spec-id': -1 },
    {
      action: 'add-sort-order',
      'sort-order': { 'order-id': 0, fields: [] },
    },
    { action: 'set-default-sort-order', 'sort-order-id': -1 },
  ]);

  assert.equal(updated['table-uuid'], uuid);
  assert.equal(updated['current-schema-id'], 0);
  assert.equal(updated['default-spec-id'], 0);
  assert.equal(updated['default-sort-order-id'], 0);
});

test('rejects an empty schema state without a schemas array', () => {
  const incomplete = table(1);
  delete incomplete['table-uuid'];
  delete incomplete.schemas;
  delete incomplete.schema;
  incomplete['current-schema-id'] = -1;

  assert.throws(
    () => applyTableCommitUpdates(incomplete, []),
    /Missing schema -1/,
  );
});

test('removing snapshots keeps only retained history entries', () => {
  const base = table(1);
  base.snapshots = [
    {
      'snapshot-id': 1n,
      'timestamp-ms': 1,
      'manifest-list': 'file:///warehouse/table/metadata/1.avro',
    },
    {
      'snapshot-id': 2n,
      'timestamp-ms': 2,
      'manifest-list': 'file:///warehouse/table/metadata/2.avro',
    },
  ];
  base['snapshot-log'] = [
    { 'snapshot-id': 1n, 'timestamp-ms': 1 },
    { 'snapshot-id': 2n, 'timestamp-ms': 2 },
  ];

  const updated = applyTableCommitUpdates(base, [{
    action: 'remove-snapshots',
    'snapshot-ids': [1n],
  }]);

  assert.deepEqual(updated.snapshots.map(({ 'snapshot-id': id }) => id), [2n]);
  assert.deepEqual(updated['snapshot-log'], [{
    'snapshot-id': 2n,
    'timestamp-ms': 2,
  }]);
});

test('removing snapshots handles absent snapshot history', () => {
  const base = table(1);
  delete base.snapshots;

  const updated = applyTableCommitUpdates(base, [{
    action: 'remove-snapshots',
    'snapshot-ids': [],
  }]);

  assert.deepEqual(updated.snapshots, []);
});

test('keeps a future snapshot timestamp within the clock-skew tolerance', () => {
  const futureTimestamp = Date.now() + 60_000;
  const added = snapshot(1, 0, 1);
  added.snapshot['timestamp-ms'] = futureTimestamp;
  const updated = applyTableCommit(table(), [], [
    added,
    {
      action: 'set-snapshot-ref',
      'ref-name': 'main',
      type: 'branch',
      'snapshot-id': 1n,
    },
  ]);

  assert.ok(updated['last-updated-ms'] <= futureTimestamp);
  assert.ok(updated['last-updated-ms'] >= futureTimestamp - 60_000);
  assert.deepEqual(updated['snapshot-log'], [{
    'snapshot-id': 1n,
    'timestamp-ms': futureTimestamp,
  }]);
});

test(
  'rejects invalid update sequences and duplicate metadata identifiers',
  () => {
  const extraSchema = {
    type: 'struct',
    'schema-id': 1,
    fields: [{ id: 2, name: 'extra', type: 'string', required: false }],
  };
  const extraSpec = {
    'spec-id': 1,
    fields: [{
      'field-id': 1000,
      'source-id': 1,
      name: 'id',
      transform: 'identity',
    }],
  };
  const extraSort = {
    'order-id': 1,
    fields: [{
      transform: 'identity',
      'source-id': 1,
      direction: 'asc',
      'null-order': 'nulls-first',
    }],
  };

  for (const updates of [
    [{
      action: 'assign-uuid',
      uuid: 'f0e2b603-96ac-45e2-a2b4-268bd7448c4e',
    }],
    [{ action: 'set-current-schema', 'schema-id': -1 }],
    [{ action: 'set-current-schema', 'schema-id': 999 }],
    [{ action: 'add-schema', schema }],
    [{ action: 'add-schema', schema: extraSchema }, {
      action: 'add-schema', schema: extraSchema,
    }],
    [{ action: 'set-default-spec', 'spec-id': -1 }],
    [{ action: 'set-default-spec', 'spec-id': 999 }],
    [{ action: 'add-spec', spec: extraSpec }, {
      action: 'add-spec', spec: extraSpec,
    }],
    [{ action: 'set-default-sort-order', 'sort-order-id': -1 }],
    [{ action: 'add-sort-order', 'sort-order': extraSort }, {
      action: 'add-sort-order', 'sort-order': extraSort,
    }],
    [{ action: 'upgrade-format-version', 'format-version': 99 }],
    [{ action: 'not-a-table-update' }],
    [{ action: 'add-snapshot', snapshot: {
      'snapshot-id': 1n,
      'timestamp-ms': 1,
      'manifest-list': 'file:///warehouse/table/metadata/1.avro',
    } }],
    [snapshot(1, 0, 1), snapshot(1, 0, 1)],
  ]) {
    assert.throws(() => applyTableCommit(table(), [], updates));
  }
  },
);
