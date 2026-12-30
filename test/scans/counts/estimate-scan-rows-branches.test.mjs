import assert from 'node:assert/strict';
import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import { createMetadata } from '../../../dist/index.js';
import { LocalTable } from '../../../dist/entrypoints/table.js';
import { localFileIO } from '../../../dist/entrypoints/storage.js';
import { estimateScanRows } from '../../../dist/scan/planning/estimates.js';

const thetaType = 'apache-datasketches-theta-v1';
const thetaSketch = Buffer.from(
  'AQQDPwEazJMEQIkBkdzC18oUqfPcIKEXfhIu1bqVq0HoQESk5S/TsVA=',
  'base64',
);
const schema = {
  type: 'struct',
  'schema-id': 0,
  fields: [
    { id: 1, name: 'key', type: 'string', required: true },
    {
      id: 2,
      name: 'record',
      type: {
        type: 'struct',
        fields: [{ id: 3, name: 'count', type: 'int', required: false }],
      },
      required: false,
    },
  ],
};

function tableWithNdv(ndv, options = {}) {
  const table = createMetadata('file:///table', schema, {
    formatVersion: 3,
  });
  const snapshotId = options.snapshotId ?? 1n;
  const sequence = options.sequence ?? 1n;
  table.statistics = [{
    'snapshot-id': options.fileSnapshotId ?? snapshotId,
    'statistics-path': 'file:///statistics.puffin',
    'file-size-in-bytes': 20n,
    'file-footer-size-in-bytes': 16n,
    'blob-metadata': [{
      type: options.type ?? thetaType,
      fields: options.fields ?? [1],
      'snapshot-id': options.blobSnapshotId ?? snapshotId,
      'sequence-number': options.blobSequence ?? sequence,
      properties: { ndv },
    }],
  }];
  return table;
}

function snapshot(options = {}) {
  return {
    'snapshot-id': options.id ?? 1n,
    ...(!options.omitSequence && {
      'sequence-number': options.sequence ?? 1n,
    }),
    summary: options.records === undefined
      ? {}
      : { 'total-records': options.records },
  };
}

function estimate(table, where, options = {}) {
  const selected = snapshot(options.snapshot);
  return estimateScanRows(
    {},
    table,
    selected,
    table.schemas[0],
    options.candidates ?? 10n,
    {
      where,
      caseSensitive: options.caseSensitive,
      encryption: options.encryption,
      readLimits: options.readLimits,
    },
  );
}

test('declines unsupported predicates, columns, and literal types', async () => {
  const table = createMetadata('file:///table', schema, { formatVersion: 3 });
  assert.equal(await estimate(table, { op: 'gt', column: 'key', value: 'a' }),
    undefined);
  assert.equal(await estimate(table, {
    op: 'eq',
    column: 'key',
    transform: { type: 'bucket', width: 8 },
    value: 'a',
  }), undefined);
  assert.equal(await estimate(table, {
    op: 'in',
    child: { type: 'literal', value: 'a' },
    values: [{ type: 'literal', value: 'a' }],
  }), undefined);
  assert.equal(await estimate(table, {
    op: 'eq',
    left: { type: 'literal', value: 'a' },
    right: { type: 'literal', value: 'b' },
  }), undefined);
  assert.equal(
    await estimate(table, { op: 'eq', column: 'missing', value: 'a' }),
    undefined,
  );
  assert.equal(
    await estimate(table, { op: 'eq', column: 'record', value: 'a' }),
    undefined,
  );
  assert.equal(
    await estimate(table, { op: 'eq', column: 'key', value: null }),
    undefined,
  );
  assert.equal(await estimate(table, {
    op: 'eq',
    left: { type: 'reference', name: 'key' },
    right: { type: 'literal', value: 'a', 'data-type': 'int' },
  }), undefined);
});

test('returns zero for empty lookups and empty candidate sets', async () => {
  const table = createMetadata('file:///table', schema, { formatVersion: 3 });
  assert.equal(await estimate(table, {
    op: 'in',
    column: 'key',
    values: [],
  }), 0n);
  assert.equal(await estimate(table, {
    op: 'eq',
    column: 'key',
    value: 'a',
  }, { candidates: 0n }), 0n);
});

test('uses exact metadata NDVs for shorthand and expression predicates', async () => {
  const table = tableWithNdv('3');
  assert.equal(await estimate(table, {
    op: 'in',
    column: 'KEY',
    values: ['north', 'north', 'south'],
  }, {
    caseSensitive: false,
    snapshot: { sequence: 1n, records: '5' },
  }), 7n);
  assert.equal(await estimate(table, {
    op: 'eq',
    left: { type: 'literal', value: 'north' },
    right: { type: 'reference', id: 1 },
  }), 4n);
  assert.equal(await estimate(table, {
    op: 'in',
    child: { type: 'reference', name: 'key' },
    values: [{ type: 'literal', value: 'north' }],
  }), 4n);
  assert.equal(await estimate(table, {
    op: 'eq',
    left: { type: 'reference', name: 'key' },
    right: { type: 'literal', value: 'north' },
  }), 4n);
  assert.equal(await estimate(table, {
    op: 'eq',
    column: 'key',
    value: 'north',
  }, { snapshot: { records: '20' } }), 7n);
  assert.equal(await estimate(tableWithNdv('1'), {
    op: 'in',
    column: 'key',
    values: ['north', 'south', 'east'],
  }, { snapshot: { records: '20' } }), 10n);
});

test('handles missing, stale, zero, and malformed NDV metadata', async () => {
  const where = { op: 'eq', column: 'key', value: 'north' };
  const noStatistics = createMetadata('file:///table', schema, {
    formatVersion: 3,
  });
  assert.equal(await estimate(noStatistics, where), undefined);
  assert.equal(await estimate(tableWithNdv('0'), where), 0n);
  assert.equal(await estimate(tableWithNdv('invalid'), where), undefined);
  assert.equal(await estimate(tableWithNdv('invalid'), where, {
    encryption: {},
    readLimits: {},
  }), undefined);
  assert.equal(await estimate(tableWithNdv('3', {
    fileSnapshotId: 2n,
  }), where), undefined);
  assert.equal(await estimate(tableWithNdv('3', {
    fields: [3],
  }), where), undefined);
  assert.equal(await estimate(tableWithNdv('3', {
    blobSequence: 0n,
  }), where, { snapshot: { omitSequence: true } }), 4n);
  assert.equal(await estimate(tableWithNdv('3', {
    blobSequence: 2n,
  }), where, { snapshot: { omitSequence: true } }), undefined);
});

test('reads sketch blobs without inline NDV and ignores unreadable metadata', async (
  t,
) => {
  const directory = await mkdtemp(join(tmpdir(), 'iceberg-scan-ndv-'));
  t.after(() => rm(directory, { recursive: true, force: true }));
  let table = await LocalTable.create(directory, schema, { formatVersion: 3 });
  table = await table.append([{ key: 'north' }, { key: 'south' }]);
  table = await table.writeTableStatistics([{
    type: thetaType,
    fields: [1],
    data: thetaSketch,
    properties: { ndv: 'invalid' },
  }]);
  const selected = table.metadata.snapshots.find(
    (item) => item['snapshot-id'] === table.metadata['current-snapshot-id'],
  );
  const where = { op: 'eq', column: 'key', value: 'north' };
  assert.equal(await estimateScanRows(
    localFileIO,
    table.metadata,
    selected,
    table.metadata.schemas[0],
    10n,
    { where },
  ), 3n);

  const malformed = structuredClone(table.metadata);
  malformed.statistics[0]['blob-metadata'] = null;
  assert.equal(await estimateScanRows(
    localFileIO,
    malformed,
    selected,
    table.metadata.schemas[0],
    10n,
    { where },
  ), undefined);
});
