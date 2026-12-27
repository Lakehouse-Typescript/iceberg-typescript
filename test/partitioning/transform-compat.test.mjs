import assert from 'node:assert/strict';
import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { test } from 'node:test';
import {
  createMetadata,
  IcebergTable,
  parseMetadata,
  stringifyIcebergJson,
} from '../../dist/index.js';
import {
  encodeManifest,
  encodeManifestList,
  readManifest,
  readManifestList,
} from '../../dist/entrypoints/manifests.js';
import { LocalTable } from '../../dist/entrypoints/table.js';
import { localFileIO } from '../../dist/entrypoints/storage.js';
import { selectSnapshot } from '../../dist/entrypoints/metadata.js';
import { partitionSummary } from '../../dist/metrics/index.js';
import { bindScanPredicate } from '../../dist/predicate/index.js';
import {
  markUnfamiliar,
  partitionSpec,
  schema,
  sortOrder,
} from './transform-compat-fixture.mjs';

test('decimal partitions respect the source precision', async (t) => {
  const dir = await mkdtemp(join(tmpdir(), 'iceberg-decimal-partition-'));
  t.after(() => rm(dir, { recursive: true, force: true }));
  const table = await LocalTable.create(dir, {
    type: 'struct', 'schema-id': 0,
    fields: [
      { id: 1, name: 'amount', type: 'decimal(3,2)', required: true },
    ],
  }, {
    formatVersion: 2,
    partitionSpec: {
      'spec-id': 0,
      fields: [{
        'field-id': 1000, 'source-id': 1, name: 'price',
        transform: 'truncate[10]',
      }],
    },
  });
  const rows = [{ amount: '-9.90' }];
  const saved = await table.append(rows, { format: 'avro' });
  await assert.rejects(saved.append([{ amount: '-9.99' }], { format: 'avro' }),
    { icebergCode: 'INVALID_ARGUMENT', message: /-10\.00.*precision/ });
  const reopened = await LocalTable.open(dir);
  assert.equal(reopened.metadataLocation, saved.metadataLocation);
  assert.deepEqual(await Array.fromAsync(reopened.scan()), rows);
});

test('microsecond hour ranges prune across Java wraps', () => {
  const definition = {
    type: 'struct',
    'schema-id': 0,
    fields: [{ id: 1, name: 'ts', type: 'timestamp', required: true }],
  };
  const spec = {
    'spec-id': 0,
    fields: [
      { 'source-id': 1, 'field-id': 1000, name: 'h', transform: 'hour' },
    ],
  };
  const microsPerHour = 3_600_000_000n;
  const range = (op, value) => bindScanPredicate(
    definition, { op, column: 'ts', value },
  ).project(spec, new Set());
  const recent = range('gte', 10n * microsPerHour);
  assert.equal(recent({ h: 4 }), false);
  assert.equal(recent([partitionSummary('int', [0, 4])]), false);
  assert.equal(recent([partitionSummary('int', [4, 12])]), true);

  // Java's signed 32-bit hour can represent a far-future or pre-epoch value.
  const firstWrappedHour = 0x8000_0000n;
  const future = range('gte', firstWrappedHour * microsPerHour);
  assert.equal(future({ h: -0x8000_0000 }), true);
  assert.equal(future([partitionSummary('int', [-0x8000_0000])]), true);
  const past = range('lt', -firstWrappedHour * microsPerHour);
  assert.equal(past({ h: 0x7fff_ffff }), true);
  assert.equal(past([partitionSummary('int', [0x7fff_ffff])]), true);
  const preEpoch = range('lt', 0n);
  assert.equal(preEpoch({ h: 0 }), true);
  assert.equal(preEpoch([partitionSummary('int', [0])]), true);
});

test('writes and filters v2 hour partitions at both timestamp limits', async (
  t,
) => {
  const dir = await mkdtemp(join(tmpdir(), 'iceberg-hour-partition-'));
  t.after(() => rm(dir, { recursive: true, force: true }));
  const definition = {
    type: 'struct',
    'schema-id': 0,
    fields: [{ id: 1, name: 'ts', type: 'timestamp', required: true }],
  };
  const spec = {
    'spec-id': 0,
    fields: [
      { 'source-id': 1, 'field-id': 1000, name: 'h', transform: 'hour' },
    ],
  };
  const rows = [
    { ts: -9_223_372_036_854_775_808n }, { ts: 9_223_372_036_854_775_807n },
  ];
  const created = await LocalTable.create(dir, definition, {
    formatVersion: 2, partitionSpec: spec,
  });
  const table = await created.append(rows, { format: 'avro' });
  for (const row of rows) {
    const where = { op: 'eq', column: 'ts', value: row.ts };
    assert.deepEqual(await Array.fromAsync(table.scan({ where })), [row]);
  }
});

test('keeps matching rows under a legacy Java pre-epoch day partition', async (
  t) => {
  const directory = await mkdtemp(join(tmpdir(), 'iceberg-legacy-day-'));
  t.after(() => rm(directory, { recursive: true, force: true }));
  const definition = {
    type: 'struct',
    'schema-id': 0,
    fields: [{ id: 1, name: 'ts', type: 'timestamp', required: true }],
  };
  const spec = {
    'spec-id': 0,
    fields: [{ 'source-id': 1, 'field-id': 1000, name: 'd', transform: 'day' }],
  };
  const row = { ts: -86_399_000_001n };
  const table = await (
    await LocalTable.create(directory, definition, {
      formatVersion: 2,
      partitionSpec: spec,
    })
  ).append([row], { format: 'avro' });
  const snapshot = selectSnapshot(table.metadata);
  const list = snapshot['manifest-list'];
  const [manifest] = readManifestList(await localFileIO.read(list));
  const entries = [
    ...readManifest(await localFileIO.read(manifest.path), manifest, spec),
  ];
  const oldDay = -2;
  const data = encodeManifest(
    { version: 2, schema: definition, spec, content: 0 },
    entries.map((entry) => ({
      ...entry,
      file: { ...entry.file, partition: { d: oldDay } },
    })),
  );
  const manifestList = encodeManifestList(
    2,
    snapshot['snapshot-id'],
    snapshot['parent-snapshot-id'],
    snapshot['sequence-number'],
    [
      {
        ...manifest,
        length: BigInt(data.length),
        partitions: [partitionSummary('int', [oldDay])],
      },
    ],
  );
  const imported = await IcebergTable.fromMetadata(table.metadataLocation, {
    async read(path) {
      if (path === list) {
        return manifestList;
      }
      return path === manifest.path ? data : localFileIO.read(path);
    },
  });
  for (const where of [
    { op: 'gte', column: 'ts', value: -86_399_500_000n },
    { op: 'eq', column: 'ts', value: row.ts },
  ]) {
    assert.deepEqual(await Array.fromAsync(imported.scan({ where })), [row]);
  }
});

test(
  'the v3 source lists round-trip and malformed transform source declarations are rejected',
  () => {
    const table = createMetadata('file:///unused', schema, {
      formatVersion: 3,
      partitionSpec,
      sortOrder,
    });
    const input = markUnfamiliar(table);
    const restored = parseMetadata(stringifyIcebergJson(input));
    assert.deepEqual(restored['partition-specs'], input['partition-specs']);
    assert.deepEqual(restored['sort-orders'], input['sort-orders']);

    const field = input['partition-specs'][0].fields[0];
    field['source-id'] = 2;
    assert.throws(
      () => parseMetadata(stringifyIcebergJson(input)),
      /Invalid partition or sort source IDs/,
    );
    delete field['source-id'];
    field['source-ids'] = [];
    assert.throws(
      () => parseMetadata(stringifyIcebergJson(input)),
      /at least two source IDs/,
    );
    field['source-ids'] = [2, 1];
    input['format-version'] = 2;
    assert.throws(
      () => parseMetadata(stringifyIcebergJson(input)),
      /Invalid partition or sort source IDs/,
    );
  },
);
