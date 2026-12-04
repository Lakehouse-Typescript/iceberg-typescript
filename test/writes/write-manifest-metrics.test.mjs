import assert from 'node:assert/strict';
import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { test } from 'node:test';
import { LocalTable } from '../../dist/entrypoints/table.js';
import { decodeSingleValue, fileMetricsWriter }
  from '../../dist/metrics/index.js';
import {
  fixtureEncryption,
  fixtureMasterKeyId,
} from '../encryption/encryption-fixture.mjs';
import { sorted } from './write-snapshot-fixture.mjs';

test(
  'writes matching manifest metrics from Parquet writer statistics and remaining row values',
  async (t) => {
    const root = await mkdtemp(
      join(tmpdir(), 'iceberg-parquet-writer-metrics-'),
    );
    t.after(() => rm(root, { recursive: true, force: true }));
    const shape = {
      type: 'struct',
      'schema-id': 0,
      fields: [
        { id: 1, name: 'id', type: 'int', required: true },
        { id: 2, name: 'val', type: 'long', required: false },
        { id: 3, name: 'blank', type: 'long', required: false },
        { id: 4, name: 'counted', type: 'int', required: false },
        { id: 5, name: 'skipped', type: 'int', required: true },
        { id: 6, name: 'text', type: 'string', required: true },
        {
          id: 7,
          name: 'preset',
          type: 'int',
          required: true,
          'initial-default': -17,
          'write-default': -17,
        },
        { id: 8, name: 'payload', type: 'binary', required: false },
        { id: 9, name: 'all_null', type: 'string', required: false },
        {
          id: 10,
          name: 'nested',
          type: {
            type: 'struct',
            fields: [{ id: 11, name: 'extra', type: 'string', required: true }],
          },
          required: false,
        },
      ],
    };
    const prefixes = ['', '\ue000', '\u{10000}', '\ufeff', '\u{10ffff}'];
    const rows = Array.from({ length: 187 }, (_, id) => ({
      id,
      val:
        id < 50 || id % 3 === 0
          ? null
          : (id % 2 ? -1n : 1n) * (2n ** 60n + BigInt(id)),
      blank: null,
      counted: id % 4 ? id : null,
      skipped: id,
      text: prefixes[id % prefixes.length].repeat(32) + (200 - id),
      payload: id % 3 ? Buffer.alloc(96, id % 7 ? id : 255) : null,
      all_null: null,
      nested: id % 2 ? { extra: String(id) } : null,
    }));
    const normalize = (metrics) => ({
      ...metrics,
      lowerBounds:
        metrics.lowerBounds &&
        new Map(
          [...metrics.lowerBounds].map(([id, bytes]) => [
            id,
            Buffer.from(bytes),
          ]),
        ),
      upperBounds:
        metrics.upperBounds &&
        new Map(
          [...metrics.upperBounds].map(([id, bytes]) => [
            id,
            Buffer.from(bytes),
          ]),
        ),
    });
    for (const [pageVersion, encryption] of [
      ['v1'],
      ['v2'],
      ['v2', fixtureEncryption],
    ]) {
      const properties = {
        'write.parquet.page-version': pageVersion,
        'write.parquet.row-group-size-bytes': '240',
        'write.metadata.metrics.column.counted': 'counts',
        'write.metadata.metrics.column.skipped': 'none',
        'parquet.enable.dictionary': pageVersion === 'v1' ? 'true' : 'false',
        ...(pageVersion === 'v2' && {
          'write.metadata.metrics.column.text': 'full',
          'write.metadata.metrics.column.payload': 'full',
        }),
        ...(encryption && { 'encryption.key-id': fixtureMasterKeyId }),
      };
      const created = await LocalTable.create(
        join(root, encryption ? 'encrypted' : pageVersion),
        shape,
        { formatVersion: 3, properties },
      );
      const table = await created.append(rows, {
        maxRowsPerFile: 80,
        encryption,
      });
      const firstId = (file) =>
        decodeSingleValue('int', file.lowerBounds.get(1));
      const files = (await table.planFiles({ encryption }))
        .map(({ file }) => file)
        .sort((left, right) => firstId(left) - firstId(right));
      assert.equal(files.length, 3);
      const measure = fileMetricsWriter(shape, properties, undefined, {
        format: 'parquet',
      });
      for (const [index, file] of files.entries()) {
        assert.ok(file.splitOffsets.length > 1);
        const {
          columnSizes,
          valueCounts,
          nullCounts,
          nanCounts,
          lowerBounds,
          upperBounds,
        } = file;
        assert.deepEqual(
          normalize({
            columnSizes,
            valueCounts,
            nullCounts,
            nanCounts,
            lowerBounds,
            upperBounds,
          }),
          normalize(
            measure(rows.slice(index * 80, (index + 1) * 80), columnSizes),
          ),
        );
      }
    }
  },
);

test(
  'rolls unpartitioned appends and retains legacy void partition values',
  async (t) => {
    const directory = await mkdtemp(
      join(tmpdir(), 'iceberg-unpartitioned-write-'),
    );
    t.after(() => rm(directory, { recursive: true, force: true }));
    const shape = {
      type: 'struct',
      'schema-id': 0,
      fields: [
        { id: 1, name: 'id', type: 'long', required: true },
        { id: 2, name: 'payload', type: 'binary', required: true },
      ],
    };
    const identity = {
      'source-id': 1,
      'field-id': 1000,
      name: 'old_id',
      transform: 'identity',
    };
    for (const formatVersion of [1, 3]) {
      const legacy = formatVersion === 1;
      let table = await LocalTable.create(
        join(directory, String(formatVersion)),
        shape,
        {
          formatVersion,
          ...(legacy && {
            partitionSpec: { 'spec-id': 0, fields: [identity] },
          }),
        },
      );
      if (legacy) {
        table = await table.updatePartitionSpec([
          { ...identity, transform: 'void' },
        ]);
      }
      assert.equal(await table.append([], { maxRowsPerFile: 2 }), table);
      const row = { id: 0n, payload: Uint8Array.of(0) };
      table = await table.append(
        (async function* () {
          for (let id = 0; id < 5; id++) {
            row.id = BigInt(id);
            row.payload[0] = id;
            yield row;
          }
        })(),
        { maxRowsPerFile: 2 },
      );
      const tasks = await table.planFiles();
      assert.deepEqual(
        tasks.map(({ file }) => Number(file.recordCount)).sort((a, b) => a - b),
        [1, 2, 2],
      );
      for (const { file } of tasks) {
        assert.deepEqual({ ...file.partition }, legacy ? { old_id: null } : {});
      }
      const read = sorted(await Array.fromAsync(table.scan()));
      assert.deepEqual(
        read.map(({ id, payload }) => [id, ...payload]),
        [
          [0n, 0],
          [1n, 1],
          [2n, 2],
          [3n, 3],
          [4n, 4],
        ],
      );
    }
  },
);

test('local empty append can publish a checkpoint without adding data files',
  async (t) => {
    const directory = await mkdtemp(join(tmpdir(), 'iceberg-empty-append-'));
    t.after(() => rm(directory, { recursive: true, force: true }));
    const schema = {
      type: 'struct',
      'schema-id': 0,
      fields: [{ id: 1, name: 'id', type: 'long', required: true }],
    };
    for (const formatVersion of [1, 2, 3, 4]) {
      const empty = await LocalTable.create(
        join(directory, String(formatVersion)), schema, { formatVersion },
      );
      const before = await empty.append([{ id: 1n }]);
      const after = await before.append([], {
        commitEmpty: true,
        snapshotSummary: { 'test-checkpoint': '1' },
      });
      const snapshot = after.metadata.snapshots.at(-1);
      assert.equal(snapshot.summary['test-checkpoint'], '1');
      assert.equal(snapshot['parent-snapshot-id'],
        before.metadata['current-snapshot-id']);
      const files = async (table) => {
        const planned = await table.planFiles();
        return planned.map(({ file, deletes }) => ({ file, deletes }));
      };
      assert.deepEqual(await files(after), await files(before));
    }
  },
);
