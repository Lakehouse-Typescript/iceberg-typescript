import assert from 'node:assert/strict';
import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { test } from 'node:test';
import { parquetMetadata } from '../../parquet/parquet-fixtures.mjs';
import { IcebergTable } from '../../../dist/index.js';
import { LocalTable } from '../../../dist/entrypoints/table.js';
import { localFileIO } from '../../../dist/entrypoints/storage.js';
import { openRangeFile } from '../../../dist/io/files/file-io.js';
import { openModularParquet } from '../../../dist/parquet/encryption.js';
import {
  fixtureEncryption,
  fixtureMasterKeyId,
} from '../../encryption/encryption-fixture.mjs';
import { schema } from '../count-rows-fixture.mjs';

test(
  'filtered Parquet counts still reject dates outside a promoted timestamp range',
  async (t) => {
    const dir = await mkdtemp(join(tmpdir(), 'iceberg-count-promoted-date-'));
    t.after(() => rm(dir, { recursive: true, force: true }));
    const date = { ...schema.fields[1], name: 'event_date', type: 'date' };
    const initial = { ...schema, fields: [schema.fields[0], date] };
    const promoted = {
      ...schema,
      fields: [schema.fields[0], { ...date, type: 'timestamp_ns' }],
    };
    const where = { op: 'not-null', column: date.name };
    for (const metrics of ['none', 'counts', 'full']) {
      let table = await LocalTable.create(join(dir, metrics), initial, {
        formatVersion: 3,
        properties: { 'write.metadata.metrics.default': metrics },
      });
      table = await table.append([{ id: 1n, event_date: 2_147_483_647 }]);
      table = await table.updateSchema(promoted);
      await assert.rejects(
        table.countRows({ where }),
        /Invalid signed 64-bit integer for timestamp_ns/,
      );
      if (metrics === 'counts') {
        table = await table.append([{ id: 2n, event_date: 0n }]);
        table = await table.expireSnapshots({
          olderThan: Date.now() + 1_000,
          retainLast: 1,
          cleanExpiredMetadata: true,
        });
        assert.equal(table.metadata.schemas.length, 1);
        await assert.rejects(
          table.countRows({ where }),
          /Invalid signed 64-bit integer for timestamp_ns/,
        );
      }
    }
  },
);

test(
  'counts Parquet row groups from definite footer matches and reads uncertain groups',
  async (t) => {
    const dir = await mkdtemp(join(tmpdir(), 'iceberg-count-row-groups-'));
    t.after(() => rm(dir, { recursive: true, force: true }));
    const shape = {
      ...schema,
      fields: [
        ...schema.fields,
        { id: 3, name: 'score', type: 'double', required: false },
        { id: 4, name: 'opaque', type: 'int', required: false },
        { id: 5, name: 'payload', type: 'binary', required: true },
      ],
    };
    const scores = [null, NaN, -0, 0, -5, 5];
    const input = Array.from({ length: 2100 }, (_, i) => ({
      id: BigInt(i),
      label: (() => {
        if (i % 5 === 0) {
          return null;
        }
        if (i % 3) {
          return 'alpha';
        }
        return 'blocked';
      })(),
      score: scores[i % scores.length],
      opaque: i % 7,
      payload: Buffer.alloc(384, i % 251),
    }));
    for (const formatVersion of [2, 3]) {
      const encryption = formatVersion === 3 ? fixtureEncryption : undefined;
      let table = await LocalTable.create(
        join(dir, String(formatVersion)),
        shape,
        {
          formatVersion,
          properties: {
            'write.parquet.row-group-size-bytes': '96000',
            'write.parquet.page-index-enabled': 'false',
            'write.parquet.compression-codec': 'uncompressed',
            'parquet.enable.dictionary': 'false',
            'write.metadata.metrics.default': 'none',
            'write.parquet.stats-enabled.column.opaque': 'false',
            ...(encryption && { 'encryption.key-id': fixtureMasterKeyId }),
          },
        },
      );
      table = await table.append(input, { encryption });
      const [{ file }] = await table.planFiles({ encryption });
      const metadata = encryption
        ? (
            await openModularParquet(
              await openRangeFile(localFileIO, file.path, file.fileSize),
              file.keyMetadata,
              file.path,
            )
          ).metadata
        : parquetMetadata(await localFileIO.read(file.path));
      const groups = metadata.row_groups;
      assert.ok(groups.length >= 4);
      const threshold = groups[0].num_rows + 5n;
      const lastStart = file.recordCount - groups.at(-1).num_rows;
      const removed = new Set([0n, threshold, lastStart, lastStart + 3n]);
      table = await table.deletePositions(
        [...removed]
          .slice(0, 3)
          .map((position) => ({ path: file.path, position })),
        { encryption },
      );
      table = await table.deletePositions(
        [...removed]
          .slice(2)
          .map((position) => ({ path: file.path, position })),
        { encryption },
      );

      const reads = [];
      const io = {
        ...localFileIO,
        readRange(path, offset, length, ...args) {
          if (path === file.path) {
            reads.push([offset, offset + BigInt(length)]);
          }
          return localFileIO.readRange(path, offset, length, ...args);
        },
      };
      const sawChunk = (group, column) => {
        const chunk = group.columns[column].meta_data;
        const start = chunk.dictionary_page_offset ?? chunk.data_page_offset;
        const end = start + chunk.total_compressed_size;
        return reads.some(([from, to]) => from < end && to > start);
      };
      const opened = await IcebergTable.fromMetadata(
        table.metadataLocation,
        io,
      );
      const live = input.filter((row) => !removed.has(row.id));
      const options = {
        encryption,
        fileConcurrency: 2,
        rowGroupConcurrency: 3,
      };
      const lower = {
        op: 'not',
        predicate: { op: 'lt', column: 'id', value: threshold },
      };
      assert.equal(
        await opened.countRows({ ...options, where: lower }),
        BigInt(live.filter((row) => row.id >= threshold).length),
      );
      assert.deepEqual(
        groups.map((group) => sawChunk(group, 0)),
        groups.map((_, i) => i === 1),
        'Only the boundary group should read ID pages',
      );

      const alpha = { op: 'eq', column: 'label', value: 'alpha' };
      const where = { op: 'or', predicates: [lower, alpha] };
      reads.length = 0;
      assert.equal(
        await opened.countRows({ ...options, where }),
        BigInt(
          live.filter((row) => row.id >= threshold || row.label === 'alpha')
            .length,
        ),
      );
      assert.ok(
        groups
          .slice(2)
          .every((group) => !sawChunk(group, 0) && !sawChunk(group, 1)),
      );

      for (const [predicate, matches] of [
        [{ op: 'not', predicate: alpha }, (row) => row.label !== 'alpha'],
        [{ op: 'is-nan', column: 'score' }, (row) => Number.isNaN(row.score)],
        [
          { op: 'not', predicate: { op: 'eq', column: 'score', value: 0 } },
          (row) => !Object.is(row.score, 0),
        ],
        [{ op: 'gte', column: 'opaque', value: 0 }, () => true],
      ]) {
        reads.length = 0;
        assert.equal(
          await opened.countRows({ ...options, where: predicate }),
          BigInt(live.filter(matches).length),
        );
        assert.ok(reads.length > 0);
      }
      assert.ok(
        groups.every((group) => sawChunk(group, 3)),
        'Missing footer statistics require reading the predicate',
      );

      table = await table.deleteEqual(
        ['id'],
        [{ id: threshold + 1n }, { id: lastStart + 1n }],
        { encryption },
      );
      const equality = await IcebergTable.fromMetadata(
        table.metadataLocation,
        io,
      );
      reads.length = 0;
      assert.equal(
        await equality.countRows({ ...options, where: lower }),
        BigInt(live.filter((row) => row.id >= threshold).length - 2),
      );
      assert.ok(
        groups.slice(2).every((group) => sawChunk(group, 0)),
        'Equality deletes require field values',
      );
    }
  },
);

test(
  'matches large Parquet IN filters by Iceberg value equality across projected types',
  async (t) => {
    const dir = await mkdtemp(join(tmpdir(), 'iceberg-large-in-'));
    t.after(() => rm(dir, { recursive: true, force: true }));
    const definition = {
      ...schema,
      fields: [
        schema.fields[0],
        { id: 2, name: 'score', type: 'double', required: false },
        { id: 3, name: 'token', type: 'fixed[2]', required: false },
        { id: 4, name: 'amount', type: 'decimal(38,2)', required: true },
        { id: 5, name: 'uuid', type: 'uuid', required: true },
      ],
    };
    const first = 9_007_199_254_740_993n;
    const uuid = (index) =>
      `F1234567-89AB-CDEF-0000-${index.toString(16).padStart(12, '0')}`;
    const input = Array.from({ length: 24 }, (_, i) => ({
      id: first + BigInt(i),
      token: i === 3 ? null : Uint8Array.of(i, 255),
      score: i < 4 ? [-0, 0, NaN, null][i] : i,
      amount: `${i}.42`,
      uuid: uuid(i),
    }));
    let table = await (
      await LocalTable.create(dir, definition, {
        formatVersion: 3,
        properties: {
          'write.parquet.page-row-limit': '3',
        },
      })
    ).append(input, { maxRowsPerFile: 8 });
    const [removed] = await table.planFiles();
    table = await table.deletePositions([
      { path: removed.file.path, position: 6n },
    ]);
    const far = Array.from({ length: 15 }, (_, index) => 100 + index);
    for (const [column, values, expected] of [
      [
        'id',
        [first, first + 6n, first + 23n, ...far.map((n) => first + BigInt(n))],
        [0, 23],
      ],
      ['score', [-0, 6, ...far], [0]],
      [
        'token',
        [
          Uint8Array.of(6, 255),
          Uint8Array.of(23, 255),
          ...far.map((n) => Uint8Array.of(n, 255)),
        ],
        [23],
      ],
      ['amount', ['9.4200', '+22.42', ...far.map((n) => `${n}.42`)], [9, 22]],
      ['uuid', [uuid(8).toLowerCase(), uuid(23), ...far.map(uuid)], [8, 23]],
    ]) {
      const where = { op: 'in', column, values };
      const options = { where, columns: ['id'], batchSize: 4 };
      const batches = await Array.fromAsync(table.scanColumns(options));
      const ids = expected.map((n) => first + BigInt(n));
      assert.deepEqual(
        batches.flatMap(({ columns }) => columns.id),
        ids,
        column,
      );
      assert.deepEqual(
        (await Array.fromAsync(table.scan(options))).map(({ id }) => id),
        ids,
        column,
      );
      assert.equal(
        await table.countRows({ where }),
        BigInt(ids.length),
        column,
      );
    }
  },
);

test(
  'filters integer sets across batch boundaries, nulls and position deletes',
  async (t) => {
    const dir = await mkdtemp(join(tmpdir(), 'iceberg-int-membership-'));
    t.after(() => rm(dir, { recursive: true, force: true }));
    const definition = {
      ...schema,
      fields: [
        { ...schema.fields[0], type: 'int' },
        { id: 2, name: 'key', type: 'int', required: true },
        { id: 3, name: 'optional', type: 'int', required: false },
        { id: 4, name: 'large', type: 'long', required: true },
        { id: 5, name: 'optionalLarge', type: 'long', required: false },
      ],
    };
    const offset = 9_007_199_254_740_993n;
    const input = Array.from({ length: 24 }, (_, id) => ({
      id,
      key: id < 8 ? -0x80000000 : id - 14,
      optional: id % 3 ? id - 14 : null,
      large: offset + BigInt(id - 14),
      optionalLarge: id % 3 ? offset + BigInt(id - 14) : null,
    }));
    let table = await (
      await LocalTable.create(dir, definition, {
        formatVersion: 3,
        properties: {
          'write.parquet.page-row-limit': '5',
        },
      })
    ).append(input, { maxRowsPerFile: 8 });
    const original = table;
    const files = await table.planFiles();
    const file = files.find(
      ({ file }) => file.lowerBounds.get(1).readInt32LE() === 8,
    ).file;
    assert.equal(await original.countRows(), 24n);
    assert.equal(await original.countRows({ fileConcurrency: 2 }), 24n);
    await assert.rejects(
      original.countRows({ rowGroupConcurrency: 0 }),
      /rowGroupConcurrency/,
    );
    const reason = new Error('stopped counting');
    await assert.rejects(
      original.countRows({ signal: AbortSignal.abort(reason) }),
      (error) => error === reason,
    );
    table = await table.deletePositions([{ path: file.path, position: 1n }]);
    assert.equal(await table.countRows(), 23n);
    assert.equal(await original.countRows(), 24n);

    const values = [-0x80000000, -5, -1, 4, 4, 0x7fffffff, 1000, 400, 100];
    const longValues = values.map((value) => offset + BigInt(value));
    const denseValues = Array.from(
      { length: 50 },
      (_, index) => index * 2 - 20,
    );
    for (const [column, literals] of [
      ['key', values],
      ['optional', values],
      ['large', longValues],
      ['optionalLarge', longValues],
      ['key', denseValues],
    ]) {
      const members = new Set(literals);
      const membership = { op: 'in', column, values: literals };
      for (const negated of [false, true]) {
        const where = negated
          ? { op: 'not', predicate: membership }
          : membership;
        const expected = input
          .filter(
            (row) =>
              row.id !== 9 && members.has(row[column]) !== negated,
          )
          .map((row) => row.id);
        const options = {
          where,
          columns: ['id'],
          batchSize: 2,
          fileConcurrency: 2,
        };
        const batches = await Array.fromAsync(table.scanColumns(options));
        assert.deepEqual(
          batches.flatMap(({ columns }) => columns.id),
          expected,
        );
        const records = expected.slice(0, 3).map((id) => ({ id }));
        const rowOptions = { ...options, limit: 3 };
        const scanned = await Array.fromAsync(table.scan(rowOptions));
        assert.deepEqual(scanned, records);
        assert.equal(new Set(scanned).size, scanned.length);
        assert.deepEqual(
          (await Array.fromAsync(table.scanRowBatches(rowOptions))).flat(),
          records,
        );
        assert.equal(await table.countRows({ where }), BigInt(expected.length));
      }
    }
  },
);
