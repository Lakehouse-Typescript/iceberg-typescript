import assert from 'node:assert/strict';
import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { test } from 'node:test';
import { countRows } from '../../../dist/entrypoints/scan.js';
import {
  IcebergTable,
  RestCatalog,
  stringifyIcebergJson,
} from '../../../dist/index.js';
import { LocalTable } from '../../../dist/entrypoints/table.js';
import { writeDeletionVectorPuffin } from '../../../dist/entrypoints/puffin.js';
import {
  fixtureEncryption,
  fixtureMasterKeyId,
} from '../../encryption/encryption-fixture.mjs';
import { forbidDataReads, rows, schema } from '../count-rows-fixture.mjs';

test(
  'counts live Parquet rows across v1–v3 and historical snapshots without opening data files',
  async (t) => {
    const dir = await mkdtemp(join(tmpdir(), 'iceberg-count-rows-'));
    t.after(() => rm(dir, { recursive: true, force: true }));
    for (const formatVersion of [1, 2, 3]) {
      const encryption = formatVersion === 3 ? fixtureEncryption : undefined;
      let table = await LocalTable.create(
        join(dir, String(formatVersion)),
        schema,
        {
          formatVersion,
          ...(encryption && {
            properties: { 'encryption.key-id': fixtureMasterKeyId },
          }),
        },
      );
      assert.equal(await table.countRows(), 0n);
      table = await table.append(rows, { encryption });
      const snapshotId = table.metadata['current-snapshot-id'];
      const [{ file }] = await table.planFiles({ encryption });
      if (formatVersion > 1) {
        table = await table.deletePositions(
          [
            { path: file.path, position: 0n },
            { path: file.path, position: 1n },
          ],
          { encryption },
        );
        table = await table.deletePositions(
          [
            { path: file.path, position: 1n },
            { path: file.path, position: 3n },
          ],
          { encryption },
        );
        const [task] = await table.planFiles({ encryption });
        assert.equal(task.deletes.length, formatVersion === 2 ? 2 : 1);
      }
      const io = forbidDataReads([file.path]);
      const guarded = await IcebergTable.fromMetadata(
        table.metadataLocation,
        io,
      );
      assert.equal(await guarded.countRows({ encryption, snapshotId }), 4n);
      const expected = formatVersion === 1 ? 4n : 1n;
      assert.equal(
        await countRows(io, guarded.metadata, {
          encryption,
          fileConcurrency: 3,
        }),
        expected,
      );
      if (formatVersion === 3) {
        assert.equal(
          await table.countRows({
            encryption,
            lineage: true,
            filter: (row) => row._row_id === 2n,
          }),
          1n,
        );
      }
    }
  },
);

test(
  'counts with equality and position deletes, nullable predicates, callbacks, and cancellation',
  async (t) => {
    const dir = await mkdtemp(join(tmpdir(), 'iceberg-count-filtered-'));
    t.after(() => rm(dir, { recursive: true, force: true }));
    let table = await LocalTable.create(dir, schema, { formatVersion: 2 });
    table = await table.append(rows, { maxRowsPerFile: 2 });
    const first = (await table.planFiles()).find(
      ({ file }) => file.lowerBounds.get(1).readBigInt64LE() === 1n,
    );
    table = await table.deletePositions([
      { path: first.file.path, position: 0n },
    ]);
    table = await table.deleteEqual(['label'], [{ label: 'a' }]);
    const options = { fileConcurrency: 3, rowGroupConcurrency: 2 };
    assert.deepEqual(
      (await Array.fromAsync(table.scan(options))).map((row) => row.id).sort(),
      [2n, 3n],
    );
    assert.equal(await table.countRows(options), 2n);
    const where = {
      op: 'not',
      predicate: { op: 'eq', column: 'label', value: 'a' },
    };
    assert.equal(await table.countRows({ ...options, where }), 2n);
    assert.equal(
      await table.countRows({
        ...options,
        filter: (row) => row.label === null && row.id === 2n,
      }),
      1n,
    );
    const abort = new AbortController();
    await assert.rejects(
      table.countRows({
        ...options,
        signal: abort.signal,
        filter() {
          abort.abort();
          return true;
        },
      }),
      { name: 'AbortError' },
    );
  },
);

test(
  'counts filtered Parquet batches and Avro rows together through a partial batch',
  async (t) => {
    const dir = await mkdtemp(join(tmpdir(), 'iceberg-count-mixed-batches-'));
    t.after(() => rm(dir, { recursive: true, force: true }));
    const input = Array.from({ length: 10007 }, (_, i) => ({
      id: BigInt(i),
      label: i % 3 ? 'keep' : 'other',
    }));
    let table = await (
      await LocalTable.create(dir, schema, { formatVersion: 3 })
    ).append(input, { maxRowsPerFile: 5000 });
    const [{ file }] = await table.planFiles({
      where: { op: 'eq', column: 'id', value: 0n },
    });
    table = await table.append(
      [
        { id: 10007n, label: 'keep' },
        { id: 10008n, label: null },
      ],
      { format: 'avro' },
    );
    const snapshotId = table.metadata['current-snapshot-id'];
    table = await table.deletePositions(
      [1n, 4n].map((position) => ({ path: file.path, position })),
    );
    table = await table.deleteEqual(['id'], [{ id: 4n }, { id: 10000n }]);
    const options = {
      where: { op: 'eq', column: 'label', value: 'keep' },
      fileConcurrency: 3,
      rowGroupConcurrency: 2,
    };
    const before =
      BigInt(input.filter((row) => row.label === 'keep').length) + 1n;
    assert.ok(before > 4096n && before % 4096n !== 0n);
    assert.equal(await table.countRows({ ...options, snapshotId }), before);
    assert.equal(await table.countRows(options), before - 3n);
    assert.equal(
      await table.countRows({
        ...options,
        where: { op: 'is-null', column: 'label' },
      }),
      1n,
    );
  },
);

test(
  'validates vector positions and checksums in exact counts',
  async (t) => {
    const dir = await mkdtemp(join(tmpdir(), 'iceberg-count-vector-bounds-'));
    t.after(() => rm(dir, { recursive: true, force: true }));
    const table = await (
      await LocalTable.create(dir, schema, { formatVersion: 3 })
    ).append(rows);
    const [{ file, specId }] = await table.planFiles();
    const path = new URL('count-vector.puffin', table.metadataLocation).href;
    let encoded;
    const catalog = await RestCatalog.connect('http://catalog.invalid', {
      async fetch(url) {
        let body;
        if (url.pathname === '/v1/config') {
          body = {
            endpoints: [
              'POST /v1/{prefix}/namespaces/{namespace}/tables/{table}/plan',
            ],
          };
        } else if (url.pathname.endsWith('/plan')) {
          const [blob] = encoded.blobs;
          body = {
            status: 'completed',
            'delete-files': [
              {
                'file-path': path,
                'file-format': 'puffin',
                'record-count': blob.cardinality,
                'file-size-in-bytes': BigInt(encoded.bytes.byteLength),
                'spec-id': specId,
                partition: [],
                content: 'position-deletes',
                'referenced-data-file': file.path,
                'content-offset': blob.offset,
                'content-size-in-bytes': blob.length,
              },
            ],
            'file-scan-tasks': [
              {
                'data-file': {
                  'file-path': file.path,
                  'file-format': 'parquet',
                  'record-count': file.recordCount,
                  'file-size-in-bytes': file.fileSize,
                  'spec-id': specId,
                  partition: [],
                  content: 'data',
                },
                'delete-file-references': [0],
              },
            ],
          };
        } else {
          body = {
            metadata: table.metadata,
            'metadata-location': table.metadataLocation,
          };
        }
        return new Response(stringifyIcebergJson(body));
      },
      fileIO: () => ({
        async read(location) {
          assert.equal(location, path);
          return encoded.bytes;
        },
      }),
    });
    const id = { namespace: ['ns'], name: 'count' };
    for (const [positions, expected] of [
      [[0n, 3n], 2n],
      [[0n, 1n, 2n, 3n], 0n],
    ]) {
      encoded = writeDeletionVectorPuffin([{ path: file.path, positions }]);
      assert.equal(
        await catalog.countRows(id, { fileConcurrency: 2 }),
        expected,
      );
    }
    const validVector = encoded;
    for (const positions of [[4n], [0n, 3n, 4n, (1n << 63n) - 1n]]) {
      encoded = writeDeletionVectorPuffin([{ path: file.path, positions }]);
      await assert.rejects(catalog.countRows(id), /position out of range: 4/);
    }
    encoded = validVector;
    const [blob] = encoded.blobs;
    encoded.bytes[Number(blob.offset + blob.length - 1n)] ^= 1;
    await assert.rejects(
      catalog.countRows(id),
      /Invalid deletion vector checksum/,
    );
  },
);

test(
  'keeps two-valued compound filters exact in Parquet scans and counts',
  async (t) => {
    const dir = await mkdtemp(join(tmpdir(), 'iceberg-compound-filter-'));
    t.after(() => rm(dir, { recursive: true, force: true }));
    const definition = {
      ...schema,
      fields: [
        schema.fields[0],
        { id: 2, name: 'left', type: 'int', required: false },
        { id: 3, name: 'right', type: 'long', required: false },
      ],
    };
    const large = 9_007_199_254_740_993n;
    const input = [-1, 0, null].flatMap((left, group) =>
      [large, large + 1n, null].map((right, index) => ({
        id: BigInt(group * 3 + index),
        left,
        right,
      })),
    );
    const table = await (
      await LocalTable.create(dir, definition, {
        formatVersion: 3,
        properties: {
          'write.parquet.page-row-limit': '2',
        },
      })
    ).append(input);
    const terms = [
      { op: 'eq', column: 'left', value: 0 },
      { op: 'gt', column: 'right', value: large },
    ];
    const and = { op: 'and', predicates: terms };
    const or = { op: 'or', predicates: terms };
    for (const [where, expected] of [
      [and, [4n]],
      [{ op: 'not', predicate: and }, [0n, 1n, 2n, 3n, 5n, 6n, 7n, 8n]],
      [or, [1n, 3n, 4n, 5n, 7n]],
      [{ op: 'not', predicate: or }, [0n, 2n, 6n, 8n]],
      [{ op: 'in', column: ['right'], values: [large + 1n] }, [1n, 4n, 7n]],
      [
        {
          op: 'not',
          predicate: { op: 'in', column: 'right', values: [large + 1n] },
        },
        [0n, 2n, 3n, 5n, 6n, 8n],
      ],
      [
        {
          op: 'and',
          predicates: [
            { op: 'gte', column: 'right', value: large },
            { op: 'lt', column: 'right', value: large + 1n },
          ],
        },
        [0n, 3n, 6n],
      ],
      [{ op: 'and', predicates: [] }, input.map(({ id }) => id)],
      [{ op: 'or', predicates: [] }, []],
    ]) {
      const options = { where, columns: ['id'] };
      assert.deepEqual(
        (await Array.fromAsync(table.scan(options))).map(({ id }) => id),
        expected,
      );
      const batches = await Array.fromAsync(
        table.scanColumns({ ...options, batchSize: 2 }),
      );
      assert.deepEqual(
        batches.flatMap(({ columns }) => columns.id),
        expected,
      );
      assert.equal(await table.countRows({ where }), BigInt(expected.length));
    }
  },
);
