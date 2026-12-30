import assert from 'node:assert/strict';
import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { test } from 'node:test';
import {
  IcebergTable,
  RestCatalog,
  stringifyIcebergJson,
} from '../../../dist/index.js';
import { LocalTable } from '../../../dist/entrypoints/table.js';
import { localFileIO } from '../../../dist/entrypoints/storage.js';
import { forbidDataReads, rows, schema } from '../count-rows-fixture.mjs';

test(
  'counts REST tasks with residuals and keeps large manifest counts exact',
  async (t) => {
    const dir = await mkdtemp(join(tmpdir(), 'iceberg-count-rest-'));
    t.after(() => rm(dir, { recursive: true, force: true }));
    const empty = await LocalTable.create(dir, schema);
    const table = await empty.append(rows, { maxRowsPerFile: 2 });
    const files = (await table.planFiles()).sort((a, b) =>
      Number(
        a.file.lowerBounds.get(1).readBigInt64LE() -
          b.file.lowerBounds.get(1).readBigInt64LE(),
      ),
    );
    const huge = 9007199254740993n;
    const tasks = files.map(({ file, specId }, index) => ({
      'data-file': {
        'file-path': file.path,
        'file-format': 'parquet',
        'record-count': index === 0 ? huge : file.recordCount,
        'file-size-in-bytes': file.fileSize,
        'spec-id': specId,
        partition: [],
        content: 'data',
        ...(index === 0 && {
          'value-counts': { keys: [1], values: [huge] },
          'null-value-counts': { keys: [1], values: [0n] },
          'lower-bounds': {
            keys: [1],
            values: [file.lowerBounds.get(1).toString('hex')],
          },
          'upper-bounds': {
            keys: [1],
            values: [file.upperBounds.get(1).toString('hex')],
          },
        }),
      },
      ...(index === 1 && {
        'residual-filter': { type: 'eq', term: 'id', value: 4n },
      }),
    }));
    const catalog = await RestCatalog.connect('http://catalog.invalid', {
      fetch(url) {
        let body;
        if (url.pathname === '/v1/config') {
          body = {
            endpoints: [
              'POST /v1/{prefix}/namespaces/{namespace}/tables/{table}/plan',
            ],
          };
        } else if (url.pathname.endsWith('/plan')) {
          body = { status: 'completed', 'file-scan-tasks': tasks };
        } else {
          body = {
            metadata: table.metadata,
            'metadata-location': table.metadataLocation,
          };
        }
        return Promise.resolve(new Response(stringifyIcebergJson(body)));
      },
      fileIO: () => forbidDataReads([files[0].file.path]),
    });
    assert.equal(
      await catalog.countRows(
        { namespace: ['ns'], name: 'count' },
        { fileConcurrency: 2 },
      ),
      huge + 1n,
    );
    assert.equal(
      await catalog.countRows(
        { namespace: ['ns'], name: 'count' },
        {
          where: { op: 'gte', column: 'id', value: 1n },
          fileConcurrency: 2,
        },
      ),
      huge + 1n,
    );
  },
);

test(
  'counts filtered v2 and v3 Parquet partitions with nested identity values and positional deletes',
  async (t) => {
    const dir = await mkdtemp(join(tmpdir(), 'iceberg-count-identity-'));
    t.after(() => rm(dir, { recursive: true, force: true }));
    const nestedSchema = {
      ...schema,
      fields: [
        ...schema.fields,
        {
          id: 3,
          name: 'meta',
          required: false,
          type: {
            type: 'struct',
            fields: [{ id: 4, name: 'state', type: 'string', required: false }],
          },
        },
      ],
    };
    const partitionSpec = {
      'spec-id': 0,
      fields: [
        {
          'source-id': 2,
          'field-id': 1000,
          name: 'label_partition',
          transform: 'identity',
        },
        {
          'source-id': 4,
          'field-id': 1001,
          name: 'state_partition',
          transform: 'identity',
        },
      ],
    };
    const where = {
      op: 'and',
      predicates: [
        { op: 'starts-with', column: 'label', value: 'alpha' },
        {
          op: 'not',
          predicate: { op: 'eq', column: ['meta', 'state'], value: 'blocked' },
        },
      ],
    };
    for (const formatVersion of [2, 3]) {
      let table = await LocalTable.create(
        join(dir, String(formatVersion)),
        nestedSchema,
        { formatVersion, partitionSpec },
      );
      table = await table.append([
        { id: 1n, label: 'alpha', meta: { state: 'open' } },
        { id: 2n, label: 'alpha', meta: { state: 'open' } },
        { id: 3n, label: 'alpha', meta: { state: 'blocked' } },
        { id: 4n, label: 'alpha', meta: null },
        { id: 5n, label: 'alpha', meta: { state: null } },
        { id: 6n, label: null, meta: { state: 'open' } },
        { id: 7n, label: 'other', meta: { state: 'open' } },
      ]);
      const files = (await table.planFiles()).map((task) => task.file);
      const { path } = files.find(
        ({ partition }) =>
          partition.label_partition === 'alpha' &&
          partition.state_partition === 'open',
      );
      table = await table.deletePositions([{ path, position: 0n }]);
      const opened = await IcebergTable.fromMetadata(
        table.metadataLocation,
        forbidDataReads(files.map((file) => file.path)),
      );
      assert.equal(await opened.countRows({ where, fileConcurrency: 3 }), 3n);
      assert.deepEqual(
        (await Array.fromAsync(
          table.scan({ where, columns: ['id'] }),
          (row) => row.id,
        )).toSorted(),
        [2n, 4n, 5n],
      );
      const isNull = { op: 'is-null', column: ['meta', 'state'] };
      assert.equal(await opened.countRows({ where: isNull }), 2n);
      assert.equal(
        await opened.countRows({ where: { op: 'not', predicate: isNull } }),
        4n,
      );
    }
  },
);

test(
  'counts identity partitions and scans files written after a partition-spec change',
  async (t) => {
    const dir = await mkdtemp(join(tmpdir(), 'iceberg-count-spec-change-'));
    t.after(() => rm(dir, { recursive: true, force: true }));
    const partitionSpec = {
      'spec-id': 0,
      fields: [
        {
          'source-id': 2,
          'field-id': 1000,
          name: 'label_partition',
          transform: 'identity',
        },
      ],
    };
    let table = await LocalTable.create(dir, schema, {
      formatVersion: 3,
      partitionSpec,
    });
    table = await table.append(rows);
    const identity = await table.planFiles();
    table = await table.updatePartitionSpec([]);
    table = await table.append([
      { id: 5n, label: 'a' },
      { id: 6n, label: 'b' },
    ]);
    const [mixed] = (await table.planFiles()).filter(
      (task) => task.specId !== identity[0].specId,
    );
    const reads = new Set();
    const guarded = forbidDataReads(identity.map((task) => task.file.path));
    const opened = await IcebergTable.fromMetadata(table.metadataLocation, {
      ...guarded,
      readRange(path, ...args) {
        reads.add(path);
        return guarded.readRange(path, ...args);
      },
    });
    const where = {
      op: 'not',
      predicate: { op: 'eq', column: 'label', value: 'b' },
    };
    assert.equal(await opened.countRows({ where }), 4n);
    assert.deepEqual(reads, new Set([mixed.file.path]));
  },
);

test(
  'counts server-planned identity partitions with residuals and preserves REST row restrictions',
  async (t) => {
    const dir = await mkdtemp(join(tmpdir(), 'iceberg-count-rest-identity-'));
    t.after(() => rm(dir, { recursive: true, force: true }));
    const partitionSpec = {
      'spec-id': 0,
      fields: [
        {
          'source-id': 2,
          'field-id': 1000,
          name: 'label_partition',
          transform: 'identity',
        },
      ],
    };
    const table = await (
      await LocalTable.create(dir, schema, { formatVersion: 3, partitionSpec })
    ).append(rows);
    const files = await table.planFiles();
    const tasks = files.map(({ file, specId }) => ({
      'data-file': {
        'file-path': file.path,
        'file-format': 'parquet',
        'record-count': file.recordCount,
        'file-size-in-bytes': file.fileSize,
        'spec-id': specId,
        partition:
          file.partition.label_partition === null
            ? {}
            : [file.partition.label_partition],
        content: 'data',
      },
      'residual-filter':
        file.partition.label_partition === 'a'
          ? { type: 'eq', term: 'label', value: 'a' }
          : { type: 'gt', term: 'id', value: 0n },
    }));
    let restrictions;
    const id = { namespace: ['ns'], name: 'count' };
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
          body = { status: 'completed', 'file-scan-tasks': tasks };
        } else {
          body = {
            metadata: table.metadata,
            'metadata-location': table.metadataLocation,
            'read-restrictions': restrictions,
          };
        }
        return new Response(stringifyIcebergJson(body));
      },
      fileIO: () =>
        restrictions
          ? localFileIO
          : forbidDataReads(files.map((task) => task.file.path)),
    });
    const where = { op: 'starts-with', column: 'label', value: 'a' };
    assert.equal(await catalog.countRows(id, { where }), 2n);
    restrictions = {
      'required-row-filter': {
        type: 'eq',
        left: { type: 'reference', id: 1 },
        right: { type: 'literal', value: 1n },
      },
    };
    assert.equal(await catalog.countRows(id, { where }), 1n);
  },
);
