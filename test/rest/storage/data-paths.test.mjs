import assert from 'node:assert/strict';
import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { test } from 'node:test';
import {
  createMetadata,
  parseIcebergJson,
  RestCatalog,
  stringifyIcebergJson,
} from '../../../dist/index.js';
import { encodeRows } from '../../../dist/entrypoints/avro.js';
import { LocalTable } from '../../../dist/entrypoints/table.js';
import { writeDeletionVectorPuffin } from '../../../dist/entrypoints/puffin.js';
import { relativizeMetadataPath } from '../../../dist/metadata/location.js';
import {
  absoluteRoot,
  literalRoot,
  schema,
  tableLocation,
} from '../metadata-paths-fixture.mjs';

test(
  'v4 server plans resolve relative data and delete locations before reading',
  async () => {
    const metadata = {
      ...createMetadata(tableLocation, schema, { formatVersion: 4 }),
      'current-snapshot-id': 1n,
      'last-sequence-number': 1n,
      'next-row-id': 2n,
      snapshots: [
        {
          'snapshot-id': 1n,
          'timestamp-ms': 1,
          'sequence-number': 1n,
          'first-row-id': 0n,
          'added-rows': 2n,
          'root-manifest': 'metadata/root.parquet',
          'root-size-in-bytes': 1n,
          summary: { operation: 'append' },
        },
      ],
    };
    const dataPath = tableLocation + '//data/events.avro';
    const deletePath = tableLocation + '/metadata/events.puffin';
    const data = encodeRows(schema, [{ id: 1 }, { id: 2 }]);
    const {
      bytes,
      blobs: [vector],
    } = writeDeletionVectorPuffin([{ path: dataPath, positions: [0n] }]);
    const artifacts = new Map([
      [dataPath, data],
      [deletePath, bytes],
    ]);
    const catalog = await RestCatalog.connect('http://catalog.invalid', {
      fileIO: () => ({
        async read(path) {
          assert.ok(artifacts.has(path), path);
          return artifacts.get(path);
        },
      }),
      async fetch(url) {
        let body;
        if (url.pathname === '/v1/config') {
          body = {
            endpoints: [
              'POST /v1/{prefix}/namespaces/{namespace}/tables/{table}/plan',
            ],
          };
        } else if (url.pathname.endsWith('/plan')) {
          body = {
            status: 'completed',
            'file-scan-tasks': [
              {
                'data-file': {
                  content: 'data',
                  'file-path': '/data/events.avro',
                  'file-format': 'avro',
                  'file-size-in-bytes': data.byteLength,
                  'record-count': 2,
                  'spec-id': 0,
                  partition: [],
                  'column-files': [],
                },
                'delete-file-references': [0],
              },
            ],
            'delete-files': [
              {
                content: 'position-deletes',
                'file-path': 'metadata/events.puffin',
                'file-format': 'puffin',
                'file-size-in-bytes': bytes.byteLength,
                'record-count': vector.cardinality,
                'spec-id': 0,
                partition: [],
                'referenced-data-file': '/data/events.avro',
                'content-offset': vector.offset,
                'content-size-in-bytes': vector.length,
              },
            ],
          };
        } else {
          body = {
            metadata,
            config: {
              'scan-planning-mode': 'server',
              'scan-planning-v4-column-files': 'true',
            },
          };
        }
        return new Response(stringifyIcebergJson(body));
      },
    });
    const id = { namespace: ['test'], name: 'v4' };
    const {
      tasks: [task],
    } = await catalog.planTableScan(id);
    assert.equal(task.file.path, dataPath);
    assert.equal(task.deletes[0].file.path, deletePath);
    assert.equal(task.deletes[0].file.referencedDataFile, dataPath);
    assert.deepEqual(await Array.fromAsync(catalog.scan(id)), [{ id: 2 }]);
    assert.deepEqual(await Array.fromAsync(catalog.scanAppends(id, {
      fromSnapshotInclusive: 1n,
      serverStart: 'inclusive',
    })), [{ id: 2 }]);
  },
);

for (const format of ['avro', 'orc']) {
  test(`REST scans preserve draft v4 ${format
    } overlays with client and capable server planning`, async (t) => {
    const directory = await mkdtemp(
      join(tmpdir(), 'iceberg-rest-column-files-'),
    );
    t.after(() => rm(directory, { recursive: true, force: true }));
    const fields = {
      ...schema,
      fields: [
        ...schema.fields,
        { id: 2, name: 'value', type: 'int', required: true },
      ],
    };
    const id = { namespace: ['test'], name: 'overlays' };
    let table = await LocalTable.create(directory, fields, {
      formatVersion: 4,
    });
    table = await table.append([{ id: 1, value: 10 }]);
    table = await table.updateWhere(
      { op: 'eq', column: 'id', value: 1 },
      { value: 99 },
      { format, columnFiles: true },
    );
    const [task] = await table.planFiles();
    assert.equal(task.file.columnFiles[0].fileFormat, format.toUpperCase());
    const { location } = table.metadata;
    const relative = (path) => relativizeMetadataPath(location, path);
    let planningRequests = 0;
    let serverOnly = false;
    let capable = false;
    let includeColumnFiles = false;
    const catalog = await RestCatalog.connect('http://catalog.invalid', {
      allowLocalFileIO: true,
      async fetch(url) {
        let body;
        if (url.pathname === '/v1/config') {
          body = {
            endpoints: [
              'POST /v1/{prefix}/namespaces/{namespace}/tables/{table}/plan',
            ],
          };
        } else if (url.pathname.endsWith('/plan')) {
          planningRequests++;
          const file = task.file;
          const columns = file.columnFiles.map((column) => ({
            location: relative(column.location),
            'file-format': column.fileFormat,
            'field-ids': column.fieldIds,
            'file-size-in-bytes': column.fileSize,
          }));
          body = {
            status: 'completed',
            'file-scan-tasks': [
              {
                'data-sequence-number': task.dataSequenceNumber,
                'data-file': {
                  content: 'data',
                  'file-path': relative(file.path),
                  'file-format': file.format,
                  'file-size-in-bytes': file.fileSize,
                  'record-count': file.recordCount,
                  'spec-id': task.specId,
                  partition: [],
                  'first-row-id': file.firstRowId,
                  ...(includeColumnFiles && { 'column-files': columns }),
                  'lower-bounds': { keys: [2], values: ['0a000000'] },
                  'upper-bounds': { keys: [2], values: ['0a000000'] },
                },
              },
            ],
          };
        } else {
          body = {
            metadata: table.metadata,
            'metadata-location': table.metadataLocation,
            config: {
              ...(serverOnly && { 'scan-planning-mode': 'server' }),
              ...(capable && { 'scan-planning-v4-column-files': 'true' }),
            },
          };
        }
        return new Response(stringifyIcebergJson(body));
      },
    });
    const expected = [{ id: 1, value: 99 }];
    const scan = (options) => Array.fromAsync(catalog.scan(id, options));
    assert.deepEqual(await scan(), expected);
    assert.equal(planningRequests, 0);
    const missingColumns = /server scan tasks must specify column-files/;
    await assert.rejects(scan({ planning: 'server' }), missingColumns);
    await assert.rejects(catalog.planTableScan(id), missingColumns);
    serverOnly = true;
    await assert.rejects(scan(), missingColumns);
    includeColumnFiles = true;
    assert.deepEqual(await scan(), expected);
    assert.equal(planningRequests, 4);

    serverOnly = false;
    capable = true;
    assert.deepEqual(
      await scan({ where: { op: 'eq', column: 'value', value: 99 } }),
      expected,
    );
    const [row] = await scan({ lineage: true });
    assert.equal(
      row._last_updated_sequence_number,
      table.metadata['last-sequence-number'],
    );
    assert.equal(planningRequests, 6);
  });
}

test(
  'REST statistics publish qualified URIs for relative paths and absolute filesystem roots',
  async () => {
    let metadata = {
      ...createMetadata(tableLocation, schema, {
        properties: { 'write.metadata.path': 'relative/metadata' },
      }),
      'current-snapshot-id': 1n,
      'last-sequence-number': 1n,
      snapshots: [
        {
          'snapshot-id': 1n,
          'sequence-number': 1n,
          'timestamp-ms': 1,
          'manifest-list': tableLocation + '/old.avro',
        },
      ],
    };
    const writes = [];
    let commits = 0;
    const catalog = await RestCatalog.connect('http://catalog.invalid', {
      fileIO: () => ({
        async read() {
          assert.fail('This statistics write needs no reads');
        },
        async write(path) {
          writes.push(path);
        },
        async delete() {},
      }),
      async fetch(url, request) {
        if (url.pathname === '/v1/config') {
          return new Response('{}');
        }
        if (request.method === 'POST') {
          commits++;
          const { updates } = parseIcebergJson(request.body);
          assert.deepEqual(
            updates.map((update) => update.action),
            ['set-statistics'],
          );
          metadata = { ...metadata, statistics: [updates[0].statistics] };
        }
        return new Response(
          stringifyIcebergJson({
            metadata,
            'metadata-location': tableLocation + '/current.metadata.json',
          }),
        );
      },
    });
    const id = { namespace: ['test'], name: 'metadata_paths' };
    const blob = {
      type: 'test-statistics',
      fields: [1],
      data: Buffer.from('statistics'),
    };
    const relative = await catalog.writeTableStatistics(id, [blob]);
    const relativePath = relative.metadata.statistics[0]['statistics-path'];
    assert.ok(relativePath.startsWith(tableLocation + '/relative/metadata/'));
    metadata = {
      ...metadata,
      properties: { 'write.metadata.path': absoluteRoot },
    };
    const written = await catalog.writeTableStatistics(id, [blob]);
    const path = written.metadata.statistics[0]['statistics-path'];
    assert.ok(path.startsWith(literalRoot + '/'));
    assert.deepEqual(writes, [relativePath, path]);
    assert.equal(commits, 2);
  },
);
