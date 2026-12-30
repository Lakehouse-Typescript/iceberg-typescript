import assert from 'node:assert/strict';
import { test } from 'node:test';
import { fileURLToPath } from 'node:url';
import {
  createMetadata,
  parseIcebergJson,
  RestCatalog,
  stringifyIcebergJson,
} from '../../../dist/index.js';
import { encodeRows } from '../../../dist/entrypoints/avro.js';
import {
  stageSnapshot,
} from '../../../dist/catalog/rest/transaction/stage-snapshot.js';
import {
  absoluteRoot,
  literalRoot,
  qualifiedRoot,
  schema,
  tableLocation,
} from '../metadata-paths-fixture.mjs';

test(
  'REST snapshot artifacts resolve relative paths and preserve fully qualified roots',
  async () => {
    const writes = [];
    const io = {
      async read() {
        assert.fail('No snapshots need to be read');
      },
      async write(path) {
        writes.push(path);
      },
      async delete() {},
    };
    const stage = (root) =>
      stageSnapshot(
        io,
        createMetadata(tableLocation, schema, {
          properties: { 'write.metadata.path': root },
        }),
        undefined,
        { groups: [], removed: [], summary: { operation: 'append' } },
      );
    for (const [root, prefix] of [
      ['relative/metadata', tableLocation + '/relative/metadata'],
      [absoluteRoot, literalRoot],
      [qualifiedRoot, qualifiedRoot],
      ['file:/literal%20directory', 'file:/literal%20directory'],
      ['s3://bucket/metadata%20directory', 's3://bucket/metadata%20directory'],
    ]) {
      const { snapshot } = await stage(root);
      assert.ok(snapshot['manifest-list'].startsWith(prefix + '/'));
      assert.equal(writes.at(-1), snapshot['manifest-list']);
    }
  },
);

test(
  'a v4 REST append publishes a relative root manifest and scans the result',
  async () => {
    let metadata = createMetadata(tableLocation, schema, { formatVersion: 4 });
    const artifacts = new Map();
    const catalog = await RestCatalog.connect('http://catalog.invalid', {
      fileIO: () => ({
        async read(path) {
          assert.ok(artifacts.has(path), path);
          return artifacts.get(path);
        },
        async write(path, bytes) {
          artifacts.set(path, bytes);
        },
        async delete(path) {
          artifacts.delete(path);
        },
      }),
      async fetch(url, request) {
        if (url.pathname === '/v1/config') {
          return new Response('{}');
        }
        if (request.method === 'POST') {
          const { updates } = parseIcebergJson(request.body);
          assert.deepEqual(
            updates.map((update) => update.action),
            ['add-snapshot', 'set-snapshot-ref'],
          );
          const snapshot = updates[0].snapshot;
          assert.match(
            snapshot['root-manifest'],
            /^metadata\/snap-.*\.parquet$/,
          );
          assert.equal(snapshot['manifest-list'], undefined);
          assert.ok(
            artifacts.has(tableLocation + '/' + snapshot['root-manifest']),
          );
          const id = snapshot['snapshot-id'];
          metadata = {
            ...metadata,
            snapshots: [...metadata.snapshots, snapshot],
            'current-snapshot-id': id,
            'last-sequence-number': snapshot['sequence-number'],
            'next-row-id':
              BigInt(snapshot['first-row-id']) + BigInt(snapshot['added-rows']),
            refs: { main: { type: 'branch', 'snapshot-id': id } },
          };
        }
        return new Response(
          stringifyIcebergJson({
            metadata,
            'metadata-location': tableLocation + '/v2.metadata.json',
          }),
        );
      },
    });
    const id = { namespace: ['test'], name: 'v4' };
    const committed = await catalog.append(id, [{ id: 42 }]);
    assert.match(
      committed.metadata.snapshots[0]['root-manifest'],
      /^memory:\/\/catalog\/table\/metadata\/snap-/,
    );
    const table = await catalog.openTable(id);
    assert.deepEqual(await Array.fromAsync(table.scan()), [{ id: 42 }]);
    const loaded = await catalog.loadTable(id);
    const snapshots = await Array.fromAsync(loaded.scanMetadata('snapshots'));
    assert.deepEqual(
      snapshots.map((snapshot) => snapshot.snapshot_id),
      loaded.metadata.snapshots.map((snapshot) => snapshot['snapshot-id']),
    );
    const files = await Array.fromAsync(loaded.scanMetadata('files'));
    assert.equal(files.length, 1);
    assert.equal(files[0].record_count, 1n);
    const controller = new AbortController();
    controller.abort();
    await assert.rejects(
      Array.fromAsync(loaded.scanMetadata('files', {
        signal: controller.signal,
      })),
      { name: 'AbortError' },
    );
  },
);

test(
  'REST uses the configured catalog location for v4 metadata without a base URI',
  async () => {
    const id = { namespace: ['test'], name: 'v4' };
    const metadataLocation = 'memory://registry/table/v1.metadata.json';
    const metadata = createMetadata(tableLocation, schema, {
      formatVersion: 4,
    });
    let supplyLocation = false;
    let catalogLocation;
    let resolutions = 0;
    const catalog = await RestCatalog.connect('http://catalog.invalid', {
      resolveTableLocation(identifier, context) {
        resolutions++;
        assert.deepEqual(identifier, id);
        assert.equal(context.metadataLocation, metadataLocation);
        return new URL(context.config.base);
      },
      async fetch(url, request) {
        if (url.pathname === '/v1/config') {
          return new Response('{}');
        }
        if (new Headers(request.headers).has('if-none-match')) {
          return new Response(null, { status: 304 });
        }
        const body = {
          metadata: {
            ...metadata,
            location: supplyLocation ? tableLocation : undefined,
          },
          'table-location': catalogLocation,
          'metadata-location': metadataLocation,
          config: { base: tableLocation },
        };
        return new Response(stringifyIcebergJson(body), {
          headers: { etag: '"v1"' },
        });
      },
    });
    const initial = await catalog.loadTableMetadata(id);
    assert.equal(initial.metadata.location, tableLocation);
    assert.equal(initial.metadataLocation, metadataLocation);
    assert.equal(resolutions, 1);
    assert.equal(
      await catalog.loadTableMetadataIfChanged(id, initial.etag),
      undefined,
    );
    assert.equal(
      (await catalog.openTable(id)).metadata.location,
      tableLocation,
    );
    assert.equal(resolutions, 2);
    catalogLocation = 'memory://catalog/other-base';
    assert.equal(
      (await catalog.loadTableMetadata(id)).metadata.location,
      catalogLocation,
    );
    assert.equal(resolutions, 2);
    supplyLocation = true;
    assert.equal(
      (await catalog.loadTableMetadata(id)).metadata.location,
      tableLocation,
    );
    assert.equal(resolutions, 2);
  },
);

test(
  'REST plans for retained pre-v4 snapshots preserve absolute filesystem paths',
  async () => {
    const metadata = {
      ...createMetadata(qualifiedRoot, schema, { formatVersion: 4 }),
      'current-snapshot-id': 1n,
      'last-sequence-number': 1n,
      snapshots: [
        {
          'snapshot-id': 1n,
          'timestamp-ms': 1,
          'sequence-number': 1n,
          'manifest-list': qualifiedRoot + '/metadata/legacy.avro',
          summary: { operation: 'append' },
        },
      ],
    };
    const original = fileURLToPath(qualifiedRoot + '/data/old.avro');
    const bytes = encodeRows(schema, [{ id: 7 }]);
    const catalog = await RestCatalog.connect('http://catalog.invalid', {
      fileIO: () => ({
        async read(path) {
          assert.equal(path, original);
          return bytes;
        },
      }),
      async fetch(url) {
        if (url.pathname === '/v1/config') {
          return new Response('{}');
        }
        const body = url.pathname.endsWith('/plan')
          ? {
              status: 'completed',
              'file-scan-tasks': [
                {
                  'data-file': {
                    content: 'data',
                    'file-path': original,
                    'file-format': 'AVRO',
                    'file-size-in-bytes': bytes.byteLength,
                    'record-count': 1,
                    'spec-id': 0,
                    partition: [],
                  },
                },
              ],
            }
          : { metadata, config: { 'scan-planning-mode': 'server' } };
        return new Response(stringifyIcebergJson(body));
      },
    });
    const id = { namespace: ['test'], name: 'upgraded' };
    assert.equal(
      (await catalog.planTableScan(id)).tasks[0].file.path,
      original,
    );
    assert.deepEqual(await Array.fromAsync(catalog.scan(id)), [{ id: 7 }]);
  },
);
