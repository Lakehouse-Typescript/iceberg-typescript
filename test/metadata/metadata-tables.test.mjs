import assert from 'node:assert/strict';
import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { test } from 'node:test';
import {
  EntryStatus,
  readManifestList,
} from '../../dist/entrypoints/manifests.js';
import {
  IcebergTable,
  RestCatalog,
  stringifyIcebergJson,
} from '../../dist/index.js';
import { LocalTable } from '../../dist/entrypoints/table.js';
import { localFileIO } from '../../dist/entrypoints/storage.js';
import { selectSnapshot } from '../../dist/entrypoints/metadata.js';
import {
  fixtureEncryption as encryption,
  fixtureMasterKeyId,
} from '../encryption/encryption-fixture.mjs';

const schema = {
  type: 'struct',
  'schema-id': 0,
  fields: [
    { id: 1, name: 'id', type: 'long', required: true },
    { id: 2, name: 'region', type: 'string', required: false },
  ],
};
const partitionSpec = {
  'spec-id': 0,
  fields: [
    { 'source-id': 2, 'field-id': 1000, name: 'region', transform: 'identity' },
  ],
};
const current = (table) => table.metadata['current-snapshot-id'];
const scan = (table, type, options) =>
  Array.fromAsync(table.scanMetadata(type, options));

async function local(t, options = {}) {
  const directory = await mkdtemp(join(tmpdir(), 'iceberg-metadata-tables-'));
  t.after(() => rm(directory, { recursive: true, force: true }));
  return LocalTable.create(directory, schema, options);
}

test(
  'inspects retained snapshots, direct refs, history after rollback, and metadata log timestamps',
  async (t) => {
    let table = await local(t, { formatVersion: 3 });
    assert.deepEqual(await scan(table, 'snapshots'), []);
    assert.deepEqual(await scan(table, 'refs'), []);
    const created = table.metadataLocation;
    table = await table.append([{ id: 1n, region: 'north' }]);
    const first = current(table);
    table = await table.setRef('review', first, 'tag', { maxRefAgeMs: 4000n });
    table = await table.append([{ id: 2n, region: 'south' }]);
    const second = current(table);
    table = await table.rollback(first);

    const snapshots = await scan(table, 'snapshots');
    assert.deepEqual(
      snapshots.map(({
        snapshot_id: snapshotId, parent_id: parentId, operation,
      }) => [
        snapshotId,
        parentId,
        operation,
      ]),
      [
        [first, null, 'append'],
        [second, first, 'append'],
      ],
    );
    assert.equal(
      snapshots[0].committed_at,
      BigInt(table.metadata.snapshots[0]['timestamp-ms']) * 1000n,
    );
    assert.deepEqual(
      (await scan(table, 'history')).map((row) => [
        row.snapshot_id,
        row.is_current_ancestor,
      ]),
      [
        [first, true],
        [second, false],
        [first, true],
      ],
    );
    assert.deepEqual(
      (await scan(table, 'refs'))
        .sort((a, b) => a.name.localeCompare(b.name))
        .map((row) => [
          row.name,
          row.type,
          row.snapshot_id,
          row.max_reference_age_in_ms,
        ]),
      [
        ['main', 'BRANCH', first, null],
        ['review', 'TAG', first, 4000n],
      ],
    );
    const log = await scan(table, 'metadata_log_entries');
    assert.equal(log[0].file, created);
    assert.equal(log[0].latest_snapshot_id, null);
    assert.equal(log.at(-1).file, table.metadataLocation);
    assert.equal(log.at(-1).latest_snapshot_id, first);
    assert.equal(log.at(-1).latest_sequence_number, 1n);
    await assert.rejects(
      scan(table, 'snapshots', { snapshotId: first }),
      /all retained metadata/,
    );
  },
);

for (const formatVersion of [2, 3]) {
  test(`inspects files, entries, partitions, and delete positions in v${
    formatVersion}`, async (t) => {
    let table = await local(t, { formatVersion, partitionSpec });
    table = await table.append([
      { id: 1n, region: 'north' },
      { id: 2n, region: 'north' },
    ]);
    const first = current(table);
    const [north] = await scan(table, 'data_files');
    assert.equal(north.record_count, 2n);
    assert.equal(north.file_format, 'PARQUET');
    assert.equal(north.value_counts.get(1), 2n);
    table = await table.append([{ id: 3n, region: 'south' }]);
    table = await table.deletePositions([
      { path: north.file_path, position: 1n },
    ]);
    const beforeRemove = current(table);
    const [deletion] = await scan(table, 'delete_files');
    assert.equal(deletion.record_count, 1n);
    const [position] = await scan(table, 'position_deletes');
    assert.equal(position.file_path, north.file_path);
    assert.equal(position.delete_file_path, deletion.file_path);
    assert.equal(position.pos, 1n);
    assert.equal((await scan(table, 'files')).length, 3);
    assert.ok(
      (await scan(table, 'manifests')).some(
        (row) => row.added_delete_files_count === 1,
      ),
    );

    table = await table.removeFiles([north.file_path]);
    const [south] = await scan(table, 'data_files');
    assert.deepEqual(south.partition, { region: 'south' });
    assert.deepEqual(
      (await scan(table, 'data_files', { snapshotId: first })).map(
        (row) => row.file_path,
      ),
      [north.file_path],
    );
    assert.deepEqual(
      (await scan(table, 'partitions')).map((row) => [
        row.partition,
        row.record_count,
        row.file_count,
      ]),
      [[{ region: 'south' }, 1n, 1]],
    );
    assert.deepEqual(
      (await scan(table, 'partitions', { snapshotId: beforeRemove })).map(
        (row) => [row.partition, row.total_record_count],
      ),
      [
        [{ region: 'north' }, formatVersion === 3 ? 1n : null],
        [{ region: 'south' }, 1n],
      ],
    );
    assert.deepEqual(await scan(table, 'delete_files'), []);
    assert.deepEqual(
      (await scan(table, 'all_delete_files')).map((row) => row.file_path),
      [deletion.file_path],
    );
    assert.deepEqual(
      new Set(
        (await scan(table, 'all_data_files')).map((row) => row.file_path),
      ),
      new Set([north.file_path, south.file_path]),
    );
    assert.ok(
      (await scan(table, 'entries')).some(
        (row) =>
          row.status === EntryStatus.Deleted &&
          row.data_file.file_path === north.file_path,
      ),
    );
    assert.ok(
      (await scan(table, 'all_entries')).some(
        (row) =>
          row.status === EntryStatus.Added &&
          row.data_file.file_path === north.file_path,
      ),
    );
    assert.ok(
      (await scan(table, 'all_manifests')).some(
        (row) => row.reference_snapshot_id === first,
      ),
    );
  });
}

test(
  'uses only metadata for file inspection and threads cancellation through storage reads',
  { timeout: 10000 },
  async (t) => {
    let table = await local(t, {
      formatVersion: 3,
      properties: { 'encryption.key-id': fixtureMasterKeyId },
    });
    table = await table.append([{ id: 1n, region: 'north' }], { encryption });
    const list = selectSnapshot(table.metadata)['manifest-list'];
    const entered = Promise.withResolvers();
    let stall = false;
    const opened = await IcebergTable.fromMetadata(table.metadataLocation, {
      async read(path, signal) {
        assert.ok(path.includes('/metadata/'));
        if (stall && path === list) {
          assert.ok(signal);
          return new Promise((_, reject) => {
            signal.addEventListener('abort', () => reject(signal.reason), {
              once: true,
            });
            entered.resolve();
          });
        }
        return localFileIO.read(path, signal);
      },
    });
    assert.equal((await scan(opened, 'files', { encryption })).length, 1);
    stall = true;
    const controller = new AbortController();
    const reason = new Error('stop metadata scan');
    const interrupted = assert.rejects(
      scan(opened, 'files', { encryption, signal: controller.signal }),
      (error) => error === reason,
    );
    await entered.promise;
    controller.abort(reason);
    await interrupted;
  },
);

test(
  'reads metadata manifest bodies concurrently in list order and aborts on close',
  { timeout: 10000 },
  async (t) => {
    let table = await local(t, {
      formatVersion: 2,
      properties: { 'commit.manifest-merge.enabled': 'false' },
    });
    for (let index = 0; index < 6; index++) {
      table = await table.append([{ id: BigInt(index) }], { format: 'avro' });
    }
    const list = selectSnapshot(table.metadata)['manifest-list'];
    const manifests = readManifestList(await localFileIO.read(list));
    const manifestPaths = new Set(manifests.map((manifest) => manifest.path));
    const release = Promise.withResolvers();
    const paths = [];
    const waiting = new Set();
    const opened = await IcebergTable.fromMetadata(table.metadataLocation, {
      async read(path, signal) {
        if (manifestPaths.has(path)) {
          paths.push(path);
          if (paths.length === 4) {
            release.resolve();
          }
          if (path === manifests[0].path) {
            await release.promise;
          } else {
            return new Promise((_, reject) => {
              waiting.add(path);
              signal.addEventListener(
                'abort',
                () => {
                  waiting.delete(path);
                  reject(signal.reason);
                },
                { once: true },
              );
            });
          }
        }
        return localFileIO.read(path, signal);
      },
    });
    const rows = opened.scanMetadata('files');
    const first = await rows.next();
    assert.deepEqual(
      paths,
      manifests.slice(0, 4).map((manifest) => manifest.path),
    );
    assert.equal(
      first.value.file_path,
      (await scan(table, 'files'))[0].file_path,
    );
    assert.equal(waiting.size, 3);
    await rows.return();
    assert.equal(waiting.size, 0);
  },
);

test(
  'decodes readable file and entry metrics by ID across schema changes',
  async (t) => {
    let table = await local(t, { formatVersion: 3 });
    table = await table.append([
      { id: 2n, region: 'south' },
      { id: 1n, region: 'north' },
    ]);
    const origin = current(table);
    table = await table.updateSchema({
      ...schema,
      fields: [
        schema.fields[0],
        { ...schema.fields[1], name: 'old_region' },
        { id: 3, name: 'region', type: 'int', required: false },
      ],
    });
    const [file] = await scan(table, 'files');
    assert.equal(file.readable_metrics.id.lower_bound, 1n);
    assert.equal(file.readable_metrics.id.upper_bound, 2n);
    assert.equal(file.readable_metrics.id.value_count, 2n);
    assert.equal(file.readable_metrics.old_region.lower_bound, 'north');
    assert.equal(file.readable_metrics.old_region.upper_bound, 'south');
    assert.equal(file.readable_metrics.region.lower_bound, null);
    assert.ok(file.lower_bounds.has(2));
    const [entry] = await scan(table, 'entries', { snapshotId: origin });
    assert.equal(entry.readable_metrics.region.lower_bound, 'north');
    assert.equal(entry.readable_metrics.old_region, undefined);
    assert.ok(entry.data_file.lower_bounds.has(2));
  },
);

test(
  'removing a file reuses its original manifest entries without reading bodies twice',
  async (t) => {
    let table = await local(t, {
      formatVersion: 2,
      properties: { 'commit.manifest-merge.enabled': 'false' },
    });
    for (let index = 0; index < 4; index++) {
      table = await table.append([{ id: BigInt(index) }], { format: 'avro' });
    }
    const list = selectSnapshot(table.metadata)['manifest-list'];
    const manifests = readManifestList(await localFileIO.read(list));
    const target = (await table.planFiles())[2].file.path;
    const read = localFileIO.read;
    const count = new Map();
    t.mock.method(localFileIO, 'read', async (path, signal) => {
      if (manifests.some((manifest) => manifest.path === path)) {
        count.set(path, (count.get(path) ?? 0) + 1);
      }
      return read(path, signal);
    });
    const next = await table.removeFiles([target]);
    assert.equal(count.size, 4);
    assert.deepEqual([...count.values()], [1, 1, 1, 1]);
    assert.equal(await next.countRows(), 3n);
    assert.equal(await table.countRows(), 4n);
  },
);

test(
  'REST metadata scans share authorization and snapshot selection with openTable',
  async (t) => {
    let table = await local(t, { formatVersion: 2, partitionSpec });
    table = await table.append([{ id: 1n, region: 'north' }]);
    const tagged = current(table);
    table = await table.setRef('published', tagged, 'tag');
    table = await table.append([{ id: 2n, region: 'south' }]);
    const id = { namespace: ['db'], name: 'events' };
    let restricted = false;
    const catalog = await RestCatalog.connect('http://catalog.invalid', {
      allowLocalFileIO: true,
      async fetch(url, request) {
        if (url.pathname === '/v1/config') {
          return Response.json({});
        }
        assert.equal(request.method, 'GET');
        assert.equal(url.pathname, '/v1/namespaces/db/tables/events');
        return new Response(
          stringifyIcebergJson({
            metadata: table.metadata,
            'metadata-location': table.metadataLocation,
            ...(restricted && {
              'read-restrictions': { 'required-row-filter': false },
            }),
          }),
        );
      },
    });
    const rows = await Array.fromAsync(
      catalog.scanMetadata(id, 'data_files', { ref: 'published' }),
    );
    assert.deepEqual(
      rows.map((row) => row.partition),
      [{ region: 'north' }],
    );
    restricted = true;
    await assert.rejects(
      Array.fromAsync(catalog.scanMetadata(id, 'data_files')),
      /server-defined read restrictions/,
    );
  },
);
