import assert from 'node:assert/strict';
import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { test } from 'node:test';
import { LocalTable } from '../../dist/entrypoints/table.js';
import {
  RestCatalog,
  parseIcebergJson,
  stringifyIcebergJson,
} from '../../dist/index.js';
import { localFileIO } from '../../dist/entrypoints/storage.js';
import { readManifestList } from '../../dist/entrypoints/manifests.js';

const schema = {
  type: 'struct',
  'schema-id': 0,
  fields: [{ id: 1, name: 'id', type: 'long', required: true }],
};
const identifier = { namespace: ['sales'], name: 'lineage' };
const tablePath = '/v1/namespaces/sales/tables/lineage';
const response = (body) => new Response(stringifyIcebergJson(body));
const byId = (left, right) => {
  if (left.id === right.id) {
    return 0;
  }
  if (left.id < right.id) {
    return -1;
  }
  return 1;
};

function wireFile({ file, specId }, content) {
  return {
    'file-path': file.path,
    'file-format': file.format,
    'record-count': file.recordCount,
    'file-size-in-bytes': file.fileSize,
    'spec-id': specId,
    partition: [],
    content,
    'first-row-id': file.firstRowId,
    'referenced-data-file': file.referencedDataFile,
    'content-offset': file.contentOffset,
    'content-size-in-bytes': file.contentSize,
  };
}

for (const inline of [0, 10]) {
  test(`recovers v4 timestamps from root manifests with inline limit ${inline}`,
    async (t) => {
      const dir = await mkdtemp(join(tmpdir(), 'iceberg-rest-v4-lineage-'));
      t.after(() => rm(dir, { recursive: true, force: true }));
      let table = await LocalTable.create(dir, schema, {
        formatVersion: 4,
        properties: { 'commit.v4.root-inline-max-files': String(inline) },
      });
      table = await table.append([{ id: 1n }]);
      table = await table.append([{ id: 2n }]);
      const tasks = await table.planFiles();
      const reads = [];
      let serverOnly = false;
      const catalog = await RestCatalog.connect('http://catalog.invalid', {
        fileIO: () => ({
          read(path, signal) {
            reads.push(path);
            return localFileIO.read(path, signal);
          },
        }),
        async fetch(url) {
          if (url.pathname === '/v1/config') {
            return response({ endpoints: [
              'POST /v1/{prefix}/namespaces/{namespace}/tables/{table}/plan',
            ] });
          }
          if (url.pathname === tablePath) {
            return response({
              metadata: table.metadata,
              'metadata-location': table.metadataLocation,
              config: serverOnly ? { 'scan-planning-mode': 'server' } : {},
            });
          }
          assert.equal(url.pathname, tablePath + '/plan');
          return response({
            status: 'completed',
            'file-scan-tasks': tasks.map((task) => ({
              'data-file': {
                ...wireFile(task, 'data'),
                'data-sequence-number': task.dataSequenceNumber,
                'column-files': [],
              },
            })),
          });
        },
      });
      const expected = (await Array.fromAsync(table.scan({ lineage: true })))
        .sort(byId);
      const scan = () => Array.fromAsync(catalog.scan(identifier, {
        planning: 'server', lineage: true,
      }));
      assert.deepEqual((await scan()).sort(byId), expected);
      assert.ok(reads.some((path) => path.includes('/metadata/')));
      serverOnly = true;
      await assert.rejects(scan(), /omitted the snapshot timestamp/);
    });
}

test('server plans use a vector in place of a shared legacy delete', async (t) => {
  const dir = await mkdtemp(join(tmpdir(), 'iceberg-rest-shared-delete-'));
  t.after(() => rm(dir, { recursive: true, force: true }));
  let table = await LocalTable.create(dir, schema, { formatVersion: 2 });
  table = await table.append([{ id: 1n }, { id: 2n }, { id: 3n }]);
  const [first] = await table.planFiles();
  table = await table.append([{ id: 4n }, { id: 5n }]);
  const [second] = (await table.planFiles()).filter(({ file }) =>
    file.path !== first.file.path);
  const path = first.file.path;
  table = await table.deletePositions([
    { path, position: 0n }, { path: second.file.path, position: 0n },
  ]);
  table = await table.upgrade(3);
  table = await table.deletePositions([{ path, position: 1n }]);
  const tasks = await table.planFiles();
  const migrated = tasks.find(({ file }) => file.path === path);
  const [legacy] = tasks.find(({ file }) => file.path === second.file.path)
    .deletes;
  const [vector] = migrated.deletes;
  assert.equal(legacy.file.recordCount, 2n);
  const catalog = await RestCatalog.connect('http://catalog.invalid', {
    fileIO: () => ({
      read(location) {
        assert.notEqual(location, legacy.file.path);
        return localFileIO.read(location);
      },
    }),
    async fetch(url) {
      if (url.pathname === '/v1/config') {
        return response({
          endpoints: [
            'POST /v1/{prefix}/namespaces/{namespace}/tables/{table}/plan',
          ],
        });
      }
      if (url.pathname === tablePath) {
        return response({ metadata: table.metadata,
          'metadata-location': table.metadataLocation });
      }
      assert.equal(url.pathname, tablePath + '/plan');
      return response({
        status: 'completed',
        'delete-files': [legacy, vector].map((task) =>
          wireFile(task, 'position-deletes')),
        'file-scan-tasks': [{
          'data-file': wireFile(migrated, 'data'),
          'delete-file-references': [0, 1],
        }],
      });
    },
  });
  const original = await Array.fromAsync(table.scan());
  assert.deepEqual(original.sort(byId), [{ id: 3n }, { id: 5n }]);
  const selected = catalog.scan(identifier, { planning: 'server' });
  assert.deepEqual(await Array.fromAsync(selected), [{ id: 3n }]);
});

async function verifyPlannedLineage(t, format) {
  const dir = await mkdtemp(join(tmpdir(), 'iceberg-rest-lineage-'));
  t.after(() => rm(dir, { recursive: true, force: true }));
  let table = await LocalTable.create(dir, schema, { formatVersion: 3 });
  table = await table.append([{ id: 10n }, { id: 11n }], { format });
  const first = table.metadata['current-snapshot-id'];
  const [base] = await table.planFiles();
  table = await table.append([{ id: 20n }], { format });
  table = await table.deletePositions([{ path: base.file.path, position: 0n }]);
  const head = table.metadata['current-snapshot-id'];
  const snapshots = new Map(
    table.metadata.snapshots.map((snapshot) => [
      snapshot['snapshot-id'],
      snapshot,
    ]),
  );
  const tasks = new Map([
    [first, [base]],
    [head, await table.planFiles()],
  ]);
  const headManifestList = snapshots.get(head)['manifest-list'];
  const headManifests = readManifestList(
    await localFileIO.read(headManifestList),
  );
  const deleteManifest = headManifests.find(
    (manifest) => manifest.content === 1,
  );
  assert.ok(deleteManifest);

  const reads = [];
  const credentials = [{ prefix: 'file:', config: { token: 'plan-token' } }];
  let config = {};
  let restrictions;
  let alter = (file) => file;
  let alterTask = (task) => task;
  let denyMetadata = false;
  let waitingForManifest;
  const catalog = await RestCatalog.connect('http://catalog.invalid', {
    async fileIO(table, context) {
      assert.deepEqual(table.storageCredentials, credentials);
      assert.deepEqual(await context.loadCredentials(), credentials);
      return {
        async read(path, signal) {
          reads.push(path);
          if (denyMetadata && path.includes('/metadata/')) {
            throw new Error('Manifest access denied');
          }
          if (waitingForManifest && path === headManifestList) {
            assert.ok(signal);
            return new Promise((_, reject) => {
              signal.addEventListener('abort', () => reject(signal.reason), {
                once: true,
              });
              waitingForManifest.resolve();
            });
          }
          return localFileIO.read(path, signal);
        },
      };
    },
    async fetch(url, request) {
      if (url.pathname === '/v1/config') {
        return response({
          endpoints: [
            'POST /v1/{prefix}/namespaces/{namespace}/tables/{table}/plan',
          ],
        });
      }
      if (url.pathname === tablePath) {
        return response({
          metadata: table.metadata,
          'metadata-location': table.metadataLocation,
          config,
          'read-restrictions': restrictions,
        });
      }
      if (url.pathname === tablePath + '/credentials') {
        assert.equal(url.searchParams.get('planId'), 'lineage-plan');
        return response({ 'storage-credentials': credentials });
      }
      assert.equal(url.pathname, tablePath + '/plan');
      const { 'snapshot-id': id } = parseIcebergJson(request.body);
      const deletes = [];
      const files = tasks.get(BigInt(id)).map((task) =>
        alterTask(
          {
            'data-file': alter(wireFile(task, 'data'), task),
            'delete-file-references': task.deletes.map(
              (deletion) =>
                deletes.push(wireFile(deletion, 'position-deletes')) - 1,
            ),
          },
          task,
        ),
      );
      return response({
        status: 'completed',
        'plan-id': 'lineage-plan',
        'storage-credentials': credentials,
        'file-scan-tasks': files,
        'delete-files': deletes,
      });
    },
  });
  const scan = async (options = {}) => {
    reads.length = 0;
    return (
      await Array.fromAsync(
        catalog.scan(identifier, { lineage: true, ...options }),
      )
    ).sort(byId);
  };
  const recent = [
    { id: 11n, _row_id: 1n, _last_updated_sequence_number: 1n },
    { id: 20n, _row_id: 2n, _last_updated_sequence_number: 2n },
  ];
  assert.deepEqual(await scan(), recent);
  assert.equal(reads.filter((path) => path === headManifestList).length, 1);
  assert.ok(
    headManifests
      .filter((manifest) => manifest.content === 0)
      .every((manifest) => reads.includes(manifest.path)),
  );
  assert.ok(!reads.includes(deleteManifest.path));
  assert.deepEqual(
    await scan({
      lineage: false,
      columns: ['id', '_row_id'],
      where: { op: 'eq', column: '_last_updated_sequence_number', value: 2n },
    }),
    [{ id: 20n, _row_id: 2n }],
  );
  assert.ok(reads.includes(headManifestList));
  assert.deepEqual(
    await scan({
      lineage: false,
      columns: ['id', '_row_id'],
      where: { op: 'eq', column: '_row_id', value: 2n },
    }),
    [{ id: 20n, _row_id: 2n }],
  );
  assert.ok(reads.every((path) => !path.includes('/metadata/')));
  assert.deepEqual(await scan({ snapshotId: first }), [
    { id: 10n, _row_id: 0n, _last_updated_sequence_number: 1n },
    recent[0],
  ]);
  assert.ok(reads.includes(snapshots.get(first)['manifest-list']));
  assert.ok(!reads.includes(headManifestList));

  alter = (file) => ({ ...file, 'first-row-id': undefined });
  assert.deepEqual(await scan(), recent);
  assert.ok(reads.includes(headManifestList));
  assert.ok(!reads.includes(deleteManifest.path));
  assert.deepEqual(
    await scan({
      snapshotId: first,
      lineage: false,
      columns: ['id'],
      where: { op: 'eq', column: '_row_id', value: 0n },
    }),
    [{ id: 10n }],
  );
  config = { 'scan-planning-mode': 'server' };
  await assert.rejects(scan(), /omitted the first row ID/);
  assert.ok(reads.every((path) => !path.includes('/metadata/')));
  config = {};
  alter = (file) => file;

  waitingForManifest = Promise.withResolvers();
  const controller = new AbortController();
  const abort = new Error('cancel v3 lineage lookup');
  const rejected = assert.rejects(
    scan({ signal: controller.signal }),
    (error) => error === abort,
  );
  await waitingForManifest.promise;
  controller.abort(abort);
  await rejected;
  waitingForManifest = undefined;

  assert.deepEqual(
    await scan({ where: { op: 'eq', column: 'id', value: 999n } }),
    [],
  );
  assert.ok(reads.every((path) => !path.includes('/metadata/')));
  denyMetadata = true;
  await assert.rejects(scan(), /Manifest access denied/);
  denyMetadata = false;

  config = { 'scan-planning-mode': 'server' };
  await assert.rejects(scan(), /omitted the data sequence number/);
  assert.ok(reads.every((path) => !path.includes('/metadata/')));
  alterTask = (wire, task) => ({
    ...wire,
    'data-sequence-number': task.dataSequenceNumber,
  });
  assert.deepEqual(await scan(), recent);
  assert.ok(reads.every((path) => !path.includes('/metadata/')));
  config = {};
  restrictions = {
    'required-row-filter': {
      type: 'gt-eq',
      left: { type: 'reference', id: 1 },
      right: 10,
    },
  };
  assert.deepEqual(await scan(), recent);
  assert.ok(reads.every((path) => !path.includes('/metadata/')));
  alter = (file, task) => ({
    ...file,
    'data-sequence-number': task.dataSequenceNumber + 1n,
  });
  await assert.rejects(scan(), /Conflicting data sequence numbers/);
  assert.deepEqual(reads, []);
  alter = (file) => file;
  alterTask = (task) => task;
  await assert.rejects(scan(), /omitted the data sequence number/);
  assert.ok(reads.every((path) => !path.includes('/metadata/')));
  alter = (file, task) => ({
    ...file,
    'data-sequence-number': task.dataSequenceNumber,
  });
  assert.deepEqual(await scan(), recent);
  assert.ok(reads.every((path) => !path.includes('/metadata/')));
  restrictions = undefined;
  assert.deepEqual(await scan(), recent);
  assert.ok(reads.every((path) => !path.includes('/metadata/')));

  alter = (file) => ({ ...file, 'first-row-id': file['first-row-id'] + 100n });
  await assert.rejects(scan(), /omitted the data sequence number/);
  assert.ok(reads.includes(headManifestList));

  alter = (file) => file;
  table = await table.compact({ selection: { rewriteAll: true }, format });
  tasks.set(table.metadata['current-snapshot-id'], await table.planFiles());
  denyMetadata = true;
  assert.deepEqual(await scan(), recent);
  assert.ok(reads.every((path) => !path.includes('/metadata/')));
}

test(
  'REST recovers inherited v3 lineage from the planned snapshot with scoped reads',
  { timeout: 30000 },
  (t) => verifyPlannedLineage(t, 'avro'),
);
test(
  'REST preserves Parquet batch lineage with supplied and recovered sequence numbers',
  { timeout: 30000 },
  (t) => verifyPlannedLineage(t, 'parquet'),
);
