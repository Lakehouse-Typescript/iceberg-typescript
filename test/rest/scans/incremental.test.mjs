import assert from 'node:assert/strict';
import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { test } from 'node:test';
import { LocalTable } from '../../../dist/entrypoints/table.js';
import {
  RestCatalog,
  parseIcebergJson,
  stringifyIcebergJson,
} from '../../../dist/index.js';
import { localFileIO } from '../../../dist/entrypoints/storage.js';

const schema = {
  type: 'struct',
  'schema-id': 0,
  fields: [
    { id: 1, name: 'id', type: 'long', required: true },
    { id: 2, name: 'value', type: 'string', required: false },
  ],
};
const identifier = { namespace: ['sales'], name: 'appends' };
const path = '/v1/namespaces/sales/tables/appends';
const endpoint = (method, suffix) =>
  `${method} /v1/{prefix}/namespaces/{namespace}/tables/{table}/${suffix}`;
const response = (body) => new Response(stringifyIcebergJson(body));
const head = (table) => table.metadata['current-snapshot-id'];
function parseRange(body) {
  const request = parseIcebergJson(body);
  for (const key of ['start-snapshot-id', 'end-snapshot-id']) {
    assert.ok(
      typeof request[key] === 'number' || typeof request[key] === 'bigint',
    );
    request[key] = BigInt(request[key]);
  }
  return request;
}
const taskJson = ({ file, specId, dataSequenceNumber }) => ({
  'data-file': {
    'file-path': file.path,
    'file-format': file.format.toLowerCase(),
    'record-count': file.recordCount,
    'file-size-in-bytes': file.fileSize,
    'spec-id': specId,
    partition: [],
    content: 'data',
    'first-row-id': file.firstRowId,
    'data-sequence-number': dataSequenceNumber,
    'key-metadata': file.keyMetadata,
  },
});
const byId = (left, right) => {
  if (left.id === right.id) {
    return 0;
  }
  if (left.id < right.id) {
    return -1;
  }
  return 1;
};

test('REST append scans surface legacy snapshots with unknown operations',
  async (t) => {
    const dir = await mkdtemp(join(tmpdir(), 'iceberg-rest-legacy-appends-'));
    t.after(() => rm(dir, { recursive: true, force: true }));
    let table = await LocalTable.create(dir, schema, { formatVersion: 1 });
    table = await table.append([{ id: 1n }]);
    const metadata = structuredClone(table.metadata);
    metadata.snapshots[0].summary = { operation: 'unknown' };
    const catalog = await RestCatalog.connect('http://catalog.invalid', {
      fileIO() {
        assert.fail('The requested append range must be checked first');
      },
      async fetch(url) {
        if (url.pathname === '/v1/config') {
          return response({ endpoints: [endpoint('POST', 'plan')] });
        }
        assert.equal(url.pathname, path);
        return response({ metadata });
      },
    });
    const error = {
      icebergCode: 'INVALID_OPERATION',
      message: new RegExp(`snapshot ${head(table)}.*unrecognized operation`),
    };
    await assert.rejects(catalog.planTableAppendScan(identifier), error);
    for (const planning of ['client', 'server']) {
      await assert.rejects(
        Array.fromAsync(catalog.scanAppends(identifier, { planning })), error,
      );
    }
  },
);

test('REST recovers lineage across a v2 to v3 append range', async (t) => {
  const dir = await mkdtemp(join(tmpdir(), 'iceberg-rest-upgrade-appends-'));
  t.after(() => rm(dir, { recursive: true, force: true }));
  let table = await LocalTable.create(dir, schema, { formatVersion: 2 });
  table = await table.append([{ id: 1n }]);
  const fromSnapshotExclusive = head(table);
  table = await table.append([{ id: 2n }]);
  const legacySnapshot = head(table);
  const legacyTasks = (await table.planFiles()).map(taskJson);
  table = await (await table.upgrade(3)).append([{ id: 3n }, { id: 4n }]);
  const withLineage = (await table.planAppendFiles({ fromSnapshotExclusive }))
    .map(taskJson);
  const tasks = structuredClone(withLineage);
  for (const task of tasks) {
    delete task['data-file']['first-row-id'];
    delete task['data-file']['data-sequence-number'];
  }
  const reads = [];
  const ranges = [];
  let config = {};
  let omitV3Lineage = false;
  const catalog = await RestCatalog.connect('http://catalog.invalid', {
    fileIO() {
      return {
        read(location) {
          reads.push(location);
          if (config['scan-planning-mode'] === 'server') {
            assert.ok(!location.includes('/metadata/'));
          }
          return localFileIO.read(location);
        },
      };
    },
    async fetch(url, options) {
      if (url.pathname === '/v1/config') {
        return response({ endpoints: [endpoint('POST', 'plan')] });
      }
      if (url.pathname === path) {
        return response({ metadata: table.metadata, config });
      }
      assert.equal(url.pathname, path + '/plan');
      const request = parseIcebergJson(options.body);
      if (config['scan-planning-mode'] === 'server' &&
          request['end-snapshot-id'] !== undefined) {
        const range = parseRange(options.body);
        ranges.push(range);
        const legacy = range['end-snapshot-id'] === legacySnapshot;
        const mixed = !legacy &&
          range['start-snapshot-id'] === fromSnapshotExclusive;
        const selected = withLineage.filter(({ 'data-file': file }) =>
          mixed || (file['first-row-id'] == null) === legacy);
        const planned = omitV3Lineage ? structuredClone(selected) : selected;
        if (omitV3Lineage) {
          for (const { 'data-file': file } of planned) {
            delete file['first-row-id'];
          }
        }
        return response({ status: 'completed', 'file-scan-tasks': planned });
      }
      return response({
        status: 'completed',
        'file-scan-tasks': request['snapshot-id'] ? legacyTasks : tasks,
      });
    },
  });
  const appendOptions = { fromSnapshotExclusive, lineage: true };
  const expected = (await Array.fromAsync(table.scanAppends(appendOptions)))
    .sort(byId);
  assert.equal(expected[0]._row_id, null);
  assert.equal(typeof expected[1]._row_id, 'bigint');
  assert.deepEqual(
    (await Array.fromAsync(catalog.scanAppends(identifier, appendOptions)))
      .sort(byId),
    expected,
  );
  assert.ok(reads.some((location) => location.includes('/metadata/')));
  assert.deepEqual((await Array.fromAsync(catalog.scanAppends(identifier, {
    ...appendOptions, verifyManifests: true,
  }))).sort(byId), expected);
  await assert.rejects(Array.fromAsync(catalog.scan(identifier, {
    planning: 'server', verifyManifests: true,
  })), /Manifest verification requires client planning/);
  reads.length = 0;
  config = { 'scan-planning-mode': 'server' };
  const scanAppends = (settings = {}) =>
    Array.fromAsync(catalog.scanAppends(identifier, {
      ...appendOptions, ...settings,
    }));
  assert.deepEqual((await scanAppends()).sort(byId), expected);
  const rangeBounds = () => ranges.splice(0).map((range) => [
    range['start-snapshot-id'], range['end-snapshot-id'],
  ]);
  assert.deepEqual(rangeBounds(), [
    [fromSnapshotExclusive, legacySnapshot],
    [legacySnapshot, head(table)],
  ]);
  assert.deepEqual(
    (await scanAppends({ serverStart: 'inclusive' })).sort(byId), expected,
  );
  assert.deepEqual(rangeBounds(), [
    [legacySnapshot, legacySnapshot], [head(table), head(table)],
  ]);
  assert.deepEqual(await scanAppends({ limit: 1 }), [expected[0]]);
  assert.deepEqual(rangeBounds(), [[fromSnapshotExclusive, legacySnapshot]]);
  assert.deepEqual(await scanAppends({ limit: 2 }), expected.slice(0, 2));
  assert.deepEqual(rangeBounds(), [
    [fromSnapshotExclusive, legacySnapshot], [legacySnapshot, head(table)],
  ]);
  omitV3Lineage = true;
  await assert.rejects(scanAppends(), /omitted the first row ID/);
  assert.deepEqual((await Array.fromAsync(catalog.scan(identifier, {
    snapshotId: legacySnapshot,
    lineage: true,
  }))).sort(byId), [
    { id: 1n, value: null, _row_id: null, _last_updated_sequence_number: null },
    { id: 2n, value: null, _row_id: null, _last_updated_sequence_number: null },
  ]);
  assert.ok(reads.every((location) => !location.includes('/metadata/')));
});

test(
  'REST incremental planning sends an exclusive range and reads original appends through polling',
  async (t) => {
    const dir = await mkdtemp(join(tmpdir(), 'iceberg-rest-incremental-'));
    t.after(() => rm(dir, { recursive: true, force: true }));
    let table = await LocalTable.create(dir, schema, { formatVersion: 3 });
    table = await table.append([{ id: 1n, value: 'baseline' }]);
    const start = head(table);
    table = await table.setRef('baseline', start, 'tag');
    table = await table.setRef('draft', start);
    table = await table.append(
      [
        { id: 2n, value: 'preserve' },
        { id: 3n, value: 'remove' },
      ],
      { format: 'avro' },
    );
    const included = head(table);
    table = await table.setRef('included', included, 'tag');
    table = await table.deleteWhere({ op: 'eq', column: 'id', value: 2n });
    table = await table.replacePartitions([{ id: 4n, value: 'overwrite' }]);
    table = await table.append([{ id: 5n, value: 'later' }]);
    const end = head(table);
    table = await table.updateSchema({
      ...schema,
      fields: [schema.fields[0], { ...schema.fields[1], name: 'label' }],
    });
    table = await table.append([{ id: 100n, label: 'branch' }], {
      branch: 'draft',
    });
    const draft = table.metadata.refs.draft['snapshot-id'];

    const full = (
      await table.planAppendFiles({
        fromSnapshotExclusive: start,
        toSnapshot: end,
      })
    ).map(taskJson);
    const onlyDraft = (
      await table.planAppendFiles({
        fromSnapshotExclusive: start,
        toSnapshot: draft,
      })
    ).map(taskJson);
    const requests = [];
    const reads = [];
    let tasks;
    const credentials = [{ prefix: 'file:', config: { token: 'plan-token' } }];
    const catalog = await RestCatalog.connect('https://catalog.invalid', {
      fileIO(table, context) {
        if (context.planId) {
          assert.deepEqual(table.storageCredentials, credentials);
        }
        return {
          read(location) {
            reads.push(location);
            return localFileIO.read(location);
          },
        };
      },
      async fetch(url, options) {
        if (url.pathname === '/v1/config') {
          return response({
            endpoints: [
              endpoint('POST', 'plan'),
              endpoint('GET', 'plan/{plan-id}'),
              endpoint('POST', 'tasks'),
            ],
          });
        }
        if (url.pathname === path) {
          return response({
            metadata: table.metadata,
            'metadata-location': table.metadataLocation,
            config: { token: 'table-token' },
          });
        }
        assert.equal(
          options.headers.get('authorization'),
          'Bearer table-token',
        );
        if (url.pathname === path + '/plan') {
          const request = parseRange(options.body);
          assert.equal(request['start-snapshot-id'], start);
          assert.equal(request['snapshot-id'], undefined);
          assert.equal(request['use-snapshot-schema'], false);
          tasks = request['end-snapshot-id'] === draft ? onlyDraft : full;
          requests.push(request);
          return response({ status: 'submitted', 'plan-id': 'append plan' });
        }
        if (url.pathname === path + '/plan/append%20plan') {
          return response({
            status: 'completed',
            'storage-credentials': credentials,
            'file-scan-tasks': tasks.slice(0, 1),
            ...(tasks.length > 1 ? { 'plan-tasks': ['more'] } : {}),
          });
        }
        assert.equal(url.pathname, path + '/tasks');
        assert.deepEqual(parseIcebergJson(options.body), {
          'plan-task': 'more',
        });
        return response({ 'file-scan-tasks': tasks.slice(1) });
      },
    });

    const options = {
      fromSnapshotInclusive: 'included',
      toSnapshot: end,
      columns: ['ID', 'LABEL'],
      statsFields: ['label'],
      caseSensitive: false,
      where: { op: 'neq', column: 'Id', value: 3n },
    };
    const plan = await catalog.planTableAppendScan(identifier, options);
    assert.equal(plan.snapshotId, end);
    assert.equal(plan.planId, 'append plan');
    assert.deepEqual(
      plan.tasks.map(({ file, deletes }) => [file.path, deletes]),
      full.map((task) => [task['data-file']['file-path'], []]),
    );
    assert.deepEqual(requests[0], {
      'start-snapshot-id': start,
      'end-snapshot-id': end,
      'use-snapshot-schema': false,
      'case-sensitive': false,
      select: ['id', 'label'],
      filter: { type: 'not-eq', term: 'id', value: 3 },
      'stats-fields': ['label'],
    });
    const rows = await Array.fromAsync(
      catalog.scanAppends(identifier, { ...options, lineage: true }),
    );
    assert.deepEqual(rows.sort(byId), [
      {
        id: 2n,
        label: 'preserve',
        _row_id: 1n,
        _last_updated_sequence_number: 2n,
      },
      {
        id: 5n,
        label: 'later',
        _row_id: 5n,
        _last_updated_sequence_number: 5n,
      },
    ]);
    const localRows = await Array.fromAsync(
      table.scanAppends({
        fromSnapshotInclusive: options.fromSnapshotInclusive,
        toSnapshot: options.toSnapshot,
        columns: options.columns,
        caseSensitive: options.caseSensitive,
        where: options.where,
        lineage: true,
      }),
    );
    assert.deepEqual(rows, localRows.sort(byId));
    assert.ok(reads.every((location) => !location.includes('/metadata/')));
    assert.deepEqual(
      await Array.fromAsync(
        catalog.scanAppends(identifier, {
          branch: 'draft',
          fromSnapshotExclusive: 'baseline',
          columns: ['id'],
        }),
      ),
      [{ id: 100n }],
    );
    assert.deepEqual(
      (
        await Array.fromAsync(
          catalog.scanAppends(identifier, { columns: ['id'] }),
        )
      ).sort(byId),
      [{ id: 1n }, { id: 2n }, { id: 3n }, { id: 5n }],
    );
    assert.equal(requests.length, 3);
    await assert.rejects(
      Array.fromAsync(catalog.scanAppends(identifier, { planning: 'server' })),
      /no start boundary/,
    );
    await assert.rejects(
      catalog.planTableAppendScan(identifier),
      /no start boundary/,
    );
    await assert.rejects(
      catalog.planTableAppendScan(identifier, {
        branch: 'draft',
        toSnapshot: end,
      }),
      /not on branch/,
    );
    await assert.rejects(
      catalog.planTableAppendScan(identifier, {
        fromSnapshotExclusive: draft,
        toSnapshot: end,
      }),
      /not an ancestor/,
    );
    assert.equal(requests.length, 3);
  },
);

test(
  'incremental read restrictions apply before projection and server-only scans require a valid range',
  async (t) => {
    const dir = await mkdtemp(
      join(tmpdir(), 'iceberg-rest-protected-appends-'),
    );
    t.after(() => rm(dir, { recursive: true, force: true }));
    let table = await LocalTable.create(dir, schema, { formatVersion: 2 });
    table = await table.append([{ id: 1n, value: 'old' }]);
    const first = head(table);
    table = await table.append([
      { id: 2n, value: 'allow' },
      { id: 3n, value: 'deny' },
    ]);
    const latestAppend = head(table);
    const [task] = (
      await table.planAppendFiles({ fromSnapshotExclusive: first })
    ).map(taskJson);
    table = await table.deleteWhere({ op: 'eq', column: 'id', value: 2n });
    const end = head(table);
    let mode;
    let includeDeletes = false;
    let calls = 0;
    const catalog = await RestCatalog.connect('http://catalog.invalid', {
      allowLocalFileIO: true,
      async fetch(url, options) {
        if (url.pathname === '/v1/config') {
          return response({ endpoints: [endpoint('POST', 'plan')] });
        }
        if (url.pathname === path) {
          return response({
            metadata: table.metadata,
            'metadata-location': table.metadataLocation,
            config: { 'scan-planning-mode': mode },
            'read-restrictions': {
              'required-row-filter': {
                type: 'eq',
                left: { type: 'reference', id: 2 },
                right: 'allow',
              },
              'required-column-projections': [
                { 'field-id': 2, action: 'mask-to-fixed-value' },
              ],
            },
          });
        }
        assert.equal(url.pathname, path + '/plan');
        calls++;
        assert.deepEqual(parseRange(options.body), {
          'start-snapshot-id': latestAppend,
          'end-snapshot-id': end,
          'use-snapshot-schema': false,
          'case-sensitive': true,
        });
        if (includeDeletes) {
          return response({
            status: 'completed',
            'delete-files': [
              {
                ...task['data-file'],
                content: 'position-deletes',
              },
            ],
            'file-scan-tasks': [{ ...task, 'delete-file-references': [0] }],
          });
        }
        return response({ status: 'completed', 'file-scan-tasks': [task] });
      },
    });
    const options = {
      fromSnapshotExclusive: first,
      serverStart: 'inclusive',
      columns: ['id'],
      where: { op: 'eq', column: 'value', value: 'XXXXXXXX' },
      statsFields: ['value'],
    };
    for (const planning of ['client', 'server']) {
      assert.deepEqual(
        await Array.fromAsync(
          catalog.scanAppends(identifier, { ...options, planning }),
        ),
        [{ id: 2n }],
      );
    }
    await assert.rejects(
      catalog.planTableAppendScan(identifier, options),
      /read restrictions/,
    );
    mode = 'server';
    await assert.rejects(
      Array.fromAsync(
        catalog.scanAppends(identifier, { ...options, planning: 'client' }),
      ),
      /requires server-side/,
    );
    await assert.rejects(
      Array.fromAsync(catalog.scanAppends(identifier)),
      /no start boundary/,
    );
    const empty = await Array.fromAsync(
      catalog.scanAppends(identifier, { fromSnapshotExclusive: latestAppend }),
    );
    assert.deepEqual(empty, []);
    includeDeletes = true;
    await assert.rejects(
      Array.fromAsync(catalog.scanAppends(identifier, options)),
      /delete files for an incremental append scan/,
    );
    assert.equal(calls, 2);
  },
);

test(
  'REST append plans keep a file registered by two different commits',
  async (t) => {
    const dir = await mkdtemp(
      join(tmpdir(), 'iceberg-rest-appends-reused-file-'),
    );
    t.after(() => rm(dir, { recursive: true, force: true }));
    let table = await LocalTable.create(dir, schema, { formatVersion: 2 });
    table = await table.append([{ id: 1n }]);
    const start = head(table);
    table = await table.append([{ id: 2n }], { format: 'avro' });
    const [first] = await table.planAppendFiles({
      fromSnapshotExclusive: start,
    });
    table = await table.replacePartitions([{ id: 3n }]);
    table = await table.appendFiles([first.file]);
    const tasks = (
      await table.planAppendFiles({ fromSnapshotExclusive: start })
    ).map(taskJson);
    assert.equal(tasks.length, 2);
    assert.equal(
      tasks[0]['data-file']['file-path'],
      tasks[1]['data-file']['file-path'],
    );
    const catalog = await RestCatalog.connect('http://catalog.invalid', {
      allowLocalFileIO: true,
      async fetch(url) {
        if (url.pathname === '/v1/config') {
          return response({ endpoints: [endpoint('POST', 'plan')] });
        }
        if (url.pathname === path) {
          return response({ metadata: table.metadata });
        }
        assert.equal(url.pathname, path + '/plan');
        return response({ status: 'completed', 'file-scan-tasks': tasks });
      },
    });
    assert.deepEqual(
      await Array.fromAsync(
        catalog.scanAppends(identifier, {
          fromSnapshotExclusive: start,
          columns: ['id'],
        }),
      ),
      [{ id: 2n }, { id: 2n }],
    );
    await assert.rejects(
      catalog.planTableScan(identifier),
      /duplicate file scan task/,
    );
  },
);
