import assert from 'node:assert/strict';
import { test } from 'node:test';
import { FileContent } from '../../../dist/entrypoints/manifests.js';
import { buildInitialMetadata } from '../../../dist/metadata/index.js';
import { cancelScanPlan, fetchScanTasks, readScanPlan }
  from '../../../dist/catalog/server/rest/scan/handler.js';
import { planTableScan } from
  '../../../dist/catalog/server/rest/scan/plan.js';

const identifier = { namespace: ['sales'], name: 'events' };
const schema = {
  'schema-id': 0,
  type: 'struct',
  fields: [{ id: 1, name: 'id', required: true, type: 'long' }],
};

function setup({ batchSize = 1, tasks = 3, incremental = false } = {}) {
  const metadata = buildInitialMetadata('file:///warehouse/events', schema, {
    formatVersion: 2,
    now: 1,
  }).metadata;
  if (incremental) {
    metadata['current-snapshot-id'] = 2n;
    metadata.snapshots = [
      {
        'snapshot-id': 1n,
        'timestamp-ms': 1n,
        'schema-id': 0,
        'root-manifest': 'file:///warehouse/events/metadata/one.avro',
      },
      {
        'snapshot-id': 2n,
        'parent-snapshot-id': 1n,
        'timestamp-ms': 2n,
        'schema-id': 0,
        'root-manifest': 'file:///warehouse/events/metadata/two.avro',
      },
    ];
  }
  const planned = Array.from({ length: tasks }, (_, index) => ({
    file: {
      path: `file:///warehouse/events/data-${index}.parquet`,
      format: 'PARQUET',
      content: FileContent.Data,
      partition: {},
      recordCount: 1n,
      fileSize: 32n,
    },
    specId: 0,
    snapshotId: 2n,
    dataSequenceNumber: BigInt(index + 1),
    fileSequenceNumber: null,
    deletes: [],
  }));
  const storedPlans = new Map();
  const storedTasks = new Map();
  const store = {
    async put(planId, value, taskIds) {
      storedPlans.set(planId, value);
      for (const taskId of taskIds) {
        storedTasks.set(taskId, { planId, value });
      }
    },
    async get(planId) {
      return storedPlans.get(planId);
    },
    async getTask(taskId) {
      return storedTasks.get(taskId);
    },
    async delete(planId) {
      storedPlans.delete(planId);
      for (const [taskId, stored] of storedTasks) {
        if (stored.planId === planId) {
          storedTasks.delete(taskId);
        }
      }
    },
  };
  const calls = [];
  const table = {
    metadata,
    async planFiles(options) {
      calls.push(['files', options]);
      return planned;
    },
    async planAppendFiles(options) {
      calls.push(['appends', options]);
      return planned;
    },
  };
  const context = {
    catalog: { async loadTable() { return table; } },
    options: {
      authorize: async ({ action }) =>
        ['table.scan', 'table.data.read', 'table.scan.read',
          'table.scan.fetch', 'table.scan.cancel'].includes(action),
      scanPlanStore: store,
    },
    defaults: {
      'rest-scan-planning.start-snapshot-inclusive': 'false',
    },
    basePath: '/v1',
    prefixSegments: [],
    separator: '\x1f',
    pageSize: 100,
    maxRequestBytes: 1_000_000,
    overrides: {},
    advertised: [],
    scanPlanBatchSize: batchSize,
    scanPlanLifetimeMs: 60_000,
  };
  const request = (body, signal) => new Request(
    'http://catalog.invalid/v1/namespaces/sales/tables/events/plan',
    {
      method: 'POST',
      headers: { 'content-type': 'application/json' },
      body: JSON.stringify(body),
      ...(signal && { signal }),
    },
  );
  return { context, calls, identifier, metadata, planned, request, store };
}

test(
  'planTableScan validates projection and snapshot request shapes',
  async () => {
  const { context, identifier, request, calls } = setup();
  await assert.rejects(
    planTableScan(context, request({ select: ['missing'] }), identifier, {
      value: '',
    }),
    { icebergCode: 'INVALID_ARGUMENT' },
  );
  await assert.rejects(
    planTableScan(context, request({ 'start-snapshot-id': 1 }), identifier, {
      value: '',
    }),
    { icebergCode: 'INVALID_ARGUMENT' },
  );
  await assert.rejects(
    planTableScan(context, request({
      'snapshot-id': 1,
      'start-snapshot-id': 1,
      'end-snapshot-id': 2,
    }), identifier, { value: '' }),
    { icebergCode: 'INVALID_ARGUMENT' },
  );
  await assert.rejects(
    planTableScan(context, request({ 'case-sensitive': 'yes' }), identifier, {
      value: '',
    }),
    { icebergCode: 'INVALID_ARGUMENT' },
  );
  await assert.rejects(
    planTableScan(context, request({
      filter: { type: 'eq', term: 'missing', value: 1 },
    }), identifier, { value: '' }),
    { icebergCode: 'INVALID_ARGUMENT', message: 'Invalid scan filter' },
  );
  await assert.rejects(
    planTableScan(context, request({ filter: { type: 'unsupported-filter' } }),
      identifier, { value: '' }),
    { icebergCode: 'UNSUPPORTED_FEATURE' },
  );
  await assert.rejects(
    planTableScan(context, request({ 'min-rows-requested': -1 }), identifier, {
      value: '',
    }),
    { icebergCode: 'INVALID_ARGUMENT' },
  );
    assert.deepEqual(calls, []);
  },
);

test('plans case-insensitive point scans with filters and selected stats',
  async () => {
    const { context, identifier, request, calls } = setup();
    const metadata = await context.catalog.loadTable(identifier);
    metadata.metadata['current-snapshot-id'] = 2n;
    metadata.metadata.snapshots = [{
      'snapshot-id': 2n,
      'timestamp-ms': 2n,
      'schema-id': 0,
      'root-manifest': 'file:///warehouse/events/metadata/root.avro',
    }];

    const response = await planTableScan(
      context,
      request({
        'snapshot-id': 2,
        'case-sensitive': false,
        'use-snapshot-schema': true,
        select: ['ID'],
        filter: { type: 'gt-eq', term: 'ID', value: 1 },
        'stats-fields': ['ID'],
        'min-rows-requested': 0,
      }),
      identifier,
      { value: '' },
    );
    const result = await response.json();
    assert.equal(result['file-scan-tasks'].length, 0);
    assert.equal(result['plan-tasks'].length, 3);
    assert.equal(calls[0][1].snapshotId, 2n);
    assert.equal(calls[0][1].caseSensitive, false);
    assert.equal(calls[0][1].useSnapshotSchema, true);
    assert.ok(calls[0][1].where);
    assert.deepEqual(calls[0][1].statsFields, ['ID']);

    await planTableScan(context, request({}), identifier, { value: '' });
    assert.equal(calls[1][1].useSnapshotSchema, false);
  },
);

test('returns all tasks when one batch fits and storage is not configured',
  async () => {
    const { context, identifier, request } = setup({ tasks: 1, batchSize: 2 });
    delete context.options.scanPlanStore;
    const response = await planTableScan(
      context,
      request({}),
      identifier,
      { value: '' },
    );
    const result = await response.json();
    assert.equal(result['file-scan-tasks'].length, 1);
    assert.equal(result['plan-id'], undefined);
    assert.equal(result['plan-tasks'], undefined);
  },
);

test('planTableScan returns a first page and stores deferred task batches',
  async () => {
    const { context, identifier, request, calls, store } = setup();
    const response = await planTableScan(
      context,
      request({ select: ['id'], 'stats-fields': ['id'],
        'min-rows-requested': 2 }),
      identifier,
      { value: '' },
    );
    const result = await response.json();
    assert.equal(result.status, 'completed');
    assert.equal(result['file-scan-tasks'].length, 1);
    assert.equal(result['storage-credentials'].length, 0);
    assert.ok(result['plan-id']);
    assert.equal(result['plan-tasks'].length, 2);
    assert.equal(calls[0][0], 'files');
    assert.equal(calls[0][1].caseSensitive, true);
    assert.equal(calls[0][1].useSnapshotSchema, false);
    assert.ok(await store.get(result['plan-id']));

    const read = await readScanPlan(
      context,
      new Request('http://catalog.invalid/plan'),
      identifier,
      result['plan-id'],
      { value: '' },
    );
    assert.equal((await read.json())['plan-tasks'].length, 2);

    const fetched = await fetchScanTasks(
      context,
      request({ 'plan-task': result['plan-tasks'][0] }),
      identifier,
      { value: '' },
    );
    assert.equal((await fetched.json())['file-scan-tasks'].length, 1);

    const cancelled = await cancelScanPlan(
      context,
      new Request('http://catalog.invalid/plan', { method: 'DELETE' }),
      identifier,
      result['plan-id'],
      { value: '' },
    );
    assert.equal(cancelled.status, 204);
    await assert.rejects(
      readScanPlan(
        context,
        new Request('http://catalog.invalid/plan'),
        identifier,
        result['plan-id'],
        { value: '' },
      ),
      { icebergCode: 'SCAN_PLAN_NOT_FOUND' },
    );
  },
);

test('v4 resolves each Puffin size once across pages without changing local tasks', async () => {
  const { context, planned, metadata, request, store } = setup({ tasks: 2 });
  metadata['format-version'] = 4;
  metadata['current-snapshot-id'] = 2n;
  metadata.snapshots = [{
    'snapshot-id': 2n,
    'timestamp-ms': 2n,
    'schema-id': 0,
    'root-manifest': 'metadata/root.parquet',
  }];
  const path = metadata.location + '/shared.puffin';
  for (const [index, task] of planned.entries()) {
    task.deletes.push({
      specId: task.specId,
      dataSequenceNumber: task.dataSequenceNumber,
      file: {
        ...task.file,
        path,
        format: 'PUFFIN',
        content: FileContent.PositionDeletes,
        referencedDataFile: task.file.path,
        colocated: true,
        fileSize: 0n,
        contentOffset: 4n + BigInt(index) * 40n,
        contentSize: 40n,
      },
    });
  }
  const table = await context.catalog.loadTable(identifier);
  const plan = () => planTableScan(
    context, request({}), identifier, { value: '' },
  );
  await assert.rejects(plan(), { icebergCode: 'UNSUPPORTED_FEATURE' });
  table.puffinFileSize = async () => 64n;
  await assert.rejects(plan(), { icebergCode: 'INVALID_METADATA' });

  const reads = [];
  table.puffinFileSize = async (location, signal) => {
    signal.throwIfAborted();
    reads.push(location);
    return 500n;
  };
  const first = await (await plan()).json();
  const stored = JSON.parse(await store.get(first['plan-id']));
  const second = stored.taskResults[first['plan-tasks'][0]];
  assert.deepEqual(reads, [path]);
  for (const page of [first, second]) {
    assert.equal(page['delete-files'][0]['file-size-in-bytes'], 500);
    const data = page['file-scan-tasks'][0]['data-file'];
    assert.deepEqual(data['column-files'], []);
  }
  assert.ok(planned.every((task) => task.deletes[0].file.fileSize === 0n));

  const failure = new Error('size lookup failed');
  planned[1].deletes[0].file.path = metadata.location + '/other.puffin';
  let cancelled = false;
  table.puffinFileSize = async (location, signal) => {
    if (location === path) {
      throw failure;
    }
    await new Promise((resolve) => {
      signal.addEventListener('abort', resolve, { once: true });
    });
    cancelled = true;
    signal.throwIfAborted();
  };
  await assert.rejects(plan(), (error) => error === failure);
  assert.ok(cancelled);
});

test('incremental plans honor snapshot direction and emit relative paths',
  async () => {
    const { context, identifier, request, calls, planned } = setup({
      incremental: true,
    });
    const response = await planTableScan(
      context,
      request({
        'start-snapshot-id': 1,
        'end-snapshot-id': 2,
      }),
      identifier,
      { value: '' },
    );
    const result = await response.json();
    assert.equal(calls[0][0], 'appends');
    assert.deepEqual(calls[0][1], {
      fromSnapshotExclusive: 1n,
      toSnapshot: 2n,
      caseSensitive: true,
    });
    assert.equal(result['file-scan-tasks'][0]['data-file']['file-path'],
      'data-0.parquet');

    context.defaults['rest-scan-planning.start-snapshot-inclusive'] = 'true';
    await planTableScan(
      context,
      request({
        'start-snapshot-id': 1,
        'end-snapshot-id': 2,
      }),
      identifier,
      { value: '' },
    );
    assert.equal(calls[1][1].fromSnapshotInclusive, 1n);

    planned[0].file.columnSizes = new Map([[1, 10n], [2, 20n]]);
    const filtered = await planTableScan(
      context,
      request({
        'start-snapshot-id': 1,
        'end-snapshot-id': 2,
        filter: { type: 'gt-eq', term: 'id', value: 1 },
        'stats-fields': ['id'],
      }),
      identifier,
      { value: '' },
    );
    const filteredResult = await filtered.json();
    assert.ok(calls[2][1].where);
    assert.deepEqual(
      filteredResult['file-scan-tasks'][0]['data-file']['column-sizes'].keys,
      [1],
    );
  },
);

test(
  'planTableScan propagates cancellation after file planning',
  async () => {
    const controller = new AbortController();
    const { context, identifier, request } = setup();
    const table = await context.catalog.loadTable(identifier);
    table.planFiles = async () => {
      controller.abort(new DOMException('cancelled', 'AbortError'));
      return [];
    };
    await assert.rejects(
      planTableScan(context, request({}, controller.signal), identifier, {
        value: '',
      }),
      { name: 'AbortError' },
    );
  },
);
