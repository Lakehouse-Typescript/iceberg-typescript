import assert from 'node:assert/strict';
import { test } from 'node:test';
import { FileContent } from '../../dist/entrypoints/manifests.js';
import { buildInitialMetadata } from '../../dist/metadata/index.js';
import { cancelScanPlan, fetchScanTasks, readScanPlan }
  from '../../dist/catalog/server/rest/scan/handler.js';
import { planTableScan } from
  '../../dist/catalog/server/rest/scan/plan.js';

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
    assert.deepEqual(calls, []);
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

test('incremental plans honor snapshot direction and emit relative paths',
  async () => {
    const { context, identifier, request, calls } = setup({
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
