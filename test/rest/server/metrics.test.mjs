import assert from 'node:assert/strict';
import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { test } from 'node:test';
import { LocalTable } from '../../../dist/entrypoints/table.js';
import {
  RestCatalog,
  RestCatalogError,
  parseIcebergJson,
  stringifyIcebergJson,
} from '../../../dist/index.js';

const id = { namespace: ['sales', 'City One'], name: 'a+b' };
const path = '/v1/namespaces/sales%1FCity%20One/tables/a%2Bb';
const metricsEndpoint =
  'POST /v1/{prefix}/namespaces/{namespace}/tables/{table}/metrics';
const planEndpoint =
  'POST /v1/{prefix}/namespaces/{namespace}/tables/{table}/plan';
const optIn = { 'rest-metrics-reporting-enabled': 'true' };
const response = (body) => new Response(stringifyIcebergJson(body));
const schema = {
  type: 'struct',
  'schema-id': 0,
  fields: [
    { id: 1, name: 'id', type: 'long', required: true },
    {
      id: 2,
      name: 'details',
      required: false,
      type: {
        type: 'struct',
        fields: [{ id: 3, name: 'label', type: 'string', required: false }],
      },
    },
  ],
};
const exact = 9_223_372_036_854_775_807n;
const explicitCommit = {
  'report-type': 'commit-report',
  'table-name': 'sales.City One.a+b',
  'snapshot-id': exact,
  'sequence-number': 2n,
  operation: 'append',
  metrics: {
    'added-data-files': { unit: 'count', value: 1 },
    'total-files-size-bytes': { unit: 'bytes', value: exact },
  },
};

test(
  'explicit REST metrics use the catalog route, scoped auth and exact integers',
  async () => {
    const sent = [];
    const catalog = await RestCatalog.connect('https://catalog.invalid/base', {
      token: 'catalog-token',
      async fetch(url, request) {
        if (url.pathname === '/base/v1/config') {
          return response({
            overrides: { prefix: 'tenant' },
            endpoints: [metricsEndpoint],
          });
        }
        assert.equal(
          url.pathname,
          '/base/v1/tenant' + path.slice(3) + '/metrics',
        );
        assert.equal(request.method, 'POST');
        const body = parseIcebergJson(request.body);
        sent.push([request.headers.get('authorization'), body]);
        if (body.operation === 'fail') {
          return new Response(
            JSON.stringify({
              error: { type: 'NoSuchTableException', message: 'Missing table' },
            }),
            { status: 404 },
          );
        }
        return new Response(null, { status: 204 });
      },
    });
    await catalog.reportMetrics(id, explicitCommit, { token: 'table-token' });
    assert.deepEqual(sent[0], [
      'Bearer table-token',
      { ...explicitCommit, 'sequence-number': 2 },
    ]);
    const scan = {
      'report-type': 'scan-report',
      'table-name': explicitCommit['table-name'],
      'snapshot-id': exact,
      'schema-id': 0,
      filter: true,
      'projected-field-ids': [1],
      'projected-field-names': ['id'],
      metadata: { engine: 'reader' },
      metrics: {
        'total-planning-duration': {
          'time-unit': 'nanoseconds',
          count: 1,
          'total-duration': exact,
        },
      },
    };
    await catalog.reportMetrics(id, scan);
    assert.deepEqual(sent[1], ['Bearer catalog-token', scan]);
    await assert.rejects(
      catalog.reportMetrics(id, { ...scan, 'snapshot-id': exact + 1n }),
      /signed 64-bit integer/,
    );
    await assert.rejects(
      catalog.reportMetrics(id, {
        ...scan,
        metrics: { broken: { unit: 'count', value: 1.5 } },
      }),
      /counter value/,
    );
    const cancelled = new Error('cancel report');
    await assert.rejects(
      catalog.reportMetrics(id, scan, { signal: AbortSignal.abort(cancelled) }),
      cancelled,
    );
    await assert.rejects(
      catalog.reportMetrics(id, { ...explicitCommit, operation: 'fail' }),
      (error) =>
        error instanceof RestCatalogError &&
        error.status === 404 &&
        error.type === 'NoSuchTableException',
    );
    assert.equal(sent.length, 3);
  },
);

test(
  'automatic reports describe scan plans and acknowledged snapshot commits without delaying them',
  async (t) => {
    const dir = await mkdtemp(join(tmpdir(), 'iceberg-rest-reports-'));
    t.after(() => rm(dir, { recursive: true, force: true }));
    let table = await LocalTable.create(dir, schema, { formatVersion: 2 });
    table = await table.append([{ id: 1n, details: { label: 'other' } }], {
      format: 'avro',
    });
    const start = table.metadata['current-snapshot-id'];
    const sensitive = 'private-value-746';
    table = await table.append([{ id: 2n, details: { label: sensitive } }]);
    const snapshot = table.metadata.snapshots.at(-1);
    const [task] = await table.planAppendFiles({
      fromSnapshotExclusive: start,
    });
    const metadata = {
      metadata: table.metadata,
      'metadata-location': table.metadataLocation,
      config: { token: 'scoped' },
    };
    const sent = [];
    let acknowledge = true;
    let unblock;
    const gate = new Promise((resolve) => {
      unblock = resolve;
    });
    t.after(unblock);
    const catalog = await RestCatalog.connect('https://catalog.invalid', {
      allowLocalFileIO: true,
      properties: optIn,
      async fetch(url, request) {
        if (url.pathname === '/v1/config') {
          return response({ endpoints: [metricsEndpoint, planEndpoint] });
        }
        if (url.pathname === path && request.method === 'GET') {
          return response(metadata);
        }
        if (url.pathname === path && request.method === 'POST') {
          if (!acknowledge) {
            return new Response(
              JSON.stringify({
                error: { type: 'CommitFailedException', message: 'conflict' },
              }),
              { status: 409 },
            );
          }
          return response(metadata);
        }
        if (url.pathname === path + '/plan') {
          assert.equal(parseIcebergJson(request.body).filter.value, sensitive);
          return response({
            status: 'completed',
            'file-scan-tasks': [
              {
                'data-file': {
                  'file-path': task.file.path,
                  'file-format': task.file.format.toLowerCase(),
                  'record-count': task.file.recordCount,
                  'file-size-in-bytes': task.file.fileSize,
                  'spec-id': task.specId,
                  content: 'data',
                  partition: [],
                },
              },
            ],
          });
        }
        assert.equal(url.pathname, path + '/metrics');
        assert.equal(request.headers.get('authorization'), 'Bearer scoped');
        assert.ok(!request.body.includes(sensitive));
        sent.push(parseIcebergJson(request.body));
        await gate;
        return new Response(null, { status: 503 });
      },
    });
    const where = { op: 'eq', column: ['details', 'label'], value: sensitive };
    const projection = { columns: [['details', 'label']], where };
    const result = [{ details: { label: sensitive } }];
    assert.deepEqual(
      await Array.fromAsync(
        catalog.scan(id, { ...projection, planning: 'client' }),
      ),
      result,
    );
    assert.deepEqual(
      await Array.fromAsync(
        catalog.scanAppends(id, {
          ...projection,
          fromSnapshotExclusive: start,
        }),
      ),
      result,
    );
    const change = {
      identifier: id,
      requirements: [],
      updates: [{ action: 'add-snapshot', snapshot }],
    };
    await catalog.commitTable(change);
    acknowledge = false;
    await assert.rejects(
      catalog.commitTable(change),
      (error) => error instanceof RestCatalogError && error.status === 409,
    );
    unblock();
    await catalog.flushMetrics();
    assert.equal(sent.length, 3);
    for (const report of sent.slice(0, 2)) {
      assert.equal(report['report-type'], 'scan-report');
      assert.equal(BigInt(report['snapshot-id']), snapshot['snapshot-id']);
      assert.equal(report['table-name'], 'sales.City One.a+b');
      assert.deepEqual(report['projected-field-ids'], [3]);
      assert.deepEqual(report['projected-field-names'], ['details.label']);
      assert.deepEqual(report.filter, {
        type: 'eq',
        term: 'details.label',
        value: '[redacted]',
      });
      assert.deepEqual(report.metrics['result-data-files'], {
        unit: 'count',
        value: 1,
      });
      assert.deepEqual(report.metrics['result-delete-files'], {
        unit: 'count',
        value: 0,
      });
      assert.equal(
        BigInt(report.metrics['total-file-size-in-bytes'].value),
        task.file.fileSize,
      );
      assert.ok(
        report.metrics['total-planning-duration']['total-duration'] >= 0,
      );
    }
    assert.deepEqual(sent[0].metrics['total-data-manifests'], {
      unit: 'count',
      value: 2,
    });
    assert.deepEqual(sent[0].metrics['scanned-data-manifests'], {
      unit: 'count',
      value: 2,
    });
    assert.deepEqual(sent[0].metrics['skipped-data-files'], {
      unit: 'count',
      value: 1,
    });
    assert.equal(sent[1].metrics['total-data-manifests'], undefined);
    const commit = sent[2];
    assert.equal(commit['report-type'], 'commit-report');
    assert.equal(commit.operation, 'append');
    assert.equal(
      BigInt(commit['sequence-number']),
      snapshot['sequence-number'],
    );
    assert.deepEqual(commit.metrics['added-records'], {
      unit: 'count',
      value: 1,
    });
    assert.equal(
      BigInt(commit.metrics['added-files-size-bytes'].value),
      task.file.fileSize,
    );
    assert.equal(await catalog.countRows(id, { planning: 'client' }), 2n);
    await catalog.flushMetrics();
    assert.equal(sent.length, 4);
    assert.deepEqual(sent[3].metrics['result-data-files'], {
      unit: 'count',
      value: 2,
    });
    assert.deepEqual(sent[3].metrics['scanned-data-manifests'], {
      unit: 'count',
      value: 2,
    });
  },
);

test(
  'catalog defaults and unadvertised capabilities do not turn on automatic reports',
  async (t) => {
    const dir = await mkdtemp(join(tmpdir(), 'iceberg-rest-reports-disabled-'));
    t.after(() => rm(dir, { recursive: true, force: true }));
    let table = await LocalTable.create(dir, schema);
    table = await table.append([{ id: 1n }]);
    const snapshot = table.metadata.snapshots[0];
    for (const [config, properties] of [
      [{ defaults: optIn }, undefined],
      [
        {
          overrides: { 'rest-metrics-reporting-enabled': 'false' },
          endpoints: [metricsEndpoint],
        },
        optIn,
      ],
      [{ endpoints: [planEndpoint] }, optIn],
    ]) {
      const calls = [];
      const catalog = await RestCatalog.connect('http://catalog.invalid', {
        properties,
        async fetch(url) {
          calls.push(url.pathname);
          return url.pathname === '/v1/config'
            ? response(config)
            : response({ metadata: table.metadata });
        },
      });
      await catalog.commitTable({
        identifier: id,
        requirements: [],
        updates: [{ action: 'add-snapshot', snapshot }],
      });
      await catalog.flushMetrics();
      assert.deepEqual(calls, ['/v1/config', path]);
    }
  },
);
