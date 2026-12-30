import assert from 'node:assert/strict';
import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { test } from 'node:test';
import { LocalTable } from '../../../dist/entrypoints/table.js';
import { RestCatalog, stringifyIcebergJson } from '../../../dist/index.js';
import { localFileIO } from '../../../dist/entrypoints/storage.js';

const schema = {
  type: 'struct',
  'schema-id': 0,
  fields: [
    { id: 1, name: 'id', type: 'long', required: true },
    { id: 2, name: 'tenant', type: 'string', required: true },
    { id: 3, name: 'secret', type: 'string', required: false },
  ],
};
const identifier = { namespace: ['sales'], name: 'events' };
const path = '/v1/namespaces/sales/tables/events';
const json = (body) => new Response(stringifyIcebergJson(body));

test(
  'REST changelogs apply row restrictions and masks before comparing and projecting changes',
  async (t) => {
    const dir = await mkdtemp(join(tmpdir(), 'iceberg-rest-changes-'));
    t.after(() => rm(dir, { recursive: true, force: true }));
    let table = await LocalTable.create(dir, schema, { formatVersion: 2 });
    table = await table.append(
      [
        { id: 1n, tenant: 'blue', secret: 'before' },
        { id: 2n, tenant: 'red', secret: 'hidden' },
        { id: 3n, tenant: 'blue', secret: 'visible' },
      ],
      { format: 'parquet' },
    );
    const start = table.metadata['current-snapshot-id'];
    table = await table.setRef('start', start, 'tag');
    table = await table.updateWhere(
      { op: 'eq', column: 'id', value: 1n },
      { secret: 'after' },
      { format: 'parquet' },
    );
    table = await table.replacePartitions(
      [
        { id: 1n, tenant: 'blue', secret: 'after' },
        { id: 2n, tenant: 'blue', secret: 'newly visible' },
        { id: 3n, tenant: 'red', secret: 'now hidden' },
      ],
      { format: 'parquet' },
    );
    const end = table.metadata['current-snapshot-id'];
    let rules = {
      'required-row-filter': {
        type: 'eq',
        left: { type: 'reference', id: 2 },
        right: { type: 'literal', value: 'blue' },
      },
      'required-column-projections': [
        { 'field-id': 3, action: 'mask-to-fixed-value' },
      ],
    };
    let mode = 'client';
    let opens = 0;
    const catalog = await RestCatalog.connect('http://catalog.invalid', {
      fileIO() {
        opens++;
        return localFileIO;
      },
      async fetch(url, request) {
        if (url.pathname === '/v1/config') {
          return json({
            endpoints: [
              'POST /v1/{prefix}/namespaces/{namespace}/tables/{table}/plan',
            ],
          });
        }
        assert.equal(url.pathname, path);
        assert.equal(request.method, 'GET');
        assert.equal(url.searchParams.get('snapshots'), 'all');
        assert.equal(
          url.searchParams.get('referenced-by'),
          'sales\u001fvisible',
        );
        return json({
          metadata: table.metadata,
          'metadata-location': table.metadataLocation,
          config: { 'scan-planning-mode': mode },
          'read-restrictions': rules,
        });
      },
    });
    const options = {
      fromSnapshotExclusive: 'start',
      referencedBy: [{ namespace: ['sales'], name: 'visible' }],
      where: { op: 'eq', column: 'secret', value: 'XXXXXXXX' },
      columns: ['id'],
      filter(row) {
        assert.equal(row.tenant, 'blue');
        assert.equal(row.secret, 'XXXXXXXX');
        return true;
      },
    };
    const scan = (settings) =>
      Array.fromAsync(catalog.scanChanges(identifier, settings));
    assert.deepEqual(await scan(options), [
      { type: 'DELETE', snapshotId: end, ordinal: 1, row: { id: 3n } },
      { type: 'INSERT', snapshotId: end, ordinal: 1, row: { id: 2n } },
    ]);
    assert.equal(opens, 1);
    mode = 'server';
    await assert.rejects(scan(options), /requires server-side planning/);
    await assert.rejects(
      scan({ ...options, planning: 'server' }),
      /changelog scans require client-side planning/,
    );
    mode = 'client';
    rules = { unknown: true };
    await assert.rejects(
      scan(options),
      /Cannot apply server-defined read restrictions/,
    );
    assert.equal(opens, 1);
  },
);

test(
  'closing a REST changelog iterator cancels its pending metadata request',
  async () => {
    let started;
    const loading = new Promise((resolve) => {
      started = resolve;
    });
    const catalog = await RestCatalog.connect('http://catalog.invalid', {
      async fetch(url, request) {
        if (url.pathname === '/v1/config') {
          return json({});
        }
        assert.equal(url.pathname, path);
        return new Promise((resolve, reject) => {
          request.signal.addEventListener(
            'abort',
            () => reject(request.signal.reason),
            { once: true },
          );
          started();
        });
      },
    });
    const scan = catalog.scanChanges(identifier);
    const pending = scan.next();
    const rejected = assert.rejects(pending, { name: 'AbortError' });
    await loading;
    assert.equal((await scan.return()).done, true);
    await rejected;
  },
);
