import assert from 'node:assert/strict';
import { mkdtemp, rm, stat } from 'node:fs/promises';
import { createServer } from 'node:http';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import {
  IcebergTable, RestCatalog, parseIcebergJson, stringifyIcebergJson,
} from '../../../dist/index.js';
import { LocalTable } from '../../../dist/entrypoints/table.js';
import { relativizeMetadataPath } from '../../../dist/metadata/location.js';

const schema = {
  type: 'struct',
  'schema-id': 0,
  fields: [
    { id: 1, name: 'id', type: 'int', required: true },
    { id: 2, name: 'value', type: 'int', required: false },
  ],
};
const tableEndpoint = '/v1/{prefix}/namespaces/{namespace}/tables/{table}';
const identifier = { namespace: ['test'], name: 'events' };
const capability = { 'scan-planning-v4-column-files': 'true' };

async function startServer(t, handle) {
  const server = createServer(async (request, response) => {
    try {
      response.setHeader('content-type', 'application/json');
      response.end(stringifyIcebergJson(await handle(request)));
    } catch (error) {
      response.statusCode = 500;
      response.end(stringifyIcebergJson({ error: { message: error.message } }));
    }
  });
  await new Promise((resolve) => server.listen(0, '127.0.0.1', resolve));
  t.after(() => new Promise((resolve) => {
    server.close(resolve);
    server.closeAllConnections();
  }));
  return `http://127.0.0.1:${server.address().port}`;
}

async function scanTasks(state) {
  const table = IcebergTable.fromMetadataJson(
    stringifyIcebergJson(state.metadata), state['metadata-location'],
  );
  const relative = (path) =>
    relativizeMetadataPath(state.metadata.location, path);
  const deletes = [];
  const tasks = [];
  for (const task of await table.planFiles()) {
    const references = [];
    for (const { file } of task.deletes) {
      assert.equal(file.format, 'PUFFIN');
      const { size } = await stat(new URL(file.path), { bigint: true });
      references.push(deletes.length);
      deletes.push({
        content: 'position-deletes',
        'file-path': relative(file.path),
        'file-format': file.format,
        'file-size-in-bytes': size,
        'record-count': file.recordCount,
        'spec-id': task.specId,
        partition: [],
        'referenced-data-file': relative(file.referencedDataFile),
        'content-offset': file.contentOffset,
        'content-size-in-bytes': file.contentSize,
      });
    }
    tasks.push({
      'data-sequence-number': task.dataSequenceNumber,
      'delete-file-references': references,
      'data-file': {
        content: 'data',
        'file-path': relative(task.file.path),
        'file-format': task.file.format,
        'file-size-in-bytes': task.file.fileSize,
        'record-count': task.file.recordCount,
        'spec-id': task.specId,
        partition: [],
        'first-row-id': task.file.firstRowId,
        'column-files': (task.file.columnFiles ?? []).map((column) => ({
          location: relative(column.location),
          'file-format': column.fileFormat,
          'field-ids': column.fieldIds,
          'file-size-in-bytes': column.fileSize,
        })),
      },
    });
  }
  return {
    status: 'completed',
    'file-scan-tasks': tasks,
    'delete-files': deletes,
  };
}

async function publish(state, request) {
  const body = parseIcebergJson(await new Response(request).text());
  assert.deepEqual(
    body.requirements.find((rule) => rule.type === 'test-metadata-pointer'),
    { type: 'test-metadata-pointer', location: state['metadata-location'] },
  );
  const metadata = structuredClone(state.metadata);
  const added = body.updates.find((update) => update.action === 'add-snapshot');
  const snapshot = added.snapshot;
  const id = snapshot['snapshot-id'];
  assert.equal(
    body.updates.find((update) => update.action === 'set-snapshot-ref')
      ['snapshot-id'],
    id,
  );
  metadata.snapshots.push(snapshot);
  metadata.refs.main['snapshot-id'] = id;
  metadata['current-snapshot-id'] = id;
  metadata['last-sequence-number'] = snapshot['sequence-number'];
  metadata['last-updated-ms'] = snapshot['timestamp-ms'];
  metadata['next-row-id'] = snapshot['first-row-id'] + snapshot['added-rows'];
  state.metadata = metadata;
  state['metadata-location'] = metadata.location + '/metadata/http.json';
  return state;
}

test('publishes guarded v4 column updates and scans the HTTP server plan', async (t) => {
  const directory = await mkdtemp(join(tmpdir(), 'iceberg-v4-http-'));
  t.after(() => rm(directory, { recursive: true, force: true }));
  let table = await LocalTable.create(directory, schema, {
    formatVersion: 4,
    constraints: [{
      type: 'unique', name: 'unique_id', enforced: true, 'field-ids': [1],
    }],
  });
  table = await table.append([{ id: 1, value: 10 }, { id: 2, value: 20 }]);
  const [{ file }] = await table.planFiles();
  table = await table.deletePositions([{ path: file.path, position: 1n }]);
  const state = {
    metadata: table.metadata,
    'metadata-location': table.metadataLocation,
    config: capability,
  };
  let plans = 0;
  const url = await startServer(t, (request) => {
    const { pathname } = new URL(request.url, 'http://localhost');
    if (pathname === '/v1/config') {
      return { endpoints: [
        `GET ${tableEndpoint}`, `POST ${tableEndpoint}`,
        `POST ${tableEndpoint}/plan`,
      ] };
    }
    if (pathname.endsWith('/plan')) {
      plans++;
      return scanTasks(state);
    }
    return request.method === 'GET' ? state : publish(state, request);
  });
  const catalog = await RestCatalog.connect(url, {
    allowLocalFileIO: true,
    metadataLocationGuard: (location) =>
      ({ type: 'test-metadata-pointer', location }),
  });
  await catalog.updateWhere(identifier, { op: 'eq', column: 'id', value: 1 },
    { value: 99 }, { columnFiles: true });
  assert.deepEqual(state.metadata.snapshots.at(-1)['constraint-statuses'],
    { validated: [1] });
  assert.deepEqual(await Array.fromAsync(catalog.scan(identifier)),
    [{ id: 1, value: 99 }]);
  assert.equal(plans, 1);
  assert.deepEqual(await Array.fromAsync(
    catalog.scan(identifier, { verifyManifests: true }),
  ), [{ id: 1, value: 99 }]);
  await assert.rejects(Array.fromAsync(catalog.scan(identifier, {
    planning: 'server', verifyManifests: true,
  })), /Manifest verification requires client planning/);
  assert.equal(plans, 1);
});
