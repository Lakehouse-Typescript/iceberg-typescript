import assert from 'node:assert/strict';
import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import {
  createMetadata,
  RestCatalog,
  RestCatalogError,
  stringifyIcebergJson,
} from '../../../dist/index.js';
import { localFileIO } from '../../../dist/entrypoints/storage.js';
import {
  snapshotWriteAttempt,
  writableRestStorage,
} from '../../../dist/catalog/rest/catalog/publication.js';

const id = { namespace: ['ns'], name: 'table' };
const location = 'file:///tmp/iceberg-publication-branches';
const schema = {
  type: 'struct',
  'schema-id': 0,
  fields: [{ id: 1, name: 'id', type: 'long', required: true }],
};
const metadataLocation = location + '/metadata/v1.json';
const envelope = (metadata) => ({
  metadata,
  'metadata-location': metadataLocation,
});
const response = (body) => new Response(stringifyIcebergJson(body));

test('validates writable storage and committed metadata locations', () => {
  assert.equal(
    writableRestStorage(localFileIO, 'writable required'),
    localFileIO,
  );
  assert.throws(
    () => writableRestStorage({ read: async () => new Uint8Array() },
      'writable required'),
    { icebergCode: 'UNSUPPORTED_FEATURE' },
  );

  const metadata = createMetadata(location, schema, { formatVersion: 2 });
  assert.throws(
    () => snapshotWriteAttempt({ metadata, config: {}, storageCredentials: [] },
      'main', undefined, false),
    { icebergCode: 'INVALID_RESPONSE' },
  );
});

test('retries a v2 staged-root publication only after sequence advancement',
  async () => {
    const initialMetadata = createMetadata(location, schema, {
      formatVersion: 2,
    });
    let refreshedMetadata = {
      ...initialMetadata,
      'last-sequence-number': 1n,
    };
    const catalog = await RestCatalog.connect('https://catalog.invalid', {
      async fetch(url) {
        if (url.pathname === '/v1/config') {
          return response({});
        }
        return response(envelope(refreshedMetadata));
      },
    });
    const initial = {
      metadata: initialMetadata,
      metadataLocation,
      config: {},
      storageCredentials: [],
    };
    const error = new RestCatalogError(
      400,
      'ValidationException',
      'Invalid snapshot with sequence number 3 greater than ' +
        'last sequence number 0',
    );
    const attempts = [];
    const result = await catalog.retrySnapshotPublication(
      id,
      initial,
      async () => true,
      async (_current, attempt) => attempt,
      async (current, attempt) => {
        attempts.push(attempt);
        if (attempt === 0) {
          throw error;
        }
        return current;
      },
      undefined,
      () => true,
      { resolveSpecs: true },
    );
    assert.deepEqual(attempts, [0, 1]);
    assert.equal(result.metadata['last-sequence-number'], 1n);

    refreshedMetadata = initialMetadata;
    attempts.length = 0;
    await assert.rejects(
      catalog.retrySnapshotPublication(
        id,
        initial,
        async () => true,
        async (_current, attempt) => attempt,
        async (_current, attempt) => {
          attempts.push(attempt);
          throw error;
        },
        undefined,
        () => true,
      ),
      (caught) => caught === error,
    );
    assert.deepEqual(attempts, [0]);

    refreshedMetadata = createMetadata(location, schema, {
      formatVersion: 1,
    });
    await assert.rejects(
      catalog.retrySnapshotPublication(
        id,
        initial,
        async () => true,
        async (_current, attempt) => attempt,
        async () => {
          throw error;
        },
        undefined,
        () => true,
      ),
      (caught) => caught === error,
    );
  },
);

test('does not retry a publication error already recorded during preparation',
  async () => {
    const metadata = createMetadata(location, schema, { formatVersion: 2 });
    const table = {
      metadata,
      metadataLocation,
      config: {},
      storageCredentials: [],
    };
    const catalog = await RestCatalog.connect('https://catalog.invalid', {
      async fetch(url) {
        return url.pathname === '/v1/config'
          ? response({})
          : response(envelope(metadata));
      },
    });
    const error = new RestCatalogError(
      409, 'CommitFailedException', 'conflict',
    );
    const control = {
      signal: undefined,
      failedBeforeCommit: (caught) => caught === error,
    };
    let attempts = 0;
    await assert.rejects(
      catalog.retrySnapshotPublication(
        id,
        table,
        async () => true,
        async () => ({}),
        async () => {
          attempts++;
          throw error;
        },
        control,
      ),
      (caught) => caught === error,
    );
    assert.equal(attempts, 1);
  },
);

test('rejects invalid snapshot publication guards before writing files',
  async () => {
    const catalog = await RestCatalog.connect('https://catalog.invalid', {
      async fetch(url) {
        return url.pathname === '/v1/config' ? response({}) : response({});
      },
    });
    const noUuid = createMetadata(location, schema, { formatVersion: 2 });
    delete noUuid['table-uuid'];
    const aborted = new Error('publication cancelled');
    await assert.rejects(
      catalog.publishSnapshot(
        id,
        { metadata: noUuid, config: {}, storageCredentials: [] },
        undefined,
        'main',
        localFileIO,
        { groups: [], removed: [], summary: { operation: 'append' } },
        { kms: undefined, encryption: undefined, constraintsChecked: true },
        { signal: AbortSignal.abort(aborted) },
      ),
      (caught) => caught === aborted,
    );
    await assert.rejects(
      catalog.publishSnapshot(
        id,
        { metadata: noUuid, config: {}, storageCredentials: [] },
        undefined,
        'main',
        localFileIO,
        { groups: [], removed: [], summary: { operation: 'append' } },
        { kms: undefined, encryption: undefined, constraintsChecked: true },
      ),
      { icebergCode: 'INVALID_METADATA' },
    );

    const guarded = await RestCatalog.connect('https://catalog.invalid', {
      metadataLocationGuard: () => ({ type: 'test-pointer' }),
      async fetch(url) {
        return url.pathname === '/v1/config' ? response({}) : response({});
      },
    });
    const v4 = createMetadata(location, schema, { formatVersion: 4 });
    await assert.rejects(
      guarded.publishSnapshot(
        id,
        { metadata: v4, config: {}, storageCredentials: [] },
        undefined,
        'main',
        localFileIO,
        { groups: [], removed: [], summary: { operation: 'append' } },
        { kms: undefined, encryption: undefined, constraintsChecked: true },
      ),
      { icebergCode: 'INVALID_RESPONSE' },
    );
  },
);

test('wires guarded commits and records transaction metrics', async () => {
  const metadata = createMetadata(location, schema, { formatVersion: 2 });
  const guardErrors = [
    [undefined, 's3://warehouse/table', 'UNSUPPORTED_FEATURE'],
    [() => ({ type: '  ' }), 's3://warehouse/table', 'INVALID_ARGUMENT'],
    [() => ({ type: 'test-pointer' }), '  ', 'INVALID_ARGUMENT'],
  ];
  for (const [metadataLocationGuard, expectedMetadataLocation, code]
    of guardErrors) {
    const catalog = await RestCatalog.connect('https://catalog.invalid', {
      ...(metadataLocationGuard && { metadataLocationGuard }),
      async fetch(url) {
        return url.pathname === '/v1/config'
          ? response({})
          : response(envelope(metadata));
      },
    });
    await assert.rejects(
      catalog.commitTable({
        identifier: id,
        requirements: [],
        updates: [],
        expectedMetadataLocation,
      }),
      { icebergCode: code },
    );
  }

  let requestBody;
  const direct = await RestCatalog.connect('https://catalog.invalid', {
    async fetch(url, request) {
      if (url.pathname === '/v1/config') {
        return response({});
      }
      requestBody = JSON.parse(request.body);
      return response(envelope(metadata));
    },
  });
  await direct.commitTable({
    identifier: id,
    requirements: [],
    updates: [{ action: 'add-schema', schema }],
  });
  assert.equal(requestBody.updates[0].action, 'add-schema');
  assert.equal(requestBody.updates[0].schema.fields[0].id, 1);

  const metrics = await RestCatalog.connect('https://catalog.invalid', {
    properties: { 'rest-metrics-reporting-enabled': 'true' },
    async fetch(url) {
      if (url.pathname === '/v1/config') {
        return response({ endpoints: [
          'POST /v1/{prefix}/namespaces/{namespace}/tables/{table}/metrics',
          'POST /v1/{prefix}/transactions/commit',
        ] });
      }
      assert.equal(url.pathname, '/v1/transactions/commit');
      return new Response(null, { status: 204 });
    },
  });
  await assert.rejects(metrics.commitTransaction([]), {
    icebergCode: 'INVALID_ARGUMENT',
  });
  await metrics.commitTransaction([{
    identifier: id,
    requirements: [],
    updates: [],
  }]);
});

test('runs snapshot preparation without a write controller', async (t) => {
  const directory = await mkdtemp(join(tmpdir(), 'iceberg-rest-publish-'));
  t.after(() => rm(directory, { recursive: true, force: true }));
  const root = `file://${directory}`;
  const metadata = createMetadata(root, schema, {
    formatVersion: 2,
    properties: { 'commit.status-check.num-retries': '0' },
  });
  const catalog = await RestCatalog.connect('https://catalog.invalid', {
    async fetch(url) {
      if (url.pathname === '/v1/config') {
        return response({});
      }
      throw new Error('stop after snapshot preparation');
    },
  });
  await assert.rejects(
    catalog.publishSnapshot(
      id,
      { metadata, metadataLocation, config: {}, storageCredentials: [] },
      undefined,
      'main',
      localFileIO,
      { groups: [], removed: [], summary: { operation: 'append' } },
      { kms: undefined, encryption: undefined, constraintsChecked: true },
    ),
  );
});
