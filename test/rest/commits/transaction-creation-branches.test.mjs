import assert from 'node:assert/strict';
import test from 'node:test';
import {
  createMetadata,
  RestCatalog,
  parseIcebergJson,
  stringifyIcebergJson,
} from '../../../dist/index.js';
import { localFileIO } from '../../../dist/entrypoints/storage.js';

const id = { namespace: ['events'], name: 'records' };
const location = 'file:///tmp/iceberg-transaction-creation';
const schema = {
  type: 'struct',
  'schema-id': 0,
  fields: [{ id: 1, name: 'id', type: 'long', required: true }],
};
const response = (body, status = 200) => new Response(
  stringifyIcebergJson(body),
  { status },
);

test('rejects v2 runtime transforms and pre-aborted transaction operations',
  async () => {
    const catalog = await RestCatalog.connect('https://catalog.invalid', {
      async fetch() {
        return response({});
      },
    });
    await assert.rejects(
      catalog.createTable(id, schema, {
        formatVersion: 2,
        transformResolver: () => undefined,
      }),
      { icebergCode: 'UNSUPPORTED_FEATURE' },
    );

    const reason = new Error('stop before dispatch');
    const signal = AbortSignal.abort(reason);
    await assert.rejects(
      catalog.createTable(id, schema, { signal }),
      (error) => error === reason,
    );
    await assert.rejects(
      catalog.createTransaction(id, { schema }, () => {}, { signal }),
      (error) => error === reason,
    );
    await assert.rejects(
      catalog.replaceTransaction(id, { schema }, () => {}, { signal }),
      (error) => error === reason,
    );
    await assert.rejects(
      catalog.transaction(id, () => {}, { signal }),
      (error) => error === reason,
    );
  },
);

test('validates replacement locations and falls back to a staged create on 404',
  async () => {
    const current = createMetadata(
      's3://warehouse/events/records',
      schema,
      { formatVersion: 2 },
    );
    const metadataLocation = current.location + '/metadata/v1.json';
    const validation = await RestCatalog.connect('https://catalog.invalid', {
      async fetch(url) {
        return url.pathname === '/v1/config'
          ? response({})
          : response({
            metadata: current,
            'metadata-location': metadataLocation,
          });
      },
    });
    await assert.rejects(
      validation.replaceTransaction(
        id,
        { schema, location: 'relative/table' },
        () => assert.fail('invalid location reached transaction work'),
      ),
      { icebergCode: 'INVALID_ARGUMENT' },
    );

    const stagedMetadata = createMetadata(location, schema, {
      formatVersion: 2,
    });
    const missingId = { namespace: ['events'], name: 'new-table' };
    const stop = new Error('stop staged create after callback');
    const catalog = await RestCatalog.connect('https://catalog.invalid', {
      fileIO: () => localFileIO,
      async fetch(url, request) {
        if (url.pathname === '/v1/config') {
          return response({});
        }
        if (request.method === 'GET') {
          return response({
            error: { type: 'NoSuchTableException', message: 'not found' },
          }, 404);
        }
        assert.equal(url.pathname, '/v1/namespaces/events/tables');
        const body = parseIcebergJson(request.body);
        assert.equal(body.name, missingId.name);
        assert.equal(body['stage-create'], true);
        return response({ metadata: stagedMetadata });
      },
    });
    await assert.rejects(
      catalog.createOrReplaceTransaction(missingId, { schema }, () => {
        throw stop;
      }),
      (error) => error === stop,
    );
  },
);
