import assert from 'node:assert/strict';
import test from 'node:test';
import {
  createMetadata,
  RestCatalog,
  stringifyIcebergJson,
} from '../../dist/index.js';

const identifier = { namespace: ['events'], name: 'records' };
const location = 'file:///warehouse/events/records';
const idField = { id: 1, name: 'id', type: 'long', required: true };
const unknown = { id: 2, name: 'future', type: 'unknown', required: false };
const schemaWith = (field) => ({
  type: 'struct', 'schema-id': 0, fields: [idField, field],
});
const schema = schemaWith(unknown);

async function catalogWithRequests() {
  const requests = [];
  const metadata = createMetadata(location, schema, { formatVersion: 3 });
  const catalog = await RestCatalog.connect('https://catalog.invalid', {
    async fetch(_url, request) {
      if (request.method === 'GET') {
        return Response.json({});
      }
      requests.push(JSON.parse(request.body));
      return new Response(stringifyIcebergJson({
        metadata, 'metadata-location': location + '/metadata/v1.json',
      }));
    },
  });
  return { catalog, requests };
}

test('rejects invalid unknown fields before REST creation or schema commits',
  async () => {
    const { catalog, requests } = await catalogWithRequests();
    const fields = [
      { ...unknown, required: true },
      { ...unknown, 'initial-default': false },
      { ...unknown, 'write-default': 0 },
      {
        ...unknown, type: {
          type: 'struct', fields: [{ ...unknown, id: 3, required: true }],
        },
      },
      {
        ...unknown, type: {
          type: 'list', 'element-id': 3,
          element: 'unknown', 'element-required': true,
        },
      },
      {
        ...unknown, type: {
          type: 'map', 'key-id': 3, key: 'unknown',
          'value-id': 4, value: 'string', 'value-required': false,
        },
      },
      {
        ...unknown, type: {
          type: 'map', 'key-id': 3, key: 'string',
          'value-id': 4, value: 'unknown', 'value-required': true,
        },
      },
    ];
    for (const field of fields) {
      const invalid = schemaWith(field);
      const change = {
        identifier, requirements: [],
        updates: [{ action: 'add-schema', schema: invalid }],
      };
      await assert.rejects(catalog.createTable(identifier, invalid, {
        formatVersion: 3,
      }), { icebergCode: 'INVALID_METADATA' });
      await assert.rejects(catalog.commitTable(change), {
        icebergCode: 'INVALID_METADATA',
      });
      await assert.rejects(catalog.commitTransaction([change]), {
        icebergCode: 'INVALID_METADATA',
      });
    }
    await assert.rejects(catalog.createTable(identifier, schema, {
      formatVersion: 2,
    }), { icebergCode: 'UNSUPPORTED_FEATURE' });
    assert.equal(requests.length, 0);
  },
);

test('sends optional unknown fields with null defaults', async () => {
  const { catalog, requests } = await catalogWithRequests();
  const valid = schemaWith({
    ...unknown, 'initial-default': null, 'write-default': null,
  });
  await catalog.createTable(identifier, valid, { formatVersion: 3 });
  await catalog.commitTable({
    identifier, requirements: [],
    updates: [{ action: 'add-schema', schema: valid }],
  });
  assert.equal(requests.length, 2);
  assert.equal(requests[0].schema.fields[1].type, 'unknown');
  assert.equal(requests[1].updates[0].schema.fields[1].type, 'unknown');
});
