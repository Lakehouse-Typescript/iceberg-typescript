import assert from 'node:assert/strict';
import { test } from 'node:test';
import { planViewReplacement } from '../../../dist/catalog/rest/view.js';
import {
  routeViewNamespace,
} from '../../../dist/catalog/server/rest/table/views.js';
import {
  parseViewMetadataObject,
  parseViewVersion,
} from '../../../dist/catalog/view.js';
import { stringifyIcebergJson } from '../../../dist/index.js';

const viewSchema = {
  type: 'struct',
  'schema-id': 0,
  fields: [{ id: 1, name: 'id', type: 'long', required: true }],
};

const viewMetadata = parseViewMetadataObject({
  'view-uuid': '8f775f42-880d-4b03-a637-27ca3ab067c1',
  'format-version': 1,
  location: 'file:///warehouse/views/sample',
  schemas: [viewSchema],
  'current-version-id': 1,
  versions: [{
    'version-id': 1,
    'schema-id': 0,
    'timestamp-ms': 1n,
    summary: {},
    representations: [{ type: 'sql', dialect: 'spark', sql: 'SELECT id' }],
    'default-namespace': ['analytics'],
  }],
  'version-log': [{ 'timestamp-ms': 1n, 'version-id': 1 }],
});

test('REST view commits resolve the last-added-schema sentinel', async () => {
  const id = { namespace: ['analytics'], name: 'sample' };
  const changedSchema = {
    ...viewSchema,
    fields: [
      ...viewSchema.fields,
      { id: 2, name: 'label', type: 'string', required: false },
    ],
  };
  const plan = planViewReplacement(id, viewMetadata, {
    schema: changedSchema,
    representations: [{
      type: 'sql',
      dialect: 'spark',
      sql: 'SELECT id, label',
    }],
    properties: {},
  });
  const addVersion = plan.updates.find(
    (update) => update.action === 'add-view-version',
  );
  assert.equal(addVersion['view-version']['schema-id'], -1);
  assert.throws(
    () => parseViewVersion(addVersion['view-version']),
    /Invalid view schema ID -1/,
  );

  let committed;
  const metadataLocation = 'file:///warehouse/views/sample/metadata.json';
  const context = {
    catalog: {
      async loadView() {
        return { metadata: viewMetadata, metadataLocation };
      },
      async commitViewMetadata({ metadata }) {
        committed = metadata;
        return { metadata, metadataLocation };
      },
    },
    options: { allowUnauthenticated: true },
    basePath: '/v1',
    prefixSegments: [],
    separator: '.',
    pageSize: 10,
    maxRequestBytes: 1024 * 1024,
    defaults: {},
    overrides: {},
    advertised: [],
    scanPlanBatchSize: 10,
    scanPlanLifetimeMs: 60_000,
  };
  const url = new URL(
    'http://catalog.invalid/v1/namespaces/analytics/views/sample',
  );
  const request = new Request(url, {
    method: 'POST',
    headers: { 'content-type': 'application/json' },
    body: stringifyIcebergJson({
      requirements: [{
        type: 'assert-view-uuid',
        uuid: viewMetadata['view-uuid'],
      }],
      updates: plan.updates,
    }),
  });
  const response = await routeViewNamespace(
    context,
    request,
    url,
    'POST',
    id.namespace,
    ['views', id.name],
    { value: '' },
  );

  assert.equal(response.status, 200);
  assert.equal(committed.schemas[1]['schema-id'], 1);
  assert.equal(committed.versions[1]['schema-id'], 1);
  assert.equal(committed['current-version-id'], 2);
});
