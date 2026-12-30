import assert from 'node:assert/strict';
import test from 'node:test';
import { IcebergError } from '../../../dist/catalog/errors.js';
import { createIcebergRestHandler }
  from '../../../dist/entrypoints/server.js';
import { catalogHandlesGrantMutations } from
  '../../../dist/catalog/server/rest/transport/grants.js';
import {
  authorizeRestRequest,
  checkRestAuthorization,
  createOptions,
  createRestServerContext,
  decodePathPart,
  identifier,
  integerArray,
  jsonResponse,
  namespace,
  noContent,
  normalizedBasePath,
  parseRequestPath,
  readNamespacePath,
  string,
  stringArray,
  stringMap,
} from '../../../dist/catalog/server/rest/transport/protocol.js';

const catalog = { warehouse: '/warehouse' };
const schema = {
  type: 'struct',
  'schema-id': 0,
  fields: [{ id: 1, name: 'id', type: 'long', required: true }],
};
const request = (path = '/v1/config', method = 'GET') =>
  new Request(`http://catalog.invalid${path}`, { method });
const invalid = (run) => assert.throws(run, {
  icebergCode: 'INVALID_ARGUMENT',
});

test('validates protocol values and encoded path components', () => {
  assert.equal(string('name', 'table name'), 'name');
  for (const value of [undefined, '', 1]) {
    invalid(() => string(value, 'table name'));
  }
  assert.deepEqual(stringArray(['a', 'b'], 'names'), ['a', 'b']);
  invalid(() => stringArray('a', 'names'));
  invalid(() => stringArray(['a', 1], 'names'));
  assert.deepEqual(integerArray([1, 2], 'IDs'), [1, 2]);
  invalid(() => integerArray({}, 'IDs'));
  invalid(() => integerArray([1.5], 'IDs'));
  assert.deepEqual(stringMap({ owner: 'catalog' }, 'properties'), {
    owner: 'catalog',
  });
  invalid(() => stringMap({ owner: 1 }, 'properties'));
  assert.deepEqual(namespace(['a', 'b'], '/'), ['a', 'b']);
  invalid(() => namespace([], '/'));
  invalid(() => namespace(['a/b'], '/'));
  assert.deepEqual(identifier({ namespace: ['a'], name: 'table' }, '/'), {
    namespace: ['a'],
    name: 'table',
  });
  invalid(() => identifier({ namespace: ['a'], name: '' }, '/'));
  assert.equal(decodePathPart('a+b'), 'a b');
  assert.throws(() => decodePathPart('%XX'), {
    icebergCode: 'INVALID_ARGUMENT',
  });
  assert.deepEqual(readNamespacePath('a\u001fb', '\u001f'), ['a', 'b']);
  assert.deepEqual(readNamespacePath('a\u001fb.c', '.'), ['a', 'b', 'c']);
  invalid(() => namespace(['a\u001fb'], '.'));
  assert.throws(() => readNamespacePath('a\u001f', '\u001f'), {
    icebergCode: 'INVALID_ARGUMENT',
  });
});

test('normalizes base paths and validates server settings', () => {
  assert.equal(normalizedBasePath(undefined), '/v1');
  assert.equal(normalizedBasePath('///catalog///'), '/catalog');
  for (const basePath of ['', '/', '/catalog//v1', '/catalog/../v1']) {
    assert.throws(() => normalizedBasePath(basePath), {
      icebergCode: 'INVALID_ARGUMENT',
    });
  }

  const defaults = createRestServerContext(catalog, {});
  assert.equal(defaults.basePath, '/v1');
  assert.equal(defaults.pageSize, 100);
  assert.equal(defaults.advertised.some((e) => e.endsWith('/credentials')),
    false);
  assert.equal(defaults.idempotency, undefined);
  assert.equal(defaults.defaults['table-default.format-version'], '2');

  const configured = createRestServerContext(catalog, {
    basePath: '/api',
    prefix: '/team/iceberg/',
    namespaceSeparator: '.',
    defaultFormatVersion: 3,
    pageSize: 2,
    maxRequestBytes: 1024,
    loadStorageCredentials: async () => [],
    signStorageRequest: true,
    properties: {
      's3.remote-signing-enabled': 'false',
      'table-default.format-version': '1',
      'rest-page-size': '5',
      'api-token': 'hidden',
      safe: 'visible',
    },
    idempotency: { store: { run() {} }, keyLifetime: 'PT1.5S' },
    softDelete: { retentionMs: 1 },
  });
  assert.deepEqual(configured.prefixSegments, ['team', 'iceberg']);
  assert.equal(configured.pageSize, 2);
  assert.equal(configured.idempotency.lifetimeMs, 1500);
  assert.equal(configured.overrides.prefix, 'team/iceberg');
  assert.ok(configured.advertised.includes('GET /v1/{prefix}/namespaces'));
  assert.ok(configured.advertised.some((e) => e.endsWith('/credentials')));
  assert.ok(
    !configured.advertised.includes('GET /api/team/iceberg/namespaces'),
  );
  assert.equal(configured.defaults['table-default.format-version'], '3');
  assert.equal(configured.defaults['s3.remote-signing-enabled'], 'false');
  assert.equal(configured.defaults.safe, 'visible');
  assert.equal(configured.defaults['api-token'], undefined);

  const propertySettings = createRestServerContext(catalog, {
    properties: {
      prefix: 'property-prefix',
      'table-default.format-version': '1',
      'rest-page-size': '7',
      secret: 'hidden',
    },
    signStorageRequest: true,
  });
  assert.equal(propertySettings.prefixSegments[0], 'property-prefix');
  assert.equal(propertySettings.pageSize, 7);
  assert.equal(propertySettings.defaults['table-default.format-version'], '1');
  assert.equal(propertySettings.defaults['s3.remote-signing-enabled'], 'true');
  assert.equal(propertySettings.defaults.secret, undefined);
  assert.equal(createRestServerContext(catalog, { properties: {} })
    .defaults['table-default.format-version'], '2');

  const badSettings = [
    { prefix: 'team//bad' },
    { prefix: '../team' },
    { namespaceSeparator: '/' },
    { namespaceSeparator: '--' },
    { pageSize: 0 },
    { pageSize: 1.5 },
    { pageSize: 10_001 },
    { properties: { 'rest-page-size': 'not-a-number' } },
    { maxRequestBytes: 0 },
    { maxRequestBytes: 1.5 },
    { softDelete: false },
    { softDelete: { retentionMs: 0 } },
    { softDelete: { retentionMs: 1.5 } },
    { authorize: true },
    { allowUnauthenticated: 'yes' },
    { filterUnauthorizedListings: 1 },
    { resolvePrincipal: true },
    { idempotency: { store: {} } },
    { idempotency: { store: { run() {} }, scope: ' ' } },
    { idempotency: { store: { run() {} }, keyLifetime: 'PT0S' } },
  ];
  for (const options of badSettings) {
    assert.throws(() => createRestServerContext(catalog, options), {
      icebergCode: 'INVALID_ARGUMENT',
    });
  }
});

test('selects the source for resource grant mutations', () => {
  const authorize = Object.assign(async () => true, {
    removeResourceGrants: async () => {},
    renameResourceGrants: async () => {},
  });
  const context = (resourceGrantMutationMode, supportsAtomic, withGrants) => ({
    options: {
      resourceGrantMutationMode,
      ...(withGrants && { authorize }),
    },
    catalog: { supportsAtomicResourceGrantMutations: supportsAtomic },
  });

  assert.equal(
    catalogHandlesGrantMutations(context('authorizer', true, true)),
    false,
  );
  assert.equal(
    catalogHandlesGrantMutations(context('catalog', true, true)),
    true,
  );
  assert.throws(
    () => catalogHandlesGrantMutations(context('catalog', false, true)),
    { icebergCode: 'UNSUPPORTED_FEATURE' },
  );
  assert.equal(
    catalogHandlesGrantMutations(context(undefined, false, true)),
    false,
  );
  assert.equal(
    catalogHandlesGrantMutations(context(undefined, true, false)),
    false,
  );
});

test('reports caught errors through onError without replacing the response',
  async () => {
    const observed = [];
    const handler = createIcebergRestHandler(catalog, {
      allowUnauthenticated: true,
      onError(error, context) {
        observed.push({ error, context });
        throw new Error('observer failed');
      },
    });
    const input = request('/v1/unknown');
    const response = await handler(input);

    assert.equal(response.status, 404);
    assert.equal((await response.json()).error.type, 'NotFoundException');
    assert.equal(observed.length, 1);
    assert.ok(observed[0].error instanceof IcebergError);
    assert.equal(observed[0].context.request, input);
    assert.equal(observed[0].context.action, 'catalog.read');
  });

test('authorizes REST requests and parses prefixed routes', async () => {
  const publicContext = createRestServerContext(catalog, {
    allowUnauthenticated: true,
  });
  const actionState = { value: '' };
  assert.equal(await checkRestAuthorization(
    publicContext, request(), actionState, 'load-table',
  ), true);
  assert.equal(actionState.value, 'load-table');
  await authorizeRestRequest(
    publicContext, request(), actionState, 'load-table',
  );

  const authorized = createRestServerContext(catalog, {
    authorize: ({ action, principal }) =>
      action === 'read' && principal === 'user',
  });
  assert.equal(await checkRestAuthorization(
    authorized, request(), { value: '', principal: 'user' }, 'read',
  ), true);
  assert.equal(await checkRestAuthorization(
    authorized, request(), { value: '' }, 'read',
  ), false);
  await assert.rejects(authorizeRestRequest(
    authorized, request(), { value: '' }, 'read',
  ), { icebergCode: 'ACCESS_DENIED' });

  const accessDenied = createRestServerContext(catalog, {
    authorize() {
      throw new IcebergError('ACCESS_DENIED', 'denied');
    },
  });
  assert.equal(await checkRestAuthorization(
    accessDenied, request(), { value: '' }, 'read',
  ), false);
  await assert.rejects(checkRestAuthorization(
    createRestServerContext(catalog, {
      authorize() { throw new Error('failed'); },
    }),
    request(),
    { value: '' },
    'read',
  ), /failed/);

  const context = createRestServerContext(catalog, { prefix: 'team' });
  assert.deepEqual(parseRequestPath(context, request('/v1/config')).parts, [
    'config',
  ]);
  assert.deepEqual(parseRequestPath(
    context, request('/v1/oauth/tokens', 'POST'),
  ).parts, ['oauth', 'tokens']);
  assert.deepEqual(parseRequestPath(
    context, request('/v1/team/namespaces/a+b'),
  ).parts, ['namespaces', 'a b']);
  assert.deepEqual(parseRequestPath(context, request('/v1/team')).parts, []);
  assert.deepEqual(parseRequestPath(
    createRestServerContext(catalog, {}), request('/v1'),
  ).parts, []);
  assert.throws(() => parseRequestPath(context, request('/v2/config')), {
    icebergCode: 'CATALOG_NOT_FOUND',
  });
  assert.throws(() => parseRequestPath(context, request('/v1/wrong')), {
    icebergCode: 'CATALOG_NOT_FOUND',
  });
  assert.throws(() => parseRequestPath(context, request('/v1/team/%XX')), {
    icebergCode: 'INVALID_ARGUMENT',
  });
});

test('creates table options and serializes protocol responses', async () => {
  const context = createRestServerContext(catalog, {});
  const basic = createOptions({ schema }, context);
  assert.equal(basic.options.formatVersion, 2);
  assert.equal(basic.options.properties, undefined);
  assert.equal(basic.options.partitionSpec, undefined);
  assert.equal(basic.options.sortOrder, undefined);

  const configured = createOptions({
    schema,
    properties: { 'format-version': '3', owner: 'test' },
    'partition-spec': {
      'spec-id': 0,
      fields: [{
        'source-id': 1,
        'field-id': 1000,
        name: 'id',
        transform: 'identity',
      }],
    },
    'write-order': {
      'order-id': 0,
      fields: [{
        'source-id': 1,
        transform: 'identity',
        direction: 'asc',
        'null-order': 'nulls-first',
      }],
    },
    location: 'file:///warehouse/table',
  }, context);
  assert.equal(configured.options.formatVersion, 3);
  assert.deepEqual(configured.options.properties, {
    'format-version': '3', owner: 'test',
  });
  assert.equal(configured.options.partitionSpec.fields[0]['field-id'], 1000);
  assert.equal(configured.options.sortOrder.fields[0].direction, 'asc');
  assert.equal(configured.options.location, 'file:///warehouse/table');

  invalid(() => createOptions({ schema, properties: { owner: 1 } }, context));
  invalid(() => createOptions({ schema, location: 1 }, context));
  assert.throws(
    () => createOptions({ schema, 'partition-spec': {} }, context),
    { icebergCode: 'INVALID_ARGUMENT' },
  );
  assert.throws(() => createOptions({ schema, 'write-order': {} }, context), {
    icebergCode: 'INVALID_ARGUMENT',
  });

  const response = jsonResponse({ name: 'table' }, 201, { etag: 'v1' });
  assert.equal(response.status, 201);
  assert.equal(response.headers.get('cache-control'), 'no-store');
  assert.equal(response.headers.get('etag'), 'v1');
  assert.deepEqual(await response.json(), { name: 'table' });
  assert.equal(noContent().status, 204);
});
