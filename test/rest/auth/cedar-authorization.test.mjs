import assert from 'node:assert/strict';
import { test } from 'node:test';
import { createIcebergRestCedarAuthorizer } from
  '../../../dist/entrypoints/server.js';

const string = { type: 'String' };

function record(attributes) {
  return { type: 'Record', attributes };
}

function schema() {
  return {
    Iceberg: {
      entityTypes: {
        Role: { shape: record({}) },
        Principal: {
          memberOfTypes: ['Role'],
          shape: record({
            attributes: record({
              department: { ...string, required: false },
            }),
          }),
        },
        Resource: {
          memberOfTypes: ['Resource'],
          shape: record({
            kind: string,
            catalogId: string,
            namespace: { type: 'Set', element: string },
            name: string,
            attributes: record({
              classification: { ...string, required: false },
            }),
          }),
        },
      },
      actions: {
        authorize: {
          appliesTo: {
            principalTypes: ['Principal'],
            resourceTypes: ['Resource'],
            context: record({
              operation: string,
              method: string,
              path: string,
              region: string,
            }),
          },
        },
      },
    },
  };
}

const policies = `
  permit(
    principal in Iceberg::Role::"admin",
    action == Iceberg::Action::"authorize",
    resource is Iceberg::Resource
  ) when {
    principal.attributes has department &&
    principal.attributes.department == "analytics" &&
    resource.kind == "table" &&
    resource.attributes has classification &&
    resource.attributes.classification == "internal" &&
    context.operation == "table.read" &&
    context.method == "GET" &&
    context.region == "eu"
  };
`;

function request(options = {}) {
  const url = new URL(
    'https://catalog.invalid/v1/namespaces/analytics/' + 'tables/events',
  );
  if (options.user) {
    url.searchParams.set('user', options.user);
  }
  return new Request(url, {
    method: options.method ?? 'GET',
  });
}

function authorizationContext(options = {}) {
  return {
    request: request(options),
    action: options.action ?? 'table.read',
    ...(options.principal && { principal: options.principal }),
    ...(options.namespace && { namespace: options.namespace }),
    ...(options.identifier !== false && {
      identifier: options.identifier ?? {
        namespace: ['analytics', 'gold'],
        name: 'events',
      },
    }),
  };
}

function hasCode(code) {
  return (error) => error?.icebergCode === code;
}

test('Cedar authorizer evaluates scoped roles and records decisions',
  async () => {
    const events = [];
    let principalAttributes = { department: 'analytics' };
    let resourceAttributes = { classification: 'internal' };
    let contextAttributes = { region: 'eu' };
    const resolvePrincipal = (requestValue) =>
      new URL(requestValue.url).searchParams.get('user') === 'missing'
        ? undefined
        : {
          id: new URL(requestValue.url).searchParams.get('user') ?? 'user03',
          roles: ['admin', 'admin'],
        };
    const authorizer = await createIcebergRestCedarAuthorizer({
      catalogId: 'catalog-1',
      schema: schema(),
      policies: [policies],
      resolvePrincipal,
      resolvePrincipalAttributes: () => principalAttributes,
      resolveResourceAttributes: () => resourceAttributes,
      resolveContext: () => contextAttributes,
      auditStore: { record: async (event) => events.push(event) },
    });
    assert.equal(authorizer.resolvePrincipal, resolvePrincipal);

    assert.equal(await authorizer(authorizationContext()), true);
    assert.equal(events[0].catalogId, 'catalog-1');
    assert.equal(events[0].principal.id, 'user03');
    assert.deepEqual(events[0].principal.roles, ['admin']);
    assert.equal(events[0].outcome, 'allowed');
    assert.deepEqual(events[0].resources, [
      { type: 'catalog' },
      { type: 'namespace', namespace: ['analytics'] },
      { type: 'namespace', namespace: ['analytics', 'gold'] },
      {
        type: 'table',
        identifier: {
          namespace: ['analytics', 'gold'],
          name: 'events',
        },
      },
    ]);

    assert.equal(await authorizer(authorizationContext({
      principal: { id: 'user06', roles: ['reader'] },
    })), false);
    assert.equal(events[1].principal.id, 'user06');
    assert.equal(events[1].outcome, 'denied');
    assert.equal(await authorizer(authorizationContext({
      action: 'table.write',
    })), false);
    assert.equal(events[2].outcome, 'denied');

    assert.equal(await authorizer(authorizationContext({
      action: 'view.read',
    })), false);
    assert.equal(events[3].resources.at(-1).type, 'view');
    assert.equal(await authorizer(authorizationContext({
      action: 'function.invoke',
      identifier: false,
      namespace: ['analytics'],
    })), false);
    assert.deepEqual(events[4].resources.at(-1), {
      type: 'namespace',
      namespace: ['analytics'],
    });

    principalAttributes = { department: 'sales' };
    assert.equal(await authorizer(authorizationContext()), false);
    principalAttributes = { department: 'analytics' };
    resourceAttributes = { classification: 'public' };
    assert.equal(await authorizer(authorizationContext()), false);
    resourceAttributes = { classification: 'internal' };
    contextAttributes = { region: 'us' };
    assert.equal(await authorizer(authorizationContext()), false);
    assert.deepEqual(events.slice(4).map(({ outcome }) => outcome), [
      'denied', 'denied', 'denied', 'denied',
    ]);

    await assert.rejects(authorizer(authorizationContext({ user: 'missing' })),
      hasCode('AUTHENTICATION_FAILED'));
    assert.equal(events.length, 8);
  },
);

test('Cedar authorizer validates policies and bounds attribute input',
  async () => {
    const base = {
      catalogId: 'catalog-1',
      schema: schema(),
      policies: [policies],
      resolvePrincipal: () => ({ id: 'user03', roles: ['admin'] }),
    };
    const invalidOptions = [
      null,
      {},
      { ...base, catalogId: '' },
      { ...base, resolvePrincipal: undefined },
      { ...base, policies: '' },
      { ...base, policies: [] },
      { ...base, policies: [''] },
      { ...base, policies: 'permit(' },
      { ...base, schema: { Iceberg: {} } },
    ];
    for (const options of invalidOptions) {
      await assert.rejects(
        createIcebergRestCedarAuthorizer(options),
        hasCode('INVALID_ARGUMENT'),
      );
    }

    const events = [];
    let attributes = { department: 'analytics' };
    let resource = { classification: 'internal' };
    let requestContext = { region: 'eu' };
    const authorizer = await createIcebergRestCedarAuthorizer({
      ...base,
      resolvePrincipalAttributes: () => attributes,
      resolveResourceAttributes: () => resource,
      resolveContext: () => requestContext,
      auditStore: { record: async (event) => events.push(event) },
    });
    const value = authorizationContext();
    const failures = [
      [{}, [], { region: 'eu' }, 'INVALID_ARGUMENT'],
      [{ department: Number.MAX_SAFE_INTEGER + 1 },
        { classification: 'internal' }, { region: 'eu' }, 'INVALID_ARGUMENT'],
      [{ department: 'analytics', nested: new Date() },
        { classification: 'internal' }, { region: 'eu' }, 'INVALID_ARGUMENT'],
      [{ department: 'analytics', nested: cyclicRecord() },
        { classification: 'internal' }, { region: 'eu' }, 'INVALID_ARGUMENT'],
      [deepRecord(), { classification: 'internal' }, { region: 'eu' },
        'DATA_SIZE_LIMIT'],
      [manyAttributes(), { classification: 'internal' }, { region: 'eu' },
        'DATA_SIZE_LIMIT'],
      [{ department: 'analytics' }, { classification: 'internal' },
        { region: 'eu', large: 'x'.repeat(65_000) }, 'DATA_SIZE_LIMIT'],
    ];
    for (const failure of failures) {
      const [principalValue, resourceValue, contextValue, code] = failure;
      attributes = principalValue;
      resource = resourceValue;
      requestContext = contextValue;
      await assert.rejects(authorizer(value), hasCode(code));
    }
    assert.deepEqual(events.map(({ outcome }) => outcome),
      Array(failures.length).fill('error'));
  },
);

function cyclicRecord() {
  const value = {};
  value.self = value;
  return value;
}

function deepRecord() {
  const value = {};
  let nested = value;
  for (let depth = 0; depth < 13; depth += 1) {
    nested.child = {};
    nested = nested.child;
  }
  return value;
}

function manyAttributes() {
  return Object.fromEntries(
    Array.from({ length: 1025 }, (_, index) => [`attribute-${index}`, 'value']),
  );
}
