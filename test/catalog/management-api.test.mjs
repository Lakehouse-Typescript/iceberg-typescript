import assert from 'node:assert/strict';
import { test } from 'node:test';
import { createIcebergRestManagementHandler } from
  '../../dist/entrypoints/server.js';

const base = 'http://catalog.invalid/management/v1';
const projectId = '10000000-0000-4000-8000-000000000001';
const secondProjectId = '10000000-0000-4000-8000-000000000002';
const warehouseId = '20000000-0000-4000-8000-000000000001';
const secondWarehouseId = '20000000-0000-4000-8000-000000000002';
const auditId = '30000000-0000-4000-8000-000000000001';

function project(id, name) {
  return { id, name, createdAt: 1 };
}

function warehouse(id, project, name, status = 'active') {
  return {
    id,
    projectId: project,
    name,
    status,
    storageLocation: 's3://warehouse/' + id,
    catalogName: id,
    createdAt: 1,
  };
}

function request(path, options = {}) {
  const method = options.method ?? 'GET';
  const headers = new Headers(options.headers);
  const init = { method, headers };
  if (options.body !== undefined) {
    headers.set('content-type', 'application/json');
    init.body = JSON.stringify(options.body);
  }
  return new Request(base + path, init);
}

async function json(response) {
  return response.json();
}

function fixture(options = {}) {
  const projects = new Map([
    [projectId, project(projectId, 'Iceberg')],
    [secondProjectId, project(secondProjectId, 'Analytics')],
  ]);
  const warehouses = new Map([
    [warehouseId, warehouse(warehouseId, projectId, 'primary')],
    [
      secondWarehouseId,
      warehouse(secondWarehouseId, secondProjectId, 'archive', 'inactive'),
    ],
  ]);
  const authCalls = [];
  const denied = new Set();
  const registry = {
    async createProject(input) {
      const value = project(
        input.id ?? '10000000-0000-4000-8000-000000000003',
        input.name,
      );
      projects.set(value.id, value);
      return value;
    },
    async renameProject(id, name) {
      const value = { ...projects.get(id), name };
      projects.set(id, value);
      return value;
    },
    async listProjects() {
      return [...projects.values()];
    },
    async getProject(id) {
      return projects.get(id);
    },
    async getProjectByName(name) {
      return [...projects.values()].find((value) => value.name === name);
    },
    async createWarehouse(input) {
      const id = input.id ?? '20000000-0000-4000-8000-000000000003';
      const value = warehouse(id, input.projectId, input.name);
      value.storageLocation = input.storageLocation;
      if (input.credentialRef !== undefined) {
        value.credentialRef = input.credentialRef;
      }
      warehouses.set(id, value);
      return value;
    },
    async renameWarehouse(id, name) {
      const value = { ...warehouses.get(id), name };
      warehouses.set(id, value);
      return value;
    },
    async setWarehouseStatus(id, status) {
      const value = { ...warehouses.get(id), status };
      warehouses.set(id, value);
      return value;
    },
    async listWarehouses(id) {
      return [...warehouses.values()].filter(
        (value) => value.projectId === id,
      );
    },
    async getWarehouse(id) {
      return warehouses.get(id);
    },
    async resolveWarehouse(reference) {
      return [...warehouses.values()].find((value) =>
        value.id === reference || value.name === reference
      );
    },
  };
  const handler = createIcebergRestManagementHandler({
    registry,
    authorize: async (context) => {
      authCalls.push(context);
      return !denied.has(context.action);
    },
    ...(options.loadWarehouseCatalog && {
      loadWarehouseCatalog: options.loadWarehouseCatalog,
    }),
    ...(options.grantStore && { grantStore: options.grantStore }),
    ...(options.catalogRoleStore && {
      catalogRoleStore: options.catalogRoleStore,
    }),
    ...(options.auditStore && { auditStore: options.auditStore }),
    ...(options.resolveAuditPrincipal && {
      resolveAuditPrincipal: options.resolveAuditPrincipal,
    }),
    ...(options.basePath && { basePath: options.basePath }),
    ...(options.maxRequestBytes !== undefined && {
      maxRequestBytes: options.maxRequestBytes,
    }),
  });
  return { handler, projects, warehouses, authCalls, denied, registry };
}

test('serves project and warehouse lifecycle routes with scoped access',
  async () => {
    const value = fixture();
    value.denied.add('project.read');
    value.authCalls.length = 0;
    const projects = await json(await value.handler(request('/project')));
    assert.deepEqual(projects.projects, []);
    assert.deepEqual(
      value.authCalls.map(({ action }) => action),
      ['project.read', 'project.read'],
    );

    value.denied.delete('project.read');
    const listed = await json(await value.handler(request('/project')));
    assert.deepEqual(
      listed.projects.map(({ 'project-id': id }) => id),
      [projectId, secondProjectId],
    );

    const created = await value.handler(request('/project', {
      method: 'POST',
      body: {
        'project-id': '10000000-0000-4000-8000-000000000003',
        'project-name': 'Research',
      },
    }));
    assert.equal(created.status, 201);
    assert.equal((await json(created))['project-name'], 'Research');

    const renamed = await value.handler(request(
      `/project/${projectId}/rename`,
      { method: 'POST', body: { 'new-name': 'Iceberg data' } },
    ));
    assert.equal((await json(renamed))['project-name'], 'Iceberg data');
    assert.equal(
      (await json(await value.handler(request(`/project/${projectId}`))))[
        'project-name'
      ],
      'Iceberg data',
    );
    assert.equal(
      (await value.handler(request('/project/missing'))).status,
      404,
    );

    const active = await json(await value.handler(request(
      '/warehouse?include_deactivated=true',
    )));
    assert.equal(active.warehouses.length, 2);
    const inactive = await json(await value.handler(request(
      `/project/${secondProjectId}/warehouse?warehouseStatus=inactive`,
    )));
    assert.deepEqual(
      inactive.warehouses.map(({ status }) => status),
      ['inactive'],
    );
    assert.equal(
      (await value.handler(request(
        `/project/${projectId}/warehouse?projectId=${secondProjectId}`,
      ))).status,
      400,
    );

    const createdWarehouse = await value.handler(request(
      `/project/${projectId}/warehouse`,
      {
        method: 'POST',
        body: {
          'warehouse-id': '20000000-0000-4000-8000-000000000003',
          'warehouse-name': 'reports',
          'storage-location': 's3://warehouse/reports',
          'credential-reference': 'secret/reports',
        },
      },
    ));
    assert.equal(createdWarehouse.status, 201);
    assert.equal((await json(createdWarehouse))['credential-reference'],
      'secret/reports');

    const renamedWarehouse = await value.handler(request(
      `/warehouse/${warehouseId}/rename`,
      { method: 'POST', body: { 'new-name': 'primary-v2' } },
    ));
    assert.equal((await json(renamedWarehouse).then((body) => body.name)),
      'primary-v2');
    assert.equal((await value.handler(request(
      `/warehouse/${warehouseId}/deactivate`, { method: 'POST' },
    ))).status, 200);
    assert.equal(value.warehouses.get(warehouseId).status, 'inactive');
    assert.equal((await value.handler(request(
      `/warehouse/${warehouseId}/activate`, { method: 'POST' },
    ))).status, 200);
    assert.equal(value.warehouses.get(warehouseId).status, 'active');
    assert.equal((await value.handler(request('/warehouse/missing'))).status,
      404);

    value.denied.add('project.create');
    assert.equal((await value.handler(request('/project', {
      method: 'POST',
      body: { 'project-name': 'Denied' },
    }))).status, 403);
  });

test('audits project and warehouse management actions', async () => {
  const events = [];
  const value = fixture({
    auditStore: { async record(event) { events.push(event); } },
    resolveAuditPrincipal: async () => ({ id: 'platform-admin' }),
  });

  const createdProject = await value.handler(request('/project', {
    method: 'POST',
    body: {
      'project-id': '10000000-0000-4000-8000-000000000009',
      'project-name': 'Research',
    },
  }));
  assert.equal(createdProject.status, 201);

  const createdWarehouse = await value.handler(request(
    '/project/10000000-0000-4000-8000-000000000009/warehouse',
    {
      method: 'POST',
      body: {
        'warehouse-id': '20000000-0000-4000-8000-000000000009',
        'warehouse-name': 'research',
        'storage-location': 's3://warehouse/research',
      },
    },
  ));
  assert.equal(createdWarehouse.status, 201);
  assert.deepEqual(
    events.map(({ action, outcome }) => [action, outcome]),
    [['project.create', 'allowed'], ['warehouse.create', 'allowed']],
  );
  assert.equal(events[0].principal.id, 'platform-admin');
  assert.equal(events[1].projectId, '10000000-0000-4000-8000-000000000009');
});

test('clears custom grant-store entries before a catalog role ID is reused',
  async () => {
    const roles = new Map();
    const grants = [];
    const roleStore = {
      async createCatalogRole(input) {
        const value = {
          catalogId: input.catalogId,
          id: input.id,
          properties: input.properties ?? {},
          createdAt: 1,
          lastUpdatedAt: 1,
          entityVersion: 1,
        };
        roles.set(input.id, value);
        return value;
      },
      async getCatalogRole(_catalogId, id) { return roles.get(id); },
      async deleteCatalogRole(_catalogId, id) { return roles.delete(id); },
    };
    const equal = (left, right) =>
      JSON.stringify(left) === JSON.stringify(right);
    const grantStore = {
      async apply(changes) {
        for (const grant of changes.deletes) {
          await this.revoke(grant);
        }
        for (const grant of changes.writes) {
          if (!grants.some((stored) => equal(stored, grant))) {
            grants.push(grant);
          }
        }
      },
      async list(catalogId) {
        return grants.filter((grant) => grant.catalogId === catalogId);
      },
      async revoke(grant) {
        const index = grants.findIndex((stored) => equal(stored, grant));
        if (index < 0) {
          return false;
        }
        grants.splice(index, 1);
        return true;
      },
      async grant(grant) {
        if (!grants.some((stored) => equal(stored, grant))) {
          grants.push(grant);
        }
      },
      async listResource({ catalogId, resource }) {
        return {
          grants: (await this.list(catalogId)).filter((grant) =>
            equal(grant.resource, resource)),
          nextPageToken: null,
        };
      },
      async isAllowed() { return false; },
    };
    const value = fixture({ grantStore, catalogRoleStore: roleStore });
    const send = (path, method = 'GET', body) => value.handler(request(path, {
      method,
      ...(body !== undefined && { body }),
    }));

    assert.equal((await send('/catalog/main/roles', 'POST', {
      'role-id': 'reused',
    })).status, 201);
    const accessGrant = {
      subject: { type: 'catalog-role', id: 'reused' },
      resource: { type: 'namespace', namespace: ['events'] },
      action: 'table.read',
    };
    assert.equal((await send('/catalog/main/grants', 'POST', {
      writes: [accessGrant],
      deletes: [],
    })).status, 204);
    assert.equal((await send('/catalog/main/roles/reused', 'DELETE')).status,
      204);
    assert.equal((await send('/catalog/main/roles', 'POST', {
      'role-id': 'reused',
    })).status, 201);

    const page = await send(
      '/catalog/main/grants?resourceType=namespace&namespace=events',
    );
    assert.equal(page.status, 200);
    assert.deepEqual((await page.json()).grants, []);
  });

test('serves grant, catalog-role, binding, and audit routes', async () => {
  const roles = new Map();
  const bindings = new Map();
  const roleStore = {
    async createCatalogRole(input) {
      const value = {
        catalogId: input.catalogId,
        id: input.id,
        properties: { ...input.properties },
        createdAt: 1,
        lastUpdatedAt: 1,
        entityVersion: 1,
      };
      roles.set(input.id, value);
      return value;
    },
    async listCatalogRoles() {
      return [...roles.values()];
    },
    async getCatalogRole(_catalogId, id) {
      return roles.get(id);
    },
    async updateCatalogRole(input) {
      const value = {
        ...roles.get(input.id),
        properties: { ...input.properties },
        entityVersion: input.currentVersion + 1,
        lastUpdatedAt: 2,
      };
      roles.set(input.id, value);
      return value;
    },
    async deleteCatalogRole(_catalogId, id) {
      return roles.delete(id);
    },
    async bindIdentityRole(_catalogId, roleId, identityRoleId) {
      const values = bindings.get(roleId) ?? new Set();
      values.add(identityRoleId);
      bindings.set(roleId, values);
    },
    async unbindIdentityRole(_catalogId, roleId, identityRoleId) {
      return bindings.get(roleId)?.delete(identityRoleId) ?? false;
    },
    async listIdentityRoles(_catalogId, roleId) {
      return [...(bindings.get(roleId) ?? [])];
    },
    async resolveCatalogRoleIds(_catalogId, identityRoleIds) {
      return identityRoleIds.filter((id) => roles.has(id));
    },
  };
  let applied;
  let listedQuery;
  const grant = {
    catalogId: 'main',
    subject: { type: 'catalog-role', id: 'analyst' },
    resource: { type: 'namespace', namespace: ['events'] },
    action: 'table.read',
  };
  const grantStore = {
    async apply(changes) { applied = changes; },
    async listResource(query) {
      listedQuery = query;
      return { grants: [grant], nextPageToken: 'grant-next' };
    },
    async grant() {},
    async revoke() { return true; },
    async list() { return [grant]; },
    async isAllowed() { return true; },
  };
  const auditEvents = [];
  const auditEvent = {
    id: auditId,
    occurredAt: 1,
    catalogId: 'main',
    principal: { id: 'admin', roles: ['operator'] },
    action: 'grant.list',
    resources: [{ type: 'catalog' }],
    outcome: 'allowed',
  };
  const auditStore = {
    async record(event) { auditEvents.push(event); },
    async list(query) {
      return { events: [auditEvent], nextPageToken: null, query };
    },
  };
  const value = fixture({
    grantStore,
    catalogRoleStore: roleStore,
    auditStore,
    resolveAuditPrincipal: async () => ({ id: 'admin', roles: ['operator'] }),
  });

  const created = await value.handler(request('/catalog/main/roles', {
    method: 'POST',
    body: { 'role-id': 'analyst', properties: { team: 'science' } },
  }));
  assert.equal(created.status, 201);
  assert.equal((await json(created))['role-id'], 'analyst');
  assert.equal((await value.handler(request('/catalog/main/roles'))).status,
    200);

  const appliedResponse = await value.handler(request('/catalog/main/grants', {
    method: 'POST',
    body: { writes: [grant], deletes: [] },
  }));
  assert.equal(appliedResponse.status, 204);
  assert.deepEqual(applied.writes, [grant]);

  const grantPage = await json(await value.handler(request(
    '/catalog/main/grants?resourceType=table&namespace=events&name=orders' +
      '&pageSize=7&pageToken=cursor',
  )));
  assert.equal(grantPage['next-page-token'], 'grant-next');
  assert.deepEqual(listedQuery.resource, {
    type: 'table',
    identifier: { namespace: ['events'], name: 'orders' },
  });
  assert.equal((await value.handler(request(
    '/catalog/main/grants?resourceType=catalog&resourceType=table',
  ))).status, 400);

  const updated = await value.handler(request(
    '/catalog/main/roles/analyst',
    {
      method: 'PUT',
      body: { 'current-version': 1, properties: { team: 'platform' } },
    },
  ));
  assert.equal((await json(updated)).properties.team, 'platform');
  assert.equal((await json(await value.handler(request(
    '/catalog/main/roles/analyst',
  )))).properties.team, 'platform');

  assert.equal((await value.handler(request(
    '/catalog/main/roles/analyst/bindings',
    { method: 'POST', body: { 'identity-role-id': 'corp-reader' } },
  ))).status, 204);
  const roleBindings = await json(await value.handler(request(
    '/catalog/main/roles/analyst/bindings',
  )));
  assert.deepEqual(roleBindings.bindings, [
    { 'identity-role-id': 'corp-reader' },
  ]);
  assert.equal((await value.handler(request(
    '/catalog/main/roles/analyst/bindings/corp-reader',
    { method: 'DELETE' },
  ))).status, 204);

  const audit = await json(await value.handler(request(
    '/audit-events?catalogId=main&principalId=admin&action=grant.list' +
      '&outcome=allowed&pageSize=5',
  )));
  assert.equal(audit['authorization-events'][0]['event-id'], auditId);
  assert.ok(auditEvents.some((event) => event.action === 'audit.list'));
  assert.ok(auditEvents.some((event) => event.action === 'grant.apply'));

  assert.equal((await value.handler(request(
    '/catalog/main/roles/analyst', { method: 'DELETE' },
  ))).status, 204);
  assert.equal((await value.handler(request('/audit-events?catalogId=main')))
    .status, 200);
});

test('serves warehouse task, policy, deleted-object, and event routes',
  async () => {
    const task = {
      id: 'task-1',
      catalogName: warehouseId,
      type: 'deleted-tabular.purge-expired',
      status: 'queued',
      payload: { limit: 10 },
      attempts: 0,
      maxAttempts: 3,
      availableAt: 1,
      createdAt: 1,
      updatedAt: 1,
    };
    const policy = {
      id: 'policy-1',
      type: 'system.snapshot-expiry',
      scope: { type: 'warehouse' },
      content: { version: '1', enabled: true, config: {} },
      updatedAt: 1,
    };
    const deleted = {
      id: 'deleted-1',
      type: 'table',
      identifier: { namespace: ['events'], name: 'old' },
      location: 's3://warehouse/events/old',
      metadataLocation: 's3://warehouse/events/old/metadata/v1.json',
      deletedAt: 1,
      expiresAt: 2,
    };
    const event = {
      id: 'event-1',
      occurredAt: 1,
      type: 'table.created',
      identifier: { namespace: ['events'], name: 'records' },
      metadataLocation: 's3://warehouse/events/records/metadata/v1.json',
      principal: { id: 'writer' },
      request: { id: 'request-1', method: 'POST', path: '/tables' },
    };
    const calls = [];
    const catalog = {
      warehouse: 's3://warehouse',
      async loadNamespace() {
        return { location: 's3://warehouse/events' };
      },
      async listTasksPage(query) {
        calls.push(['listTasksPage', query]);
        return { values: [task], nextPageToken: 'task-next' };
      },
      async enqueueTask(input) {
        calls.push(['enqueueTask', input]);
        return { task, created: true };
      },
      async getTask() { return task; },
      async cancelTask() { return true; },
      async getTaskQueueStats() {
        return {
          catalogName: warehouseId,
          sampledAt: 1,
          queued: 1,
          ready: 1,
          running: 0,
          succeeded: 0,
          failed: 0,
          cancelled: 0,
          oldestReadyAt: 1,
          byType: [{
            type: task.type,
            queued: 1,
            ready: 1,
            running: 0,
            succeeded: 0,
            failed: 0,
            cancelled: 0,
            oldestReadyAt: 1,
          }],
        };
      },
      async listMaintenancePoliciesPage(query) {
        calls.push(['listMaintenancePoliciesPage', query]);
        return { values: [policy], nextPageToken: null };
      },
      async putMaintenancePolicy(type, scope, content) {
        calls.push(['putMaintenancePolicy', type, scope, content]);
        return policy;
      },
      async deleteMaintenancePolicy() { return true; },
      async getApplicableMaintenancePolicies() { return [policy]; },
      async listDeletedTabularsPage(query) {
        calls.push(['listDeletedTabularsPage', query]);
        return { values: [deleted], nextPageToken: 'deleted-next' };
      },
      async restoreDeletedTabular() { return true; },
      async purgeExpiredDeletedTabulars(limit) {
        calls.push(['purgeExpiredDeletedTabulars', limit]);
        return { purged: 2, failed: 1 };
      },
      async listCatalogChangeEventsPage(query) {
        calls.push(['listCatalogChangeEventsPage', query]);
        return { values: [event], nextPageToken: 'event-next' };
      },
    };
    const value = fixture({ loadWarehouseCatalog: async () => catalog });

    const tasks = await json(await value.handler(request(
      `/warehouse/${warehouseId}/tasks?status=queued&pageSize=3`,
    )));
    assert.equal(tasks.tasks[0]['task-id'], task.id);
    assert.equal(tasks['next-page-token'], 'task-next');
    assert.deepEqual(calls[0], [
      'listTasksPage', { pageToken: '', pageSize: 3, status: 'queued' },
    ]);

    const queued = await value.handler(request(
      `/warehouse/${warehouseId}/tasks`,
      {
        method: 'POST',
        body: {
          type: 'deleted-tabular.purge-expired',
          limit: 10,
          'dedupe-key': 'purge-daily',
        },
      },
    ));
    assert.equal(queued.status, 202);
    assert.deepEqual(calls.find(([name]) => name === 'enqueueTask')[1], {
      type: 'deleted-tabular.purge-expired',
      payload: { limit: 10 },
      dedupeKey: 'purge-daily',
    });
    assert.equal((await value.handler(request(
      `/warehouse/${warehouseId}/tasks/task-1`,
    ))).status, 200);
    assert.equal((await value.handler(request(
      `/warehouse/${warehouseId}/tasks/task-1/cancel`,
      { method: 'POST' },
    ))).status, 204);
    const stats = await json(await value.handler(request(
      `/warehouse/${warehouseId}/tasks/stats`,
    )));
    assert.equal(stats['by-type'][0].ready, 1);

    const policies = await json(await value.handler(request(
      `/warehouse/${warehouseId}/maintenance-policies?pageSize=4`,
    )));
    assert.equal(policies.policies[0]['policy-id'], 'policy-1');
    assert.equal((await value.handler(request(
      `/warehouse/${warehouseId}/maintenance-policies`,
      {
        method: 'PUT',
        body: {
          type: policy.type,
          scope: policy.scope,
          content: policy.content,
        },
      },
    ))).status, 200);
    assert.equal((await value.handler(request(
      `/warehouse/${warehouseId}/maintenance-policies`,
      { method: 'DELETE', body: { type: policy.type, scope: policy.scope } },
    ))).status, 204);
    const applicable = await json(await value.handler(request(
      `/warehouse/${warehouseId}/maintenance-policies/resolve`,
      { method: 'POST', body: { scope: policy.scope } },
    )));
    assert.equal(applicable.policies[0].id, 'policy-1');

    const removed = await json(await value.handler(request(
      `/warehouse/${warehouseId}/deleted-tabulars?pageSize=6`,
    )));
    assert.equal(removed['deleted-tabulars'][0]['warehouse-id'], warehouseId);
    assert.equal((await value.handler(request(
      `/warehouse/${warehouseId}/deleted-tabulars/deleted-1/undrop`,
      { method: 'POST' },
    ))).status, 204);
    const purged = await json(await value.handler(request(
      `/warehouse/${warehouseId}/deleted-tabulars/purge-expired`,
      { method: 'POST', body: { limit: 20 } },
    )));
    assert.deepEqual(purged, { purged: 2, failed: 1 });

    const changes = await json(await value.handler(request(
      `/warehouse/${warehouseId}/change-events?pageSize=8`,
    )));
    assert.equal(changes.events[0]['event-id'], 'event-1');
    assert.equal(changes.events[0].request.method, 'POST');
    assert.equal(changes['next-page-token'], 'event-next');
    assert.ok(calls.some(([name, args]) =>
      name === 'listDeletedTabularsPage' && args.catalogName === warehouseId
    ));
  });

test('rejects invalid management settings and request inputs', async () => {
  const registry = {};
  assert.throws(() => createIcebergRestManagementHandler({
    registry,
    authorize: undefined,
  }), { icebergCode: 'INVALID_ARGUMENT' });
  assert.throws(() => fixture({ maxRequestBytes: 0 }), {
    icebergCode: 'INVALID_ARGUMENT',
  });
  const limited = fixture({ maxRequestBytes: 8 });
  assert.equal((await limited.handler(request('/project', {
    method: 'POST',
    body: { 'project-name': 'too long' },
  }))).status, 413);
  const normal = fixture();
  assert.equal((await normal.handler(request('/warehouse?warehouseStatus=bad')))
    .status, 400);
  assert.equal((await normal.handler(request('/project', {
    method: 'POST',
    body: { 'project-name': '' },
  }))).status, 400);
  assert.equal((await normal.handler(request('/unknown'))).status, 404);
  assert.equal((await normal.handler(request('/project%2Fadmin'))).status, 404);
});
