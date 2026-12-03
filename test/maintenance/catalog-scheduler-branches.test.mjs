import assert from 'node:assert/strict';
import { test } from 'node:test';
import {
  maintenanceDedupeKey,
  reconcileCatalogMaintenance,
  reconcileTrackedCatalogMaintenance,
} from '../../dist/maintenance/catalog/scheduler.js';

const identifier = { namespace: ['team'], name: 'events' };
const snapshotPolicy = {
  type: 'system.snapshot-expiry',
  enabled: false,
  config: {},
  appliedAt: 'table',
  policyId: 'snapshot-policy',
  updatedAt: 0,
};

test('reconciliation accepts a live signal and stops on an aborted one',
  async () => {
    const catalog = {
      async listTables(namespace) {
        return namespace.length ? [] : [identifier];
      },
      async listNamespaces() { return []; },
      async getApplicableMaintenancePolicies() { return []; },
    };
    const signal = new AbortController().signal;
    assert.equal(await reconcileCatalogMaintenance(catalog, signal, 10), 0);

    const aborted = new AbortController();
    aborted.abort();
    await assert.rejects(
      reconcileCatalogMaintenance(catalog, aborted.signal, 10),
      { name: 'AbortError' },
    );
  },
);

test('tracked reconciliation exits on empty pages and propagates aborts',
  async () => {
    let calls = 0;
    const catalog = {
      async listMaintenanceChangesPage() {
        calls++;
        return { values: [], nextChangeId: null };
      },
      async markMaintenanceChangesProcessed() {
        assert.fail('empty pages have no changes to mark');
      },
    };
    assert.equal(await reconcileTrackedCatalogMaintenance(catalog), true);
    assert.equal(calls, 1);

    const aborted = new AbortController();
    aborted.abort();
    await assert.rejects(
      reconcileTrackedCatalogMaintenance(catalog, aborted.signal),
      { name: 'AbortError' },
    );
  },
);

test('tracked table changes skip deleted and still-existing tables', async () => {
  const controller = new AbortController();
  const marked = [];
  const catalog = {
    async listMaintenanceChangesPage(options) {
      assert.equal(options.signal, controller.signal);
      return {
        values: [
          {
            id: 1,
            type: 'table-deleted',
            identifier,
          },
          {
            id: 2,
            type: 'table',
            identifier: { namespace: ['team'], name: 'missing' },
          },
        ],
        nextChangeId: null,
      };
    },
    async markMaintenanceChangesProcessed(ids) { marked.push([...ids]); },
    async tableExists(table) { return table.name === identifier.name; },
    async getLatestTaskByDedupeKey() {
      assert.fail('skipped table changes do not inspect tasks');
    },
    async getApplicableMaintenancePolicies() {
      assert.fail('skipped table changes do not inspect policies');
    },
  };

  assert.equal(await reconcileTrackedCatalogMaintenance(
    catalog,
    controller.signal,
  ), true);
  assert.deepEqual(marked, [[1, 2]]);
});

test('current table changes respect task status and policy recency', async () => {
  const identifiers = [
    identifier,
    { namespace: ['team'], name: 'running' },
    { namespace: ['team'], name: 'recent' },
    { namespace: ['team'], name: 'stale' },
  ];
  const statuses = new Map([
    [maintenanceDedupeKey(snapshotPolicy.type, identifiers[0]), {
      id: 'queued', status: 'queued', updatedAt: 0,
    }],
    [maintenanceDedupeKey(snapshotPolicy.type, identifiers[1]), {
      id: 'running', status: 'running', updatedAt: 0,
    }],
    [maintenanceDedupeKey(snapshotPolicy.type, identifiers[2]), {
      id: 'recent', status: 'succeeded', updatedAt: Date.now(),
    }],
    [maintenanceDedupeKey(snapshotPolicy.type, identifiers[3]), {
      id: 'stale', status: 'succeeded', updatedAt: 0,
    }],
  ]);
  const enqueued = [];
  const catalog = {
    async listMaintenanceChangesPage() {
      return {
        values: identifiers.map((table, index) => ({
          id: index + 1,
          type: 'table',
          identifier: table,
        })),
        nextChangeId: null,
      };
    },
    async markMaintenanceChangesProcessed() {},
    async tableExists() { return true; },
    async getApplicableMaintenancePolicies({ identifier: table }) {
      return [{
        ...snapshotPolicy,
        enabled: true,
        updatedAt: table.name === 'stale' ? 1 : 0,
        config: { 'interval-ms': 10_000 },
      }];
    },
    async getLatestTaskByDedupeKey(key) { return statuses.get(key); },
    async enqueueTask(task) {
      enqueued.push(task);
      return { task, created: false };
    },
  };

  assert.equal(await reconcileTrackedCatalogMaintenance(catalog), true);
  assert.deepEqual(enqueued.map(({ dedupeKey }) => dedupeKey), [
    maintenanceDedupeKey(snapshotPolicy.type, identifiers[3]),
  ]);
});

test('policy reconciliation traverses paginated namespaces and tables',
  async () => {
    const requests = [];
    const marked = [];
    const controller = new AbortController();
    const catalog = {
      async listMaintenanceChangesPage(options) {
        assert.equal(options.signal, controller.signal);
        return {
          values: [{
            id: 1,
            type: 'policy',
            scope: { type: 'namespace', namespace: [] },
          }],
          nextChangeId: null,
        };
      },
      async markMaintenanceChangesProcessed(ids) { marked.push([...ids]); },
      async listNamespacesPage(parent, { pageToken, signal }) {
        assert.equal(signal, controller.signal);
        requests.push(['namespace', [...parent], pageToken]);
        if (parent.length === 0 && pageToken === '') {
          return { values: [['team']], nextPageToken: 'namespace-next' };
        }
        return { values: [], nextPageToken: null };
      },
      async listTablesPage(namespace, { pageToken, signal }) {
        assert.equal(signal, controller.signal);
        requests.push(['table', [...namespace], pageToken]);
        if (namespace.length === 1 && pageToken === '') {
          return { values: [identifier], nextPageToken: 'table-next' };
        }
        return { values: [], nextPageToken: null };
      },
      async getApplicableMaintenancePolicies(scope) {
        assert.deepEqual(scope, { type: 'table', identifier });
        return [snapshotPolicy];
      },
      async getLatestTaskByDedupeKey() { return undefined; },
      async enqueueTask() {
        assert.fail('disabled policies are not enqueued');
      },
    };

    assert.equal(await reconcileTrackedCatalogMaintenance(
      catalog,
      controller.signal,
    ), true);
    assert.deepEqual(marked, [[1]]);
    assert.ok(requests.some(([kind, , token]) =>
      kind === 'namespace' && token === 'namespace-next'));
    assert.ok(requests.some(([kind, , token]) =>
      kind === 'table' && token === 'table-next'));
  },
);

test('policy listing ignores missing namespaces and rejects repeated tokens',
  async () => {
    const missingNamespace = Object.assign(
      new Error('Namespace was removed'),
      { code: 'CATALOG_NOT_FOUND' },
    );
    const catalogFor = (listTables, listNamespaces = async () => []) => ({
      async listMaintenanceChangesPage() {
        return {
          values: [{
            id: 1,
            type: 'policy',
            scope: { type: 'namespace', namespace: ['team'] },
          }],
          nextChangeId: null,
        };
      },
      async markMaintenanceChangesProcessed() {},
      listTables,
      listNamespaces,
    });

    const missing = catalogFor(async () => { throw missingNamespace; });
    assert.equal(await reconcileTrackedCatalogMaintenance(missing), true);

    const emptyNamespace = catalogFor(async () => [], async () => []);
    assert.equal(
      await reconcileTrackedCatalogMaintenance(emptyNamespace),
      true,
    );

    const otherError = catalogFor(async () => {
      throw new Error('database unavailable');
    });
    await assert.rejects(
      reconcileTrackedCatalogMaintenance(otherError),
      /database unavailable/,
    );

    const repeated = {
      async listMaintenanceChangesPage() {
        return {
          values: [{
            id: 1,
            type: 'policy',
            scope: { type: 'warehouse' },
          }],
          nextChangeId: null,
        };
      },
      async markMaintenanceChangesProcessed() {},
      async listTablesPage() {
        return { values: [], nextPageToken: null };
      },
      async listNamespacesPage() {
        return { values: [], nextPageToken: 'same-token' };
      },
    };
    await assert.rejects(
      reconcileTrackedCatalogMaintenance(repeated),
      { icebergCode: 'INVALID_METADATA' },
    );
  },
);
