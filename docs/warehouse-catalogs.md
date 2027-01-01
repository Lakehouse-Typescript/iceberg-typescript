# Projects and warehouses

[Project overview](../README.md) · [Quick start](../README.md#quickstart) · [CLI](../README.md#command-line) · [Features](../FEATURES.md) · [Guide](../GUIDE.md)

A project groups related warehouses. Each warehouse has its own storage
location and a unique, stable ID (UUID). The registry stores a reference to
your storage credentials. Your app uses the reference to load secrets when it
opens storage or sends temporary credentials to a client.

The first-party catalog and registry implementations are in
`iceberg-typescript/catalog-sql`. Use PostgreSQL for a shared service or SQLite
for a single-host deployment. The
[catalog setup guide](configuration.md#sqlite-and-postgresql-catalogs) shows
how to open either catalog.

On this page

- [Create a project and warehouse](#create-a-project-and-warehouse)
- [Recover deleted tables and views](#recover-deleted-tables-and-views)
  - [Enable recovery](#enable-recovery)
  - [Restore entries and schedule](#restore-entries-and-schedule-cleanup)
  - [Run a cleanup worker](#run-a-cleanup-worker)
- [Schedule table maintenance](#schedule-table-maintenance)
- [Route REST requests to a warehouse](#route-rest-requests-to-a-warehouse)

## Create a project and warehouse

This PostgreSQL example needs an open `pg` pool. It also needs three
deployment callbacks: `fileIOForCredentialReference` to load secrets,
authorization to check access, and credential vending to send temporary
storage credentials.

```ts
import {
  PostgreSQLCatalogRegistry,
  PostgreSQLCatalog,
} from 'iceberg-typescript/catalog-sql';
import type { IcebergCatalogWarehouse } from 'iceberg-typescript/catalog-sql';
import { createIcebergRestWarehouseHandler } from
  'iceberg-typescript/server';

const registry = await PostgreSQLCatalogRegistry.open(pool);
const project = await registry.createProject({ name: 'analytics' });
const warehouse = await registry.createWarehouse({
  projectId: project.id,
  name: 'production',
  storageLocation: 's3://company-lake/analytics/production',
  credentialRef: 'vault://iceberg/analytics-production',
});

const catalogs = new Map();
const loadCatalog = async (selected: IcebergCatalogWarehouse) => {
  let catalog = catalogs.get(selected.id);
  if (!catalog) {
    catalog = await PostgreSQLCatalog.open(pool, {
      name: selected.catalogName,
      warehouse: selected.storageLocation,
      fileIO: await fileIOForCredentialReference(selected.credentialRef),
    });
    catalogs.set(selected.id, catalog);
  }
  return catalog;
};

const handler = createIcebergRestWarehouseHandler({
  registry,
  defaultWarehouse: project.name + '/' + warehouse.name,
  loadCatalog,
  serverOptions: {
    properties: {
      'oauth2-server-uri': 'https://catalog.example.com/v1/oauth/tokens',
    },
    issueOAuthToken: ({ clientId, clientSecret, scope }) =>
      tokenService.exchange({ clientId, clientSecret, scope }),
  },
  serverOptionsForWarehouse: async (selected) => ({
    authorize: createWarehouseAuthorizer(selected),
    loadStorageCredentials: credentialVendingFor(selected),
    softDelete: { retentionMs: 14 * 24 * 60 * 60 * 1000 },
  }),
});
```

The shared OAuth token endpoint is `/v1/oauth/tokens`. Set its issuer with
`serverOptions.issueOAuthToken`. The issuer can use the requested scope to
issue tokens for the permissions checked by each warehouse's `authorize`
callback.

### Manage projects and warehouses

The management handler uses the same registry and requires a host-supplied
authorization callback. It exposes project and warehouse create, read, list,
rename, and warehouse activation operations under `/management/v1`.

```ts
import { createIcebergRestManagementHandler } from
  'iceberg-typescript/server';

const managementHandler = createIcebergRestManagementHandler({
  registry,
  authorize: ({ request, action, projectId, warehouseId, catalogId }) =>
    authorizeManagementRequest({
      request,
      action,
      projectId,
      warehouseId,
      catalogId,
    }),
  loadWarehouseCatalog: loadCatalog,
});
```

Create a project with `POST /management/v1/project` and a JSON body containing
`project-name`. Create a warehouse with
`POST /management/v1/project/{project-id}/warehouse`; send `warehouse-name`,
`storage-location`, and optionally `warehouse-id` and `credential-reference`.
The callback can apply project and warehouse permissions from your identity
provider or policy service.

Rename projects and warehouses with `POST /project/{id}/rename` and
`POST /warehouse/{id}/rename`, using a `new-name` JSON field. Temporarily
disable or restore a warehouse with `POST /warehouse/{id}/deactivate` and
`POST /warehouse/{id}/activate`. Inactive warehouses stay in the registry and
keep their storage roots reserved. List active warehouses by default, or set
`include_deactivated=true` to include inactive entries.

SQLite is available through `SQLiteCatalogRegistry.open(database)` and
`SQLiteCatalog.open(database, options)`. Project and warehouse names are
case-insensitive and retain the spelling used at creation. Warehouse names can
be reused across projects; use `project/warehouse` to select one unambiguously.

## Recover deleted tables and views

### Enable recovery

Set `softDelete.retentionMs` in the REST server options to choose how long a
deleted table or view stays available for recovery. The warehouse handler can
set a different period for each warehouse. A regular delete keeps a recovery
entry and its table files during that period. To remove the files right away,
set `purgeRequested=true` on the table request.

### Restore entries and schedule cleanup

Use the management API to restore entries and schedule cleanup:

1. List recoverable entries with
   `GET /management/v1/warehouse/{warehouse-id}/deleted-tabulars`. Use
   `pageSize` and `pageToken` to read the list one page at a time.
2. Restore an entry with its `undrop` endpoint.
3. Permanently remove expired entries from a scheduled job with
   `POST /warehouse/{warehouse-id}/deleted-tabulars/purge-expired` and the body
   `{"limit":100}`. The limit sets the number of entries to handle at once.
4. Queue cleanup to run in the background with
   `POST /management/v1/warehouse/{warehouse-id}/tasks` and the body
   `{"type":"deleted-tabular.purge-expired","limit":100}`. Send the same
   `dedupe-key` on repeated requests to reuse the active task.
5. Review queued work with
   `GET /management/v1/warehouse/{warehouse-id}/tasks`. Read a task with
   `GET /management/v1/warehouse/{warehouse-id}/tasks/{task-id}`. Read queue
   demand by type with
   `GET /management/v1/warehouse/{warehouse-id}/tasks/stats`.
   Cancel queued work at `/warehouse/{warehouse-id}/tasks/{task-id}/cancel`.

Each soft delete schedules a cleanup task for its expiration time. Restoring
the entry cancels that task.

### Run a cleanup worker

A worker checks for queued cleanup tasks and runs them. Start one or more
workers with the catalog for that warehouse open:

```ts
import { runDeletedTabularPurgeWorker } from
  'iceberg-typescript/maintenance';

const shutdown = new AbortController();
await runDeletedTabularPurgeWorker(catalog, { signal: shutdown.signal });
```

### Task processing and permissions

SQLite and PostgreSQL save tasks so workers can resume them after a restart.
Workers renew their claim while they work. After a failure, a task can run
again up to ten times. The wait between tries grows to at most one hour.

The management authorizer receives `deleted-tabular.list`,
`deleted-tabular.undrop`, `deleted-tabular.purge`, `task.create`, `task.list`,
`task.read`, `task.cancel`, and `task.stats` actions. Queue statistics report
ready and delayed work, running work, completed work, and the oldest ready
task by type. Use ready counts to size worker jobs for current demand.

## Schedule table maintenance

Set a maintenance policy for a warehouse, namespace, or table. When more
than one policy applies, the most specific policy supplies each setting. A
table policy can change or turn off one action and keep the warehouse settings
for the other actions.

Create or update a policy with
`PUT /management/v1/warehouse/{warehouse-id}/maintenance-policies`:

```json
{
  "type": "system.snapshot-expiry",
  "scope": { "type": "warehouse" },
  "content": {
    "version": "1",
    "enabled": true,
    "config": {
      "interval-ms": 86400000,
      "max-snapshot-age-ms": 432000000,
      "min-snapshots-to-keep": 2
    }
  }
}
```

The worker supports maintenance actions. A policy must enable an action before
the worker runs it. The default interval is one day; the shortest interval is
one minute.

- `system.snapshot-expiry` removes snapshots according to the table's Iceberg
  retention settings. Set `max-snapshot-age-ms` or `min-snapshots-to-keep` in
  the policy to use different limits. Set `cleanup-level` to `none`,
  `metadata-only`, or `all` to choose what cleanup includes.
- `system.orphan-file-removal` identifies unused files for cleanup.
  It waits seven days by default. With `dry-run: true`, the worker lists files
  for review. Set it to `false` to remove eligible files.
- `system.data-compaction` rewrites data files. Use `min-input-files` and
  `max-files-to-rewrite` to control the work. Set `target-file-size-bytes` for
  a policy override; the table's Iceberg property supplies the fallback.
- `system.manifest-rewrite` consolidates manifests. Set `skip-if-optimal` to
  `true` to retain clean manifests when combining them would exceed the target
  size. Use `target-size-bytes` for a policy override and `content` to select
  `data`, `deletes`, or `all`.

Snapshot retention ages have a 24-hour minimum. Set
`disable-min-age-check: true` to use a shorter period. Cleanup policies also
follow the table's `gc.enabled` property.

List policies with `GET` on the policy collection. Use `pageSize` and
`pageToken` to read the list one page at a time. To see which settings apply to
a table, call
`POST /management/v1/warehouse/{warehouse-id}/maintenance-policies/resolve`:

```json
{
  "scope": {
    "type": "table",
    "identifier": { "namespace": ["analytics"], "name": "events" }
  }
}
```

Delete a policy with `DELETE` on the collection. Include its `type` and
`scope` in the JSON body. The management authorizer checks these actions:
`maintenance-policy.list`, `maintenance-policy.put`,
`maintenance-policy.delete`, and `maintenance-policy.resolve`.

Start a worker while the SQL catalog is open. It checks policies and runs the
queued maintenance tasks:

```ts
import { runCatalogMaintenanceWorker } from
  'iceberg-typescript/maintenance';

const shutdown = new AbortController();
await runCatalogMaintenanceWorker(catalog, { signal: shutdown.signal });
```

The worker queues a reconciliation when it starts. SQLite and PostgreSQL log
table commits and policy changes. Routine checks then process only pending
changes. Other catalogs use a periodic table scan.

After a task succeeds, the worker queues its next run at the policy interval.
By default, a full reconciliation runs once a day. Set
`fullReconcileIntervalMs` to change this interval. Tasks resume after a
restart. Before a task changes a table, it checks the current policy again.

Set `idleTimeoutMs` to process ready work and exit after the queue is idle.
Omit it to keep the worker running. This option also works with
`runDeletedTabularPurgeWorker`.

## Route REST requests to a warehouse

Choose a warehouse with `GET /v1/config?warehouse=analytics/production`.
The response gives its storage location in `overrides` and its ID in `prefix`.
The REST client uses that prefix in later requests, so one handler can serve
several warehouses. Set `serverOptions.basePath` when the REST API is under a
path such as `/catalog/v1`.

Each warehouse has its own storage root. The registry checks that roots are
disjoint across projects. The registry stores a credential reference so
your application can resolve secrets with its chosen vault or cloud secret
manager.
