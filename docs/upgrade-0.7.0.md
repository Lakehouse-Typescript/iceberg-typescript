# Upgrade to 0.7.0

Version 0.7.0 adds catalog table metadata updates, clarifies scan filtering,
and aligns REST SQL with the `iceberg-catalog` SQL service. Install the
matching package versions when using the full stack:

```sh
npm install iceberg-typescript@0.7.0
npm install iceberg-sql@0.6.0 iceberg-catalog@0.5.0
```

## Import SQL catalog adapters

Import SQLite and PostgreSQL adapters from the `catalog-sql` package path:

```ts
import { SQLiteCatalog } from 'iceberg-typescript/catalog-sql';
```

## Choose a scan filter

Pass Iceberg predicates to `where()` and JavaScript row callbacks to
`filter()`. Move existing predicate arguments from `filter()` to `where()`:

```ts
const rows = table.scan()
  .where(predicate)
  .filter((row) => row.priority > 2);
```

## Update a loaded table

REST, SQLite, and PostgreSQL table handles support `updateSchema()`,
`updateProperties()`, and `updatePartitionSpec()`. Each method returns a
handle at the updated metadata state; keep that returned handle for subsequent
operations.

## Keep MERGE validation enabled

Remove `whenMatchedIsUnconditionalDelete` from `MergeOptions`. It was an
internal planner hint; the merge operation now checks source keys before it
applies matched actions.

## Write precise timestamps

Provide a timestamp as an ISO string, a `Date`, or a `bigint` expressed in the
Iceberg field's timestamp unit. Use an ISO string or `bigint` when preserving
sub-millisecond precision:

```ts
await table.append([{
  event_time: '2026-12-09T10:15:30.123456789Z',
}]);
```

## Send SQL through the catalog service

Configure SQL execution through `iceberg-catalog` and send requests to its
`POST /v1/sql` service. Put the statement in `query`, bind values with
`parameters`, and use `mode: "execute"` for writes:

```json
{
  "query": "INSERT INTO events VALUES ($1, $2)",
  "parameters": [42, "page_view"],
  "mode": "execute"
}
```

See the [REST server guide](rest-server.md#query-over-http)
for the full request flow.
