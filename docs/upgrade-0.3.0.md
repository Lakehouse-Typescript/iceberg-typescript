# Upgrade to 0.3.0

Version 0.3.0 adds writable REST table handles and shared catalog interfaces.
Update these calls when moving from 0.2.0.

## Create and register REST tables

`RestCatalog.createTable(id, schema, options)` returns a writable table handle.
Use the handle for writes and keep the returned handle to use its newest
metadata snapshot:

```ts
let table = await catalog.createTable(id, schema, options);
table = await table.append(rows);
```

Use `createTableResponse(id, options)` when your code uses the raw response
from the REST create overload. The raw response methods have explicit names:

```ts
const response = await catalog.createTableResponse(id, {
  schema,
  location,
  properties,
});
const registered = await catalog.registerTableResponse(id, metadataLocation);
```

`catalog.registerTable(id, metadataLocation)` returns a writable table handle.
Use `createTableResponse()` or `registerTableResponse()` when your code needs
the REST response fields such as `config`, storage credentials, or the ETag.

## Pass cancellation and drop options

Pass the connection signal in the options object. This places the signal with
the other connection settings:

```ts
const catalog = await RestCatalog.connect(endpoint, {
  ...catalogOptions,
  signal,
});
```

`RestTable.refresh()` takes an options object. `LocalTable.refresh()` also
accepts `{ signal }`:

```ts
const latest = await table.refresh({ signal });
```

Pass purge and cancellation options together when dropping a table. SQL
catalogs use the same object shape:

```ts
await catalog.dropTable(id, { purge: true, signal });
```

For REST catalog connections, put the signal in the options object in place
of the former third `connect()` argument. For REST `dropTable()`, put
`purge` and `signal` in one options object.

`createNamespace()` now completes with `void`. Call `loadNamespace()` when
you need the namespace properties. `dropNamespace()` and `dropTable()` return
a boolean result.

## Use shared table metadata

Catalog-backed table handles expose typed metadata helpers. Use
`currentSnapshot()`, `spec()`, `properties()`, `location()`, `uuid()`, and
`refs()` to read common values from the cached table metadata.
