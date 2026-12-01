# Connect to an Iceberg REST catalog

Read an existing Iceberg table from Node.js with `iceberg-typescript/rest`.
The catalog finds the table by name. Its files are stored in S3 or in
storage that works with the S3 API.

- Run `npm install iceberg-typescript @aws-sdk/client-s3` in your app.
  For remote signing, also install
  `@smithy/protocol-http`.
- Have your catalog URL, table name, and read permissions ready. Use HTTPS
  for remote catalogs.

On this page

- [Start your script](#start-your-script)
- [Polaris](#polaris)
- [Project Nessie](#project-nessie)
- [Gravitino](#gravitino)
- [Lakekeeper](#lakekeeper)
- [List and scan](#list-and-scan)
- [Run a REST catalog](#run-a-rest-catalog)

## Start your script

Save this in `catalog.mjs`, add the connection block for your catalog, then
add [List and scan](#list-and-scan) at the bottom.

```js
import { RestCatalog } from 'iceberg-typescript/rest';

const env = process.env;
const s3 = {
  ...(env.ICEBERG_S3_REGION && { region: env.ICEBERG_S3_REGION }),
  ...(env.ICEBERG_S3_ENDPOINT && {
    endpoint: env.ICEBERG_S3_ENDPOINT,
    pathStyle: env.ICEBERG_S3_PATH_STYLE !== 'false',
  }),
};
```

For custom S3 storage, set `ICEBERG_S3_ENDPOINT` to the endpoint advertised by
the catalog and reachable from your app. Set `ICEBERG_S3_REGION` if your
deployment needs a region override.

## Polaris

Use the endpoint ending in `/api/catalog` and the Polaris catalog name as the
warehouse. The example uses a realm-scoped service principal and requests
temporary S3 credentials. For Polaris's built-in token broker, set
`ICEBERG_OAUTH_TOKEN_URL` to the catalog URL followed by `/v1/oauth/tokens`.

```js
const polarisRealm = { 'Polaris-Realm': env.POLARIS_REALM };
const catalog = await RestCatalog.connect(env.ICEBERG_CATALOG_URL, {
  warehouse: env.ICEBERG_WAREHOUSE,
  headers: polarisRealm,
  oauth2: {
    tokenUrl: env.ICEBERG_OAUTH_TOKEN_URL,
    tokenHeaders: polarisRealm,
    clientId: env.ICEBERG_CLIENT_ID,
    clientSecret: env.ICEBERG_CLIENT_SECRET,
    scope: 'PRINCIPAL_ROLE:ALL',
  },
  accessDelegation: 'vended-credentials',
  s3,
});
```

Set `POLARIS_REALM` to the realm that owns the catalog. For a realm with an
external identity provider, use the provider's token endpoint, scope, and
required token headers. [Polaris REST setup]

## Project Nessie

Set `ICEBERG_CATALOG_URL` to the endpoint ending in `/iceberg`. To choose a
branch and warehouse, add a suffix such as `/experiments%2Fweek-1|sales`.
Encode the reference name as one URL segment. Use a tag to read a fixed
version or a branch when you want to write.

```js
const catalog = await RestCatalog.connect(env.ICEBERG_CATALOG_URL, {
  token: env.ICEBERG_TOKEN,
  accessDelegation: 'remote-signing',
  s3,
});
```

Set `ICEBERG_TOKEN` when your Nessie service authenticates with a bearer
token. Choose `vended-credentials` if your warehouse supplies S3 session
credentials. [Nessie REST setup]

## Gravitino

Use the Gravitino Iceberg REST service URL ending in `/iceberg` and set
`ICEBERG_WAREHOUSE` to the Gravitino Iceberg catalog name. The client uses the
prefix returned by the service during connection.

```js
const catalog = await RestCatalog.connect(env.ICEBERG_CATALOG_URL, {
  warehouse: env.ICEBERG_WAREHOUSE,
  token: env.ICEBERG_TOKEN,
  accessDelegation: 'vended-credentials',
  s3,
});
```

The example asks the catalog for temporary S3 credentials. Set
`ICEBERG_TOKEN` when connecting to a service that expects a bearer token. For
a trusted local development catalog that shares your filesystem, use
`allowLocalFileIO: true` in place of the S3 and delegation options.
[Gravitino REST setup]

## Lakekeeper

Use the endpoint ending in `/catalog` and a warehouse name. For a warehouse
in another project, set `ICEBERG_WAREHOUSE` to `<project-id>/<warehouse>`.
Use the token endpoint and machine client from your Lakekeeper identity
provider.

```js
const catalog = await RestCatalog.connect(env.ICEBERG_CATALOG_URL, {
  warehouse: env.ICEBERG_WAREHOUSE,
  oauth2: {
    tokenUrl: env.ICEBERG_OAUTH_TOKEN_URL,
    clientId: env.ICEBERG_CLIENT_ID,
    clientSecret: env.ICEBERG_CLIENT_SECRET,
    ...(env.ICEBERG_OAUTH_SCOPE && { scope: env.ICEBERG_OAUTH_SCOPE }),
  },
  accessDelegation: 'vended-credentials',
  s3,
});
```

You can also use a bare warehouse name with an `x-project-id` catalog header.
If your warehouse signs S3 requests, set `accessDelegation` to
`'remote-signing'`. For a local development server with authentication
disabled, omit the `oauth2` option. [Lakekeeper connection setup]

## List and scan

Add this to your script and run `node catalog.mjs events analytics` to read
`analytics.events`. Pass each namespace part as a separate argument for a
nested namespace. The client chooses a scan planning mode based on the
catalog's advertised capabilities.

```js
const [name, ...namespace] = process.argv.slice(2);
if (!name || namespace.length === 0) {
  throw new Error('Pass the table name followed by the namespace.');
}

for await (const table of catalog.iterateTables(namespace)) {
  console.log('Table:', table.name);
}

const id = { namespace, name };
const { metadata } = await catalog.loadTableMetadata(id);
console.log('Iceberg version:', metadata['format-version']);

for await (const row of catalog.scan(id, { limit: 5 })) {
  console.log(row);
}
```

To write to a test table with a `long` column named `id`, use
`await catalog.append(id, [{ id: 1n }])` with an identity that has write access.
Run the script again to see the committed row. [Table API guide]

## Run a REST catalog

Use `iceberg-typescript/server` to expose a catalog through the Iceberg REST
API. The handler accepts an `IcebergRestServerCatalog` and an authorization
callback, with optional storage credential vending.

```ts
import { createIcebergRestHandler } from 'iceberg-typescript/server';

const handler = createIcebergRestHandler(catalog, {
  authorize: authorizeCatalogRequest,
  loadStorageCredentials,
  signStorageRequest: signObjectStorageRequest,
  idempotency: {
    store: idempotencyStore,
    keyLifetime: 'PT30M',
    scope: 'analytics-warehouse',
  },
});
```

Function metadata is available through the Iceberg REST list and load
endpoints. Function listings support `pageSize` and `pageToken`, and loads
return the function metadata with its metadata location.

Provide `signStorageRequest` to enable table-scoped remote storage signing.
The callback receives the table location and request details so it can limit
signatures to that table's files. The server advertises the sign endpoint and
enables remote signing in catalog defaults when no explicit value is supplied.

The idempotency store implements `IcebergRestIdempotencyStore`. Its `run`
method atomically executes a mutation once, then replays its response for the
same key and request fingerprint. It rejects a key paired with different
request content using `IdempotencyKeyReused`, retains successful and
deterministic client-error responses for at least the advertised lifetime,
and leaves transient and server errors retryable. Authorization runs on every
request before the store can replay a response.

When the store is configured, `GET /v1/config` includes
`idempotency-key-lifetime`, so compatible clients attach UUIDv7 keys to
mutations and reuse them for retries. Share a durable store across server
replicas, and give each catalog a stable `scope` when the store serves more
than one catalog. The default lifetime is `PT30M`.

## Tested releases

The live suite covers listing, opening, appending to, and scanning Iceberg v2
tables with these catalog configurations.

| Catalog | Release | Live coverage |
| --- | --- | --- |
| Polaris | 1.9.0 | Realm OAuth2, pagination, vended and app-managed S3 |
| Nessie | 0.110.1 | Branch writes, tag reads, S3 vending and signing |
| Gravitino | 1.3.1 | Warehouse isolation, REST proxy commits, S3 vending |
| Lakekeeper | 0.15.1 | OIDC, project routing, S3 renewal and signing |

Use format v2 with Nessie 0.110.1. For app-managed S3 credentials, pass your
credential provider in `s3.credentials` and set `accessDelegation: false`.
[More storage options]

[Polaris REST setup]: https://polaris.apache.org/guides/rest-api/
[Nessie REST setup]: https://projectnessie.org/guides/iceberg-rest/
[Gravitino REST setup]:
  https://gravitino.apache.org/docs/1.3.1/iceberg-rest-service/
[Lakekeeper connection setup]: https://docs.lakekeeper.io/docs/latest/engines/
[Table API guide]: api.md
[More storage options]: configuration.md#file-io
