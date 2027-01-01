# Connect to an Iceberg REST catalog

[Project overview](../README.md) · [Quick start](../README.md#quickstart) · [CLI](../README.md#command-line) · [Features](../FEATURES.md) · [Guide](../GUIDE.md)

Use `iceberg-typescript/rest` to connect to a REST catalog from Node.js.
For SQLite or PostgreSQL, see the
[catalog guide](configuration.md#sqlite-and-postgresql-catalogs). To expose
one of those catalogs over HTTP, see the [REST server guide](rest-server.md).
A catalog stores table names and points to their data files. The files can be
in Amazon S3 or another S3-compatible service.

- Install `iceberg-typescript` and `@aws-sdk/client-s3` in your app. If the
  catalog signs storage requests for you, also install
  `@smithy/protocol-http`.
- For Databricks Unity Catalog, install `@databricks/sdk-auth` to use its
  credential providers.
- Have the catalog URL, table name, and permission to read the table ready.
  Use HTTPS when you connect to a remote catalog.

On this page

- [Start your script](#start-your-script)
- [Databricks Unity Catalog](#databricks-unity-catalog)
- [Polaris](#polaris)
- [Project Nessie](#project-nessie)
- [Gravitino](#gravitino)
- [Lakekeeper](#lakekeeper)
- [List and scan](#list-and-scan)
- [Choose storage access](#choose-storage-access)
- [Build a REST catalog server](#build-a-rest-catalog-server)

## Choose storage access

Use `accessDelegation: 'vended-credentials'` when the catalog issues temporary
storage credentials. Configure the matching `s3`, `gcs`, or `azure` client
options for the table's storage provider.

For an S3 catalog that signs storage requests, use
`accessDelegation: 'remote-signing'` and configure `s3`. A client can request
both with `accessDelegation: ['vended-credentials', 'remote-signing']`.
Use `accessDelegation: 'none'` with a configured `fileIO` when your app supplies
its own storage access.

When a request returns HTTP 406, check the catalog's response message and the
requested access mode. A server built with this package can issue credentials
through `loadStorageCredentials` and sign S3 requests through
`signStorageRequest`. Confirm that the vendor covers the table's storage
location and that the caller has the required data grant. Keep temporary
credentials out of logs.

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

## Databricks Unity Catalog

Use `UnityCatalog.connect` with the workspace URL, a Unity Catalog catalog name,
and credentials from the Databricks TypeScript SDK. The credential provider
supplies fresh request headers while the existing Iceberg REST client handles
table operations and storage access.

```ts
import { defaultCredentials } from '@databricks/sdk-auth/credentials';
import { UnityCatalog } from 'iceberg-typescript/unity-catalog';

const workspaceUrl = process.env.DATABRICKS_HOST;
if (!workspaceUrl) {
  throw new Error('Set DATABRICKS_HOST to your Databricks workspace URL.');
}

const catalog = await UnityCatalog.connect({
  workspaceUrl,
  catalog: process.env.ICEBERG_WAREHOUSE ?? 'main',
  credentials: defaultCredentials(),
  accessDelegation: 'vended-credentials',
  s3: {},
});
```

Set `DATABRICKS_HOST` to your workspace URL and configure authentication with a
Databricks profile or the `DATABRICKS_*` environment variables. Set
`ICEBERG_WAREHOUSE` to the Unity Catalog catalog name when it differs from
`main`. Grant the principal `EXTERNAL USE SCHEMA` on the target schema. For
managed Iceberg table creation, grant `USE CATALOG`, `USE SCHEMA`, and
`CREATE TABLE` as well.

## Polaris

Use the endpoint that ends in `/api/catalog`. Set the warehouse to the Polaris
catalog name. This example uses a realm-scoped service principal and requests
temporary S3 credentials. For Polaris's token broker, set
`ICEBERG_OAUTH_TOKEN_URL` to the catalog URL plus `/v1/oauth/tokens`.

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

Set `ICEBERG_CATALOG_URL` to the endpoint that ends in `/iceberg`. To choose a
branch and warehouse, add a suffix such as `/experiments%2Fweek-1|sales`.
Encode the reference name as one URL segment. Use a tag to read a fixed
version. Use a branch to write.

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

Set the Gravitino Iceberg REST service URL that ends in `/iceberg`. Set
`ICEBERG_WAREHOUSE` to the Gravitino Iceberg catalog name. The client uses the
prefix returned when it connects.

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

Use the endpoint that ends in `/catalog` and a warehouse name. For a warehouse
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

A namespace groups tables in a catalog, like a folder. In
`analytics.events`, `analytics` is the namespace and `events` is the table.
Add this code to your script. Run `node catalog.mjs events analytics` to read
the table. For a nested namespace, pass each part as a separate argument.
The client chooses who plans the read based on the catalog's features.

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

To write to a test table, give it a `long` column named `id`. Load its table
handle and call `await table.append([{ id: 1n }])` as a user or role with write
access. Run the script again to read the row. See the [Table API guide].

## Build a REST catalog server

Expose a catalog through the Iceberg REST API with `iceberg-typescript/server`.
The [REST server guide](rest-server.md) covers request authorization, roles and
grants, table responses, and scan planning.

## Tested releases

These tests list, open, append to, and scan Iceberg v2 tables with the
catalog versions below.

| Catalog | Release | Features tested |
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
