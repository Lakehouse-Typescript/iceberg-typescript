# Build an Iceberg REST catalog server

[Project overview](../README.md) · [Quick start](../README.md#quickstart) · [CLI](../README.md#command-line) · [Features](../FEATURES.md) · [Guide](../GUIDE.md)

Use `iceberg-typescript/server` to let other apps connect to your catalog
over HTTP. This guide explains access checks, roles, table responses, signed
storage requests, safe retries, and scan planning.

On this page

- [Start the server](#start-the-server)
- [Query over HTTP](#query-over-http)
- [Authorize catalog requests](#authorize-catalog-requests)
- [Verify OIDC bearer tokens](#verify-oidc-bearer-tokens)
- [Define attribute policies with Cedar](#define-attribute-policies-with-cedar)
- [Record authorization decisions](#record-authorization-decisions)
- [Read catalog change events](#read-catalog-change-events)
- [Manage catalog roles and grants](#manage-catalog-roles-and-grants)
- [Customize responses](#customize-catalog-and-table-responses)
- [Sign storage requests](#sign-storage-requests)
- [Retry changes safely](#retry-changes-safely)
- [Plan large scans](#plan-large-scans)

## Start the server

The REST handler accepts a Fetch `Request` and returns a `Response`. The
first-party SQLite catalog is a quick way to run a local server. Install the
package with Bun:

```sh
bun add iceberg-typescript
```

Save this as `server.mjs`:

```js
import { SQLiteCatalog } from 'iceberg-typescript/catalog-sql';
import { createIcebergRestHandler } from 'iceberg-typescript/server';

const catalog = await SQLiteCatalog.open('./catalog.db', {
  name: 'local',
  warehouse: './warehouse',
});
const handler = createIcebergRestHandler(catalog, {
  allowUnauthenticated: true,
});
const server = Bun.serve({
  hostname: '127.0.0.1',
  port: 8181,
  fetch: handler,
});

console.log(`REST catalog listening at ${server.url}`);
```

Run `bun server.mjs`, then inspect the catalog configuration:

```sh
curl http://127.0.0.1:8181/v1/config
```

This example binds to the local machine for development. For a shared
deployment, add the authorization, storage, and retry options shown below.
For Deno, host it with `Deno.serve({ port: 8181 }, handler)`. In Node.js,
pass the handler through your server framework's Fetch adapter.

Use `onError(error, { request, action })` to report caught request errors.
The handler continues to return its normal Iceberg error response after the
callback runs.

When your app supplies identity and storage callbacks, configure the handler
with the options it needs:

```ts
const configuredHandler = createIcebergRestHandler(catalog, {
  authorize: authorizeCatalogRequest,
  resolvePrincipal: (request) => verifiedPrincipal(request),
  loadStorageCredentials,
  signStorageRequest: signObjectStorageRequest,
  scanPlanStore,
  scanPlanBatchSize: 100,
  scanPlanLifetimeMs: 30 * 60 * 1000,
  idempotency: {
    store: idempotencyStore,
    keyLifetime: 'PT30M',
    scope: 'analytics-warehouse',
  },
});
```

The local example lets callers use the catalog. For a shared catalog, provide
an `authorize` callback and a `resolvePrincipal` callback. The resolver checks
the caller and returns a stable principal ID before the server reads the
request body. The server adds this ID to each authorization context. RBAC and
Cedar authorizers pass their configured resolver to the handler. The default
for `allowUnauthenticated` is `false`.

Pass `configuredHandler` to the same server adapter in place of the local
`handler`.

## Query over HTTP

Use the [iceberg-catalog SQL service][catalog-sql] to run SQL against your
REST catalog. Send `query` and optional `parameters` to `POST /v1/sql`. For
writes, enable SQL writes on the server and send `"mode": "execute"`.

[catalog-sql]: https://www.npmjs.com/package/iceberg-catalog

## Authorize catalog requests

Use `createIcebergRestRBACAuthorizer` with a PostgreSQL or SQLite grant store
to check access with role-based access control (RBAC). A grant lets a user or
role perform an action on a catalog, namespace, or table. Get user identities
from your sign-in provider. The store saves grants and roles. Your provider
handles login credentials.

Warehouse deployments can enable recoverable deletes with
`softDelete: { retentionMs }`. The
[warehouse guide](warehouse-catalogs.md#recover-deleted-tables-and-views)
covers retention, restore, and scheduled expiry cleanup.

```ts
import { createIcebergRestRBACAuthorizer } from 'iceberg-typescript/server';
import { PostgreSQLRestAuthorizationStore } from
  'iceberg-typescript/catalog-sql';

const authorizationStore = await PostgreSQLRestAuthorizationStore.open(pool);
await authorizationStore.grant({
  catalogId: 'analytics',
  subject: { type: 'role', id: 'analytics_readers' },
  resource: { type: 'namespace', namespace: ['analytics'] },
  action: 'table.read',
});

const authorize = createIcebergRestRBACAuthorizer({
  catalogId: 'analytics',
  store: authorizationStore,
  catalogRoleStore: authorizationStore,
  resolvePrincipal: (request) => verifiedPrincipal(request),
});
```

A catalog grant applies to every table in that catalog. A namespace is a
group of tables, like a folder. Grants on a namespace also apply to its child
groups and tables. An action such as `table.*` covers matching table actions.
To use SQLite, open `SQLiteRestAuthorizationStore` with your database.

Table data access has separate actions. Grant `table.data.read` for scan plans,
read-only storage credentials, and signed `GET` or `HEAD` requests. Grant
`table.data.write` for writes and commits that include files. It also allows
reads. Metadata-only commits still use `table.commit`. Scan routes also need
their matching `table.scan` action. Remote signing also needs `table.sign`.
Requests for vended credentials need a data grant. Credential vendors get the
maximum access allowed by the grants. Their `access` option can reduce it.

```ts
await authorizationStore.grant({
  catalogId: 'analytics',
  subject: { type: 'role', id: 'analytics_readers' },
  resource: { type: 'namespace', namespace: ['analytics'] },
  action: 'table.data.read',
});
```

Use `table.drop` to remove a table from the catalog. Add `table.purge` when a
request should also delete the table files. This lets you grant those actions
separately.
Registering with `overwrite: true` also requires `table.drop`, along with
`table.create`.

With the RBAC authorizer, table and view grants follow a resource when it is
renamed. Grants are removed when it is dropped, unregistered, or recoverably
deleted. Apply grants again after restoring a recoverable deletion.

SQLite and PostgreSQL catalogs can move and remove grants in the same database
transaction as a namespace drop, rename, drop, unregister, or recoverable
deletion. When the authorizer exposes grant mutation callbacks, the default
`resourceGrantMutationMode` uses this catalog transaction when available. Set
it to `'authorizer'` when the grant store lives in a separate database and the
authorizer should apply the grant changes.

Set `filterUnauthorizedListings: true` to filter namespace, table, view, and
function listings by item access.

If the parent list check succeeds, the server returns all children. If it is
denied, the server checks each child with its matching `*.read` action and
returns the visible children. The same `authorize` callback handles both
checks. For paginated catalogs, follow `next-page-token` until it is `null`.
Follow the token even on pages with an empty list of visible identifiers.

```ts
const handler = createIcebergRestHandler(catalog, {
  authorize,
  filterUnauthorizedListings: true,
});
```

### Verify OIDC bearer tokens

Use `createIcebergRestOidcPrincipalResolver` to verify access tokens from an
OpenID provider, then pass the resulting identity resolver to RBAC or Cedar.
The resolver checks the issuer, audience, signature, expiration, and
access-token type, and reads the subject and role IDs from verified claims
using Node.js crypto.

```ts
import {
  createIcebergRestOidcPrincipalResolver,
  createIcebergRestRBACAuthorizer,
} from 'iceberg-typescript/server';

const resolvePrincipal = await createIcebergRestOidcPrincipalResolver({
  issuer: 'https://identity.example.com/',
  audience: 'iceberg-analytics',
  jwksUrl: 'https://identity.example.com/.well-known/jwks.json',
  rolesClaim: 'groups',
});
const authorize = createIcebergRestRBACAuthorizer({
  catalogId: 'analytics',
  store: authorizationStore,
  resolvePrincipal,
});

const handler = createIcebergRestHandler(catalog, {
  authorize,
  properties: {
    'oauth2-server-uri': 'https://identity.example.com/oauth2/token',
    scope: 'catalog',
  },
});
```

The resolver defaults to the `sub` and `groups` claims. Set `subjectClaim` and
`rolesClaim` for your provider's claim names. It accepts signed JWT bearer
tokens with `at+jwt` or `application/at+jwt` types by default, uses the
provider's rotating JWKS, and includes the issuer with the subject in each
principal ID. Set `acceptedTokenTypes` when your provider uses another access
token profile. Configure client credentials at the external identity provider
and provide them to clients through their secret manager.
The server publishes `oauth2-server-uri` and `scope` through `/config` for
clients that use the catalog defaults.

### Exchange OAuth client credentials

Use `issueOAuthToken` to serve the Iceberg client-credentials flow at
`/v1/oauth/tokens`. The callback receives credentials from either HTTP Basic
authentication or the form body. Connect it to your identity provider or token
service and return its access token; the catalog sends the standard OAuth
response and marks it as non-cacheable.

```ts
const handler = createIcebergRestHandler(catalog, {
  authorize,
  properties: {
    'oauth2-server-uri': 'https://catalog.example.com/v1/oauth/tokens',
  },
  issueOAuthToken: async ({ clientId, clientSecret, scope }) => {
    const token = await tokenService.exchange({
      clientId,
      clientSecret,
      scope,
    });
    return token && {
      accessToken: token.accessToken,
      expiresIn: token.expiresIn,
      ...(token.scope !== undefined && { scope: token.scope }),
    };
  },
});
```

Return `undefined` for an invalid client. Return an OAuth failure with
`error: 'invalid_scope'` or `error: 'unauthorized_client'` when those conditions
apply. Configure clients with the published endpoint and their credentials in
their secret manager.

### Define attribute policies with Cedar

Use Cedar policies when access depends on attributes from your identity
provider or catalog metadata. Install the optional policy engine with
`bun add @cedar-policy/cedar-wasm`, then create the authorizer once during
server startup. The factory validates the policy and schema before returning
the request callback.

```ts
import { createIcebergRestCedarAuthorizer } from 'iceberg-typescript/server';

const authorize = await createIcebergRestCedarAuthorizer({
  catalogId: 'analytics',
  policies: `
    permit (
      principal in Iceberg::Role::"analytics_readers",
      action == Iceberg::Action::"authorize",
      resource
    )
    when {
      context.operation == "table.read" &&
      resource.attributes.classification == "public"
    };
  `,
  resolvePrincipal: (request) => verifiedPrincipal(request),
  resolvePrincipalAttributes: (request, principal) =>
    verifiedClaims(request, principal),
  resolveResourceAttributes: (context) =>
    loadGovernanceAttributes(context),
});

const handler = createIcebergRestHandler(catalog, { authorize });
```

The principal resolver supplies verified identity and role IDs. Attribute
resolvers can add verified identity claims, resource tags, or request details
for policy conditions.

Resources have a hierarchy: catalog, namespace, then table, view, or
function. Cedar policies can use `resource in ...` to apply a rule to a parent
and its descendants. The default schema gives each resource `kind`,
`catalogId`, `namespace`, `name`, and an `attributes` record. The request's
action, method, and path are available as context. Pass `schema` to use your
own Cedar schema. Use the audit stores below to record decisions.

## Record authorization decisions

Save authorization decisions with the SQLite or PostgreSQL audit store. For
each request, the store records the caller, action, catalog resource, time,
and result. The result is allowed, denied, or a store error. The server saves
the record before it returns a response.

```ts
import {
  PostgreSQLRestAuthorizationAuditStore,
  PostgreSQLRestAuthorizationStore,
} from 'iceberg-typescript/catalog-sql';
import { createIcebergRestRBACAuthorizer } from 'iceberg-typescript/server';

const authorizationStore = await PostgreSQLRestAuthorizationStore.open(pool);
const auditStore = await PostgreSQLRestAuthorizationAuditStore.open(pool);
const authorize = createIcebergRestRBACAuthorizer({
  catalogId: 'analytics',
  store: authorizationStore,
  auditStore,
  resolvePrincipal: (request) => verifiedPrincipal(request),
});
```

## Read catalog change events

SQLite and PostgreSQL catalogs keep an ordered event feed. It records table
and view creation, metadata commits, renames, and deletion. Each event is
written in the same database transaction as its catalog change.

Pass `loadWarehouseCatalog` to route each warehouse to its SQLite or
PostgreSQL catalog:

```ts
const managementHandler = createIcebergRestManagementHandler({
  registry,
  authorize: authorizeManagementRequest,
  loadWarehouseCatalog: (warehouse) => catalogForWarehouse(warehouse),
});
```

Fetch a page and save its opaque token to resume from the next event:

```http
GET /management/v1/warehouse/analytics/change-events?pageSize=100
```

The response includes an `events` array and a `next-page-token`. Event IDs are
strings. Renamed objects include both `identifier` and
`previous-identifier`. A custom server catalog can provide the same feed by
implementing `listCatalogChangeEventsPage`.

Events created during authenticated REST requests also include
`principal: { id }` and `request: { id, method, path }`. The recorded path is
the URL path.

Authorize reads with the `catalog-change.list` management action. The
authorization audit store shows the principal, action, resource, and result
for each access decision.

## Manage catalog roles and grants

Pass the stores to `createIcebergRestManagementHandler` to manage grants and
read the history through the authenticated management API:

```ts
const managementHandler = createIcebergRestManagementHandler({
  registry,
  authorize: authorizeManagementRequest,
  grantStore: authorizationStore,
  catalogRoleStore: authorizationStore,
  auditStore,
  resolveAuditPrincipal: (request) => verifiedPrincipal(request),
});
```

### Create catalog roles and bind identities

Create catalog-scoped roles and bind verified identity-provider role IDs to
them through the management handler:

```http
POST /management/v1/catalog/analytics/roles
Content-Type: application/json

{"role-id":"analytics_readers","properties":{"team":"analytics"}}
```

```http
POST /management/v1/catalog/analytics/roles/analytics_readers/bindings
Content-Type: application/json

{"identity-role-id":"group-8d14"}
```

### Grant privileges and update roles

Grant privileges to that catalog role with subject type `catalog-role`. The
RBAC authorizer maps only role IDs returned by `resolvePrincipal` to bindings
for the selected catalog; direct identity-provider role grants remain
available with subject type `role`. Listing roles and bindings uses `GET` on
their collection paths, and deleting a role removes its bindings and grants.
Update role properties with a versioned `PUT`:

```http
PUT /management/v1/catalog/analytics/roles/analytics_readers
Content-Type: application/json

{"current-version":1,"properties":{"team":"data-platform"}}
```

The returned `entity-version` advances with each update, and stale versions
receive a conflict response. The management authorization callback receives
`role.list`, `role.create`, `role.read`, `role.update`, `role.delete`, and
`role.binding.*` actions with catalog and role IDs.

### Apply grants in batches

Apply an idempotent batch with `POST /management/v1/catalog/analytics/grants`.
Writes and deletes in one request are applied atomically, with up to 100
changes per batch:

```json
{
  "writes": [
    {
      "subject": { "type": "catalog-role", "id": "analytics_readers" },
      "resource": { "type": "namespace", "namespace": ["analytics"] },
      "action": "table.read"
    }
  ],
  "deletes": []
}
```

### Review grants and audit history

List a resource's grants with a paginated `GET` request. The resource type
defaults to `catalog`. For a namespace or object, pass each namespace part as
a repeated `namespace` query parameter. Also pass `name` for an object. For
example, use `GET /management/v1/catalog/analytics/grants` with
`resourceType=namespace` and `namespace=analytics`.

The callback receives `grant.list` or `grant.apply`, the catalog ID, and the
resource or grant set. If you provide `resolveAuditPrincipal`, management
authorization decisions are added to the catalog decision history. Audit
readers need the `audit.list` action for the catalog they query. Filter the
history with `principalId`, `action`, and `outcome`, then follow
`next-page-token`. For a single-host catalog, use
`SQLiteRestAuthorizationAuditStore.open(database)` for the same audit API.

## Customize catalog and table responses

The REST API can list and load function metadata. For a long list, use
`pageSize` and `pageToken` to read one page at a time. A load response includes
the function metadata and its location.

### Check namespace and table resources

Use `HEAD` to check whether a namespace or table exists. The table unregister
endpoint removes the table name from the catalog and returns its final
metadata and location. The table files stay in storage.

### Report scan and commit metrics

Set `reportMetrics` to receive scan and commit reports from REST clients.
The handler checks each report and confirms that its table exists. When you
provide this callback, the server advertises the metrics endpoint.

### Enrich table responses

Use `loadTableEnrichment` to add `config`, `readRestrictions`, and `labels` to
a load or create response. The callback receives the request,
table ID, metadata, and metadata location. Its values are part of the table's
ETag, so clients can see when these details change.

Table commits return `metadata` and `metadata-location`. Load the table after
a commit to refresh credentials, configuration, labels, and read restrictions.

A load response includes an `ETag` when the metadata location is available.
An ETag is a version tag for the response. On the next request, a client can
send that tag in `If-None-Match`. The server returns `304 Not Modified` when
the table and query settings match the cached version.

### Choose which snapshots to return

Table loading supports `snapshots=all` (the default) and `snapshots=refs`.
Refs mode returns snapshots referenced by branches and tags. It also returns
the current snapshot when the metadata omits the refs map. Clients can load older
history when needed.

### Page through catalog listings

For the first page, send an empty `pageToken`. The last page has
`next-page-token: null`. If you leave out `pageToken`, the server returns the
full listing in one response.

PostgreSQL and SQLite catalogs read each page directly from the database.
They start the next page after the last item from the previous page. A custom
server catalog can implement `listNamespacesPage`, `listTablesPage`,
`listViewsPage`, and `listFunctionsPage` to build pages from its own storage.

## Delegate storage access

### Keep table storage isolated

Catalog tables use a separate storage root under their namespace location.
Set the namespace `location` when you create the namespace to choose its
warehouse path. A new table's custom `location` must be an empty child of that
namespace location.

The catalog checks that table metadata, data, manifests, statistics, and
snapshot files stay under the table root. It also checks that each table has
a distinct, non-overlapping storage root. Credential vendors and request
signers can then use this single root to limit access to each table.

For REST `stage-create`, the catalog assigns a unique location beneath the
namespace before returning staged metadata. Regular table creation can set
`location` when it needs a custom root.

Staged location reservations expire after six hours. A new create request for
the same table claims a fresh reservation, and only the matching staged commit
can publish it.

### Vendor temporary S3 credentials

Use `createS3StorageCredentialVendor` to assume an AWS role and return
temporary credentials scoped by an STS session policy. By default, the policy
covers the S3 table location and grants read/write access. Select `read-only`
with the vendor's `access` option to narrow its permissions further. The
server caps each credential response to the access granted by the
authorization callback. Set the client's `X-Iceberg-Access-Delegation` header
to `vended-credentials` to request credentials.

```ts
import {
  createIcebergRestHandler,
  createS3StorageCredentialVendor,
} from 'iceberg-typescript/server';

const loadStorageCredentials = createS3StorageCredentialVendor({
  roleArn: 'arn:aws:iam::123456789012:role/iceberg-table-access',
  region: 'us-east-1',
});

const handler = createIcebergRestHandler(catalog, {
  authorize: authorizeCatalogRequest,
  resolvePrincipal: (request) => verifiedPrincipal(request),
  loadStorageCredentials,
  properties: { 'client.region': 'us-east-1' },
});
```

The assumed role's identity policy and trust policy must allow the server to
assume it and grant the selected S3 actions. STS intersects those role
permissions with the table-scoped session policy. The helper includes the
credential expiration and refresh endpoint in the table response for Iceberg
Java clients. Call `loadStorageCredentials.close()` when the server shuts down
to close cached STS clients.

For tables with artifacts in multiple S3 paths, return each path from the
`locations` resolver. The session policy covers those paths and Iceberg Java
receives one S3 credential entry for the table.
For SSE-KMS encrypted tables, return the table's key ARNs from `kmsKeyArns` so
the session policy can include the matching KMS actions. Set `region` when
vending KMS credentials so KMS use is limited to S3 requests for the table's
scoped object paths.

Install the AWS STS SDK package with your package manager:

```sh
bun add @aws-sdk/client-sts
```

The client can request vended credentials through its catalog headers. For
Spark, set
`spark.sql.catalog.<catalog>.header.X-Iceberg-Access-Delegation` to
`vended-credentials`.

### Vendor temporary GCS credentials

Use `createGcsStorageCredentialVendor` to exchange the server's Google
credentials for a downscoped Cloud Storage token. The access boundary limits
object reads, writes, deletes, and listings to the table location. The default
uses Application Default Credentials and grants read/write access. The server
caps each credential response to the access granted by the authorization
callback. Set the vendor's `access` option to narrow it further.

```sh
bun add google-auth-library
```

```ts
import {
  createGcsStorageCredentialVendor,
  createIcebergRestHandler,
} from 'iceberg-typescript/server';

const loadStorageCredentials = createGcsStorageCredentialVendor();

const handler = createIcebergRestHandler(catalog, {
  authorize: authorizeCatalogRequest,
  resolvePrincipal: (request) => verifiedPrincipal(request),
  loadStorageCredentials,
});
```

The server identity needs the selected Cloud Storage role on each table bucket.
Credential access boundaries narrow those permissions to the table prefixes.
Set `authClient` to provide an existing Google auth client. If a table has
files in several GCS paths, return each path from `locations`. The access
boundary keeps each path restriction. Clients still receive one GCS
credential entry. The response includes the GCS credential refresh endpoint
for Java clients.

### Vendor temporary Azure credentials

Use `createAzureStorageCredentialVendor` to sign a short-lived user delegation
SAS for each table directory. By default, it uses Azure DefaultAzureCredential
and HTTPS. It grants read and write access for one hour on Azure Storage.
OneLake limits SAS tokens to one hour, including a clock-skew margin.

Set `access` to `read-only` to reduce permissions. You can also set a
different duration or provide a `tokenCredential` or endpoint for your server.
The authorization callback sets the maximum access in each credential
response.

```sh
bun add @azure/identity @azure/storage-blob @azure/storage-file-datalake
```

```ts
import {
  createAzureStorageCredentialVendor,
  createIcebergRestHandler,
} from 'iceberg-typescript/server';

const loadStorageCredentials = createAzureStorageCredentialVendor({
  durationSeconds: 3600,
});

const handler = createIcebergRestHandler(catalog, {
  authorize: authorizeCatalogRequest,
  resolvePrincipal: (request) => verifiedPrincipal(request),
  loadStorageCredentials,
});
```

Give the server identity an Azure role that can request user delegation keys.
Also grant the data access needed for the selected operations. Azure checks
the role and directory SAS together. The returned token stays within the table
directory.

Set a duration of just under seven days to allow for clock skew. OneLake uses
a directory SAS with list permission and a one-hour maximum lifetime. The
response includes the ADLS credential refresh endpoint for Java clients.

For tables with artifacts in multiple Azure paths, return each path from
`locations` together with one directory root per storage account. The helper
issues one refreshable token for each account root and covers its nested paths.

### Sign storage requests

Use `createS3StorageRequestSigner` to sign S3 requests with SigV4. It checks
that each URI points to an object under the table's S3 location before using
the resolved credentials. Provide credentials from your secret store or cloud
identity for each request. The authorization callback must allow `table.sign`
and the matching data action: `table.data.read` for `GET` and `HEAD`, or
`table.data.write` for other methods.

```ts
import {
  createIcebergRestHandler,
  createS3StorageRequestSigner,
} from 'iceberg-typescript/server';

const signStorageRequest = createS3StorageRequestSigner({
  region: 'us-east-1',
  credentials: ({ identifier }) =>
    credentialStore.forTable(identifier),
});

const handler = createIcebergRestHandler(catalog, {
  authorize: authorizeCatalogRequest,
  resolvePrincipal: (request) => verifiedPrincipal(request),
  signStorageRequest,
});
```

Install the Smithy signing packages with your package manager:

```sh
bun add @smithy/hash-node @smithy/protocol-http @smithy/signature-v4
```

For S3-compatible storage, set its endpoint and addressing style. A path-style
endpoint keeps the bucket in the URI path:

```ts
const signStorageRequest = createS3StorageRequestSigner({
  region: 'us-east-1',
  endpoint: 'https://objects.example.com',
  pathStyle: true,
  credentials: ({ identifier }) =>
    credentialStore.forTable(identifier),
});
```

In a warehouse handler, create the signer in `serverOptionsForWarehouse` so
each warehouse can resolve its own storage credentials and endpoint. The
server advertises the signing endpoint and enables remote signing in catalog
defaults when this signer is configured.

## Retry changes safely

An idempotency store applies a request once and saves its response. If a
client retries with the same key and request content, the store returns the
saved response. Use a new key when the request content changes. Reusing a key
with different content returns `IdempotencyKeyReused`.

The store implements `IcebergRestIdempotencyStore`. Its `run` method keeps
successful responses and predictable client errors for at least the
advertised time. Temporary and server errors can be retried. The server checks
access on every request, including retries. The request fingerprint includes
the stable principal ID. Only the caller that made the request can get its
saved response.

When the store is configured, `GET /v1/config` includes
`idempotency-key-lifetime`, so compatible clients attach UUIDv7 keys to
mutations and reuse them for retries. Share a durable store across server
replicas, and give each catalog a stable `scope` when the store serves more
than one catalog. The default lifetime is `PT30M`.

## Plan large scans

A scan reads table files. The handler creates a scan plan and returns file
tasks through the Iceberg REST API. Use `scanPlanStore` to send large plans in
batches of `scanPlanBatchSize`. The store keeps the first result and maps task
tokens to later batches until they expire.

If you run several server copies, use shared durable storage with
`IcebergRestScanPlanStore`. Clients can read a task again or cancel a plan
early. The default handler returns the full plan in one response.

For native draft v4 plans, the server includes an empty `column-files` list
for each data file with zero column updates. It looks up each shared Puffin file's total
size once per plan using the table's `FileIO.size`. Custom table loaders
can provide `puffinFileSize(path, signal)` or include the full file size
in each planned deletion vector.
The client resolves relative paths for retained position and equality
deletes against the table location after an upgrade.

For a PostgreSQL-backed server, create the scan plan store from the same pool
used by the catalog:

```ts
import { PostgreSQLRestScanPlanStore } from 'iceberg-typescript/catalog-sql';

const scanPlanStore = await PostgreSQLRestScanPlanStore.open(pool);
```

The store creates its tables in the schema used by the database connection.
All server processes can share these tables. The store removes expired plans
and task tokens as requests arrive.

For a server running on one machine with a file-backed SQLite catalog, open
the store on the same database file. Close it when the server shuts down:

```ts
import { SQLiteRestScanPlanStore } from 'iceberg-typescript/catalog-sql';

const scanPlanStore = await SQLiteRestScanPlanStore.open('catalog.db');
```

### Set the incremental scan boundary

An incremental scan reads changes starting from a table snapshot. By default,
the result starts after the starting snapshot and includes the ending snapshot.
To include the starting snapshot, set
`rest-scan-planning.start-snapshot-inclusive` to `true` in the catalog
properties. REST clients read this setting from the catalog.

