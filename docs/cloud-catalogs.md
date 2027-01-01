# Connect to a managed Iceberg catalog

[Project overview](../README.md) · [Quick start](../README.md#quickstart) · [CLI](../README.md#command-line) · [Features](../FEATURES.md) · [Guide](../GUIDE.md)

Use Node.js to read an existing table in a cloud catalog.

1. Run `npm install iceberg-typescript` in your app.
2. Save the connection example for your catalog as `cloud.mjs`.
3. Add the code from [List and scan](#list-and-scan) to list tables and read
   rows. Put it at the end of `cloud.mjs`.

On this page

- [AWS Glue](#aws-glue)
- [Google BigLake](#google-biglake)
- [Microsoft Fabric OneLake](#microsoft-fabric-onelake)

## AWS Glue

Use your AWS SDK credentials. For example, use a signed-in AWS profile or the
role attached to your application. Set `ICEBERG_AWS_REGION` to the Glue
catalog's region and `ICEBERG_WAREHOUSE` to its catalog ID. Give your
principal access to the tables through Glue and Lake Formation. This example
asks the catalog for temporary S3 credentials to read table files.

```sh
npm install @aws-sdk/client-s3 @aws-sdk/credential-provider-node \
  @smithy/hash-node @smithy/protocol-http @smithy/signature-v4
```

The credential provider resolves the default AWS credential chain. You can
also pass explicit credentials to `connectGlueCatalog()`.

```js
import { connectGlueCatalog } from 'iceberg-typescript/glue';

const catalog = await connectGlueCatalog({
  region: process.env.ICEBERG_AWS_REGION,
  warehouse: process.env.ICEBERG_WAREHOUSE,
  accessDelegation: 'vended-credentials',
});
```

For an S3 table bucket integrated with Glue, use its federated catalog ID,
for example `123456789012:s3tablescatalog/my-bucket`. Use a Glue database
or an S3 Tables namespace as the namespace argument to the scan script.
[AWS Glue Iceberg REST setup]

## Google BigLake

Use a Lakehouse runtime catalog. By default, the example asks the catalog for
temporary storage credentials. Set `ICEBERG_BIGLAKE_ACCESS` to `end-user` if
the catalog uses your app's credentials to read Cloud Storage.
Set `ICEBERG_WAREHOUSE` to
`bl://projects/PROJECT/catalogs/CATALOG` for a multi-bucket catalog, or
`gs://BUCKET` for a single-bucket catalog. Set `ICEBERG_BILLING_PROJECT`
to the Google Cloud project to charge for catalog API requests.

Install `google-auth-library` in your app and configure
[Application Default Credentials]. A short-lived OAuth access token in
`ICEBERG_TOKEN` also works for a manual smoke check.

```js
import { RestCatalog } from 'iceberg-typescript/rest';

const env = process.env;
let token = env.ICEBERG_TOKEN;
if (!token) {
  const { GoogleAuth } = await import('google-auth-library');
  const client = await new GoogleAuth({
    scopes: ['https://www.googleapis.com/auth/cloud-platform'],
  }).getClient();
  token = async () => {
    const access = await client.getAccessToken();
    if (!access.token) throw new Error('Expected a Google OAuth access token');
    return access.token;
  };
}
const vending = env.ICEBERG_BIGLAKE_ACCESS !== 'end-user';

const catalog = await RestCatalog.connect(
  'https://biglake.googleapis.com/iceberg/v1/restcatalog',
  {
    warehouse: env.ICEBERG_WAREHOUSE,
    token,
    headers: {
      'x-goog-user-project': env.ICEBERG_BILLING_PROJECT,
      ...(vending && { 'X-Iceberg-Access-Delegation': 'vended-credentials' }),
    },
    ...(vending ? {} : { accessDelegation: false }),
    gcs: vending ? {} : { token },
  },
);
```

In end-user mode, give the application identity access to the underlying
Cloud Storage objects as well. [BigLake REST setup]

## Microsoft Fabric OneLake

Set `ICEBERG_WAREHOUSE` to `<workspace-id>/<data-item-id>`. Use the
schema name as the namespace, for example `dbo` in a schema-less lakehouse.
Set `ICEBERG_TOKEN` to a Microsoft Entra access token for the Azure Storage
audience. For a long-running app, use the OAuth2 client configuration below
with an Entra application that can access the Fabric data item.

```js
import { RestCatalog } from 'iceberg-typescript/rest';

const env = process.env;
const authentication = env.ICEBERG_TOKEN
  ? { token: env.ICEBERG_TOKEN }
  : {
      oauth2: {
        tokenUrl: env.ICEBERG_OAUTH_TOKEN_URL,
        clientId: env.ICEBERG_CLIENT_ID,
        clientSecret: env.ICEBERG_CLIENT_SECRET,
        clientAuth: 'client_secret_post',
        scope: 'https://storage.azure.com/.default',
      },
    };
const catalog = await RestCatalog.connect(
  'https://onelake.table.fabric.microsoft.com/iceberg',
  {
    warehouse: env.ICEBERG_WAREHOUSE,
    ...authentication,
    accessDelegation: 'vended-credentials',
    azure: {},
  },
);
```

For the OAuth2 example, use your tenant's Entra v2 token endpoint as
`ICEBERG_OAUTH_TOKEN_URL`. OneLake provides storage credentials scoped to the
table's files. Use a native Iceberg table for appends. Fabric also exposes
compatible Delta tables for reads when Iceberg metadata conversion is enabled.
[OneLake Iceberg API] · [OneLake storage setup]

## List and scan

Add this code to the connection block. Run
`node cloud.mjs events analytics` to list tables in the namespace and read up
to five rows from `analytics.events`.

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

To try a write, use a temporary Iceberg v2 table with a `long` column named
`id`. With write access, load the table and run
`await table.append([{ id: 1n }])`.
Open a new connection and run the scan again to read the row.

Release checks run these guides against local protocol fixtures. Enable the
managed catalog checks to verify them against your cloud sandboxes.
[Run the sandbox checks](development.md#cloud-catalog-sandboxes)

[AWS Glue Iceberg REST setup]:
  https://docs.aws.amazon.com/glue/latest/dg/connect-glu-iceberg-rest.html
[Application Default Credentials]:
  https://cloud.google.com/docs/authentication/provide-credentials-adc
[BigLake REST setup]:
  https://docs.cloud.google.com/lakehouse/docs/credential-vending
[OneLake Iceberg API]:
  https://learn.microsoft.com/fabric/onelake/table-apis/table-apis-overview
[OneLake storage setup]:
  https://learn.microsoft.com/fabric/onelake/onelake-access-api
