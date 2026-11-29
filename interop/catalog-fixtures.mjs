import { execFile } from 'node:child_process';
import { randomUUID } from 'node:crypto';
import { cp, mkdtemp, rm, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { delimiter, join } from 'node:path';
import { pathToFileURL } from 'node:url';
import { promisify } from 'node:util';
import { CreateBucketCommand, S3Client } from '@aws-sdk/client-s3';
import pg from 'pg';
import { startCatalogIssuer } from './catalog-oidc-fixture.mjs';
import { availablePort, startFixture } from './fixture-process.mjs';

const run = promisify(execFile);
const accessKeyId = 'iceberg-fixture';
const secretAccessKey = 'iceberg-fixture-secret';
const region = 'us-west-2';
const bucket = 'iceberg-fixture';
const warehouse = 'interop';

async function jsonRequest(url, body, headers = {}, method = 'POST') {
  const response = await fetch(url, {
    method,
    headers: { 'Content-Type': 'application/json', ...headers },
    body: JSON.stringify(body),
    signal: AbortSignal.timeout(15_000),
  });
  if (!response.ok) {
    throw new Error(
      new URL(url).pathname +
        ' returned ' +
        response.status +
        ': ' +
        (await response.text()),
    );
  }
  const text = await response.text();
  return text ? JSON.parse(text) : undefined;
}

export function catalogFixture() {
  const cleanup = [];
  let directory;
  async function close() {
    const errors = [];
    for (const stop of cleanup.toReversed()) {
      try {
        await stop();
      } catch (error) {
        errors.push(error);
      }
    }
    if (directory) {
      await rm(directory, { recursive: true, force: true });
    }
    if (errors.length) {
      throw new AggregateError(errors, 'Failed to stop catalog fixtures');
    }
  }
  async function storage(binary) {
    directory = await mkdtemp(join(tmpdir(), 'iceberg-catalog-fixture-'));
    const port = await availablePort();
    const consolePort = await availablePort();
    const endpoint = `http://127.0.0.1:${port}`;
    await startFixture(
      cleanup,
      binary,
      [
        'server',
        '--address',
        `127.0.0.1:${port}`,
        '--console-address',
        `127.0.0.1:${consolePort}`,
        join(directory, 'objects'),
      ],
      endpoint + '/minio/health/ready',
      {
        ...process.env,
        MINIO_ROOT_USER: accessKeyId,
        MINIO_ROOT_PASSWORD: secretAccessKey,
        MINIO_REGION_NAME: region,
      },
    );
    const client = new S3Client({
      endpoint,
      region,
      forcePathStyle: true,
      credentials: { accessKeyId, secretAccessKey },
    });
    try {
      await client.send(
        new CreateBucketCommand({
          Bucket: bucket,
          CreateBucketConfiguration: { LocationConstraint: region },
        }),
      );
    } finally {
      client.destroy();
    }
    return endpoint;
  }
  return { cleanup, storage, close };
}

async function polarisToken(oauth2, headers) {
  const response = await fetch(oauth2.tokenUrl, {
    method: 'POST',
    headers: {
      ...headers,
      Authorization:
        'Basic ' +
        Buffer.from(oauth2.clientId + ':' + oauth2.clientSecret).toString(
          'base64',
        ),
    },
    body: new URLSearchParams({
      grant_type: 'client_credentials',
      scope: oauth2.scope,
    }),
    signal: AbortSignal.timeout(15_000),
  });
  if (!response.ok) {
    throw new Error(
      'Failed to obtain a Polaris fixture token (' +
        response.status +
        '): ' +
        (await response.text()),
    );
  }
  const { access_token: token } = await response.json();
  return token;
}

export async function startPolaris(fixture, server, silo) {
  const objectEndpoint = await fixture.storage(silo);
  const port = await availablePort();
  const managementPort = await availablePort();
  const base = `http://127.0.0.1:${port}`;
  const endpoint = base + '/api/catalog';
  const realm = 'ICEBERG_FIXTURE';
  const defaultRealm = 'FIXTURE_DEFAULT';
  const clientId = 'fixture-client';
  const clientSecret = 'fixture-secret';
  await startFixture(
    fixture.cleanup,
    server,
    [],
    `http://127.0.0.1:${managementPort}/q/health`,
    {
      ...process.env,
      AWS_REGION: region,
      AWS_ACCESS_KEY_ID: accessKeyId,
      AWS_SECRET_ACCESS_KEY: secretAccessKey,
      POLARIS_BOOTSTRAP_CREDENTIALS: [
        defaultRealm + ',default-client,default-secret',
        [realm, clientId, clientSecret].join(','),
      ].join(';'),
      POLARIS_REALM_CONTEXT_REALMS: [defaultRealm, realm].join(','),
      POLARIS_JAVA_OPTS: [
        '-Dquarkus.http.host=127.0.0.1',
        `-Dquarkus.http.port=${port}`,
        '-Dquarkus.management.host=127.0.0.1',
        `-Dquarkus.management.port=${managementPort}`,
        '-Dquarkus.otel.sdk.disabled=true',
      ].join(' '),
    },
  );
  const headers = { 'Polaris-Realm': realm };
  const oauth2 = {
    tokenUrl: endpoint + '/v1/oauth/tokens',
    tokenHeaders: headers,
    clientId,
    clientSecret,
    scope: 'PRINCIPAL_ROLE:ALL',
  };
  const adminToken = await polarisToken(oauth2, headers);
  const request = (path, body, method) =>
    jsonRequest(
      base + '/api/management/v1' + path,
      body,
      { ...headers, Authorization: 'Bearer ' + adminToken },
      method,
    );
  const location = 's3://' + bucket;
  await request('/catalogs', {
    catalog: {
      name: warehouse,
      type: 'INTERNAL',
      readOnly: false,
      properties: { 'default-base-location': location },
      storageConfigInfo: {
        storageType: 'S3',
        allowedLocations: [location],
        endpoint: objectEndpoint,
        endpointInternal: objectEndpoint,
        pathStyleAccess: true,
        region,
      },
    },
  });
  const principal = 'fixture_user';
  const principalRole = { name: 'fixture_user_role' };
  const catalogRole = { name: 'fixture_catalog_role' };
  const catalogRoles = '/catalogs/' + warehouse + '/catalog-roles';
  const { credentials } = await request('/principals', {
    principal: { name: principal },
  });
  await request('/principal-roles', { principalRole });
  await request(catalogRoles, { catalogRole });
  await request(
    '/principals/' + principal + '/principal-roles',
    { principalRole },
    'PUT',
  );
  await request(
    '/principal-roles/' + principalRole.name + '/catalog-roles/' + warehouse,
    { catalogRole },
    'PUT',
  );
  await request(
    catalogRoles + '/' + catalogRole.name + '/grants',
    { type: 'catalog', privilege: 'CATALOG_MANAGE_CONTENT' },
    'PUT',
  );
  const settings = { ...oauth2, ...credentials };
  const token = await polarisToken(settings, headers);
  return {
    endpoint,
    warehouse,
    headers,
    oauth2: settings,
    token,
    s3: { endpoint: objectEndpoint, pathStyle: true, region },
    s3Credentials: { accessKeyId, secretAccessKey },
  };
}

export async function startLakekeeper(fixture, server, silo, postgresUrl) {
  const objectEndpoint = await fixture.storage(silo);
  const port = await availablePort();
  const metricsPort = await availablePort();
  const base = `http://127.0.0.1:${port}`;
  const databaseSchema = 'iceberg_fixture_' + randomUUID().replaceAll('-', '');
  const identity = await startCatalogIssuer(fixture.cleanup);
  const env = {
    ...process.env,
    LAKEKEEPER__PG_DATABASE_URL_READ: postgresUrl,
    LAKEKEEPER__PG_DATABASE_URL_WRITE: postgresUrl,
    LAKEKEEPER__PG_SCHEMA: databaseSchema,
    LAKEKEEPER__PG_ENCRYPTION_KEY: randomUUID(),
    LAKEKEEPER__BIND_IP: '127.0.0.1',
    LAKEKEEPER__LISTEN_PORT: String(port),
    LAKEKEEPER__METRICS__PORT: String(metricsPort),
    LAKEKEEPER__OPENID_PROVIDER_URI: identity.issuer,
    LAKEKEEPER__OPENID_AUDIENCE: identity.audience,
  };
  fixture.cleanup.push(async () => {
    const database = new pg.Client({ connectionString: postgresUrl });
    await database.connect();
    try {
      await database.query(
        'DROP SCHEMA IF EXISTS "' + databaseSchema + '" CASCADE',
      );
    } finally {
      await database.end();
    }
  });
  await run(server, ['migrate'], { env, timeout: 60_000 });
  await startFixture(fixture.cleanup, server, ['serve'], base + '/health', env);
  const token = identity.token();
  const management = (path, body) => jsonRequest(
    base + '/management/v1/' + path,
    body,
    { Authorization: 'Bearer ' + token },
  );
  await management('bootstrap', {
    'accept-terms-of-use': true,
  });
  const project = await management('project', { 'project-name': 'secondary' });
  const createWarehouse = (projectId, prefix) => management('warehouse', {
    'warehouse-name': warehouse,
    'project-id': projectId,
    'storage-profile': {
      type: 's3',
      bucket,
      region,
      flavor: 's3-compat',
      endpoint: objectEndpoint,
      'path-style-access': true,
      'key-prefix': prefix,
      'sts-enabled': true,
      'remote-signing-enabled': true,
    },
    'storage-credential': {
      type: 's3',
      'credential-type': 'access-key',
      'access-key-id': accessKeyId,
      'secret-access-key': secretAccessKey,
    },
    'delete-profile': { type: 'hard' },
  });
  await createWarehouse('00000000-0000-0000-0000-000000000000', 'primary');
  await createWarehouse(project['project-id'], 'secondary');
  return {
    endpoint: base + '/catalog',
    warehouse,
    token,
    oauth2: identity.oauth2,
    tokenGrants: identity.grants,
    projectId: project['project-id'],
    s3: { endpoint: objectEndpoint, pathStyle: true, region },
  };
}

export async function startNessie(fixture, jar, silo) {
  const objectEndpoint = await fixture.storage(silo);
  const port = await availablePort();
  const managementPort = await availablePort();
  const base = `http://127.0.0.1:${port}`;
  const java = process.env.JAVA_HOME
    ? join(process.env.JAVA_HOME, 'bin/java')
    : 'java';
  const s3 = 'nessie.catalog.service.s3.default-options';
  await startFixture(
    fixture.cleanup,
    java,
    [
      '-Dquarkus.http.host=127.0.0.1',
      `-Dquarkus.http.port=${port}`,
      '-Dquarkus.management.host=127.0.0.1',
      `-Dquarkus.management.port=${managementPort}`,
      '-Dnessie.version.store.type=IN_MEMORY',
      '-Dnessie.catalog.default-warehouse=primary',
      `-Dnessie.catalog.warehouses.primary.location=s3://${bucket}/primary`,
      `-Dnessie.catalog.warehouses.secondary.location=s3://${bucket}/secondary`,
      `-D${s3}.endpoint=${objectEndpoint}`,
      `-D${s3}.sts-endpoint=${objectEndpoint}`,
      `-D${s3}.region=${region}`,
      `-D${s3}.path-style-access=true`,
      `-D${s3}.client-iam.enabled=true`,
      `-D${s3}.request-signing-enabled=true`,
      `-D${s3}.access-key=urn:nessie-secret:quarkus:fixture`,
      `-Dfixture.name=${accessKeyId}`,
      `-Dfixture.secret=${secretAccessKey}`,
      '-jar',
      jar,
    ],
    `http://127.0.0.1:${managementPort}/q/health`,
  );
  return {
    endpoint: base + '/iceberg',
    s3: { endpoint: objectEndpoint, pathStyle: true, region },
    async createReference(name, type) {
      const response = await fetch(base + '/api/v2/trees/main', {
        signal: AbortSignal.timeout(15_000),
      });
      if (!response.ok) {
        throw new Error('Could not load the Nessie main reference');
      }
      const { reference } = await response.json();
      const query = new URLSearchParams({ name, type });
      return jsonRequest(base + '/api/v2/trees?' + query, reference);
    },
  };
}

export async function startGravitino(fixture, home, {
  silo, awsBundle, postgres, jdbcDriver,
}) {
  const database = postgres && new URL(postgres);
  const objectEndpoint = silo && awsBundle && database && jdbcDriver &&
    await fixture.storage(silo);
  const directory = await mkdtemp(join(tmpdir(), 'iceberg-gravitino-'));
  fixture.cleanup.push(() => rm(directory, { recursive: true, force: true }));
  const port = await availablePort();
  const endpoint = `http://127.0.0.1:${port}/iceberg`;
  const conf = join(home, 'conf', 'gravitino-iceberg-rest-log4j2.properties');
  const log = join(directory, 'gravitino-iceberg-rest-log4j2.properties');
  const location = (name) => pathToFileURL(join(directory, name)).href;
  await cp(conf, log);
  const settings = {
    host: '127.0.0.1',
    httpPort: port,
    'catalog-backend': 'memory',
    warehouse: location('default'),
    'catalog.east.catalog-backend': 'memory',
    'catalog.east.warehouse': location('east'),
    'catalog.west.catalog-backend': 'memory',
    'catalog.west.warehouse': location('west'),
    'catalog.proxy.catalog-backend': 'rest',
    'catalog.proxy.uri': endpoint,
    'catalog.proxy.warehouse': 'east',
    ...(objectEndpoint && {
      'catalog.objectstore.catalog-backend': 'jdbc',
      'catalog.objectstore.uri':
        'jdbc:postgresql://' + database.host + database.pathname + database.search,
      'catalog.objectstore.jdbc-driver': 'org.postgresql.Driver',
      'catalog.objectstore.jdbc-user': decodeURIComponent(database.username),
      'catalog.objectstore.jdbc-password': decodeURIComponent(database.password),
      'catalog.objectstore.warehouse': 's3://' + bucket + '/cloud',
      'catalog.objectstore.io-impl': 'org.apache.iceberg.aws.s3.S3FileIO',
      'catalog.objectstore.credential-providers': 's3-token',
      'catalog.objectstore.s3-access-key-id': accessKeyId,
      'catalog.objectstore.s3-secret-access-key': secretAccessKey,
      'catalog.objectstore.s3-region': region,
      'catalog.objectstore.s3-endpoint': objectEndpoint,
      'catalog.objectstore.s3-path-style-access': true,
      'catalog.objectstore.s3-role-arn': 'arn:aws:iam::123456789012:role/fixture',
      'catalog.objectstore.s3-token-service-endpoint': objectEndpoint,
    }),
  };
  await writeFile(
    join(directory, 'gravitino-iceberg-rest-server.conf'),
    Object.entries(settings)
      .map(
        ([key, value]) => `gravitino.iceberg-rest.${key} = ${value}
`,
      )
      .join(''),
  );
  const java = process.env.JAVA_HOME
    ? join(process.env.JAVA_HOME, 'bin/java')
    : 'java';
  const classpath = [directory, awsBundle, jdbcDriver, join(home, 'libs', '*')]
    .filter(Boolean).join(delimiter);
  await startFixture(
    fixture.cleanup,
    java,
    [
      `-Dlog4j2.configurationFile=${pathToFileURL(log).href}`,
      `-Dgravitino.iceberg-rest-server.log.path=${directory}`,
      '-cp',
      classpath,
      'org.apache.gravitino.iceberg.server.GravitinoIcebergRESTServer',
    ],
    endpoint + '/v1/config',
    { ...process.env, GRAVITINO_CONF_DIR: directory },
  );
  return {
    endpoint,
    location,
    s3: objectEndpoint && { endpoint: objectEndpoint, pathStyle: true, region },
  };
}
