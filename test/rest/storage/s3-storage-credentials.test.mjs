import assert from 'node:assert/strict';
import { createServer } from 'node:http';
import { test } from 'node:test';
import { createS3StorageCredentialVendor } from
  '../../../dist/entrypoints/server.js';

const roleArn = 'arn:aws:iam::123456789012:role/iceberg-test';
const kmsKeyArn = 'arn:aws:kms:us-east-2:123456789012:key/test-key';
const credentialXml = `
  <AssumeRoleResponse xmlns="https://sts.amazonaws.com/doc/2011-06-15/">
    <AssumeRoleResult><Credentials>
      <AccessKeyId>VendedAccessKey</AccessKeyId>
      <SecretAccessKey>vended-secret</SecretAccessKey>
      <SessionToken>vended-session</SessionToken>
      <Expiration>2030-01-01T00:00:00Z</Expiration>
    </Credentials></AssumeRoleResult>
    <ResponseMetadata><RequestId>request-id</RequestId></ResponseMetadata>
  </AssumeRoleResponse>`;

function context(options = {}) {
  const headers = new Headers();
  if (options.delegation !== false) {
    headers.set(
      'x-iceberg-access-delegation',
      'remote-signing, vended-credentials',
    );
  }
  return {
    request: new Request(
      options.url ?? 'https://catalog.invalid/v1/tables/events',
      { headers, signal: options.signal },
    ),
    identifier: { namespace: ['analytics'], name: 'events' },
    metadata: {
      location: options.location ?? 's3://records-bucket/events',
    },
    access: options.access ?? 'read-write',
  };
}

function hasCode(code) {
  return (error) => error?.icebergCode === code;
}

function saveEnvironment(names) {
  return Object.fromEntries(names.map((name) => [name, process.env[name]]));
}

function restoreEnvironment(values) {
  for (const [name, value] of Object.entries(values)) {
    if (value === undefined) {
      delete process.env[name];
    } else {
      process.env[name] = value;
    }
  }
}

test('S3 credential vending scopes AWS role sessions to table locations',
  async (t) => {
    const names = [
      'AWS_ACCESS_KEY_ID',
      'AWS_SECRET_ACCESS_KEY',
      'AWS_SESSION_TOKEN',
      'AWS_REGION',
      'AWS_EC2_METADATA_DISABLED',
    ];
    const saved = saveEnvironment(names);
    process.env.AWS_ACCESS_KEY_ID = 'TestSourceAccessKey';
    process.env.AWS_SECRET_ACCESS_KEY = 'test-source-secret';
    process.env.AWS_REGION = 'us-east-2';
    process.env.AWS_EC2_METADATA_DISABLED = 'true';

    let responseXml = credentialXml;
    const requests = [];
    const server = createServer(async (request, response) => {
      const chunks = [];
      for await (const chunk of request) {
        chunks.push(chunk);
      }
      requests.push({
        method: request.method,
        body: Buffer.concat(chunks).toString(),
      });
      response.writeHead(200, { 'content-type': 'text/xml' });
      response.end(responseXml);
    });
    await new Promise((resolve, reject) => {
      server.once('error', reject);
      server.listen(0, '127.0.0.1', resolve);
    });
    t.after(async () => {
      restoreEnvironment(saved);
      await new Promise((resolve, reject) => {
        server.close((error) => error ? reject(error) : resolve());
      });
    });

    const address = server.address();
    assert.ok(address && typeof address === 'object');
    const endpoint = `http://127.0.0.1:${address.port}`;
    const vendor = createS3StorageCredentialVendor({
      roleArn: (value) => {
        assert.equal(value.identifier.name, 'events');
        return roleArn;
      },
      region: () => 'us-east-2',
      endpoint,
      durationSeconds: 1800,
      externalId: 'catalog-test',
      roleSessionName: 'iceberg-tests',
      locations: () => [
        's3://records-bucket/events',
        's3://records-bucket/metadata',
        's3://records-bucket/events',
      ],
      kmsKeyArns: () => [kmsKeyArn, kmsKeyArn],
    });

    const result = await vendor(context({ access: 'read-only' }));
    assert.equal(requests.length, 1);
    const form = new URLSearchParams(requests[0].body);
    assert.equal(form.get('Action'), 'AssumeRole');
    assert.equal(form.get('RoleArn'), roleArn);
    assert.equal(form.get('RoleSessionName'), 'iceberg-tests');
    assert.equal(form.get('DurationSeconds'), '1800');
    assert.equal(form.get('ExternalId'), 'catalog-test');

    const policy = JSON.parse(form.get('Policy'));
    const statements = policy.Statement;
    const objectAccess = statements.find((statement) =>
      Array.isArray(statement.Resource) &&
      statement.Resource.some((resource) => resource.includes('/events/'))
    );
    assert.deepEqual(objectAccess.Action, ['s3:GetObject']);
    assert.deepEqual(objectAccess.Resource, [
      'arn:aws:s3:::records-bucket/events/*',
      'arn:aws:s3:::records-bucket/metadata/*',
    ]);
    const listAccess = statements.find((statement) =>
      statement.Action === 's3:ListBucket'
    );
    assert.deepEqual(
      listAccess.Condition.StringLike['s3:prefix'],
      ['events/*', 'metadata/*'],
    );
    const kmsAccess = statements.find((statement) =>
      Array.isArray(statement.Action) && statement.Action[0] === 'kms:Decrypt'
    );
    assert.deepEqual(kmsAccess.Action, ['kms:Decrypt']);
    assert.deepEqual(kmsAccess.Resource, [kmsKeyArn]);
    assert.equal(
      kmsAccess.Condition.StringEquals['kms:ViaService'],
      's3.us-east-2.amazonaws.com',
    );

    assert.equal(result.length, 1);
    assert.equal(result[0].prefix, 's3');
    assert.equal(result[0].config['s3.access-key-id'], 'VendedAccessKey');
    assert.equal(result[0].config['s3.secret-access-key'], 'vended-secret');
    assert.equal(result[0].config['s3.session-token'], 'vended-session');
    assert.equal(result[0].config['client.region'], 'us-east-2');
    assert.equal(
      result[0].config['s3.session-token-expires-at-ms'],
      String(Date.parse('2030-01-01T00:00:00Z')),
    );

    assert.deepEqual(await vendor(context({ delegation: false })), []);
    const refreshed = await vendor(context({
      delegation: false,
      url: 'https://catalog.invalid/v1/namespaces/analytics/tables/' +
        'events/credentials',
    }));
    assert.equal(refreshed[0].config['s3.access-key-id'], 'VendedAccessKey');
    assert.equal(requests.length, 2);

    responseXml = `<AssumeRoleResponse
      xmlns="https://sts.amazonaws.com/doc/2011-06-15/">
      <AssumeRoleResult><Credentials>
        <AccessKeyId>ExpiredAccessKey</AccessKeyId>
        <SecretAccessKey>expired-secret</SecretAccessKey>
        <SessionToken>expired-session</SessionToken>
        <Expiration>2020-01-01T00:00:00Z</Expiration>
      </Credentials></AssumeRoleResult>
    </AssumeRoleResponse>`;
    await assert.rejects(vendor(context()), hasCode('SERVICE_UNAVAILABLE'));
    vendor.close();
  },
);

test('S3 credential vending validates options and never widens table access',
  async () => {
    assert.throws(
      () => createS3StorageCredentialVendor({}),
      hasCode('INVALID_ARGUMENT'),
    );
    assert.throws(
      () => createS3StorageCredentialVendor({ roleArn, durationSeconds: 30 }),
      hasCode('INVALID_ARGUMENT'),
    );
    assert.throws(
      () => createS3StorageCredentialVendor({
        roleArn,
        endpoint: 'ftp://sts.invalid',
      }),
      hasCode('INVALID_ARGUMENT'),
    );

    const cases = [
      [{ roleArn: 'arn:aws:iam::123456789012:role/*' }, context()],
      [{ roleArn, locations: () => [] }, context()],
      [{
        roleArn,
        locations: () => ['s3://records-bucket/events/*'],
      }, context()],
      [{ roleArn, kmsKeyArns: () => ['invalid-key'] }, context()],
      [{
        roleArn,
        kmsKeyArns: () => [kmsKeyArn],
      }, context({ access: 'read-only' })],
      [{
        roleArn,
        region: 'bad/region',
        kmsKeyArns: () => [kmsKeyArn],
      }, context()],
      [{ roleArn, access: 'admin' }, context()],
      [{ roleArn, roleSessionName: 'x' }, context()],
      [{ roleArn, locations: () => Array.from({ length: 30 }, (_, index) =>
        `s3://bucket-${index.toString().padStart(2, '0')}/events`),
      }, context()],
    ];
    for (const [options, value] of cases) {
      const vendor = createS3StorageCredentialVendor(options);
      await assert.rejects(vendor(value), hasCode('INVALID_ARGUMENT'));
      vendor.close();
    }

    const controller = new AbortController();
    controller.abort();
    const vendor = createS3StorageCredentialVendor({ roleArn });
    await assert.rejects(vendor(context({ signal: controller.signal })),
      (error) => error?.name === 'AbortError');
    vendor.close();
  },
);
