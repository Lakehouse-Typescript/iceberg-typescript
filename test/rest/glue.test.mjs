import assert from 'node:assert/strict';
import { connectGlueCatalog } from '../../dist/entrypoints/glue.js';
import { execFileSync } from 'node:child_process';
import { evalArgs } from '../runtime/helpers.mjs';
import { createHash, createHmac } from 'node:crypto';
import { once } from 'node:events';
import { createServer } from 'node:http';
import { test } from 'node:test';
import {
  createMetadata,
  parseIcebergJson,
  stringifyIcebergJson,
} from '../../dist/index.js';

const secretAccessKey = 'fixture-aws-secret';
const warehouse = '123456789012:analytics/lake';
const sha256 = (value) => createHash('sha256').update(value).digest('hex');
const hmac = (key, value) => createHmac('sha256', key).update(value).digest();

function assertSignature(
  url,
  { method, body, headers, redirect },
  region,
  credential,
) {
  assert.equal(redirect, 'error');
  assert.equal(headers.get('host'), url.host);
  assert.equal(headers.get('x-amz-security-token'), credential.sessionToken);
  const hash = sha256(body ?? '');
  assert.equal(headers.get('x-amz-content-sha256'), hash);
  const stamp = headers.get('x-amz-date');
  assert.match(stamp, /^\d{8}T\d{6}Z$/);
  const date = stamp.slice(0, 8);
  const scope = [date, region, 'glue', 'aws4_request'].join('/');
  const names = [...headers.keys()]
    .filter((name) => name !== 'authorization' && name !== 'user-agent')
    .sort();
  const fields = names
    .map((name) => name + ':' + headers.get(name) + '\n')
    .join('');
  const query = [...url.searchParams]
    .map(
      ([key, value]) =>
        encodeURIComponent(key) + '=' + encodeURIComponent(value),
    )
    .sort()
    .join('&');
  const uri = url.pathname.split('/').map(encodeURIComponent).join('/');
  const canonical = [method, uri, query, fields, names.join(';'), hash].join(
    '\n',
  );
  const signature = hmac(
    [date, region, 'glue', 'aws4_request'].reduce(
      hmac,
      'AWS4' + secretAccessKey,
    ),
    ['AWS4-HMAC-SHA256', stamp, scope, sha256(canonical)].join('\n'),
  ).toString('hex');
  assert.equal(
    headers.get('authorization'),
    `AWS4-HMAC-SHA256 Credential=${credential.accessKeyId}/${scope
      }, SignedHeaders=${names.join(';')}, Signature=${signature}`,
  );
}

test('loads AWS dependencies when Glue or S3 first needs them', () => {
  const entry = new URL('../../dist/index.js', import.meta.url).href;
  execFileSync(
    process.execPath,
    evalArgs(
      "\n    import assert from 'node:assert/strict';\n    import { " +
        "createRequire } from 'node:module';\n    const entry = " +
        `${JSON.stringify(entry)}` +
        ';\n    const require = createRequire(entry);\n    const sdk = ' +
        "require.resolve('@aws-sdk/client-s3');\n    const credentials = " +
        "require.resolve('@aws-sdk/credential-provider-node');\n    " +
        'await import(entry);\n  ' +
        'const { createS3FileIO } = await import(' +
        "new URL('./entrypoints/s3.js', entry));\n  " +
        'const { connectGlueCatalog } = await import(' +
        "new URL('./entrypoints/glue.js', entry));\n  " +
        '  assert.equal(require.cache[sdk], undefined);\n    ' +
        'assert.equal(require.cache[credentials], undefined);\n    ' +
        'assert.throws(() => createS3FileIO({ endpoint: ' +
        "'ftp://invalid.test' }), /Invalid S3 endpoint/);\n    " +
        'assert.equal(require.cache[sdk], undefined);\n    await ' +
        "connectGlueCatalog({ region: 'us-west-2', warehouse: " +
        "'test', fetch: (_url, init) => {\n      " +
        "assert.match(init.headers.get('authorization'), " +
        '/Credential=fixture-key\\//);\n      ' +
        "assert.equal(init.headers.get('x-amz-security-token'), " +
        "'fixture-token');\n      return Response.json({});\n    } });\n " +
        '   assert.ok(require.cache[credentials]);\n    ' +
        'assert.equal(require.cache[sdk], undefined);\n    const io = ' +
        'createS3FileIO();\n    assert.ok(require.cache[sdk]);\n    ' +
        'io.destroy();\n  ',
    ),
    {
      env: {
        ...process.env,
        AWS_PROFILE: '',
        AWS_ACCESS_KEY_ID: 'fixture-key',
        AWS_SECRET_ACCESS_KEY: 'fixture-secret',
        AWS_SESSION_TOKEN: 'fixture-token',
        AWS_EC2_METADATA_DISABLED: 'true',
      },
    },
  );
});

test(
  'Glue signs config, paginated reads, and JSON writes with current AWS credentials',
  async () => {
    const region = 'us-west-2';
    let number = 0;
    const credential = (value) => ({
      accessKeyId: 'AWSKEY' + value,
      secretAccessKey,
      sessionToken: 'session-' + value,
    });
    const credentials = () => credential(++number);
    const paths = [];
    const catalog = await connectGlueCatalog({
      region,
      warehouse,
      credentials,
      fetch: async (url, init) => {
        paths.push(url.pathname);
        assert.equal(url.origin, 'https://glue.us-west-2.amazonaws.com');
        assertSignature(url, init, region, credential(paths.length));
        if (paths.length === 1) {
          assert.equal(url.searchParams.get('warehouse'), warehouse);
          return Response.json({ overrides: { prefix: 'catalogs/fixture' } });
        }
        if (paths.length === 2) {
          return Response.json({
            namespaces: [['first']],
            'next-page-token': 'one+ /',
          });
        }
        if (paths.length === 3) {
          assert.equal(url.searchParams.get('pageToken'), 'one+ /');
          return Response.json({ namespaces: [['second']] });
        }
        assert.deepEqual(JSON.parse(init.body), {
          namespace: ['café'],
          properties: { owner: 'TS' },
        });
        return Response.json({ properties: { owner: 'TS' } });
      },
    });
    assert.deepEqual(await Array.fromAsync(catalog.listNamespaces()), [
      ['first'],
      ['second'],
    ]);
    assert.deepEqual(await catalog.createNamespace(['café'], { owner: 'TS' }), {
      owner: 'TS',
    });
    assert.deepEqual(paths, [
      '/iceberg/v1/config',
      ...Array(3).fill('/iceberg/v1/catalogs/fixture/namespaces'),
    ]);
  },
);

test(
  'Glue signs encoded table paths and uses the China partition endpoint',
  async () => {
    const region = 'cn-north-1';
    const credentials = {
      accessKeyId: 'AWSKEY',
      secretAccessKey,
      sessionToken: 'fixture-session',
    };
    const catalog = await connectGlueCatalog({
      region,
      warehouse,
      credentials,
      fetch: async (url, init) => {
        assert.equal(url.origin, 'https://glue.cn-north-1.amazonaws.com.cn');
        assertSignature(url, init, region, credentials);
        if (url.pathname.endsWith('/config')) {
          return Response.json({});
        }
        assert.equal(
          url.pathname,
          '/iceberg/v1/namespaces/space%20name/tables/caf%C3%A9',
        );
        assert.equal(
          init.headers.get('x-iceberg-access-delegation'),
          'vended-credentials',
        );
        return new Response(undefined, { status: 304 });
      },
    });
    assert.equal(
      await catalog.loadTableMetadataIfChanged(
        { namespace: ['space name'], name: 'café' },
        '"one"',
      ),
      undefined,
    );
  },
);

test(
  'Glue rejects conflicting authorization and catalog redirects to another origin',
  async () => {
    const settings = {
      region: 'us-east-1',
      warehouse,
      credentials: { accessKeyId: 'AWSKEY', secretAccessKey },
    };
    await assert.rejects(
      connectGlueCatalog({
        ...settings,
        headers: { Authorization: 'Bearer fixture' },
        fetch: () =>
          assert.fail(
            'A conflicting auth configuration should fail before fetching',
          ),
      }),
      /requires AWS credentials/,
    );
    await assert.rejects(
      connectGlueCatalog({
        ...settings,
        fetch: async () =>
          Response.json({
            overrides: { uri: 'https://other.example/iceberg' },
          }),
      }),
      /changed the configured origin/,
    );
  },
);

test(
  'Glue writes Parquet with the caller’s S3 credentials and scans with vended credentials',
  async (t) => {
    const objects = new Map();
    const authorizations = [];
    const s3 = createServer(async (req, res) => {
      const key = new URL(req.url, 'http://localhost').pathname;
      authorizations.push({
        method: req.method,
        accessKey: /Credential=([^/]+)/.exec(
          req.headers.authorization ?? '',
        )?.[1],
      });
      if (req.method === 'PUT') {
        objects.set(key, Buffer.concat(await Array.fromAsync(req)));
        res.end();
        return;
      }
      const bytes = objects.get(key);
      if (!bytes) {
        res.writeHead(404).end();
        return;
      }
      const range = /^bytes=(\d+)-(\d+)$/.exec(req.headers.range ?? '');
      if (range) {
        const start = Number(range[1]);
        const end = Number(range[2]);
        res.writeHead(206, {
          'Content-Range': `bytes ${start}-${end}/${bytes.length}`,
          'Content-Length': end - start + 1,
        });
        res.end(bytes.subarray(start, end + 1));
        return;
      }
      res
        .writeHead(200, { 'Content-Length': bytes.length })
        .end(req.method === 'HEAD' ? undefined : bytes);
    });
    t.after(() => new Promise((resolve) => s3.close(resolve)));
    s3.listen(0, '127.0.0.1');
    await once(s3, 'listening');

    const location = 's3://bucket/warehouse/events';
    const schema = {
      type: 'struct',
      'schema-id': 0,
      fields: [{ id: 1, name: 'id', required: true, type: 'long' }],
    };
    const metadata = createMetadata(location, schema, { formatVersion: 2 });
    const sendTable = () => {
      const storage =
        metadata.snapshots.length > 0
          ? {
              'storage-credentials': [
                {
                  prefix: location + '/',
                  config: {
                    's3.access-key-id': 'VENDEDS3KEY',
                    's3.secret-access-key': 'fixture-vended-secret',
                  },
                },
              ],
            }
          : {};
      return new Response(
        stringifyIcebergJson({
          metadata,
          'metadata-location': location + '/metadata/current.metadata.json',
          ...storage,
        }),
      );
    };
    const region = 'us-east-1';
    const credentials = {
      accessKeyId: 'CALLERAWSKEY',
      secretAccessKey,
      sessionToken: 'fixture-session',
    };
    const catalog = await connectGlueCatalog({
      region,
      warehouse,
      credentials,
      s3: {
        endpoint: `http://127.0.0.1:${s3.address().port}`,
        pathStyle: true,
      },
      fetch: async (url, init) => {
        assertSignature(url, init, region, credentials);
        if (url.pathname.endsWith('/config')) {
          return Response.json({ endpoints: [] });
        }
        if (init.method === 'POST') {
          const { updates } = parseIcebergJson(init.body);
          const snapshot = updates.find(
            (update) => update.action === 'add-snapshot',
          ).snapshot;
          metadata.snapshots = [snapshot];
          metadata['current-snapshot-id'] = snapshot['snapshot-id'];
          metadata['last-sequence-number'] = snapshot['sequence-number'];
          metadata.refs = {
            main: { type: 'branch', 'snapshot-id': snapshot['snapshot-id'] },
          };
        }
        return sendTable();
      },
    });
    const id = { namespace: ['default'], name: 'events' };
    await catalog.append(id, [{ id: 42n }]);
    assert.ok(objects.size >= 3);
    assert.deepEqual(
      [...new Set(authorizations.map((request) => request.accessKey))],
      ['CALLERAWSKEY'],
    );
    assert.ok(authorizations.every((request) => request.method === 'PUT'));
    authorizations.length = 0;
    assert.deepEqual(
      await Array.fromAsync(catalog.scan(id, { planning: 'client' })),
      [{ id: 42n }],
    );
    assert.deepEqual(
      [...new Set(authorizations.map((request) => request.accessKey))],
      ['VENDEDS3KEY'],
    );
  },
);
