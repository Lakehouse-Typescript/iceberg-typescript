import assert from 'node:assert/strict';
import { execFileSync } from 'node:child_process';
import { createCipheriv } from 'node:crypto';
import { mkdtemp, readFile, rm, symlink, writeFile } from 'node:fs/promises';
import { createServer } from 'node:http';
import { crc32, gzipSync, zstdDecompressSync } from 'node:zlib';
import { once } from 'node:events';
import { tmpdir } from 'node:os';
import { join, sep } from 'node:path';
import test, { after } from 'node:test';
import { fileURLToPath, pathToFileURL } from 'node:url';
import { build } from 'esbuild';
import { Miniflare } from 'miniflare';
import { chromium } from 'playwright-core';
import { buildWeb } from '../../scripts/build-web.mjs';
import { createCatalogFixture } from './catalog.mjs';
import { verifyWebQuickstarts } from './quickstarts.mjs';

const archive = process.env.ICEBERG_WEB_ARCHIVE;
let dist = new URL('../../dist/', import.meta.url);
if (archive) {
  const dir = await mkdtemp(join(tmpdir(), 'iceberg-web-'));
  after(() => rm(dir, { recursive: true, force: true }));
  execFileSync('tar', ['-xf', archive, '-C', dir]);
  await symlink(
    fileURLToPath(new URL('../../node_modules', import.meta.url)),
    join(dir, 'package', 'node_modules'),
    'junction',
  );
  dist = new URL('package/dist/', pathToFileURL(dir + sep));
}
const webEntry = new URL('web/bundle.js', dist);
const [
  iceberg, { decodeParquet, encodeParquet }, webBundle,
] = await Promise.all([
  import(webEntry),
  import(new URL('entrypoints/parquet.js', dist)),
  readFile(webEntry, 'utf8'),
]);
const codecDir = await mkdtemp(join(tmpdir(), 'iceberg-web-codecs-'));
after(() => rm(codecDir, { recursive: true, force: true }));
const root = fileURLToPath(new URL('../../', import.meta.url));
const codecSource = join(codecDir, 'codecs.mjs');
const codecBundle = join(codecDir, 'bundle.mjs');
await writeFile(codecSource, [
      ['gunzipSync, crc32', 'web/codecs/zlib'],
      ['decompressZstd', 'web/zstd/index'],
      ['parseParquetFooter', 'parquet/read/file/footer'],
].map(([names, module]) =>
  `export { ${names} } from ` +
    JSON.stringify(join(root, 'src', module + '.ts')) + ';',
).join('\n'));
await buildWeb({ root, entryPoint: codecSource, outfile: codecBundle });
const {
  gunzipSync, crc32: webCrc32, decompressZstd, parseParquetFooter,
} = await import(pathToFileURL(codecBundle));
const sources = new Map(
  await Promise.all(
    Object.entries({
      'browser.mjs': './browser.mjs',
      'workflow.mjs': './workflow.mjs',
      'catalog.mjs': './catalog.mjs',
      'worker.mjs': './worker.mjs',
    }).map(async ([path, source]) => [
      path,
      await readFile(new URL(source, import.meta.url), 'utf8'),
    ]),
  ),
);
sources.set('bundle.js', webBundle);
sources.set('iceberg.mjs', "export * from './bundle.js';");
const arrowFixture = await build({
  stdin: {
    contents: [
      "export { scanArrow, scanArrowIPC } from 'iceberg-typescript/arrow';",
      "export { RecordBatch, readIPCStream } from 'arrow-typescript';",
    ].join('\n'),
    resolveDir: fileURLToPath(dist),
  },
  bundle: true,
  format: 'esm',
  platform: 'browser',
  write: false,
});
sources.set('iceberg-arrow.mjs', arrowFixture.outputFiles[0].text);
for (const name of ['root.js', 'rest.js']) {
  sources.set(name, await readFile(new URL('web/' + name, dist), 'utf8'));
}

const expected = {
  rows: [
    ['9007199254741000', null],
    ['9007199254741001', '雪 orc'],
  ],
  count: '3',
  arrowRows: 3,
  rewrites: {
    files: 1,
    rows: [
      ['9007199254740999', 'updated'],
      ['9007199254741000', null],
      ['9007199254741001', '雪 orc'],
      ['9007199254741002', 'merged'],
    ],
  },
};

const expectedNativeV4 = {
  relativeRoot: true,
  sameDataFile: true,
  columnFiles: 1,
  colocatedVector: true,
  current: [['1', 'updated']],
  historical: [['1', 'original'], ['2', 'deleted']],
};

const rows = Number(process.env.ICEBERG_WEB_STRESS_ROWS ?? 0);
const fileRows = Number(process.env.ICEBERG_WEB_STRESS_FILE_ROWS ?? 4096);
assert(Number.isSafeInteger(rows * 3) && Number.isInteger(rows) && rows >= 0);
assert(Number.isSafeInteger(fileRows) && fileRows > 0);
const params = new URLSearchParams({
  rows: String(rows),
  fileRows: String(fileRows),
});
const timeout = rows > 0 ? 240_000 : 60_000;

function checkScenario(result, t) {
  if (rows === 0) {
    assert.deepEqual(result, expected);
    return;
  }
  const { time, files, r2Requests, ...counts } = result;
  assert.deepEqual(counts, {
    rows: rows * 3,
    selected: Math.min(rows, 137),
    historical: rows,
  });
  assert(files >= Math.ceil(rows / fileRows) * 3);
  if (r2Requests !== undefined) {
    assert(r2Requests >= files);
  }
  t.diagnostic(JSON.stringify({ ...counts, files, r2Requests, timeMs: time }));
}

async function serve(t, handler) {
  const server = createServer((request, response) => {
    handler(request, response).catch((error) => {
      response.writeHead(500).end(error.stack);
    });
  });
  t.after(
    () =>
      new Promise((resolve, reject) =>
        server.close((error) => (error ? reject(error) : resolve())),
      ),
  );
  server.listen(0, '127.0.0.1');
  await once(server, 'listening');
  return 'http://127.0.0.1:' + server.address().port;
}

async function readBody(request) {
  return Buffer.concat(await Array.fromAsync(request));
}

test('the packaged Worker and browser quickstarts share an authenticated table', {
  timeout,
}, (t) => verifyWebQuickstarts(t, { dist, iceberg, serve, readBody }));

test('web build rejects unsupported Node process APIs', async (t) => {
  const dir = await mkdtemp(join(tmpdir(), 'iceberg-web-process-'));
  t.after(() => rm(dir, { recursive: true, force: true }));
  const root = fileURLToPath(new URL('../../', import.meta.url));
  const entryPoint = join(dir, 'entry.mjs');
  const outfile = join(dir, 'bundle.js');
  const expressions = [
    'process.getuid()',
    'global.process.getuid()',
    'globalThis.process.getuid()',
  ];
  for (const expression of expressions) {
    await writeFile(entryPoint, 'export const run = () => ' + expression);
    await assert.rejects(
      buildWeb({ root, entryPoint, outfile }),
      /Unsupported Node process API/,
    );
    await assert.rejects(readFile(outfile), { code: 'ENOENT' });
  }
});

test('web bundle matches native AES-CTR and AES-GCM', async (t) => {
  const dir = await mkdtemp(join(tmpdir(), 'iceberg-web-aes-'));
  t.after(() => rm(dir, { recursive: true, force: true }));
  const root = fileURLToPath(new URL('../../', import.meta.url));
  const outfile = join(dir, 'bundle.mjs');
  await buildWeb({ root, entryPoint: 'src/web/crypto/crypto.ts', outfile });
  const web = await import(pathToFileURL(outfile));
  const plaintext = Buffer.from('Multiple AES blocks across a scan');
  const aad = Buffer.from('manifest');
  for (const bits of [128, 192, 256]) {
    const key = Buffer.alloc(bits / 8, 91);
    for (const mode of ['ctr', 'gcm']) {
      const name = `aes-${bits}-${mode}`;
      const iv = Buffer.alloc(mode === 'ctr' ? 16 : 12, 33);
      const native = createCipheriv(name, key, iv);
      const encrypt = web.createCipheriv(name, key, iv);
      const decrypt = web.createDecipheriv(name, key, iv);
      if (mode === 'gcm') {
        native.setAAD(aad);
        encrypt.setAAD(aad);
        decrypt.setAAD(aad);
      }
      const expected = Buffer.concat([
        native.update(plaintext), native.final(),
      ]);
      const output = mode === 'ctr'
        ? Buffer.concat([
          encrypt.update(plaintext.subarray(0, 7)),
          encrypt.update(plaintext.subarray(7)),
        ])
        : Buffer.from(encrypt.update(plaintext));
      assert.deepEqual(output, expected);
      if (mode === 'gcm') {
        const tag = native.getAuthTag();
        assert.deepEqual(Buffer.from(encrypt.getAuthTag()), tag);
        decrypt.setAuthTag(tag);
      }
      assert.deepEqual(Buffer.from(decrypt.update(output)), plaintext);
      if (mode === 'gcm') {
        output[0] ^= 1;
        assert.throws(() => decrypt.update(output), /tag/i);
      }
    }
  }
});

test('web OAuth renews from JWT expiry without a response lifetime', async (t) => {
  let now = 100_000;
  t.mock.method(Date, 'now', () => now);
  const payload = Buffer.from(JSON.stringify({ exp: 102, marker: '💫' }))
    .toString('base64url');
  const first = `fixture.${payload}.signature`;
  let issued = 0;
  const catalog = await iceberg.RestCatalog.connect('https://catalog.invalid', {
    oauth2: {
      tokenUrl: 'https://issuer.invalid/token',
      clientId: 'fixture',
      clientSecret: 'fixture',
    },
    async fetch(url, { headers }) {
      if (url.hostname === 'issuer.invalid') {
        return Response.json({
          access_token: ++issued === 1 ? first : 'renewed',
          token_type: 'Bearer',
        });
      }
      if (url.pathname === '/v1/config') {
        assert.equal(headers.get('authorization'), 'Bearer ' + first);
        return Response.json({});
      }
      assert.equal(headers.get('authorization'), 'Bearer renewed');
      return Response.json({ namespace: ['demo'], properties: {} });
    },
  });
  now += 2_000;
  await catalog.loadNamespace(['demo']);
  assert.equal(issued, 2);
});

test('web REST uses metadata operations without a storage adapter', async () => {
  const fixture = createCatalogFixture(iceberg);
  const catalog = await iceberg.RestCatalog.connect('https://catalog.invalid', {
    fetch: (url, init) => fixture(new Request(url, init)),
  });
  const table = { namespace: ['demo'], name: 'table' };
  const metadata = await catalog.loadTableMetadata(table);
  assert.equal(metadata.metadata['format-version'], 3);
  await assert.rejects(catalog.openTable(table), {
    icebergCode: 'ACCESS_DENIED',
  });
});

test('web CRC32 matches native checksums for byte ranges and seeds', () => {
  const bytes = Uint8Array.from({ length: 4099 }, (_, index) => index & 255);
  const first = bytes.subarray(1, 111);
  const last = bytes.subarray(111, -1);
  const seed = 0xffff_ffff;
  for (const length of [0, 1, 3, 63, 64, 65, 66, 67]) {
    const range = bytes.subarray(3, 3 + length);
    assert.equal(webCrc32(range, seed), crc32(range, seed));
  }
  assert.equal(webCrc32(first, seed), crc32(first, seed));
  assert.equal(
    webCrc32(last, webCrc32(first, seed)),
    crc32(bytes.subarray(1, -1), seed),
  );
});

test(
  'browser commits and scans through REST and HTTP under a strict CSP',
  { timeout },
  async (t) => {
    const catalog = createCatalogFixture(iceberg);
    const nativeCatalog = createCatalogFixture(iceberg, {
      name: 'native-v4',
      formatVersion: 4,
      location: 's3://iceberg/native-v4',
    });
    let origin;
    const objects = new Map();
    const operations = new Set();
    const storage = await serve(t, async (request, response) => {
      response.setHeader('Access-Control-Allow-Origin', origin);
      response.setHeader(
        'Access-Control-Allow-Methods',
        'GET, HEAD, PUT, DELETE, POST, OPTIONS',
      );
      response.setHeader(
        'Access-Control-Allow-Headers',
        'Content-Type, Range, If-None-Match, X-Client-Version, ' +
          'X-Iceberg-Access-Delegation',
      );
      response.setHeader(
        'Access-Control-Expose-Headers',
        'Content-Range, Content-Length, Content-Encoding',
      );
      if (request.method === 'OPTIONS') {
        return response.writeHead(204).end();
      }

      const { pathname } = new URL(request.url, 'http://localhost');
      if (pathname.startsWith('/v1/')) {
        const method = request.method;
        const body = method === 'POST' ? await readBody(request) : undefined;
        const handleCatalog = pathname.endsWith('/native-v4')
          ? nativeCatalog : catalog;
        const result = await handleCatalog(
          new Request(new URL(request.url, 'http://localhost'), {
            method,
            body,
          }),
        );
        return response
          .writeHead(result.status, Object.fromEntries(result.headers))
          .end(await result.text());
      }

      const key = decodeURIComponent(pathname);
      const bytes = objects.get(key);
      const method = request.method;
      operations.add(method);
      if (method === 'PUT') {
        assert.equal(request.headers['if-none-match'], '*');
        const body = await readBody(request);
        if (objects.has(key)) {
          return response.writeHead(412).end();
        }
        objects.set(key, body);
        return response.writeHead(201).end();
      }
      if (method === 'DELETE') {
        objects.delete(key);
        return response.writeHead(204).end();
      }
      if (!bytes) {
        return response.writeHead(404).end();
      }
      if (method === 'HEAD') {
        return response
          .writeHead(200, { 'Content-Length': bytes.length })
          .end();
      }

      const range = request.headers.range?.match(/^bytes=(\d+)-(\d+)$/);
      if (!range) {
        return response
          .writeHead(200, { 'Content-Length': bytes.length })
          .end(bytes);
      }
      const [, first, last] = range.map(Number);
      assert(first <= last && last < bytes.length);
      operations.add('GET Range');
      return response
        .writeHead(206, {
          'Content-Range': 'bytes ' + first + '-' + last + '/' + bytes.length,
          'Content-Length': last - first + 1,
        })
        .end(bytes.subarray(first, last + 1));
    });
    origin = await serve(t, async (request, response) => {
      const { pathname } = new URL(request.url, 'http://localhost');
      if (pathname === '/') {
        return response
          .writeHead(200, {
            'Content-Type': 'text/html',
            'Content-Security-Policy':
              "default-src 'none'; script-src 'self'; connect-src " + storage,
          })
          .end('<script type="module" src="/browser.mjs"></script>');
      }
      const source = sources.get(pathname.slice(1));
      if (source === undefined) {
        return response.writeHead(404).end();
      }
      response
        .writeHead(200, { 'Content-Type': 'text/javascript' })
        .end(source);
    });

    const browser = await chromium.launch({
      executablePath: process.env.ICEBERG_CHROMIUM,
    });
    t.after(() => browser.close());
    const page = await browser.newPage();
    const browserParams = new URLSearchParams(params);
    browserParams.set('storage', storage);
    const handle = await page.goto(origin + '/?' + browserParams);
    assert.equal(handle.status(), 200);
    await page.waitForFunction(() => globalThis.icebergResult !== undefined);
    const { violations, ...result } = await page.evaluate(
      () => globalThis.icebergResult,
    );
    checkScenario(result, t);
    assert.deepEqual(violations, []);
    if (rows === 0) {
      assert.deepEqual(
        operations,
        new Set(['PUT', 'GET', 'GET Range', 'HEAD', 'DELETE']),
      );
      assert.equal(objects.size, 29);
      browserParams.set('native-v4', '');
      await page.goto(origin + '/?' + browserParams);
      await page.waitForFunction(() => globalThis.icebergResult !== undefined);
      assert.deepEqual(await page.evaluate(() => globalThis.icebergResult), {
        ...expectedNativeV4,
        violations: [],
      });
    }
  },
);

test(
  'the hosted Worker check scopes and cleans its R2 objects',
  { timeout },
  async (t) => {
    const directory = await mkdtemp(join(tmpdir(), 'iceberg-hosted-worker-'));
    t.after(() => rm(directory, { recursive: true, force: true }));
    const scriptPath = join(directory, 'worker.mjs');
    const builder = new URL(
      '../../scripts/build-hosted-worker-check.mjs', import.meta.url,
    );
    const workerBundle = fileURLToPath(new URL('worker/bundle.js', dist));
    execFileSync(process.execPath, [fileURLToPath(builder), scriptPath], {
      env: { ...process.env, ICEBERG_WORKER_BUNDLE: workerBundle },
    });
    const runtime = new Miniflare({
      modules: true,
      script: await readFile(scriptPath, 'utf8'),
      compatibilityDate: '2026-07-30',
      r2Buckets: { DATA: 'hosted-worker-test' },
      bindings: { TEST_TOKEN: 'local-test-token' },
    });
    t.after(() => runtime.dispose());
    const bucket = await runtime.getR2Bucket('DATA');
    const run = 'a'.repeat(32);
    const headers = {
      authorization: 'Bearer local-test-token', 'x-interop-run': run,
    };
    await bucket.put('interop/other/keep', 'keep');
    const unauthorized = await runtime.dispatchFetch('http://localhost/run', {
      method: 'POST',
    });
    assert.equal(unauthorized.status, 401);
    const invalid = await runtime.dispatchFetch('http://localhost/run', {
      method: 'POST', headers: { ...headers, 'x-interop-run': '../other' },
    });
    assert.equal(invalid.status, 400);
    const response = await runtime.dispatchFetch('http://localhost/run', {
      method: 'POST', headers,
    });
    const body = await response.text();
    assert.equal(response.status, 200, body);
    assert.deepEqual(JSON.parse(body), {
      count: 1, id: '9007199254740993', name: '雪', range: [2, 3],
    });
    const remaining = await bucket.list({ prefix: `interop/${run}/` });
    assert.equal(remaining.objects.length, 0);
    await bucket.put(`interop/${run}/leftover`, 'leftover');
    const cleanup = await runtime.dispatchFetch('http://localhost/cleanup', {
      method: 'POST', headers,
    });
    assert.deepEqual(await cleanup.json(), { deleted: 1 });
    assert.ok(await bucket.head('interop/other/keep'));
  },
);

test(
  'workerd commits and scans through REST and R2 with no compatibility flags',
  { timeout },
  async (t) => {
    const moduleNames = ['worker.mjs', ...[...sources.keys()].filter(
      (path) => path !== 'browser.mjs' && path !== 'worker.mjs',
    )];
    const miniflare = new Miniflare({
      modules: moduleNames.map(
        (path) => ({
          type: 'ESModule',
          path: new URL(path, import.meta.url).pathname,
          contents: sources.get(path),
        }),
      ),
      compatibilityDate: '2026-07-30',
      r2Buckets: { DATA: 'iceberg-test' },
    });
    t.after(() => miniflare.dispose());
    const response = await miniflare.dispatchFetch(
      'http://localhost/?' + params,
      { headers: { 'MF-Disable-Pretty-Error': 'true' } },
    );
    const raw = await response.text();
    assert.equal(response.status, 200, raw);
    checkScenario(JSON.parse(raw), t);
    if (rows === 0) {
      const bucket = await miniflare.getR2Bucket('DATA');
      assert.equal((await bucket.list()).objects.length, 29);
      const cell = await miniflare.dispatchFetch('http://localhost/?native-v4',
        { headers: { 'MF-Disable-Pretty-Error': 'true' } });
      const body = await cell.text();
      assert.equal(cell.status, 200, body);
      assert.deepEqual(JSON.parse(body), expectedNativeV4);
    }
  },
);

test(
  'web and server Parquet codecs exchange data with exact longs and UTF-8',
  async () => {
    const schema = {
      type: 'struct',
      'schema-id': 0,
      fields: [
        { id: 1, name: 'id', type: 'long', required: true },
        { id: 2, name: 'event', type: 'string', required: true },
      ],
    };
    const rows = Array.from({ length: 256 }, (_, index) => ({
      id: 9007199254740993n + BigInt(index),
      event: '日'.repeat(index % 48),
    }));
    for (const codec of [
      'snappy',
      'gzip',
      'zstd',
      'lz4',
      'lz4_raw',
      'uncompressed',
      'brotli',
    ]) {
      const options = { 'write.parquet.compression-codec': codec };
      const serverData = encodeParquet(schema, rows, options);
      assert.deepEqual(
        await iceberg.decodeParquet(serverData, schema),
        rows,
        codec + ' server → web',
      );
      const ranges = {
        size: serverData.length,
        async read(start, length) {
          return serverData.subarray(start, start + length);
        },
      };
      assert.deepEqual(
        await iceberg.decodeParquetFileRows(ranges, schema, { limit: 32 }),
        rows.slice(0, 32),
        codec + ' server → web range read',
      );
      await assert.rejects(
        iceberg.decodeParquet(serverData, schema, {
          readLimits: { parquetPageValues: 1 },
        }),
        { icebergCode: 'DATA_SIZE_LIMIT' },
      );
      if (codec === 'brotli') {
        continue;
      }
      const webData = iceberg.encodeParquet(schema, rows, options);
      assert.deepEqual(
        await decodeParquet(webData, schema),
        rows,
        codec + ' web → server',
      );
    }
  },
);

test('web ORC enforces decoded streams across codecs', async () => {
  const { encodeOrc } = await import(new URL('orc/write/index.js', dist));
  const schema = {
    type: 'struct',
    'schema-id': 0,
    fields: [{ id: 1, name: 'text', type: 'string', required: true }],
  };
  const rows = [{ text: 'x'.repeat(4096) }];
  for (const codec of ['none', 'zlib', 'snappy', 'lz4', 'zstd']) {
    const { bytes } = encodeOrc(schema, rows, {
      'write.orc.compression-codec': codec,
    });
    assert.deepEqual([...iceberg.decodeOrc(bytes, schema, {
      readLimits: { orcDecodedStreamBytes: 4096 },
    })], rows, codec);
    assert.throws(() => [...iceberg.decodeOrc(bytes, schema, {
      readLimits: { orcDecodedStreamBytes: 4095 },
    })], { icebergCode: 'DATA_SIZE_LIMIT' }, codec);
  }
});

test(
  'web Zstandard accepts a 32 MiB frame window and rejects the next size',
  () => {
    const frame = (window) =>
      Uint8Array.of(0x28, 0xb5, 0x2f, 0xfd, 0, window, 9, 0, 0, 65);
    const supported = frame(15 << 3);
    const tooLarge = frame((15 << 3) | 1);
    assert.equal(decompressZstd(supported, 1).toString(), 'A');
    assert.equal(zstdDecompressSync(tooLarge).toString(), 'A');
    assert.throws(
      () => decompressZstd(tooLarge, 1),
      /Zstandard window exceeds its size limit/,
    );
  },
);

test('web Gzip keeps output limits and verifies the trailer', () => {
  for (const length of [31, 300 * 1024]) {
    const data = Buffer.alloc(length, 97);
    const compressed = gzipSync(data);
    const decoded = gunzipSync(compressed, { maxOutputLength: length });
    assert.deepEqual(Buffer.from(decoded), data);
    assert.throws(
      () => gunzipSync(compressed, { maxOutputLength: length - 1 }),
      /Decompressed data exceeds its size limit/,
    );
    compressed[compressed.length - 8] ^= 1;
    assert.throws(
      () => gunzipSync(compressed, { maxOutputLength: length }),
      /incorrect data check/,
    );
  }
});

test('web Parquet reads Gzip pages with the native and portable decoders', async (t) => {
  const nativeStream = globalThis.DecompressionStream;
  let streams = 0;
  let available = true;
  globalThis.DecompressionStream = class extends nativeStream {
    constructor(format) {
      super(format);
      streams++;
      if (!available) {
        throw new TypeError('Native Gzip is unavailable');
      }
    }
  };
  t.after(() => { globalThis.DecompressionStream = nativeStream; });

  const schema = {
    type: 'struct',
    'schema-id': 0,
    fields: [{ id: 1, name: 'value', type: 'int', required: false }],
  };
  const rows = Array.from({ length: 16_000 }, (_, i) => ({
    value: i % 7 === 0 ? null : i * (i % 13),
  }));
  for (const version of ['v1', 'v2']) {
    const bytes = Buffer.from(encodeParquet(schema, rows, {
      'write.parquet.page-version': version,
      'write.parquet.page-size-bytes': '24576',
      'write.parquet.compression-codec': 'gzip',
      'write.parquet.encoding.column.value': 'plain',
    }));
    available = true;
    let before = streams;
    assert.deepEqual(await iceberg.decodeParquet(bytes, schema), rows);
    assert.ok(streams - before > 1);

    const footerSize = bytes.readUInt32LE(bytes.length - 8);
    const footer = bytes.subarray(-8 - footerSize, -8);
    const { metadata } = parseParquetFooter(footer);
    const chunk = metadata.row_groups[0].columns[0];
    assert.ok(chunk.offset_index_offset && chunk.offset_index_length);
    const indexStart = Number(chunk.offset_index_offset);
    bytes.fill(0, indexStart, indexStart + chunk.offset_index_length);
    const file = {
      size: bytes.length,
      async read(offset, length) {
        return bytes.subarray(offset, offset + length);
      },
    };
    before = streams;
    assert.deepEqual(
      await iceberg.decodeParquetFileRows(file, schema, { limit: 32 }),
      rows.slice(0, 32),
    );
    assert.equal(streams - before, 1);

    available = false;
    before = streams;
    assert.deepEqual(await iceberg.decodeParquet(bytes, schema), rows);
    assert.ok(streams > before);

    before = streams;
    await assert.rejects(iceberg.decodeParquet(bytes, schema, {
      readLimits: { parquetDecodedPageBytes: 128 },
    }), { icebergCode: 'DATA_SIZE_LIMIT' });
    assert.equal(streams, before);

    assert.deepEqual(await iceberg.decodeParquet(bytes, schema, {
      readLimits: { readAheadBufferBytes: 4096 },
    }), rows);
    assert.equal(streams, before);
  }
});
