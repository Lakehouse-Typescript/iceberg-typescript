import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import { readFile } from 'node:fs/promises';
import { fileURLToPath } from 'node:url';
import { build } from 'esbuild';
import { Miniflare } from 'miniflare';
import { chromium } from 'playwright-core';
import { createCatalogFixture } from './catalog.mjs';

function example(guide, heading) {
  const section = guide.split(/^### /m).find((text) =>
    text.startsWith(heading + '\n'));
  const code = section?.match(/^```js\n([\s\S]+?)^```$/m)?.[1];
  assert.ok(code, 'Missing quickstart for ' + heading);
  return code;
}

async function bundle(site, code, driver, platform, conditions = []) {
  const cwd = fileURLToPath(site);
  const output = await build({
    absWorkingDir: cwd,
    stdin: { contents: code + '\n' + driver, resolveDir: cwd },
    bundle: true,
    format: 'esm',
    platform,
    conditions,
    write: false,
    metafile: true,
  });
  const rootEntry = conditions.includes('workerd')
    ? 'dist/worker/root.js'
    : 'dist/web/root.js';
  assert.ok(Object.keys(output.metafile.inputs).some((path) =>
    path.endsWith(rootEntry)));
  return output.outputFiles[0].text;
}

async function sendObject(response, request, bucket, key) {
  const object = await bucket.head(key);
  if (!object) {
    return response.writeHead(404).end();
  }
  if (request.method === 'HEAD') {
    return response.writeHead(200, { 'Content-Length': object.size }).end();
  }
  const range = request.headers.range?.match(/^bytes=(\d+)-(\d+)$/);
  if (!range) {
    const full = await bucket.get(key);
    return response.end(Buffer.from(await full.arrayBuffer()));
  }
  const [, offset, end] = range.map(Number);
  assert(offset <= end && end < object.size);
  const length = end - offset + 1;
  const part = await bucket.get(key, { range: { offset, length } });
  return response.writeHead(206, {
    'Content-Range': 'bytes ' + offset + '-' + end + '/' + object.size,
    'Content-Length': length,
  }).end(Buffer.from(await part.arrayBuffer()));
}

export async function verifyWebQuickstarts(
  t, { dist, iceberg, serve, readBody },
) {
  const site = new URL('../', dist);
  const guide = await readFile(new URL('docs/configuration.md', site), 'utf8');
  const catalog = createCatalogFixture(iceberg, {
    namespace: 'analytics',
    name: 'events',
    fields: [{ id: 1, name: 'event_id', type: 'long', required: true }],
  });
  const browserToken = 'browser-' + randomUUID();
  const workerToken = 'worker-' + randomUUID();
  const eventId = '9007199254740993';
  const prefix = 's3://iceberg/';
  const grants = new Map();
  const methods = new Set();
  let origin;
  let bucket;
  const endpoint = await serve(t, async (request, response) => {
    const url = new URL(request.url, endpoint);
    const { pathname } = url;
    const method = request.method;
    if (origin) {
      response.setHeader('Access-Control-Allow-Origin', origin);
      response.setHeader(
        'Access-Control-Allow-Headers',
        'Authorization, Range, X-Client-Version, X-Iceberg-Access-Delegation',
      );
      response.setHeader('Access-Control-Allow-Methods', 'GET, HEAD');
      response.setHeader(
        'Access-Control-Expose-Headers',
        'Content-Range, Content-Length, Content-Encoding',
      );
    }
    if (method === 'OPTIONS') {
      return response.writeHead(204).end();
    }
    if (pathname.startsWith('/v1/')) {
      const browserRequest = origin && request.headers.origin === origin;
      const expected = browserRequest ? browserToken : workerToken;
      if (
        request.headers.authorization !== 'Bearer ' + expected ||
        (browserRequest && method !== 'GET')
      ) {
        return response.writeHead(401).end();
      }
      const body = method === 'POST' ? await readBody(request) : undefined;
      const result = await catalog(new Request(url, { method, body }));
      return response
        .writeHead(result.status, Object.fromEntries(result.headers))
        .end(await result.text());
    }
    const grant = grants.get(pathname);
    if (!grant || grant.method !== method) {
      return response.writeHead(403).end();
    }
    assert.equal(request.headers.authorization, undefined);
    methods.add(request.headers.range ? 'Range' : method);
    await sendObject(response, request, bucket, grant.key);
  });

  const worker = await bundle(site, example(guide, 'Cloudflare Workers'), `
    export default {
      async fetch(request, env) {
        await appendEvent(env, BigInt(await request.text()));
        return new Response(null, { status: 204 });
      }
    };
  `, 'neutral', ['workerd']);
  const miniflare = new Miniflare({
    modules: true,
    script: worker,
    compatibilityDate: '2026-07-30',
    r2Buckets: { WAREHOUSE: 'iceberg-test' },
    bindings: {
      CATALOG_URL: endpoint,
      CATALOG_TOKEN: workerToken,
      ICEBERG_PREFIX: prefix,
    },
  });
  t.after(() => miniflare.dispose());
  bucket = await miniflare.getR2Bucket('WAREHOUSE');
  const written = await miniflare.dispatchFetch('http://localhost/', {
    method: 'POST', body: eventId,
    headers: { 'MF-Disable-Pretty-Error': 'true' },
  });
  assert.equal(written.status, 204, await written.text());

  const browserSource = await bundle(site, example(guide, 'Browser'), `
    globalThis.events = (async () => {
      const ids = [];
      for await (const row of scanEvents({
        catalogUrl: ${JSON.stringify(endpoint)},
        token: ${JSON.stringify(browserToken)},
        async resolveAuthorizedFileUrl(location, method) {
          const query = new URLSearchParams({ location, method });
          const response = await fetch('/object-url?' + query);
          if (!response.ok) throw new Error('Object access denied');
          return response.text();
        },
      })) {
        ids.push(String(row.event_id));
      }
      return ids;
    })();
  `, 'browser');
  origin = await serve(t, async (request, response) => {
    const url = new URL(request.url, 'http://localhost');
    if (url.pathname === '/object-url') {
      const location = url.searchParams.get('location');
      const method = url.searchParams.get('method');
      if (!location?.startsWith(prefix) || !['GET', 'HEAD'].includes(method)) {
        return response.writeHead(403).end();
      }
      const path = '/objects/' + randomUUID();
      grants.set(path, { key: location.slice(prefix.length), method });
      return response.end(endpoint + path);
    }
    if (url.pathname === '/events.mjs') {
      return response.writeHead(200, { 'Content-Type': 'text/javascript' })
        .end(browserSource);
    }
    return response.writeHead(200, {
      'Content-Type': 'text/html',
      'Content-Security-Policy':
        "default-src 'none'; script-src 'self'; connect-src 'self' " + endpoint,
    }).end('<script type="module" src="/events.mjs"></script>');
  });
  assert.equal((await fetch(endpoint + '/v1/config')).status, 401);
  const browser = await chromium.launch({
    executablePath: process.env.ICEBERG_CHROMIUM,
  });
  t.after(() => browser.close());
  const page = await browser.newPage();
  await page.goto(origin);
  assert.deepEqual(await page.evaluate(() => globalThis.events), [eventId]);
  assert(methods.has('GET'));
  assert(methods.has('Range'));
}
