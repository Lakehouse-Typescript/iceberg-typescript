import { createServer } from 'node:http';
import { readFile, writeFile } from 'node:fs/promises';
import { createRequire } from 'node:module';
import { join, resolve } from 'node:path';
import { fileURLToPath, pathToFileURL } from 'node:url';
import { inspect } from 'node:util';
import { build } from 'esbuild';
import { chromium } from 'playwright-core';
import { createBench } from './measure.mjs';

const [fixturesRoot, peerRoot, runtime, reportPath] = process.argv.slice(2);
if (!fixturesRoot || !peerRoot || !reportPath ||
    !['node', 'chromium'].includes(runtime)) {
  throw new Error('Pass FIXTURES PEER_PREFIX node|chromium REPORT.json');
}

const fixturesDirectory = resolve(fixturesRoot);
const peerDirectory = resolve(peerRoot);
const dist = process.env.PARQUET_BENCH_DIST
  ? resolve(process.env.PARQUET_BENCH_DIST)
  : fileURLToPath(new URL('../../dist/', import.meta.url));
const require = createRequire(import.meta.url);
const peerRequire = createRequire(join(peerDirectory, 'package.json'));
const version = peerRequire(
  join(peerDirectory, 'node_modules', 'hyparquet', 'package.json'),
).version;
const suite = JSON.parse(await readFile(
  join(fixturesDirectory, 'suite.json'), 'utf8',
));
const names = new Set(Object.values(suite.fixtures).map((f) => f.filename));
const cached = new Map();
const samples = Number(process.env.PARQUET_BENCH_SAMPLES ?? 7);
const warmups = Number(process.env.PARQUET_BENCH_WARMUPS ?? 3);
if (!Number.isInteger(samples) || samples <= 0 || samples % 2 !== 1 ||
    !Number.isInteger(warmups) || warmups < 0) {
  throw new Error('Samples must be positive and odd, warmups nonnegative');
}

async function browserBenchmark() {
  const harness = fileURLToPath(new URL('./measure.mjs', import.meta.url));
  const buffer = require.resolve('buffer/');
  const contents = `
    import { createBench } from ${JSON.stringify(harness)};
    import { Buffer } from ${JSON.stringify(buffer)};
    import * as peer from 'hyparquet';
    import { compressors } from 'hyparquet-compressors';
    import * as ours from '/ours.mjs';
    globalThis.parquetBench = createBench(ours, peer, compressors, Buffer);
  `;
  const { outputFiles: [file] } = await build({
    stdin: { contents, resolveDir: peerDirectory },
    bundle: true, format: 'esm', platform: 'browser', target: 'es2024',
    minify: true, external: ['/ours.mjs'], write: false,
  });
  return file.contents;
}

const assets = runtime === 'chromium' ? new Map([
  ['/bench.mjs', await browserBenchmark()],
  ['/ours.mjs', await readFile(join(dist, 'web', 'bundle.js'))],
]) : new Map();

async function serve(request, response) {
  if (request.url === '/') {
    response.setHeader('Content-Type', 'text/html');
    response.end(
      '<!doctype html><script type="module" src="/bench.mjs"></script>',
    );
    return;
  }
  if (assets.has(request.url)) {
    response.setHeader('Content-Type', 'application/javascript');
    response.end(assets.get(request.url));
    return;
  }
  const name = request.url.slice(1);
  if (!names.has(name)) {
    response.writeHead(404).end();
    return;
  }
  let contents = cached.get(name);
  if (!contents) {
    contents = await readFile(join(fixturesDirectory, name));
    cached.set(name, contents);
  }
  const range = /^bytes=(\d+)-(\d+)$/u.exec(request.headers.range ?? '');
  if (range) {
    const start = Number(range[1]);
    const end = Number(range[2]);
    if (start > end || end >= contents.length) {
      response.writeHead(416).end();
      return;
    }
    response.setHeader('Content-Range',
      `bytes ${start}-${end}/${contents.length}`);
    response.writeHead(206, { 'Content-Length': end - start + 1 });
    response.end(contents.subarray(start, end + 1));
    return;
  }
  response.writeHead(200, { 'Content-Length': contents.length });
  response.end(request.method === 'HEAD' ? undefined : contents);
}

const server = createServer(
  { keepAliveTimeout: 60_000 },
  (request, response) => {
    void serve(request, response).catch((error) => {
      console.error(error);
      response.destroy(error);
    });
  },
);
await new Promise((done) => server.listen(0, '127.0.0.1', done));
const origin = 'http://127.0.0.1:' + server.address().port;

let browser;
let engine = process.version;
try {
  let measure;
  if (runtime === 'chromium') {
    browser = await chromium.launch({
      executablePath: process.env.ICEBERG_CHROMIUM,
      args: ['--js-flags=--expose-gc'],
    });
    engine = browser.version();
    const page = await browser.newPage();
    page.on('pageerror', (error) => console.error(error));
    await page.goto(origin);
    await page.waitForFunction(
      () => typeof globalThis.parquetBench === 'function',
    );
    measure = (...args) => page.evaluate(
      (args) => globalThis.parquetBench(...args), args,
    );
  } else {
    const ours = await import(
      pathToFileURL(join(dist, 'entrypoints/parquet.js'))
    );
    const peer = await import(pathToFileURL(peerRequire.resolve('hyparquet')));
    const { compressors } = await import(pathToFileURL(
      peerRequire.resolve('hyparquet-compressors'),
    ));
    measure = createBench(ours, peer, compressors, Buffer);
  }

  const pattern = process.env.PARQUET_BENCH_CASES
    ? new RegExp(process.env.PARQUET_BENCH_CASES, 'u') : /./u;
  const results = [];
  for (const workload of suite.cases) {
    if (!pattern.test(workload.id)) {continue;}
    const fixture = suite.fixtures[workload.fixture];
    const url = origin + '/' + fixture.filename;
    try {
      const result = await measure(url, workload, fixture, samples, warmups);
      results.push(result);
      const a = result.ours.medianMs.toFixed(2);
      const b = result.hyparquet.medianMs.toFixed(2);
      console.log(`${workload.id}  ${a} / ${b} ms`);
    } catch (error) {
      results.push({ id: workload.id, error: String(error) });
      console.error(inspect(error, { depth: 2 }));
    }
  }
  const complete = results.filter((entry) => !entry.error);
  const wins = complete.filter(({ ours, hyparquet }) =>
    ours.medianMs < hyparquet.medianMs).length;
  const ratio = Math.exp(complete.reduce((sum, { ours, hyparquet }) =>
    sum + Math.log(hyparquet.medianMs / ours.medianMs), 0) / complete.length);
  const summary = { runtime, engine, version, samples, warmups,
    cases: results.length, verified: complete.length, wins, speedup: ratio };
  console.log(JSON.stringify(summary));
  await writeFile(reportPath, JSON.stringify({ summary, results }, null, 2));
  if (results.length !== complete.length || !complete.length) {
    process.exitCode = 1;
  }
} finally {
  await browser?.close();
  await new Promise((done) => server.close(done));
}
