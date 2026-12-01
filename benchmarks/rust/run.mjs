import assert from 'node:assert/strict';
import { spawn } from 'node:child_process';
import { once } from 'node:events';
import { createReadStream } from 'node:fs';
import {
  mkdir, mkdtemp, readFile, rm, stat, writeFile,
} from 'node:fs/promises';
import { createServer } from 'node:http';
import { availableParallelism, cpus, tmpdir } from 'node:os';
import { dirname, isAbsolute, join, relative, resolve } from 'node:path';
import { pipeline } from 'node:stream/promises';
import { setTimeout as sleep } from 'node:timers/promises';
import { fileURLToPath } from 'node:url';
import { parseArgs } from 'node:util';

const { values } = parseArgs({
  options: {
    fixtures: { type: 'string' },
    output: { type: 'string' },
    'ts-entry': { type: 'string' },
    'baseline-ts-entry': { type: 'string' },
    'ts-executable': { type: 'string' },
    'rust-binary': { type: 'string' },
    'require-speed-wins': { type: 'boolean', default: false },
    'require-wins': { type: 'boolean', default: false },
    'require-cold-wins': { type: 'boolean', default: false },
    'consume-plan-metrics': { type: 'boolean', default: false },
    'count-rows-only': { type: 'boolean', default: false },
    'batch-size': { type: 'string' },
    samples: { type: 'string', default: '5' },
    cases: { type: 'string' },
  },
});
assert(values.fixtures && values.output,
  '--fixtures and --output are required');
assert(!(values['ts-entry'] && values['ts-executable']),
  'Choose either --ts-entry or --ts-executable');
const fixtureRoot = resolve(values.fixtures);
const output = resolve(values.output);
const samples = Number(values.samples);
assert(Number.isSafeInteger(samples) && samples > 0,
  '--samples must be a positive integer');
const batchSize = values['batch-size'] === undefined
  ? undefined : Number(values['batch-size']);
assert(batchSize === undefined ||
  (Number.isSafeInteger(batchSize) && batchSize > 0 &&
    batchSize <= 0xffffffff),
'--batch-size must be a positive array length');

const bench = import.meta.dirname;
const entry = resolve(values['ts-entry'] ?? join(bench, '../../dist/index.js'));
const baselineEntry = values['baseline-ts-entry'] &&
  resolve(values['baseline-ts-entry']);
const executable = values['ts-executable'] && resolve(values['ts-executable']);
const binary = resolve(values['rust-binary'] ??
  join(bench, 'target/release/iceberg-scan-bench'));
const typescriptRunner = [process.execPath, join(bench, 'typescript.mjs')];
const engines = {
  typescript: executable
    ? [executable]
    : [...typescriptRunner, entry],
  rust: [binary],
  ...(baselineEntry && { baseline: [...typescriptRunner, baselineEntry] }),
};
const workloads = JSON.parse(await readFile(join(fixtureRoot, 'cases.json')));
const ids = new Set(workloads.map(({ id }) => id));
assert(workloads.length > 0, 'Expected at least one workload');
const { formatVersion } = workloads[0];
assert(workloads.every((job) => job.formatVersion === formatVersion),
  'Expected one format version');
assert.equal(ids.size, workloads.length);
const selected = values.cases?.split(',');
if (!selected && values['require-speed-wins'] && formatVersion === 3) {
  assert.equal(workloads.length, 30, 'Generate the full 30-workload v3 suite');
}
for (const id of selected ?? []) {
  assert(ids.has(id), `Unknown workload ${id}`);
}
const cases = workloads.filter(({ id }) => !selected || selected.includes(id));
await mkdir(dirname(output), { recursive: true });

let active;
async function serve(req, res) {
  const totals = active;
  assert(totals, 'No benchmark is running');
  totals.requests++;
  const url = new URL(req.url, 'http://127.0.0.1');
  const location = url.searchParams.get('path');
  assert(location);
  const path = location.startsWith('file:')
    ? fileURLToPath(location) : location;
  const name = relative(fixtureRoot, path);
  const withinRoot = !isAbsolute(name) && !name.startsWith('../');
  assert(name && name !== '..' && withinRoot, 'Expected a fixture path');
  await sleep(Number(url.searchParams.get('delay')));
  if (res.destroyed) {
    return;
  }
  const { size } = await stat(path);
  const range = req.headers.range;
  const headers = { 'accept-ranges': 'bytes', 'content-length': String(size) };
  if (req.method === 'HEAD') {
    res.writeHead(200, headers).end();
    return;
  }
  assert.equal(req.method, 'GET');
  let start = 0;
  let end = size - 1;
  if (range) {
    const match = /^bytes=(\d+)-(\d+)$/.exec(range);
    assert(match, range);
    start = Number(match[1]);
    end = Math.min(Number(match[2]), size - 1);
    if (end < start) {
      res.writeHead(416, { 'content-range': `bytes */${size}` }).end();
      return;
    }
    headers['content-length'] = String(end - start + 1);
    headers['content-range'] = `bytes ${start}-${end}/${size}`;
  }
  res.writeHead(range ? 206 : 200, headers);
  await pipeline(createReadStream(path, { start, end }), res);
  totals.bytes += end - start + 1;
}

const server = createServer((req, res) => {
  serve(req, res).catch((error) => {
    if (error.code === 'ERR_STREAM_PREMATURE_CLOSE' || res.destroyed) {
      return;
    }
    console.error(error.message);
    if (!res.headersSent) {
      res.writeHead(500);
    }
    res.end();
  });
});
const scratch = await mkdtemp(join(tmpdir(), 'iceberg-rust-bench-'));
const timeOutput = join(scratch, 'time.txt');
async function sample(engine, job, origin, verify = false) {
  const io = { requests: 0, bytes: 0 };
  active = io;
  const started = performance.now();
  const child = spawn('/usr/bin/time', [
    '-f', '%M', '-o', timeOutput, ...engines[engine],
  ], { detached: true, stdio: ['pipe', 'pipe', 'pipe'] });
  const stdout = [];
  const stderr = [];
  child.stdin.on('error', () => {});
  child.stdout.on('data', (chunk) => stdout.push(chunk));
  child.stderr.on('data', (chunk) => stderr.push(chunk));
  const completion = once(child, 'close');
  child.stdin.end(JSON.stringify({
    ...job,
    ...(batchSize !== undefined && { batchSize }),
    verify,
    consumePlanMetrics: values['consume-plan-metrics'],
    countRowsOnly: values['count-rows-only'],
    ...(job.delay !== undefined && { origin }),
  }));
  const timeout = setTimeout(() => {
    try {
      process.kill(-child.pid, 'SIGKILL');
    } catch (error) {
      if (error.code !== 'ESRCH') {
        throw error;
      }
    }
  }, 60_000).unref();
  const [code] = await completion.finally(() => clearTimeout(timeout));
  const processMs = performance.now() - started;
  assert.equal(code, 0, Buffer.concat(stderr).toString() || 'Sample timed out');
  const result = JSON.parse(Buffer.concat(stdout).toString());
  for (const [key, expected] of Object.entries(job.expected)) {
    if (key === 'sum' && values['count-rows-only'] && !verify) {
      continue;
    }
    assert.equal(result[key], expected, `${engine} ${job.id} ${key}`);
  }
  const peakRssKiB = Number((await readFile(timeOutput, 'utf8')).trim());
  assert(Number.isSafeInteger(peakRssKiB) && peakRssKiB > 0,
    `${engine} ${job.id} returned invalid peak RSS`);
  assert(Number.isFinite(result.ms) && result.ms > 0,
    `${engine} ${job.id} returned invalid workload time`);
  return { ...result, ...io, peakRssKiB, processMs };
}

async function verifyCase(job, origin) {
  const typescript = await sample('typescript', job, origin, true);
  const rust = await sample('rust', job, origin, true);
  const planFingerprintSize = job.formatVersion === 3 ? 3 : 2;
  assert.equal(
    typescript.fingerprint.length,
    job.mode === 'plan' ? planFingerprintSize : job.columns.length,
  );
  assert.deepEqual(typescript.fingerprint, rust.fingerprint);
  if (job.statsFields?.length) {
    assert.equal(typescript.metricsFingerprint.length, 6);
    assert.deepEqual(typescript.metricsFingerprint, rust.metricsFingerprint);
  }
  if (baselineEntry) {
    const baseline = await sample('baseline', job, origin, true);
    assert.deepEqual(baseline.fingerprint, rust.fingerprint,
      `Baseline results differ from Rust for ${job.id}`);
    if (job.statsFields?.length) {
      assert.deepEqual(baseline.metricsFingerprint, rust.metricsFingerprint,
        `Baseline metrics differ from Rust for ${job.id}`);
    }
  }
  return {
    fingerprint: typescript.fingerprint,
    metricsFingerprint: typescript.metricsFingerprint,
  };
}

function median(data, select) {
  const sorted = data.map(select).sort((a, b) => a - b);
  const middle = sorted.length >> 1;
  return sorted.length % 2
    ? sorted[middle] : (sorted[middle - 1] + sorted[middle]) / 2;
}

async function measureCase(job, origin) {
  const verification = await verifyCase(job, origin);
  const order = Object.keys(engines);
  const trials = Object.fromEntries(order.map((engine) => [engine, []]));
  for (let trial = 0; trial < samples; trial++) {
    const first = trial % order.length;
    for (const engine of [...order.slice(first), ...order.slice(0, first)]) {
      const result = await sample(engine, job, origin);
      if (values['consume-plan-metrics'] && job.statsFields?.length) {
        assert.deepEqual(result.metricsFingerprint,
          verification.metricsFingerprint);
      }
      trials[engine].push(result);
    }
  }
  const summary = Object.fromEntries(Object.entries(trials)
    .map(([engine, data]) => [engine, {
      ms: median(data, (result) => result.ms),
      processMs: median(data, (result) => result.processMs),
      peakRssKiB: median(data, (result) => result.peakRssKiB),
      requests: median(data, (result) => result.requests),
      bytes: median(data, (result) => result.bytes),
    }]));
  const { typescript, rust } = summary;
  return {
    summary,
    typescriptToRustTimeRatio: typescript.ms / rust.ms,
    ...(baselineEntry && {
      typescriptToBaselineTimeRatio: median(trials.typescript,
        (result, index) => result.ms / trials.baseline[index].ms),
    }),
    speedWin: typescript.ms < rust.ms,
    coldSpeedWin: typescript.processMs < rust.processMs,
    memoryWin: typescript.peakRssKiB < rust.peakRssKiB,
    verification,
    samples: trials,
  };
}

const report = {
  configuration: {
    formatVersion,
    samples,
    node: process.version,
    cpu: cpus()[0]?.model,
    logicalCpusAvailable: availableParallelism(),
    platform: process.platform,
    typescript: executable ?? entry,
    ...(baselineEntry && { baselineTypeScript: baselineEntry }),
    rustBinary: binary,
    consumePlanMetrics: values['consume-plan-metrics'],
    countRowsOnly: values['count-rows-only'],
  },
  workloads: [],
};
try {
  server.listen(0, '127.0.0.1');
  await once(server, 'listening');
  const origin = `http://127.0.0.1:${server.address().port}/`;
  for (const job of cases) {
    try {
      const result = await measureCase(job, origin);
      report.workloads.push({ id: job.id, ...result });
      console.log(job.id, JSON.stringify(result.summary));
      if (
        (values['require-speed-wins'] && !result.speedWin) ||
        (values['require-wins'] && !(result.speedWin && result.memoryWin)) ||
        (values['require-cold-wins'] &&
          !(result.coldSpeedWin && result.memoryWin))
      ) {
        process.exitCode = 1;
      }
    } catch (error) {
      report.workloads.push({ id: job.id, error: error.message });
      console.error(job.id, error.message);
      process.exitCode = 1;
    }
    await writeFile(output, JSON.stringify(report, null, 2) + '\n');
  }
} finally {
  server.close();
  server.closeAllConnections();
  await rm(scratch, { recursive: true, force: true });
}
