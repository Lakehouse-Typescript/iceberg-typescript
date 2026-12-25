import assert from 'node:assert/strict';
import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join, resolve } from 'node:path';
import { pathToFileURL } from 'node:url';
import { parseArgs } from 'node:util';
import { readIPCStream } from 'arrow-typescript';

const { values } = parseArgs({ options: {
  baseline: { type: 'string' },
  build: { type: 'string', default: 'dist' },
  rows: { type: 'string', default: '100000' },
  runs: { type: 'string', default: '11' },
  'batch-size': { type: 'string', default: '10000' },
} });
function positive(name) {
  const n = Number(values[name]);
  if (!Number.isSafeInteger(n) || n < 1) {
    throw new RangeError(`--${name} must be a positive integer`);
  }
  return n;
}
const count = positive('rows');
const runs = positive('runs');
const batchSize = positive('batch-size');

async function engine(name, build) {
  const entry = (file) => import(pathToFileURL(
    resolve(build, 'entrypoints', file + '.js'),
  ).href);
  const { IcebergTable, LocalTable } = await entry('table');
  const { scanArrow, scanArrowIPC } = await entry('arrow');
  return { name, IcebergTable, LocalTable, scanArrow, scanArrowIPC };
}
const current = await engine('current', values.build);
const engines = [current];
if (values.baseline) {
  engines.push(await engine('baseline', values.baseline));
}
const fields = [
  ['id', 'int'], ['city', 'string'], ['amount', 'double'],
  ['valid', 'boolean'], ['label', 'string'],
].map(([name, type], i) => ({ name, type, id: i + 1, required: i === 0 }));
const rows = Array.from({ length: count }, (_, id) => ({
  id,
  city: id % 17 ? ['Berlin', 'London', '東京', 'Rome'][id % 4] : null,
  amount: id % 7 ? id / 100 : null,
  valid: id % 2 === 0,
  label: id % 13 ? 'customer-' + id : null,
}));
const mixed = ['id', 'city', 'amount', 'valid'];
const from = Math.floor(count * 0.75);
const cases = [
  ['int32', ['id']],
  ['mixed-dictionary', mixed],
  ['mixed-utf8', mixed, { arrowStringEncoding: 'utf8' }],
  ['filtered', mixed, { where: { op: 'gte', column: 'id', value: from } }],
  ['unique-dictionary', ['id', 'label']],
  ['unique-utf8', ['id', 'label'], { arrowStringEncoding: 'utf8' }],
];

function hash(state, value) {
  if (typeof value === 'string') {
    for (let i = 0; i < value.length; ++i) {
      state = Math.imul(state ^ value.charCodeAt(i), 16777619);
    }
    return state;
  }
  const code = value === null ? -1 : Math.round(Number(value) * 100);
  return Math.imul(state ^ code, 16777619);
}

// Reopen metadata, plan and read the same local Parquet file for each sample.
// Both IPC producers feed the same incremental consumer.
async function scan(lib, location, mode, options, expected, check) {
  const cpu = process.cpuUsage();
  const start = performance.now();
  const table = await lib.IcebergTable.fromMetadata(location);
  let firstMs;
  let bytes = 0;
  let n = 0;
  let checksum = 0;
  async function* chunks() {
    for await (const chunk of lib.scanArrowIPC(table, options)) {
      bytes += chunk.byteLength;
      yield chunk;
    }
  }
  const batches = mode === 'batch'
    ? lib.scanArrow(table, options) : readIPCStream(chunks());
  for await (const batch of batches) {
    firstMs ??= performance.now() - start;
    const vectors = options.columns.map((name) => batch.getChild(name));
    for (let i = 0; i < batch.numRows; i++, n++) {
      for (let j = 0; j < vectors.length; j++) {
        const value = vectors[j].get(i);
        if (check) {
          assert.equal(value, expected[n][options.columns[j]]);
        }
        checksum = hash(checksum, value);
      }
    }
  }
  const ms = performance.now() - start;
  const used = process.cpuUsage(cpu);
  const cpuMs = (used.user + used.system) / 1000;
  assert.equal(n, expected.length);
  assert.ok(firstMs !== undefined);
  return { ms, cpuMs, firstMs, bytes, checksum };
}

function percentile(samples, key, p) {
  const sorted = samples.map((s) => s[key]).sort((a, b) => a - b);
  return sorted[Math.ceil(p * sorted.length) - 1];
}

const path = await mkdtemp(join(tmpdir(), 'iceberg-arrow-bench-'));
try {
  const empty = await current.LocalTable.create(path, {
    type: 'struct', 'schema-id': 0, fields,
  }, { formatVersion: 3 });
  const table = await empty.append(rows, { format: 'parquet' });
  const location = table.metadataLocation;
  for (const [name, columns, extra] of cases) {
    const options = { batchSize, columns, fileConcurrency: 1, ...extra };
    const expected = extra?.where ? rows.slice(from) : rows;
    let checksum = 0;
    for (const row of expected) {
      for (const key of columns) {
        checksum = hash(checksum, row[key]);
      }
    }
    for (const mode of ['batch', 'ipc']) {
      const samples = Object.fromEntries(engines.map((lib) => [lib.name, []]));
      for (let i = -3; i < runs; i++) {
        for (const lib of i % 2 ? engines.toReversed() : engines) {
          const result = await scan(
            lib, location, mode, options, expected, i === -3,
          );
          assert.equal(result.checksum, checksum, lib.name + ' ' + name);
          if (i >= 0) {
            samples[lib.name].push(result);
          }
        }
      }
      const timings = {};
      for (const [key, data] of Object.entries(samples)) {
        timings[key] = {
          medianMs: percentile(data, 'ms', 0.5),
          p95Ms: percentile(data, 'ms', 0.95),
          medianCpuMs: percentile(data, 'cpuMs', 0.5),
          firstBatchMs: percentile(data, 'firstMs', 0.5),
          bytes: data[0].bytes,
        };
      }
      console.log(JSON.stringify({
        name, mode, count, outputRows: expected.length, batchSize, runs,
        timings, checksum,
      }));
    }
  }
} finally {
  await rm(path, { recursive: true, force: true });
}
