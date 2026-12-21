import assert from 'node:assert/strict';
import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join, resolve } from 'node:path';
import { performance } from 'node:perf_hooks';
import { pathToFileURL } from 'node:url';
import { parseArgs } from 'node:util';
import { fields, fixture, valueHash } from './performance-data.mjs';

const { values } = parseArgs({ options: {
  build: { type: 'string', default: 'dist' },
  directory: { type: 'string', default: tmpdir() },
  rows: { type: 'string', default: '1000000' },
  files: { type: 'string', default: '1' },
  runs: { type: 'string', default: '3' },
  shape: { type: 'string', default: 'realistic' },
  durability: { type: 'string', default: 'sync' },
  partitioned: { type: 'boolean', default: false },
} });
function integer(name) {
  const value = Number(values[name]);
  if (!Number.isSafeInteger(value) || value < 1) {
    throw new RangeError(`--${name} must be a positive integer`);
  }
  return value;
}
const rows = integer('rows');
const files = integer('files');
const runs = integer('runs');
if (!['realistic', 'repetitive', 'unicode'].includes(values.shape) ||
    !['sync', 'buffered'].includes(values.durability)) {
  throw new Error('Invalid shape or durability');
}
const { LocalTable } = await import(new URL('entrypoints/table.js',
  pathToFileURL(resolve(values.build) + '/')));
const generationStarted = performance.now();
const input = [...fixture(rows, values.shape)];
const expected = new Uint32Array(fields.length);
for (const row of input) {
  for (let index = 0; index < fields.length; index++) {
    expected[index] += valueHash(row[fields[index].name]);
  }
}
const generationMs = performance.now() - generationStarted;
const root = await mkdtemp(join(resolve(values.directory), 'iceberg-append-'));
const results = [];
try {
  for (let run = -1; run < runs; run++) {
    const path = join(root, String(run + 1));
    const schema = { type: 'struct', 'schema-id': 0, fields };
    const table = await LocalTable.create(path, schema, {
      formatVersion: 2, durability: values.durability,
      properties: { 'write.parquet.compression-codec': 'snappy' },
      ...(values.partitioned && { partitionSpec: { 'spec-id': 0, fields: [{
        'source-id': 2, 'field-id': 1000,
        name: 'service', transform: 'identity',
      }] } }),
    });
    const cpu = process.cpuUsage();
    const started = performance.now();
    const committed = await table.append(input, {
      maxRowsPerFile: Math.ceil(rows / files),
    });
    const appendMs = performance.now() - started;
    const used = process.cpuUsage(cpu);
    const cpuMs = (used.user + used.system) / 1000;
    const tasks = await committed.planFiles();
    const dataBytes = tasks.reduce((sum, task) => sum + task.file.fileSize, 0n);
    const actual = new Uint32Array(fields.length);
    let count = 0;
    const columns = fields.map((field) => field.name);
    for await (const batch of committed.scanColumns({ columns })) {
      count += batch.rowCount;
      for (let index = 0; index < fields.length; index++) {
        for (const value of batch.columns[fields[index].name]) {
          actual[index] += valueHash(value);
        }
      }
    }
    assert.equal(count, rows);
    assert.deepEqual(actual, expected);
    if (run >= 0) {
      results.push({
        appendMs, cpuMs, files: tasks.length, dataBytes: String(dataBytes),
      });
    }
    await rm(path, { recursive: true, force: true });
  }
  const sorted = results.map(({ appendMs }) => appendMs).sort((a, b) => a - b);
  console.log(JSON.stringify({
    rows, shape: values.shape, durability: values.durability, generationMs,
    medianAppendMs: sorted[Math.floor(sorted.length / 2)], results,
    peakRssKiB: process.resourceUsage().maxRSS }, null, 2));
} finally {
  await rm(root, { recursive: true, force: true });
}
