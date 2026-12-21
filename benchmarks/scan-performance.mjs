import assert from 'node:assert/strict';
import { access, mkdtemp, rm } from 'node:fs/promises';
import { performance } from 'node:perf_hooks';
import { tmpdir } from 'node:os';
import { join, resolve } from 'node:path';
import { pathToFileURL } from 'node:url';
import { parseArgs } from 'node:util';
import { fields, fixture, valueHash } from './performance-data.mjs';
import { parquetLayoutMetrics } from './parquet-layout-metrics.mjs';

const { values } = parseArgs({ options: {
  build: { type: 'string', default: 'dist' },
  table: { type: 'string' },
  rows: { type: 'string', default: '1000000' },
  files: { type: 'string', default: '1' },
  partitioned: { type: 'boolean', default: false },
  'row-group-bytes': { type: 'string' },
  runs: { type: 'string', default: '5' },
  shape: { type: 'string', default: 'realistic' },
  filter: { type: 'string', default: 'all' },
  columns: { type: 'string', default: 'all' },
  modes: { type: 'string', default: 'columns,arrow,utf8,rows' },
  consume: { type: 'string', default: 'both' },
  metrics: { type: 'boolean', default: false },
} });

function integer(name) {
  const value = Number(values[name]);
  if (!Number.isSafeInteger(value) || value < 1) {
    throw new RangeError(`--${name} must be a positive integer`);
  }
  return value;
}

const rowCount = integer('rows');
const fileCount = integer('files');
const rowGroupBytes = values['row-group-bytes'] && integer('row-group-bytes');
const runs = integer('runs');
const modes = values.modes.split(',');
if (!['realistic', 'repetitive', 'unicode'].includes(values.shape) ||
    !['all', 'equality', 'partition', 'selective', 'range', 'dense', 'none']
      .includes(values.filter) ||
    !['none', 'values', 'both'].includes(values.consume) ||
    modes.some((mode) =>
      !['columns', 'arrow', 'utf8', 'rows'].includes(mode))) {
  throw new Error('Invalid shape, filter, consume mode, or scan mode');
}

const build = pathToFileURL(resolve(values.build) + '/');
const [{ LocalTable }, { scanArrow }] = await Promise.all([
  import(new URL('entrypoints/table.js', build)),
  import(new URL('entrypoints/arrow.js', build)),
]);
const columns = values.columns === 'all'
  ? fields.map(({ name }) => name) : values.columns.split(',');
if (!columns.length || new Set(columns).size !== columns.length ||
    columns.some((name) => !fields.some((field) => field.name === name))) {
  throw new Error('Invalid projected columns');
}
function predicate() {
  if (values.filter === 'all') {return undefined;}
  if (values.filter === 'none') {return { op: 'eq', column: 'id', value: -1 };}
  if (values.filter === 'equality') {
    return { op: 'eq', column: 'status', value: 503 };
  }
  if (values.filter === 'partition') {
    return { op: 'eq', column: 'service', value: 'service-0' };
  }
  const fraction = { selective: 0.01, range: 0.1 }[values.filter] ?? 0.99;
  const limit = Math.ceil(rowCount * fraction);
  return { op: 'and', predicates: [
    { op: 'gte', column: 'id', value: 0 },
    { op: 'lt', column: 'id', value: limit },
  ] };
}

const temporary = values.table
  ? undefined : await mkdtemp(join(tmpdir(), 'iceberg-scan-'));
const directory = values.table
  ? resolve(values.table) : join(temporary, 'table');
try {
  let exists = true;
  try {await access(directory);} catch (error) {
    if (error.code !== 'ENOENT') {throw error;}
    exists = false;
  }
  let table;
  if (exists) {
    table = await LocalTable.open(directory);
  } else {
    const schema = { type: 'struct', 'schema-id': 0, fields };
    table = await LocalTable.create(directory, schema, {
      formatVersion: 2,
      properties: { 'write.parquet.compression-codec': 'snappy',
        ...(rowGroupBytes && {
          'write.parquet.row-group-size-bytes': String(rowGroupBytes),
        }) },
      ...(values.partitioned && { partitionSpec: { 'spec-id': 0,
        fields: [{
          'source-id': 2, 'field-id': 1000, name: 'service',
          transform: 'identity',
        }] } }),
    });
    table = await table.append(fixture(rowCount, values.shape), {
      maxRowsPerFile: Math.ceil(rowCount / fileCount),
    });
  }
  const options = {
    columns, where: predicate(), batchSize: 16384, fileConcurrency: 1,
  };
  await Promise.all([table.prepareScan?.(), table.prepareArrowScan?.()]);

  async function scan(mode, consume, observers = {}) {
    const settings = { ...options, ...observers };
    let iterator;
    if (mode === 'columns') {
      iterator = table.scanColumns(settings);
    } else if (mode === 'rows') {
      iterator = table.scan(settings);
    } else {
      iterator = scanArrow(table, {
        ...settings,
        ...(mode === 'utf8' && { arrowStringEncoding: 'utf8' }),
      });
    }
    const hashes = new Uint32Array(columns.length).fill(0x811c9dc5);
    let count = 0;
    let readMs = 0;
    let consumeMs = 0;
    let firstBatchMs;
    const started = performance.now();
    const cpuStarted = process.cpuUsage();
    while (true) {
      const beforeRead = performance.now();
      const next = await iterator.next();
      readMs += performance.now() - beforeRead;
      if (next.done) {break;}
      firstBatchMs ??= performance.now() - started;
      const batch = next.value;
      const beforeConsume = performance.now();
      if (mode === 'rows') {
        count++;
        if (consume) {
          for (let index = 0; index < columns.length; index++) {
            const hash = valueHash(batch[columns[index]]);
            hashes[index] = Math.imul(hashes[index] ^ hash, 0x01000193);
          }
        }
      } else {
        const length = mode === 'columns' ? batch.rowCount : batch.numRows;
        count += length;
        if (consume) {
          for (let index = 0; index < columns.length; index++) {
            const vector = mode === 'columns'
              ? batch.columns[columns[index]] : batch.getChildAt(index);
            for (let row = 0; row < length; row++) {
              const value = mode === 'columns' ? vector[row] : vector.get(row);
              hashes[index] = Math.imul(
                hashes[index] ^ valueHash(value), 0x01000193,
              );
            }
          }
        }
      }
      consumeMs += performance.now() - beforeConsume;
    }
    const cpu = process.cpuUsage(cpuStarted);
    return { rows: count, hashes: consume ? [...hashes] : undefined,
      readMs, consumeMs, totalMs: performance.now() - started, firstBatchMs,
      cpuMs: (cpu.user + cpu.system) / 1000 };
  }

  let metrics;
  if (values.metrics) {
    const { flushScanMetrics } = await import(
      new URL('scan/metadata/metrics.js', build)
    );
    const allFiles = new Set(
      (await table.planFiles()).map((task) => task.file.path),
    );
    const tasks = await table.planFiles({ where: options.where });
    const planned = new Set(tasks.map((task) => task.file.path));
    const layout = await parquetLayoutMetrics(
      build, tasks, table.schema, options.where,
    );
    const readFiles = new Map();
    const startedFiles = new Set();
    let execution;
    const result = await scan('columns', false, {
      readObserver(path, bytes) {
        readFiles.set(path, (readFiles.get(path) ?? 0) + bytes);
      },
      dataFileObserver(path) {startedFiles.add(path);},
      executionMetricsReporter(report) {execution = report;},
    });
    await flushScanMetrics();
    metrics = { totalFiles: allFiles.size, plannedFiles: planned.size,
      skippedFiles: [...allFiles].filter((path) => !planned.has(path)).length,
      startedFiles: startedFiles.size,
      observedBytes: [...readFiles.values()].reduce((a, b) => a + b, 0),
      rowsReturned: result.rows, ...layout, execution };
  }
  const consumers = values.consume === 'both'
    ? [false, true] : [values.consume === 'values'];
  const results = [];
  let expectedRows;
  let expectedHashes;
  if (!exists) {
    expectedRows = 0;
    const hashes = new Uint32Array(columns.length).fill(0x811c9dc5);
    for (const row of fixture(rowCount, values.shape)) {
      if (values.filter === 'none' ||
          (values.filter === 'equality' && row.status !== 503) ||
          (values.filter === 'partition' && row.service !== 'service-0') ||
          (values.filter === 'selective' &&
            row.id >= Math.ceil(rowCount * 0.01)) ||
          (values.filter === 'range' && row.id >= Math.ceil(rowCount * 0.1)) ||
          (values.filter === 'dense' && row.id >= Math.ceil(rowCount * 0.99))) {
        continue;
      }
      expectedRows++;
      if (!values.partitioned) {
        for (let index = 0; index < columns.length; index++) {
          const hash = valueHash(row[columns[index]]);
          hashes[index] = Math.imul(hashes[index] ^ hash, 0x01000193);
        }
      }
    }
    if (!values.partitioned) {expectedHashes = [...hashes];}
  }
  for (const consume of consumers) {
    const samples = new Map(modes.map((mode) => [mode, []]));
    for (let run = -1; run < runs; run++) {
      for (const mode of run % 2 ? [...modes].reverse() : modes) {
        const result = await scan(mode, consume);
        expectedRows ??= result.rows;
        assert.equal(result.rows, expectedRows);
        if (consume) {
          expectedHashes ??= result.hashes;
          assert.deepEqual(result.hashes, expectedHashes);
        }
        if (run >= 0) {samples.get(mode).push(result);}
      }
    }
    function median(items, key) {
      const sorted = items.map((item) => item[key] ?? 0)
        .sort((left, right) => left - right);
      return sorted[Math.floor(sorted.length / 2)];
    }
    for (const [mode, items] of samples) {
      results.push({ mode, consume, rows: expectedRows,
        readMs: median(items, 'readMs'), consumeMs: median(items, 'consumeMs'),
        totalMs: median(items, 'totalMs'),
        firstBatchMs: median(items, 'firstBatchMs'),
        cpuMs: median(items, 'cpuMs') });
    }
  }
  console.log(JSON.stringify({
    shape: values.shape, filter: values.filter, columns, results, metrics,
    peakRssKiB: process.resourceUsage().maxRSS }, (_, value) =>
    typeof value === 'bigint' ? value.toString() : value, 2));
} finally {
  if (temporary) {await rm(temporary, { recursive: true, force: true });}
}
