import assert from 'node:assert/strict';
import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join, resolve } from 'node:path';
import { pathToFileURL } from 'node:url';
import { parseArgs } from 'node:util';

const { values } = parseArgs({ options: {
  build: { type: 'string', default: 'dist' },
  'compare-build': { type: 'string' },
  'uuid-filters': { type: 'boolean' },
  rows: { type: 'string', default: '100000' },
  runs: { type: 'string', default: '5' },
} });
const rows = Number(values.rows);
const runs = Number(values.runs);
if (![rows, runs].every((n) => Number.isSafeInteger(n) && n > 0)) {
  throw new RangeError('Use positive integers for --rows and --runs');
}

const builds = [values.build, values['compare-build']].filter(Boolean);
const tables = await Promise.all(builds.map(async (build) => {
  const path = resolve(build, 'entrypoints/table.js');
  const { LocalTable } = await import(pathToFileURL(path));
  return { build, LocalTable };
}));

function fixtureId(i) {
  return Math.imul(i, 0x9e3779b1);
}

function uuid(id) {
  const hex = (id + 0x80000000).toString(16).padStart(8, '0');
  return hex + '-c7bd-11ee-99b4-0242ac120002';
}

const schema = { type: 'struct', 'schema-id': 0, fields: [
  { id: 1, name: 'id', type: 'int', required: false },
  { id: 2, name: 'amount', type: 'decimal(20,2)', required: false },
  { id: 3, name: 'key', type: 'uuid', required: false },
] };
let low = Infinity;
let high = -Infinity;
let nulls = 0;
function* fixture() {
  for (let i = 0; i < rows; i++) {
    if (i % 11 === 10) {
      nulls++;
      yield { id: null, amount: null, key: null };
      continue;
    }
    const id = fixtureId(i);
    low = Math.min(low, id);
    high = Math.max(high, id);
    yield { id, amount: id + '.01', key: uuid(id) };
  }
}

function* aggregates() {
  for (const [column, min, max] of [
    ['id', low, high],
    ['amount', low + '.01', high + '.01'],
    ['key', uuid(low), uuid(high)],
  ]) {
    const requests = ['count', 'count-null', 'min', 'max'].map(
      (op) => ({ op, column }),
    );
    const expected = [BigInt(rows - nulls), BigInt(nulls), min, max];
    yield { column, expected, query: (table) => table.aggregate(requests) };
  }
}

function* uuidFilters() {
  const column = 'key';
  const points = Array.from({ length: 256 }, (_, i) => fixtureId(i * 137));
  const small = new Set(points.slice(0, 4));
  const large = new Set(points);
  const filters = [
    [{ op: 'eq', value: uuid(0).toUpperCase() }, (id) => id === 0],
    [{ op: 'lt', value: uuid(0) }, (id) => id < 0],
    [{ op: 'in', values: [...small].map(uuid) }, (id) => small.has(id)],
    [{ op: 'in', values: points.map(uuid) }, (id) => large.has(id)],
  ];
  for (const [predicate, matches] of filters) {
    let count = 0;
    for (let i = 0; i < rows; i++) {
      if (i % 11 !== 10 && matches(fixtureId(i))) {
        count++;
      }
    }
    const where = { column, ...predicate };
    yield {
      column, filter: predicate.op + (predicate.values?.length ?? ''),
      expected: BigInt(count), query: (table) => table.countRows({ where }),
    };
  }
}

const root = await mkdtemp(join(tmpdir(), 'iceberg-aggregate-'));
try {
  const empty = await tables[0].LocalTable.create(root, schema, {
    formatVersion: 2,
    properties: { 'write.metadata.metrics.default': 'counts' },
  });
  await empty.append(fixture(), { format: 'parquet' });
  for (const entry of tables) {
    entry.table = await entry.LocalTable.open(root);
  }
  const queries = values['uuid-filters'] ? uuidFilters() : aggregates();
  for (const { column, filter, expected, query } of queries) {
    const samples = tables.map((entry) => ({ ...entry, times: [] }));
    for (let run = 0; run <= runs; run++) {
      for (const { table, times } of samples) {
        globalThis.gc?.();
        const start = performance.now();
        const result = await query(table);
        const ms = performance.now() - start;
        assert.deepEqual(result, expected);
        if (run) {
          times.push(ms);
        }
      }
      samples.reverse();
    }
    for (const { build, times } of samples) {
      const sorted = times.toSorted((a, b) => a - b);
      const medianMs = (sorted[Math.floor(runs / 2)] +
        sorted[Math.floor((runs - 1) / 2)]) / 2;
      console.log(JSON.stringify({
        build, column, filter, rows, medianMs, times,
      }));
    }
  }
} finally {
  await rm(root, { recursive: true, force: true });
}
