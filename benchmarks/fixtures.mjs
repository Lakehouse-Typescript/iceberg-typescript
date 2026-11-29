import assert from 'node:assert/strict';
import { mkdir, writeFile } from 'node:fs/promises';
import { join } from 'node:path';
import { LocalTable } from '../dist/entrypoints/table.js';
import {
  baseFields,
  baseRow,
  eq,
  expectedScan,
  partitionField,
  partitionRow,
  partitionSpec,
  properties,
  range,
  schema,
  standardColumns,
  structField,
  wideFields,
  wideRow,
} from './model.mjs';

const [root] = process.argv.slice(2);
assert(root, 'Expected fixture directory');
const baseSize = 524288;
const fileRows = 16384;
const smallSize = 65536;
const narrow = Array.from({ length: baseSize }, (_, id) => baseRow(id));
const wide = Array.from({ length: 32768 }, (_, id) => wideRow(id));
const byShard = Array.from({ length: smallSize }, (_, id) => partitionRow(id));
const narrowSmall = narrow.slice(0, smallSize);
const narrowFile = narrow.slice(0, fileRows);
const initialHistorySize = 1024;
const historySnapshots = 32;
const historyRows = narrow.slice(0, initialHistorySize * historySnapshots);
const partitioned = { partitionSpec };
const wideSchema = schema([...baseFields, ...wideFields, structField]);
const parquetOptions = { maxRowsPerFile: fileRows };
const avroColumns = ['id', 'amount', 'col6', 'col10'];
const wideColumns = ['id', 'amount', ...wideFields.map((field) => field.name)];
const keepPosition = ({ id }) => id % 8 !== 0;
const keepEquality = ({ id }) => id % 16 !== 0;
const deletePredicate = range(0, fileRows);
const membership = {
  type: 'in',
  column: 'id',
  values: Array.from({ length: 1024 }, (_, index) => index * 61),
};

async function create(
  name,
  {
    formatVersion = 2,
    definition = schema(),
    extras,
    props,
    rows,
    options = parquetOptions,
  } = {},
) {
  console.error(`Generating ${name}`);
  const table = await LocalTable.create(join(root, name), definition, {
    formatVersion,
    properties: { ...properties, ...props },
    ...extras,
  });
  return rows ? table.append(rows, options) : table;
}

const empty = await create('empty');
const base = await create('base', { rows: narrow });
const single = await create('single', { rows: narrowFile });
const v1 = await create('v1', { formatVersion: 1, rows: narrowSmall });
const v3First = await create('v3', { formatVersion: 3, rows: narrowSmall });
const oldSnapshot = v3First.metadata['current-snapshot-id'];
const v3 = await v3First.append(
  narrow.slice(smallSize, smallSize + fileRows),
  parquetOptions,
);
const currentV3Rows = narrow.slice(0, smallSize + fileRows);
const part = await create('partitioned', {
  definition: schema([...baseFields, partitionField]),
  extras: partitioned,
  rows: byShard,
});
assert.equal(
  part.metadata['partition-specs'][0].fields.length,
  1,
  'Partition fixture must actually be partitioned',
);
const wideParquet = await create('wide-parquet', {
  definition: wideSchema,
  rows: wide,
});
const avro = await create('avro', {
  definition: wideSchema,
  rows: wide,
  options: { ...parquetOptions, format: 'avro' },
});

const posBase = await create('position', { rows: narrowSmall });
async function positionDelete(table) {
  const picks = [];
  for (const { file } of await table.planFiles()) {
    for (let position = 0; position < file.recordCount; position += 8) {
      picks.push({ path: file.path, position });
    }
  }
  return table.deletePositions(picks);
}
const position = await positionDelete(posBase);
const vector = await positionDelete(
  await create('vector', { formatVersion: 3, rows: narrowSmall }),
);
const equality = await (
  await create('equality', { rows: narrowSmall })
).deleteEqual(
  ['id'],
  narrowSmall.filter((row) => !keepEquality(row)).map(({ id }) => ({ id })),
);

let history = await create('history');
for (
  let offset = 0;
  offset < historyRows.length;
  offset += initialHistorySize
) {
  history = await history.append(
    historyRows.slice(offset, offset + initialHistorySize),
  );
}
const historyState = history.metadata;
const fromSnapshot =
  historyState.snapshots[historySnapshots - 5]['snapshot-id'];
const expireCutoff =
  Math.max(
    ...historyState.snapshots.map((snapshot) =>
      Number(snapshot['timestamp-ms']),
    ),
  ) + 1;
const compactBase = await create('compact', {
  rows: narrowSmall,
  options: { maxRowsPerFile: 8192 },
});

const jobs = [];
function add(id, group, type, table, expected, info = {}) {
  jobs.push({
    id,
    group,
    type,
    metadata: table?.metadataLocation,
    expected,
    ...info,
  });
}
function plan(id, table, expected, info) {
  add(id, 'planning', 'plan', table, expected, info);
}
function count(id, table, rows, { filter, keep, ...info } = {}) {
  add(
    id,
    'count',
    'count',
    table,
    [expectedScan(rows, ['id'], { filter, keep })[0]],
    { filter, ...info },
  );
}
function scan(id, table, rows, info = {}) {
  const { projection = standardColumns, keep, end, ...options } = info;
  add(
    id,
    'scan',
    'scan',
    table,
    expectedScan(rows, projection, { ...options, end, keep }),
    { projection, ...options },
  );
}
function open(id, table) {
  const { metadata, schema } = table;
  add(id, 'planning', 'open', table, [
    schema.fields.length,
    metadata.snapshots.length,
    metadata['format-version'],
  ]);
}

open('open-v1', v1);
open('open-history', history);
open('open-wide', wideParquet);
plan('plan-full', base, [32, baseSize, 0]);
plan('plan-many-manifests', history, [32, historyRows.length, 0]);
plan('plan-many-manifests-warm', history, [32, historyRows.length, 0], {
  warmHandle: true,
});
plan('plan-file-bounds', base, [1, fileRows, 0], {
  filter: range(fileRows + 200, fileRows + 700),
});
plan('plan-identity-partition', part, [1, 4096, 0], { filter: eq('shard', 5) });
plan('plan-with-deletion-vectors', vector, [4, smallSize, 4]);
plan('plan-incremental', history, [4, 4 * initialHistorySize, 0], {
  fromSnapshot: String(fromSnapshot),
});

count('count-empty', empty, [], { metadataCount: true });
count('count-all', base, narrow, { metadataCount: true });
count('count-all-warm', base, narrow, {
  warmHandle: true,
  metadataCount: true,
  repetitions: 32,
});
count('count-file-range', base, narrow, {
  filter: range(fileRows, fileRows * 3),
});
count('count-row-range', base, narrow, {
  filter: range(fileRows + 200, fileRows + 700),
});
count('count-no-match', base, narrow, {
  filter: range(baseSize + 1, baseSize + 100),
});
count('count-position-deletes', position, narrowSmall, { keep: keepPosition });
count('count-deletion-vectors', vector, narrowSmall, { keep: keepPosition });

scan('scan-one-int-column', base, narrow, { projection: ['id'] });
scan('scan-two-int-columns', base, narrow);
scan('scan-selective-range', base, narrow, { filter: range(120000, 125243) });
scan('scan-dense-range', base, narrow, { filter: range(0, 470000) });
scan('scan-identity-partition', part, byShard, { filter: eq('shard', 5) });
scan('scan-v1', v1, narrowSmall);
scan('scan-v3', v3, currentV3Rows);
scan('scan-snapshot', v3, narrowSmall, { snapshot: String(oldSnapshot) });
scan('scan-large-in', v1, narrowSmall, { filter: membership });
scan('scan-large-not-in', v1, narrowSmall, {
  filter: { ...membership, negated: true },
});
scan('scan-position-deletes', position, narrowSmall, { keep: keepPosition });
scan('scan-equality-deletes', equality, narrowSmall, { keep: keepEquality });
scan('scan-deletion-vectors', vector, narrowSmall, { keep: keepPosition });
scan('scan-wide', wideParquet, wide, { projection: wideColumns });
scan('scan-nested', wideParquet, wide, { projection: ['id', 'detail'] });
scan('scan-nullable', wideParquet, wide, {
  projection: ['id', 'col1', 'col7'],
});
scan('scan-limit', single, narrowFile, { limit: 25 });
scan('scan-range-limit', single, narrowFile, {
  filter: range(2000, 8000),
  limit: 25,
});
scan('scan-avro', avro, wide, { projection: avroColumns });
scan('scan-avro-selective', avro, wide, {
  projection: avroColumns,
  filter: range(20000, 21000),
});

add('create-v2', 'write', 'create', undefined, [2, 0, 2]);
function append(id, writeRows, table, output, expectedFiles, partitionedWrite) {
  add(id, 'write', 'append', table, expectedScan(output, standardColumns), {
    writeRows,
    expectedFiles,
    partitionedWrite,
  });
}
append('append-small', 1024, undefined, narrow.slice(0, 1024), 1);
append('append-bulk', smallSize, undefined, narrowSmall, 1);
append('append-partitioned', fileRows, undefined, narrowFile, 4, true);
append(
  'append-existing',
  1024,
  history,
  historyRows.concat(narrow.slice(0, 1024)),
  historySnapshots + 1,
);
add('commit-schema', 'write', 'schema', history, [3, historySnapshots, 2]);
add('commit-properties', 'write', 'properties', history, [historySnapshots, 1]);
add(
  'delete-whole-file',
  'write',
  'delete',
  posBase,
  expectedScan(narrowSmall.slice(fileRows), standardColumns),
  { filter: deletePredicate, expectedFiles: 3 },
);

add(
  'compact-small-files',
  'maintenance',
  'compact',
  compactBase,
  expectedScan(narrowSmall, standardColumns),
  { expectedFiles: 1 },
);
add(
  'rewrite-manifests',
  'maintenance',
  'rewrite',
  history,
  expectedScan(historyRows, standardColumns),
  { expectedFiles: historySnapshots },
);
add('expire-snapshots', 'maintenance', 'expire', history, [2], {
  expireCutoff,
});
add(
  'write-partition-stats',
  'maintenance',
  'statistics',
  part,
  [16, 65536, 16],
);

assert.equal(jobs.length, 50);
assert.equal(new Set(jobs.map((job) => job.id)).size, 50);
await mkdir(root, { recursive: true });
await writeFile(join(root, 'cases.json'), JSON.stringify(jobs, null, 2) + '\n');
