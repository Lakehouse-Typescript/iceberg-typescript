import assert from 'node:assert/strict';
import { mkdir, mkdtemp, readFile, rm, writeFile } from 'node:fs/promises';
import { join } from 'node:path';
import { pathToFileURL } from 'node:url';
import { checksumArrowBatch } from './arrow-checksum.mjs';
import {
  addScanRow,
  baseFields,
  baseRow,
  layout,
  partitionField,
  partitionRow,
  partitionSpec,
  properties,
  scanPredicate,
  schema,
  standardColumns,
  valueHash,
} from './model.mjs';

const [casesPath, samplesInput, warmupsInput, tempRoot] = process.argv.slice(2);
const samples = Number(samplesInput);
const warmups = Number(warmupsInput);
const entry =
  process.env.ICEBERG_BENCH_TS_ENTRY ??
  new URL('../dist/index.js', import.meta.url);
const api = await import(entry);
const { IcebergTable, parseIcebergJson, stringifyIcebergJson } = api;
const entryUrl = entry instanceof URL || entry.startsWith('file:')
  ? new URL(entry)
  : pathToFileURL(entry);
const [table, manifests, metadata] = await Promise.all([
  api.LocalTable ? api : import(new URL('entrypoints/table.js', entryUrl)),
  api.readManifestList ? api :
    import(new URL('entrypoints/manifests.js', entryUrl)),
  api.selectSnapshot ? api :
    import(new URL('entrypoints/metadata.js', entryUrl)),
]);
const { LocalTable } = table;
const { readManifestList } = manifests;
const { selectSnapshot } = metadata;
let arrow;
const durability =
  process.env.ICEBERG_BENCH_DURABILITY === 'buffered'
    ? { durability: 'buffered' }
    : {};
const coldScan = process.env.ICEBERG_BENCH_COLD_SCAN === '1';
const jobs = JSON.parse(await readFile(casesPath, 'utf8'));
const { batchSize } = layout;
const concurrency = Number(
  process.env.ICEBERG_BENCH_FILE_CONCURRENCY ?? layout.concurrency,
);
const scanOptions = (job) => ({
  columns: job.projection,
  where: scanPredicate(job.filter),
  snapshotId: job.snapshot === undefined ? undefined : BigInt(job.snapshot),
  ...(job.limit === undefined ? {} : { limit: job.limit }),
  batchSize,
  fileConcurrency: job.limit === undefined ? concurrency : 1,
  rowGroupConcurrency: 1,
});

async function scan(table, options, verify, checksumState, onFirstBatch) {
  const result = [0, 0, 0];
  const idIndex = options.columns.indexOf('id');
  const hashes =
    verify && !checksumState
      ? new Uint32Array(options.columns.length)
      : undefined;
  const batches = typeof table.scanArrow === 'function'
    ? table.scanArrow(options)
    : (await (arrow ??= import(new URL('entrypoints/arrow.js', entryUrl))))
      .scanArrow(table, options);
  for await (const batch of batches) {
    if (onFirstBatch && batch.numRows > 0) {
      onFirstBatch();
      onFirstBatch = undefined;
    }
    if (checksumState) {
      checksumArrowBatch(
        result,
        batch,
        options.columns,
        idIndex,
        checksumState,
      );
      continue;
    }
    if (!hashes) {
      result[0] += batch.numRows;
      continue;
    }
    const columns = options.columns.map((name) => {
      const vector = batch.getChild(name);
      assert(vector, `Missing projected column ${name}`);
      return vector;
    });
    const idColumn = columns[idIndex];
    for (let i = 0; i < batch.numRows; i++) {
      for (let column = 0; column < columns.length; column++) {
        hashes[column] = valueHash(columns[column].get(i));
      }
      addScanRow(result, idColumn.get(i), hashes);
    }
  }
  return result;
}

async function openResult(table) {
  return [
    table.schema.fields.length,
    table.metadata.snapshots.length,
    table.metadata['format-version'],
  ];
}

async function executeRead(
  job,
  options,
  reader,
  verify = false,
  checksumState,
  onFirstBatch,
) {
  const table = reader ?? (await IcebergTable.fromMetadata(job.metadata));
  if (job.type === 'open') {
    return verify ? openResult(table) : table;
  }
  if (job.type === 'scan') {
    return scan(table, options, verify, checksumState, onFirstBatch);
  }
  if (job.type === 'count') {
    return [
      Number(await table.countRows(job.metadataCount ? undefined : options)),
    ];
  }
  if (job.fromSnapshot !== undefined) {
    return table.planAppendFiles({
      fromSnapshotExclusive: BigInt(job.fromSnapshot),
    });
  }
  return table.planFiles(options);
}

function planResult(tasks) {
  return tasks.reduce(
    (totals, { file, deletes }) => {
      totals[0]++;
      totals[1] += Number(file.recordCount);
      totals[2] += deletes.length;
      return totals;
    },
    [0, 0, 0],
  );
}

async function benchmarkRead(job) {
  const options = scanOptions(job);
  const checksumState =
    job.type === 'scan' && job.consumeValues
      ? new Int32Array(options.batchSize)
      : undefined;
  const reader =
    job.warmHandle && (await IcebergTable.fromMetadata(job.metadata));
  const handle = reader || undefined;
  const times = [];
  let firstBatchMs;
  const repetitions = job.repetitions ?? 1;
  for (let trial = -warmups; trial < samples; trial++) {
    let result;
    const start = performance.now();
    const onFirstBatch = coldScan
      ? () => { firstBatchMs ??= performance.now() - start; }
      : undefined;
    for (let n = 0; n < repetitions; n++) {
      result = await executeRead(
        job, options, handle, false, checksumState, onFirstBatch,
      );
    }
    const elapsed = (performance.now() - start) / repetitions;
    if (checksumState) {
      assert.deepEqual(result, job.expected);
    } else if (job.type === 'scan' || job.type === 'count') {
      assert.equal(result[0], job.expected[0]);
    }
    if (job.type === 'plan') {
      assert.deepEqual(planResult(result), job.expected);
    }
    if (trial >= 0) {
      times.push(elapsed);
    }
  }
  if (coldScan) {
    console.log(JSON.stringify({
      id: job.id, scanFinished: true, firstBatchMs,
    }));
  }
  const result = await executeRead(job, options, handle, true);
  if (job.type === 'plan') {
    const plan = result.map((task) => [
      task.file.path,
      ...task.deletes.map((deletion) => deletion.file.path).sort(),
    ]);
    plan.sort((a, b) => (a[0] < b[0] ? -1 : Number(a[0] > b[0])));
    return { times, result: planResult(result), plan };
  }
  return { times, result };
}

async function cloneTable(job, dir) {
  const metadata = parseIcebergJson(await readFile(new URL(job.metadata)));
  metadata.location = pathToFileURL(dir).href;
  metadata['metadata-log'] = [];
  const metadataDir = join(dir, 'metadata');
  await mkdir(metadataDir);
  await writeFile(
    join(metadataDir, 'v1.metadata.json'),
    stringifyIcebergJson(metadata),
  );
  return LocalTable.open(dir, durability);
}

function createTable(dir, job) {
  return LocalTable.create(
    dir,
    schema(job.partitionedWrite ? [...baseFields, partitionField] : baseFields),
    {
      formatVersion: 2,
      properties,
      ...durability,
      ...(job.partitionedWrite && { partitionSpec }),
    },
  );
}

function mutate(job, dir, table, input) {
  switch (job.type) {
    case 'create':
      return createTable(dir, job);
    case 'append':
      return table.append(input);
    case 'compact':
      return table.compact({ selection: { rewriteAll: true } });
    case 'delete':
      return table.deleteWhere(scanPredicate(job.filter));
    case 'rewrite':
      return table.rewriteManifests();
    case 'expire':
      return table.expireSnapshots({
        olderThan: job.expireCutoff,
        retainLast: 2,
        cleanupLevel: 'none',
      });
    case 'schema':
      return table.updateSchema({
        ...table.schema,
        fields: [
          ...table.schema.fields,
          { id: 3, name: 'new_field', type: 'int', required: false },
        ],
      });
    case 'properties':
      return table.updateProperties({ 'benchmark-property': 'set' });
    case 'statistics':
      return table.writePartitionStatistics({ format: 'parquet' });
    default:
      throw new Error(`Unknown write operation ${job.type}`);
  }
}

async function verifyWrite(job, previous, table) {
  const state = table.metadata;
  const head = state['current-snapshot-id'];
  if (['expire', 'schema', 'properties', 'statistics'].includes(job.type)) {
    assert.equal(head, previous.metadata['current-snapshot-id']);
  }
  switch (job.type) {
    case 'create':
      return openResult(table);
    case 'expire':
      return [state.snapshots.length];
    case 'schema':
      assert.deepEqual(table.schema.fields.at(-1), {
        id: 3,
        name: 'new_field',
        type: 'int',
        required: false,
      });
      return openResult(table);
    case 'properties':
      return [
        state.snapshots.length,
        Number(state.properties['benchmark-property'] === 'set'),
      ];
    case 'statistics': {
      assert.equal(state['partition-statistics'].length, 1);
      assert.equal(state['partition-statistics'][0]['snapshot-id'], head);
      const records = await table.readPartitionStatistics();
      return records.reduce(
        (result, row) => {
          result[1] += Number(row.data_record_count);
          result[2] += row.data_file_count;
          return result;
        },
        [records.length, 0, 0],
      );
    }
    default: {
      assert.notEqual(head, previous.metadata['current-snapshot-id']);
      assert.equal((await table.planFiles()).length, job.expectedFiles);
      if (job.type === 'rewrite') {
        const snapshot = selectSnapshot(state);
        assert.equal(
          readManifestList(await readFile(new URL(snapshot['manifest-list'])))
            .length,
          1,
        );
      }
      return scan(
        table,
        { ...scanOptions({ projection: standardColumns }) },
        true,
      );
    }
  }
}

async function benchmarkWrite(job) {
  const times = [];
  const input =
    job.writeRows === undefined
      ? undefined
      : Array.from({ length: job.writeRows }, (_, i) =>
          (job.partitionedWrite ? partitionRow : baseRow)(i),
        );
  let result;
  for (let trial = -warmups; trial < samples; trial++) {
    const dir = await mkdtemp(join(tempRoot, 'ts-'));
    try {
      let previous;
      if (job.metadata) {
        previous = await cloneTable(job, dir);
      } else if (job.type === 'create') {
        previous = null;
      } else {
        previous = await createTable(dir, job);
      }
      const start = performance.now();
      const table = await mutate(job, dir, previous, input);
      const elapsed = performance.now() - start;
      if (trial === samples - 1) {
        result = await verifyWrite(
          job,
          previous,
          await LocalTable.open(table.directory, durability),
        );
      }
      if (trial >= 0) {
        times.push(elapsed);
      }
    } finally {
      await rm(dir, { recursive: true, force: true });
    }
  }
  return { times, result };
}

for (const job of jobs) {
  try {
    const measured =
      job.group === 'write' || job.group === 'maintenance'
        ? await benchmarkWrite(job)
        : await benchmarkRead(job);
    assert.deepEqual(measured.result, job.expected);
    console.log(JSON.stringify({ id: job.id, ...measured }));
  } catch (error) {
    console.log(
      JSON.stringify({ id: job.id, error: error.stack ?? String(error) }),
    );
  }
}
