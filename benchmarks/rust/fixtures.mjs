import assert from 'node:assert/strict';
import { link, mkdir, writeFile } from 'node:fs/promises';
import { join, resolve } from 'node:path';
import { fileURLToPath, pathToFileURL } from 'node:url';
import { parseArgs } from 'node:util';
import {
  baseFields, baseRow, partitionField, partitionRow, partitionSpec, properties,
  schema, wideFields, wideRow,
} from '../model.mjs';

const { positionals: [directory, entry], values } = parseArgs({
  allowPositionals: true,
  options: { 'format-version': { type: 'string', default: '2' } },
});
assert(directory,
  'Usage: fixtures.mjs <fresh directory> [ts-entry] [--format-version 2|3]');
const formatVersion = Number(values['format-version']);
assert([2, 3].includes(formatVersion), 'Expected Iceberg version 2 or 3');
const hasLineage = formatVersion === 3;
const root = resolve(directory);
const dist = entry
  ? pathToFileURL(resolve(entry))
  : new URL('../../dist/index.js', import.meta.url);
const { LocalTable } =
  await import(new URL('entrypoints/table.js', dist));
const { encodeManifest } =
  await import(new URL('manifests/avro/write-entries.js', dist));
const { encodeManifestList } =
  await import(new URL('manifests/avro/manifest-list.js', dist));
const { stringifyIcebergJson } =
  await import(new URL('metadata/json.js', dist));

const [idField] = baseFields;
const allColumns = ['id', 'amount', ...wideFields.map(({ name }) => name)];
async function writeTable(name, rowCount, row, {
  fields = baseFields, maxRowsPerFile = 16384, spec,
} = {}) {
  const table = await LocalTable.create(join(root, name), schema(fields), {
    formatVersion, durability: 'buffered', partitionSpec: spec, properties,
  });
  return table.append(Array.from({ length: rowCount }, (_, id) => row(id)), {
    maxRowsPerFile,
  });
}
await mkdir(root);
const seed = await writeTable('one-row', 32, (id) => ({ id }), {
  fields: [idField], maxRowsPerFile: 1,
});
const baseTable = await writeTable('base', 524288, baseRow);
const wideTable = await writeTable('wide-parquet', 32768, (id) => {
  const { detail: _detail, ...row } = wideRow(id);
  return row;
}, { fields: [...baseFields, ...wideFields] });
const shardTable = await writeTable('partitioned', 65536, partitionRow, {
  fields: [...baseFields, partitionField], spec: partitionSpec,
});
const positionBase = await writeTable('position', 65536, baseRow);
const positions = [];
for (const { file } of await positionBase.planFiles()) {
  for (let position = 0; position < file.recordCount; position += 8) {
    positions.push({ path: file.path, position });
  }
}
const positionTable = await positionBase.deletePositions(positions);
const equalityBase = await writeTable('equality', 65536, baseRow);
const equalityTable = await equalityBase.deleteEqual(
  ['id'], Array.from({ length: 4096 }, (_, index) => ({ id: index * 16 })),
);
const seedFiles = (await seed.planFiles()).map(({ file }) => file);
const wideFiles = (await wideTable.planFiles()).map(({ file }) => file);
const idOf = (file) => Buffer.from(file.lowerBounds.get(1)).readInt32LE();
const orderedSeed = seedFiles.toSorted((a, b) => idOf(a) - idOf(b));

async function manyFiles(label, schema, templates, count, entriesPerManifest) {
  console.error(`Generating ${label}`);
  const directory = join(root, label);
  const table = await LocalTable.create(directory, schema, {
    formatVersion, durability: 'buffered',
  });
  const metadata = { ...table.metadata };
  const spec = metadata['partition-specs'][0];
  const dataDirectory = join(directory, 'data');
  const metadataDirectory = join(directory, 'metadata');
  await mkdir(dataDirectory, { recursive: true });
  const manifests = [];
  for (let offset = 0; offset < count; offset += entriesPerManifest) {
    const entries = [];
    const links = [];
    let rows = 0n;
    for (let index = offset;
      index < Math.min(count, offset + entriesPerManifest); index++
    ) {
      const original = templates[index % templates.length];
      const path = join(dataDirectory, `file-${index}.parquet`);
      links.push([fileURLToPath(original.path), path]);
      entries.push({
        status: 1, snapshotId: 1n, dataSequenceNumber: null,
        fileSequenceNumber: null,
        file: { ...original, path: pathToFileURL(path).href, firstRowId: null },
      });
      rows += original.recordCount;
    }
    for (let start = 0; start < links.length; start += 64) {
      await Promise.all(links.slice(start, start + 64)
        .map(([from, to]) => link(from, to)));
    }
    const bytes = encodeManifest(
      { version: formatVersion, schema, spec, content: 0 }, entries,
    );
    const path = join(metadataDirectory, `manifest-${manifests.length}.avro`);
    await writeFile(path, bytes);
    manifests.push({
      path: pathToFileURL(path).href, length: BigInt(bytes.length),
      partitionSpecId: spec['spec-id'], content: 0, sequenceNumber: 1n,
      minSequenceNumber: 1n, snapshotId: 1n, addedFilesCount: entries.length,
      existingFilesCount: 0, deletedFilesCount: 0, addedRowsCount: rows,
      existingRowsCount: 0n, deletedRowsCount: 0n, partitions: null,
      keyMetadata: null, firstRowId: null,
    });
  }
  const list = join(metadataDirectory, 'bench-list.avro');
  await writeFile(list, encodeManifestList(
    formatVersion, 1n, undefined, 1n, manifests, hasLineage ? 0n : undefined,
  ));
  const totalRows = manifests.reduce((rows, item) => rows + item.addedRowsCount,
    0n);
  const now = Date.now();
  metadata.snapshots = [{
    'snapshot-id': 1n, 'sequence-number': 1n, 'timestamp-ms': now,
    'manifest-list': pathToFileURL(list).href, 'schema-id': schema['schema-id'],
    summary: { operation: 'append', 'total-data-files': String(count) },
    ...(hasLineage && { 'first-row-id': 0n, 'added-rows': totalRows }),
  }];
  if (hasLineage) {
    metadata['next-row-id'] = totalRows;
  }
  metadata['last-updated-ms'] = now;
  metadata['last-sequence-number'] = 1n;
  metadata['current-snapshot-id'] = 1n;
  metadata['snapshot-log'] = [{ 'snapshot-id': 1n, 'timestamp-ms': now }];
  metadata.refs = { main: { 'snapshot-id': 1n, type: 'branch' } };
  const path = join(metadataDirectory, 'bench.metadata.json');
  await writeFile(path, stringifyIcebergJson(metadata));
  return pathToFileURL(path).href;
}

const [small, medium, large, widePlan] = [
  await manyFiles('plan-1k', seed.schema, orderedSeed, 1024, 16),
  await manyFiles('plan-10k', seed.schema, orderedSeed, 10240, 128),
  await manyFiles('plan-100k', seed.schema, orderedSeed, 102400, 512),
  await manyFiles('plan-wide', wideTable.schema, wideFiles, 10240, 256),
];
const base = baseTable.metadataLocation;
const shard = shardTable.metadataLocation;
const position = positionTable.metadataLocation;
const equality = equalityTable.metadataLocation;
const wideData = wideTable.metadataLocation;
const sum = (lower, upper) => (upper - lower) * (upper + lower - 1) / 2;
const filter = (column, lower, upper) => ({ column, lower, upper });
const plan = (id, metadata, rows, units, options = {}) => ({
  id, metadata, formatVersion, mode: 'plan', columns: ['id'], statsFields: [],
  expected: { rows, units },
  ...options,
});
const scan = (id, metadata, rows, checksum, options = {}) => ({
  id, metadata, formatVersion, mode: 'scan', columns: ['id'],
  expected: { rows, sum: checksum },
  ...options,
});
const wideRows = wideFiles.reduce((n, item) => n + Number(item.recordCount), 0);
const deleteKind = hasLineage ? 'deletion-vectors' : 'position-deletes';
const projected = hasLineage
  ? ['id', 'amount', '_row_id', '_last_updated_sequence_number']
  : ['id', 'amount'];
assert.equal(wideFiles.length, 2);
const cases = [
  plan('plan-local-1k', small, 1024, 1024),
  plan('plan-local-10k', medium, 10240, 10240),
  plan('plan-local-100k', large, 102400, 102400),
  plan('plan-local-wide-metrics', widePlan, 5120 * wideRows, 10240, {
    statsFields: allColumns,
  }),
  plan('plan-local-selective', large, 3200, 3200, {
    filter: filter('id', 5, 6),
  }),
  plan('plan-local-none', large, 0, 0, { filter: filter('id', 32, 33) }),
  plan('plan-local-partition', shard, 4096, 1, {
    filter: filter('shard', 5, 6),
  }),
  plan(hasLineage ? 'plan-local-deletion-vectors' : 'plan-local-deletes',
    position, 65536, 4),
  plan('plan-local-repeat', medium, 10240, 10240, { repetitions: 8 }),
  plan('plan-http-many-manifests', small, 1024, 1024, { delay: 12 }),
  scan('scan-http-limit-1', small, 1, 0, {
    delay: 20, limit: 1, ordered: true,
  }),
  scan('scan-http-limit-25', small, 25, sum(0, 25),
    { delay: 12, limit: 25, ordered: true }),
  scan('scan-http-full-32-files', base, 524288, sum(0, 524288), { delay: 20 }),
  scan('scan-http-selective', base, 5243, sum(120000, 125243),
    { delay: 12, filter: filter('id', 120000, 125243) }),
  scan('scan-http-wide-project', wideData, 32768, sum(0, 32768),
    { delay: 12, columns: ['id', 'col2', 'col12'] }),
  scan('scan-http-dense', base, 470000, sum(0, 470000),
    { delay: 8, filter: filter('id', 0, 470000), columns: ['id', 'amount'] }),
  scan(hasLineage ? 'scan-local-row-lineage' : 'scan-local-full-projected',
    base, 524288, sum(0, 524288), { columns: projected }),
  scan('scan-local-wide', wideData, 32768, sum(0, 32768),
    { columns: allColumns }),
  scan(`scan-http-${deleteKind}`, position, 57344,
    sum(0, 65536) - 8 * sum(0, 8192), {
      delay: 12, includeDeleteReaders: true,
    }),
  scan('scan-http-equality-deletes', equality, 61440,
    sum(0, 65536) - 16 * sum(0, 4096), {
      delay: 12, includeDeleteReaders: true,
    }),
];
if (hasLineage) {
  const rowsPerDay = 16384;
  const days = 8;
  let events = await LocalTable.create(join(root, 'daily-events'),
    schema([...baseFields, partitionField]), {
      formatVersion, durability: 'buffered', partitionSpec,
      properties: { ...properties, 'write.parquet.compression-codec': 'zstd' },
    });
  for (let day = 0; day < days; day++) {
    const rows = Array.from({ length: rowsPerDay }, (_, index) => ({
      ...baseRow(day * rowsPerDay + index), shard: day,
    }));
    events = await events.append(rows);
  }
  const eventData = events.metadataLocation;
  const recent = filter('shard', 6, 8);
  const lineage = ['id', '_row_id', '_last_updated_sequence_number'];
  const scanWhere = (id, metadata, end, predicate, options) => {
    let rows = 0;
    let checksum = 0;
    for (let row = 0; row < end; row++) {
      if (predicate(row)) {
        rows++;
        checksum += row;
      }
    }
    return scan(id, metadata, rows, checksum, options);
  };
  cases.push(
    plan('plan-local-metrics-subset', widePlan, 5120 * wideRows, 10240, {
      statsFields: ['amount', 'col12'],
    }),
    plan('plan-http-recent-partitions', eventData, 2 * rowsPerDay, 2, {
      delay: 12, filter: recent,
    }),
    scan('scan-local-full-32-files', base, 524288, sum(0, 524288)),
    scanWhere('scan-local-residual-amount', base, 524288,
      (id) => baseRow(id).amount < 20, { filter: filter('amount', 0, 20) }),
    scanWhere('scan-local-wide-filter', wideData, 32768,
      (id) => id % 13 !== 0 && (id * 6) % 4093 < 256, {
        filter: filter('col1', 0, 256), columns: ['id', 'col7', 'col12'],
      }),
    scan('scan-local-partition-lineage', shard, 4096, sum(20480, 24576), {
      columns: lineage, filter: filter('shard', 5, 6),
    }),
    scan('scan-local-deletion-vector-lineage', position, 57344,
      sum(0, 65536) - 8 * sum(0, 8192), {
        columns: lineage, includeDeleteReaders: true,
      }),
    scanWhere('scan-http-deletion-vector-filter', position, 40000,
      (id) => id >= 12000 && id % 8 !== 0,
      {
        delay: 12, filter: filter('id', 12000, 40000),
        includeDeleteReaders: true,
      }),
    scan('scan-local-zstd-events', eventData, days * rowsPerDay,
      sum(0, days * rowsPerDay), { columns: ['id', 'amount', 'shard'] }),
    scan('scan-http-recent-lineage', eventData, 2 * rowsPerDay,
      sum(6 * rowsPerDay, 8 * rowsPerDay),
      { delay: 12, columns: lineage, filter: recent }),
  );
}
assert.equal(cases.length, hasLineage ? 30 : 20);
await writeFile(join(root, 'cases.json'),
  JSON.stringify(cases, null, 2) + '\n');
