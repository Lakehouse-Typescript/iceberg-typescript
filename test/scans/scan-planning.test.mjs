import { scanArrow } from 'iceberg-typescript/arrow';
import { waitForAbort } from './scan-task-fixture.mjs';
import assert from 'node:assert/strict';
import { mkdtemp, readFile, rm, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { test } from 'node:test';
import { setImmediate as nextTick } from 'node:timers/promises';
import { parquetMetadata } from '../parquet/parquet-fixtures.mjs';
import {
  IcebergTable,
  createHttpFileIO,
  createMetadata,
  stringifyIcebergJson,
} from 'iceberg-typescript';
import { LocalTable } from 'iceberg-typescript/table';
import { encodeParquet } from 'iceberg-typescript/parquet';
import {
  iterateTaskGroups,
  planFiles,
  planTasks,
  scanColumns,
  scanRows,
  splitScanTasks,
} from 'iceberg-typescript/scan';
import { localFileIO } from 'iceberg-typescript/storage';
import { selectSnapshot } from 'iceberg-typescript/metadata';
import {
  checkedRangeReader, openRangeFile, scanRangeOpeners,
} from '../../dist/io/files/file-io.js';
import { decodeInternalAvro, encodeAvro } from '../../dist/avro/index.js';
import { encodeSingleValue } from '../../dist/metrics/index.js';
import {
  encodeManifest,
  encodeManifestList,
  FileContent,
  readManifest,
  readManifestList,
  readManifestWithSelectedMetrics,
} from '../../dist/manifests/index.js';
import { openModularParquet } from '../../dist/parquet/encryption.js';
import {
  positionSchema,
  scanRowsWithPosition,
} from '../../dist/scan/index.js';
import { loadSnapshotManifests } from
  '../../dist/manifests/snapshot-manifests.js';
import { readManifestBatches } from '../../dist/manifests/read-batches.js';
import { ScanDeleteIndex } from '../../dist/scan/planning/delete-index.js';
import {
  fixtureEncryption,
  fixtureMasterKeyId,
} from '../encryption/encryption-fixture.mjs';

const schema = {
  type: 'struct',
  'schema-id': 0,
  fields: [{ id: 1, name: 'id', type: 'long', required: true }],
};

test('skips a stale deletion vector with a different partition', () => {
  const dataPath = 'memory://table/data.parquet';
  const data = {
    file: {
      path: dataPath,
      format: 'PARQUET',
      content: FileContent.Data,
      partition: { p: 1 },
      recordCount: 1n,
      fileSize: 64n,
    },
    specId: 0,
    snapshotId: 3n,
    dataSequenceNumber: 3n,
    fileSequenceNumber: 3n,
  };
  const deletion = {
    file: {
      path: 'memory://table/deletes.puffin',
      format: 'PUFFIN',
      content: FileContent.PositionDeletes,
      referencedDataFile: dataPath,
      partition: { p: 2 },
      recordCount: 1n,
      fileSize: 64n,
    },
    specId: 0,
    snapshotId: 2n,
    dataSequenceNumber: 2n,
    fileSequenceNumber: 2n,
  };
  const index = new ScanDeleteIndex(
    new Set(),
    { type: 'struct', 'schema-id': 0, fields: [] },
    () => new Set(),
  );
  index.add(deletion);
  assert.deepEqual(index.forData(data), []);
});

test('closing a v3 Arrow scan cancels its first HTTP manifest read', async (t) => {
  const { scanArrow } = await import('iceberg-typescript/arrow');
  const directory = await mkdtemp(join(tmpdir(), 'iceberg-arrow-manifest-'));
  t.after(() => rm(directory, { recursive: true, force: true }));
  const empty = await LocalTable.create(directory, schema, {
    formatVersion: 3,
  });
  const table = await empty.append([{ id: 1n }]);
  const list = selectSnapshot(table.metadata)['manifest-list'];
  const manifest = Promise.withResolvers();
  const requests = [];
  const io = createHttpFileIO({
    retries: 0,
    resolve(location) {
      return new URL(encodeURIComponent(location), 'https://fixture.invalid');
    },
    async fetch(url, { signal }) {
      const location = decodeURIComponent(url.pathname.slice(1));
      requests.push(location);
      if (location === list) {
        return new Response(await readFile(new URL(location)));
      }
      manifest.resolve(signal);
      return new Promise((_, reject) => {
        signal.addEventListener('abort', () => reject(signal.reason), {
          once: true,
        });
      });
    },
  });
  const remote = IcebergTable.fromMetadataJson(
    stringifyIcebergJson(table.metadata), table.metadataLocation, io,
  );
  const scan = scanArrow(remote, { columns: ['id'], limit: 1 });
  const result = assert.rejects(scan.next(), { name: 'AbortError' });
  const signal = await manifest.promise;
  await scan.return();
  await result;
  assert.equal(signal.aborted, true);
  assert.equal(requests.length, 2);
  assert.equal(requests[0], list);
});

test('invalid HTTP predicates cancel early manifest-list reads', async (t) => {
  const { scanArrow } = await import('iceberg-typescript/arrow');
  const directory = await mkdtemp(join(tmpdir(), 'iceberg-invalid-plan-'));
  t.after(() => rm(directory, { recursive: true, force: true }));
  const empty = await LocalTable.create(directory, schema, {
    formatVersion: 3,
  });
  const table = await empty.append([{ id: 1n }]);
  let signal;
  const io = createHttpFileIO({
    retries: 0,
    resolve() {
      return new URL('https://fixture.invalid/manifest-list.avro');
    },
    async fetch(_, request) {
      signal = request.signal;
      return new Promise((_, reject) => {
        signal.addEventListener('abort', () => reject(signal.reason), {
          once: true,
        });
      });
    },
  });
  const remote = IcebergTable.fromMetadataJson(
    stringifyIcebergJson(table.metadata), table.metadataLocation, io,
  );
  const where = { op: 'eq', column: 'missing', value: 1 };
  await assert.rejects(remote.planFiles({ where }), /Unknown filter column/u);
  assert.equal(signal?.aborted, true);
  signal = undefined;
  const scan = scanArrow(remote, { where, columns: ['id'] });
  await assert.rejects(scan.next(), /Unknown filter column/u);
  assert.equal(signal?.aborted, true);
});

test('an HTTP v2 table handle reuses a successfully read manifest list',
  async (t) => {
    const directory = await mkdtemp(join(tmpdir(), 'iceberg-manifest-list-'));
    t.after(() => rm(directory, { recursive: true, force: true }));
    const empty = await LocalTable.create(directory, schema, {
      formatVersion: 2,
    });
    const table = await empty.append([{ id: 1n }]);
    const snapshot = selectSnapshot(table.metadata);
    const list = snapshot['manifest-list'];
    let reads = 0;
    function storage(signal) {
      return createHttpFileIO({
        signal, retries: 0,
        resolve(location) {
          return new URL(
            encodeURIComponent(location), 'https://fixture.invalid',
          );
        },
        async fetch(url) {
          const location = decodeURIComponent(url.pathname.slice(1));
          if (location === list && ++reads === 1) {
            return new Response(null, { status: 503 });
          }
          return new Response(await readFile(new URL(location)));
        },
      });
    }
    const json = stringifyIcebergJson(table.metadata);
    const open = (io) => IcebergTable.fromMetadataJson(
      json, table.metadataLocation, io,
    );
    const io = storage();
    const first = open(io);
    await assert.rejects(first.planFiles(), /503/u);
    const tasks = await first.planFiles();
    assert.equal(tasks.length, 1);
    assert.deepEqual(await first.planFiles(), tasks);
    assert.equal(reads, 2);

    assert.deepEqual(await open(io).planFiles(), tasks);
    assert.equal(reads, 3);
    await assert.rejects(first.planFiles({
      readLimits: { avroStoredBlockBytes: 1 },
    }), { icebergCode: 'DATA_SIZE_LIMIT' });
    assert.equal(reads, 4);

    const controller = new AbortController();
    const scoped = open(storage(controller.signal));
    assert.deepEqual(await scoped.planFiles(), tasks);
    controller.abort(new Error('Storage closed'));
    await assert.rejects(scoped.planFiles(), /Storage closed/u);
  },
);

for (const formatVersion of [2, 3]) {
  test(`prunes exact v${formatVersion} identity ranges across spec changes`,
    async (t) => {
      const dir = await mkdtemp(join(tmpdir(), 'iceberg-identity-range-'));
      t.after(() => rm(dir, { recursive: true, force: true }));
      const fields = [...schema.fields,
        { id: 2, name: 'region', type: 'int', required: false }];
      const partitionSpec = {
        'spec-id': 0,
        fields: [{
          'source-id': 2, 'field-id': 1000, name: 'part', transform: 'identity',
        }],
      };
      let table = await LocalTable.create(dir, { ...schema, fields }, {
        formatVersion, partitionSpec,
      });
      table = await table.append([
        { id: 1n, region: -1 }, { id: 2n, region: null },
        { id: 3n, region: 0 }, { id: 4n, region: 0x7fff_ffff },
      ]);
      const where = { op: 'and', predicates: [
        { op: 'lt', column: 'REGION', value: 0 },
        { op: 'gte', column: 'REGION', value: -1 },
      ] };
      const options = { where, caseSensitive: false, statsFields: ['id'] };
      const files = await table.planFiles(options);
      assert.deepEqual(files.map(({ file }) => file.partition.part), [-1]);
      assert.equal(files[0].residual, undefined);
      assert.deepEqual([...files[0].file.valueCounts], [[1, 1n]]);
      const scan = { where, caseSensitive: false, columns: ['id'] };
      assert.deepEqual(await Array.fromAsync(table.scan(scan)), [{ id: 1n }]);
      const atMax = await table.planFiles({
        where: { op: 'eq', column: 'region', value: 0x7fff_ffff },
      });
      assert.deepEqual(atMax.map(({ file }) => file.partition.part), [
        0x7fff_ffff,
      ]);

      table = await table.updatePartitionSpec([]);
      table = await table.append([
        { id: 5n, region: -1 }, { id: 6n, region: 0 },
      ]);
      const evolved = await table.planFiles(options);
      assert.equal(evolved.length, 2);
      const unpartitioned = evolved.find(({ specId }) => specId !== 0);
      assert.deepEqual(unpartitioned.residual, where);
      const matched = await Array.fromAsync(table.scan(scan), ({ id }) => id);
      assert.deepEqual(matched.sort(), [1n, 5n]);
    });
}

test('keeps v2 manifests with omitted partition bounds', async (t) => {
  const root = await mkdtemp(join(tmpdir(), 'iceberg-omitted-bounds-'));
  t.after(() => rm(root, { recursive: true, force: true }));
  const field = { id: 1, name: 'p', type: 'int', required: false };
  const partitionSpec = {
    'spec-id': 0,
    fields: [{
      'source-id': 1, 'field-id': 1000, name: 'part', transform: 'identity',
    }],
  };
  const where = [
    { op: 'eq', column: 'p', value: 7 },
    { op: 'in', column: 'p', values: [7, 8] },
    { op: 'not-null', column: 'p' },
    { op: 'and', predicates: [
      { op: 'gte', column: 'p', value: 7 },
      { op: 'lt', column: 'p', value: 8 },
    ] },
  ];
  const listPath = (table) =>
    new URL(selectSnapshot(table.metadata)['manifest-list']);

  for (const omitted of [[], ['lower_bound'], ['lower_bound', 'upper_bound']]) {
    const dir = join(root, String(omitted.length));
    let table = await LocalTable.create(dir, { ...schema, fields: [field] }, {
      formatVersion: 2, partitionSpec,
    });
    table = await table.append(omitted.length ? [{ p: 7 }, { p: null }] :
      [{ p: null }]);
    const path = listPath(table);
    const original = await readFile(path);
    const [manifest] = readManifestList(original);
    const expected = omitted.length ? [{ p: 7 }] : [];
    if (omitted.length) {
      const decoded = decodeInternalAvro(original);
      const writerSchema = structuredClone(decoded.schema);
      const partitionField = writerSchema.fields.find(
        ({ name }) => name === 'partitions',
      );
      const summary = partitionField.type.find(({ type }) =>
        type === 'array',
      ).items;
      summary.fields = summary.fields.filter(({ name }) =>
        !omitted.includes(name),
      );
      const header = Object.fromEntries(Object.entries(decoded.metadata)
        .filter(([key]) => !key.startsWith('avro.'))
        .map(([key, value]) => [key, value.toString('utf8')]));
      await writeFile(path, encodeAvro(
        writerSchema, [...decoded.records], header,
      ));
      table = await LocalTable.open(dir);
    }
    for (const predicate of where) {
      const options = { where: predicate };
      const files = await table.planFiles(options);
      assert.deepEqual(files.map(({ file }) => file.partition.part),
        expected.map(({ p }) => p));
      assert.deepEqual(await Array.fromAsync(table.scan(options)), expected);
    }

    table = await table.append([{ p: 9 }]);
    const rewritten = readManifestList(await readFile(listPath(table)))
      .find((entry) => entry.path === manifest.path);
    assert.ok(rewritten);
    assert.deepEqual(rewritten.partitions, omitted.length
      ? null : manifest.partitions);
    assert.deepEqual(await Array.fromAsync(table.scan({ where: where[0] })),
      expected);
  }
});

async function replaceManifest(table, rewrite) {
  const metadata = structuredClone(table.metadata);
  const snapshot = selectSnapshot(metadata);
  const list = new URL(snapshot['manifest-list']);
  const [manifest] = readManifestList(await readFile(list));
  const path = new URL(manifest.path);
  const decoded = decodeInternalAvro(await readFile(path));
  const writerSchema = structuredClone(decoded.schema);
  const entries = [...decoded.records];
  const changes = rewrite(writerSchema, entries);
  const header = Object.fromEntries(Object.entries(decoded.metadata)
    .filter(([key]) => !key.startsWith('avro.'))
    .map(([key, value]) => [key, value.toString('utf8')]));
  const bytes = encodeAvro(writerSchema, entries, header);
  await writeFile(path, bytes);
  await writeFile(list, encodeManifestList(
    metadata['format-version'], snapshot['snapshot-id'], undefined,
    snapshot['sequence-number'],
    [{ ...manifest, ...changes, length: BigInt(bytes.length) }],
    snapshot['first-row-id'],
  ));
  return LocalTable.open(table.directory);
}

test('scans legacy v2 existing entries with unknown file sequence', async (
  t,
) => {
  const directory = await mkdtemp(join(tmpdir(), 'iceberg-v2-sequence-'));
  t.after(() => rm(directory, { recursive: true, force: true }));
  const initial = await LocalTable.create(directory, schema, {
    formatVersion: 2,
  });
  const table = await replaceManifest(await initial.append([{ id: 7n }]), (
    writerSchema,
    [entry],
  ) => {
    writerSchema.fields = writerSchema.fields.filter(
      ({ name }) => name !== 'file_sequence_number',
    );
    delete entry.file_sequence_number;
    entry.status = 0;
    entry.sequence_number = 1n;
    return {
      addedFilesCount: 0,
      addedRowsCount: 0n,
      existingFilesCount: 1,
      existingRowsCount: 1n,
    };
  });
  const [task] = await table.planFiles();
  assert.equal(task.dataSequenceNumber, 1n);
  assert.equal(task.fileSequenceNumber, null);
  assert.deepEqual(await Array.fromAsync(table.scan()), [{ id: 7n }]);
});

test('projected v2 file pruning preserves validation and scan metrics', async (
  t,
) => {
  const directory = await mkdtemp(join(tmpdir(), 'iceberg-v2-int-bounds-'));
  t.after(() => rm(directory, { recursive: true, force: true }));
  const initial = await LocalTable.create(directory, {
    ...schema, fields: [{ ...schema.fields[0], type: 'int' }],
  }, { formatVersion: 2 });
  const written = await initial.append([{ id: 1 }, { id: 7 }], {
    maxRowsPerFile: 1,
  });
  const where = { op: 'eq', column: 'id', value: 7 };
  const reports = [];
  const [task] = await written.planFiles({
    where,
    statsFields: [],
    metricsReporter: (report) => { reports.push(report); },
  });
  assert.equal(task.file.lowerBounds, undefined);
  assert.equal(reports[0].skippedDataFiles, 1);
  assert.equal(reports[0].resultDataFiles, 1);
  assert.deepEqual(await Array.fromAsync(written.scan({ where })), [{ id: 7 }]);

  const malformed = await replaceManifest(written, (_, entries) => {
    const rejected = entries.find(({ data_file: file }) =>
      Buffer.from(file.lower_bounds[0].value).readInt32LE() === 1,
    );
    rejected.data_file.split_offsets = [-1n];
  });
  await assert.rejects(
    malformed.planFiles({ where, statsFields: [] }), /Negative split offset/,
  );
});

test('v3 pruning counts inherited rows and skips explicitly assigned IDs',
  async (t) => {
    const directory = await mkdtemp(join(tmpdir(), 'iceberg-v3-int-bounds-'));
    t.after(() => rm(directory, { recursive: true, force: true }));
    const initial = await LocalTable.create(directory, {
      ...schema, fields: [{ ...schema.fields[0], type: 'int' }],
    }, { formatVersion: 3 });
    const written = await initial.append([{ id: 1 }, { id: 2 }, { id: 7 }], {
      maxRowsPerFile: 1,
    });
    const table = await replaceManifest(written, (_, entries) => {
      const matching = entries.find(({ data_file: file }) =>
        Buffer.from(file.lower_bounds[0].value).readInt32LE() === 7);
      const first = entries.find((entry) => entry !== matching);
      first.data_file.first_row_id = 2n;
      entries.splice(entries.indexOf(matching), 1);
      entries.push(matching);
    });
    const where = { op: 'eq', column: 'id', value: 7 };
    const reports = [];
    const [task] = await table.planFiles({
      where, statsFields: [],
      metricsReporter: (report) => { reports.push(report); },
    });
    assert.equal(task.file.firstRowId, 1n);
    assert.equal(reports[0].skippedDataFiles, 2);
    const rows = await Array.fromAsync(table.scan({ where, lineage: true }));
    assert.deepEqual(rows,
      [{ id: 7, _row_id: 1n, _last_updated_sequence_number: 1n }]);
  });

test('an empty metrics projection omits per-column maps', async (t) => {
  const directory = await mkdtemp(join(tmpdir(), 'iceberg-empty-stats-'));
  t.after(() => rm(directory, { recursive: true, force: true }));
  const initial = await LocalTable.create(directory, schema, {
    formatVersion: 2,
  });
  const table = await initial.append([{ id: 1n }, { id: 2n }], {
    maxRowsPerFile: 1,
  });
  const [{ file: first }, { file: second }] = await table.planFiles({
    statsFields: [],
  });
  for (const file of [first, second]) {
    for (const field of [
      'columnSizes', 'valueCounts', 'nullCounts', 'nanCounts',
      'lowerBounds', 'upperBounds',
    ]) {
      assert.equal(Object.hasOwn(file, field), false);
    }
  }
});

test('rechecks projected manifest bytes and copies cached files', async (t) => {
  const directory = await mkdtemp(join(tmpdir(), 'iceberg-projected-cache-'));
  t.after(() => rm(directory, { recursive: true, force: true }));
  const initial = await LocalTable.create(directory, schema, {
    formatVersion: 2,
  });
  const written = await initial.append([{ id: 1n }, { id: 2n }], {
    maxRowsPerFile: 1,
  });
  const table = await replaceManifest(written, (_, [entry]) => {
    entry.data_file.value_counts = null;
  });
  const options = { statsFields: ['id'] };
  const first = await table.planFiles(options);
  assert.equal(first[0].file.valueCounts, null);
  const [, { file }] = await table.planFiles(options);
  file.valueCounts.set(1, 42n);
  file.partition.extra = 1;
  file.splitOffsets.push(42n);
  const latest = await table.planFiles(options);
  assert.deepEqual(latest, first);
  assert.notEqual(latest[1].file.valueCounts, file.valueCounts);

  const snapshot = selectSnapshot(table.metadata);
  const [manifest] = readManifestList(
    await readFile(new URL(snapshot['manifest-list'])),
  );
  const location = new URL(manifest.path);
  const bytes = await readFile(location);
  bytes[bytes.length - 1] ^= 1;
  await writeFile(location, bytes);
  await assert.rejects(table.planFiles(options), /Invalid Avro sync marker/);
});

test('keeps repeated projected metrics independent across files', async (t) => {
  const directory = await mkdtemp(join(tmpdir(), 'iceberg-shared-metrics-'));
  t.after(() => rm(directory, { recursive: true, force: true }));
  const fields = Array.from({ length: 8 }, (_, index) => ({
    id: index + 1, name: `column_${index}`, type: 'int', required: true,
  }));
  const table = await LocalTable.create(directory, { ...schema, fields }, {
    formatVersion: 2,
  });
  const row = Object.fromEntries(fields.map(({ name, id }) => [name, id]));
  const written = await table.append([row, row, row], { maxRowsPerFile: 1 });
  const options = { statsFields: fields.map(({ name }) => name) };
  const tasks = await written.planFiles(options);
  assert.equal(tasks.length, 3);
  const [first, second, third] = tasks.map(({ file }) => file);
  assert.equal(
    typeof Object.getOwnPropertyDescriptor(third, 'lowerBounds').get,
    'function',
  );
  Object.freeze(third);
  assert.deepEqual(second.lowerBounds, first.lowerBounds);
  assert.deepEqual(second.valueCounts, first.valueCounts);
  assert.equal(second.valueCounts, second.valueCounts);
  second.lowerBounds.get(1).fill(0);
  second.valueCounts.set(1, 99n);
  assert.deepEqual(third.lowerBounds.get(1), first.lowerBounds.get(1));
  assert.equal(third.valueCounts.get(1), 1n);
  assert.throws(() => { third.valueCounts = new Map(); }, TypeError);
  const narrow = await written.planFiles({
    statsFields: [fields[0].name, fields[1].name],
  });
  const [left, right, last] = narrow.map(({ file }) => file);
  assert.deepEqual([...last.lowerBounds.keys()], [1, 2]);
  right.lowerBounds.get(1).fill(0);
  right.valueCounts.set(1, 99n);
  assert.deepEqual(last.lowerBounds, left.lowerBounds);
  assert.equal(last.valueCounts.get(1), 1n);
  await assert.rejects(written.planFiles({
    ...options, readLimits: { avroCollectionItems: 4 },
  }), { icebergCode: 'DATA_SIZE_LIMIT' });
});

for (const formatVersion of [2, 3]) {
  test(`v${formatVersion} scans keep files with inverted bounds`, async (t) => {
    const dir = await mkdtemp(join(tmpdir(), 'iceberg-inverted-bounds-'));
    t.after(() => rm(dir, { recursive: true, force: true }));
    const fields = [
      { id: 1, name: 'id', type: 'int', required: true },
      { id: 2, name: 'label', type: 'string', required: true },
    ];
    const initial = await LocalTable.create(dir, { ...schema, fields }, {
      formatVersion,
    });
    const target = { id: 7, label: 'seven' };
    const written = await initial.append([target, { id: 30, label: 'thirty' }],
      { maxRowsPerFile: 1, format: 'avro' });
    const table = await replaceManifest(written, (_, entries) => {
      const file = entries.find(({ data_file: file }) =>
        Buffer.from(file.lower_bounds[0].value).readInt32LE() === 7).data_file;
      for (const [key, type, low, high] of [
        [1, 'int', 9, 1], [2, 'string', 'z', 'a'],
      ]) {
        file.lower_bounds.find((b) => b.key === key).value =
          encodeSingleValue(type, low);
        file.upper_bounds.find((b) => b.key === key).value =
          encodeSingleValue(type, high);
      }
    });
    for (const where of [
      { op: 'eq', column: 'id', value: 7 },
      { op: 'in', column: 'id', values: [0, 1, 2, 3, 4, 5, 6, 7] },
      { op: 'eq', column: 'label', value: 'seven' },
      { op: 'starts-with', column: 'label', value: 'sev' },
    ]) {
      const tasks = await table.planFiles({ where, statsFields: [] });
      assert.equal(tasks.length, 1);
      assert.deepEqual(await Array.fromAsync(table.scan({}, tasks)), [target]);
      assert.deepEqual(await Array.fromAsync(table.scan({ where })), [target]);
      assert.equal(await table.countRows({ where }), 1n);
    }
  });
}

test('ignores legacy NaN manifest bounds on floating columns', async (t) => {
  for (const type of ['float', 'double']) {
    const directory = await mkdtemp(join(tmpdir(), 'iceberg-nan-bounds-'));
    t.after(() => rm(directory, { recursive: true, force: true }));
    const floating = { ...schema, fields: [{ ...schema.fields[0], type }] };
    const initial = await LocalTable.create(directory, floating, {
      formatVersion: 2,
    });
    const written = await initial.append([{ id: NaN }, { id: 5 }]);
    const table = await replaceManifest(written, (_, [entry]) => {
      entry.data_file.lower_bounds[0].value = encodeSingleValue(type, NaN);
      entry.data_file.upper_bounds[0].value = encodeSingleValue(type, NaN);
    });
    const where = { op: 'eq', column: 'id', value: 5 };
    assert.deepEqual(await Array.fromAsync(table.scan({ where })), [{ id: 5 }]);
    assert.equal(await table.countRows({ where }), 1n);
  }
});

test('streams large position deletes for row, column, and count scans', async (
  t,
) => {
  const directory = await mkdtemp(join(tmpdir(), 'iceberg-large-deletes-'));
  t.after(() => rm(directory, { recursive: true, force: true }));
  const total = 65_544;
  const definition = {
    ...schema,
    fields: [
      ...schema.fields,
      { id: 2, name: 'payload', type: 'string', required: true },
    ],
  };
  const initial = await LocalTable.create(directory, definition, {
    formatVersion: 2,
    properties: {
      'write.parquet.row-group-size-bytes': '524288',
      'write.parquet.page-row-limit': '512',
      'write.parquet.row-group-size-track-uncompressed': 'true',
      'write.parquet.compression-codec': 'uncompressed',
      'parquet.enable.dictionary': 'false',
    },
  });
  const base = await initial.append(Array.from(
    { length: total },
    (_, id) => ({
      id: BigInt(id),
      payload: String(id * 10_055_053).padEnd(48, 'x'),
    }),
  ));
  const [{ file: { path } }] = await base.planFiles();
  const survivors = new Set([20n, 8192n, 65_543n]);
  function* positions() {
    for (let position = 0n; position < total; position++) {
      if (!survivors.has(position)) {
        yield { path, position };
      }
    }
  }
  const small = await base.deletePositions([
    { path, position: 20n }, { path, position: 21n },
  ]);
  const table = await small.deletePositions(positions());
  const expected = [{ id: 8192n }, { id: 65_543n }];
  const projection = { columns: ['id'] };
  assert.equal(await table.countRows(), 2n);
  assert.deepEqual(await Array.fromAsync(table.scan(projection)), expected);
  const splits = splitScanTasks(await table.planFiles(), 1n);
  assert.ok(splits.length > 1);
  assert.deepEqual(
    await Array.fromAsync(table.scan(projection, splits)), expected,
  );
  const where = { op: 'gte', column: 'id', value: 8192n };
  assert.equal(await table.countRows({ where }), 2n);
  const columns = await Array.fromAsync(
    table.scanColumns({ ...projection, batchSize: 1, where }),
  );
  assert.deepEqual(columns.map((batch) => batch.columns.id[0]), [
    8192n, 65_543n,
  ]);
  const first = await Array.fromAsync(table.scan({ ...projection, limit: 1 }));
  assert.deepEqual(first, [{ id: 8192n }]);
  const deleted = {
    columns: ['id', '_deleted'],
    where: { op: 'eq', column: 'id', value: 21n },
  };
  assert.deepEqual(await Array.fromAsync(table.scan(deleted)), [
    { id: 21n, _deleted: true },
  ]);
});

test('enforces Avro limits when planning with warm manifest caches', async (
  t,
) => {
  const directory = await mkdtemp(join(tmpdir(), 'iceberg-manifest-limits-'));
  t.after(() => rm(directory, { recursive: true, force: true }));
  const initial = await LocalTable.create(directory, schema);
  const first = await initial.append(
    [{ id: 1n }, { id: 2n }],
    { maxRowsPerFile: 1 },
  );
  const firstSnapshot = first.metadata['current-snapshot-id'];
  const strict = { readLimits: { avroBlockRecords: 1 } };
  const exact = { readLimits: { avroBlockRecords: 2 } };
  const exceedsOne = {
    icebergCode: 'DATA_SIZE_LIMIT',
    limitName: 'avroBlockRecords',
    message: /Avro block record count limit exceeded \(2 records,/,
  };
  assert.equal((await first.planFiles()).length, 2);
  assert.equal((await Array.fromAsync(first.scan())).length, 2);
  await assert.rejects(first.planFiles(strict), exceedsOne);
  await assert.rejects(
    first.planFiles({ ...strict, statsFields: [] }),
    exceedsOne,
  );
  await assert.rejects(first.scan(strict).next(), exceedsOne);
  await assert.rejects(first.iterateTaskGroups(strict).next(), exceedsOne);
  await assert.rejects(
    first.planAppendFiles({ ...strict, fromSnapshotInclusive: firstSnapshot }),
    exceedsOne,
  );
  assert.equal((await first.planFiles(exact)).length, 2);
  assert.equal((await Array.fromAsync(first.scan(exact))).length, 2);

  const latest = await first.append([{ id: 3n }]);
  assert.equal(await latest.countRows(), 3n);
  await assert.rejects(latest.countRows(strict), exceedsOne);
  assert.equal(await latest.countRows(exact), 3n);
});

test('enforces Avro limits after decrypting a manifest list', async (t) => {
  const directory = await mkdtemp(join(tmpdir(), 'iceberg-avro-encrypted-'));
  t.after(() => rm(directory, { recursive: true, force: true }));
  const encryption = fixtureEncryption;
  const initial = await LocalTable.create(directory, schema, {
    formatVersion: 3,
    properties: { 'encryption.key-id': fixtureMasterKeyId },
  });
  const first = await initial.append([{ id: 1n }], { encryption });
  const latest = await first.append([{ id: 2n }], { encryption });
  await assert.rejects(
    latest.planFiles({ encryption, readLimits: { avroBlockRecords: 1 } }),
    { icebergCode: 'DATA_SIZE_LIMIT' },
  );
  const tasks = await latest.planFiles({
    encryption,
    readLimits: { avroBlockRecords: 2 },
  });
  assert.equal(tasks.length, 2);
});

test('rejects task context from another snapshot or filter', async (t) => {
  const directory = await mkdtemp(join(tmpdir(), 'iceberg-scan-context-'));
  t.after(() => rm(directory, { recursive: true, force: true }));
  const initial = await LocalTable.create(directory, schema);
  const first = await initial.append([{ id: 1n }]);
  const latest = await first.append([{ id: 2n }]);
  const snapshotId = first.metadata['current-snapshot-id'];
  const tasks = await latest.planFiles({ snapshotId });
  await assert.rejects(
    Array.fromAsync(latest.scan({}, splitScanTasks(tasks, 1n))),
    /different snapshot/,
  );
  await assert.rejects(
    Array.fromAsync(latest.scan({}, await initial.planFiles())),
    /different table metadata/,
  );
  assert.deepEqual(await Array.fromAsync(latest.scan({ snapshotId }, tasks)), [
    { id: 1n },
  ]);

  const where = { op: 'eq', column: 'id', value: 1n };
  for await (const group of latest.iterateTaskGroups({ where })) {
    await assert.rejects(
      Array.fromAsync(latest.scan({ where: { ...where, value: 2n } }, group)),
      /different filter/,
    );
    assert.deepEqual(await Array.fromAsync(latest.scan({ where }, group)), [
      { id: 1n },
    ]);
  }
});

test(
  'keeps full file metrics available after scans that omit metric maps',
  async (t) => {
    const directory = await mkdtemp(
      join(tmpdir(), 'iceberg-projected-manifest-'),
    );
    t.after(() => rm(directory, { recursive: true, force: true }));
    const table = await LocalTable.create(directory, schema, {
      formatVersion: 2,
    });
    await table.append([{ id: 1n }, { id: 4n }]);
    const fresh = await LocalTable.open(directory);
    for (let attempt = 0; attempt < 3; attempt++) {
      assert.deepEqual(await Array.fromAsync(fresh.scan()), [
        { id: 1n },
        { id: 4n },
      ]);
    }
    const [task] = await fresh.planFiles();
    assert.equal(task.file.valueCounts.get(1), 2n);
    assert.equal(task.file.lowerBounds.get(1).readBigInt64LE(), 1n);
    assert.deepEqual(
      await Array.fromAsync(
        fresh.scan({ where: { op: 'gte', column: 'id', value: 4n } }),
      ),
      [{ id: 4n }],
    );
  },
);

test(
  'projects exact signed-64-bit manifest metrics and ignores invalid counts',
  () => {
    const spec = { 'spec-id': 0, fields: [] };
    const snapshotId = 9n;
    const descriptor = {
      path: 'manifest.avro',
      length: 0n,
      partitionSpecId: 0,
      content: 0,
      sequenceNumber: 1n,
      minSequenceNumber: 1n,
      snapshotId,
      addedFilesCount: 1,
      existingFilesCount: 0,
      deletedFilesCount: 0,
      addedRowsCount: 1n,
      existingRowsCount: 0n,
      deletedRowsCount: 0n,
      partitions: [],
      keyMetadata: null,
      firstRowId: null,
    };
    const data = {
      path: 'file:///table/data.parquet',
      format: 'PARQUET',
      content: 0,
      partition: {},
      recordCount: 1n,
      fileSize: 1n,
    };
    const options = { version: 2, schema, spec, content: 0 };
    const encode = (counts) =>
      encodeManifest(options, [
        {
          status: 1,
          snapshotId,
          dataSequenceNumber: 1n,
          fileSequenceNumber: 1n,
          file: { ...data, valueCounts: counts },
        },
      ]);
    const large = 9_223_372_036_854_775_807n;
    const bytes = encode(
      new Map([
        [1, large],
        [2, 42n],
      ]),
    );
    const [entry] = readManifestWithSelectedMetrics(
      bytes,
      descriptor,
      spec,
      new Set([1]),
    );
    assert.deepEqual(entry.file.valueCounts, new Map([[1, large]]));
    const invalid = encode(
      new Map([
        [1, large],
        [2, -1n],
      ]),
    );
    for (const fields of [new Set([1]), new Set([1, 2])]) {
      const [valid] = readManifestWithSelectedMetrics(
        invalid, descriptor, spec, fields,
      );
      assert.deepEqual(valid.file.valueCounts, new Map([[1, large]]));
    }
  },
);

test(
  'local planners return partition residuals and project only requested column statistics',
  async (t) => {
    const directory = await mkdtemp(join(tmpdir(), 'iceberg-plan-residuals-'));
    t.after(() => rm(directory, { recursive: true, force: true }));
    const fields = [
      ...schema.fields,
      { id: 2, name: 'region', type: 'string', required: true },
      { id: 3, name: 'payload', type: 'string', required: false },
    ];
    const partitionSpec = {
      'spec-id': 0,
      fields: [
        {
          'source-id': 2,
          'field-id': 1000,
          name: 'region',
          transform: 'identity',
        },
      ],
    };
    let table = await LocalTable.create(
      directory,
      { ...schema, fields },
      { formatVersion: 2, partitionSpec },
    );
    await assert.rejects(
      table.planFiles({ statsFields: ['missing'] }),
      /Unknown statistics column missing/,
    );
    table = await table.append([
      { id: 1n, region: 'west', payload: 'visible' },
      { id: 2n, region: 'west', payload: null },
      { id: 3n, region: 'east', payload: 'reject' },
      { id: 4n, region: 'east', payload: 'visible' },
    ]);
    const id = { op: 'gt', column: 'id', value: 2n };
    const payload = { op: 'neq', column: 'payload', value: 'reject' };
    const where = {
      op: 'and',
      predicates: [
        {
          op: 'or',
          predicates: [{ op: 'eq', column: 'region', value: 'west' }, id],
        },
        payload,
      ],
    };
    const options = { where, statsFields: ['PAYLOAD'], caseSensitive: false };
    const byRegion = (tasks) =>
      Object.fromEntries(
        tasks.map((task) => [task.file.partition.region, task.residual]),
      );
    const expected = {
      west: payload,
      east: { op: 'and', predicates: [id, payload] },
    };
    const tasks = await table.planFiles(options);
    assert.deepEqual(byRegion(tasks), expected);
    assert.deepEqual(
      byRegion((await table.planTasks(options)).flat()),
      expected,
    );
    assert.deepEqual(
      byRegion(
        (await Array.fromAsync(table.iterateTaskGroups(options))).flat(),
      ),
      expected,
    );
    for (const { file } of tasks) {
      for (const key of [
        'valueCounts',
        'nullCounts',
        'lowerBounds',
        'upperBounds',
      ]) {
        assert.deepEqual([...file[key].keys()], [3]);
      }
    }
    const [plain] = await table.planFiles();
    assert.deepEqual([...plain.file.valueCounts.keys()].toSorted(), [1, 2, 3]);
    const reopened = await LocalTable.open(directory);
    const [selected] = await reopened.planFiles({
      statsFields: ['PAYLOAD'],
      caseSensitive: false,
    });
    assert.deepEqual([...selected.file.valueCounts], [[3, 2n]]);
    selected.file.lowerBounds.get(3).fill(0);
    const [again] = await reopened.planFiles({ statsFields: ['payload'] });
    assert.equal(
      again.file.lowerBounds.get(3).every((byte) => byte === 0),
      false,
    );
    const [full] = await reopened.planFiles();
    assert.deepEqual([...full.file.valueCounts.keys()].toSorted(), [1, 2, 3]);
    assert.ok(
      (await reopened.planFiles({ statsFields: [] })).every(
        (task) => task.file.valueCounts === undefined,
      ),
    );
    const ignored = await table.planFiles({
      ...options,
      ignoreResiduals: true,
      statsFields: [],
    });
    assert.equal(ignored.length, tasks.length);
    assert.ok(
      ignored.every(
        (task) =>
          task.residual === undefined && task.file.valueCounts === undefined,
      ),
    );
    const rows = await Array.fromAsync(
      table.scan({ columns: ['id'] }, tasks),
      (row) => row.id,
    );
    assert.deepEqual(rows.toSorted(), [1n, 2n, 4n]);
    const [complete] = await table.planFiles({
      where: { op: 'eq', column: 'region', value: 'west' },
    });
    assert.equal(complete.residual, undefined);

    let calls = 0;
    const expression = {
      op: 'eq',
      left: {
        type: 'apply',
        function: { identifier: ['example', 'identity'] },
        arguments: [{ type: 'reference', id: 1 }],
      },
      right: { type: 'literal', value: 4n },
    };
    const functions = () => ({
      type: 'long',
      evaluate: (value) => {
        calls++;
        return value;
      },
    });
    const scan = { where: expression, functions, columns: ['id'] };
    const expressionTasks = await table.planFiles(scan);
    assert.deepEqual(await Array.fromAsync(table.scan(scan, expressionTasks)), [
      { id: 4n },
    ]);
    assert.equal(calls, 4);

    table = await table.updatePartitionSpec([
      { 'source-id': 1, name: 'range', transform: 'truncate[8]' },
    ]);
    table = await table.append([
      { id: 16n, region: 'south', payload: 'yes' },
      { id: 19n, region: 'south', payload: null },
    ]);
    const [strict] = await table.planFiles({
      where: { op: 'gte', column: 'id', value: 16n },
    });
    assert.equal(strict.residual, undefined);
  },
);

test(
  'sequence indexing keeps delete precedence and order for large candidate groups',
  async () => {
    const root = 'memory://sequence-index';
    const listPath = root + '/list.avro';
    const snapshot = {
      'snapshot-id': 7n,
      'sequence-number': 31n,
      'timestamp-ms': 1,
      'schema-id': 0,
      'manifest-list': listPath,
    };
    const spec = { 'spec-id': 0, fields: [] };
    const metadata = {
      ...createMetadata(root, schema, { formatVersion: 2 }),
      snapshots: [snapshot],
      'current-snapshot-id': 7n,
    };
    const entry = (name, sequence, content) => ({
      status: 1,
      snapshotId: 7n,
      dataSequenceNumber: BigInt(sequence),
      fileSequenceNumber: BigInt(sequence),
      file: {
        path: root + '/' + name,
        format: 'AVRO',
        content,
        partition: {},
        recordCount: 1n,
        fileSize: 1n,
        ...(content === 2 && { equalityIds: [1] }),
      },
    });
    const data = [
      entry('old', 1, 0),
      entry('recent', 24, 0),
      entry('new', 31, 0),
    ];
    const deleteOrder = Array.from(
      { length: 24 },
      (_, index) => ((index * 7) % 24) + 2,
    );
    const deletes = deleteOrder.flatMap((sequence) => [
      entry('p' + sequence, sequence, 1),
      entry('e' + sequence, sequence, 2),
    ]);
    const payloads = new Map();
    const manifests = [data, deletes].map((entries, content) => {
      const bytes = encodeManifest(
        { version: 2, schema, spec, content },
        entries,
      );
      const path = root + '/' + content + '.avro';
      payloads.set(path, bytes);
      return {
        path,
        length: BigInt(bytes.byteLength),
        partitionSpecId: 0,
        content,
        sequenceNumber: 31n,
        minSequenceNumber: 1n,
        snapshotId: 7n,
        addedFilesCount: entries.length,
        existingFilesCount: 0,
        deletedFilesCount: 0,
        addedRowsCount: BigInt(entries.length),
        existingRowsCount: 0n,
        deletedRowsCount: 0n,
        partitions: null,
        keyMetadata: null,
        firstRowId: null,
      };
    });
    payloads.set(
      listPath,
      encodeManifestList(2, 7n, undefined, 31n, manifests),
    );
    const tasks = await planFiles(
      {
        async read(path) {
          return payloads.get(path);
        },
      },
      metadata,
    );
    assert.deepEqual(
      tasks.map(({ deletes }) => deletes.map(({ file }) => file.path)),
      [1, 24, 31].map((sequence) => [
        ...deleteOrder.filter((n) => n > sequence).map((n) => root + '/e' + n),
        ...deleteOrder.filter((n) => n >= sequence).map((n) => root + '/p' + n),
      ]),
    );
  },
);

test(
  'prunes shared Parquet position deletes for all planned paths and isolates cached selections',
  async () => {
    const root = 's3://bucket/position-delete';
    const names = Array.from(
      { length: 128 },
      (_, index) => root + '/' + String(index).padStart(4, '0') + '.parquet',
    );
    const deleted = names.flatMap((filePath, index) =>
      Array.from({ length: 256 }, (_, position) => ({
        file_path: filePath,
        pos: BigInt(position * 2 + (index % 2)),
      })),
    );
    const deleteBytes = Buffer.from(
      encodeParquet(positionSchema, deleted, {
        'write.parquet.row-group-size-bytes': '24000',
        'write.parquet.compression-codec': 'uncompressed',
      }),
    );
    const deletePath = root + '/shared.parquet';
    const deletion = {
      file: {
        path: deletePath,
        format: 'PARQUET',
        content: 1,
        partition: {},
        recordCount: BigInt(deleted.length),
        fileSize: BigInt(deleteBytes.length),
      },
    };
    const data = Array.from({ length: 512 }, (_, index) => ({
      id: BigInt(index + 1),
    }));
    const evens = data.filter(({ id }) => id % 2n === 0n);
    const odds = data.filter(({ id }) => id % 2n === 1n);
    const part = encodeParquet(schema, data);
    let deleteBytesRead = 0;
    let deleteOpened = 0;
    const io = {
      async read(path) {
        assert.notEqual(path, deletePath);
        return part;
      },
    };
    scanRangeOpeners.set(io, async (path) => {
      if (path !== deletePath) {
        return;
      }
      deleteOpened++;
      return {
        size: deleteBytes.length,
        fingerprint: 'fixture',
        async read(offset, length) {
          deleteBytesRead += length;
          return deleteBytes.subarray(offset, offset + length);
        },
        async close() {},
      };
    });
    const snapshot = {
      'snapshot-id': 7n,
      'sequence-number': 1n,
      'timestamp-ms': 1,
      'schema-id': 0,
      'manifest-list': root + '/unused',
    };
    const metadata = {
      ...createMetadata(root, schema, { formatVersion: 2 }),
      snapshots: [snapshot],
      'current-snapshot-id': 7n,
    };
    const run = (indexes) =>
      Array.fromAsync(
        scanRows(
          io,
          metadata,
          { fileConcurrency: 2 },
          indexes.map((index) => ({
            file: {
              path: names[index],
              format: 'PARQUET',
              content: 0,
              partition: {},
              recordCount: BigInt(data.length),
              fileSize: BigInt(part.length),
            },
            specId: 0,
            snapshotId: 7n,
            dataSequenceNumber: 1n,
            fileSequenceNumber: 1n,
            deletes: [deletion],
          })),
        ),
      );
    assert.deepEqual(await run([24, 25]), [...evens, ...odds]);
    assert.equal(deleteOpened, 1);
    assert.ok(deleteBytesRead > 0 && deleteBytesRead < deleteBytes.length);
    deleteBytesRead = 0;
    assert.deepEqual(await run([24, 25]), [...evens, ...odds]);
    assert.equal(deleteBytesRead, 0);
    assert.deepEqual(await run([99]), odds);
    assert.ok(deleteBytesRead > 0);
  },
);

test(
  'uses the current integer range when a local scan predicate changes',
  async (t) => {
    const directory = await mkdtemp(join(tmpdir(), 'iceberg-local-range-'));
    t.after(() => rm(directory, { recursive: true, force: true }));
    const created = await LocalTable.create(directory, {
      type: 'struct',
      'schema-id': 0,
      fields: [{ id: 1, name: 'id', type: 'int', required: true }],
    });
    const first = await created.append([{ id: 1 }, { id: 2 }]);
    const written = await first.append([{ id: 9 }, { id: 10 }]);
    const table = await IcebergTable.fromMetadata(written.metadataLocation);
    const where = { op: 'gte', column: 'id', value: 9 };
    const ids = async () => (await Array.fromAsync(
      table.scan({ where }), ({ id }) => id,
    )).sort((left, right) => left - right);

    assert.deepEqual(await ids(), [9, 10]);
    where.value = 2;
    assert.deepEqual(await ids(), [2, 9, 10]);
    Object.defineProperty(where, 'value', { get: () => 1 });
    assert.deepEqual(await ids(), [1, 2, 9, 10]);
  },
);

test(
  'reuses local scan manifests without sharing mutable plans between callers',
  async (t) => {
    const directory = await mkdtemp(join(tmpdir(), 'iceberg-manifest-cache-'));
    t.after(() => rm(directory, { recursive: true, force: true }));
    let table = await LocalTable.create(directory, schema, {
      formatVersion: 3,
      properties: {
        'commit.manifest-merge.enabled': 'false',
      },
    });
    table = await table.append([{ id: 1n }, { id: 2n }]);
    const snapshotId = table.metadata['current-snapshot-id'];
    table = await table.append([{ id: 4n }, { id: 5n }]);
    const opened = await IcebergTable.fromMetadata(table.metadataLocation);
    const read = localFileIO.read;
    const requests = [];
    let failed = false;
    t.mock.method(localFileIO, 'read', (path, signal) => {
      if (!failed && path.endsWith('-m0.avro')) {
        failed = true;
        return Promise.reject(new Error('transient manifest read failure'));
      }
      requests.push(path);
      return read(path, signal);
    });
    await assert.rejects(opened.planFiles(), /transient manifest read failure/);
    const cold = await opened.planFiles();
    const coldBound = cold[0].file.lowerBounds.get(1);
    const coldValue = coldBound.readBigInt64LE();
    coldBound.fill(0);
    cold[0].file.valueCounts.clear();
    const first = await opened.planFiles();
    assert.equal(first.length, 2);
    const range = first[0].file.lowerBounds.get(1);
    assert.ok(Buffer.isBuffer(range));
    const pristine = range.readBigInt64LE();
    assert.equal(pristine, coldValue);
    assert.equal(first[0].file.valueCounts.get(1), 2n);
    first[0].file.path = 'changed by the caller';
    first[0].file.lowerBounds.get(1).fill(0);
    first[0].file.valueCounts.clear();
    first[0].file.splitOffsets.push(123n);
    first[0].deletes.push({ file: first[1].file });
    requests.length = 0;
    const next = await opened.planFiles();
    assert.equal(next[0].file.lowerBounds.get(1).readBigInt64LE(), pristine);
    assert.equal(next[0].file.valueCounts.get(1), 2n);
    assert.deepEqual(next[0].deletes, []);
    assert.ok(!next[0].file.splitOffsets.includes(123n));
    assert.ok(next[0].file.path.endsWith('.parquet'));
    assert.equal(await opened.countRows(), 4n);
    const where = { op: 'gte', column: 'id', value: 4n };
    assert.deepEqual(
      await opened.planFiles({ where }),
      next
        .filter(({ file }) => file.lowerBounds.get(1).readBigInt64LE() === 4n)
        .map((task) => ({
          ...task,
          residual: where,
          scanContext: { ...task.scanContext, where },
        })),
    );
    assert.deepEqual(requests, []);

    const scanIds = async (options) =>
      (
        await Array.fromAsync(
          opened.scan({ columns: ['id'], ...options }),
          (row) => Number(row.id),
        )
      ).sort((a, b) => a - b);
    for (let attempt = 0; attempt < 4; attempt++) {
      assert.deepEqual(await scanIds({ fileConcurrency: 2 }), [1, 2, 4, 5]);
      assert.deepEqual(
        await scanIds({ snapshotId, fileConcurrency: 2 }),
        [1, 2],
      );
    }
    const publicPlan = await opened.planFiles();
    publicPlan[0].file.path = 'changed after warming the scan plan';
    publicPlan.length = 0;
    assert.deepEqual(await scanIds({ fileConcurrency: 2 }), [1, 2, 4, 5]);
    assert.deepEqual(await scanIds({ snapshotId }), [1, 2]);
    assert.deepEqual(
      await scanIds({ where: { op: 'gte', column: 'id', value: 4n } }),
      [4, 5],
    );

    const abort = new AbortController();
    const reason = new Error('stop cached planning');
    abort.abort(reason);
    await assert.rejects(
      opened.scanColumns({ signal: abort.signal }).next(),
      (error) => error === reason,
    );
    assert.equal(await opened.countRows({ snapshotId }), 2n);
    assert.equal(await opened.countRows(), 4n);

    const custom = await IcebergTable.fromMetadata(table.metadataLocation, {
      ...localFileIO,
    });
    requests.length = 0;
    const customFirst = await custom.planFiles();
    const reads = requests.length;
    assert.ok(reads > 0);
    const customRepeated = await custom.planFiles();
    assert.deepEqual(
      customRepeated.map(({ file }) => file.path),
      customFirst.map(({ file }) => file.path),
    );
    const repeatedPlanReads = requests.length - reads;
    assert.ok(repeatedPlanReads > 0);
  },
);

test(
  'packs small Parquet files using split properties and option overrides across Iceberg v1–v3',
  async (t) => {
    const directory = await mkdtemp(join(tmpdir(), 'iceberg-task-groups-'));
    t.after(() => rm(directory, { recursive: true, force: true }));
    const rows = Array.from({ length: 12 }, (_, index) => ({
      id: BigInt(index),
    }));
    for (const formatVersion of [1, 2, 3]) {
      let table = await LocalTable.create(
        join(directory, String(formatVersion)),
        schema,
        {
          formatVersion,
          properties: {
            'read.split.target-size': '2097152',
            'read.split.open-file-cost': '1048576',
            'read.split.planning-lookback': '1',
          },
        },
      );
      assert.deepEqual(await table.planTasks(), []);
      table = await table.append(rows, { maxRowsPerFile: 2 });
      const groups = await table.planTasks();
      assert.deepEqual(
        groups.map((group) => group.length),
        [2, 2, 2],
      );
      assert.deepEqual(await planTasks(localFileIO, table.metadata), groups);
      assert.deepEqual(
        await Array.fromAsync(table.iterateTaskGroups()),
        groups,
      );
      const scanned = [];
      for (const group of groups) {
        for await (const batch of table.scanColumns(
          { columns: ['id'], batchSize: 3 },
          group,
        )) {
          scanned.push(...batch.columns.id);
        }
      }
      assert.deepEqual(
        scanned.sort((a, b) => Number(a - b)),
        rows.map((row) => row.id),
      );
      assert.deepEqual(
        (await table.planTasks({ openFileCost: 0n })).map(
          (group) => group.length,
        ),
        [6],
      );
      assert.equal((await table.planTasks({ targetSize: 1n })).length, 6);
      const where = { op: 'gte', column: 'id', value: 10n };
      const filtered = await table.planTasks({ where });
      assert.equal(filtered.flat().length, 1);
      assert.deepEqual(
        await Array.fromAsync(table.scan({ where }, filtered[0])),
        rows.slice(-2),
      );
    }
  },
);

test(
  'weights Parquet task groups by deletion vector payload and delete file opens',
  async (t) => {
    const directory = await mkdtemp(
      join(tmpdir(), 'iceberg-task-group-deletes-'),
    );
    t.after(() => rm(directory, { recursive: true, force: true }));
    let table = await LocalTable.create(directory, schema, {
      formatVersion: 3,
    });
    table = await table.append(
      [0n, 1n, 2n, 3n].map((id) => ({ id })),
      { maxRowsPerFile: 2 },
    );
    const [first] = await table.planFiles();
    table = await table.deletePositions([
      { path: first.file.path, position: 0n },
    ]);
    const files = await table.planFiles();
    const deleted = files.find((task) => task.deletes.length);
    const { file: vector } = deleted.deletes[0];
    assert.equal(vector.format, 'PUFFIN');
    assert.ok(vector.contentSize < vector.fileSize);
    const dataBytes = files.reduce(
      (bytes, { file }) => bytes + file.fileSize - file.splitOffsets[0],
      0n,
    );
    const groups = await table.planTasks({
      targetSize: dataBytes + vector.contentSize,
      openFileCost: 0n,
    });
    assert.deepEqual(
      groups.map((group) => group.length),
      [2],
    );
    const withoutEstimate = await Array.fromAsync(
      table.scan({ lineage: true }),
    );
    assert.deepEqual(
      await Array.fromAsync(table.scan({ lineage: true }, groups[0])),
      withoutEstimate,
    );
    assert.equal(withoutEstimate.length, 3);
    const openFileCost = dataBytes + vector.fileSize;
    assert.deepEqual(
      (
        await table.planTasks({ targetSize: 2n * openFileCost, openFileCost })
      ).map((group) => group.length),
      [1, 1],
    );
  },
);

test(
  'validates task packing settings and reads an explicit override before the table property',
  async (t) => {
    const directory = await mkdtemp(
      join(tmpdir(), 'iceberg-task-group-settings-'),
    );
    t.after(() => rm(directory, { recursive: true, force: true }));
    const table = await LocalTable.create(directory, schema, {
      properties: { 'read.split.target-size': '1.5' },
    });
    await assert.rejects(table.planTasks(), /read\.split\.target-size/);
    assert.deepEqual(await table.planTasks({ targetSize: 1n }), []);
    await assert.rejects(
      table.planTasks({ targetSize: 0 }),
      /Target split size must be positive/,
    );
    await assert.rejects(
      table.planTasks({ targetSize: 1n << 63n }),
      /Invalid signed 64-bit integer/,
    );
    for (const lookback of [0, 0x80000000]) {
      await assert.rejects(
        table.planTasks({ targetSize: 1n, lookback }),
        /lookback must be a positive 32-bit integer/,
      );
    }
    await assert.rejects(
      table.planTasks({ targetSize: 1n, openFileCost: -1n }),
      /File open cost must be nonnegative/,
    );
  },
);

test(
  'scans skip known empty data files and their deletes without opening either',
  async (t) => {
    const directory = await mkdtemp(join(tmpdir(), 'iceberg-empty-data-'));
    t.after(() => rm(directory, { recursive: true, force: true }));
    let table = await LocalTable.create(directory, schema, {
      formatVersion: 2,
    });
    table = await table.append([{ id: 7n }]);
    const [nonempty] = await table.planFiles();
    const empty = {
      ...nonempty,
      file: {
        ...nonempty.file,
        path: join(directory, 'empty.parquet'),
        fileSize: 128n,
        recordCount: 0n,
      },
      deletes: [
        {
          file: {
            ...nonempty.file,
            path: join(directory, 'unused-delete.parquet'),
            content: 1,
          },
        },
      ],
    };
    const split = { ...empty, range: { start: 4n, length: 64n } };
    const tasks = [empty, nonempty, split];
    for (const fileConcurrency of [1, 3]) {
      const options = { fileConcurrency };
      assert.deepEqual(await Array.fromAsync(table.scan(options, tasks)), [
        { id: 7n },
      ]);
      assert.deepEqual(
        await Array.fromAsync(table.scanColumns(options, tasks)),
        [{ rowCount: 1, columns: { id: [7n] } }],
      );
      const positioned = await Array.fromAsync(
        scanRowsWithPosition(localFileIO, table.metadata, options, tasks),
      );
      assert.deepEqual(
        positioned.map(({ task, position }) => [task.file.path, position]),
        [[nonempty.file.path, 0n]],
      );
    }
    await assert.rejects(
      Array.fromAsync(
        table.scan({}, [
          {
            ...empty,
            deletes: [],
            file: { ...empty.file, recordCount: 1n },
          },
        ]),
      ),
      (error) => {
        assert.equal(error.icebergCode, 'FILE_NOT_FOUND');
        assert.equal(error.cause.code, 'ENOENT');
        return true;
      },
    );
  },
);

test(
  'shares split deletion vectors by Puffin blob and validates their data file',
  async (t) => {
    const directory = await mkdtemp(join(tmpdir(), 'iceberg-split-vectors-'));
    t.after(() => rm(directory, { recursive: true, force: true }));
    const definition = {
      ...schema,
      fields: [
        ...schema.fields,
        { id: 2, name: 'text', type: 'string', required: true },
      ],
    };
    const rows = Array.from({ length: 192 }, (_, id) => ({
      id: BigInt(id),
      text: id + 'x'.repeat(700),
    }));
    const created = await LocalTable.create(directory, definition, {
      formatVersion: 3,
      properties: {
        'write.parquet.row-group-size-bytes': '8000',
        'write.parquet.compression-codec': 'uncompressed',
        'parquet.enable.dictionary': 'false',
      },
    });
    const appended = await created.append(rows, { maxRowsPerFile: 96 });
    const source = await appended.planFiles();
    assert.equal(source.length, 2);
    const expectedByPath = new Map();
    const positions = [];
    for (const [index, task] of source.entries()) {
      const { path } = task.file;
      const removed = new Set([index, 94 + index]);
      const original = await Array.fromAsync(
        appended.scan({ columns: ['id'] }, [task]),
      );
      expectedByPath.set(path, original
        .filter((_, position) => !removed.has(position))
        .map(({ id }) => id));
      for (const position of removed) {
        positions.push({ path, position: BigInt(position) });
      }
    }
    const deleted = await appended.deletePositions(positions);
    const tasks = await deleted.planFiles();
    const [first, second] = tasks.map((task) => task.deletes[0].file);
    assert.equal(first.path, second.path);
    assert.notEqual(first.contentOffset, second.contentOffset);
    const splits = splitScanTasks(tasks, 1n).map((task) =>
      structuredClone(task),
    );
    assert.ok(splits.length > 10);

    const requests = [];
    const opened = await IcebergTable.fromMetadata(deleted.metadataLocation, {
      ...localFileIO,
      readRange(path, offset, length, expectedSize, signal) {
        if (path === first.path) {
          requests.push([offset, length]);
        }
        return localFileIO.readRange(
          path,
          offset,
          length,
          expectedSize,
          signal,
        );
      },
    });
    const expected = tasks.flatMap(({ file }) => expectedByPath.get(file.path));
    assert.equal(expected.length, rows.length - 4);
    for (const fileConcurrency of [1, 4]) {
      requests.length = 0;
      const batches = await Array.fromAsync(
        opened.scanColumns(
          {
            columns: ['id'],
            fileConcurrency,
            rowGroupConcurrency: 2,
            batchSize: 3,
          },
          splits,
        ),
      );
      assert.deepEqual(
        batches.flatMap((batch) => batch.columns.id),
        expected,
      );
      assert.equal(requests.length, 5);
      assert.equal(
        requests.filter(([offset, length]) => offset === 0n && length === 4)
          .length,
        1,
      );
      for (const { contentOffset, contentSize } of [first, second]) {
        assert.equal(
          requests.filter(
            ([offset, length]) =>
              offset === contentOffset && BigInt(length) === contentSize,
          ).length,
          1,
        );
      }
    }

    const [split] = splits;
    const [deletion] = split.deletes;
    const blobBytes = Number(deletion.file.contentSize);
    for (const task of [tasks[0], split]) {
      const readLimits = { puffinBlobBytes: blobBytes - 1 };
      requests.length = 0;
      await assert.rejects(opened.scan({ readLimits }, [task]).next(), {
        icebergCode: 'DATA_SIZE_LIMIT',
        limitName: 'puffinBlobBytes',
        message: /Puffin deletion vector size/,
      });
      assert.deepEqual(requests, []);
      const accepted = { readLimits: { puffinBlobBytes: blobBytes } };
      assert.ok((await Array.fromAsync(opened.scan(accepted, [task]))).length);
    }
    const withVector = (changes) => ({
      ...split,
      deletes: [{ ...deletion, file: { ...deletion.file, ...changes } }],
    });
    await assert.rejects(
      Array.fromAsync(
        opened.scan({}, [
          split,
          withVector({ recordCount: deletion.file.recordCount + 1n }),
        ]),
      ),
      /Invalid deletion vector footer/,
    );
    await assert.rejects(
      opened
        .scan({}, [withVector({ referencedDataFile: tasks[1].file.path })])
        .next(),
      /does not reference data file/,
    );

    const columns = { columns: ['id'] };
    for (let round = 0; round < 4; round++) {
      const batches = await Array.fromAsync(deleted.scanColumns(columns));
      assert.deepEqual(batches.flatMap((batch) => batch.columns.id), expected);
    }
    const puffinPath = new URL(first.path);
    const damaged = await readFile(puffinPath);
    damaged[Number(first.contentOffset + first.contentSize - 1n)] ^= 1;
    await writeFile(puffinPath, damaged);
    await assert.rejects(
      Array.fromAsync(deleted.scanColumns(columns)),
      /Invalid deletion vector checksum/,
    );
  },
);

test(
  'plans and scans Parquet splits with physical positions across Iceberg v1–v3',
  async (t) => {
    const directory = await mkdtemp(join(tmpdir(), 'iceberg-parquet-splits-'));
    t.after(() => rm(directory, { recursive: true, force: true }));
    const definition = {
      ...schema,
      fields: [
        ...schema.fields,
        { id: 2, name: 'text', type: 'string', required: true },
      ],
    };
    const rows = Array.from({ length: 96 }, (_, id) => ({
      id: BigInt(id),
      text: id + 'x'.repeat(700),
    }));
    for (const [formatVersion, encrypted] of [
      [1, false],
      [2, false],
      [3, false],
      [3, true],
    ]) {
      const encryption = encrypted ? fixtureEncryption : undefined;
      let table = await LocalTable.create(
        join(directory, formatVersion + '-' + encrypted),
        definition,
        {
          formatVersion,
          properties: {
            'write.parquet.row-group-size-bytes': '8000',
            'write.parquet.page-row-limit': '4',
            'write.parquet.compression-codec': 'uncompressed',
            'parquet.enable.dictionary': 'false',
            ...(encrypted && { 'encryption.key-id': fixtureMasterKeyId }),
          },
        },
      );
      table = await table.append(rows, { encryption });
      const [{ file }] = await table.planFiles({ encryption });
      const stored = await openRangeFile(localFileIO, file.path, file.fileSize);
      const layout = encrypted
        ? (await openModularParquet(stored, file.keyMetadata, file.path))
            .metadata
        : parquetMetadata(await localFileIO.read(file.path));
      assert.ok(layout.row_groups.length > 4);
      const firstRow = Number(
        layout.row_groups[0].num_rows + layout.row_groups[1].num_rows,
      );
      const removed = formatVersion > 1 ? [0, firstRow + 1, firstRow + 2] : [];
      if (removed.length) {
        table = await table.deletePositions(
          removed.map((position) => ({
            path: file.path,
            position: BigInt(position),
          })),
          { encryption },
        );
      }
      const options = {
        encryption,
        lineage: formatVersion === 3,
        columns: ['id'],
        where: { op: 'gte', column: 'id', value: 7n },
      };
      const tasks = await table.planFiles({ encryption });
      const splits = splitScanTasks(tasks, 9000n);
      assert.ok(splits.length > 2);
      assert.equal(splits[0].range.start, 0n);
      assert.equal(
        splits.at(-1).range.start + splits.at(-1).range.length,
        file.fileSize,
      );
      for (let i = 1; i < splits.length; i++) {
        assert.equal(
          splits[i - 1].range.start + splits[i - 1].range.length,
          splits[i].range.start,
        );
      }
      assert.deepEqual(splitScanTasks(splits, 1n), splits);
      assert.deepEqual(splitScanTasks(tasks, file.fileSize), tasks);
      for (const splitOffsets of [
        [11n, 4n],
        [4n, 4n],
        // oxlint-disable-next-line eslint/no-sparse-arrays
        [4n, , 11n],
        [4n, 11],
      ]) {
        const unsplit = { ...tasks[0], file: { ...file, splitOffsets } };
        assert.deepEqual(splitScanTasks([unsplit], 1n), [unsplit]);
      }
      assert.throws(() => splitScanTasks(tasks, 0n), /must be positive/);
      const expected = rows
        .filter(({ id }) => id >= 7n && !removed.includes(Number(id)))
        .map(({ id }) =>
          formatVersion === 3
            ? { id, _row_id: id, _last_updated_sequence_number: 1n }
            : { id },
        );
      assert.deepEqual(
        await Array.fromAsync(table.scan(options, splits)),
        expected,
      );
      if (formatVersion === 3) {
        assert.deepEqual(
          await Array.fromAsync(
            table.scan({ ...options, lineage: false }, splits),
          ),
          expected.map(({ id }) => ({ id })),
        );
      }
      const concurrent = { fileConcurrency: 3, rowGroupConcurrency: 3 };
      assert.deepEqual(
        await Array.fromAsync(
          table.scan({ ...options, ...concurrent }, splits),
        ),
        expected,
      );
      const wanted = [3n, 7n, BigInt(firstRow + 3), 89n];
      const sparse = await Array.fromAsync(
        table.scan(
          {
            ...options,
            ...concurrent,
            where: { op: 'in', column: 'id', values: wanted },
          },
          tasks,
        ),
      );
      assert.deepEqual(
        sparse,
        wanted.map((id) =>
          formatVersion === 3
            ? { id, _row_id: id, _last_updated_sequence_number: 1n }
            : { id },
        ),
      );
      const unfiltered = await Array.fromAsync(
        table.scanColumns(
          {
            encryption,
            columns: ['id'],
            batchSize: 5,
            ...concurrent,
          },
          splits,
        ),
      );
      assert.deepEqual(
        unfiltered.flatMap((batch) => batch.columns.id),
        rows
          .filter(({ id }) => !removed.includes(Number(id)))
          .map(({ id }) => id),
      );
      assert.ok(unfiltered.every((batch) => batch.rowCount <= 5));

      const group = layout.row_groups[2];
      const midpoint = file.splitOffsets[2] + group.total_compressed_size / 2n;
      const exact = { ...tasks[0], range: { start: midpoint, length: 1n } };
      const expectedSlice = rows
        .slice(firstRow, firstRow + Number(group.num_rows))
        .filter(({ id }) => !removed.includes(Number(id)));
      const requests = [];
      const opened = await IcebergTable.fromMetadata(table.metadataLocation, {
        ...localFileIO,
        readRange(path, offset, length, expectedSize, signal) {
          if (path === file.path) {
            requests.push([offset, offset + BigInt(length)]);
          }
          return localFileIO.readRange(
            path,
            offset,
            length,
            expectedSize,
            signal,
          );
        },
      });
      for (const concurrency of [{}, concurrent]) {
        assert.deepEqual(
          await Array.fromAsync(
            opened.scan({ ...options, ...concurrency }, splits),
          ),
          expected,
        );
        const suffixStart = file.fileSize - (encrypted ? 8n : 4096n);
        assert.equal(
          requests.filter(([from, to]) => from === 0n && to === 4n).length,
          1,
        );
        assert.equal(
          requests.filter(
            ([from, to]) => from === suffixStart && to === file.fileSize,
          ).length,
          1,
        );
        requests.length = 0;
      }
      assert.deepEqual(
        await Array.fromAsync(
          opened.scan({ encryption, rowGroupConcurrency: 3 }, [exact]),
        ),
        expectedSlice,
      );
      const buffered = IcebergTable.fromMetadataJson(
        stringifyIcebergJson(table.metadata),
        table.metadataLocation,
        { read: (path) => localFileIO.read(path) },
      );
      assert.deepEqual(
        await Array.fromAsync(buffered.scan({ encryption }, [exact])),
        expectedSlice,
      );
      const excluded = layout.row_groups[0].columns[1].meta_data;
      const excludedStart =
        excluded.dictionary_page_offset ?? excluded.data_page_offset;
      assert.ok(
        requests.every(
          ([from, to]) =>
            to <= excludedStart ||
            from >= excludedStart + excluded.total_compressed_size,
        ),
      );
      assert.deepEqual(
        await Array.fromAsync(
          opened.scanColumns({ encryption, columns: [] }, [exact]),
        ),
        [{ rowCount: expectedSlice.length, columns: {} }],
      );
      assert.deepEqual(
        await Array.fromAsync(
          table.scan({ encryption }, [
            { ...exact, range: { start: midpoint + 1n, length: 1n } },
          ]),
        ),
        [],
      );
      await assert.rejects(
        table
          .scan({ encryption }, [
            { ...exact, range: { start: 0n, length: file.fileSize + 1n } },
          ])
          .next(),
        /Invalid Parquet scan range/,
      );
    }
  },
);

async function createParquetGroups(t) {
  const directory = await mkdtemp(
    join(tmpdir(), 'iceberg-parquet-prefetch-groups-'),
  );
  t.after(() => rm(directory, { recursive: true, force: true }));
  const definition = {
    ...schema,
    fields: [
      ...schema.fields,
      { id: 2, name: 'text', type: 'string', required: true },
    ],
  };
  const rows = Array.from({ length: 64 }, (_, id) => ({
    id: BigInt(id),
    text: id + 'x'.repeat(900),
  }));
  const created = await LocalTable.create(directory, definition, {
    properties: {
      'write.parquet.row-group-size-bytes': '8000',
      'write.parquet.compression-codec': 'uncompressed',
      'parquet.enable.dictionary': 'false',
    },
  });
  const table = await created.append(rows);
  const [{ file }] = await table.planFiles();
  const { row_groups: groups } = parquetMetadata(
    await localFileIO.read(file.path),
  );
  assert.ok(groups.length >= 4);
  const offsets = groups.map(
    (group) => group.columns[1].meta_data.data_page_offset,
  );
  return { table, file, groups, rows, offsets };
}

test(
  'shares a storage byte budget across Parquet files and row groups',
  { timeout: 10000 },
  async (t) => {
    const { table, rows } = await createParquetGroups(t);
    const updated = await table.append(rows);
    const tasks = await updated.planFiles();
    assert.equal(tasks.length, 2);
    const paths = new Set(tasks.map(({ file }) => file.path));
    const seen = new Set();
    let pending = 0;
    let largest = 0;
    let peak = 0;
    const opened = await IcebergTable.fromMetadata(updated.metadataLocation, {
      ...localFileIO,
      async readRange(path, offset, length, expectedSize, signal) {
        if (!paths.has(path)) {
          return localFileIO.readRange(
            path, offset, length, expectedSize, signal,
          );
        }
        seen.add(path);
        pending += length;
        largest = Math.max(largest, length);
        peak = Math.max(peak, pending);
        try {
          await nextTick();
          return await localFileIO.readRange(
            path, offset, length, expectedSize, signal,
          );
        } finally {
          pending -= length;
        }
      },
    });
    const options = {
      columns: ['text'], fileConcurrency: 2, rowGroupConcurrency: 3,
    };
    const original = await Array.fromAsync(opened.scan(options, tasks));
    assert.equal(original.length, rows.length * 2);
    assert.deepEqual(seen, paths);
    assert.equal(pending, 0);
    const inFlightReadBytes = largest;
    assert.ok(peak > inFlightReadBytes);

    peak = 0;
    const limited = {
      ...options,
      readLimits: { inFlightReadBytes },
    };
    assert.deepEqual(
      await Array.fromAsync(opened.scan(limited, tasks)), original,
    );
    assert.equal(peak, inFlightReadBytes);
    assert.equal(pending, 0);
  },
);

test(
  'cancels a shared Parquet footer read and allows a fresh split scan',
  { timeout: 10000 },
  async (t) => {
    const { table, file, rows } = await createParquetGroups(t);
    const splits = splitScanTasks(await table.planFiles(), 1n);
    const entered = Promise.withResolvers();
    const requests = [];
    let stall = true;
    const opened = await IcebergTable.fromMetadata(table.metadataLocation, {
      ...localFileIO,
      readRange(path, offset, length, expectedSize, signal) {
        if (path === file.path) {
          requests.push([offset, length]);
          if (stall && offset === file.fileSize - 4096n) {
            return waitForAbort(signal, entered);
          }
        }
        return localFileIO.readRange(
          path,
          offset,
          length,
          expectedSize,
          signal,
        );
      },
    });
    const controller = new AbortController();
    t.after(() => controller.abort());
    const options = { fileConcurrency: 3, rowGroupConcurrency: 2 };
    const scan = opened.scan({ ...options, signal: controller.signal }, splits);
    const failure = new Error('cancelled shared footer read');
    const cancelled = assert.rejects(scan.next(), (error) => error === failure);
    await entered.promise;
    controller.abort(failure);
    await cancelled;
    assert.deepEqual(requests, [
      [0n, 4],
      [file.fileSize - 4096n, 4096],
    ]);

    stall = false;
    assert.deepEqual(await Array.fromAsync(opened.scan(options, splits)), rows);
  },
);

test(
  'Parquet row group prefetch overlaps one file in order and bounds early reads',
  { timeout: 10000 },
  async (t) => {
    const { table, file, rows, offsets } = await createParquetGroups(t);
    const { promise: secondRead, resolve: finishSecondRead } =
      Promise.withResolvers();
    t.after(finishSecondRead);
    const started = [];
    const completed = [];
    let blockFirst = false;
    let active = 0;
    let peak = 0;
    const opened = await IcebergTable.fromMetadata(table.metadataLocation, {
      ...localFileIO,
      async readRange(path, offset, length) {
        if (path !== file.path || !offsets.includes(offset)) {
          return localFileIO.readRange(path, offset, length);
        }
        started.push(offset);
        peak = Math.max(peak, ++active);
        try {
          if (blockFirst && offset === offsets[0]) {
            await secondRead;
          }
          const bytes = await localFileIO.readRange(path, offset, length);
          completed.push(offset);
          return bytes;
        } finally {
          active--;
          if (offset === offsets[1]) {
            finishSecondRead();
          }
        }
      },
    });
    const options = { columns: ['text'], batchSize: 1 };
    const first = { rowCount: 1, columns: { text: [rows[0].text] } };
    const serial = opened.scanColumns(options);
    assert.deepEqual((await serial.next()).value, first);
    await serial.return();
    assert.deepEqual(started, offsets.slice(0, 1));
    started.length = 0;
    completed.length = 0;
    blockFirst = true;
    const concurrent = opened.scanColumns({
      ...options,
      rowGroupConcurrency: 2,
    });
    assert.deepEqual((await concurrent.next()).value, first);
    await concurrent.return();
    assert.deepEqual(started, offsets.slice(0, 2));
    assert.deepEqual(completed, offsets.slice(0, 2).reverse());
    assert.equal(active, 0);
    assert.equal(peak, 2);
    const all = await Array.fromAsync(
      opened.scanColumns({ ...options, batchSize: 5, rowGroupConcurrency: 2 }),
    );
    assert.deepEqual(
      all.flatMap(({ columns }) => columns.text),
      rows.map((row) => row.text),
    );
    for (const rowGroupConcurrency of [
      0,
      -1,
      1.5,
      Infinity,
      Number.MAX_SAFE_INTEGER + 1,
    ]) {
      await assert.rejects(
        opened.scan({ rowGroupConcurrency }).next(),
        /rowGroupConcurrency must be a positive safe integer/,
      );
    }
  },
);

test(
  'Parquet row group prefetch delivers read failures in group order',
  { timeout: 10000 },
  async (t) => {
    const { table, file, groups, rows, offsets } = await createParquetGroups(t);
    const failure = new Error('later Parquet row group read failed');
    for (const closeEarly of [true, false]) {
      const { promise: failed, resolve: failRead } = Promise.withResolvers();
      t.after(failRead);
      const opened = await IcebergTable.fromMetadata(table.metadataLocation, {
        ...localFileIO,
        async readRange(path, offset, length) {
          if (path === file.path && offset === offsets[1]) {
            failRead();
            throw failure;
          }
          if (path === file.path && offset === offsets[0]) {
            await failed;
          }
          return localFileIO.readRange(path, offset, length);
        },
      });
      const scan = opened.scan({ columns: ['text'], rowGroupConcurrency: 2 });
      for (const { text } of rows.slice(0, Number(groups[0].num_rows))) {
        assert.deepEqual(await scan.next(), { value: { text }, done: false });
      }
      if (closeEarly) {
        assert.equal((await scan.return()).done, true);
      } else {
        await assert.rejects(scan.next(), (error) => error === failure);
      }
    }
  },
);

test(
  'closing a Parquet scan cancels a pending row group read',
  { timeout: 10000 },
  async (t) => {
    const { table, file, rows, offsets } = await createParquetGroups(t);
    const entered = Promise.withResolvers();
    const started = [];
    const opened = await IcebergTable.fromMetadata(table.metadataLocation, {
      ...localFileIO,
      async readRange(path, offset, length, expectedSize, signal) {
        if (path === file.path && offsets.includes(offset)) {
          started.push(offset);
        }
        if (path === file.path && offset === offsets[1]) {
          return waitForAbort(signal, entered);
        }
        return localFileIO.readRange(
          path,
          offset,
          length,
          expectedSize,
          signal,
        );
      },
    });
    const scan = opened.scanColumns({
      columns: ['text'],
      batchSize: 1,
      rowGroupConcurrency: 2,
    });
    assert.deepEqual((await scan.next()).value, {
      rowCount: 1,
      columns: { text: [rows[0].text] },
    });
    await entered.promise;
    assert.equal((await scan.return()).done, true);
    assert.deepEqual(started, offsets.slice(0, 2));
  },
);

test(
  'a prefetched Parquet file cancels stalled groups without interrupting earlier files',
  { timeout: 10000 },
  async (t) => {
    const { table, file, offsets } = await createParquetGroups(t);
    const updated = await table.append([{ id: 999n, text: 'first' }]);
    const tasks = await updated.planFiles();
    const earlier = tasks.find((task) => task.file.path !== file.path);
    const later = tasks.find((task) => task.file.path === file.path);
    assert.ok(earlier && later);
    const started = Promise.withResolvers();
    const stopped = Promise.withResolvers();
    const failure = new Error(
      'could not read the first group in the second file',
    );
    const opened = await IcebergTable.fromMetadata(updated.metadataLocation, {
      ...localFileIO,
      async readRange(path, offset, length, expectedSize, signal) {
        if (path === file.path && offset === offsets[1]) {
          try {
            return await waitForAbort(signal, started);
          } finally {
            stopped.resolve(signal?.aborted);
          }
        }
        if (path === file.path && offset === offsets[0]) {
          await started.promise;
          throw failure;
        }
        if (path === earlier.file.path) {
          assert.equal(await stopped.promise, true);
        }
        return localFileIO.readRange(
          path,
          offset,
          length,
          expectedSize,
          signal,
        );
      },
    });
    const scan = opened.scan(
      { columns: ['text'], fileConcurrency: 2, rowGroupConcurrency: 2 },
      [earlier, later],
    );
    assert.deepEqual(await scan.next(), {
      done: false,
      value: { text: 'first' },
    });
    await assert.rejects(scan.next(), (error) => error === failure);
  },
);

test(
  'a throwing row filter cancels stalled Parquet groups before reporting its error',
  { timeout: 10000 },
  async (t) => {
    const { table, file, groups } = await createParquetGroups(t);
    const [first, second] = groups.map(
      (group) => group.columns[0].meta_data.data_page_offset,
    );
    const started = Promise.withResolvers();
    let cancelled = false;
    const failure = new Error('row filter failed');
    const opened = await IcebergTable.fromMetadata(table.metadataLocation, {
      ...localFileIO,
      async readRange(path, offset, length, expectedSize, signal) {
        if (path === file.path && offset === second) {
          try {
            return await waitForAbort(signal, started);
          } finally {
            cancelled = signal?.aborted;
          }
        }
        if (path === file.path && offset === first) {
          await started.promise;
        }
        return localFileIO.readRange(
          path,
          offset,
          length,
          expectedSize,
          signal,
        );
      },
    });
    const scan = opened.scan({
      rowGroupConcurrency: 2,
      filter() {
        throw failure;
      },
    });
    await assert.rejects(scan.next(), (error) => error === failure);
    assert.equal(cancelled, true);
  },
);

test(
  'column scans retain projection, snapshot history, deletes, and lineage across batches',
  async (t) => {
    const directory = await mkdtemp(join(tmpdir(), 'iceberg-column-scan-'));
    t.after(() => rm(directory, { recursive: true, force: true }));
    let table = await LocalTable.create(directory, schema, {
      formatVersion: 3,
    });
    assert.deepEqual(await Array.fromAsync(table.scanColumns()), []);
    table = await table.append(
      Array.from({ length: 6 }, (_, index) => ({ id: BigInt(index) })),
      { maxRowsPerFile: 2 },
    );
    const snapshotId = selectSnapshot(table.metadata)['snapshot-id'];
    const [file] = await table.planFiles({
      where: { op: 'eq', column: 'id', value: 2n },
    });
    table = await table.deletePositions([
      { path: file.file.path, position: 0n },
    ]);
    const options = {
      columns: ['id'],
      lineage: true,
      where: { op: 'gte', column: 'id', value: 1n },
      filter: (row) => row.id !== 5n,
    };
    const expected = await Array.fromAsync(table.scan(options));
    assert.equal(expected.length, 3);
    const batches = await Array.fromAsync(
      table.scanColumns({ ...options, batchSize: 2 }),
    );
    assert.deepEqual(
      batches.map((batch) => batch.rowCount),
      [2, 1],
    );
    const rows = batches.flatMap(({ columns, rowCount }) =>
      Array.from({ length: rowCount }, (_, index) =>
        Object.fromEntries(
          Object.entries(columns).map(([name, values]) => [
            name,
            values[index],
          ]),
        ),
      ),
    );
    assert.deepEqual(rows, expected);
    const prior = await Array.fromAsync(
      scanColumns(localFileIO, table.metadata, {
        snapshotId,
        columns: [],
        batchSize: 4,
      }),
    );
    assert.deepEqual(prior, [
      { rowCount: 4, columns: {} },
      { rowCount: 2, columns: {} },
    ]);
    await assert.rejects(
      table.scanColumns({ batchSize: 0 }).next(),
      /batchSize/,
    );
  },
);

test(
  'stopping after the first column batch leaves the next Parquet file unread',
  async (t) => {
    const table = await createTable(t, 1);
    const dataFiles = new Set(
      (await table.planFiles()).map((task) => task.file.path),
    );
    const openedPaths = new Set();
    const opened = await IcebergTable.fromMetadata(table.metadataLocation, {
      ...localFileIO,
      readRange(path, offset, length) {
        if (dataFiles.has(path)) {
          openedPaths.add(path);
        }
        return localFileIO.readRange(path, offset, length);
      },
    });
    const batches = opened.scanColumns({ batchSize: 1 });
    assert.equal((await batches.next()).value.rowCount, 1);
    await batches.return();
    assert.equal(openedPaths.size, 1);
  },
);

test(
  'Parquet prefetch overlaps files, keeps scan order, and stops at the configured window',
  { timeout: 10000 },
  async (t) => {
    const table = await createTable(t, 1);
    const tasks = await table.planFiles();
    const paths = tasks.map((task) => task.file.path);
    const expected = await Array.fromAsync(table.scan({}, tasks));
    const { promise: secondRead, resolve: finishSecondRead } =
      Promise.withResolvers();
    const started = [];
    const completed = [];
    let active = 0;
    let peak = 0;
    const opened = await IcebergTable.fromMetadata(table.metadataLocation, {
      async read(path) {
        if (!paths.includes(path)) {
          return localFileIO.read(path);
        }
        started.push(path);
        peak = Math.max(peak, ++active);
        try {
          if (path === paths[0]) {
            await secondRead;
          }
          const bytes = await localFileIO.read(path);
          completed.push(path);
          return bytes;
        } finally {
          active--;
          if (path === paths[1]) {
            finishSecondRead();
          }
        }
      },
    });
    const batchOptions = { fileConcurrency: 2, batchSize: 1 };
    const batches = opened.scanColumns(batchOptions, tasks);
    assert.deepEqual((await batches.next()).value, {
      rowCount: 1,
      columns: { id: [expected[0].id] },
    });
    await batches.return();
    assert.deepEqual(started, paths.slice(0, 2));
    assert.deepEqual(completed, paths.slice(0, 2).reverse());
    assert.equal(active, 0);
    assert.equal(peak, 2);

    const seen = [];
    const options = {
      fileConcurrency: 2,
      filter(row) {
        seen.push(row.id);
        return row.id % 2n === 0n;
      },
    };
    assert.deepEqual(
      await Array.fromAsync(opened.scan(options, tasks)),
      expected.filter((row) => row.id % 2n === 0n),
    );
    assert.deepEqual(
      seen,
      expected.map((row) => row.id),
    );
    assert.deepEqual(
      await Array.fromAsync(
        opened.scanColumns({ ...batchOptions, batchSize: 3 }, tasks),
      ),
      await Array.fromAsync(table.scanColumns({ batchSize: 3 }, tasks)),
    );
    for (const fileConcurrency of [
      0,
      -1,
      1.5,
      Infinity,
      Number.MAX_SAFE_INTEGER + 1,
    ]) {
      await assert.rejects(
        opened.scan({ fileConcurrency }, tasks).next(),
        /fileConcurrency must be a positive safe integer/,
      );
    }
  },
);

test(
  'Parquet prefetch reports file failures in scan order and observes errors after early return',
  { timeout: 10000 },
  async (t) => {
    const table = await createTable(t, 1);
    const tasks = (await table.planFiles()).slice(0, 2);
    const expected = await Array.fromAsync(table.scan({}, tasks.slice(0, 1)));
    const failure = new Error('later Parquet read failed');
    for (const stopEarly of [true, false]) {
      const { promise: failed, resolve: failRead } = Promise.withResolvers();
      const opened = await IcebergTable.fromMetadata(table.metadataLocation, {
        async read(path) {
          if (path === tasks[1].file.path) {
            failRead();
            throw failure;
          }
          if (path === tasks[0].file.path) {
            await failed;
          }
          return localFileIO.read(path);
        },
      });
      const scan = opened.scan({ fileConcurrency: 2 }, tasks);
      for (const row of expected) {
        assert.deepEqual(await scan.next(), { value: row, done: false });
      }
      if (stopEarly) {
        assert.equal((await scan.return()).done, true);
      } else {
        await assert.rejects(scan.next(), (error) => error === failure);
      }
    }
  },
);

test(
  'concurrent Parquet tasks share position and equality delete reads',
  async (t) => {
    let table = await createTable(t, 2);
    const original = await table.planFiles();
    table = await table.deletePositions(
      original
        .slice(0, 2)
        .map(({ file }) => ({ path: file.path, position: 0n })),
    );
    const [first, second] = original;
    table = await table.deleteEqual(
      ['id'],
      [
        { id: first.file.lowerBounds.get(1).readBigInt64LE() },
        { id: second.file.upperBounds.get(1).readBigInt64LE() },
      ],
    );
    const tasks = await table.planFiles();
    const deletes = new Set(
      tasks.flatMap((task) =>
        task.deletes.map((deletion) => deletion.file.path),
      ),
    );
    assert.equal(deletes.size, 2);
    for (const path of deletes) {
      assert.ok(
        tasks
          .slice(0, 2)
          .every((task) =>
            task.deletes.some((deletion) => deletion.file.path === path),
          ),
      );
    }
    const reads = new Map();
    const opened = await IcebergTable.fromMetadata(table.metadataLocation, {
      async read(path) {
        if (deletes.has(path)) {
          reads.set(path, (reads.get(path) ?? 0) + 1);
        }
        return localFileIO.read(path);
      },
    });
    const actual = await Array.fromAsync(
      opened.scan({ fileConcurrency: 3 }, tasks),
    );
    assert.deepEqual(actual, await Array.fromAsync(table.scan({}, tasks)));
    assert.equal(actual.length, 9);
    assert.deepEqual(reads, new Map([...deletes].map((path) => [path, 1])));
  },
);

test(
  'prunes equality deletes with disjoint bounds while keeping common nulls and unknown metrics',
  async (t) => {
    const directory = await mkdtemp(
      join(tmpdir(), 'iceberg-equality-metrics-'),
    );
    t.after(() => rm(directory, { recursive: true, force: true }));
    const shape = {
      ...schema,
      fields: [
        ...schema.fields,
        { id: 2, name: 'key', type: 'int', required: false },
      ],
    };
    let table = await LocalTable.create(directory, shape, { formatVersion: 2 });
    table = await table.append(
      [
        { id: 1n, key: null },
        { id: 2n, key: 5 },
        { id: 3n, key: 10 },
        { id: 4n, key: 11 },
      ],
      { format: 'avro', maxRowsPerFile: 2 },
    );
    table = await table.deleteEqual(['key'], [{ key: null }, { key: 20 }], {
      format: 'avro',
    });
    const reads = [];
    const io = {
      async read(path) {
        reads.push(path);
        return localFileIO.read(path);
      },
    };
    const opened = await IcebergTable.fromMetadata(table.metadataLocation, io);
    const tasks = await opened.planFiles();
    const withNulls = tasks.find(({ file }) => file.nullCounts.get(2) > 0n);
    const disjoint = tasks.find(({ file }) => file.nullCounts.get(2) === 0n);
    assert.deepEqual(disjoint.deletes, []);
    const [deletion] = withNulls.deletes;
    assert.deepEqual(
      await Array.fromAsync(opened.scan({}, [withNulls, disjoint])),
      [
        { id: 2n, key: 5 },
        { id: 3n, key: 10 },
        { id: 4n, key: 11 },
      ],
    );
    const where = { op: 'gte', column: 'id', value: 3n };
    reads.length = 0;
    assert.equal(await opened.countRows({ where }), 2n);
    assert.ok(!reads.includes(deletion.file.path));

    const snapshot = selectSnapshot(table.metadata);
    const listPath = new URL(snapshot['manifest-list']);
    const manifests = readManifestList(await readFile(listPath));
    const manifest = manifests.find((file) => file.content === 1);
    const spec = table.metadata['partition-specs'][0];
    const entries = [
      ...readManifest(await readFile(new URL(manifest.path)), manifest, spec),
    ];
    const bytes = encodeManifest(
      { version: 2, schema: shape, spec, content: 1 },
      entries.map((entry) => ({
        ...entry,
        file: { ...entry.file, nullCounts: null },
      })),
    );
    manifest.length = BigInt(bytes.length);
    await writeFile(new URL(manifest.path), bytes);
    await writeFile(
      listPath,
      encodeManifestList(
        2,
        snapshot['snapshot-id'],
        snapshot['parent-snapshot-id'],
        snapshot['sequence-number'],
        manifests,
      ),
    );
    assert.ok(
      (await opened.planFiles()).every((task) => task.deletes.length === 1),
    );
    assert.equal(await opened.countRows(), 3n);
  },
);

test(
  'NOT IN skips excluded singleton manifests and reads summaries with possible nulls or NaNs',
  async (t) => {
    const directory = await mkdtemp(
      join(tmpdir(), 'iceberg-partition-not-in-'),
    );
    t.after(() => rm(directory, { recursive: true, force: true }));
    const shape = {
      ...schema,
      fields: [
        ...schema.fields,
        { id: 2, name: 'key', type: 'double', required: false },
      ],
    };
    const partitionSpec = {
      'spec-id': 0,
      fields: [
        {
          'source-id': 2,
          'field-id': 1000,
          name: 'key',
          transform: 'identity',
        },
      ],
    };
    let table = await LocalTable.create(directory, shape, {
      formatVersion: 2,
      partitionSpec,
      properties: {
        'commit.manifest-merge.enabled': 'false',
      },
    });
    table = await table.append([{ id: 1n, key: 5 }], { format: 'avro' });
    const [excluded] = await loadSnapshotManifests(
      localFileIO,
      selectSnapshot(table.metadata),
      table.metadata,
    );
    table = await table.append(
      [
        { id: 2n, key: 5 },
        { id: 3n, key: null },
      ],
      { format: 'avro' },
    );
    table = await table.append(
      [
        { id: 4n, key: 5 },
        { id: 5n, key: NaN },
      ],
      { format: 'avro' },
    );
    table = await table.append([{ id: 6n, key: 6 }], { format: 'avro' });
    const manifests = await loadSnapshotManifests(
      localFileIO,
      selectSnapshot(table.metadata),
      table.metadata,
    );
    const reads = [];
    const opened = await IcebergTable.fromMetadata(table.metadataLocation, {
      async read(path) {
        reads.push(path);
        return localFileIO.read(path);
      },
    });
    const where = {
      op: 'not',
      predicate: {
        op: 'or',
        predicates: [
          { op: 'in', column: 'key', values: [5, 7] },
          { op: 'eq', column: 'id', value: 2n },
        ],
      },
    };
    const actual = await Array.fromAsync(opened.scan({ where }));
    assert.deepEqual(
      actual.sort((a, b) => Number(a.id - b.id)),
      [
        { id: 3n, key: null },
        { id: 5n, key: NaN },
        { id: 6n, key: 6 },
      ],
    );
    assert.deepEqual(
      reads.filter((path) =>
        manifests.some((manifest) => manifest.path === path),
      ),
      manifests
        .filter((manifest) => manifest.path !== excluded.path)
        .map((manifest) => manifest.path),
    );
  },
);

test(
  'fetches a small remote Parquet file once for a full scan and uses ranges for selective reads',
  async (t) => {
    const directory = await mkdtemp(join(tmpdir(), 'iceberg-remote-parquet-'));
    t.after(() => rm(directory, { recursive: true, force: true }));
    const shape = {
      ...schema,
      fields: [
        ...schema.fields,
        { id: 2, name: 'payload', type: 'string', required: true },
      ],
    };
    const rows = Array.from({ length: 16 }, (_, id) => ({
      id: BigInt(id),
      payload: id + 'x'.repeat(8192),
    }));
    let table = await LocalTable.create(directory, shape, {
      properties: { 'write.parquet.compression-codec': 'uncompressed' },
    });
    table = await table.append(rows);
    const [task] = await table.planFiles();
    const local = task.file.path;
    const remote = 's3://fixture/data.parquet';
    task.file.path = remote;
    const full = [];
    const ranges = [];
    const io = {
      async read(path, ...args) {
        if (path === remote) {
          full.push(path);
        }
        return localFileIO.read(path === remote ? local : path, ...args);
      },
      async readRange(path, offset, length, ...args) {
        assert.equal(path, remote);
        ranges.push(length);
        return localFileIO.readRange(local, offset, length, ...args);
      },
    };
    const opened = await IcebergTable.fromMetadata(table.metadataLocation, io);
    assert.deepEqual(await Array.fromAsync(opened.scan({}, [task])), rows);
    assert.deepEqual(full, [remote]);
    assert.deepEqual(ranges, []);
    assert.deepEqual(
      await Array.fromAsync(opened.scan({ columns: ['id'], limit: 1 }, [task])),
      [{ id: 0n }],
    );
    assert.deepEqual(full, [remote]);
    assert.ok(
      ranges.length &&
        BigInt(ranges.reduce((sum, n) => sum + n, 0)) < task.file.fileSize,
    );
  },
);

test(
  'fetches small remote Parquet data while waiting for its position deletes',
  { timeout: 5000 },
  async (t) => {
    const root = 's3://bucket/position-read-ahead';
    const dataPath = root + '/data.parquet';
    const laterPath = root + '/later.parquet';
    const deletePath = root + '/position-deletes.parquet';
    const data = Buffer.from(encodeParquet(schema, [{ id: 1n }, { id: 2n }]));
    const deletes = Buffer.from(encodeParquet(positionSchema, [
      { file_path: dataPath, pos: 0n },
    ]));
    const dataStarted = Promise.withResolvers();
    const deleteStarted = Promise.withResolvers();
    const releaseDelete = Promise.withResolvers();
    const dataReads = [];
    const io = {
      async read(path) {
        assert.fail(`Unexpected full read of ${path}`);
      },
      readRange: checkedRangeReader(async (path, offset, length, size) => {
        if (path === dataPath || path === laterPath) {
          assert.equal(size, BigInt(data.length));
          if (path === dataPath) {
            dataReads.push([offset, length]);
            dataStarted.resolve();
          }
          return data.subarray(Number(offset), Number(offset) + length);
        }
        assert.equal(path, deletePath);
        assert.equal(size, BigInt(deletes.length));
        deleteStarted.resolve();
        await releaseDelete.promise;
        return deletes.subarray(Number(offset), Number(offset) + length);
      }),
    };
    const metadata = {
      ...createMetadata(root, schema, { formatVersion: 2 }),
      snapshots: [{
        'snapshot-id': 7n, 'sequence-number': 1n, 'timestamp-ms': 1,
        'schema-id': 0, 'manifest-list': root + '/unused',
      }],
      'current-snapshot-id': 7n,
    };
    const task = {
      file: {
        path: dataPath, format: 'PARQUET', content: 0, partition: {},
        recordCount: 2n, fileSize: BigInt(data.length),
      },
      specId: 0, snapshotId: 7n, dataSequenceNumber: 1n,
      fileSequenceNumber: 1n,
      deletes: [{ file: {
        path: deletePath, format: 'PARQUET', content: 1, partition: {},
        recordCount: 1n, fileSize: BigInt(deletes.length),
      } }],
    };
    const scan = scanRows(io, metadata, {}, [task, {
      ...task, file: { ...task.file, path: laterPath }, deletes: [],
    }]);
    const first = scan.next();
    try {
      await Promise.race([
        Promise.all([dataStarted.promise, deleteStarted.promise]),
        first.then(() => assert.fail('A row was returned before its deletes')),
        waitForAbort(t.signal, { resolve() {} }),
      ]);
      assert.deepEqual(dataReads, [[0n, data.length]]);
    } finally {
      releaseDelete.resolve();
    }
    assert.deepEqual(await first, { done: false, value: { id: 2n } });
    assert.deepEqual(await Array.fromAsync(scan), [{ id: 1n }, { id: 2n }]);
    assert.deepEqual(dataReads, [[0n, data.length]]);
  },
);

test(
  'column batches combine Parquet files with and without deletes in projection order',
  async (t) => {
    const directory = await mkdtemp(join(tmpdir(), 'iceberg-parquet-columns-'));
    t.after(() => rm(directory, { recursive: true, force: true }));
    const stored = {
      ...schema,
      fields: [
        ...schema.fields,
        { id: 2, name: '7', type: 'string', required: true },
        {
          id: 3,
          name: 'details',
          required: false,
          type: {
            type: 'struct',
            fields: [{ id: 4, name: 'value', type: 'double', required: false }],
          },
        },
      ],
    };
    let table = await LocalTable.create(directory, stored, {
      formatVersion: 3,
      properties: {
        'write.parquet.page-row-limit': '2',
      },
    });
    table = await table.append([
      { id: 1n, 7: 'one', details: null },
      { id: 2n, 7: 'two', details: { value: NaN } },
      { id: 3n, 7: 'three', details: { value: -0 } },
      { id: 4n, 7: 'four', details: { value: 0 } },
    ]);
    table = await table.updateSchema({
      ...stored,
      fields: [
        stored.fields[0],
        { ...stored.fields[1], name: '8' },
        stored.fields[2],
        {
          id: 5,
          name: 'note',
          type: 'string',
          required: true,
          'initial-default': 'old',
          'write-default': 'new',
        },
      ],
    });
    table = await table.append([
      { id: 5n, 8: 'five', details: { value: null } },
      { id: 6n, 8: 'six', details: { value: Infinity } },
    ]);
    const [latest] = await table.planFiles({
      where: { op: 'eq', column: 'id', value: 5n },
    });
    table = await table.deletePositions([
      { path: latest.file.path, position: 0n },
    ]);
    const options = { columns: ['id', 'details', '8', 'note'], batchSize: 3 };
    const batches = await Array.fromAsync(table.scanColumns(options));
    assert.deepEqual(batches, [
      {
        rowCount: 3,
        columns: {
          id: [6n, 1n, 2n],
          details: [{ value: Infinity }, null, { value: NaN }],
          8: ['six', 'one', 'two'],
          note: ['new', 'old', 'old'],
        },
      },
      {
        rowCount: 2,
        columns: {
          id: [3n, 4n],
          details: [{ value: -0 }, { value: 0 }],
          8: ['three', 'four'],
          note: ['old', 'old'],
        },
      },
    ]);
    const rows = batches.flatMap(({ rowCount, columns }) =>
      Array.from({ length: rowCount }, (_, index) =>
        Object.fromEntries(
          Object.entries(columns).map(([name, values]) => [
            name,
            values[index],
          ]),
        ),
      ),
    );
    assert.deepEqual(rows, await Array.fromAsync(table.scan(options)));
  },
);

test(
  'projects and filters reserved metadata columns across row, column, and Arrow scans',
  async (t) => {
    const directory = await mkdtemp(
      join(tmpdir(), 'iceberg-metadata-columns-'),
    );
    t.after(() => rm(directory, { recursive: true, force: true }));
    const definition = {
      ...schema,
      fields: [
        ...schema.fields,
        { id: 2, name: 'shard', type: 'int', required: true },
        { id: 3, name: 'payload', type: 'string', required: true },
      ],
    };
    const shard = {
      'source-id': 2,
      'field-id': 1000,
      name: 'shard',
      transform: 'identity',
    };
    let table = await LocalTable.create(directory, definition, {
      formatVersion: 3,
      partitionSpec: {
        'spec-id': 0,
        fields: [shard],
      },
      properties: {
        'write.parquet.row-group-size-bytes': '4096',
        'write.parquet.page-row-limit': '3',
        'write.parquet.compression-codec': 'uncompressed',
        'parquet.enable.dictionary': 'false',
      },
    });
    const makeRow = (id) => ({
      id: BigInt(id),
      shard: 11,
      payload: id + 'x'.repeat(1000),
    });
    table = await table.append(
      Array.from({ length: 12 }, (_, i) => makeRow(i)),
    );
    const [{ file: old }] = await table.planFiles();
    table = await table.deletePositions([{ path: old.path, position: 3n }]);
    table = await table.deleteEqual(['id', 'shard'], [{ id: 5n, shard: 11 }], {
      partitionSpec: 'current',
    });
    table = await table.updatePartitionSpec([
      shard,
      {
        'source-id': 1,
        'field-id': 1001,
        name: 'bucket',
        transform: 'bucket[4]',
      },
    ]);
    table = await table.append([makeRow(12)]);
    const tasks = await table.planFiles();
    const split = splitScanTasks(tasks, 1n);
    const current = tasks.find((task) => task.specId === 1);
    assert.ok(split.length > tasks.length);
    const columns = [
      '_file',
      'id',
      '_pos',
      '_spec_id',
      '_partition',
      '_deleted',
    ];
    const where = {
      op: 'and',
      predicates: [
        { op: 'eq', column: ['_partition', 'shard'], value: 11 },
        {
          op: 'or',
          predicates: [
            { op: 'eq', column: '_deleted', value: true },
            {
              op: 'eq',
              left: { type: 'reference', id: 2147483643 },
              right: { type: 'literal', value: 1 },
            },
          ],
        },
      ],
    };
    const options = { columns, where };
    const sorted = (rows) => rows.toSorted((a, b) => Number(a.id - b.id));
    const expected = [3n, 5n]
      .map((id) => ({
        _file: old.path,
        id,
        _pos: id,
        _spec_id: 0,
        _partition: { shard: 11, bucket: null },
        _deleted: true,
      }))
      .concat({
        _file: current.file.path,
        id: 12n,
        _pos: 0n,
        _spec_id: 1,
        _partition: { shard: 11, bucket: current.file.partition.bucket },
        _deleted: false,
      });
    assert.deepEqual(
      sorted(await Array.fromAsync(table.scan(options, split))),
      expected,
    );
    assert.deepEqual(
      sorted(
        (
          await Array.fromAsync(
            table.scanRowBatches({ ...options, batchSize: 2 }, split),
          )
        ).flat(),
      ),
      expected,
    );
    const columnBatches = await Array.fromAsync(
      table.scanColumns({ ...options, batchSize: 2 }, split),
    );
    assert.deepEqual(
      sorted(
        columnBatches.flatMap((batch) =>
          batch.columns.id.map((_, index) =>
            Object.fromEntries(
              columns.map((name) => [name, batch.columns[name][index]]),
            ),
          ),
        ),
      ),
      expected,
    );
    const arrow = await Array.fromAsync(
      scanArrow(table, { ...options, batchSize: 2 }, split),
    );
    assert.deepEqual(
      arrow[0].schema.fields.map((field) => field.name),
      columns,
    );
    assert.deepEqual(
      sorted(
        arrow.flatMap((batch) =>
          Array.from(batch.getChild('id'), (id, row) => ({
            id,
            _file: batch.getChild('_file').get(row),
            _pos: batch.getChild('_pos').get(row),
            _spec_id: batch.getChild('_spec_id').get(row),
            _partition: batch.getChild('_partition').get(row),
            _deleted: batch.getChild('_deleted').get(row),
          })),
        ),
      ),
      expected,
    );
    assert.equal(
      await table.countRows({
        where: { op: 'eq', column: '_deleted', value: true },
      }),
      2n,
    );
    assert.equal(await table.countRows(), 11n);
    assert.deepEqual(
      await Array.fromAsync(
        table.scan({
          columns: ['id'],
          where: { op: 'eq', column: '_pos', value: 3n },
        }),
      ),
      [],
    );
  },
);

test('prunes data files with a mixed data and metadata predicate', async (t) => {
  const root = await mkdtemp(join(tmpdir(), 'iceberg-mixed-predicate-'));
  t.after(() => rm(root, { recursive: true, force: true }));
  let table = await LocalTable.create(root, schema);
  table = await table.append([{ id: 1n }, { id: 2n }]);
  table = await table.append([{ id: 3n }, { id: 4n }]);
  const reads = new Set();
  const opened = await IcebergTable.fromMetadata(table.metadataLocation, {
    ...localFileIO,
    readRange(location, ...args) {
      if (location.endsWith('.parquet')) {
        reads.add(location);
      }
      return localFileIO.readRange(location, ...args);
    },
  });
  const data = { op: 'lt', column: 'id', value: 3n };
  const position = { op: 'eq', column: '_pos', value: 1n };

  assert.deepEqual(await Array.fromAsync(opened.scan({
    where: { op: 'and', predicates: [data, position] },
  })), [{ id: 2n }]);
  assert.equal(reads.size, 1);

  assert.deepEqual((await Array.fromAsync(opened.scan({
    where: { op: 'or', predicates: [data, position] },
  }))).map(({ id }) => id).sort(), [1n, 2n, 4n]);
  assert.equal(reads.size, 2);
});

test(
  'recovers typed partition metadata from manifests after the source schema expires',
  async (t) => {
    const root = await mkdtemp(
      join(tmpdir(), 'iceberg-historical-partition-column-'),
    );
    t.after(() => rm(root, { recursive: true, force: true }));
    const shard = { id: 2, name: 'shard', required: true, type: 'int' };
    const original = { ...schema, fields: [...schema.fields, shard] };
    const partitionSpec = {
      'spec-id': 0,
      fields: [
        {
          'source-id': 2,
          'field-id': 1000,
          name: 'shard',
          transform: 'identity',
        },
      ],
    };
    for (const formatVersion of [1, 2, 3]) {
      const directory = join(root, String(formatVersion));
      const encryption = formatVersion === 3 ? fixtureEncryption : undefined;
      const properties = encryption
        ? { 'encryption.key-id': fixtureMasterKeyId }
        : undefined;
      let table = await LocalTable.create(directory, original, {
        formatVersion,
        partitionSpec,
        properties,
      });
      table = await table.append([{ id: 1n, shard: 11 }], {
        format: 'avro',
        encryption,
      });
      table = await table.updateSchema({
        ...original,
        fields: [...schema.fields, { ...shard, type: 'long' }],
      });
      table = await table.append([{ id: 2n, shard: 4294967296n }], {
        format: 'avro',
        encryption,
      });
      const replacement =
        formatVersion === 1
          ? [{ ...partitionSpec.fields[0], transform: 'void' }]
          : [];
      table = await table.updatePartitionSpec(replacement);
      table = await table.updateSchema(schema);
      table = await table.append([{ id: 3n }], { format: 'avro', encryption });
      table = await table.expireSnapshots({
        olderThan: Date.now() + 1000,
        encryption,
      });
      const metadata = structuredClone(table.metadata);
      assert.equal(metadata.snapshots.length, 1);
      metadata.schemas = metadata.schemas.filter(
        (item) => item['schema-id'] === metadata['current-schema-id'],
      );
      await writeFile(
        new URL(table.metadataLocation),
        stringifyIcebergJson(metadata),
      );
      const reopened = await LocalTable.open(directory);
      const columns = ['id', '_partition'];
      const sorted = (rows) => rows.toSorted((a, b) => Number(a.id - b.id));
      const expected = [
        { id: 1n, _partition: { shard: 11n } },
        { id: 2n, _partition: { shard: 4294967296n } },
        { id: 3n, _partition: { shard: null } },
      ];
      const where = {
        op: 'eq',
        column: ['_partition', 'shard'],
        value: 4294967296n,
      };
      assert.deepEqual(
        sorted(await Array.fromAsync(reopened.scan({ columns, encryption }))),
        expected,
      );
      assert.deepEqual(
        (
          await Array.fromAsync(
            reopened.scanRowBatches({ columns, where, encryption }),
          )
        ).flat(),
        [expected[1]],
      );
      assert.deepEqual(
        await Array.fromAsync(
          reopened.scanColumns({ columns, where, encryption }),
        ),
        [
          {
            rowCount: 1,
            columns: { id: [2n], _partition: [{ shard: 4294967296n }] },
          },
        ],
      );
      const [arrow] = await Array.fromAsync(
        scanArrow(reopened, { columns, where, encryption }),
      );
      assert.equal(
        arrow.getChild('_partition').get(0).shard,
        4294967296n,
      );
      const [filtered] = await Array.fromAsync(
        scanArrow(reopened, { where, encryption }),
      );
      assert.deepEqual(
        filtered.schema.fields.map((field) => field.name),
        ['id'],
      );
      assert.equal(await reopened.countRows({ where, encryption }), 1n);
    }
  },
);

test('not-nan scans keep null rows and null-only files and partitions', async (
  t) => {
  const directory = await mkdtemp(join(tmpdir(), 'iceberg-not-nan-'));
  t.after(() => rm(directory, { recursive: true, force: true }));
  const definition = {
    ...schema,
    fields: [
      ...schema.fields,
      { id: 2, name: 'score', type: 'double', required: false },
    ],
  };
  const partitionSpec = {
    'spec-id': 0,
    fields: [
      {
        'source-id': 2,
        'field-id': 1000,
        name: 'score',
        transform: 'identity',
      },
    ],
  };
  for (const partitioned of [false, true]) {
    let table = await LocalTable.create(
      join(directory, String(partitioned)),
      definition,
      {
        formatVersion: 2,
        ...(partitioned && { partitionSpec }),
      },
    );
    table = await table.append([
      { id: 1n, score: null },
      { id: 2n, score: 1.5 },
      { id: 3n, score: NaN },
    ]);
    table = await table.append([{ id: 4n, score: null }]);
    table = await table.append([{ id: 5n, score: NaN }]);
    table = await LocalTable.open(table.directory);
    const where = { op: 'not-nan', column: 'score' };
    const isNaN = { op: 'is-nan', column: 'score' };
    const ids = async (filter) =>
      (await Array.fromAsync(table.scan({ where: filter, columns: ['id'] })))
        .map((row) => row.id)
        .sort();
    assert.deepEqual(await ids(where), [1n, 2n, 4n]);
    assert.deepEqual(await ids({ op: 'not', predicate: isNaN }), [1n, 2n, 4n]);
    assert.deepEqual(await ids({ op: 'not', predicate: where }), [3n, 5n]);
    assert.equal(await table.countRows({ where }), 3n);
    assert.equal(
      (await table.planFiles({ where })).length,
      partitioned ? 3 : 2,
    );
  }
});

test(
  'filtered Parquet column batches preserve nested projections and row deletes across splits',
  async (t) => {
    const directory = await mkdtemp(
      join(tmpdir(), 'iceberg-filtered-columns-'),
    );
    t.after(() => rm(directory, { recursive: true, force: true }));
    const definition = {
      ...schema,
      fields: [
        ...schema.fields,
        {
          id: 2,
          name: 'details',
          required: false,
          type: {
            type: 'struct',
            fields: [
              { id: 3, name: 'label', type: 'string', required: true },
              { id: 4, name: 'code', type: 'int', required: false },
            ],
          },
        },
        { id: 5, name: 'key', type: 'long', required: true },
        { id: 6, name: 'score', type: 'double', required: true },
      ],
    };
    const rows = Array.from({ length: 120 }, (_, i) => ({
      id: BigInt(i),
      key: BigInt(i % 13),
      score: i % 11 ? i : NaN,
      details:
        i % 7
          ? { label: i + 'x'.repeat(300), code: i % 5 ? i % 4 : null }
          : null,
    }));
    const where = {
      op: 'and',
      predicates: [
        { op: 'gte', column: 'details.code', value: 2 },
        { op: 'not-nan', column: 'score' },
        {
          op: 'lt',
          left: { type: 'reference', id: 1 },
          right: { type: 'literal', value: 108n },
        },
      ],
    };
    const positions = [2n, 31n, 67n];
    const keys = [3n, 7n];
    for (const formatVersion of [1, 2, 3]) {
      let table = await LocalTable.create(
        join(directory, String(formatVersion)),
        definition,
        {
          formatVersion,
          properties: {
            'write.parquet.row-group-size-bytes': '3600',
            'write.parquet.page-row-limit': '6',
            'write.parquet.compression-codec': 'uncompressed',
            'parquet.enable.dictionary': 'false',
          },
        },
      );
      table = await table.append(rows);
      if (formatVersion > 1) {
        const [{ file }] = await table.planFiles();
        table = await table.deletePositions(
          positions.map((position) => ({ path: file.path, position })),
        );
        table = await table.deleteEqual(
          ['key'],
          keys.map((key) => ({ key })),
        );
      }
      const tasks = splitScanTasks(await table.planFiles(), 1n);
      assert.ok(tasks.length > 2);
      const expected = rows.filter(
        (row) =>
          row.details?.code >= 2 &&
          !Number.isNaN(row.score) &&
          row.id < 108n &&
          (formatVersion === 1 ||
            (!positions.includes(row.id) && !keys.includes(row.key))),
      );
      const options = {
        where,
        batchSize: 3,
        fileConcurrency: 3,
        rowGroupConcurrency: 2,
      };
      const batches = await Array.fromAsync(
        table.scanColumns(
          { ...options, columns: ['details.label', 'id'] },
          tasks,
        ),
      );
      assert.deepEqual(
        batches.flatMap((batch) => batch.columns.id),
        expected.map((row) => row.id),
      );
      assert.deepEqual(
        batches.flatMap((batch) => batch.columns.details),
        expected.map((row) => ({ label: row.details.label })),
      );
      assert.ok(
        batches.every(
          (batch) =>
            batch.rowCount <= 3 && !Object.hasOwn(batch.columns, 'key'),
        ),
      );
      assert.deepEqual(
        await Array.fromAsync(
          table.scanColumns({ ...options, columns: [] }, tasks),
        ),
        batches.map(({ rowCount }) => ({ rowCount, columns: {} })),
      );
    }
  },
);

test(
  'Parquet scans omit a proven filter column and keep deletes and uncertain predicates',
  async (t) => {
    const directory = await mkdtemp(
      join(tmpdir(), 'iceberg-strict-file-filter-'),
    );
    t.after(() => rm(directory, { recursive: true, force: true }));
    const definition = {
      ...schema,
      fields: [
        { id: 2, name: 'gate', type: 'string', required: false },
        ...schema.fields,
      ],
    };
    let table = await LocalTable.create(directory, definition, {
      formatVersion: 3,
      properties: {
        'write.parquet.compression-codec': 'uncompressed',
        'parquet.enable.dictionary': 'false',
        'write.metadata.metrics.column.gate': 'full',
      },
    });
    const gate = 'included-' + 'x'.repeat(512);
    table = await table.append(
      Array.from({ length: 80 }, (_, id) => ({ id: BigInt(id), gate })),
    );
    const [{ file: matching }] = await table.planFiles();
    table = await table.append([
      { id: 80n, gate: null },
      { id: 81n, gate: 'outside' },
      { id: 82n, gate },
    ]);
    table = await table.deletePositions([
      { path: matching.path, position: 10n },
    ]);
    table = await table.deleteEqual(['id'], [{ id: 20n }]);
    const parquet = parquetMetadata(await localFileIO.read(matching.path));
    const [chunk] = parquet.row_groups[0].columns;
    assert.deepEqual(chunk.meta_data.path_in_schema, ['gate']);
    const gateByte =
      chunk.meta_data.data_page_offset +
      chunk.meta_data.total_compressed_size / 2n;
    let readGate = false;
    const opened = await IcebergTable.fromMetadata(table.metadataLocation, {
      ...localFileIO,
      readRange(path, offset, length, ...rest) {
        if (
          path === matching.path &&
          offset <= gateByte &&
          gateByte < offset + BigInt(length)
        ) {
          readGate = true;
        }
        return localFileIO.readRange(path, offset, length, ...rest);
      },
    });
    const where = {
      op: 'and',
      predicates: [
        { op: 'gte', column: 'gate', value: 'i' },
        { op: 'lt', column: 'gate', value: 'j' },
      ],
    };
    const options = {
      columns: ['id'],
      where,
      fileConcurrency: 2,
      batchSize: 13,
    };
    const expected = Array.from({ length: 80 }, (_, id) => BigInt(id))
      .filter((id) => id !== 10n && id !== 20n)
      .concat(82n);
    const batches = await Array.fromAsync(opened.scanColumns(options));
    assert.deepEqual(
      batches
        .flatMap(({ columns }) => columns.id)
        .sort((a, b) => Number(a - b)),
      expected,
    );
    assert.deepEqual(
      (await Array.fromAsync(opened.scan(options)))
        .map((row) => row.id)
        .sort((a, b) => Number(a - b)),
      expected,
    );
    assert.equal(readGate, false);

    const [mixed] = (await opened.planFiles()).filter(
      ({ file }) => file.path !== matching.path,
    );
    const supplied = {
      ...mixed,
      file: {
        ...mixed.file,
        lowerBounds: matching.lowerBounds,
        upperBounds: matching.upperBounds,
        nullCounts: matching.nullCounts,
      },
    };
    const selected = await Array.fromAsync(
      opened.scanColumns(options, [supplied]),
    );
    assert.deepEqual(selected, [{ rowCount: 1, columns: { id: [82n] } }]);
  },
);

test(
  'filtered column batches yield an earlier match before a later row fails',
  async (t) => {
    const directory = await mkdtemp(join(tmpdir(), 'iceberg-filter-order-'));
    t.after(() => rm(directory, { recursive: true, force: true }));
    const definition = {
      ...schema,
      fields: [
        ...schema.fields,
        { id: 2, name: 'width', type: 'int', required: true },
      ],
    };
    const table = await (
      await LocalTable.create(directory, definition)
    ).append([
      { id: 2n, width: 2 },
      { id: 3n, width: 0 },
    ]);
    const where = {
      op: 'or',
      predicates: [
        { op: 'gte', column: 'id', value: 2n },
        {
          op: 'eq',
          left: {
            type: 'apply',
            function: 'truncate',
            arguments: [
              { type: 'reference', id: 2 },
              { type: 'reference', id: 1 },
            ],
          },
          right: { type: 'literal', value: 2n },
        },
      ],
    };
    const scan = table.scanColumns({ where, columns: ['id'], batchSize: 1 });
    assert.deepEqual(await scan.next(), {
      value: { rowCount: 1, columns: { id: [2n] } },
      done: false,
    });
    await assert.rejects(scan.next(), /width must be positive/);
  },
);

for (const formatVersion of [2, 3]) {
  test(
    'v' +
      `${formatVersion}` +
      ' Parquet column batches apply position deletes across pages and ' +
      'batch boundaries',
    async (t) => {
      const directory = await mkdtemp(
        join(tmpdir(), 'iceberg-column-position-'),
      );
      t.after(() => rm(directory, { recursive: true, force: true }));
      let table = await LocalTable.create(directory, schema, {
        formatVersion,
        properties: {
          'write.parquet.page-row-limit': '128',
          'write.parquet.row-group-size-bytes': '128',
          'write.delete.format.default': 'parquet',
        },
      });
      const rows = Array.from({ length: 6_500 }, (_, id) => ({
        id: BigInt(id),
      }));
      table = await table.append(rows);
      const [{ file }] = await table.planFiles();
      const first = [
        ...Array.from({ length: 256 }, (_, index) => index),
        4095,
        4097,
      ];
      const second = [128, 256, 4096, 4097, 6499];
      for (const positions of [first, second]) {
        table = await table.deletePositions(
          positions.map((position) => ({ path: file.path, position })),
        );
      }
      const [task] = await table.planFiles();
      const { deletes } = task;
      assert.equal(deletes.length, formatVersion === 2 ? 2 : 1);
      const removed = new Set([...first, ...second].map(BigInt));
      const expected = rows
        .filter(({ id }) => !removed.has(id))
        .map(({ id }) => id);
      for (const batchSize of [128, 4501]) {
        const batches = await Array.fromAsync(
          table.scanColumns({ columns: ['id'], batchSize }),
        );
        assert.deepEqual(
          batches.flatMap(({ columns }) => columns.id),
          expected,
        );
        assert.deepEqual(
          batches.map(({ rowCount, columns }) => {
            assert.equal(rowCount, columns.id.length);
            return rowCount;
          }),
          Array.from(
            { length: Math.ceil(expected.length / batchSize) },
            (_, index) =>
              Math.min(batchSize, expected.length - index * batchSize),
          ),
        );
        const counts = await Array.fromAsync(
          table.scanColumns({ columns: [], batchSize }),
        );
        assert.deepEqual(
          counts,
          batches.map(({ rowCount }) => ({ rowCount, columns: {} })),
        );
        const splits = splitScanTasks([task], 1n);
        assert.ok(splits.length > 2);
        const options = {
          batchSize,
          fileConcurrency: 3,
          rowGroupConcurrency: 2,
        };
        assert.deepEqual(
          await Array.fromAsync(
            table.scanColumns({ ...options, columns: ['id'] }, splits),
          ),
          batches,
        );
        assert.deepEqual(
          await Array.fromAsync(
            table.scanColumns({ ...options, columns: [] }, splits),
          ),
          counts,
        );
      }
    },
  );
}

test(
  'split position indexes tolerate unsorted legacy deletes and check conflicting file sizes',
  async (t) => {
    const directory = await mkdtemp(join(tmpdir(), 'iceberg-position-index-'));
    t.after(() => rm(directory, { recursive: true, force: true }));
    const created = await LocalTable.create(directory, schema, {
      formatVersion: 2,
      properties: {
        'write.parquet.page-row-limit': '128',
        'write.parquet.row-group-size-bytes': '128',
        'write.delete.format.default': 'parquet',
      },
    });
    const rows = Array.from({ length: 4096 }, (_, id) => ({ id: BigInt(id) }));
    const table = await created.append(rows);
    const [{ file }] = await table.planFiles();
    const original = await table.deletePositions([
      { path: file.path, position: 0n },
    ]);
    const [task] = await original.planFiles();
    const [deletion] = task.deletes;
    const removed = [4095n, 127n, 1024n, 127n, 2048n, 0n];
    let bytes = encodeParquet(
      positionSchema,
      removed.map((pos) => ({ file_path: file.path, pos })),
    );
    const deleteFile = {
      ...deletion.file,
      fileSize: BigInt(bytes.byteLength),
      recordCount: BigInt(removed.length),
    };
    const splits = splitScanTasks(
      [{ ...task, deletes: [{ ...deletion, file: deleteFile }] }],
      1n,
    );
    assert.ok(splits.length > 2);
    const opened = await IcebergTable.fromMetadata(original.metadataLocation, {
      read(path) {
        return path === deleteFile.path
          ? Promise.resolve(bytes)
          : localFileIO.read(path);
      },
    });
    const options = { columns: ['id'], batchSize: 3, fileConcurrency: 3 };
    const expected = rows
      .filter(({ id }) => !removed.includes(id))
      .map(({ id }) => id);
    assert.deepEqual(
      (await Array.fromAsync(opened.scanColumns(options, splits))).flatMap(
        (batch) => batch.columns.id,
      ),
      expected,
    );
    const reversed = splits.toReversed();
    const reverseRows = await Array.fromAsync(
      opened.scan({ columns: ['id'] }, reversed),
    );
    const { row_groups: groups } = parquetMetadata(
      await localFileIO.read(file.path),
    );
    assert.equal(reversed.length, groups.length);
    let end = rows.length;
    const expectedReverse = groups.toReversed().flatMap((group) => {
      const start = end - Number(group.num_rows);
      const visible = rows
        .slice(start, end)
        .filter(({ id }) => !removed.includes(id));
      end = start;
      return visible;
    });
    assert.deepEqual(reverseRows, expectedReverse);
    const reverseBatches = await Array.fromAsync(
      opened.scanColumns(options, reversed),
    );
    assert.deepEqual(
      reverseBatches.flatMap((batch) => batch.columns.id),
      reverseRows.map((row) => row.id),
    );
    const [first, next] = splits;
    const conflicting = {
      ...next,
      deletes: [
        {
          ...deletion,
          file: { ...deleteFile, fileSize: deleteFile.fileSize + 1n },
        },
      ],
    };
    await assert.rejects(
      Array.fromAsync(
        opened.scanColumns({ columns: ['id'] }, [first, conflicting]),
      ),
      /Unexpected length/,
    );

    bytes = encodeParquet(
      positionSchema,
      Array.from({ length: 4097 }, (_, index) => ({
        file_path: file.path,
        pos: index < 4096 ? 0n : -1n,
      })),
    );
    const invalid = {
      ...first,
      deletes: [
        {
          ...deletion,
          file: {
            ...deleteFile,
            fileSize: BigInt(bytes.byteLength),
            recordCount: 4097n,
          },
        },
      ],
    };
    await assert.rejects(
      opened.scanColumns({ columns: ['id'] }, [invalid]).next(),
      /Invalid negative delete position/,
    );
  },
);

async function createTable(t, formatVersion) {
  const path = await mkdtemp(join(tmpdir(), 'iceberg-manifest-reads-'));
  t.after(() => rm(path, { recursive: true, force: true }));
  let table = await LocalTable.create(path, schema, {
    formatVersion,
    properties: {
      'commit.manifest-merge.enabled': 'false',
    },
  });
  for (let id = 0n; id < 12n; id += 2n) {
    table = await table.append([{ id }, { id: id + 1n }]);
  }
  return table;
}

test('rejects a v3 deletion vector that predates its data file', async (t) => {
  const directory = await mkdtemp(join(tmpdir(), 'iceberg-vector-sequence-'));
  t.after(() => rm(directory, { recursive: true, force: true }));
  let table = await LocalTable.create(directory, schema, { formatVersion: 3 });
  table = await table.append([{ id: 1n }]);
  table = await table.append([{ id: 2n }]);
  const target = (await table.planFiles()).find((task) =>
    task.dataSequenceNumber === 2n
  );
  assert.ok(target);
  table = await table.deletePositions([
    { path: target.file.path, position: 0n },
  ]);
  const snapshot = selectSnapshot(table.metadata);
  const listPath = new URL(snapshot['manifest-list']);
  const list = readManifestList(await readFile(listPath));
  const manifest = list.find((file) => file.content === 1);
  assert.ok(manifest);
  const path = new URL(manifest.path);
  const spec = table.metadata['partition-specs'][0];
  const [entry] = readManifest(await readFile(path), manifest, spec);
  const error = {
    icebergCode: 'INVALID_METADATA',
    message: /Deletion vector predates data file/,
  };

  for (const sequence of [3n, 2n, 1n]) {
    const bytes = encodeManifest({ version: 3, schema, spec, content: 1 }, [
      { ...entry, dataSequenceNumber: sequence },
    ]);
    manifest.length = BigInt(bytes.length);
    manifest.minSequenceNumber = sequence;
    await writeFile(path, bytes);
    await writeFile(listPath, encodeManifestList(
      3, snapshot['snapshot-id'], snapshot['parent-snapshot-id'],
      snapshot['sequence-number'], list, snapshot['first-row-id'],
    ));
    const opened = await LocalTable.open(directory);
    if (sequence < 2n) {
      await assert.rejects(opened.planFiles(), error);
      await assert.rejects(Array.fromAsync(opened.scan()), error);
      await assert.rejects(opened.countRows(), error);
    } else {
      const tasks = await opened.planFiles();
      const task = tasks.find(({ file }) => file.path === target.file.path);
      assert.equal(task?.deletes[0]?.dataSequenceNumber, sequence);
      assert.deepEqual(await Array.fromAsync(opened.scan()), [{ id: 1n }]);
      assert.equal(await opened.countRows(), 1n);
    }
  }
});

test(
  'indexes v2 position deletes with equal path bounds against a single data file',
  async (t) => {
    let table = await createTable(t, 2);
    const [{ file: target }] = await table.planFiles();
    table = await table.deletePositions([{ path: target.path, position: 0n }]);
    const snapshot = selectSnapshot(table.metadata);
    const listPath = new URL(snapshot['manifest-list']);
    const list = readManifestList(await readFile(listPath));
    const manifest = list.find((file) => file.content === 1);
    const manifestPath = new URL(manifest.path);
    const spec = table.metadata['partition-specs'][0];
    const [entry] = readManifest(await readFile(manifestPath), manifest, spec);
    const pathId = positionSchema.fields[0].id;
    assert.equal(
      Buffer.from(entry.file.lowerBounds.get(pathId)).toString(),
      target.path,
    );
    for (const upperBounds of [null, entry.file.upperBounds]) {
      const bytes = encodeManifest({ version: 2, schema, spec, content: 1 }, [
        {
          ...entry,
          file: { ...entry.file, referencedDataFile: null, upperBounds },
        },
      ]);
      manifest.length = BigInt(bytes.length);
      await writeFile(manifestPath, bytes);
      await writeFile(
        listPath,
        encodeManifestList(
          2,
          snapshot['snapshot-id'],
          snapshot['parent-snapshot-id'],
          snapshot['sequence-number'],
          list,
        ),
      );
      const opened = await LocalTable.open(table.directory);
      const attached = (await opened.planFiles()).filter(
        (task) => task.deletes.length,
      );
      assert.equal(attached.length, upperBounds ? 1 : 6);
      if (upperBounds) {
        assert.equal(attached[0].file.path, target.path);
        assert.equal(
          attached[0].deletes[0].file.referencedDataFile,
          target.path,
        );
        assert.equal(attached[0].deletes[0].file.lowerBounds, null);
      }
      assert.equal(await opened.countRows(), 11n);
    }
  },
);

test(
  'skips mismatched deletion vectors and rejects legacy position deletes',
  async (t) => {
    const shape = {
      ...schema,
      fields: [
        ...schema.fields,
        { id: 2, name: 'p', type: 'int', required: true },
      ],
    };
    const partitionSpec = {
      'spec-id': 0,
      fields: [
        { 'source-id': 2, 'field-id': 1000, name: 'p', transform: 'identity' },
      ],
    };
    for (const version of [2, 3]) {
      const directory = await mkdtemp(
        join(tmpdir(), 'iceberg-delete-partition-'),
      );
      t.after(() => rm(directory, { recursive: true, force: true }));
      let table = await LocalTable.create(directory, shape, {
        formatVersion: version,
        partitionSpec,
      });
      table = await table.append([
        { id: 1n, p: 1 },
        { id: 2n, p: 1 },
      ]);
      const [{ file: target }] = await table.planFiles();
      table = await table.deletePositions([
        { path: target.path, position: 0n },
      ]);
      table = await table.updatePartitionSpec([
        { 'source-id': 2, name: 'bucket_p', transform: 'bucket[4]' },
      ]);
      assert.equal(await table.countRows(), 1n);

      const metadata = structuredClone(table.metadata);
      const [originalSpec, newSpec] = metadata['partition-specs'];
      const snapshot = selectSnapshot(metadata);
      const listPath = new URL(snapshot['manifest-list']);
      const manifests = readManifestList(await readFile(listPath));
      const manifest = manifests.find((item) => item.content === 1);
      const manifestPath = new URL(manifest.path);
      const [entry] = readManifest(
        await readFile(manifestPath),
        manifest,
        originalSpec,
      );
      for (const [spec, partition, message] of [
        [originalSpec, { p: 2 }, /Mismatched partition tuples/],
        [newSpec, { bucket_p: 1 }, /Mismatched partition specs/],
      ]) {
        const file = { ...entry.file, partition };
        if (version === 2) {
          file.referencedDataFile = null;
        } // The equal file_path bounds still identify the target.
        const bytes = encodeManifest(
          { version, schema: shape, spec, content: 1 },
          [{ ...entry, file }],
        );
        manifest.length = BigInt(bytes.length);
        manifest.partitionSpecId = spec['spec-id'];
        const bound = encodeSingleValue('int', Object.values(partition)[0]);
        manifest.partitions = [{
          lowerBound: bound,
          upperBound: bound,
          containsNull: false,
          containsNaN: null,
        }];
        await writeFile(manifestPath, bytes);
        await writeFile(
          listPath,
          encodeManifestList(
            version,
            snapshot['snapshot-id'],
            snapshot['parent-snapshot-id'],
            snapshot['sequence-number'],
            manifests,
            snapshot['first-row-id'],
          ),
        );
        const opened = await LocalTable.open(directory);
        const where = { op: 'eq', column: 'p', value: 1 };
        const tasks = await opened.planFiles({ where });
        assert.equal(tasks.length, 1);
        assert.deepEqual(tasks[0].deletes, []);
        if (version === 2) {
          await assert.rejects(
            opened.planFiles({ where: { op: 'gt', column: 'p', value: 0 } }),
            message,
          );
          await assert.rejects(
            Array.fromAsync(opened.iterateTaskGroups()),
            message,
          );
          await assert.rejects(opened.countRows(), message);
          await assert.rejects(Array.fromAsync(opened.scan()), message);
        } else {
          const mismatched = await opened.planFiles({
            where: { op: 'gt', column: 'p', value: 0 },
          });
          assert.equal(mismatched.length, 1);
          assert.deepEqual(mismatched[0].deletes, []);
          assert.equal(await opened.countRows(), 2n);
          assert.equal((await Array.fromAsync(opened.scan())).length, 2);
        }
      }
    }
  },
);

test(
  'keeps manifests with incomplete bounds for empty-string partitions',
  async (t) => {
    const directory = await mkdtemp(
      join(tmpdir(), 'iceberg-manifest-summary-'),
    );
    t.after(() => rm(directory, { recursive: true, force: true }));
    const shape = {
      ...schema,
      fields: [
        ...schema.fields,
        { id: 2, name: 'label', type: 'string', required: true },
      ],
    };
    const partitionSpec = {
      'spec-id': 0,
      fields: [
        {
          'source-id': 2,
          'field-id': 1000,
          name: 'label',
          transform: 'identity',
        },
      ],
    };
    const table = await (
      await LocalTable.create(directory, shape, {
        formatVersion: 2,
        partitionSpec,
      })
    ).append([{ id: 1n, label: '' }]);
    const snapshot = selectSnapshot(table.metadata);
    const listPath = new URL(snapshot['manifest-list']);
    const manifests = readManifestList(await readFile(listPath));
    const [summary] = manifests[0].partitions;
    assert.equal(summary.lowerBound.length, 0);
    const where = { op: 'eq', column: 'label', value: '' };
    for (const [lowerBound, upperBound] of [
      [null, null],
      [Buffer.from('z'), null],
      [null, Buffer.from('z')],
    ]) {
      summary.lowerBound = lowerBound;
      summary.upperBound = upperBound;
      await writeFile(
        listPath,
        encodeManifestList(
          2,
          snapshot['snapshot-id'],
          snapshot['parent-snapshot-id'],
          snapshot['sequence-number'],
          manifests,
        ),
      );
      const opened = await LocalTable.open(directory);
      assert.equal((await opened.planFiles({ where })).length, 1);
      assert.deepEqual(await Array.fromAsync(opened.scan({ where })), [
        { id: 1n, label: '' },
      ]);
      assert.equal(await opened.countRows({ where }), 1n);
    }
  },
);

test(
  'refills the manifest window after a result is consumed',
  async () => {
    const requested = [];
    const releaseSecond = Promise.withResolvers();
    const thirdEntered = Promise.withResolvers();
    let aborted = false;
    const io = {
      async read(path, signal) {
        requested.push(path);
        if (path === '1') {
          await releaseSecond.promise;
        } else if (path === '2') {
          try {
            await waitForAbort(signal, thirdEntered);
          } finally {
            aborted = signal.aborted;
          }
        }
        return Buffer.from(path);
      },
    };
    const manifests = ['0', '1', '2'].map((path) => ({
      length: 8n * 1024n * 1024n,
      read: async (scoped) => (await scoped.read(path)).toString(),
    }));
    const plan = readManifestBatches(io, manifests, 3, 'rolling');
    try {
      assert.equal((await plan.next()).value, '0');
      assert.deepEqual(requested, ['0', '1']);
      const next = plan.next();
      await nextTick();
      assert.deepEqual(requested, ['0', '1', '2']);
      releaseSecond.resolve();
      assert.equal((await next).value, '1');
    } finally {
      releaseSecond.resolve();
      await plan.return();
    }
    assert.ok(aborted);
  },
);

test(
  'overlaps manifest reads while preserving plan order and applying all deletes',
  { timeout: 10000 },
  async (t) => {
    let table = await createTable(t, 3);
    const [latest] = await table.planFiles({
      where: { op: 'eq', column: 'id', value: 10n },
    });
    table = await table.deletePositions([
      { path: latest.file.path, position: 0n },
    ]);
    const metadata = structuredClone(table.metadata);
    const manifests = await loadSnapshotManifests(
      localFileIO,
      selectSnapshot(metadata),
      metadata,
    );
    assert.equal(manifests.length, 7);
    const paths = manifests.map((manifest) => manifest.path);
    const [first, second] = paths;
    const expected = await table.planFiles();
    const requested = [];
    const completed = [];
    const laterRead = Promise.withResolvers();
    let active = 0;
    let peak = 0;
    const opened = await IcebergTable.fromMetadata(table.metadataLocation, {
      ...localFileIO,
      async read(path) {
        if (!paths.includes(path)) {
          return localFileIO.read(path);
        }
        requested.push(path);
        peak = Math.max(peak, ++active);
        try {
          if (path === first) {
            await laterRead.promise;
          }
          const bytes = await localFileIO.read(path);
          completed.push(path);
          if (path === second) {
            laterRead.resolve();
          }
          return bytes;
        } finally {
          active--;
        }
      },
    });
    assert.deepEqual(await opened.planFiles(), expected);
    assert.deepEqual(requested, paths);
    assert.ok(completed.indexOf(second) < completed.indexOf(first));
    assert.equal(peak, 4);
    assert.deepEqual(
      (await Array.fromAsync(opened.scan())).map((row) => row.id),
      [11n, 8n, 9n, 6n, 7n, 4n, 5n, 2n, 3n, 0n, 1n],
    );
    const firstFailure = new Error('First manifest failed');
    const secondFailure = new Error('Second manifest failed');
    const failed = IcebergTable.fromMetadataJson(
      stringifyIcebergJson(metadata),
      table.metadataLocation,
      {
        ...localFileIO,
        async read(path) {
          if (path === first) {
            await nextTick();
            throw firstFailure;
          }
          if (path === second) {
            throw secondFailure;
          }
          return localFileIO.read(path);
        },
      },
    );
    await assert.rejects(
      failed.scan().next(),
      (error) => error === firstFailure,
    );
  },
);

test(
  'streams a delete-aware worker group while later manifest reads are pending',
  { timeout: 10000 },
  async (t) => {
    let table = await createTable(t, 3);
    const [first] = await table.planFiles();
    table = await table.deletePositions([
      { path: first.file.path, position: 0n },
    ]);
    const metadata = structuredClone(table.metadata);
    const manifests = await loadSnapshotManifests(
      localFileIO,
      selectSnapshot(metadata),
      metadata,
    );
    const data = manifests
      .filter((manifest) => manifest.content === 0)
      .map((manifest) => manifest.path);
    const deletes = manifests
      .filter((manifest) => manifest.content === 1)
      .map((manifest) => manifest.path);
    assert.equal(data.length, 6);
    assert.equal(deletes.length, 1);
    const options = { targetSize: 1n, lookback: 1 };
    const [expected] = await table.planTasks(options);
    assert.equal(expected[0].file.path, first.file.path);
    assert.equal(expected[0].deletes[0].file.format, 'PUFFIN');
    const requested = [];
    const started = Promise.withResolvers();
    let cancelled = false;
    const io = {
      ...localFileIO,
      async read(path, signal) {
        if (data.includes(path) || deletes.includes(path)) {
          requested.push(path);
        }
        if (path === data[3]) {
          try {
            return await waitForAbort(signal, started);
          } finally {
            cancelled = signal?.aborted;
          }
        }
        return localFileIO.read(path, signal);
      },
    };
    const groups = iterateTaskGroups(io, metadata, options);
    const next = groups.next();
    await started.promise;
    assert.deepEqual(await next, { done: false, value: expected });
    assert.deepEqual(
      (await Array.fromAsync(table.scan({}, expected))).map((row) => row.id),
      [11n],
    );
    assert.deepEqual(requested, [...deletes, ...data.slice(0, 4)]);
    assert.equal((await groups.return()).done, true);
    assert.equal(cancelled, true);
    assert.deepEqual(requested, [...deletes, ...data.slice(0, 4)]);
  },
);

test(
  'reports a later manifest failure after earlier worker groups and cancels its siblings',
  { timeout: 10000 },
  async (t) => {
    const table = await createTable(t, 2);
    const metadata = structuredClone(table.metadata);
    const manifests = await loadSnapshotManifests(
      localFileIO,
      selectSnapshot(metadata),
      metadata,
    );
    const paths = manifests.map((manifest) => manifest.path);
    const options = { targetSize: 1n, lookback: 1 };
    const [expected] = await table.planTasks(options);
    const failure = new Error('worker manifest read failed');
    const entered = Promise.withResolvers();
    let cancelled = false;
    const opened = IcebergTable.fromMetadataJson(
      stringifyIcebergJson(metadata),
      table.metadataLocation,
      {
        ...localFileIO,
        async read(path, signal) {
          if (path === paths[3]) {
            try {
              return await waitForAbort(signal, entered);
            } finally {
              cancelled = signal?.aborted;
            }
          }
          if (path === paths[2]) {
            await entered.promise;
            throw failure;
          }
          return localFileIO.read(path, signal);
        },
      },
    );
    const groups = opened.iterateTaskGroups(options);
    assert.deepEqual(await groups.next(), { done: false, value: expected });
    await assert.rejects(groups.next(), (error) => error === failure);
    assert.equal(cancelled, true);
    assert.equal((await groups.next()).done, true);
  },
);

test(
  'streamed task planning honors abort while reading the manifest list',
  { timeout: 10000 },
  async (t) => {
    const table = await createTable(t, 2);
    const metadata = structuredClone(table.metadata);
    const list = selectSnapshot(metadata)['manifest-list'];
    const entered = Promise.withResolvers();
    const requested = [];
    const opened = IcebergTable.fromMetadataJson(
      stringifyIcebergJson(metadata),
      table.metadataLocation,
      {
        ...localFileIO,
        async read(path, signal) {
          requested.push(path);
          return path === list
            ? waitForAbort(signal, entered)
            : localFileIO.read(path, signal);
        },
      },
    );
    const controller = new AbortController();
    const reason = new Error('stopped worker planning');
    const groups = opened.iterateTaskGroups({ signal: controller.signal });
    const rejected = assert.rejects(groups.next(), (error) => error === reason);
    await entered.promise;
    controller.abort(reason);
    await rejected;
    assert.deepEqual(requested, [list]);
  },
);

test('loads each inline v1 manifest once when planning a Parquet scan', async (
  t) => {
  const table = await createTable(t, 1);
  const metadata = structuredClone(table.metadata);
  const snapshot = selectSnapshot(metadata);
  const manifests = await loadSnapshotManifests(
    localFileIO, snapshot, metadata,
  );
  const paths = manifests.map((manifest) => manifest.path);
  assert.equal(paths.length, 6);
  delete snapshot['manifest-list'];
  snapshot.manifests = paths;
  const requested = [];
  let active = 0;
  let peak = 0;
  const opened = IcebergTable.fromMetadataJson(
    stringifyIcebergJson(metadata),
    table.metadataLocation,
    {
      ...localFileIO,
      async read(path) {
        if (!paths.includes(path)) {
          return localFileIO.read(path);
        }
        requested.push(path);
        peak = Math.max(peak, ++active);
        try {
          await nextTick();
          return await localFileIO.read(path);
        } finally {
          active--;
        }
      },
    },
  );
  assert.deepEqual(
    await Array.fromAsync(opened.scan()),
    await Array.fromAsync(table.scan()),
  );
  assert.deepEqual(requested, paths);
  assert.equal(peak, 4);
  requested.length = 0;
  peak = 0;
  assert.equal(await opened.countRows(), await table.countRows());
  assert.deepEqual(requested, paths);
  assert.equal(peak, 4);
  requested.length = 0;
  peak = 0;
  const options = { targetSize: 1n, lookback: 1 };
  const expected = await table.planTasks(options);
  assert.deepEqual(
    await Array.fromAsync(opened.iterateTaskGroups(options)),
    expected,
  );
  assert.deepEqual(requested, paths);
  assert.equal(peak, 4);

  snapshot.manifests = [paths[0], paths[1], paths[0]];
  const invalid = IcebergTable.fromMetadataJson(
    stringifyIcebergJson(metadata),
    table.metadataLocation,
  );
  const groups = invalid.iterateTaskGroups(options);
  assert.deepEqual(await groups.next(), { done: false, value: expected[0] });
  await assert.rejects(groups.next(), /Duplicate live file/);
});
