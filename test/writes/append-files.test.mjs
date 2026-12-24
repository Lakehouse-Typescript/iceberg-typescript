import assert from 'node:assert/strict';
import { readFile, readdir, writeFile } from 'node:fs/promises';
import { join } from 'node:path';
import { pathToFileURL } from 'node:url';
import { test } from 'node:test';
import { LocalTable } from '../../dist/entrypoints/table.js';
import { localFileLocation } from '../../dist/metadata/location.js';
import {
  encodeManifest, EntryStatus, FileContent, ManifestContent,
} from '../../dist/entrypoints/manifests.js';
import { encodeParquet } from '../../dist/entrypoints/parquet.js';
import { encodeRows } from '../../dist/entrypoints/avro.js';
import { encodeOrc } from '../../dist/orc/write/index.js';
import { partitionSourceBounds } from '../../dist/metrics/index.js';
import { partitionParameter } from '../../dist/values/index.js';
import { replacementPartitionGuard } from
  '../../dist/write/partitions/replacement.js';
import {
  firstSpec,
  paths,
  row,
  schema,
  sorted,
} from './append-files-fixture.mjs';

for (const [extension, encode] of [
  ['avro', encodeRows],
  ['parquet', encodeParquet],
  ['orc', (schema, rows) => encodeOrc(schema, rows).bytes],
]) {
  test(`checks required v2 ${extension} values on import`, async (t) => {
    const { root, table: location } = await paths(t);
    const table = await LocalTable.create(location, schema, {
      formatVersion: 2,
    });
    const optionalId = {
      ...schema, fields: [{ ...schema.fields[0], required: false },
        schema.fields[1]],
    };
    async function write(name, stored, value) {
      const path = pathToFileURL(join(root, name + '.' + extension));
      const bytes = encode(stored, [value]);
      await writeFile(path, bytes);
      return {
        path: path.href, format: extension.toUpperCase(), partition: {},
        recordCount: 1n, fileSize: BigInt(bytes.length),
      };
    }
    const missing = { ...schema, fields: [schema.fields[1]] };
    const missingId = await write('missing-id', missing, { region: 'west' });
    const nullId = await write('null-id', optionalId, { id: null });
    const error = /Missing required field id \(ID 1\)/;
    const spec = { 'spec-id': 0, fields: [] };
    const manifest = join(root, 'external.manifest.avro');
    for (const file of [missingId, nullId]) {
      await assert.rejects(table.appendFiles([file]), error);
      await assert.rejects(table.appendFiles([file], {
        trustFileMetadata: true,
      }), error);
      await assert.rejects(table.rowDelta({ addDataFiles: [file] }), error);
      await writeFile(manifest, encodeManifest(
        { version: 2, schema, spec, content: ManifestContent.Data },
        [{
          status: EntryStatus.Added, snapshotId: null,
          dataSequenceNumber: null, fileSequenceNumber: null,
          file: { ...file, content: FileContent.Data },
        }],
      ));
      await assert.rejects(table.appendManifests([manifest]), error);
    }
    assert.equal((await table.refresh()).metadataLocation,
      table.metadataLocation);
    const valid = await write('valid', optionalId, row(7, 'west'));
    const imported = await table.appendFiles([valid]);
    assert.deepEqual(await Array.fromAsync(imported.scan()), [row(7, 'west')]);

    const partitioned = await LocalTable.create(join(root, 'partitioned'),
      schema, { formatVersion: 2, partitionSpec: firstSpec });
    const wrong = { ...missingId, partition: { region: 'west' } };
    await assert.rejects(partitioned.appendFiles([wrong]), error);
    assert.equal((await partitioned.refresh()).metadataLocation,
      partitioned.metadataLocation);

    const identity = {
      'spec-id': 0,
      fields: [{
        'source-id': 1, 'field-id': 1000, name: 'id', transform: 'identity',
      }],
    };
    const migration = await LocalTable.create(join(root, 'migration'), schema,
      { formatVersion: 2, partitionSpec: identity });
    const migrated = await migration.appendFiles([
      { ...missingId, partition: { id: 7n } },
    ], { trustFileMetadata: true });
    assert.deepEqual(await Array.fromAsync(migrated.scan()), [row(7, 'west')]);
  });

  test(`rejects v2 key metadata on plaintext ${extension}`, async (t) => {
    const { root, table: location } = await paths(t);
    const table = await LocalTable.create(location, schema, {
      formatVersion: 2,
    });
    const path = join(root, 'plaintext.' + extension);
    await writeFile(path, encode(schema, [row(1, 'west')]));
    const descriptor = await table.describeDataFile(path, { metrics: false });
    const keyMetadata = Buffer.from([42, 0, 255]);
    for (const trustFileMetadata of [false, true]) {
      await assert.rejects(table.appendFiles([{ ...descriptor, keyMetadata }], {
        trustFileMetadata,
      }), /encryption key metadata|encrypted Parquet footer/);
    }
    assert.equal((await table.refresh()).metadataLocation,
      table.metadataLocation);
  });

  test(`checks nested required v2 ${extension} values on import`, async (t) => {
    const { root, table: location } = await paths(t);
    const fields = [{
      id: 2, name: 'details', required: false,
      type: { type: 'struct', fields: [
        { id: 3, name: 'code', type: 'int', required: true },
      ] },
    }, {
      id: 4, name: 'items', required: false,
      type: {
        type: 'list', 'element-id': 5, element: 'int', 'element-required': true,
      },
    }, {
      id: 6, name: 'attributes', required: false,
      type: { type: 'map', 'key-id': 7, key: 'string',
        'value-id': 8, value: 'int', 'value-required': true },
    }];
    const expected = { ...schema, fields: [schema.fields[0], ...fields] };
    const stored = structuredClone(expected);
    stored.fields[1].type.fields[0].required = false;
    stored.fields[2].type['element-required'] = false;
    stored.fields[3].type['value-required'] = false;
    const table = await LocalTable.create(location, expected, {
      formatVersion: 2,
    });
    async function write(name, values) {
      const path = join(root, name + '.' + extension);
      const bytes = encode(stored, [{ id: 1n, ...values }]);
      await writeFile(path, bytes);
      return {
        path, format: extension.toUpperCase(), recordCount: 1n,
        fileSize: BigInt(bytes.length),
      };
    }
    for (const [name, value] of [
      ['details', { code: null }],
      ['items', [null]],
      ['attributes', new Map([['key', null]])],
    ]) {
      const file = await write(name, { [name]: value });
      await assert.rejects(table.appendFiles([file]), /required/i);
    }
    assert.equal((await table.refresh()).metadataLocation,
      table.metadataLocation);
    const valid = { id: 1n, details: null, items: [4],
      attributes: new Map([['key', 5]]) };
    const imported = await table.appendFiles([await write('valid', valid)]);
    assert.deepEqual(await Array.fromAsync(imported.scan()), [valid]);
  });

  test(`validates v2 physical types in ${extension} before publishing`,
    async (t) => {
      const { root, table: location } = await paths(t);
      const definition = (type) => ({
        ...schema,
        fields: [{ ...schema.fields[0], type }, schema.fields[1]],
      });
      const expected = definition('timestamp');
      const options = { formatVersion: 2 };
      const table = await LocalTable.create(location, expected, options);
      const path = join(root, 'date.' + extension);
      const bytes = encode(definition('date'), [{ id: 3, region: 'a' }]);
      await writeFile(path, bytes);
      const file = {
        path, format: extension.toUpperCase(), partition: {},
        recordCount: 1n, fileSize: BigInt(bytes.length),
      };
      const error = { icebergCode: 'INVALID_ARGUMENT',
        message: /is date and cannot be read as timestamp/ };
      await assert.rejects(table.describeDataFile(path), error);
      await assert.rejects(table.appendFiles([file]), error);
      await assert.rejects(
        table.appendFiles([file], { trustFileMetadata: true }), error,
      );
      await assert.rejects(table.rowDelta({ addDataFiles: [file] }), error);
      await assert.rejects(table.appendFiles([{
        ...file, valueCounts: new Map([[1, 1n]]),
      }]), error);
      const partitioned = await LocalTable.create(join(root, 'partitioned'),
        expected, { ...options, partitionSpec: firstSpec });
      await assert.rejects(partitioned.appendFiles([{
        ...file, partition: { region: 'a' },
      }]), error);
      assert.equal((await table.refresh()).metadataLocation,
        table.metadataLocation);
      assert.equal((await partitioned.refresh()).metadataLocation,
        partitioned.metadataLocation);

      const promotable = await LocalTable.create(join(root, 'promotion'),
        schema, options);
      const valid = join(root, 'int.' + extension);
      const validRows = [{ id: 3, region: 'a' }];
      await writeFile(valid, encode(definition('int'), validRows));
      const imported = await promotable.appendFiles([
        await promotable.describeDataFile(valid, { metrics: false }),
      ]);
      assert.deepEqual(await Array.fromAsync(imported.scan()), [row(3, 'a')]);
    },
  );

  for (const formatVersion of [2, 3]) {
    test(`verifies partitions and bounds for v${formatVersion} ${extension}`,
      async (t) => {
        const { root, table: location } = await paths(t);
        const table = await LocalTable.create(location, schema, {
          formatVersion,
          partitionSpec: firstSpec,
        });
        const original = row(7, 'west');
        const path = join(root, 'external.' + extension);
        await writeFile(path, encode(schema, [original]));
        const file = await table.describeDataFile(path);
        const wrongPartition = { ...file, partition: { region: 'east' } };
        await assert.rejects(table.appendFiles([wrongPartition]), {
          icebergCode: 'INVALID_ARGUMENT', message: /Partition does not match/,
        });
        await assert.rejects(
          table.rowDelta({ addDataFiles: [wrongPartition] }),
          {
            icebergCode: 'INVALID_ARGUMENT',
            message: /Partition does not match/,
          },
        );
        assert.equal(
          (await table.refresh()).metadataLocation, table.metadataLocation,
        );
        const wrongBound = Buffer.alloc(8);
        wrongBound.writeBigInt64LE(8n);
        const wrongMetrics = {
          ...file,
          lowerBounds: new Map([[1, wrongBound]]),
          upperBounds: new Map([[1, wrongBound]]),
          nullCounts: new Map([[1, 1n]]),
        };
        const imported = await table.appendFiles([wrongMetrics]);
        const where = { op: 'eq', column: 'id', value: 7n };
        const reopened = await LocalTable.open(location);
        assert.deepEqual(await Array.fromAsync(reopened.scan({ where })), [
          original,
        ]);
        assert.equal(await imported.countRows({ where }), 1n);
        const [task] = await imported.planFiles();
        assert.deepEqual([...task.file.lowerBounds.keys()], [1]);
        assert.equal(wrongMetrics.lowerBounds.get(1).readBigInt64LE(), 8n);
      },
    );
  }

  test(`rejects a v3 ${extension} import missing a required field`,
    async (t) => {
      const { root, table: location } = await paths(t);
      const table = await LocalTable.create(location, schema, {
        formatVersion: 3,
      });
      const path = join(root, 'missing.' + extension);
      const bytes = encode({ ...schema, fields: [schema.fields[1]] }, [
        { region: 'west' },
      ]);
      await writeFile(path, bytes);
      const file = {
        path, format: extension.toUpperCase(), fileSize: bytes.length,
        recordCount: 1,
      };
      for (const trustFileMetadata of [false, true]) {
        await assert.rejects(table.appendFiles([file], { trustFileMetadata }), {
          message: /Missing required field id \(ID 1\)/,
        });
      }
      assert.equal((await table.refresh()).metadataLocation,
        table.metadataLocation);
    },
  );
}

for (const formatVersion of [2, 3]) {
  test(`verifies the declared v${formatVersion} sort order`, async (t) => {
    const { root, table: location } = await paths(t);
    const table = await LocalTable.create(location, schema, {
      formatVersion,
      sortOrder: { 'order-id': 1, fields: [{
        'source-id': 1, transform: 'identity', direction: 'asc',
        'null-order': 'nulls-last',
      }] },
    });
    const file = async (name, rows) => {
      const path = join(root, name + '.avro');
      await writeFile(path, encodeRows(schema, rows));
      return table.describeDataFile(path, { metrics: false });
    };
    const rows = [row(1, 'a'), row(2, 'b')];
    const unsorted = await file('unsorted', rows.toReversed());
    await assert.rejects(table.appendFiles([{ ...unsorted, sortOrderId: 1 }]), {
      icebergCode: 'INVALID_ARGUMENT', message: /sort order/,
    });
    const ordered = await file('ordered', rows);
    const imported = await table.appendFiles([
      { ...ordered, sortOrderId: 1 }, unsorted,
    ]);
    const tasks = await imported.planFiles();
    assert.equal(tasks.find(({ file: data }) => data.path === ordered.path)
      .file.sortOrderId, 1);
    assert.equal(tasks.find(({ file: data }) => data.path === unsorted.path)
      .file.sortOrderId, null);

    const unsortedTable = await imported.updateSortOrder([]);
    const evolved = await unsortedTable.updateSchema({
      ...schema, fields: [schema.fields[1]],
    });
    const historical = await file('historical-order', rows);
    const withHistory = await evolved.appendFiles([
      { ...historical, sortOrderId: 1 },
    ]);
    assert.equal((await withHistory.planFiles()).find(({ file: data }) =>
      data.path === historical.path).file.sortOrderId, 1);
  });
}

test('trusts v2 partition metadata explicitly for a metadata-only migration',
  async (t) => {
    const { root, table: location } = await paths(t);
    const table = await LocalTable.create(location, schema, {
      formatVersion: 2,
      partitionSpec: firstSpec,
    });
    const path = join(root, 'legacy.avro');
    const legacy = { ...schema, fields: [schema.fields[0]] };
    await writeFile(path, encodeRows(legacy, [{ id: 7n }]));
    const file = {
      ...await table.describeDataFile(path),
      partition: { region: 'west' },
    };
    await assert.rejects(table.appendFiles([file]), /Missing partition source/);
    const options = { trustFileMetadata: true };
    await assert.rejects(
      table.appendFiles([{ ...file, recordCount: 2n }], options),
      /Unexpected row count/,
    );
    const imported = await table.appendFiles([file], options);
    assert.deepEqual(await Array.fromAsync(imported.scan()), [row(7, 'west')]);
  },
);

test('preserves opaque data file key metadata in v1', async (t) => {
  const path = await paths(t);
  const base = await LocalTable.create(path.table, schema, {
    formatVersion: 1,
  });
  const avro = join(path.root, 'key-metadata.avro');
  const data = encodeRows(schema, [row(1, 'west')]);
  await writeFile(avro, data);
  const file = await base.describeDataFile(avro);
  const keyMetadata = Buffer.from([42, 0, 255]);
  const table = await base.appendFiles([{ ...file, keyMetadata }]);
  const reopened = await LocalTable.open(table.directory);
  const [task] = await reopened.planFiles();
  assert.deepEqual(Buffer.from(task.file.keyMetadata), keyMetadata);
  await assert.rejects(
    base.appendFiles([{ ...file, keyMetadata: 'key' }]),
    { icebergCode: 'INVALID_ARGUMENT' },
  );
});

test(
  'inspects and registers external Avro and Parquet files under two partition specs',
  async (t) => {
    const path = await paths(t);
    let table = await LocalTable.create(path.table, schema, {
      formatVersion: 3,
      partitionSpec: firstSpec,
    });
    const avro = join(path.root, 'one.avro');
    const avroBytes = encodeRows(schema, [row(1, 'west'), row(2, 'west')]);
    await writeFile(avro, avroBytes);
    const description = await table.describeDataFile(avro);
    assert.equal(description.specId, 0);
    assert.equal(description.recordCount, 2n);
    assert.deepEqual(description.partition, { region: 'west' });

    table = await table.updatePartitionSpec([
      { 'source-id': 1, 'field-id': 1001, name: 'key', transform: 'identity' },
    ]);
    const parquet = join(path.root, 'two.parquet');
    const parquetBytes = encodeParquet(schema, [row(3, 'east')]);
    await writeFile(parquet, parquetBytes);
    const second = await table.describeDataFile(parquet);
    assert.equal(second.specId, 1);
    assert.deepEqual(second.partition, { key: 3n });
    assert.deepEqual(second.splitOffsets, [4n]);
    assert.ok(second.columnSizes.get(1) > 0n);
    const disabled = await table.describeDataFile(parquet, { metrics: false });
    assert.deepEqual(disabled.splitOffsets, second.splitOffsets);
    assert.equal(disabled.valueCounts, undefined);
    assert.equal(disabled.columnSizes, undefined);
    table = await table.appendFiles([description, second]);
    assert.deepEqual(sorted(await Array.fromAsync(table.scan())), [
      row(1, 'west'),
      row(2, 'west'),
      row(3, 'east'),
    ]);
    assert.deepEqual(sorted(await Array.fromAsync(table.scanAppends())), [
      row(1, 'west'),
      row(2, 'west'),
      row(3, 'east'),
    ]);
    const tasks = await table.planFiles();
    assert.deepEqual(tasks.map((task) => task.specId).sort(), [0, 1]);
    assert.deepEqual(
      new Set(tasks.map((task) => task.file.path)),
      new Set([pathToFileURL(avro).href, pathToFileURL(parquet).href]),
    );
    assert.equal(table.metadata['next-row-id'], 3n);
    assert.deepEqual(
      (
        await table.planFiles({ where: { op: 'eq', column: 'id', value: 3n } })
      ).map((task) => task.file.path),
      [pathToFileURL(parquet).href],
    );
    assert.deepEqual(await readFile(avro), avroBytes);
    assert.deepEqual(await readFile(parquet), Buffer.from(parquetBytes));
    const rewritten = await table.compact({ selection: { rewriteAll: true } });
    for (const task of await rewritten.planFiles()) {
      await assert.rejects(
        rewritten.describeDataFile(task.file.path),
        /unassigned row lineage/,
      );
    }
  },
);

test(
  'prunes imported files without metrics using partition-source bounds',
  async (t) => {
    const path = await paths(t);
    const partitionSpec = {
      ...firstSpec,
      fields: [{ ...firstSpec.fields[0], transform: 'truncate[4]' }],
    };
    let table = await LocalTable.create(path.table, schema, {
      formatVersion: 2,
      partitionSpec,
    });
    const files = [];
    for (const [index, partitionRows] of [
      [0, [row(1, 'same-1'), row(2, 'same-2')]],
      [1, [row(3, 'sa')]],
      [2, [row(4, null)]],
    ]) {
      const file = join(path.root, index + '.avro');
      await writeFile(file, encodeRows(schema, partitionRows));
      files.push(await table.describeDataFile(file, { metrics: false }));
    }
    table = await table.appendFiles(files);
    const below = { op: 'lt', column: 'region', value: 'same' };
    const different = { op: 'neq', column: 'region', value: 'sa' };
    assert.deepEqual(
      (await table.planFiles({ where: below })).map((task) => task.file.path),
      [files[1].path],
    );
    assert.deepEqual(
      (await table.planFiles({ where: different })).map(
        (task) => task.file.path,
      ),
      [files[0].path, files[2].path],
    );
    assert.deepEqual(await Array.fromAsync(table.scan({ where: below })), [
      row(3, 'sa'),
    ]);
    assert.deepEqual(await Array.fromAsync(table.scan({ where: different })), [
      row(1, 'same-1'),
      row(2, 'same-2'),
      row(4, null),
    ]);
  },
);

test(
  'derives source bounds across wrapped truncation and pre-epoch time partitions',
  () => {
    const bounds = (type, transform, partition) =>
      partitionSourceBounds(type, partitionParameter(transform), partition);
    assert.deepEqual(bounds('int', 'truncate[10]', 2147483646), {
      lower: -2147483648n,
      upper: -2147483641n,
    });
    assert.equal(bounds('int', 'truncate[2147483647]', -2147483647), undefined);
    assert.deepEqual(bounds('long', 'truncate[10]', 9223372036854775806n), {
      lower: -9223372036854775808n,
      upper: -9223372036854775801n,
    });
    assert.deepEqual(bounds('decimal(3, 2)', 'truncate[50]', '9.90'), {
      lower: '9.90',
      upper: '9.99',
    });
    assert.deepEqual(bounds('string', 'truncate[2]', 'a\u{10ffff}'), {
      lower: 'a\u{10ffff}',
      upper: 'b',
    });
    assert.deepEqual(bounds('binary', 'truncate[1]', Buffer.of(0xff)), {
      lower: Buffer.of(0xff),
    });
    assert.deepEqual(bounds('date', 'day', 0), { lower: 0n, upper: 0n });
    assert.deepEqual(bounds('date', 'month', 0), { lower: -31n, upper: 30n });
    assert.deepEqual(bounds('timestamp', 'day', 0), {
      lower: -86_400_000_000n,
      upper: 86_399_999_999n,
    });
    assert.deepEqual(bounds('timestamp_ns', 'hour', 0), {
      lower: -3_600_000_000_000n,
      upper: 3_599_999_999_999n,
    });
    assert.deepEqual(bounds('timestamp', 'hour', 0), {
      lower: -3_600_000_000n,
      upper: 3_599_999_999n,
    });
  },
);

test(
  'imports Hadoop partition paths and detects aliases of live data files',
  async (t) => {
    const path = await paths(t);
    const options = { formatVersion: 2, partitionSpec: firstSpec };
    let source = await LocalTable.create(path.table, schema, options);
    source = await source.append([row(1, 'a/b')]);
    const [{ file }] = await source.planFiles();
    assert.match(file.path, /^file:\/.*region=a%2Fb\//);
    const description = await source.describeDataFile(file.path);
    assert.equal(description.path, file.path);
    const alias = {
      ...description,
      path: file.path.slice('file:'.length),
    };
    await assert.rejects(source.appendFiles([alias]), /already live/);

    const ordinary = join(path.root, 'ordinary.parquet');
    await writeFile(ordinary, encodeParquet(schema, [row(2, 'west')]));
    source = await source.appendFiles([
      await source.describeDataFile(ordinary),
    ]);
    assert.deepEqual(sorted(await Array.fromAsync(source.scan())), [
      row(1, 'a/b'),
      row(2, 'west'),
    ]);

    const target = await LocalTable.create(
      join(path.root, 'target'),
      schema,
      options,
    );
    await assert.rejects(
      target.appendFiles([description, alias]),
      /Duplicate appended data file/,
    );
    const imported = await target.appendFiles([description]);
    assert.equal((await imported.planFiles())[0].file.path, file.path);
    assert.deepEqual(await Array.fromAsync(imported.scan()), [row(1, 'a/b')]);
  },
);

test(
  'distinguishes literal percent filenames from paths containing spaces',
  async (t) => {
    const path = await paths(t);
    const actual = join(path.root, 'with space.avro');
    const encoded = pathToFileURL(actual);
    const singleSlash = 'file:' + encoded.pathname;
    await writeFile(actual, encodeRows(schema, [row(1, 'west')]));
    let table = await LocalTable.create(path.table, schema);
    await assert.rejects(
      table.describeDataFile(singleSlash), { code: 'ENOENT' },
    );
    table = await table.transaction(async (tx) => {
      const description = await tx.table.describeDataFile(actual);
      assert.equal(description.path, localFileLocation(actual));
      await tx.table.appendFiles([description]);
    });
    await assert.rejects(
      table.appendFiles([await table.describeDataFile(actual)]),
      /already live/,
    );

    await writeFile(
      join(path.root, 'with%20space.avro'),
      encodeRows(schema, [row(2, 'east')]),
    );
    const literal = await table.describeDataFile(singleSlash);
    assert.equal(literal.path, singleSlash);
    table = await table.appendFiles([literal]);
    assert.deepEqual(sorted(await Array.fromAsync(table.scan())), [
      row(1, 'west'),
      row(2, 'east'),
    ]);
  },
);

test('rejects multi-partition raw files and malformed descriptors', async (
  t) => {
  const path = await paths(t);
  const table = await LocalTable.create(path.table, schema, {
    formatVersion: 2,
    partitionSpec: firstSpec,
  });
  const mixed = join(path.root, 'mixed.avro');
  await writeFile(mixed, encodeRows(schema, [row(1, 'west'), row(2, 'east')]));
  await assert.rejects(table.describeDataFile(mixed), /multiple partitions/);
  const avro = join(path.root, 'single.avro');
  await writeFile(avro, encodeRows(schema, [row(3, null)]));
  const file = await table.describeDataFile(avro);
  const before = (await readdir(join(path.table, 'metadata'))).sort();
  await assert.rejects(
    table.appendFiles([{ ...file, partition: {} }]),
    /Missing partition field/,
  );
  await assert.rejects(
    table.appendFiles([{ ...file, specId: 999 }]),
    /Unknown data file partition spec/,
  );
  await assert.rejects(
    table.appendFiles([{ ...file, fileSize: 1n }]),
    /Unexpected length/,
  );
  await assert.rejects(
    table.appendFiles([file, { ...file, path: avro }]),
    /Duplicate appended data file/,
  );
  assert.deepEqual(
    (await readdir(join(path.table, 'metadata'))).sort(),
    before,
  );
  assert.deepEqual(file.partition, { region: null });
  assert.deepEqual(
    await Array.fromAsync((await table.appendFiles([file])).scan()),
    [row(3, null)],
  );
});

test('guards ambiguous overflowed integer truncate partitions', () => {
  const guardedSchema = {
    type: 'struct',
    'schema-id': 0,
    fields: [
      { id: 1, name: 'id', type: 'int', required: true },
      { id: 2, name: 'other', type: 'int', required: true },
    ],
  };
  const spec = {
    fields: [
      {
        'source-id': 1, name: 'truncated_id',
        transform: 'truncate[1073741825]',
      },
      {
        'source-id': 2, name: 'truncated_other',
        transform: 'truncate[1073741825]',
      },
    ],
  };
  const bounds = (minimum, maximum) => {
    const lower = Buffer.alloc(4);
    const upper = Buffer.alloc(4);
    lower.writeInt32LE(minimum);
    upper.writeInt32LE(maximum);
    return {
      lowerBounds: new Map([[1, lower]]),
      upperBounds: new Map([[1, upper]]),
    };
  };
  const target = {
    path: 'file:///target.parquet',
    partition: { truncated_id: 0, truncated_other: 0 },
  };
  const candidate = {
    path: 'file:///candidate.parquet',
    partition: { truncated_id: 2147483646, truncated_other: 0 },
  };
  const guard = replacementPartitionGuard({
    schema: guardedSchema,
    spec,
    files: [target],
  });

  assert.deepEqual([...guard.fields], ['truncated_id', 'truncated_other']);
  assert.throws(() => guard.check(candidate), {
    icebergCode: 'INVALID_ARGUMENT',
  });
  assert.throws(() => guard.check({ ...candidate, ...bounds(3, 2) }), {
    icebergCode: 'INVALID_ARGUMENT',
  });
  assert.doesNotThrow(() => guard.check({ ...candidate, ...bounds(1, 100) }));
  assert.doesNotThrow(() => guard.check({
    ...candidate,
    partition: { ...candidate.partition, truncated_other: 1 },
  }));
  assert.throws(() => guard.check({
    ...candidate,
    ...bounds(1073741823, 1073741824),
  }), { icebergCode: 'INVALID_ARGUMENT' });

  assert.equal(replacementPartitionGuard({
    schema: guardedSchema,
    spec: { fields: [{ ...spec.fields[0], transform: 'truncate[8]' }] },
    files: [target],
  }), undefined);
  assert.equal(replacementPartitionGuard({
    schema: {
      ...guardedSchema,
      fields: [{ ...guardedSchema.fields[0], type: 'string' }],
    },
    spec: { fields: [spec.fields[0]] },
    files: [target],
  }), undefined);
});

test(
  'revalidates live paths on retry and leaves external files after aborted transactions',
  async (t) => {
    const path = await paths(t);
    const table = await LocalTable.create(path.table, schema, {
      formatVersion: 1,
    });
    const avro = join(path.root, 'retry.avro');
    const bytes = encodeRows(schema, [row(1, 'west')]);
    await writeFile(avro, bytes);
    const file = await table.describeDataFile(avro);
    const abort = new Error('cancel');
    await assert.rejects(
      table.transaction(async (tx) => {
        await tx.table.appendFiles([file]);
        assert.deepEqual(await Array.fromAsync(tx.table.scan()), [
          row(1, 'west'),
        ]);
        throw abort;
      }),
      (error) => error === abort,
    );
    assert.deepEqual(await readFile(avro), bytes);
    const racing = (async function* () {
      yield file;
      await table.appendFiles([file]);
    })();
    await assert.rejects(table.appendFiles(racing), /already live/);
    const committed = await LocalTable.open(path.table);
    assert.deepEqual(await Array.fromAsync(committed.scan()), [row(1, 'west')]);
    await assert.rejects(
      committed.appendFiles([{ ...file, path: avro }]),
      /already live/,
    );
  },
);
