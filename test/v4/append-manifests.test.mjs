import assert from 'node:assert/strict';
import { readFile, writeFile } from 'node:fs/promises';
import { fileURLToPath, pathToFileURL } from 'node:url';
import { join } from 'node:path';
import { test } from 'node:test';
import { encodeDeletionVector, encodePuffin, writeDeletionVectorPuffin }
  from '../../dist/entrypoints/puffin.js';
import { encodeRows } from '../../dist/entrypoints/avro.js';
import { encodeOrc } from '../../dist/orc/write/index.js';
import { encodeParquet } from '../../dist/entrypoints/parquet.js';
import { encodeManifest } from '../../dist/entrypoints/manifests.js';
import { decodeV4Manifest, encodeV4Manifest }
  from '../../dist/manifests/v4/codec.js';
import {
  create, current, ids, root, schema, values,
} from './snapshot-fixture.mjs';
import { local } from './constraints-defaults-fixture.mjs';

test('v4 prewritten imports require active write defaults by default', async (
  t,
) => {
  let table = await create(t, 4);
  table = await table.updateSchema((change) =>
    change.addColumn('score', 'int', { defaultValue: 5 })
      .updateColumnDefault('score', { type: 'literal', value: 99 }),
  );
  const base = table.metadata.location + '/';
  const path = new URL('historical.parquet', base);
  const bytes = encodeParquet(schema, values([1]));
  await writeFile(path, bytes);
  const file = await table.describeDataFile(path.href);
  await assert.rejects(
    table.appendFiles([file], { trustFileMetadata: true }),
    /Missing field with a write default: score/,
  );
  const leaf = new URL('historical-manifest.parquet', base);
  await writeFile(leaf, encodeV4Manifest([{
    contentType: 0, tracking: { status: 1 }, location: 'historical.parquet',
    fileFormat: 'PARQUET', fileSize: BigInt(bytes.length), recordCount: 1n,
  }], { schemaId: 0 }));
  await assert.rejects(table.appendManifests([leaf.href]), /write default/);
  assert.equal(current(table), undefined);
  table = await table.appendManifests([leaf.href], {
    allowMissingWriteDefaults: true,
  });
  table = await table.append(values([2]));
  const rows = await Array.fromAsync(table.scan());
  assert.deepEqual(rows.sort((a, b) => a.id - b.id), [
    { id: 1, score: 5 }, { id: 2, score: 99 },
  ]);
});

test('v4 imports check write defaults inside collections across file formats',
  async (t) => {
    const makeFields = (first, addDefault) => [
      { id: first, name: 'x', required: true, type: 'int' },
      ...(addDefault ? [{
        id: first + 1, name: 'label', required: false, type: 'int',
        'write-default': 7,
      }] : []),
    ];
    const shape = (listDefault, mapDefault) => ({
      ...schema,
      fields: [
        ...schema.fields,
        { id: 2, name: 'items', required: true, type: {
          type: 'list', 'element-id': 3, 'element-required': true,
          element: { type: 'struct', fields: makeFields(4, listDefault) },
        } },
        { id: 6, name: 'attributes', required: true, type: {
          type: 'map', 'key-id': 7, 'value-id': 8, 'value-required': true,
          key: 'string', value: { type: 'struct', fields: makeFields(
            9, mapDefault,
          ) },
        } },
      ],
    });
    const { table } = await local(t, shape(true, true));
    const rows = [{
      id: 1, items: [{ x: 2 }], attributes: new Map([['k', { x: 3 }]]),
    }];
    const encoders = [
      ['avro', encodeRows],
      ['orc', (definition, input) => encodeOrc(definition, input).bytes],
      ['parquet', encodeParquet],
    ];
    for (const [format, encode] of encoders) {
      for (const missingList of [true, false]) {
        const path = new URL(
          `prewritten-${missingList}.${format}`, table.metadata.location + '/',
        );
        await writeFile(path, encode(shape(!missingList, false), rows));
        const file = await table.describeDataFile(path.href);
        const expected = missingList ? /items.element.label/ :
          /attributes.value.label/;
        await assert.rejects(table.appendFiles([file]), expected);
      }
    }
  },
);

test('validates v4 import partitions and stored types before publication', async (t) => {
  let table = await create(t, 4);
  table = await table.updatePartitionSpec([
    { name: 'by_id', 'source-id': 1, transform: 'identity' },
  ]);
  const spec = table.metadata['partition-specs'].at(-1);
  const fieldId = spec.fields[0]['field-id'];
  const base = table.metadata.location + '/';
  const path = new URL('rows.parquet', base);
  const bytes = encodeParquet(schema, values([42]));
  await writeFile(path, bytes);
  const descriptor = await table.describeDataFile(path.href);
  await assert.rejects(table.appendFiles([{
    ...descriptor, partition: { by_id: 99 },
  }]), /Partition does not match data/);

  const wrong = new URL('wrong.parquet', base);
  const wrongBytes = encodeParquet({ ...schema, fields: [
    { ...schema.fields[0], type: 'string' },
  ] }, [{ id: 'wrong' }]);
  await writeFile(wrong, wrongBytes);
  await assert.rejects(table.appendFiles([{
    ...descriptor, path: wrong.href, fileSize: BigInt(wrongBytes.length),
  }], { trustFileMetadata: true }), /string and cannot be read as int/);

  const leaf = new URL('incoming.parquet', base);
  const entry = {
    contentType: 0, tracking: { status: 1 }, location: 'rows.parquet',
    fileFormat: 'PARQUET', fileSize: BigInt(bytes.length), recordCount: 1n,
    specId: spec['spec-id'],
    partition: new Map([[fieldId, 99]]),
  };
  const options = {
    schemaId: 0, contentStatsFields: schema.fields,
    partitionFields: [{
      id: fieldId, name: 'by_id', type: 'int', required: false,
    }],
  };
  await writeFile(leaf, encodeV4Manifest([entry], options));
  await assert.rejects(table.appendManifests([leaf.href]),
    /Partition does not match data/);
  assert.equal(current(table), undefined);

  await writeFile(leaf, encodeV4Manifest([{
    ...entry, partition: new Map([[fieldId, 42]]), tightStats: true,
    contentStats: new Map([[1, { lowerBound: 99, upperBound: 99 }]]),
  }], options));
  table = await table.appendManifests([leaf.href]);
  assert.deepEqual(await ids(table, {
    where: { op: 'eq', column: 'id', value: 42 },
  }), [42]);
});

test('refreshes unverified pruning statistics from an Avro import into v4', async (t) => {
  let table = await create(t, 4);
  const spec = table.metadata['partition-specs'][0];
  const base = table.metadata.location + '/';
  const path = new URL('legacy-rows.parquet', base);
  await writeFile(path, encodeParquet(schema, values([42])));
  const manifest = new URL('prewritten.avro', base);
  const descriptor = await table.describeDataFile(path.href);
  const bound = Buffer.alloc(4);
  bound.writeInt32LE(99);
  await writeFile(manifest, encodeManifest({
    version: 3, schema, spec, content: 0,
  }, [{
    status: 1, snapshotId: null, dataSequenceNumber: 0n,
    fileSequenceNumber: null,
    file: {
      ...descriptor, lowerBounds: new Map([[1, bound]]),
      upperBounds: new Map([[1, bound]]),
    },
  }]));
  table = await table.appendManifests([manifest.href]);
  const [task] = await table.planFiles();
  assert.equal(task.dataSequenceNumber, 0n);
  assert.deepEqual(await ids(table, {
    where: { op: 'eq', column: 'id', value: 42 },
  }), [42]);
});

test('retains a v4 absolute path with a scheme-like basename', {
  skip: process.platform === 'win32',
}, async (t) => {
  let table = await create(t, 4);
  const name = 'tenant:rows.parquet';
  const path = pathToFileURL(
    join(fileURLToPath(table.metadata.location), name),
  );
  await writeFile(path, encodeParquet(schema, values([42])));
  table = await table.appendFiles([await table.describeDataFile(path.href)]);
  const [task] = await table.planFiles();
  assert.equal(task.file.path, path.href);
  assert.deepEqual(await ids(table), [42]);
});

test('assigns a snapshot ID to imported v4 entries across specs on retry', async (
  t,
) => {
  let table = await create(t, 4);
  table = await table.updatePartitionSpec([
    { name: 'by_id', 'source-id': 1, transform: 'identity' },
  ]);
  const spec = table.metadata['partition-specs'].at(-1);
  const fieldId = spec.fields[0]['field-id'];
  const files = [];
  for (const id of [1, 2]) {
    const location = `data-${id}.parquet`;
    const bytes = encodeParquet(schema, values([id]));
    await writeFile(new URL(location, table.metadata.location + '/'), bytes);
    files.push({
      contentType: 0,
      tracking: { status: 1, ...(id === 1 && { dataSequenceNumber: 0n }) },
      location,
      fileFormat: 'PARQUET',
      recordCount: 1n,
      fileSize: BigInt(bytes.length),
      ...(id === 2 && {
        specId: spec['spec-id'], partition: new Map([[fieldId, id]]),
      }),
    });
  }
  const location = new URL('unassigned.parquet', table.metadata.location + '/');
  const options = {
    schemaId: 0,
    partitionFields: [{
      id: fieldId, name: 'by_id', type: 'int', required: false,
    }],
  };
  const column = encodeParquet(schema, values([1, 2]));
  await writeFile(
    new URL('column.parquet', table.metadata.location + '/'), column,
  );
  const misaligned = new URL(
    'misaligned.parquet', table.metadata.location + '/',
  );
  await writeFile(misaligned, encodeV4Manifest([{
    ...files[0],
    columnFiles: [{
      location: 'column.parquet',
      fileFormat: 'PARQUET',
      fieldIds: [1],
      fileSize: BigInt(column.length),
    }],
  }], options));
  await assert.rejects(
    table.appendManifests([misaligned.href]), /expected 1, found 2/,
  );

  const original = encodeV4Manifest(files, options);
  await writeFile(location, original);
  let concurrent;
  const racing = (async function* () {
    yield location.href;
    concurrent = await table.append(values([99]));
  })();
  table = await table.appendManifests(racing, { retries: 1 });
  const snapshot = current(table);
  assert.equal(
    snapshot['parent-snapshot-id'], current(concurrent)['snapshot-id'],
  );
  const leaves = (await root(table)).files.filter(
    (leaf) => leaf.tracking.snapshotId === snapshot['snapshot-id'],
  );
  assert.equal(leaves.length, 2);
  for (const leaf of leaves) {
    assert.notEqual(leaf.location, 'unassigned.parquet');
    const url = new URL(leaf.location, table.metadata.location + '/');
    const { files: entries } = await decodeV4Manifest(await readFile(url));
    assert.equal(entries.length, 1);
    assert.equal(entries[0].tracking.snapshotId, snapshot['snapshot-id']);
  }
  assert.deepEqual(await readFile(location), Buffer.from(original));
  const tasks = (await table.planFiles()).filter(({ file }) =>
    /\/data-[12]\.parquet$/.test(file.path),
  ).sort((a, b) => a.specId - b.specId);
  assert.deepEqual(tasks.map(({ specId, dataSequenceNumber, file }) => [
    specId, dataSequenceNumber, file.firstRowId,
  ]), [[0, 0n, 1n], [spec['spec-id'], snapshot['sequence-number'], 2n]]);
  assert.deepEqual(await ids(table), [1, 2, 99]);
  await assert.rejects(
    table.appendManifests([location.href]), /already live/,
  );

  const assigned = new URL('assigned.parquet', table.metadata.location + '/');
  await writeFile(assigned, encodeV4Manifest([
    { ...files[0], tracking: { status: 1, snapshotId: 1n } },
  ], options));
  await assert.rejects(
    table.appendManifests([assigned.href]), /only unassigned data files/,
  );
});

test('applies imported v4 vectors to append scans and snapshot totals', async (
  t,
) => {
  let table = await create(t, 4);
  const base = table.metadata.location + '/';
  const location = 'imported.parquet';
  const vectorLocation = 'imported.puffin';
  const data = encodeParquet(schema, values([1, 2]));
  const vector = writeDeletionVectorPuffin([
    { path: location, positions: [0n] },
  ]);
  const [blob] = vector.blobs;
  const leaf = new URL('imported-leaf.parquet', base);
  await Promise.all([
    writeFile(new URL(location, base), data),
    writeFile(new URL(vectorLocation, base), vector.bytes),
    writeFile(leaf, encodeV4Manifest([{
      contentType: 0,
      tracking: { status: 1 },
      location,
      fileFormat: 'PARQUET',
      recordCount: 2n,
      fileSize: BigInt(data.length),
      deletionVector: {
        location: vectorLocation,
        offset: blob.offset,
        sizeInBytes: blob.length,
        cardinality: blob.cardinality,
      },
    }], { schemaId: 0 })),
  ]);

  table = await table.appendManifests([leaf.href]);
  assert.deepEqual(await ids(table), [2]);
  assert.deepEqual(await Array.fromAsync(table.scanAppends()), values([2]));
  const { summary } = current(table);
  assert.equal(summary['added-dvs'], '1');
  assert.equal(summary['total-delete-files'], '1');
  assert.equal(summary['total-position-deletes'], '1');
  assert.equal(summary['added-files-size'], String(BigInt(data.length) +
    blob.length));

  const [{ file }] = await table.planFiles();
  table = await table.deletePositions([{ path: file.path, position: 1n }]);
  assert.deepEqual(await ids(table), []);
  assert.deepEqual(await Array.fromAsync(table.scanAppends()), values([2]));
});

test('v4 imports require the Puffin footer to match the tracked vector', async (
  t,
) => {
  const table = await create(t, 4);
  const base = table.metadata.location + '/';
  const location = 'rows.parquet';
  const data = encodeParquet(schema, values([1, 2]));
  await writeFile(new URL(location, base), data);
  const { bytes, cardinality } = encodeDeletionVector([0n]);
  const cases = [
    {
      name: 'wrong-file', target: 'other.parquet', error: /different data file/,
    },
    {
      name: 'same-file-alias', target: base + location,
      error: /different data file/,
    },
    {
      name: 'wrong-range', offsetAdjustment: 1n,
      error: /deletion vector footer/,
    },
    { name: 'wrong-type', type: 'other', error: /deletion vector footer/ },
    {
      name: 'wrong-cardinality', cardinality: '2',
      error: /deletion vector footer/,
    },
  ];
  for (const input of cases) {
    const payload = input.cardinality === '2'
      ? encodeDeletionVector([0n, 1n]).bytes
      : bytes;
    const puffin = encodePuffin([{
      type: input.type ?? 'deletion-vector-v1',
      fields: [2147483645],
      'snapshot-id': -1n,
      'sequence-number': -1n,
      data: payload,
      properties: {
        'referenced-data-file': input.target ?? location,
        cardinality: input.cardinality ?? String(cardinality),
      },
    }]);
    const vector = `${input.name}.puffin`;
    const manifest = new URL(`${input.name}.parquet`, base);
    await writeFile(new URL(vector, base), puffin.bytes);
    await writeFile(manifest, encodeV4Manifest([{
      contentType: 0,
      tracking: { status: 1 },
      location,
      fileFormat: 'PARQUET',
      recordCount: 2n,
      fileSize: BigInt(data.byteLength),
      deletionVector: {
        location: vector,
        offset: puffin.blobs[0].offset + (input.offsetAdjustment ?? 0n),
        sizeInBytes: puffin.blobs[0].length,
        cardinality,
      },
    }], { schemaId: 0 }));
    await assert.rejects(table.appendManifests([manifest.href]), input.error);
  }
  assert.equal(current(await table.refresh()), undefined);
});

test('v4 imports reject overlay claims for absent physical field IDs', async (
  t,
) => {
  const table = await create(t, 4);
  const base = table.metadata.location + '/';
  const data = encodeParquet(schema, values([1, 2]));
  await writeFile(new URL('rows.parquet', base), data);
  for (const [fileFormat, encode] of [
    ['AVRO', encodeRows],
    ['ORC', (schema, rows) => encodeOrc(schema, rows).bytes],
    ['PARQUET', encodeParquet],
  ]) {
    const path = `overlay-${fileFormat.toLowerCase()}`;
    const wrongSchema = { ...schema, fields: [{ ...schema.fields[0], id: 2 }] };
    const column = encode(wrongSchema, values([10, 20]));
    const manifest = new URL(`${path}.parquet`, base);
    await writeFile(new URL(path, base), column);
    await writeFile(manifest, encodeV4Manifest([{
      contentType: 0,
      tracking: { status: 1 },
      location: 'rows.parquet',
      fileFormat: 'PARQUET',
      recordCount: 2n,
      fileSize: BigInt(data.length),
      columnFiles: [{
        location: path, fieldIds: [1], fileFormat,
        fileSize: BigInt(column.length),
      }],
    }], { schemaId: 0 }));
    await assert.rejects(
      table.appendManifests([manifest.href], { trustFileMetadata: true }),
      /Column file .* is missing field ID 1/,
    );
  }
  assert.equal(current(await table.refresh()), undefined);
});
