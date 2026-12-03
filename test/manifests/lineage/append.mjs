import assert from 'node:assert/strict';
import { readFile, readdir, writeFile } from 'node:fs/promises';
import { join } from 'node:path';
import { pathToFileURL } from 'node:url';
import { test } from 'node:test';
import {
  EntryStatus,
  FileContent,
  encodeManifest,
  readManifest,
} from '../../../dist/entrypoints/manifests.js';
import { LocalTable } from '../../../dist/entrypoints/table.js';
import { encodeParquet } from '../../../dist/entrypoints/parquet.js';
import { encodeRows } from '../../../dist/entrypoints/avro.js';
import { localFileIO } from '../../../dist/entrypoints/storage.js';
import { parseMetadata, selectSnapshot }
  from '../../../dist/entrypoints/metadata.js';
import { lineageFields } from '../../../dist/metadata/index.js';
import { loadSnapshotManifests } from
  '../../../dist/manifests/snapshot-manifests.js';
import { decodeInternalAvro, encodeAvro } from '../../../dist/avro/index.js';
import { readAvroHeader } from '../../../dist/avro/container/index.js';
import {
  firstSpec,
  paths,
  row,
  schema,
  sorted,
} from '../../writes/append-files-fixture.mjs';

for (const formatVersion of [1, 2, 3, 4]) {
  test(`rewrites an unassigned v1 manifest for v${formatVersion}`, async (
    t,
  ) => {
    const { root, table: directory } = await paths(t);
    const start = await LocalTable.create(directory, schema, {
      formatVersion,
      partitionSpec: firstSpec,
    });
    const dataPath = join(root, 'v1-data.avro');
    await writeFile(dataPath, encodeRows(schema, [row(3, 'west')]));
    const file = await start.describeDataFile(dataPath);
    const original = encodeManifest(
      { version: 1, schema, spec: firstSpec, content: FileContent.Data },
      [{
        status: EntryStatus.Added,
        snapshotId: -1n,
        dataSequenceNumber: null,
        fileSequenceNumber: null,
        file,
      }],
    );
    const input = join(root, 'v1-manifest.avro');
    await writeFile(input, original);
    const table = await start.appendManifests([input]);
    const snapshot = selectSnapshot(table.metadata);
    if (formatVersion === 1) {
      const metadata = await readFile(new URL(table.metadataLocation));
      assert.equal(parseMetadata(metadata, {
        strictSchemaVersion: true,
      })['format-version'], 1);
    }
    if (formatVersion < 4) {
      const [manifest] = await loadSnapshotManifests(localFileIO, snapshot);
      assert.notEqual(manifest.path, pathToFileURL(input).href);
      const [entry] = readManifest(
        await localFileIO.read(manifest.path), manifest, firstSpec,
      );
      assert.equal(entry.snapshotId, snapshot['snapshot-id']);
      assert.equal(entry.dataSequenceNumber, formatVersion === 1 ? 0n : 1n);
    }
    assert.deepEqual(await Array.fromAsync(table.scan()), [row(3, 'west')]);
    assert.deepEqual(await readFile(input), original);
    await assert.rejects(table.appendManifests([input]), /already live/);
  });
}

test('v3 imports require active write defaults unless importing history', async (
  t,
) => {
  const { root, table: directory } = await paths(t);
  let table = await LocalTable.create(directory, schema, { formatVersion: 3 });
  table = await table.updateSchema((change) =>
    change.addColumn('score', 'int', { defaultValue: 5 })
      .updateColumnDefault('score', 99),
  );
  const data = pathToFileURL(join(root, 'historical.parquet'));
  const manifest = pathToFileURL(join(root, 'historical.avro'));
  await writeFile(data, encodeParquet(schema, [row(1, null)]));
  const file = await table.describeDataFile(data.href);
  const [spec] = table.metadata['partition-specs'];
  await writeFile(manifest, encodeManifest(
    { version: 3, schema, spec, content: FileContent.Data },
    [{
      status: EntryStatus.Added,
      snapshotId: null,
      dataSequenceNumber: null,
      fileSequenceNumber: null,
      file,
    }],
  ));

  const missing = /Missing field with a write default: score/;
  await assert.rejects(
    table.appendFiles([file], { trustFileMetadata: true }), missing,
  );
  await assert.rejects(table.appendManifests([manifest.href]), missing);
  const refreshed = await table.refresh();
  assert.equal(refreshed.metadataLocation, table.metadataLocation);

  table = await table.appendManifests([manifest.href], {
    allowMissingWriteDefaults: true,
  });
  table = await table.append([row(2, null)]);
  assert.deepEqual(sorted(await Array.fromAsync(table.scan())), [
    { ...row(1, null), score: 5 },
    { ...row(2, null), score: 99 },
  ]);
});

test(
  'registers an unassigned data manifest by reference and inherits v3 row IDs',
  async (t) => {
    const { root, table: directory } = await paths(t);
    const data = pathToFileURL(join(root, 'adopted.avro')).href;
    const bytes = encodeRows(schema, [row(3, 'west'), row(4, 'west')]);
    await writeFile(new URL(data), bytes);
    const file = {
      content: FileContent.Data,
      path: data,
      format: 'AVRO',
      partition: { region: 'west' },
      fileSize: BigInt(bytes.length),
      recordCount: 2n,
    };
    const path = pathToFileURL(join(root, 'adopted-manifest.avro')).href;
    const entry = {
      status: EntryStatus.Added,
      snapshotId: null,
      dataSequenceNumber: null,
      fileSequenceNumber: null,
      file,
    };
    const encode = (entries) =>
      encodeManifest(
        { version: 2, schema, spec: firstSpec, content: 0 },
        entries,
      );
    const manifestBytes = encode([entry]);
    await writeFile(new URL(path), manifestBytes);
    let table = await LocalTable.create(directory, schema, {
      formatVersion: 3,
      partitionSpec: firstSpec,
    });
    table = await table.append([row(1, 'east')], { format: 'avro' });
    const original = (
      await loadSnapshotManifests(
        localFileIO,
        selectSnapshot(table.metadata),
        table.metadata,
      )
    )[0];
    table = await table.appendManifests([path]);
    const snapshot = selectSnapshot(table.metadata);
    assert.deepEqual(
      (await loadSnapshotManifests(localFileIO, snapshot, table.metadata)).map(
        (item) => item.path,
      ),
      [path, original.path],
    );
    assert.equal(snapshot['added-rows'], 2n);
    assert.equal(snapshot.summary['total-records'], '3');
    assert.equal(snapshot.summary['manifests-created'], '1');
    assert.equal(snapshot.summary['manifests-kept'], '1');
    assert.equal(snapshot.summary['manifests-replaced'], '0');
    assert.deepEqual(
      (await Array.fromAsync(table.scan({ lineage: true })))
        .sort((a, b) => Number(a.id - b.id))
        .map((item) => item._row_id),
      [0n, 1n, 2n],
    );
    assert.deepEqual(await readFile(new URL(path)), manifestBytes);
    await assert.rejects(table.appendManifests([path]), /already live/);
    const assigned = pathToFileURL(join(root, 'assigned.avro')).href;
    await writeFile(new URL(assigned), encode([{ ...entry, snapshotId: 31n }]));
    await assert.rejects(
      table.appendManifests([assigned]),
      /unassigned added entries/,
    );
    assert.deepEqual(await readFile(new URL(path)), manifestBytes);
  },
);

for (const [sourceVersion, tableVersion] of [[2, 2], [2, 3], [3, 3]]) {
  test(
    `sanitizes v${sourceVersion} UUID bounds imported into v${tableVersion}`,
    async (t) => {
      const { root, table: directory } = await paths(t);
      const definition = {
        type: 'struct',
        'schema-id': 0,
        fields: [{ id: 1, name: 'key', type: 'uuid', required: true }],
      };
      const spec = { 'spec-id': 0, fields: [] };
      const keys = [
        '00000000-0000-4000-8000-000000000001',
        'ffffffff-ffff-4fff-8000-000000000001',
      ];
      const bounds = keys.map((key) => [{
        key: 1, value: Buffer.from(key.replaceAll('-', ''), 'hex'),
      }]);
      const created = await LocalTable.create(directory, definition, {
        formatVersion: tableVersion,
      });
      const base = await created.append([{ key: keys[0] }], { format: 'avro' });
      const files = [];
      for (const index of [0, 1]) {
        const path = join(root, `uuid-${index}.avro`);
        await writeFile(path, encodeRows(
          definition, keys.map((key) => ({ key })),
        ));
        files.push(await base.describeDataFile(path));
      }
      const entries = files.map((file, index) => ({
        status: EntryStatus.Added,
        snapshotId: null,
        dataSequenceNumber: index === 0 ? 1n : null,
        fileSequenceNumber: null,
        file,
      }));
      const decoded = decodeInternalAvro(encodeManifest(
        {
          version: sourceVersion, schema: definition, spec,
          content: FileContent.Data,
        },
        entries,
      ));
      const headers = Object.fromEntries(Object.entries(decoded.metadata)
        .filter(([key]) => !key.startsWith('avro.'))
        .map(([key, value]) => [key, value.toString('utf8')]));
      const records = [...decoded.records].map((record) => ({
        ...record,
        data_file: {
          ...record.data_file, lower_bounds: bounds[1], upper_bounds: bounds[0],
        },
      }));
      const original = encodeAvro(decoded.schema, records, headers);
      const input = join(root, 'uuid-manifest.avro');
      await writeFile(input, original);
      const table = await base.appendManifests([input]);
      const [manifest] = await loadSnapshotManifests(
        localFileIO, selectSnapshot(table.metadata), table.metadata,
      );
      assert.notEqual(manifest.path, pathToFileURL(input).href);
      assert.deepEqual(await readFile(input), original);
      const imported = [...readManifest(
        await localFileIO.read(manifest.path), manifest, spec,
      )];
      assert.deepEqual(imported.map(({ dataSequenceNumber }) =>
        dataSequenceNumber), [1n, 2n]);
      assert.deepEqual(imported.map(({ fileSequenceNumber }) =>
        fileSequenceNumber), [2n, 2n]);
      if (tableVersion === 3) {
        assert.deepEqual(imported.map(({ file }) => file.firstRowId), [1n, 3n]);
      }
      for (const { file } of imported) {
        assert.equal(file.lowerBounds?.has(1) ?? false, false);
        assert.equal(file.upperBounds?.has(1) ?? false, false);
      }
    },
  );
}

test(
  'copies a legacy manifest without a schema ID header and keeps its encoded records',
  async (t) => {
    const { root, table: directory } = await paths(t);
    const table = await LocalTable.create(directory, schema, {
      formatVersion: 3,
      partitionSpec: firstSpec,
    });
    const data = join(root, 'legacy-data.avro');
    await writeFile(data, encodeRows(schema, [row(3, 'west')]));
    const file = await table.describeDataFile(data);
    const manifest = decodeInternalAvro(
      encodeManifest(
        { version: 2, schema, spec: firstSpec, content: FileContent.Data },
        [
          {
            status: EntryStatus.Added,
            snapshotId: null,
            dataSequenceNumber: null,
            fileSequenceNumber: null,
            file,
          },
        ],
      ),
    );
    const headers = Object.fromEntries(
      Object.entries(manifest.metadata)
        .filter(([key]) => key !== 'schema-id' && !key.startsWith('avro.'))
        .map(([key, bytes]) => [key, bytes.toString('utf8')]),
    );
    const original = encodeAvro(
      manifest.schema,
      manifest.records,
      { ...headers, owner: 'external' },
      'snappy',
    );
    const path = join(root, 'legacy-manifest.avro');
    const inconsistent = join(root, 'inconsistent-manifest.avro');
    await writeFile(path, original);
    await writeFile(
      inconsistent,
      encodeAvro(manifest.schema, manifest.records, {
        ...headers,
        'schema-id': '1',
      }),
    );
    await assert.rejects(
      table.appendManifests([inconsistent]),
      /inconsistent schema ID/,
    );

    const metadataDirectory = join(directory, 'metadata');
    const before = (await readdir(metadataDirectory)).sort();
    const copiedManifest = async (table) =>
      (
        await loadSnapshotManifests(
          localFileIO,
          selectSnapshot(table.metadata),
          table.metadata,
        )
      )[0];
    let abandoned;
    await assert.rejects(
      table.transaction(async (tx) => {
        await tx.table.appendManifests([path]);
        abandoned = (await copiedManifest(tx.table)).path;
        assert.notEqual(abandoned, pathToFileURL(path).href);
        assert.deepEqual(await Array.fromAsync(tx.table.scan()), [
          row(3, 'west'),
        ]);
        throw new Error('abort manifest import');
      }),
      /abort manifest import/,
    );
    await assert.rejects(localFileIO.read(abandoned), { code: 'ENOENT' });
    assert.deepEqual((await readdir(metadataDirectory)).sort(), before);
    assert.deepEqual(await readFile(path), original);

    const committed = await table.appendManifests([path]);
    const copied = await copiedManifest(committed);
    assert.ok(
      copied.path.startsWith(pathToFileURL(metadataDirectory).href + '/'),
    );
    const bytes = Buffer.from(await localFileIO.read(copied.path));
    const sourceHeader = readAvroHeader(original, true);
    const copiedHeader = readAvroHeader(bytes, true);
    assert.deepEqual(copiedHeader.metadata, {
      ...sourceHeader.metadata,
      'schema-id': Buffer.from('0'),
    });
    assert.deepEqual(
      bytes.subarray(copiedHeader.offset),
      original.subarray(sourceHeader.offset),
    );
    assert.equal(copied.length, BigInt(bytes.length));
    assert.equal(copied.firstRowId, 0n);
    assert.deepEqual(await Array.fromAsync(committed.scan()), [row(3, 'west')]);
    assert.deepEqual(await readFile(path), original);
  },
);

for (const formatVersion of [2, 3]) {
  test(`imports explicit and inherited data sequences through a v${formatVersion
    } commit retry`, async (t) => {
    const { root, table: directory } = await paths(t);
    let table = await LocalTable.create(directory, schema, {
      formatVersion,
      properties: { 'commit.retry.min-wait-ms': '0' },
    });
    table = await table.append([row(10, null)]);
    table = await table.deleteEqual(['id'], [{ id: 42n }]);
    const files = [];
    for (const [label, id] of [
      ['older', 43],
      ['fresh', 44],
    ]) {
      const path = join(root, `${label}.avro`);
      await writeFile(
        path,
        encodeRows(schema, [row(42, label), row(id, label)]),
      );
      files.push(await table.describeDataFile(path));
    }
    const entries = files.map((file) => ({
      status: EntryStatus.Added,
      snapshotId: null,
      dataSequenceNumber: null,
      fileSequenceNumber: null,
      file,
    }));
    const spec = { 'spec-id': 0, fields: [] };
    const path = pathToFileURL(join(root, 'earlier-data-manifest.avro')).href;
    async function prewrite(older) {
      const bytes = encodeManifest(
        { version: formatVersion, schema, spec, content: FileContent.Data },
        [{ ...entries[0], ...older }, entries[1]],
      );
      await writeFile(new URL(path), bytes);
      return bytes;
    }
    const valid = decodeInternalAvro(await prewrite({}));
    const headers = Object.fromEntries(Object.entries(valid.metadata)
      .filter(([key]) => !key.startsWith('avro.'))
      .map(([key, value]) => [key, value.toString('utf8')]));
    const [first, second] = [...valid.records];
    const negative = encodeAvro(valid.schema, [
      { ...first, sequence_number: -1n }, second,
    ], headers);
    await writeFile(new URL(path), negative);
    await assert.rejects(
      table.appendManifests([path]),
      /data sequence number outside the table history/,
    );
    await prewrite({ dataSequenceNumber: 3n });
    await assert.rejects(
      table.appendManifests([path]),
      /data sequence number outside the table history/,
    );
    await prewrite({ dataSequenceNumber: 1n, fileSequenceNumber: 1n });
    await assert.rejects(
      table.appendManifests([path]),
      /unassigned added entries/,
    );
    assert.equal(
      (await table.refresh()).metadataLocation,
      table.metadataLocation,
    );

    const bytes = await prewrite({ dataSequenceNumber: 1n });
    let latest;
    const racing = (async function* () {
      yield path;
      latest = await table.append([row(100, null)]);
    })();
    table = await table.appendManifests(racing, { retries: 1 });
    const snapshot = selectSnapshot(table.metadata);
    const sequence = snapshot['sequence-number'];
    assert.equal(
      snapshot['parent-snapshot-id'],
      latest.metadata['current-snapshot-id'],
    );
    assert.equal(sequence, 4n);
    const imported = (
      await loadSnapshotManifests(localFileIO, snapshot, table.metadata)
    ).find((manifest) => manifest.path === path);
    assert.equal(imported.sequenceNumber, sequence);
    assert.equal(imported.minSequenceNumber, 1n);
    assert.deepEqual(await readFile(new URL(path)), bytes);
    const tasks = new Map(
      (await table.planFiles()).map((task) => [task.file.path, task]),
    );
    const [older, fresh] = files.map((file) => tasks.get(file.path));
    assert.equal(older.dataSequenceNumber, 1n);
    assert.equal(fresh.dataSequenceNumber, sequence);
    assert.equal(older.fileSequenceNumber, sequence);
    assert.equal(fresh.fileSequenceNumber, sequence);
    assert.deepEqual(sorted(await Array.fromAsync(table.scan())), [
      row(10, null),
      row(42, 'fresh'),
      row(43, 'older'),
      row(44, 'fresh'),
      row(100, null),
    ]);
    if (formatVersion === 3) {
      assert.equal(snapshot['first-row-id'], latest.metadata['next-row-id']);
      assert.equal(snapshot['added-rows'], 4n);
      const lineage = await Array.fromAsync(table.scan({ lineage: true }));
      assert.equal(
        lineage.find((row) => row.id === 43n)._last_updated_sequence_number,
        1n,
      );
      assert.equal(
        lineage.find((row) => row.id === 42n)._last_updated_sequence_number,
        sequence,
      );
    }
  });
}

for (const [format, encode] of [
  ['avro', encodeRows],
  ['parquet', encodeParquet],
]) {
  test(`checks physical v3 row lineage before importing ${format} data files`,
    async (t) => {
    const { root, table: directory } = await paths(t);
    const spec = { 'spec-id': 0, fields: [] };
    async function prewrite(name, file) {
      const path = join(root, `${name}-manifest.avro`);
      await writeFile(
        path,
        encodeManifest(
          { version: 3, schema, spec, content: FileContent.Data },
          [
            {
              status: EntryStatus.Added,
              snapshotId: null,
              dataSequenceNumber: null,
              fileSequenceNumber: null,
              file,
            },
          ],
        ),
      );
      return path;
    }

    let table = await LocalTable.create(directory, schema, {
      formatVersion: 3,
    });
    table = await table.append([row(1, 'east'), row(2, 'east')], { format });
    let source = await LocalTable.create(join(root, 'source'), schema, {
      formatVersion: 3,
    });
    source = await source.append([row(3, 'west'), row(4, 'west')], { format });
    source = await source.compact({ selection: { rewriteAll: true }, format });
    const [task] = await source.planFiles();
    const assigned = { ...task.file, firstRowId: null };
    const invalidManifest = await prewrite('assigned', assigned);
    const before = (await readdir(join(directory, 'metadata'))).sort();
    const original = await readFile(new URL(assigned.path));
    await assert.rejects(
      table.appendFiles([assigned]),
      /unassigned row lineage/,
    );
    await assert.rejects(
      table.appendManifests([invalidManifest]),
      /unassigned row lineage/,
    );
    assert.deepEqual(
      (await readdir(join(directory, 'metadata'))).sort(),
      before,
    );
    assert.deepEqual(await readFile(new URL(assigned.path)), original);

    const lineage = {
      ...schema,
      fields: [...schema.fields, ...lineageFields(schema.fields)],
    };
    const unassignedPath = pathToFileURL(
      join(root, `unassigned.${format}`),
    ).href;
    const bytes = encode(
      lineage,
      [row(3, 'west'), row(4, 'west')].map((value) => ({
        ...value,
        _row_id: null,
        _last_updated_sequence_number: null,
      })),
    );
    await writeFile(new URL(unassignedPath), bytes);
    const unassigned = {
      content: FileContent.Data,
      path: unassignedPath,
      format: format.toUpperCase(),
      partition: {},
      recordCount: 2n,
      fileSize: BigInt(bytes.length),
    };
    if (format === 'avro') {
      table = await table.appendFiles([unassigned]);
    } else {
      table = await table.appendManifests([
        await prewrite('unassigned', unassigned),
      ]);
    }
    const stored = sorted(await Array.fromAsync(table.scan({ lineage: true })));
    assert.deepEqual(
      stored.map((value) => [
        value.id,
        value._row_id,
        value._last_updated_sequence_number,
      ]),
      [
        [1n, 0n, 1n],
        [2n, 1n, 1n],
        [3n, 2n, 2n],
        [4n, 3n, 2n],
      ],
    );
  });
}

test(
  'imports a prewritten manifest with an equivalent bucket transform spelling',
  async (t) => {
    const { root, table: directory } = await paths(t);
    const field = {
      'source-id': 1,
      'field-id': 1000,
      name: 'key',
      transform: 'bucket[04]',
    };
    const spec = { 'spec-id': 0, fields: [field] };
    const table = await LocalTable.create(directory, schema, {
      formatVersion: 2,
      partitionSpec: spec,
    });
    const external = join(root, 'equivalent-data.avro');
    const data = row(19, 'west');
    await writeFile(external, encodeRows(schema, [data]));
    const file = {
      ...(await table.describeDataFile(external)),
      content: FileContent.Data,
    };
    const entry = {
      status: EntryStatus.Added,
      snapshotId: null,
      dataSequenceNumber: null,
      fileSequenceNumber: null,
      file,
    };
    const imported = join(root, 'equivalent-manifest.avro');
    const encode = (transform) =>
      encodeManifest(
        {
          version: 2,
          schema,
          spec: { ...spec, fields: [{ ...field, transform }] },
          content: 0,
        },
        [entry],
      );
    await writeFile(imported, encode('bucket[5]'));
    await assert.rejects(
      table.appendManifests([imported]),
      /uses a different partition spec/,
    );
    await writeFile(imported, encode('bucket[4]'));
    const updated = await table.appendManifests([imported]);
    assert.deepEqual(await Array.fromAsync(updated.scan()), [data]);
  },
);
