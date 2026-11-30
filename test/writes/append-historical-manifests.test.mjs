import assert from 'node:assert/strict';
import { readFile, writeFile } from 'node:fs/promises';
import { join } from 'node:path';
import { pathToFileURL } from 'node:url';
import { test } from 'node:test';
import {
  EntryStatus,
  FileContent,
  encodeManifest,
} from '../../dist/entrypoints/manifests.js';
import { LocalTable } from '../../dist/entrypoints/table.js';
import { encodeRows } from '../../dist/entrypoints/avro.js';
import { localFileIO } from '../../dist/entrypoints/storage.js';
import { selectSnapshot } from '../../dist/entrypoints/metadata.js';
import { stringifyIcebergJson } from '../../dist/index.js';
import { encodeManifestEntries } from '../../dist/manifests/index.js';
import { loadSnapshotManifests } from
  '../../dist/manifests/snapshot-manifests.js';
import { applyTransform } from '../../dist/values/index.js';
import {
  firstSpec,
  paths,
  row,
  schema,
  sorted,
} from './append-files-fixture.mjs';

test(
  'rejects incompatible manifest field types before publication and accepts historical partition types',
  async (t) => {
    const { root, table: directory } = await paths(t);
    const original = {
      type: 'struct',
      'schema-id': 0,
      fields: [{ id: 1, name: 'id', type: 'int', required: true }],
    };
    const spec = {
      'spec-id': 0,
      fields: [
        {
          'source-id': 1,
          'field-id': 1000,
          name: 'key',
          transform: 'identity',
        },
      ],
    };
    const unpartitioned = { 'spec-id': 0, fields: [] };
    async function prewrite(source, value, partitionSpec) {
      const type = source.fields[0].type;
      const data = pathToFileURL(join(root, `${type}.avro`)).href;
      const bytes = encodeRows(source, [{ id: value }]);
      await writeFile(new URL(data), bytes);
      const file = {
        content: FileContent.Data,
        path: data,
        format: 'AVRO',
        partition: partitionSpec.fields.length ? { key: value } : {},
        fileSize: BigInt(bytes.length),
        recordCount: 1n,
      };
      const manifest = pathToFileURL(join(root, `${type}-manifest.avro`)).href;
      await writeFile(
        new URL(manifest),
        encodeManifest(
          { version: 2, schema: source, spec: partitionSpec, content: 0 },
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
      return manifest;
    }

    const rejectDir = join(root, 'incompatible');
    const rejectTable = await LocalTable.create(rejectDir, original, {
      formatVersion: 2,
    });
    const incompatible = await prewrite(
      { ...original, fields: [{ ...original.fields[0], type: 'float' }] },
      1.25,
      unpartitioned,
    );
    await assert.rejects(
      rejectTable.appendManifests([incompatible]),
      /Incompatible change for field id/,
    );
    assert.equal(
      (await LocalTable.open(rejectDir)).metadata.snapshots?.length ?? 0,
      0,
    );

    const compatible = await prewrite(original, 19, spec);
    let table = await LocalTable.create(directory, original, {
      formatVersion: 2,
      partitionSpec: spec,
    });
    table = await table.updateSchema({
      ...original,
      fields: [{ ...original.fields[0], type: 'long' }],
    });
    table = await table.appendManifests([compatible]);
    assert.equal((await table.planFiles())[0].file.partition.key, 19);
    assert.deepEqual(
      await Array.fromAsync(
        table.scan({ where: { op: 'eq', column: 'id', value: 19n } }),
      ),
      [{ id: 19n }],
    );
    assert.deepEqual(await table.aggregate([{ op: 'min', column: 'id' }]), [
      19n,
    ]);
  },
);

for (const retainIntSchema of [false, true]) {
  test(`adopts prewritten manifests with a retired source and ${retainIntSchema
    ? 'a retained int schema' : 'no retained source schema'}`, async (t) => {
    const { root, table: directory } = await paths(t);
    const narrow = {
      ...schema,
      fields: [schema.fields[0], { ...schema.fields[1], type: 'int' }],
    };
    const wide = 3_000_000_000n;
    let table = await LocalTable.create(directory, narrow, {
      formatVersion: 3,
      partitionSpec: firstSpec,
      properties: { 'commit.manifest-merge.enabled': 'false' },
    });
    table = await table.append([row(1, 7)]);
    if (retainIntSchema) {
      table = await table.setRef(
        'retained-int',
        selectSnapshot(table.metadata)['snapshot-id'],
        'tag',
      );
    }
    table = await table.updateSchema({
      ...schema,
      fields: [schema.fields[0], { ...schema.fields[1], type: 'long' }],
    });
    const promoted = table.schema;
    table = await table.append([row(2, wide)]);

    async function prewrite(name, source, data) {
      const path = pathToFileURL(join(root, `${name}-manifest.avro`)).href;
      const file = pathToFileURL(join(root, `${name}-data.avro`)).href;
      const bytes = encodeRows(source, [data]);
      await writeFile(new URL(file), bytes);
      const entry = {
        status: EntryStatus.Added,
        snapshotId: null,
        dataSequenceNumber: null,
        fileSequenceNumber: null,
        file: {
          path: file,
          format: 'AVRO',
          content: FileContent.Data,
          partition: { region: data.region },
          recordCount: 1n,
          fileSize: BigInt(bytes.length),
        },
      };
      const manifest = encodeManifest(
        { version: 2, schema: source, spec: firstSpec, content: 0 },
        [entry],
      );
      await writeFile(new URL(path), manifest);
      return { path, entry, manifest };
    }
    const importedInt = await prewrite('historical-int', narrow, row(3, 7));
    const importedLong = await prewrite(
      'historical-long',
      promoted,
      row(4, wide + 20n),
    );

    table = await table.updatePartitionSpec([]);
    table = await table.updateSchema({ ...schema, fields: [schema.fields[0]] });
    table = await table.append([{ id: 5n }]);
    table = await table.expireSnapshots({
      olderThan: Number.MAX_SAFE_INTEGER,
      retainLast: 1,
    });
    const metadata = structuredClone(table.metadata);
    const namedSchemas = new Set(
      metadata.snapshots.map((snapshot) => snapshot['schema-id']),
    );
    metadata.schemas = metadata.schemas.filter((schema) =>
      namedSchemas.has(schema['schema-id']),
    );
    assert.deepEqual(
      metadata.schemas.map(
        (schema) => schema.fields.find((field) => field.id === 2)?.type,
      ),
      retainIntSchema ? ['int', undefined] : [undefined],
    );
    await writeFile(
      new URL(table.metadataLocation),
      stringifyIcebergJson(metadata),
    );
    table = await LocalTable.open(directory);

    const bad = join(root, 'mismatched-partition-type.avro');
    await writeFile(
      bad,
      encodeManifestEntries(
        { version: 2, schema: promoted, spec: firstSpec, content: 0 },
        [importedInt.entry],
        new Map([['region', 'int']]),
      ),
    );
    await assert.rejects(
      table.appendManifests([bad]),
      /uses different partition types/,
    );
    const incompatible = await prewrite(
      'incompatible-historical-type',
      schema,
      row(6, 'west'),
    );
    await assert.rejects(
      table.appendManifests([incompatible.path]),
      retainIntSchema
        ? /incompatible historical type for partition source ID 2/
        : /incompatible historical partition type for field ID 1000/,
    );
    assert.equal(
      (await table.refresh()).metadataLocation,
      table.metadataLocation,
    );
    const firstRowId = table.metadata['next-row-id'];
    const previous = selectSnapshot(table.metadata)['snapshot-id'];
    table = await table.appendManifests([importedInt.path, importedLong.path]);
    const snapshot = selectSnapshot(table.metadata);
    assert.equal(snapshot['parent-snapshot-id'], previous);
    assert.equal(snapshot['added-rows'], 2n);
    assert.equal(table.metadata['next-row-id'], firstRowId + 2n);
    const committed = new Map(
      (await loadSnapshotManifests(localFileIO, snapshot, table.metadata)).map(
        (manifest) => [manifest.path, manifest],
      ),
    );
    const tasks = new Map(
      (await table.planFiles()).map((task) => [task.file.path, task]),
    );
    for (const [index, imported] of [importedInt, importedLong].entries()) {
      const manifest = committed.get(imported.path);
      assert.equal(manifest.partitionSpecId, firstSpec['spec-id']);
      assert.equal(manifest.firstRowId, firstRowId + BigInt(index));
      assert.equal(manifest.sequenceNumber, snapshot['sequence-number']);
      const task = tasks.get(imported.entry.file.path);
      assert.deepEqual(task.file.partition, imported.entry.file.partition);
      assert.equal(task.dataSequenceNumber, snapshot['sequence-number']);
      assert.equal(task.fileSequenceNumber, snapshot['sequence-number']);
      assert.deepEqual(
        await readFile(new URL(imported.path)),
        imported.manifest,
      );
    }
    const lineage = sorted(
      await Array.fromAsync(table.scan({ columns: ['id'], lineage: true })),
    );
    assert.deepEqual(
      lineage.map((row) => row.id),
      [1n, 2n, 3n, 4n, 5n],
    );
    assert.equal(lineage.find((row) => row.id === 3n)._row_id, firstRowId);
    assert.equal(lineage.find((row) => row.id === 4n)._row_id, firstRowId + 1n);
  });
}

test('validates a retired partition source type retained only by a tag', async (
  t) => {
  const { root, table: directory } = await paths(t);
  const narrow = {
    ...schema,
    fields: [schema.fields[0], { ...schema.fields[1], type: 'int' }],
  };
  const transform = 'bucket[4]';
  const spec = {
    ...firstSpec,
    fields: [{ ...firstSpec.fields[0], transform }],
  };
  let table = await LocalTable.create(directory, narrow, {
    formatVersion: 3,
    partitionSpec: spec,
  });
  table = await table.append([row(1, 7)]);
  table = await table.setRef(
    'retained-int',
    selectSnapshot(table.metadata)['snapshot-id'],
    'tag',
  );
  table = await table.updatePartitionSpec([]);
  table = await table.updateSchema({ ...schema, fields: [schema.fields[0]] });
  table = await table.replacePartitions([{ id: 2n }]);
  table = await table.rewriteManifests();
  table = await table.expireSnapshots({
    olderThan: Number.MAX_SAFE_INTEGER,
    retainLast: 1,
  });
  assert.deepEqual(
    (await table.planFiles()).map((task) => task.specId),
    [1],
  );
  assert.deepEqual(
    table.metadata.schemas.map(
      (schema) => schema.fields.find((field) => field.id === 2)?.type,
    ),
    ['int', undefined],
  );

  const data = row(3, 'west');
  const dataPath = pathToFileURL(join(root, 'incompatible-source.avro')).href;
  const bytes = encodeRows(schema, [data]);
  await writeFile(new URL(dataPath), bytes);
  const path = join(root, 'incompatible-source-manifest.avro');
  await writeFile(
    path,
    encodeManifest({ version: 2, schema, spec, content: 0 }, [
      {
        status: EntryStatus.Added,
        snapshotId: null,
        dataSequenceNumber: null,
        fileSequenceNumber: null,
        file: {
          path: dataPath,
          content: FileContent.Data,
          format: 'AVRO',
          fileSize: BigInt(bytes.length),
          recordCount: 1n,
          partition: {
            region: applyTransform(transform, 'string', data.region),
          },
        },
      },
    ]),
  );
  await assert.rejects(
    table.appendManifests([path]),
    /incompatible historical type for partition source ID 2/,
  );
  assert.equal(
    (await table.refresh()).metadataLocation,
    table.metadataLocation,
  );
  assert.deepEqual(await Array.fromAsync(table.scan()), [{ id: 2n }]);
});

for (const rewrite of [false, true]) {
  test(`retains staged data through an ${rewrite ? 'adopted and rewritten'
    : 'adopted'} manifest`, async (t) => {
    const { root, table: directory } = await paths(t);
    const table = await LocalTable.create(directory, schema, {
      formatVersion: 2,
      partitionSpec: firstSpec,
      properties: { 'commit.manifest-merge.enabled': 'false' },
    });
    const path = pathToFileURL(join(root, 'transaction-import.avro')).href;
    let stagedData;
    let stagedList;
    const published = await table.transaction(async (tx) => {
      await tx.table.append([row(1, 'west')], {
        format: 'avro',
        stageOnly: true,
      });
      const snapshot = tx.table.metadata.snapshots.at(-1);
      const [{ file }] = await tx.table.planFiles({
        snapshotId: snapshot['snapshot-id'],
      });
      stagedData = file.path;
      stagedList = snapshot['manifest-list'];
      const alias = file.path
        .replace('file:///', 'file:/')
        .replace('/warehouse/', '/ware%68ouse/');
      assert.notEqual(alias, file.path);
      await writeFile(
        new URL(path),
        encodeManifest({ version: 2, schema, spec: firstSpec, content: 0 }, [
          {
            status: EntryStatus.Added,
            snapshotId: null,
            dataSequenceNumber: null,
            fileSequenceNumber: null,
            file: { ...file, path: alias },
          },
        ]),
      );
      await tx.table.appendManifests([path]);
      await tx.table.append([row(2, 'east')], { format: 'avro' });
      if (rewrite) {
        await tx.table.rewriteManifests();
      }
      await tx.table.expireSnapshots({
        olderThan: Date.now() + 100_000,
        retainLast: 1,
      });
    });
    await assert.rejects(localFileIO.read(stagedList), { code: 'ENOENT' });
    assert.ok(await localFileIO.size(stagedData));
    assert.deepEqual(sorted(await Array.fromAsync(published.scan())), [
      row(1, 'west'),
      row(2, 'east'),
    ]);
  });
}
