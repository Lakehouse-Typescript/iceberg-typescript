import assert from 'node:assert/strict';
import { test } from 'node:test';
import { EntryStatus, FileContent } from '../../dist/manifests/index.js';
import { TrackedContent, trackingStatus } from
  '../../dist/manifests/wire.js';
import { localFileIO } from '../../dist/entrypoints/storage.js';
import { v4StatsWriteLayout } from
  '../../dist/manifests/v4/stats-schema.js';
import { V4ManifestStager } from
  '../../dist/write/snapshot/root-manifest/stager.js';
import {
  create, ids, root, schema, values,
} from '../v4/snapshot-fixture.mjs';

function stager(table, metadata = table.metadata) {
  return new V4ManifestStager({
    io: localFileIO,
    table: metadata,
    parent: undefined,
    root: metadata.location,
    content: {},
    encryption: undefined,
    path: metadata.location,
    snapshotId: 1n,
    sequence: 1n,
    files: undefined,
  });
}

function trackedData(partition) {
  return {
    contentType: TrackedContent.Data,
    tracking: { status: trackingStatus.Added },
    fileFormat: 'AVRO',
    location: 'data.avro',
    fileSize: 1n,
    recordCount: 1n,
    ...(partition && { partition }),
  };
}

test(
  'rejects incomplete v4 metadata and unknown partition specs',
  async (t) => {
  const table = await create(t, 4);
  const incomplete = { ...table.metadata };
  delete incomplete['next-row-id'];

  assert.throws(() => stager(table, incomplete), {
    icebergCode: 'INVALID_METADATA',
  });
  assert.throws(() => stager(table).spec(999), {
    icebergCode: 'INVALID_METADATA',
  });
});

test('rejects Puffin and non-data files as v4 tracked data', async (t) => {
  const table = await create(t, 4);
  const value = stager(table);
  const [spec] = table.metadata['partition-specs'];

  for (const file of [
    { path: 'bad.puffin', format: 'PUFFIN', content: FileContent.Data },
    {
      path: 'bad-delete.avro',
      format: 'AVRO',
      content: FileContent.EqualityDeletes,
    },
  ]) {
    assert.throws(() => value.trackedData(
      file,
      spec,
      { status: trackingStatus.Added },
      [],
    ), { icebergCode: 'INVALID_METADATA' });
  }
});

test('tracks partition field changes and ignores empty append groups',
  async (t) => {
    const table = await create(t, 4);
    const value = stager(table);
    const [spec] = table.metadata['partition-specs'];
    const field = { id: 1000, name: 'part', type: 'int' };
    const partition = new Map([[field.id, 1]]);

    value.direct(trackedData(), [field]);
    value.direct(trackedData(partition), [field]);
    value.direct(trackedData(partition), [{ ...field, type: 'long' }]);
    assert.equal(value.rootPartitionFields.get(field.id).type, 'long');
    assert.doesNotThrow(() => value.direct(
      trackedData(partition),
      [{ ...field, type: 'int' }],
    ));
    assert.throws(() => value.direct(
      trackedData(partition),
      [{ ...field, type: 'string' }],
    ), { icebergCode: 'INVALID_METADATA' });

    await value.append(spec, [], undefined, false);
    value.rewriteLeaves(spec, [], undefined, 1n);
  });

test('tracks optional file metadata and splits oversized v4 leaves',
  async (t) => {
    let table = await create(t, 4);
    table = await table.append(values([1]));
    const [{ file }] = await table.planFiles();
    const value = stager(table);
    const [spec] = table.metadata['partition-specs'];
    const tracked = value.trackedData(
      file,
      spec,
      { status: trackingStatus.Added },
      [],
    );
    const entry = {
      status: EntryStatus.Added,
      snapshotId: 1n,
      dataSequenceNumber: null,
      fileSequenceNumber: null,
      file,
    };

    value.rewriteLeaves(spec, [entry], undefined, 4096n);
    value.rewriteLeaves(spec, [entry], {
      schema: table.metadata.schemas[0],
      types: new Map(),
    }, 4096n);
    value.writeSizedLeaves(spec, [tracked, tracked], [], 1n);
    value.writeSizedLeaves(spec, [tracked], [], 1n, {
      schemaId: table.metadata.schemas[0]['schema-id'],
      contentStatsLayout: v4StatsWriteLayout(
        table.metadata.schemas[0].fields,
      ),
    });

    assert.ok(value.staged.length >= 5);
  });

test('keeps v4 leaves separate across schema changes and size limits',
  async (t) => {
    let table = await create(t, 4);
    table = await table.updateProperties({
      'commit.v4.manifest-merge.enabled': 'true',
      'commit.manifest.min-count-to-merge': '2',
    });
    table = await table.append(values([1]));
    table = await table.updateSchema({
      ...schema,
      fields: [...schema.fields, {
        id: 2, name: 'label', type: 'string', required: false,
      }],
    });
    table = await table.append([{ id: 2, label: 'new' }]);
    assert.deepEqual(await ids(table), [1, 2]);
    assert.equal((await root(table)).files.length, 2);

    let sized = await create(t, 4);
    sized = await sized.updateProperties({
      'commit.v4.manifest-merge.enabled': 'true',
      'commit.manifest.min-count-to-merge': '2',
    });
    sized = await sized.append(values([1, 2]));
    const [existing] = (await root(sized)).files;
    sized = await sized.updateProperties({
      'commit.manifest.target-size-bytes': String(existing.fileSize),
    });
    sized = await sized.append(values([3, 4]));
    assert.deepEqual(await ids(sized), [1, 2, 3, 4]);
    assert.equal((await root(sized)).files.length, 2);
  });
