import assert from 'node:assert/strict';
import { test } from 'node:test';
import {
  encodeManifestList,
  EntryStatus,
  FileContent,
  ManifestContent,
} from '../../dist/entrypoints/manifests.js';
import { encodeManifestEntries }
  from '../../dist/manifests/avro/write-entries.js';
import { encodeRows } from '../../dist/entrypoints/avro.js';
import {
  createMetadata,
  IcebergTable,
  stringifyIcebergJson,
} from '../../dist/index.js';
import { upgradeTableMetadata } from '../../dist/table-evolution/upgrade.js';
import { positionSchema } from '../../dist/scan/delete-files/positions.js';

const schema = {
  type: 'struct',
  'schema-id': 0,
  fields: [{ id: 1, name: 'id', type: 'int', required: true }],
};

test('v4 qualifies Hadoop paths in metadata, manifests and position deletes', async () => {
  const root = '/warehouse/events';
  const prefix = 'hdfs://namenode:8020';
  const base = createMetadata(prefix + root, schema, { formatVersion: 2 });
  const spec = base['partition-specs'][0];
  const dataPath = root + '/data/old.avro';
  const deletePath = root + '/data/delete.avro';
  const listPath = root + '/metadata/snap.avro';
  const files = new Map();
  const data = encodeRows(schema, [{ id: 1 }, { id: 2 }]);
  const positions = encodeRows(positionSchema, [
    { file_path: dataPath, pos: 0n },
  ]);
  files.set(prefix + dataPath, data);
  files.set(prefix + deletePath, positions);
  const manifest = (name, path, content, bytes, count, seq) => {
    const type =
      content === 0 ? ManifestContent.Data : ManifestContent.Deletes;
    const full = root + '/metadata/' + name + '.avro';
    const encoded = encodeManifestEntries(
      { version: 2, schema, spec, content: type },
      [
        {
          status: EntryStatus.Added,
          snapshotId: 2n,
          dataSequenceNumber: seq,
          fileSequenceNumber: seq,
          file: {
            content,
            path,
            format: 'AVRO',
            partition: {},
            recordCount: count,
            fileSize: BigInt(bytes.length),
          },
        },
      ],
      new Map(),
    );
    files.set(prefix + full, encoded);
    return {
      path: full,
      length: BigInt(encoded.length),
      content: type,
      partitionSpecId: 0,
      snapshotId: 2n,
      sequenceNumber: 2n,
      minSequenceNumber: seq,
      addedFilesCount: 1,
      existingFilesCount: 0,
      deletedFilesCount: 0,
      addedRowsCount: count,
      existingRowsCount: 0n,
      deletedRowsCount: 0n,
      partitions: null,
      firstRowId: null,
      keyMetadata: null,
    };
  };
  const manifests = [
    manifest('data', dataPath, FileContent.Data, data, 2n, 1n),
    manifest(
      'deletes',
      deletePath,
      FileContent.PositionDeletes,
      positions,
      1n,
      2n,
    ),
  ];
  const list = encodeManifestList(2, 2n, undefined, 2n, manifests);
  files.set(prefix + listPath, list);
  base['last-sequence-number'] = 2n;
  base['current-snapshot-id'] = 2n;
  base.snapshots = [
    {
      'snapshot-id': 2n,
      'timestamp-ms': 2,
      'sequence-number': 2n,
      'manifest-list': listPath,
      summary: { operation: 'delete' },
    },
  ];
  base['metadata-log'] = [
    {
      'timestamp-ms': 1,
      'metadata-file': root + '/metadata/old.metadata.json',
    },
  ];
  const upgraded = upgradeTableMetadata(base, 4);
  assert.equal(upgraded.snapshots[0]['manifest-list'], prefix + listPath);
  assert.equal(
    upgraded['metadata-log'][0]['metadata-file'],
    prefix + root + '/metadata/old.metadata.json',
  );
  const table = IcebergTable.fromMetadataJson(
    stringifyIcebergJson(upgraded),
    undefined,
    {
      async read(path) {
        assert.ok(files.has(path), `Unexpected path ${path}`);
        return files.get(path);
      },
    },
  );
  const [task] = await table.planFiles();
  assert.equal(task.file.path, prefix + dataPath);
  assert.equal(task.deletes[0].file.path, prefix + deletePath);
  assert.deepEqual(await Array.fromAsync(table.scan()), [{ id: 2 }]);
});
