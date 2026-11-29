import assert from 'node:assert/strict';
import { readFile } from 'node:fs/promises';
import { test } from 'node:test';
import { encodeAvro, encodeRows } from '../../dist/avro/index.js';
import { encodeManifestList } from '../../dist/entrypoints/manifests.js';
import { IcebergTable } from '../../dist/entrypoints/table.js';

const field = (name, id, type) => ({ name, 'field-id': id, type });
const record = (name, fields) => ({ name, type: 'record', fields });
const manifestShape = record('manifest_entry', [
  field('status', 0, 'int'),
  field('snapshot_id', 1, ['null', 'long']),
  field('sequence_number', 3, ['null', 'long']),
  field('file_sequence_number', 4, ['null', 'long']),
  field('data_file', 2, record('r2', [
    field('content', 134, 'int'),
    field('file_path', 100, 'string'),
    field('file_format', 101, 'string'),
    field('partition', 102, record('r102', [
      field('difference', 1000, 'long'),
    ])),
    field('record_count', 103, 'long'),
    field('file_size_in_bytes', 104, 'long'),
    field('equality_ids', 135, ['null', {
      type: 'array', items: 'int', 'element-id': 136,
    }]),
  ])),
]);

test('reads externally authored v3 multi-source partition and sort metadata',
  async () => {
    const fixture = await readFile(new URL(
      '../fixtures/v3-multi-source-layout.json', import.meta.url,
    ), 'utf8');
    const metadata = JSON.parse(fixture);
    const [schema] = metadata.schemas;
    const [spec] = metadata['partition-specs'];
    const root = metadata.location;
    const storage = new Map();
    const io = { async read(path) {
      assert.ok(storage.has(path), path);
      return storage.get(path);
    } };
    function content(name, band, difference) {
      const deleteFile = band === null;
      const path = `${root}/${name}.avro`;
      const bytes = deleteFile
        ? encodeRows({ ...schema, fields: [schema.fields[0]] }, [{ id: 1 }])
        : encodeRows(schema, [{ id: 1, band }]);
      storage.set(path, bytes);
      return {
        status: 1, snapshot_id: null, sequence_number: null,
        file_sequence_number: null,
        data_file: {
          content: deleteFile ? 2 : 0, file_path: path, file_format: 'AVRO',
          record_count: 1n, file_size_in_bytes: BigInt(bytes.byteLength),
          partition: { difference }, equality_ids: deleteFile ? [1] : null,
        },
      };
    }
    function manifest(name, rows, sequence, firstRowId) {
      const path = `${root}/${name}.avro`;
      const deletes = firstRowId === null;
      const bytes = encodeAvro(manifestShape, rows, {
        'format-version': '3', 'partition-spec-id': '0',
        schema: JSON.stringify(schema),
        'partition-spec': JSON.stringify(spec.fields),
        content: deletes ? 'deletes' : 'data',
      });
      storage.set(path, bytes);
      return {
        path, length: BigInt(bytes.byteLength), partitionSpecId: 0,
        content: deletes ? 1 : 0, sequenceNumber: sequence,
        minSequenceNumber: sequence, snapshotId: sequence,
        addedFilesCount: rows.length, addedRowsCount: BigInt(rows.length),
        existingFilesCount: 0, existingRowsCount: 0n,
        deletedFilesCount: 0, deletedRowsCount: 0n,
        firstRowId, partitions: null, keyMetadata: null,
      };
    }
    const files = [
      manifest('data', [content('a', 8n, 7n), content('b', 2n, 1n)], 1n, 0n),
      manifest('deletes', [content('eq', null, 7n)], 2n, null),
    ];
    storage.set(`${root}/snap.avro`, encodeManifestList(
      3, 2n, undefined, 2n, files, 2n,
    ));
    const table = IcebergTable.fromMetadataJson(fixture, undefined, io);
    assert.deepEqual(
      table.metadata['partition-specs'][0].fields[0]['source-ids'], [2, 1],
    );
    assert.deepEqual(
      table.metadata['sort-orders'][0].fields[0]['source-ids'], [1, 2],
    );
    const where = { op: 'eq', column: 'id', value: 1 };
    const plan = await table.planFiles({ where });
    assert.deepEqual(plan.map(({ file, deletes }) =>
      [file.partition.difference, deletes.length]), [[7n, 1], [1n, 0]]);
    assert.deepEqual(await Array.fromAsync(table.scan({ where })), [
      { id: 1, band: 2n },
    ]);
  },
);
