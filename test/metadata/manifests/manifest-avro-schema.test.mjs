import assert from 'node:assert/strict';
import { mkdtemp, rm, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { test } from 'node:test';
import {
  encodeManifestList,
  encodeManifest,
  EntryStatus,
  FileContent,
  ManifestContent,
  readManifest,
  readManifestList,
} from '../../../dist/entrypoints/manifests.js';
import { IcebergTable } from '../../../dist/index.js';
import { LocalTable } from '../../../dist/entrypoints/table.js';
import { localFileIO } from '../../../dist/entrypoints/storage.js';
import { selectSnapshot } from '../../../dist/entrypoints/metadata.js';
import { decodeInternalAvro, encodeAvro, readAvroHeader }
  from '../../../dist/avro/container/index.js';
import { AvroCursor, AvroWriter } from '../../../dist/avro/records/datum.js';
import {
  selectedFileMetrics,
} from '../../../dist/manifests/avro/file-metrics.js';

function changeArraySchema(parent, fieldId, variant) {
  const field = parent.fields.find((field) => field['field-id'] === fieldId);
  if (variant === 'object null') {
    field.type[0] = { type: 'null' };
    return;
  }
  const array = field.type[1];
  parent.namespace = 'fixture';
  parent.fields.unshift({
    name: 'extension_' + fieldId,
    type: ['null', array.items],
    default: null,
  });
  array.items = array.items.name;
}

function rewriteAvro(bytes, changeSchema, changeRecord = () => {}) {
  const { schema, records, metadata } = decodeInternalAvro(bytes);
  const physical = structuredClone(schema);
  const rows = [...records];
  changeSchema(physical);
  rows.forEach(changeRecord);
  const headers = Object.fromEntries(
    Object.entries(metadata)
      .filter(([key]) => !key.startsWith('avro.'))
      .map(([key, value]) => [key, value.toString('utf8')]),
  );
  return encodeAvro(physical, rows, headers);
}

test('validates projected metrics across single-entry Avro blocks', () => {
  const type = {
    type: 'record', name: 'entry', fields: [{
      name: 'data_file', 'field-id': 2, type: {
        type: 'record', name: 'data_file', fields: [{
          name: 'value_counts', 'field-id': 109, type: {
            type: 'array', items: {
              type: 'record', name: 'count', fields: [
                { name: 'key', 'field-id': 119, type: 'int' },
                { name: 'value', 'field-id': 120, type: 'long' },
              ],
            },
          },
        }],
      },
    }],
  };
  const header = readAvroHeader(encodeAvro(type, []), true);
  const read = selectedFileMetrics(header, new Set()).type.recordReader();
  const cursor = (ids, budget) => {
    const writer = new AvroWriter();
    for (const id of ids) {
      writer.collectionCount(1);
      writer.int(id);
      writer.long(1n);
    }
    writer.int(0);
    return new AvroCursor(writer.finish(), 0, budget);
  };
  assert.doesNotThrow(() => read(cursor([1], 1)));
  assert.doesNotThrow(() => read(cursor([1, 1024], 2)));
  assert.throws(() => read(cursor([1, 1024], 1)), {
    icebergCode: 'DATA_SIZE_LIMIT',
  });
  for (const id of [1, 1024]) {
    assert.throws(() => read(cursor([id, id], 2)),
      /Duplicate metrics field ID/);
  }
});

test(
  'reads reordered and renamed manifest list fields by ID and rejects duplicate IDs',
  () => {
    const expected = [1, 2].map((index) => ({
      path: `file:///data/manifest-${index}.avro`,
      length: 400n,
      partitionSpecId: 0,
      snapshotId: 3n,
      content: 0,
      sequenceNumber: 1n,
      minSequenceNumber: 1n,
      addedFilesCount: index,
      existingFilesCount: 0,
      deletedFilesCount: 0,
      addedRowsCount: BigInt(index),
      existingRowsCount: 0n,
      deletedRowsCount: 0n,
      partitions: null,
      keyMetadata: null,
      firstRowId: null,
    }));
    const encoded = encodeManifestList(2, 3n, undefined, 1n, expected);
    const source = [...expected];
    const first = source[0];
    source[0] = {
      ...first,
      get path() {
        source.push(first);
        return first.path;
      },
    };
    assert.deepEqual(
      readManifestList(encodeManifestList(2, 3n, undefined, 1n, source)),
      expected,
    );
    assert.equal(source.length, 3);

    const renamed = rewriteAvro(
      encoded,
      (schema) => {
        schema.fields.find((field) => field['field-id'] === 500).name =
          'location';
        schema.fields.reverse();
      },
      (row) => {
        row.location = row.manifest_path;
      },
    );
    assert.deepEqual(readManifestList(renamed), expected);
    assert.deepEqual(readManifestList(renamed), expected);

    const duplicate = rewriteAvro(encoded, (schema) => {
      schema.fields.find((field) => field['field-id'] === 501)['field-id'] =
        500;
    });
    assert.throws(
      () => readManifestList(duplicate),
      /Duplicate Avro field ID 500/,
    );
  },
);

test(
  'rejects missing and null required fields in v2 manifest lists',
  () => {
    const entry = {
      path: 'file:///data/manifest.avro', length: 400n, partitionSpecId: 0,
      snapshotId: 3n, content: ManifestContent.Data, sequenceNumber: 1n,
      minSequenceNumber: 1n, addedFilesCount: 1, existingFilesCount: 0,
      deletedFilesCount: 0, addedRowsCount: 1n, existingRowsCount: 0n,
      deletedRowsCount: 0n, partitions: null, firstRowId: null,
    };
    const encoded = encodeManifestList(2, 3n, undefined, 1n, [entry]);
    for (const name of [
      'content', 'sequence_number', 'min_sequence_number',
      'added_files_count', 'existing_files_count', 'deleted_files_count',
      'added_rows_count', 'existing_rows_count', 'deleted_rows_count',
    ]) {
      const missing = rewriteAvro(encoded, (schema) => {
        schema.fields = schema.fields.filter((field) => field.name !== name);
      });
      const nullable = rewriteAvro(encoded, (schema) => {
        const field = schema.fields.find((field) => field.name === name);
        field.type = ['null', field.type];
      }, (row) => { row[name] = null; });
      for (const invalid of [missing, nullable]) {
        assert.throws(() => readManifestList(invalid), {
          icebergCode: 'CORRUPT_DATA',
          message: `Missing manifest list field ${name}`,
        });
      }
    }

    const { schema, records } = decodeInternalAvro(encoded);
    const rows = [...records];
    const [unversioned] = readManifestList(encodeAvro(schema, rows));
    assert.equal(unversioned.sequenceNumber, 1n);
    assert.throws(() => readManifestList(encodeAvro(schema, rows, {
      'format-version': '99',
    })), { icebergCode: 'UNSUPPORTED_FEATURE' });
    const [declaredV1] = readManifestList(encodeAvro(schema, rows, {
      'format-version': '1',
    }));
    assert.equal(declaredV1.sequenceNumber, 0n);
    assert.equal(declaredV1.minSequenceNumber, 0n);
    const [legacy] = readManifestList(encodeManifestList(1, 3n, undefined, 0n, [
      { ...entry, addedFilesCount: null, addedRowsCount: null },
    ]));
    assert.equal(legacy.sequenceNumber, 0n);
    assert.equal(legacy.addedFilesCount, null);
    assert.equal(legacy.addedRowsCount, null);
  },
);

test('rejects invalid manifest-list sequences before encoding', () => {
  const entry = {
    path: 'file:///data/manifest.avro', length: 400n, partitionSpecId: 0,
    snapshotId: 3n, content: ManifestContent.Data, sequenceNumber: 1n,
    minSequenceNumber: 1n, addedFilesCount: 1, existingFilesCount: 0,
    deletedFilesCount: 0, addedRowsCount: 1n, existingRowsCount: 0n,
    deletedRowsCount: 0n, partitions: null, firstRowId: null,
  };
  for (const changes of [
    { sequenceNumber: -1n },
    { minSequenceNumber: -1n },
    { minSequenceNumber: 2n },
  ]) {
    assert.throws(
      () => encodeManifestList(
        2, 3n, undefined, 1n, [{ ...entry, ...changes }],
      ),
      { icebergCode: 'INVALID_ARGUMENT' },
    );
  }
  assert.throws(() => encodeManifestList(2, 3n, undefined, 0n, []), {
    icebergCode: 'INVALID_ARGUMENT',
  });
  assert.throws(
    () => encodeManifestList(1, 3n, undefined, 1n, []),
    {
      icebergCode: 'INVALID_ARGUMENT',
      message: /Invalid sequence number for v1 manifest list/,
    },
  );
});

for (const formatVersion of [1, 2]) {
  test(
    `rejects a manifest list written for another v${formatVersion} snapshot`,
    async (t) => {
      const directory = await mkdtemp(join(tmpdir(), 'iceberg-list-snapshot-'));
      t.after(() => rm(directory, { recursive: true, force: true }));
      const schema = {
        type: 'struct', 'schema-id': 0,
        fields: [{ id: 1, name: 'id', type: 'int', required: true }],
      };
      const initial = await LocalTable.create(directory, schema, {
        formatVersion,
      });
      const first = await initial.append([{ id: 1 }], { format: 'avro' });
      const second = await first.append([{ id: 2 }], { format: 'avro' });
      const firstPath = selectSnapshot(first.metadata)['manifest-list'];
      const secondPath = selectSnapshot(second.metadata)['manifest-list'];
      const list = decodeInternalAvro(await localFileIO.read(secondPath));
      const records = [...list.records];

      await writeFile(new URL(secondPath), encodeAvro(list.schema, records));
      const compatible = await LocalTable.open(directory);
      const rows = await Array.fromAsync(compatible.scan());
      assert.deepEqual(rows.map(({ id }) => id).sort(), [1, 2]);

      const damagedLists = [await localFileIO.read(firstPath)];
      if (formatVersion === 2) {
        damagedLists.push(encodeAvro(list.schema, records, {
          'snapshot-id': String(selectSnapshot(second.metadata)['snapshot-id']),
          'sequence-number': '1',
        }));
      }
      for (const bytes of damagedLists) {
        await writeFile(new URL(secondPath), bytes);
        const damaged = await LocalTable.open(directory);
        const error = {
          icebergCode: 'CORRUPT_DATA',
          message: /Manifest list header does not match snapshot/,
        };
        await assert.rejects(Array.fromAsync(damaged.scan()), error);
        await assert.rejects(damaged.countRows(), error);
        await assert.rejects(
          damaged.append([{ id: 3 }], { format: 'avro' }), error,
        );
        const reopened = await LocalTable.open(directory);
        assert.equal(
          selectSnapshot(reopened.metadata)['snapshot-id'],
          selectSnapshot(second.metadata)['snapshot-id'],
        );
      }
    },
  );
}

test('fails scans and counts when a v2 manifest list loses delete sequences',
  async (t) => {
    const directory = await mkdtemp(join(tmpdir(), 'iceberg-delete-sequence-'));
    t.after(() => rm(directory, { recursive: true, force: true }));
    const schema = {
      type: 'struct', 'schema-id': 0,
      fields: [{ id: 1, name: 'id', type: 'int', required: true }],
    };
    const initial = await LocalTable.create(directory, schema, {
      formatVersion: 2,
    });
    const written = await initial.append([{ id: 1 }], { format: 'avro' });
    const table = await written.deleteEqual(['id'], [{ id: 1 }], {
      format: 'avro',
    });
    assert.deepEqual(await Array.fromAsync(table.scan()), []);
    assert.equal(await table.countRows(), 0n);

    const snapshot = selectSnapshot(table.metadata);
    const path = snapshot['manifest-list'];
    const list = await localFileIO.read(path);
    const damaged = rewriteAvro(list, (physical) => {
      physical.fields = physical.fields.filter(({ name }) =>
        name !== 'sequence_number' && name !== 'min_sequence_number');
    });
    const legacy = encodeManifestList(1, snapshot['snapshot-id'],
      snapshot['parent-snapshot-id'], 0n, readManifestList(list).filter(
        ({ content }) => content === ManifestContent.Data,
      ));
    for (const [bytes, message] of [
      [damaged, /Missing manifest list field sequence_number/],
      [legacy, /references a v1 manifest list/],
    ]) {
      await writeFile(new URL(path), bytes);
      const opened = await LocalTable.open(directory);
      const error = { icebergCode: 'CORRUPT_DATA', message };
      await assert.rejects(opened.countRows(), error);
      await assert.rejects(Array.fromAsync(opened.scan()), error);
    }
  });

test('validates the schema version when encoding manifests', () => {
  const schema = {
    type: 'struct', 'schema-id': 0,
    fields: [{ id: 1, name: 'ts', type: 'timestamp_ns', required: false }],
  };
  const options = {
    schema, spec: { 'spec-id': 0, fields: [] }, content: ManifestContent.Data,
  };
  for (const version of [1, 2]) {
    assert.throws(() => encodeManifest({ ...options, version }, []), {
      icebergCode: 'UNSUPPORTED_FEATURE',
      message: /Field ts requires format version 3/,
    });
  }
  assert.doesNotThrow(() => encodeManifest({ ...options, version: 3 }, []));
});

test('writes v1 manifests and manifest lists with v1 wire fields', () => {
  const schema = {
    type: 'struct', 'schema-id': 0,
    fields: [{ id: 1, name: 'id', type: 'int', required: true }],
  };
  const spec = { 'spec-id': 0, fields: [] };
  const file = {
    path: 'file:///data/data.avro', format: 'AVRO',
    content: FileContent.Data, partition: {}, recordCount: 1n, fileSize: 42n,
  };
  const manifestBytes = encodeManifest({
    version: 1, schema, spec, content: ManifestContent.Data,
  }, [{
    status: EntryStatus.Added, snapshotId: 1n,
    dataSequenceNumber: null, fileSequenceNumber: null, file,
  }]);
  const manifest = decodeInternalAvro(manifestBytes);
  const [manifestRecord] = manifest.records;
  const manifestHeader = manifest.metadata;
  assert.equal(Object.hasOwn(manifestHeader, 'schema'), true);
  assert.equal(Object.hasOwn(manifestHeader, 'partition-spec'), true);
  assert.equal(Object.hasOwn(manifestHeader, 'content'), false);

  const entryFields = new Map(manifest.schema.fields.map((field) => [
    field.name, field,
  ]));
  assert.equal(entryFields.has('sequence_number'), false);
  assert.equal(entryFields.has('file_sequence_number'), false);
  assert.equal(entryFields.get('snapshot_id').type, 'long');

  const dataFileSchema = entryFields.get('data_file').type;
  const dataFileFields = new Map(dataFileSchema.fields.map((field) => [
    field.name, field,
  ]));
  assert.equal(dataFileFields.get('block_size_in_bytes').type, 'long');
  for (const name of [
    'content', 'equality_ids', 'referenced_data_file', 'first_row_id',
  ]) {
    assert.equal(
      dataFileFields.has(name), false,
      `unexpected v1 field ${name}`,
    );
  }
  assert.equal(
    manifestRecord.data_file.block_size_in_bytes,
    64n * 1024n * 1024n,
  );

  const manifestListBytes = encodeManifestList(1, 1n, undefined, 0n, [{
    path: 'file:///data/manifest.avro',
    length: BigInt(manifestBytes.length),
    partitionSpecId: 0, snapshotId: 1n, content: ManifestContent.Data,
    sequenceNumber: 0n, minSequenceNumber: 0n,
    addedFilesCount: 1, existingFilesCount: 0, deletedFilesCount: 0,
    addedRowsCount: 1n, existingRowsCount: 0n, deletedRowsCount: 0n,
    partitions: null, keyMetadata: null, firstRowId: null,
  }]);
  const manifestList = decodeInternalAvro(manifestListBytes);
  const manifestListHeader = manifestList.metadata;
  assert.equal(Object.hasOwn(manifestListHeader, 'sequence-number'), false);
  const manifestListFields = new Map(manifestList.schema.fields.map((field) => [
    field.name, field,
  ]));
  for (const name of [
    'content', 'sequence_number', 'min_sequence_number', 'first_row_id',
  ]) {
    assert.equal(
      manifestListFields.has(name), false,
      `unexpected v1 manifest-list field ${name}`,
    );
  }
  assert.deepEqual(manifestListFields.get('added_files_count').type,
    ['null', 'int']);
});

test('validates descriptors when encoding and decoding v2 manifests', () => {
  const schema = {
    type: 'struct', 'schema-id': 0,
    fields: [{ id: 1, name: 'id', type: 'int', required: true }],
  };
  const spec = { 'spec-id': 0, fields: [] };
  const options = { version: 2, schema, spec, content: ManifestContent.Data };
  const file = {
    path: 'file:///data/data.parquet', format: 'PARQUET',
    content: FileContent.Data, partition: {}, recordCount: 1n, fileSize: 30n,
    splitOffsets: [10n, 20n],
  };
  const entry = {
    status: EntryStatus.Added, snapshotId: null, dataSequenceNumber: null,
    fileSequenceNumber: null, file,
  };
  assert.throws(() => encodeManifest(options, [{
    ...entry, file: { ...file, path: 'data/relative.parquet' },
  }]), /Expected an absolute Iceberg location/);
  const valid = encodeManifest(options, [entry]);
  const manifest = {
    path: 'file:///data/manifest.avro', length: BigInt(valid.length),
    partitionSpecId: 0, snapshotId: 1n, content: ManifestContent.Data,
    sequenceNumber: 1n, firstRowId: null,
  };
  const [decoded] = readManifest(valid, manifest, spec);
  assert.deepEqual(decoded.file.splitOffsets, file.splitOffsets);
  const renamed = rewriteAvro(valid, (schema) => {
    const dataFile = schema.fields.find((field) => field['field-id'] === 2);
    const path = dataFile.type.fields.find(
      (field) => field['field-id'] === 100,
    );
    path.name = 'renamed_path';
    dataFile.type.fields.push({
      name: 'file_path', 'field-id': 999, type: 'string',
    });
  }, (row) => {
    row.data_file.renamed_path = row.data_file.file_path;
    row.data_file.file_path = 'file:///data/wrong.parquet';
  });
  assert.deepEqual([...readManifest(renamed, manifest, spec)], [decoded]);
  const secondPath = 'file:///data/second.parquet';
  const multiple = encodeManifest(options, [
    entry, { ...entry, file: { ...file, path: secondPath } },
  ]);
  const descriptor = { ...manifest, length: BigInt(multiple.length) };
  const left = readManifest(multiple, descriptor, spec);
  const right = readManifest(multiple, descriptor, spec);
  const first = left.next().value;
  assert.equal(right.next().value.file.path, file.path);
  assert.equal(right.next().value.file.path, secondPath);
  assert.equal(left.next().value.file.path, secondPath);
  assert.deepEqual(first, decoded);
  assert.throws(() => encodeManifest(options, [{ ...entry, status: 3 }]), {
    icebergCode: 'INVALID_ARGUMENT',
  });
  assert.throws(() => encodeManifest(options, [{
    ...entry, dataSequenceNumber: 2n, fileSequenceNumber: 1n,
  }]), { icebergCode: 'INVALID_ARGUMENT' });
  for (const [data, fileSequence] of [[2n, null], [null, 2n], [1n, 0n]]) {
    const invalid = rewriteAvro(valid, () => {}, (row) => {
      row.sequence_number = data;
      row.file_sequence_number = fileSequence;
    });
    assert.throws(() => [...readManifest(invalid, manifest, spec)], {
      icebergCode: 'CORRUPT_DATA',
    });
  }
  for (const [property, field, value] of [
    ['splitOffsets', 'split_offsets', [20n, 10n]],
    ['splitOffsets', 'split_offsets', [-1n]],
    ['equalityIds', 'equality_ids', [1]],
    ['recordCount', 'record_count', -1n],
    ['fileSize', 'file_size_in_bytes', -1n],
  ]) {
    assert.throws(() => encodeManifest(options, [
      { ...entry, file: { ...file, [property]: value } },
    ]), { icebergCode: 'INVALID_ARGUMENT' });
    const invalid = rewriteAvro(valid, () => {}, (row) => {
      row.data_file[field] = value;
    });
    assert.throws(() => [...readManifest(invalid, manifest, spec)], {
      icebergCode: 'CORRUPT_DATA',
    });
  }
});

test('ignores table sort order IDs for v2 position deletes only', () => {
  const schema = {
    type: 'struct', 'schema-id': 0,
    fields: [{ id: 1, name: 'id', type: 'int', required: true }],
  };
  const spec = { 'spec-id': 0, fields: [] };
  for (const [content, manifestContent, expected] of [
    [FileContent.Data, ManifestContent.Data, 7],
    [FileContent.EqualityDeletes, ManifestContent.Deletes, 7],
    [FileContent.PositionDeletes, ManifestContent.Deletes, null],
  ]) {
    const options = { version: 2, schema, spec, content: manifestContent };
    const bytes = encodeManifest(options, [{
      status: EntryStatus.Added, snapshotId: null, dataSequenceNumber: null,
      fileSequenceNumber: null,
      file: {
        path: 'file:///data/file.parquet', format: 'PARQUET', content,
        partition: {}, recordCount: 1n, fileSize: 30n, sortOrderId: 7,
        ...(content === FileContent.EqualityDeletes && { equalityIds: [1] }),
      },
    }]);
    const [record] = decodeInternalAvro(bytes).records;
    assert.equal(record.data_file.sort_order_id, expected);

    const legacy = rewriteAvro(bytes, () => {}, (row) => {
      row.data_file.sort_order_id = 7;
    });
    const [entry] = readManifest(legacy, {
      path: 'file:///data/manifest.avro', length: BigInt(legacy.length),
      partitionSpecId: 0, snapshotId: 1n, content: manifestContent,
      sequenceNumber: 1n, firstRowId: null,
    }, spec);
    assert.equal(entry.file.sortOrderId, expected);
    const [rewritten] = decodeInternalAvro(
      encodeManifest(options, [entry]),
    ).records;
    assert.equal(rewritten.data_file.sort_order_id, expected);
  }
});

test(
  'allocates v3 manifest row IDs around preassigned ranges',
  () => {
    const input = [20n, null, 100n, null].map((firstRowId, index) => ({
      path: `file:///data/manifest-${index}.avro`,
      length: 400n,
      partitionSpecId: 0,
      snapshotId: 3n,
      content: 0,
      sequenceNumber: 1n,
      minSequenceNumber: 1n,
      addedFilesCount: 1,
      existingFilesCount: 1,
      deletedFilesCount: 0,
      addedRowsCount: 2n,
      existingRowsCount: 1n,
      deletedRowsCount: 0n,
      partitions: null,
      keyMetadata: null,
      firstRowId,
    }));
    const output = readManifestList(
      encodeManifestList(3, 3n, undefined, 1n, input, 100n),
    );
    assert.deepEqual(output.map(({ firstRowId }) => firstRowId), [
      20n, 103n, 100n, 106n,
    ]);
    assert.equal(input[1].firstRowId, null);
  },
);

test(
  'scans manifests with equivalent Avro nullable arrays and named item records',
  async (t) => {
    const directory = await mkdtemp(
      join(tmpdir(), 'iceberg-manifest-array-schema-'),
    );
    t.after(() => rm(directory, { recursive: true, force: true }));
    const schema = {
      type: 'struct',
      'schema-id': 0,
      fields: [{ id: 1, name: 'category', type: 'int', required: true }],
    };
    const partitionSpec = {
      'spec-id': 0,
      fields: [
        {
          'source-id': 1,
          'field-id': 1000,
          name: 'category',
          transform: 'identity',
        },
      ],
    };
    const initial = await LocalTable.create(directory, schema, {
      formatVersion: 2,
      partitionSpec,
    });
    const table = await initial.append([{ category: 3 }, { category: 3 }], {
      format: 'avro',
    });
    const listPath = selectSnapshot(table.metadata)['manifest-list'];
    const list = await localFileIO.read(listPath);
    const [manifest] = readManifestList(list);
    const entries = await localFileIO.read(manifest.path);
    const expectedStatistics = await table.computePartitionStatistics();

    for (const variant of ['object null', 'named reference']) {
      await t.test(variant, async () => {
        const modifiedEntries = rewriteAvro(entries, (physical) => {
          const file = physical.fields.find(
            (field) => field['field-id'] === 2,
          ).type;
          changeArraySchema(file, 109, variant);
          changeArraySchema(file, 125, variant);
        });
        const modifiedList = rewriteAvro(
          list,
          (physical) => changeArraySchema(physical, 507, variant),
          (row) => {
            row.manifest_length = BigInt(modifiedEntries.length);
          },
        );
        const opened = await IcebergTable.fromMetadata(table.metadataLocation, {
          async read(path) {
            if (path === listPath) {
              return modifiedList;
            }
            if (path === manifest.path) {
              return modifiedEntries;
            }
            return localFileIO.read(path);
          },
        });
        const where = { op: 'eq', column: 'category', value: 3 };
        const [task] = await opened.planFiles({ where });
        assert.equal(task.file.valueCounts.get(1), 2n);
        assert.equal(
          Buffer.from(task.file.lowerBounds.get(1)).readInt32LE(),
          3,
        );
        assert.deepEqual(await Array.fromAsync(opened.scan({ where })), [
          { category: 3 },
          { category: 3 },
        ]);
        assert.deepEqual(
          await opened.computePartitionStatistics(),
          expectedStatistics,
        );
      });
    }
  },
);
