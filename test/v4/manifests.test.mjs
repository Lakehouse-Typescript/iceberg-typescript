import assert from 'node:assert/strict';
import { writeFile } from 'node:fs/promises';
import { test } from 'node:test';
import { encodeParquetMetadata } from '../../dist/parquet/write/index.js';
import { v4StatsFieldSupported } from '../../dist/manifests/v4/stats-schema.js';
import { v4DataEntry } from '../../dist/manifests/v4/data-files.js';
import { encodeMumblingBitmap } from '../../dist/deletes/mumbling-bitmap.js';
import { decodeV4Manifest, encodeV4Manifest }
  from '../../dist/manifests/v4/codec.js';
import { parquetMetadata } from '../parquet/parquet-fixtures.mjs';
import { create, current, ids, root, values } from './snapshot-fixture.mjs';

const struct = (fields) => ({ type: 'struct', fields });
const field = (id, name, type, required = false) => ({
  id,
  name,
  type,
  required,
});
const tags = (schemaId) => [
  { key: 'schema-id', value: String(schemaId) },
  { key: 'format-version', value: '4' },
];
const tracking = {
  status: 1,
  snapshotId: 700000000000000004n,
  dataSequenceNumber: 12n,
  fileSequenceNumber: 12n,
  firstRowId: 7n,
};
const file = {
  contentType: 0,
  tracking,
  location: 'data/events.parquet',
  fileFormat: 'PARQUET',
  recordCount: 3n,
  fileSize: 1024n,
};
const manifestInfo = {
  formatVersion: 4,
  addedFilesCount: 1,
  existingFilesCount: 2,
  modifiedFilesCount: 3,
  deletedFilesCount: 4,
  replacedFilesCount: 5,
  addedRowsCount: 10n,
  existingRowsCount: 20n,
  modifiedRowsCount: 30n,
  deletedRowsCount: 40n,
  replacedRowsCount: 50n,
  minSequenceNumber: 8n,
};

test('omits v4 stats whose field IDs collide with partition fields', async () => {
  const bytes = encodeV4Manifest([{
    ...file,
    specId: 1,
    partition: new Map([[10200, 2], [10411, 3]]),
    contentStats: new Map([
      [1, { lowerBound: 2 }],
      [2, { lowerBound: { x: 1, y: 2 } }],
      [3, { lowerBound: 4 }],
    ]),
  }], {
    schemaId: 0,
    partitionFields: [
      field(10200, 'bucket', 'int'),
      field(10411, 'day', 'int'),
    ],
    contentStatsFields: [
      field(1, 'id', 'int'),
      field(2, 'geo', 'geometry'),
      field(3, 'amount', 'int'),
    ],
  });
  const ids = parquetMetadata(bytes).schema.flatMap(({ field_id: id }) =>
    id === undefined ? [] : [id],
  );
  assert.equal(new Set(ids).size, ids.length);
  const { files: [tracked] } = await decodeV4Manifest(bytes);
  assert.deepEqual(tracked.partition, new Map([[10200, 2], [10411, 3]]));
  assert.deepEqual([...tracked.contentStats.keys()], [3]);
});

test(
  'writes and reads v4 tracked files by field ID with mixed partitions and typed stats',
  async () => {
    const partitionFields = [
      field(1000, 'region', 'string'),
      field(1001, 'hour', 'long'),
    ];
    const deletionVector = {
      location: 'data/deletes.puffin',
      offset: 4n,
      sizeInBytes: 32n,
      cardinality: 1n,
      keyMetadata: Uint8Array.of(1, 0),
    };
    const columnFile = {
      location: 'data/updates.parquet',
      fileFormat: 'PARQUET',
      fileSize: 420n,
      fieldIds: [7, 8],
    };
    const contentStatsFields = [
      field(7, 'event.time', 'timestamp', true),
      field(8, 'score', 'double'),
      field(9, 'location', 'geometry'),
    ];
    const contentStats = new Map([
      [7, { lowerBound: -29n, upperBound: 43n, valueCount: 3n }],
      [
        8,
        {
          lowerBound: -0,
          upperBound: 0,
          valueCount: 3n,
          nullCount: 0n,
          nanCount: 1n,
        },
      ],
      [
        9,
        {
          lowerBound: { x: -23, y: -16 },
          upperBound: { x: 23, y: 16, m: 0 },
          valueCount: 3n,
          totalBytes: 42n,
        },
      ],
    ]);
    const bytes = encodeV4Manifest(
      [
        {
          ...file,
          specId: 2,
          partition: new Map([[1000, 'west']]),
          deletionVector,
          columnFiles: [columnFile],
          contentStats,
          tightStats: true,
        },
        {
          ...file,
          location: 'data/new.parquet',
          specId: 3,
          partition: new Map([[1001, 8939972782n]]),
        },
        {
          ...file,
          contentType: 3,
          location: 'metadata/leaf.parquet',
          recordCount: 15n,
          manifestInfo: { ...manifestInfo, dv: encodeMumblingBitmap([1n, 2n]) },
          tracking: {
            ...tracking,
            status: 4,
            modifiedSnapshotId: 789n,
            deletedPositions: encodeMumblingBitmap([1n]),
            replacedPositions: encodeMumblingBitmap([2n]),
          },
        },
        {
          ...file,
          contentType: 4,
          location: 'metadata/retained-delete.avro',
          fileFormat: 'AVRO',
          recordCount: 15n,
          manifestInfo: {
            ...manifestInfo,
            formatVersion: 0,
            dv: encodeMumblingBitmap([0n, 1n]),
          },
        },
      ],
      { schemaId: 4, partitionFields, contentStatsFields },
    );
    const metadata = parquetMetadata(bytes);
    assert.deepEqual(metadata.key_value_metadata, tags(4));
    for (const id of [
      0,
      5,
      146,
      147,
      148,
      150,
      151,
      158,
      521,
      522,
      10_000 + 7 * 200 + 1,
    ]) {
      assert.ok(
        metadata.schema.some((element) => element.field_id === id),
        `Missing physical field ID ${id}`,
      );
    }
    const result = await decodeV4Manifest(bytes);
    assert.equal(result.schemaId, 4);
    assert.deepEqual(result.partitionFields, partitionFields);
    const [west, hourly, leaf, retained] = result.files;
    assert.deepEqual(
      west.partition,
      new Map([
        [1000, 'west'],
        [1001, null],
      ]),
    );
    assert.deepEqual(
      hourly.partition,
      new Map([
        [1000, null],
        [1001, 8939972782n],
      ]),
    );
    assert.equal(hourly.specId, 3);
    assert.deepEqual(west.splitOffsets, undefined);
    assert.deepEqual(west.deletionVector, deletionVector);
    assert.deepEqual(west.columnFiles[0].fieldIds, columnFile.fieldIds);
    assert.equal(west.columnFiles[0].location, columnFile.location);
    assert.equal(west.tightStats, true);
    const clock = west.contentStats.get(7);
    assert.equal(clock.boundType, 'timestamp');
    assert.equal(clock.lowerBound, -29n);
    assert.equal(clock.upperBound, 43n);
    const score = west.contentStats.get(8);
    assert.ok(Object.is(score.lowerBound, -0));
    assert.ok(Object.is(score.upperBound, 0));
    assert.equal(score.nanCount, 1n);
    const geo = west.contentStats.get(9);
    assert.deepEqual(geo.lowerBound, { x: -23, y: -16, z: null, m: null });
    assert.deepEqual(geo.upperBound, { x: 23, y: 16, z: null, m: 0 });
    assert.equal(geo.totalBytes, 42n);
    assert.equal(leaf.manifestInfo.modifiedFilesCount, 3);
    assert.equal(leaf.manifestInfo.replacedRowsCount, 50n);
    assert.equal(leaf.tracking.status, 4);
    assert.equal(leaf.tracking.modifiedSnapshotId, 789n);
    assert.deepEqual(leaf.tracking.deletedPositions,
      Uint8Array.from(encodeMumblingBitmap([1n])));
    assert.deepEqual(leaf.tracking.replacedPositions,
      Uint8Array.from(encodeMumblingBitmap([2n])));
    assert.equal(retained.contentType, 4);
    assert.equal(retained.manifestInfo.formatVersion, 0);
    assert.deepEqual(retained.manifestInfo.dv,
      Uint8Array.from(encodeMumblingBitmap([0n, 1n])));
  },
);

test(
  'reads independent v4 Parquet tracked records with informational names and omitted optional fields',
  async () => {
    const schema = {
      ...struct([
        field(134, 'original_content', 'int', true),
        field(
          147,
          'original_tracking',
          struct([
            field(0, 'original_status', 'int', true),
            field(1, 'old_snapshot', 'long'),
            field(142, 'old_row_id', 'long'),
          ]),
          true,
        ),
        field(100, 'original_location', 'string', true),
        field(101, 'original_format', 'string', true),
        field(104, 'original_size', 'long', true),
        field(103, 'original_count', 'long', true),
        field(141, 'partition_spec', 'int'),
        field(
          102,
          'old_partition',
          struct([field(1000, 'customer.city', 'string')]),
        ),
        field(
          146,
          'old_stats',
          struct([
            field(
              10600,
              'entirely_informational',
              struct([
                field(10601, 'original_minimum', 'int'),
                field(10603, 'original_values', 'long'),
              ]),
            ),
          ]),
        ),
      ]),
      'schema-id': 0,
    };
    const row = {
      original_content: 0,
      original_tracking: {
        original_status: 1,
        old_snapshot: 75n,
        old_row_id: 0n,
      },
      original_location: 'data/original.avro',
      original_format: 'avro',
      original_size: 30n,
      original_count: 1n,
      partition_spec: 1,
      old_partition: { 'customer.city': 'Köln' },
      old_stats: {
        entirely_informational: { original_minimum: -4, original_values: 1n },
      },
    };
    const bytes = encodeParquetMetadata(schema, [row], tags(2));
    const {
      schemaId,
      partitionFields,
      files: [entry],
    } = await decodeV4Manifest(bytes);
    assert.equal(schemaId, 2);
    assert.deepEqual(partitionFields, [field(1000, 'customer.city', 'string')]);
    assert.equal(entry.location, 'data/original.avro');
    assert.equal(entry.tracking.snapshotId, 75n);
    assert.equal(entry.tracking.firstRowId, 0n);
    assert.equal(entry.tracking.dataSequenceNumber, undefined);
    assert.deepEqual(entry.partition, new Map([[1000, 'Köln']]));
    assert.equal(entry.contentStats.get(3).lowerBound, -4);
    assert.equal(entry.contentStats.get(3).valueCount, 1n);
    assert.equal(entry.contentStats.get(3).upperBound, undefined);
  },
);

test('checks v4 manifest headers and record relationships', async () => {
  const empty = await decodeV4Manifest(encodeV4Manifest([], { schemaId: 0 }));
  assert.deepEqual(empty, { schemaId: 0, files: [], partitionFields: [] });
  const unrelated = {
    type: 'struct',
    'schema-id': 0,
    fields: [field(1, 'id', 'int', true)],
  };
  await assert.rejects(
    decodeV4Manifest(encodeParquetMetadata(unrelated, [{ id: 7 }], [])),
    /format-version 4/,
  );
  await assert.rejects(
    decodeV4Manifest(
      encodeParquetMetadata(unrelated, [{ id: 7 }], tags(1).slice(1)),
    ),
    /schema-id/,
  );
  assert.throws(
    () => encodeV4Manifest([{ ...file, contentType: 3 }], { schemaId: 0 }),
    /Manifest info/,
  );
  assert.throws(
    () =>
      encodeV4Manifest([{ ...file, contentType: 3, manifestInfo }], {
        schemaId: 0,
      }),
    /counts must sum/,
  );
  assert.throws(
    () =>
      encodeV4Manifest([{ ...file, contentType: 4, manifestInfo }], {
        schemaId: 0,
      }),
    /Parquet data manifest/,
  );
  assert.throws(
    () =>
      encodeV4Manifest([{ ...file, partition: new Map([[1000, 'west']]) }], {
        schemaId: 0,
      }),
    /partition schema/,
  );
});

test('rejects column files on inherited manifests, including empty lists', () => {
  const legacyDeleteManifest = {
    ...file,
    contentType: 4,
    fileFormat: 'AVRO',
    columnFiles: [],
    manifestInfo: {
      ...manifestInfo,
      formatVersion: 0,
      modifiedFilesCount: 0,
      deletedFilesCount: 0,
      replacedFilesCount: 0,
      addedRowsCount: 3n,
      existingRowsCount: 0n,
      modifiedRowsCount: 0n,
      deletedRowsCount: 0n,
      replacedRowsCount: 0n,
    },
  };
  assert.throws(
    () => encodeV4Manifest([legacyDeleteManifest], { schemaId: 0 }),
    /Column files require a data file or v4 leaf manifest/,
  );
});

test('requires a modification snapshot ID when writing a MODIFIED entry', () => {
  assert.throws(() => encodeV4Manifest([{
    ...file,
    tracking: { ...tracking, status: 4 },
  }], { schemaId: 0 }), /MODIFIED v4 entries require modified_snapshot_id/);
});

test('rejects conflicting v4 manifest position bitmaps', () => {
  const bitmap = encodeMumblingBitmap([1n]);
  const leaf = {
    ...file,
    contentType: 3,
    recordCount: 15n,
    manifestInfo: { ...manifestInfo, dv: bitmap },
    tracking: {
      ...tracking,
      status: 4,
      modifiedSnapshotId: 789n,
      deletedPositions: bitmap,
    },
  };
  const withReplacement = (replacedPositions) => encodeV4Manifest([{
    ...leaf,
    tracking: { ...leaf.tracking, replacedPositions },
  }], { schemaId: 0 });
  assert.throws(() => withReplacement(bitmap), /Invalid deleted manifest/);
  assert.throws(() => withReplacement(encodeMumblingBitmap([2n])),
    /Invalid replaced manifest/);
  assert.throws(() => encodeV4Manifest([{
    ...leaf,
    manifestInfo: { ...manifestInfo, dv: encodeMumblingBitmap([15n]) },
  }], { schemaId: 0 }), /exceeds record count/);
});

test('rejects invalid split offsets before writing a v4 manifest', () => {
  for (const splitOffsets of [[12n, 4n], [-1n]]) {
    assert.throws(
      () => encodeV4Manifest([{ ...file, splitOffsets }], { schemaId: 0 }),
      { icebergCode: 'INVALID_ARGUMENT', message: /v4 split offsets/ },
    );
  }
});

test(
  'validates root tracking even when the leaf will not be read',
  async (t) => {
    const table = await (await create(t, 4)).append(values([1, 2]));
    const manifest = await root(table);
    const [leaf] = manifest.files;
    const path = new URL(current(table)['root-manifest']);
    await writeFile(path, encodeV4Manifest([{
      ...leaf,
      tracking: { ...leaf.tracking, snapshotId: undefined },
      manifestInfo: {
        ...leaf.manifestInfo,
        addedFilesCount: 0,
        deletedFilesCount: Number(leaf.recordCount),
      },
    }], manifest));
    await assert.rejects(table.planFiles(), {
      icebergCode: 'CORRUPT_DATA',
      message: /Incomplete manifest entry/,
    });
  },
);

test('checks the opened leaf count against its root entry', async (t) => {
  const table = await (await create(t, 4)).append(values([1, 2]));
  const manifest = await root(table);
  const [leaf] = manifest.files;
  const path = new URL(current(table)['root-manifest']);
  await writeFile(path, encodeV4Manifest([{
    ...leaf,
    recordCount: leaf.recordCount + 1n,
    manifestInfo: {
      ...leaf.manifestInfo,
      addedFilesCount: leaf.manifestInfo.addedFilesCount + 1,
    },
  }], manifest));
  await assert.rejects(table.planFiles(), {
    icebergCode: 'CORRUPT_DATA',
    message: /Leaf manifest entry count does not match record_count/,
  });
});

test('rejects inconsistent v4 leaf counts and bitmaps before pruning', async (t) => {
  const table = await (await create(t, 4)).append(values([1, 2]));
  assert.deepEqual(await ids(table), [1, 2]);
  const { files: [leaf] } = await root(table);
  const counts = [
    [504, 'added_files_count'], [505, 'existing_files_count'],
    [525, 'modified_files_count'], [506, 'deleted_files_count'],
    [523, 'replaced_files_count'],
  ];
  const rows = [
    [512, 'added_rows_count'], [513, 'existing_rows_count'],
    [526, 'modified_rows_count'], [514, 'deleted_rows_count'],
    [524, 'replaced_rows_count'], [516, 'min_sequence_number'],
  ];
  const schema = {
    ...struct([
      field(134, 'content_type', 'int', true),
      field(147, 'tracking', struct([
        field(0, 'status', 'int', true),
        field(1, 'snapshot_id', 'long'),
        field(3, 'sequence_number', 'long'),
        field(4, 'file_sequence_number', 'long'),
        field(5, 'modified_snapshot_id', 'long'),
        field(6, 'deleted_positions', 'binary'),
        field(7, 'replaced_positions', 'binary'),
        field(142, 'first_row_id', 'long'),
      ]), true),
      field(100, 'location', 'string', true),
      field(101, 'file_format', 'string', true),
      field(104, 'file_size_in_bytes', 'long', true),
      field(103, 'record_count', 'long', true),
      field(150, 'manifest_info', struct([
        field(521, 'format_version', 'int', true),
        field(522, 'dv', 'binary'),
        ...counts.map(([id, name]) => field(id, name, 'int', true)),
        ...rows.map(([id, name]) => field(id, name, 'long', true)),
      ])),
    ]),
    'schema-id': 0,
  };
  const entry = {
    content_type: leaf.contentType,
    tracking: {
      status: leaf.tracking.status,
      snapshot_id: leaf.tracking.snapshotId,
      sequence_number: leaf.tracking.dataSequenceNumber,
      file_sequence_number: leaf.tracking.fileSequenceNumber,
      first_row_id: leaf.tracking.firstRowId,
    },
    location: leaf.location,
    file_format: 'parquet',
    file_size_in_bytes: leaf.fileSize,
    record_count: leaf.recordCount,
    manifest_info: {
      format_version: 4,
      ...Object.fromEntries(counts.map(([, name]) => [name, 0])),
      ...Object.fromEntries(rows.map(([, name]) => [name, 0n])),
    },
  };
  await writeFile(
    new URL(current(table)['root-manifest']),
    encodeParquetMetadata(schema, [entry], tags(0)),
  );
  await assert.rejects(
    table.planFiles(),
    /Manifest status counts must sum to record_count/,
  );
  const bitmap = encodeMumblingBitmap([0n]);
  entry.tracking.status = 4;
  entry.manifest_info.deleted_files_count = Number(leaf.recordCount);
  entry.manifest_info.dv = bitmap;
  const decode = () => decodeV4Manifest(
    encodeParquetMetadata(schema, [entry], tags(0)),
  );
  await assert.rejects(
    decode(), /MODIFIED v4 entries require modified_snapshot_id/,
  );
  entry.tracking.status = 0;
  await decode();

  entry.tracking.status = 4;
  entry.tracking.modified_snapshot_id = current(table)['snapshot-id'];
  entry.tracking.deleted_positions = bitmap;
  entry.tracking.replaced_positions = bitmap;
  await writeFile(
    new URL(current(table)['root-manifest']),
    encodeParquetMetadata(schema, [entry], tags(0)),
  );
  await assert.rejects(table.planFiles(), /Invalid deleted manifest position/);
});

test(
  'uses reserved metric ranges and records FILE bounds only for scalar sub-fields',
  async () => {
    const sequenceId = 2147483539;
    const rowId = 2147483540;
    const maxRegularId = 999949;
    const contentStatsFields = [
      field(9, 'document', 'file'),
      field(10, 'document.uri', 'string'),
      field(13, 'document.content_type', 'string'),
      field(15, 'document.inline', 'binary'),
      field(sequenceId, '_last_updated_sequence_number', 'long', true),
      field(rowId, '_row_id', 'long', true),
      field(maxRegularId, 'last_regular', 'int', true),
    ];
    const contentStats = new Map([
      [9, { valueCount: 3n, nullCount: 1n }],
      [
        10,
        {
          lowerBound: 'relative/document.pdf',
          upperBound: 'relative/document.pdf',
          valueCount: 3n,
          nullCount: 2n,
        },
      ],
      [
        13,
        {
          lowerBound: 'application/pdf',
          upperBound: 'application/pdf',
          valueCount: 3n,
          nullCount: 1n,
        },
      ],
      [
        15,
        {
          lowerBound: Uint8Array.of(0),
          upperBound: Uint8Array.of(255),
          valueCount: 3n,
          nullCount: 2n,
        },
      ],
      [sequenceId, { lowerBound: 12n, upperBound: 12n, valueCount: 3n }],
      [rowId, { lowerBound: 7n, upperBound: 9n, valueCount: 3n }],
      [maxRegularId, { lowerBound: 0, upperBound: 42, valueCount: 3n }],
    ]);
    const bytes = encodeV4Manifest([{ ...file, contentStats }], {
      schemaId: 0,
      contentStatsFields,
    });
    const ids = new Set(
      parquetMetadata(bytes).schema.map((element) => element.field_id),
    );
    for (const id of [
      9000, 9001, 9200, 9201, 11800, 11803, 12001, 12601, 13001, 199999800,
      199999801,
    ]) {
      assert.ok(ids.has(id));
    }
    assert.equal(ids.has(11801), false);
    assert.equal(ids.has(11802), false);
    const {
      files: [entry],
    } = await decodeV4Manifest(bytes);
    assert.equal(entry.contentStats.get(9).boundType, undefined);
    assert.equal(entry.contentStats.get(9).nullCount, 1n);
    for (const id of [10, 13, 15, sequenceId, rowId, maxRegularId]) {
      const { lowerBound, upperBound } = entry.contentStats.get(id);
      assert.deepEqual(
        { lowerBound, upperBound },
        {
          lowerBound: contentStats.get(id).lowerBound,
          upperBound: contentStats.get(id).upperBound,
        },
      );
      assert.ok(v4StatsFieldSupported(id));
    }
    assert.equal(v4StatsFieldSupported(maxRegularId + 1), false);
    assert.equal(v4StatsFieldSupported(0), false);
    assert.equal(v4StatsFieldSupported(2147483647), false);
  },
);

test('inherits both sequences from the leaf manifest sequence', () => {
  const spec = { 'spec-id': 0, fields: [] };
  const entry = v4DataEntry(
    { location: 'file:///table' },
    { ...file, tracking: { status: 1 } },
    spec,
    { tracking: { ...tracking, fileSequenceNumber: 99n } },
    7n,
    0,
  );
  assert.equal(entry.dataSequenceNumber, tracking.dataSequenceNumber);
  assert.equal(entry.fileSequenceNumber, tracking.dataSequenceNumber);
});

test('only a column-file modification can inherit its data sequence', () => {
  const spec = { 'spec-id': 0, fields: [] };
  const table = { location: 'file:///table' };
  const parent = { tracking };
  const modified = {
    ...file,
    tracking: {
      ...tracking,
      status: 4,
      modifiedSnapshotId: tracking.snapshotId,
      dataSequenceNumber: undefined,
    },
  };
  const read = (entry) => v4DataEntry(table, entry, spec, parent, 7n, 0);
  assert.throws(() => read(modified), /Missing inherited tracking metadata/);
  assert.equal(read({
    ...modified,
    columnFiles: [{
      location: 'overlay.parquet',
      fieldIds: [1],
      fileFormat: 'PARQUET',
      fileSize: 100n,
    }],
  }).dataSequenceNumber, tracking.dataSequenceNumber);
});
