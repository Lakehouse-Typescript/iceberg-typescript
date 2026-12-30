import assert from 'node:assert/strict';
import { test } from 'node:test';
import {
  encodeManifest,
  encodeManifestList,
  EntryStatus,
  FileContent,
  ManifestContent,
} from '../../../dist/entrypoints/manifests.js';
import { buildInitialMetadata } from '../../../dist/metadata/index.js';
import { encodeOrc } from '../../../dist/orc/write/index.js';
import { aggregateRows } from '../../../dist/scan/aggregates.js';

const schema = {
  type: 'struct',
  'schema-id': 0,
  fields: [{ id: 1, name: 'id', type: 'long', required: true }],
};
const unpartitioned = { 'spec-id': 0, fields: [] };
const identityPartition = {
  'spec-id': 0,
  fields: [{
    'field-id': 1000,
    'source-id': 1,
    name: 'id',
    transform: 'identity',
  }],
};

function bytes(type, value) {
  if (type === 'int' || type === 'float') {
    const result = Buffer.alloc(4);
    if (type === 'int') {
      result.writeInt32LE(value);
    } else {
      result.writeFloatLE(value);
    }
    return result;
  }
  if (type === 'double') {
    const result = Buffer.alloc(8);
    result.writeDoubleLE(value);
    return result;
  }
  if (type === 'long') {
    const result = Buffer.alloc(8);
    result.writeBigInt64LE(BigInt(value));
    return result;
  }
  return Buffer.from(value);
}

function dataFile({
  type = 'long',
  id = 1,
  path = 'file:///warehouse/data.parquet',
  format = 'PARQUET',
  recordCount = 1n,
  fileSize = 10n,
  valueCounts = new Map([[id, recordCount]]),
  nullCounts = new Map([[id, 0n]]),
  nanCounts,
  lower = 1,
  upper = lower,
  lowerBounds = new Map([[id, bytes(type, lower)]]),
  upperBounds = new Map([[id, bytes(type, upper)]]),
  partition = {},
} = {}) {
  return {
    path,
    format,
    content: FileContent.Data,
    partition,
    fileSize,
    recordCount,
    valueCounts,
    nullCounts,
    ...(nanCounts && { nanCounts }),
    ...(lowerBounds && { lowerBounds }),
    ...(upperBounds && { upperBounds }),
  };
}

function fixture(files, {
  schema: tableSchema = schema,
  spec = unpartitioned,
  version = 2,
  manifestSpecId = spec['spec-id'],
  manifestContent = ManifestContent.Data,
} = {}) {
  const { metadata } = buildInitialMetadata(
    'file:///warehouse/table', tableSchema, {
      formatVersion: version,
      now: 1,
      partitionSpec: spec,
    },
  );
  const manifestPath = 'file:///warehouse/manifest.avro';
  const listPath = 'file:///warehouse/manifest-list.avro';
  const entries = files.map((file) => ({
    status: EntryStatus.Added,
    snapshotId: 1n,
    dataSequenceNumber: null,
    fileSequenceNumber: null,
    file,
  }));
  const manifest = encodeManifest({
    version,
    schema: tableSchema,
    spec,
    content: manifestContent,
  }, entries);
  const rows = files.reduce((count, file) => count + file.recordCount, 0n);
  const sequenceNumber = version >= 2 ? 1n : 0n;
  const descriptor = {
    path: manifestPath,
    length: BigInt(manifest.length),
    partitionSpecId: manifestSpecId,
    content: manifestContent,
    sequenceNumber,
    minSequenceNumber: sequenceNumber,
    snapshotId: 1n,
    addedFilesCount: files.length,
    existingFilesCount: 0,
    deletedFilesCount: 0,
    addedRowsCount: rows,
    existingRowsCount: 0n,
    deletedRowsCount: 0n,
  };
  const manifestList = encodeManifestList(
    version, 1n, undefined, sequenceNumber, [descriptor],
  );
  metadata['current-snapshot-id'] = 1n;
  metadata['last-sequence-number'] = sequenceNumber;
  metadata.snapshots = [{
    'snapshot-id': 1n,
    'timestamp-ms': 1,
    'sequence-number': sequenceNumber,
    'schema-id': tableSchema['schema-id'],
    'manifest-list': listPath,
  }];
  const storage = new Map([
    [manifestPath, manifest],
    [listPath, manifestList],
  ]);
  return {
    metadata,
    io: {
      async read(path) {
        const value = storage.get(path);
        if (!value) {
          throw new Error(`Missing test file ${path}`);
        }
        return value;
      },
    },
  };
}

test('uses exact manifest counts and singleton bounds', async () => {
  const { io, metadata } = fixture([dataFile({ lower: 4, upper: 4 })]);
  assert.deepEqual(await aggregateRows(io, metadata, [
    { op: 'count' },
    { op: 'count', column: 'id' },
    { op: 'count-null', column: 'id' },
    { op: 'min', column: 'id' },
    { op: 'max', column: 'id' },
  ], {
    signal: new AbortController().signal,
    readLimits: {},
  }), [1n, 1n, 0n, 4n, 4n]);
});

test(
  'handles empty files, all-null files, and untrusted statistics',
  async () => {
    const empty = fixture([dataFile({ recordCount: 0n })]);
    assert.deepEqual(await aggregateRows(empty.io, empty.metadata, [
      { op: 'count' },
      { op: 'count', column: 'id' },
      { op: 'count-null', column: 'id' },
      { op: 'min', column: 'id' },
      { op: 'max', column: 'id' },
    ]), [0n, 0n, 0n, null, null]);

    const allNull = fixture([dataFile({
      nullCounts: new Map([[1, 1n]]),
      lowerBounds: undefined,
      upperBounds: undefined,
    })]);
    assert.deepEqual(await aggregateRows(allNull.io, allNull.metadata, [
      { op: 'count', column: 'id' },
      { op: 'count-null', column: 'id' },
      { op: 'min', column: 'id' },
    ]), [0n, 1n, null]);

    const files = [
      dataFile({ nullCounts: null }),
      dataFile({
        lowerBounds: new Map([[1, Buffer.of(1)]]),
        upperBounds: new Map([[1, Buffer.of(2)]]) }),
      dataFile({ lower: 3, upper: 1 }),
    ];
    for (const [index, file] of files.entries()) {
      const candidate = fixture([file]);
      await assert.rejects(
        aggregateRows(candidate.io, candidate.metadata, [
          { op: 'min', column: 'id' },
        ]),
        /Missing test file file:/,
        `statistics case ${index}`,
      );
    }
  },
);

test(
  'prunes partition mismatches and rejects unknown manifest specs',
  async () => {
    const partitionSchema = {
      ...schema,
      fields: [{ ...schema.fields[0], type: 'int' }],
    };
    const mismatch = fixture([
      dataFile({
        type: 'int',
        lower: 1,
        path: 'file:///warehouse/partition-one.parquet',
        partition: { id: 1 },
      }),
      dataFile({
        type: 'int',
        lower: 2,
        path: 'file:///warehouse/partition-two.parquet',
        partition: { id: 2 },
      }),
    ], { schema: partitionSchema, spec: identityPartition });
    assert.deepEqual(await aggregateRows(mismatch.io, mismatch.metadata, [
      { op: 'min', column: 'id' },
    ], { where: { op: 'eq', column: 'id', value: 2 } }), [2]);

    const runtimeMismatch = fixture([
      dataFile({
        type: 'int',
        lower: 1,
        path: 'file:///warehouse/runtime-one.parquet',
        partition: { id: 1 },
      }),
      dataFile({
        type: 'int',
        lower: 2,
        path: 'file:///warehouse/runtime-two.parquet',
        partition: { id: 2 },
      }),
    ], { schema: partitionSchema, spec: identityPartition });
    assert.deepEqual(await aggregateRows(
      runtimeMismatch.io,
      runtimeMismatch.metadata,
      [{ op: 'min', column: 'id' }],
      { where: { op: 'runtime', evaluate: (row) => row.id === 2 } },
    ), [2]);

    const unknown = fixture([dataFile()], { manifestSpecId: 99 });
    await assert.rejects(
      aggregateRows(unknown.io, unknown.metadata, [
        { op: 'min', column: 'id' },
      ]),
      /Unknown manifest partition spec 99/,
    );
  },
);

test(
  'combines identity partitions, bounds, promotions, and NaN statistics',
  async () => {
    const partitionSchema = {
      ...schema,
      fields: [{ ...schema.fields[0], type: 'int' }],
    };
    const identity = fixture([dataFile({
      type: 'int',
      lower: 3,
      partition: { id: 3 },
    })], { schema: partitionSchema, spec: identityPartition });
    assert.deepEqual(await aggregateRows(identity.io, identity.metadata, [
      { op: 'count', column: 'id' },
      { op: 'min', column: 'id' },
    ], { where: { op: 'eq', column: 'id', value: 3 } }), [1n, 3]);

    const nullPartition = fixture([dataFile({
      type: 'int',
      nullCounts: null,
      lowerBounds: null,
      upperBounds: null,
      partition: { id: null },
    })], { schema: partitionSchema, spec: identityPartition });
    assert.deepEqual(await aggregateRows(
      nullPartition.io, nullPartition.metadata, [
        { op: 'count', column: 'id' },
        { op: 'count-null', column: 'id' },
      ],
    ), [0n, 1n]);

    const combined = fixture([
      dataFile({ lower: 1, upper: 1, path: 'file:///first.parquet' }),
      dataFile({ lower: 2, upper: 3, path: 'file:///second.parquet' }),
    ]);
    assert.deepEqual(await aggregateRows(
      combined.io, combined.metadata, [{ op: 'min', column: 'id' }],
    ), [1n]);

    const combinedMaximum = fixture([
      dataFile({ lower: 4, upper: 4, path: 'file:///max-first.parquet' }),
      dataFile({ lower: 2, upper: 3, path: 'file:///max-second.parquet' }),
    ]);
    assert.deepEqual(await aggregateRows(
      combinedMaximum.io,
      combinedMaximum.metadata,
      [{ op: 'max', column: 'id' }],
    ), [4n]);

    const singleton = fixture([dataFile({ lower: 4, upper: 4 })]);
    assert.deepEqual(await aggregateRows(singleton.io, singleton.metadata, [
      { op: 'min', column: 'id' }, { op: 'max', column: 'id' },
    ]), [4n, 4n]);

    const oldSchema = {
      ...partitionSchema,
      fields: [{ ...partitionSchema.fields[0], type: 'int' }],
    };
    const promoted = fixture([dataFile({ type: 'int' })], {
      schema: oldSchema,
    });
    const newSchema = {
      ...oldSchema,
      'schema-id': 1,
      fields: [{ ...oldSchema.fields[0], type: 'long' }],
    };
    promoted.metadata.schemas.push(newSchema);
    promoted.metadata['current-schema-id'] = 1;
    promoted.metadata.snapshots[0]['schema-id'] = 0;
    await assert.rejects(
      aggregateRows(promoted.io, promoted.metadata, [
        { op: 'min', column: 'id' },
      ]),
      /Missing test file file:/,
    );

    const floatSchema = {
      ...schema,
      fields: [{ ...schema.fields[0], type: 'double' }],
    };
    const nan = fixture([dataFile({
      type: 'double',
      recordCount: 2n,
      valueCounts: new Map([[1, 2n]]),
      nullCounts: new Map([[1, 0n]]),
      nanCounts: new Map([[1, 1n]]),
      lower: 1.5,
      upper: 1.5,
    })], { schema: floatSchema });
    assert.deepEqual(await aggregateRows(nan.io, nan.metadata, [
      { op: 'min', column: 'id' }, { op: 'max', column: 'id' },
    ]).then(([min, max]) => [min, Number.isNaN(max)]), [1.5, true]);

    const invalidNanBounds = fixture([dataFile({
      type: 'double',
      nanCounts: new Map([[1, 0n]]),
      lower: Number.NaN,
      upper: Number.NaN,
    })], { schema: floatSchema });
    await assert.rejects(
      aggregateRows(invalidNanBounds.io, invalidNanBounds.metadata, [
        { op: 'min', column: 'id' },
      ]),
      /Missing test file file:/,
    );

    const missingNanCounts = fixture([dataFile({
      type: 'double', lower: 1.5, upper: 1.5,
    })], { schema: floatSchema });
    await assert.rejects(
      aggregateRows(missingNanCounts.io, missingNanCounts.metadata, [
        { op: 'min', column: 'id' },
      ]),
      /Missing test file file:/,
    );

    const uuidSchema = {
      ...schema,
      fields: [{ ...schema.fields[0], type: 'uuid' }],
    };
    const uuid = fixture([dataFile({
      type: 'uuid',
      lowerBounds: new Map([[1, Buffer.alloc(16, 1)]]),
      upperBounds: new Map([[1, Buffer.alloc(16, 2)]]),
    })], { schema: uuidSchema });
    await assert.rejects(
      aggregateRows(uuid.io, uuid.metadata, [{ op: 'min', column: 'id' }]),
      /Missing test file file:/,
    );
    const uuidSingletonBytes = Buffer.from(
      Array.from({ length: 16 }, (_, index) => index + 1),
    );
    const uuidSingleton = fixture([dataFile({
      type: 'uuid',
      lower: uuidSingletonBytes,
      upper: uuidSingletonBytes,
    })], { schema: uuidSchema });
    assert.deepEqual(await aggregateRows(
      uuidSingleton.io,
      uuidSingleton.metadata,
      [{ op: 'min', column: 'id' }],
    ), ['01020304-0506-0708-090a-0b0c0d0e0f10']);

    const legacy = fixture([dataFile({ lower: 5, upper: 5 })], {
      version: 1,
    });
    delete legacy.metadata['partition-specs'];
    assert.deepEqual(await aggregateRows(legacy.io, legacy.metadata, [
      { op: 'max', column: 'id' },
    ]), [5n]);

    const binarySchema = {
      ...schema,
      fields: [{ ...schema.fields[0], type: 'binary' }],
    };
    const binary = fixture([dataFile({
      type: 'binary', lower: Buffer.of(1, 2), upper: Buffer.of(1, 2),
    })], { schema: binarySchema });
    const [minimum] = await aggregateRows(
      binary.io, binary.metadata, [{ op: 'min', column: 'id' }],
    );
    assert.ok(minimum instanceof Uint8Array);
    assert.deepEqual(Array.from(minimum), [1, 2]);
  },
);

test('scans ORC files for aggregates when ORC scan options are enabled', async () => {
  const dataPath = 'file:///warehouse/orc.orc';
  const bytes = encodeOrc(schema, [{ id: 2n }, { id: 1n }]).bytes;
  const { io, metadata } = fixture([dataFile({
    path: dataPath,
    format: 'ORC',
    recordCount: 2n,
    fileSize: BigInt(bytes.length),
    valueCounts: new Map([[1, 2n]]),
    lower: 1,
    upper: 2,
  })]);
  const read = io.read;
  io.read = async (path) => path === dataPath ? bytes : read(path);

  assert.deepEqual(await aggregateRows(io, metadata, [
    { op: 'count' },
    { op: 'min', column: 'id' },
    { op: 'max', column: 'id' },
  ], { orc: {} }), [2n, 1n, 2n]);
});
