import assert from 'node:assert/strict';
import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import { encodeRows } from '../../dist/entrypoints/avro.js';
import { buildInitialMetadata } from '../../dist/metadata/index.js';
import { localFileIO } from '../../dist/entrypoints/storage.js';
import { LocalTable } from '../../dist/entrypoints/table.js';
import {
  describeDataFile,
  verifyImportedDataFile,
} from '../../dist/write/append/inspect.js';

const schema = {
  type: 'struct',
  'schema-id': 0,
  fields: [
    { id: 1, name: 'id', type: 'long', required: true },
    { id: 2, name: 'region', type: 'string', required: false },
  ],
};
const partitionSpec = {
  'spec-id': 0,
  fields: [{
    'source-id': 2,
    'field-id': 1000,
    name: 'region',
    transform: 'identity',
  }],
};
const metadata = (partitioned) => buildInitialMetadata(
  'file:///warehouse/table',
  schema,
  {
    formatVersion: 2,
    ...(partitioned && { partitionSpec }),
  },
).metadata;
const ioFor = (bytes) => ({ read: async () => bytes });

test('describes data through whole-file reads and rejects invalid partitions',
  async () => {
    const path = 'file:///external/rows.avro';
    const rows = [{ id: 1n, region: 'west' }, { id: 2n, region: 'west' }];
    const bytes = encodeRows(schema, rows);
    const described = await describeDataFile(
      ioFor(bytes), metadata(false), path,
    );
    assert.equal(described.recordCount, 2n);
    assert.deepEqual(described.partition, {});

    const ranged = {
      read: async () => bytes,
      readRange: async (_path, offset, length) =>
        bytes.subarray(Number(offset), Number(offset) + length),
      size: async () => BigInt(bytes.length),
    };
    const rangedDescription = await describeDataFile(
      ranged,
      metadata(false),
      path,
      { schemaId: 0 },
    );
    assert.equal(rangedDescription.fileSize, BigInt(bytes.length));

    const emptyBytes = encodeRows(schema, []);
    const empty = await describeDataFile(
      ioFor(emptyBytes), metadata(false), path,
    );
    assert.equal(empty.recordCount, 0n);
    assert.deepEqual(empty.partition, {});

    await assert.rejects(
      describeDataFile(
        ioFor(encodeRows(schema, [rows[0], { id: 3n, region: 'east' }])),
        metadata(true),
        path,
      ),
      { icebergCode: 'CORRUPT_DATA', message: /multiple partitions/ },
    );
    await assert.rejects(
      describeDataFile(ioFor(emptyBytes), metadata(true), path),
      /empty partitioned file requires a supplied partition tuple/,
    );
    await assert.rejects(
      describeDataFile(ioFor(new Uint8Array()), metadata(false), path),
      /File size must be positive/,
    );
  },
);

test('verifies an empty partitioned file using its supplied tuple', async () => {
  const table = metadata(true);
  const spec = table['partition-specs'][0];
  const path = 'file:///external/empty.avro';
  const bytes = encodeRows(schema, []);
  await verifyImportedDataFile(
    ioFor(bytes),
    table,
    {
      path,
      format: 'AVRO',
      fileSize: BigInt(bytes.length),
      recordCount: 0n,
      partition: { region: 'west' },
    },
    spec,
    {},
    false,
  );
});

test('verifies files using a retained schema for an older partition spec',
  async () => {
    const oldSchema = structuredClone(schema);
    const base = buildInitialMetadata(
      'file:///warehouse/table',
      oldSchema,
      { formatVersion: 2, partitionSpec },
    ).metadata;
    const currentSchema = {
      ...oldSchema,
      'schema-id': 1,
      fields: [oldSchema.fields[0]],
    };
    const table = {
      ...base,
      schemas: [oldSchema, currentSchema],
      'current-schema-id': currentSchema['schema-id'],
    };
    const path = 'file:///external/historical.avro';
    const bytes = encodeRows(oldSchema, [{ id: 1n, region: 'west' }]);
    await verifyImportedDataFile(
      ioFor(bytes),
      table,
      {
        path,
        format: 'AVRO',
        fileSize: BigInt(bytes.length),
        recordCount: 1n,
        partition: { region: 'west' },
      },
      table['partition-specs'][0],
      {},
      false,
    );
  },
);

test('checks retained sort sources after their fields leave the current schema',
  async () => {
    const oldSchema = structuredClone(schema);
    const base = buildInitialMetadata(
      'file:///warehouse/table',
      oldSchema,
      {
        formatVersion: 3,
        sortOrder: {
          'order-id': 1,
          fields: [{
            'source-id': 1,
            transform: 'identity',
            direction: 'asc',
            'null-order': 'nulls-first',
          }],
        },
      },
    ).metadata;
    const currentSchema = {
      ...oldSchema,
      'schema-id': 1,
      fields: [oldSchema.fields[1]],
    };
    const table = {
      ...base,
      schemas: [oldSchema, currentSchema],
      'current-schema-id': currentSchema['schema-id'],
    };
    const path = 'file:///external/retained-sort.avro';
    const bytes = encodeRows(oldSchema, [{ id: 1n, region: 'west' }]);
    await verifyImportedDataFile(
      ioFor(bytes),
      table,
      {
        path,
        format: 'AVRO',
        fileSize: BigInt(bytes.length),
        recordCount: 1n,
        partition: {},
        sortOrderId: 1,
      },
      table['partition-specs'][0],
      {},
      false,
    );
  },
);

test('handles custom sort transforms and polls cancellation during row reads',
  async () => {
    const table = buildInitialMetadata(
      'file:///warehouse/table',
      schema,
      {
        formatVersion: 3,
        sortOrder: {
          'order-id': 1,
          fields: [{
            'source-id': 1,
            transform: 'custom_order',
            direction: 'asc',
            'null-order': 'nulls-first',
          }],
        },
      },
    ).metadata;
    const spec = { 'spec-id': 0, fields: [] };
    const path = 'file:///external/sorted.avro';
    const storedSchema = {
      ...schema,
      fields: [{ ...schema.fields[0], required: false }, schema.fields[1]],
    };
    const bytes = encodeRows(storedSchema, [{ id: 1n, region: 'west' }]);
    const file = {
      path,
      format: 'AVRO',
      fileSize: BigInt(bytes.length),
      recordCount: 1n,
      partition: {},
    };
    const transformResolver = () => ({
      type: 'long',
      deterministic: true,
      evaluate: (value) => value,
    });
    await verifyImportedDataFile(
      ioFor(bytes),
      table,
      { ...file, sortOrderId: 1 },
      spec,
      {
        transformResolver,
        orc: { keyProvider: {} },
      },
      false,
    );

    const reason = new Error('cancelled row inspection');
    const signal = { throwIfAborted: () => { throw reason; } };
    await assert.rejects(
      verifyImportedDataFile(
        ioFor(bytes), table, file, spec, { signal }, false,
      ),
      (error) => error === reason,
    );
    await assert.rejects(
      verifyImportedDataFile(
        ioFor(bytes),
        table,
        { ...file, sortOrderId: 1 },
        spec,
        { signal, transformResolver },
        false,
      ),
      (error) => error === reason,
    );
  },
);

test('checks nested optional collection schemas while verifying partitioned rows',
  async () => {
    const nestedSchema = {
      type: 'struct',
      'schema-id': 0,
      fields: [
        ...schema.fields,
        {
          id: 3,
          name: 'details',
          required: false,
          type: {
            type: 'struct',
            fields: [{ id: 4, name: 'code', type: 'int', required: false }],
          },
        },
        {
          id: 5,
          name: 'items',
          required: false,
          type: {
            type: 'list',
            'element-id': 6,
            element: {
              type: 'struct',
              fields: [{
                id: 10,
                name: 'value',
                type: 'int',
                required: false,
              }],
            },
            'element-required': false,
          },
        },
        {
          id: 7,
          name: 'attributes',
          required: false,
          type: {
            type: 'map',
            'key-id': 8,
            key: 'string',
            'value-id': 9,
            value: 'int',
            'value-required': false,
          },
        },
      ],
    };
    const table = buildInitialMetadata(
      'file:///warehouse/table',
      nestedSchema,
      { formatVersion: 2, partitionSpec },
    ).metadata;
    const spec = table['partition-specs'][0];
    const path = 'file:///external/nested.avro';
    const rows = [{
      id: 1n,
      region: 'west',
      details: { code: 12 },
      items: [{ value: 3 }],
      attributes: new Map([['count', 4]]),
    }];
    const bytes = encodeRows(nestedSchema, rows);
    await verifyImportedDataFile(
      ioFor(bytes),
      table,
      {
        path,
        format: 'AVRO',
        fileSize: BigInt(bytes.length),
        recordCount: 1n,
        partition: { region: 'west' },
      },
      spec,
      {},
      false,
    );
  },
);

test('drops supplied metrics for field IDs absent from the measured schema',
  async () => {
    const table = metadata(false);
    const path = 'file:///external/metrics.avro';
    const bytes = encodeRows(schema, [{ id: 1n, region: 'west' }]);
    const file = await describeDataFile(ioFor(bytes), table, path);
    file.valueCounts = new Map([[999, 1n]]);

    await verifyImportedDataFile(
      ioFor(bytes),
      table,
      file,
      { 'spec-id': 0, fields: [] },
      {},
      false,
    );

    assert.equal(file.valueCounts, null);
  },
);

test('drops supplied metrics when the schema has no measurable columns',
  async () => {
    const emptySchema = { type: 'struct', 'schema-id': 0, fields: [] };
    const table = buildInitialMetadata(
      'file:///warehouse/empty-schema', emptySchema, { formatVersion: 2 },
    ).metadata;
    const path = 'file:///external/empty-schema.avro';
    const bytes = encodeRows(emptySchema, [{}]);
    const file = await describeDataFile(ioFor(bytes), table, path);
    file.valueCounts = new Map([[999, 1n]]);

    await verifyImportedDataFile(
      ioFor(bytes), table, file, table['partition-specs'][0], {}, false,
    );

    assert.equal(file.valueCounts, null);
  },
);

test('verifies trusted v4 files that carry column overlays', async (t) => {
  const directory = await mkdtemp(join(tmpdir(), 'iceberg-append-columns-'));
  t.after(() => rm(directory, { recursive: true, force: true }));
  let table = await LocalTable.create(directory, schema, { formatVersion: 4 });
  table = await table.append([{ id: 1n, region: 'west' }]);
  table = await table.updateWhere(
    { op: 'eq', column: 'id', value: 1n },
    { region: 'east' },
    { columnFiles: true },
  );
  const [task] = await table.planFiles();
  assert.ok(task.file.columnFiles.length > 0);
  await verifyImportedDataFile(
    localFileIO,
    table.metadata,
    task.file,
    table.metadata['partition-specs'][0],
    {},
    true,
  );
});
