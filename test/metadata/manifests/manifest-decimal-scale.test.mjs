import assert from 'node:assert/strict';
import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { test } from 'node:test';
import { IcebergTable } from '../../../dist/index.js';
import { LocalTable } from '../../../dist/entrypoints/table.js';
import {
  encodeManifestList,
  readManifestList,
} from '../../../dist/entrypoints/manifests.js';
import { localFileIO } from '../../../dist/entrypoints/storage.js';
import { selectSnapshot } from '../../../dist/entrypoints/metadata.js';
import {
  decodeInternalAvro, encodeAvro,
} from '../../../dist/avro/container/index.js';
import {
  encodeManifest,
  manifestPartitionTypes,
  readManifest,
  readManifestWithoutMetrics,
} from '../../../dist/manifests/index.js';

test(
  'reads manifest partition decimals from their enclosing Avro namespace',
  () => {
    const partition = { first: '123.45', second: '123.45', third: '12.345' };
    const schema = {
      type: 'struct',
      'schema-id': 0,
      fields: Object.keys(partition).map((name, index) => ({
        id: index + 1,
        name,
        type: index === 2 ? 'decimal(9,3)' : 'decimal(9,2)',
        required: true,
      })),
    };
    const spec = {
      'spec-id': 0,
      fields: schema.fields.map(({ id, name }) => ({
        'source-id': id,
        'field-id': 999 + id,
        name,
        transform: 'identity',
      })),
    };
    const entry = {
      status: 1,
      snapshotId: 1n,
      dataSequenceNumber: 1n,
      fileSequenceNumber: 1n,
      file: {
        content: 0,
        path: 'file:///data.parquet',
        format: 'PARQUET',
        partition,
        recordCount: 1n,
        fileSize: 100n,
      },
    };
    const {
      schema: stored,
      records,
      metadata,
    } = decodeInternalAvro(
      encodeManifest({ version: 2, schema, spec, content: 0 }, [entry]),
    );
    const physical = structuredClone(stored);
    const tuple = physical.fields
      .find((field) => field['field-id'] === 2)
      .type.fields.find((field) => field['field-id'] === 102).type;
    tuple.namespace = 'tuple';
    const [first, second, third] = tuple.fields;
    first.type[1].name = 'Amount';
    second.type[1] = 'Amount';
    third.type[1].name = 'other.Amount';
    const headers = Object.fromEntries(
      Object.entries(metadata).map(([key, value]) => [
        key,
        value.toString('utf8'),
      ]),
    );
    const bytes = encodeAvro(physical, records, headers);
    const descriptor = {
      partitionSpecId: 0,
      content: 0,
      snapshotId: 1n,
      sequenceNumber: 1n,
      firstRowId: null,
    };
    assert.deepEqual(
      manifestPartitionTypes(physical, spec),
      new Map(schema.fields.map(({ name, type }) => [name, type])),
    );
    assert.deepEqual(
      [...readManifest(bytes, descriptor, spec)].map(
        ({ file }) => file.partition,
      ),
      [partition],
    );
    assert.deepEqual(
      [...readManifestWithoutMetrics(bytes, descriptor, spec)].map(
        ({ file }) => file.partition,
      ),
      [partition],
    );
  },
);

test(
  'scans an Avro manifest whose zero-scale decimal partition omits the scale',
  async (t) => {
    const directory = await mkdtemp(
      join(tmpdir(), 'iceberg-manifest-decimal-'),
    );
    t.after(() => rm(directory, { recursive: true, force: true }));
    const schema = {
      type: 'struct',
      'schema-id': 0,
      fields: [{ id: 1, name: 'amount', type: 'decimal(9,0)', required: true }],
    };
    const partitionSpec = {
      'spec-id': 0,
      fields: [
        {
          'source-id': 1,
          'field-id': 1000,
          name: 'amount',
          transform: 'identity',
        },
      ],
    };
    const created = await LocalTable.create(directory, schema, {
      formatVersion: 2,
      partitionSpec,
    });
    const table = await created.append([{ amount: '-19' }]);
    const snapshot = selectSnapshot(table.metadata);
    const listPath = snapshot['manifest-list'];
    const [manifest] = readManifestList(await localFileIO.read(listPath));
    const {
      schema: physical,
      records,
      metadata,
    } = decodeInternalAvro(await localFileIO.read(manifest.path));
    const withoutScale = JSON.parse(JSON.stringify(physical), (key, value) =>
      key === 'scale' && value === 0 ? undefined : value,
    );
    const headers = Object.fromEntries(
      Object.entries(metadata)
        .filter(([key]) => !key.startsWith('avro.'))
        .map(([key, value]) => [key, value.toString('utf8')]),
    );
    const bytes = encodeAvro(withoutScale, records, headers);
    const list = encodeManifestList(
      2,
      snapshot['snapshot-id'],
      snapshot['parent-snapshot-id'],
      snapshot['sequence-number'],
      [{ ...manifest, length: BigInt(bytes.length) }],
    );
    const opened = await IcebergTable.fromMetadata(table.metadataLocation, {
      async read(path) {
        if (path === listPath) {
          return list;
        }
        if (path === manifest.path) {
          return bytes;
        }
        return localFileIO.read(path);
      },
    });
    const where = { op: 'eq', column: 'amount', value: '-19' };
    const [task] = await opened.planFiles({ where });
    assert.deepEqual(task.file.partition, { amount: '-19' });
    assert.deepEqual(await Array.fromAsync(opened.scan({ where })), [
      { amount: '-19' },
    ]);
  },
);
