import assert from 'node:assert/strict';
import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { test } from 'node:test';
import { encodeParquet } from '../../dist/entrypoints/parquet.js';
import { LocalTable } from '../../dist/entrypoints/table.js';
import { localFileIO } from '../../dist/entrypoints/storage.js';
import { encodeParquetForRoll } from '../../dist/parquet/index.js';
import { ParquetDataSizeLimitError } from '../../dist/parquet/write/size.js';
import {
  fixtureEncryption,
  fixtureMasterKeyId,
} from '../encryption/encryption-fixture.mjs';

const schema = {
  type: 'struct',
  'schema-id': 0,
  fields: [
    { id: 1, name: 'id', type: 'long', required: true },
    { id: 2, name: 'payload', type: 'binary', required: true },
  ],
};

test(
  'rolls Parquet trials from measured bytes and keeps the final encrypted size limit',
  async (t) => {
    const root = await mkdtemp(join(tmpdir(), 'iceberg-parquet-early-roll-'));
    t.after(() => rm(root, { recursive: true, force: true }));
    const limit = 32n * 1024n;
    const properties = {
      'write.target-file-size-bytes': String(limit),
      'write.parquet.row-group-size-bytes': '8192',
      'write.parquet.page-row-limit': '8',
      'write.parquet.compression-codec': 'uncompressed',
      'parquet.enable.dictionary': 'false',
      'write.parquet.bloom-filter-enabled.column.id': 'true',
      'write.parquet.bloom-filter-ndv.column.id': '128',
    };
    const input = Array.from({ length: 256 }, (_, i) => ({
      id: BigInt(i),
      payload: Buffer.alloc(i === 113 ? 48_000 : 350 + (i % 7) * 397, i % 251),
    }));
    assert.throws(
      () => encodeParquetForRoll(schema, input, properties, false, limit),
      (error) => {
        assert.ok(error instanceof ParquetDataSizeLimitError);
        assert.ok(error.rows > 0 && error.rows < input.length);
        assert.ok(BigInt(error.bytes) > limit);
        return true;
      },
    );

    for (const encryption of [undefined, fixtureEncryption]) {
      const empty = await LocalTable.create(
        join(root, String(!!encryption)),
        schema,
        {
          formatVersion: 3,
          properties: {
            ...properties,
            ...(encryption && { 'encryption.key-id': fixtureMasterKeyId }),
          },
        },
      );
      const table = await empty.append(input, {
        encryption,
        maxRowsPerFile: 180,
      });
      const tasks = await table.planFiles({ encryption });
      assert.ok(tasks.length > 2);
      const oversized = [];
      for (const { file } of tasks) {
        assert.ok(file.recordCount <= 180n);
        assert.equal(file.fileSize, await localFileIO.size(file.path));
        if (file.fileSize > limit) {
          oversized.push(file);
        }
      }
      assert.equal(oversized.length, 1);
      assert.equal(oversized[0].recordCount, 1n);
      assert.equal(oversized[0].lowerBounds.get(1).readBigInt64LE(), 113n);
      const result = await Array.fromAsync(
        table.scan({ encryption, fileConcurrency: 2, rowGroupConcurrency: 2 }),
      );
      assert.deepEqual(
        result.map(({ id, payload }) => ({
          id,
          payload: Buffer.from(payload),
        })),
        input,
      );
    }

    const compressed = {
      ...properties,
      'write.parquet.compression-codec': 'zstd',
      'write.parquet.row-group-size-bytes': '5000000',
      'write.parquet.row-group-size-track-uncompressed': 'true',
    };
    const rows = input.map(({ id }) => ({
      id,
      payload: Buffer.alloc(1024, 42),
    }));
    const expected = encodeParquet(schema, rows, compressed);
    assert.ok(BigInt(expected.byteLength) <= limit);
    assert.deepEqual(
      encodeParquetForRoll(schema, rows, compressed, false, limit).bytes,
      expected,
    );
  },
);
