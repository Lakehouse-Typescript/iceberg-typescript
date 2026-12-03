import assert from 'node:assert/strict';
import crypto, { randomBytes } from 'node:crypto';
import { mkdtemp, readdir, rm } from 'node:fs/promises';
import { mockMethod } from '../runtime/helpers.mjs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { test } from 'node:test';
import { LocalTable } from '../../dist/entrypoints/table.js';
import { encodeParquet } from '../../dist/entrypoints/parquet.js';
import { encodeRows } from '../../dist/entrypoints/avro.js';
import { localFileIO } from '../../dist/entrypoints/storage.js';
import { dataFileAppender } from '../../dist/write/data-files/appender.js';
import {
  encryptionWriter,
  openBlock,
  openEncryptedRange,
  parseFileKey,
  readEncrypted,
  sealBlock,
  sealFile,
} from '../../dist/encryption/index.js';
import { openRangeFile } from '../../dist/io/files/file-io.js';
import { openModularParquet } from '../../dist/parquet/encryption.js';
import { parquetColumnSizes } from '../../dist/parquet/layout.js';
import {
  fixtureEncryption,
  fixtureMasterKeyId,
} from './encryption-fixture.mjs';

test('matches AES-192-GCM block bytes and rejects a changed tag', (t) => {
  mockMethod(t, crypto, 'randomBytes', (size) => Buffer.alloc(size, 0x27));
  const key = Buffer.alloc(24, 0x55);
  const aad = Buffer.from('puffin');
  const plaintext = Buffer.from('Iceberg runtime parity');
  const expected = Buffer.from(
    '272727272727272727272727062809dbfe0604182d3fa5e8caf59bd9625f17b1' +
      'f4e8c611a274355af562ba08bf89a16c0099',
    'hex',
  );
  assert.deepEqual(sealBlock(plaintext, key, aad), expected);
  assert.deepEqual(openBlock(expected, key, aad, 'fixture'), plaintext);
  expected[expected.length - 1] ^= 1;
  assert.throws(
    () => openBlock(expected, key, aad, 'fixture'),
    /AES-GCM authentication failed/,
  );
});

test(
  'authenticates the empty AES-GCM block on opening a size-aware range reader',
  async () => {
    const { bytes, keyMetadata } = sealFile(Buffer.alloc(0), { keyLength: 16 });
    const size = BigInt(bytes.length);
    const io = {
      async read() {
        return bytes;
      },
      async size() {
        return size;
      },
      async readRange(_path, offset, length) {
        return bytes.subarray(Number(offset), Number(offset) + length);
      },
    };
    const empty = await openEncryptedRange(io, 'empty', keyMetadata, size);
    assert.equal(empty.size, 0);
    assert.deepEqual(await empty.read(0, 0), Buffer.alloc(0));
    bytes[bytes.length - 1] ^= 1;
    await assert.rejects(
      openEncryptedRange(io, 'empty', keyMetadata, size),
      /AES-GCM authentication failed/,
    );
  },
);

test('requires the exact AES-GCM header bytes in full and range reads', async (
  ) => {
  const { bytes, keyMetadata } = sealFile(Buffer.from('encrypted data'), {
    keyLength: 16,
  });
  bytes[0] ^= 0x80;
  const size = BigInt(bytes.length);
  const io = {
    async read() {
      return bytes;
    },
    async size() {
      return size;
    },
    async readRange(_path, offset, length) {
      return bytes.subarray(Number(offset), Number(offset) + length);
    },
  };
  await assert.rejects(
    readEncrypted(io, 'invalid-header', keyMetadata, size),
    /Invalid AES-GCM stream header/,
  );
  await assert.rejects(
    openEncryptedRange(io, 'invalid-header', keyMetadata, size),
    /Invalid AES-GCM stream header/,
  );
});

for (const format of ['avro', 'parquet']) {
  test(`streams one encrypted ${format} file across input buffers`, async (
    t) => {
    const root = await mkdtemp(join(tmpdir(), 'iceberg-encrypted-stream-'));
    t.after(() => rm(root, { recursive: true, force: true }));
    const schema = {
      type: 'struct',
      'schema-id': 0,
      fields: [
        { id: 1, name: 'id', type: 'int', required: true },
        { id: 2, name: 'label', type: 'string', required: true },
      ],
    };
    const options = { format, encryption: fixtureEncryption };
    const empty = await LocalTable.create(root, schema, {
      formatVersion: 3,
      properties: {
        'encryption.key-id': fixtureMasterKeyId,
        'write.avro.compression-codec': 'uncompressed',
        'write.parquet.page-row-limit': '4096',
        'write.parquet.bloom-filter-enabled.column.id': 'true',
        'write.parquet.bloom-filter-ndv.column.id': '65536',
      },
    });
    const label = 'encrypted payload '.repeat(3);
    const magic = format === 'avro' ? 'AGS1' : 'PARE';
    async function* input() {
      for (let id = 0; id < 200_000; id++) {
        yield { id, label };
      }
      const staged = await readdir(join(root, 'data'));
      assert.equal(staged.length, 1);
      const header = await localFileIO.readRange(
        join(root, 'data', staged[0]),
        0n,
        4,
      );
      assert.equal(Buffer.from(header).toString(), magic);
      assert.equal(
        (await empty.refresh()).metadataLocation,
        empty.metadataLocation,
      );
      yield { id: 200_000, label };
    }
    const written =
      format === 'avro'
        ? await empty.append(input(), options)
        : await empty.transaction(async (tx) => {
            await tx.table.append(input(), options);
          });
    const tasks = await written.planFiles(options);
    assert.equal(tasks.length, 1);
    const [{ file }] = tasks;
    assert.equal(file.recordCount, 200_001n);
    assert.equal(file.fileSize, await localFileIO.size(file.path));
    if (format === 'avro') {
      assert.equal(parseFileKey(file.keyMetadata).length, file.fileSize);
      assert.ok(file.fileSize > 4n * 1024n ** 2n);
    } else {
      const range = await openRangeFile(localFileIO, file.path, file.fileSize);
      const { metadata } = await openModularParquet(
        range,
        file.keyMetadata,
        file.path,
      );
      assert.ok(metadata.row_groups.length >= 3);
      assert.deepEqual(
        metadata.row_groups.map((group) => group.ordinal),
        metadata.row_groups.map((_, index) => index),
      );
      assert.deepEqual(parquetColumnSizes(metadata), file.columnSizes);
      assert.deepEqual(
        metadata.row_groups.map((group) => group.file_offset),
        file.splitOffsets,
      );
    }
    const values = [0, 99_999, 100_000, 199_999, 200_000];
    const data = await Array.fromAsync(
      written.scan({ ...options, where: { op: 'in', column: 'id', values } }),
    );
    assert.deepEqual(
      data,
      values.map((id) => ({ id, label })),
    );
  });

  test(
    'an encrypted ' +
      `${format}` +
      ' appender accounts for the footer and retains only accepted ' +
      'batches',
    async (t) => {
      // Thrift stores encrypted-page checksums at variable widths. Keep the
      // probe and replay identical.
      mockMethod(t, crypto, 'randomBytes', (size) => Buffer.alloc(size, 0x27));
      const schema = {
        type: 'struct',
        'schema-id': 0,
        fields: [{ id: 1, type: 'int', name: 'id', required: true }],
      };
      const encryption = encryptionWriter(
        {
          'format-version': 3,
          properties: { 'encryption.key-id': fixtureMasterKeyId },
        },
        fixtureEncryption,
      );
      const create = () =>
        dataFileAppender(format, schema, schema, {}, undefined, encryption);
      const probe = await create();
      const first = [{ id: 1 }, { id: 2 }];
      const second = [{ id: 3 }];
      assert.ok(probe.append(first));
      assert.ok(probe.append(second));
      const limit = probe.finish().fileSize;
      const appender = await create();
      assert.ok(appender.append(first, limit));
      assert.equal(appender.append(second, limit - 1n), undefined);
      assert.equal(appender.recordCount, 2n);
      assert.ok(appender.append(second, limit));
      assert.equal(appender.append([{ id: 99 }], limit), undefined);
      const result = appender.finish();
      assert.equal(result.fileSize, limit);
      assert.equal(result.recordCount, 3n);
      assert.equal(
        Buffer.from(result.metrics.upperBounds.get(1)).readInt32LE(),
        3,
      );
    },
  );

  test(`includes ${format} encryption overhead in the file target`, async (
    t) => {
    const root = await mkdtemp(join(tmpdir(), 'iceberg-encrypted-rolling-'));
    t.after(() => rm(root, { recursive: true, force: true }));
    const schema = {
      type: 'struct',
      'schema-id': 0,
      fields: [
        { id: 1, name: 'id', type: 'long', required: true },
        { id: 2, name: 'label', type: 'string', required: true },
      ],
    };
    const rows = Array.from({ length: 12 }, (_, i) => ({
      id: BigInt(i),
      label: `word${i}`,
    }));
    const plaintext =
      format === 'avro'
        ? encodeRows(schema, rows)
        : encodeParquet(schema, rows);
    const target = BigInt(plaintext.length);
    const table = await LocalTable.create(root, schema, {
      formatVersion: 3,
      properties: {
        'encryption.key-id': fixtureMasterKeyId,
        'write.target-file-size-bytes': String(target),
      },
    });
    const encryption = fixtureEncryption;
    const written = await table.append(rows, { format, encryption });
    const tasks = await written.planFiles({ encryption });
    assert.ok(tasks.length > 1);
    for (const { file } of tasks) {
      const bytes = await localFileIO.read(file.path);
      assert.equal(
        bytes.subarray(0, 4).toString(),
        format === 'avro' ? 'AGS1' : 'PARE',
      );
      assert.equal(file.fileSize, BigInt(bytes.length));
      assert.ok(file.fileSize <= target || file.recordCount === 1n);
    }
    assert.deepEqual(await Array.fromAsync(written.scan({ encryption })), rows);
  });
}

test(
  'authenticates encrypted byte ranges across block boundaries and rejects truncation',
  async () => {
    const block = 1024 * 1024;
    const plaintext = randomBytes(block * 2 + 10);
    const { bytes, keyMetadata } = sealFile(plaintext, { keyLength: 16 });
    const length = BigInt(bytes.length);
    const path = 'file:///encrypted-test';
    const seen = [];
    const io = {
      async read() {
        assert.fail('Unexpected full-file read');
      },
      async readRange(_path, offset, size) {
        seen.push([offset, size]);
        return bytes.subarray(Number(offset), Number(offset) + size);
      },
    };
    const range = await openEncryptedRange(io, path, keyMetadata, length);
    assert.equal(range.size, plaintext.length);
    assert.deepEqual(
      await range.read(block - 6, 12),
      plaintext.subarray(block - 6, block + 6),
    );
    assert.deepEqual(
      await range.read(plaintext.length - 10, 10),
      plaintext.subarray(-10),
    );
    assert.deepEqual(seen[0], [0n, 8]);
    assert.ok(seen.every(([, size]) => size < bytes.length));
    await assert.rejects(
      openEncryptedRange(io, path, keyMetadata, length - 1n),
      /Conflicting encrypted file lengths/,
    );

    const truncated = bytes.subarray(0, -1);
    const truncatedIO = {
      ...io,
      readRange: async (_path, offset, size) =>
        truncated.subarray(Number(offset), Number(offset) + size),
    };
    await assert.rejects(
      openEncryptedRange(truncatedIO, path, keyMetadata, length),
      /Unexpected byte count/,
    );
    await assert.rejects(
      readEncrypted({ read: async () => truncated }, path, keyMetadata),
      /Unexpected encrypted file length/,
    );

    const firstEnd = 8 + block + 28;
    const secondEnd = firstEnd + block + 28;
    const reordered = Buffer.concat([
      bytes.subarray(0, 8),
      bytes.subarray(firstEnd, secondEnd),
      bytes.subarray(8, firstEnd),
      bytes.subarray(secondEnd),
    ]);
    await assert.rejects(
      readEncrypted({ read: async () => reordered }, path, keyMetadata),
      /AES-GCM authentication failed/,
    );
  },
);

test('cleans up staged data when wrapping a new snapshot key fails', async (
  t) => {
  const root = await mkdtemp(join(tmpdir(), 'iceberg-encryption-'));
  t.after(() => rm(root, { recursive: true, force: true }));
  const schema = {
    'schema-id': 0,
    type: 'struct',
    fields: [{ name: 'id', id: 1, type: 'long', required: true }],
  };
  const base = await LocalTable.create(root, schema, {
    formatVersion: 3,
    properties: {
      'encryption.key-id': 'test-master',
      'write.format.default': 'avro',
    },
  });
  const metadata = await readdir(join(root, 'metadata'));
  const encryption = {
    unwrapKey() {
      assert.fail('Unexpected call to unwrap a key');
    },
    wrapKey() {
      throw new Error('KMS unavailable');
    },
  };
  await assert.rejects(
    base.append([{ id: 1n }], { encryption }),
    /KMS unavailable/,
  );
  assert.deepEqual(await readdir(join(root, 'data')), []);
  assert.deepEqual(await readdir(join(root, 'metadata')), metadata);
  assert.deepEqual((await base.refresh()).metadata.snapshots, []);
});

test(
  'reclaims unused definitions after reading the retained encrypted manifest list',
  async (t) => {
    const root = await mkdtemp(join(tmpdir(), 'iceberg-encrypted-expiration-'));
    t.after(() => rm(root, { recursive: true, force: true }));
    const schema = {
      'schema-id': 0,
      type: 'struct',
      fields: [{ name: 'id', id: 1, type: 'long', required: true }],
    };
    let table = await LocalTable.create(root, schema, {
      formatVersion: 3,
      properties: { 'encryption.key-id': fixtureMasterKeyId },
    });
    table = await table.updateSchema({
      ...schema,
      fields: [
        ...schema.fields,
        { id: 2, name: 'label', type: 'string', required: false },
      ],
    });
    table = await table.updatePartitionSpec([
      { 'source-id': 1, name: 'bucket', transform: 'bucket[4]' },
    ]);
    const encryption = fixtureEncryption;
    table = await table.append([{ id: 1n, label: 'retained' }], { encryption });
    await assert.rejects(
      table.expireSnapshots({ cleanExpiredMetadata: true }),
      /Encrypted manifest lists require/,
    );
    assert.equal(
      (await table.refresh()).metadataLocation,
      table.metadataLocation,
    );
    const cleaned = await table.expireSnapshots({
      cleanExpiredMetadata: true,
      encryption,
    });
    assert.equal(cleaned.metadata.schemas.length, 1);
    assert.equal(cleaned.metadata['partition-specs'].length, 1);
    assert.deepEqual(await Array.fromAsync(cleaned.scan({ encryption })), [
      { id: 1n, label: 'retained' },
    ]);
  },
);
