import assert from 'node:assert/strict';
import { randomBytes } from 'node:crypto';
import { mkdtemp, readFile, rm, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { test } from 'node:test';
import { crc32 } from 'node:zlib';
import { setImmediate as nextTick } from 'node:timers/promises';
import {
  IcebergTable,
  RestCatalog,
  parseIcebergJson,
  stringifyIcebergJson,
} from '../../dist/index.js';
import { LocalTable } from '../../dist/entrypoints/table.js';
import {
  decodeDeletionVector,
  encodeDeletionVector,
  encodePuffin,
  openPuffin,
} from '../../dist/entrypoints/puffin.js';
import { localFileIO } from '../../dist/entrypoints/storage.js';
import { sealFile } from '../../dist/encryption/index.js';
import {
  fixtureEncryption,
  fixtureMasterKeyId,
} from '../encryption/encryption-fixture.mjs';
import packageJson from '../../package.json' with { type: 'json' };

const blob = (data, codec) => ({
  type: 'test-blob-v1',
  fields: [5, 2],
  'snapshot-id': 9007199254740995n,
  'sequence-number': 10n,
  data,
  ...(codec && { 'compression-codec': codec }),
});

test('Puffin limits blob and UTF-8 footer bytes on write', async () => {
  const data = Buffer.of(1, 2, 3);
  const properties = { description: '雪' };
  for (const codec of [undefined, 'lz4', 'zstd']) {
    const input = [blob(data, codec)];
    const plain = encodePuffin(input, { properties });
    const footerBytes = Number(plain.footerSize) - 16;
    const compressFooter = codec !== undefined;
    assert.throws(() => encodePuffin(input, { maxBlobBytes: 2 }), {
      icebergCode: 'DATA_SIZE_LIMIT',
      message: /Decoded Puffin blob size/,
    });
    assert.throws(() => encodePuffin(input, {
      properties, compressFooter, maxFooterBytes: footerBytes - 1,
    }), {
      icebergCode: 'DATA_SIZE_LIMIT',
      message: /Decoded Puffin footer size/,
    });
    const { bytes } = encodePuffin(input, {
      properties, compressFooter, maxBlobBytes: 3, maxFooterBytes: footerBytes,
    });
    const file = await openPuffin(bytes, {
      readLimits: { puffinBlobBytes: 3, puffinFooterBytes: footerBytes },
    });
    assert.deepEqual(await file.readBlob(0), data);
    assert.equal(file.properties.description, '雪');
  }
  assert.throws(() => encodePuffin([], { maxFooterBytes: 0 }), {
    icebergCode: 'INVALID_ARGUMENT',
  });
});

test('Puffin limits statistics and delete vector writes', async (t) => {
  const path = await mkdtemp(join(tmpdir(), 'iceberg-puffin-write-limit-'));
  t.after(() => rm(path, { force: true, recursive: true }));
  const schema = {
    type: 'struct',
    'schema-id': 0,
    fields: [{ id: 1, name: 'id', type: 'int', required: true }],
  };
  const property = 'write.puffin.max-blob-bytes';
  let table = await LocalTable.create(path, schema, {
    formatVersion: 3,
    properties: { [property]: '2' },
  });
  table = await table.append([{ id: 1 }, { id: 2 }]);
  const input = [
    { type: 'test-blob-v1', fields: [1], data: Buffer.of(1, 2, 3) },
  ];
  await assert.rejects(table.writeTableStatistics(input), {
    icebergCode: 'DATA_SIZE_LIMIT',
  });
  table = await table.writeTableStatistics(input, { maxBlobBytes: 3 });
  const statistics = await table.readTableStatistics();
  assert.deepEqual(await statistics.readBlob(0), input[0].data);
  const [{ file }] = await table.planFiles();
  const deletes = [{ path: file.path, position: 0n }];
  await assert.rejects(table.deletePositions(deletes), {
    icebergCode: 'DATA_SIZE_LIMIT',
  });
  assert.deepEqual(await Array.fromAsync(table.scan()), [{ id: 1 }, { id: 2 }]);
  table = await table.updateProperties({ [property]: '1024' });
  table = await table.deletePositions(deletes);
  assert.deepEqual(await Array.fromAsync(table.scan()), [{ id: 2 }]);
});

test('requires valid descriptors when writing Puffin deletion vectors', async (
  ) => {
  const { bytes, cardinality } = encodeDeletionVector([2n]);
  const props = {
    'referenced-data-file': 's3://bucket/data.parquet',
    cardinality: String(cardinality),
  };
  const input = {
    type: 'deletion-vector-v1',
    fields: [2147483645],
    'snapshot-id': -1n,
    'sequence-number': -1n,
    data: bytes,
    properties: props,
  };
  const written = encodePuffin([input]);
  const file = await openPuffin(written.bytes);
  assert.deepEqual(file.blobs[0].properties, props);
  assert.deepEqual(await file.readBlob(0), bytes);
  assert.equal((await file.readDeletionVector(0)).cardinality, cardinality);
  for (const key of ['snapshot-id', 'sequence-number']) {
    assert.throws(
      () => encodePuffin([{ ...input, [key]: 5n }]),
      /snapshot ID and sequence number must be -1/,
    );
  }
  assert.throws(
    () => encodePuffin([{ ...input, properties: {} }]),
    /requires a referenced data file/,
  );
  for (const value of [undefined, '', '-1', '1.5']) {
    const properties = {
      'referenced-data-file': props['referenced-data-file'],
      ...(value !== undefined && { cardinality: value }),
    };
    assert.throws(
      () => encodePuffin([{ ...input, properties }]),
      /requires a non-negative cardinality/,
    );
  }

  assert.throws(() => encodePuffin([{ ...input, data: Buffer.of(1) }]), {
    icebergCode: 'INVALID_ARGUMENT',
    message: /deletion vector payload/,
  });
  assert.throws(() => encodePuffin([{
    ...input, properties: { ...props, cardinality: '2' },
  }]), {
    icebergCode: 'INVALID_ARGUMENT',
    message: /cardinality mismatch/,
  });

  const legacy = { ...file.blobs[0], 'snapshot-id': 5n };
  delete legacy.properties;
  const payload = Buffer.from(stringifyIcebergJson({ blobs: [legacy] }));
  const tail = Buffer.alloc(12);
  tail.writeInt32LE(payload.length);
  tail.write('PFA1', 8);
  const oldBytes = Buffer.concat([
    Buffer.from('PFA1'),
    bytes,
    Buffer.from('PFA1'),
    payload,
    tail,
  ]);
  await assert.rejects(openPuffin(oldBytes), {
    icebergCode: 'CORRUPT_DATA',
    message: /snapshot ID and sequence number must be -1/,
  });
  const corrupt = Buffer.from(written.bytes);
  corrupt[4 + bytes.length - 1] ^= 1;
  const damaged = await openPuffin(corrupt);
  for (const read of [damaged.readBlob, damaged.readDeletionVector]) {
    await assert.rejects(read(0), {
      icebergCode: 'CORRUPT_DATA',
      message: /Invalid deletion vector checksum/,
    });
  }
});

test(
  'wraps encrypted Puffin statistics keys and persists the reference with the file',
  async (t) => {
    const path = await mkdtemp(join(tmpdir(), 'iceberg-encrypted-statistics-'));
    t.after(() => rm(path, { force: true, recursive: true }));
    const schema = {
      type: 'struct',
      'schema-id': 0,
      fields: [{ id: 1, name: 'id', type: 'int', required: true }],
    };
    const encryption = fixtureEncryption;
    let table = await LocalTable.create(path, schema, {
      formatVersion: 3,
      properties: {
        'encryption.key-id': fixtureMasterKeyId,
      },
    });
    table = await table.append([{ id: 1 }, { id: 2 }], { encryption });
    const data = Buffer.from('statistics body');
    const blobs = [{ type: 'test-blob-v1', fields: [1], data }];
    table = await table.writeTableStatistics(blobs);
    assert.equal(
      (await localFileIO.read(table.metadata.statistics[0]['statistics-path']))
        .subarray(0, 4)
        .toString(),
      'PFA1',
    );
    table = await table.writeTableStatistics(blobs, {
      encrypt: true,
      encryption,
      compressFooter: true,
    });
    const [descriptor] = table.metadata.statistics;
    const bytes = await localFileIO.read(descriptor['statistics-path']);
    assert.equal(bytes.subarray(0, 4).toString(), 'AGS1');
    assert.equal(BigInt(bytes.length), descriptor['file-size-in-bytes']);
    const key = Buffer.from(descriptor['key-metadata'], 'base64');
    assert.equal(key.subarray(0, 4).toString(), 'PFS1');
    assert.ok(
      table.metadata['encryption-keys'].some(
        (entry) => entry['key-id'] === key.subarray(4).toString(),
      ),
    );
    await assert.rejects(
      table.readTableStatistics(),
      /Encrypted Puffin statistics require/,
    );
    assert.deepEqual(
      await (await table.readTableStatistics({ encryption })).readBlob(0),
      data,
    );

    let metadata = structuredClone(table.metadata);
    const catalog = await RestCatalog.connect('http://catalog.invalid', {
      fileIO: () => localFileIO,
      async fetch(url, request) {
        if (url.pathname === '/v1/config') {
          return new Response('{}');
        }
        if (request.method === 'POST') {
          const { updates } = parseIcebergJson(request.body);
          assert.deepEqual(
            updates.map((update) => update.action),
            ['add-encryption-key', 'set-statistics'],
          );
          metadata = {
            ...metadata,
            statistics: [updates[1].statistics],
            'encryption-keys': [
              ...metadata['encryption-keys'],
              updates[0]['encryption-key'],
            ],
          };
        }
        return new Response(
          stringifyIcebergJson({
            metadata,
            'metadata-location': table.metadataLocation,
          }),
        );
      },
    });
    const committed = await catalog.writeTableStatistics(
      { namespace: ['default'], name: 'table' },
      blobs,
      { encryption, encrypt: true },
    );
    const readOnly = IcebergTable.fromMetadataJson(
      stringifyIcebergJson(committed.metadata),
      committed.metadataLocation,
    );
    assert.deepEqual(
      await (await readOnly.readTableStatistics({ encryption })).readBlob(0),
      data,
    );
  },
);

test(
  'round-trips Puffin blobs and reads selected ranges with an LZ4 footer',
  async () => {
    const data = Buffer.from('repeat across LZ4 blocks\n'.repeat(6000));
    const plain = Buffer.from('uncompressed metadata');
    const input = [blob(data, 'lz4'), blob(data, 'zstd'), blob(plain)];
    const encoded = encodePuffin(input, {
      compressFooter: true,
      properties: { application: 'local' },
    });
    const reads = [];
    const file = await openPuffin(
      {
        size: encoded.bytes.length,
        async read(offset, length) {
          reads.push([offset, length]);
          return encoded.bytes.subarray(offset, offset + length);
        },
      },
      { footerSize: encoded.footerSize },
    );
    assert.equal(file.properties.application, 'local');
    assert.equal(
      file.properties['created-by'],
      `${packageJson.name} version ${packageJson.version}`,
    );
    const custom = encodePuffin(input, {
      properties: { 'created-by': 'engine version 1' },
    });
    assert.equal(
      (await openPuffin(custom.bytes)).properties['created-by'],
      'engine version 1',
    );
    assert.deepEqual(file.blobs, encoded.blobs);
    assert.equal(reads.length, 3);
    assert.deepEqual(await file.readBlob(1), data);
    assert.deepEqual(reads.at(-1), [
      Number(file.blobs[1].offset),
      Number(file.blobs[1].length),
    ]);
    assert.deepEqual(await file.readBlob(0), data);
    assert.deepEqual(await file.readBlob(2), plain);
    const bounded = await openPuffin(encoded.bytes, { maxDecodedBytes: 2048 });
    await assert.rejects(bounded.readBlob(1), /decoded size limit/);
    await assert.rejects(
      openPuffin(encoded.bytes, { footerSize: encoded.footerSize + 1n }),
      /footer size/,
    );
  },
);

test('shares the Puffin range budget across concurrent blob reads', async (
) => {
  const data = Buffer.alloc(2048, 7);
  const { bytes } = encodePuffin([blob(data), blob(data)]);
  let active = 0;
  let peak = 0;
  const puffin = await openPuffin({
    size: bytes.length,
    async read(offset, length) {
      active += length;
      peak = Math.max(peak, active);
      await nextTick();
      try {
        return new Uint8Array(bytes.buffer, bytes.byteOffset + offset, length);
      } finally {
        active -= length;
      }
    },
  }, { readLimits: { inFlightReadBytes: data.length } });
  const read = await Promise.all([puffin.readBlob(0), puffin.readBlob(1)]);
  assert.deepEqual(read, [data, data]);
  assert.equal(peak, data.length);
  assert.equal(active, 0);
});

test('bounds Puffin footers and blobs independently', async () => {
  const data = Buffer.alloc(1_024, 7);
  const { bytes, blobs, footerSize } = encodePuffin([
    blob(data), blob(data, 'lz4'), blob(data, 'zstd'),
  ]);
  const reads = [];
  const source = {
    size: bytes.length,
    async read(offset, length) {
      reads.push([offset, length]);
      return bytes.subarray(offset, offset + length);
    },
  };
  const footerBytes = Number(footerSize) - 16;
  await assert.rejects(
    openPuffin(source, { readLimits: { puffinFooterBytes: footerBytes - 1 } }),
    { icebergCode: 'DATA_SIZE_LIMIT', limitName: 'puffinFooterBytes',
      message: /Puffin footer size/ },
  );
  assert.equal(reads.length, 2);
  const allowed = await openPuffin(source, {
    readLimits: {
      puffinFooterBytes: footerBytes, puffinBlobBytes: data.length,
    },
  });
  for (const index of blobs.keys()) {
    assert.deepEqual(await allowed.readBlob(index), data);
  }
  const smaller = await openPuffin(source, {
    readLimits: { puffinBlobBytes: data.length - 1 },
  });
  reads.length = 0;
  await assert.rejects(smaller.readBlob(0), { icebergCode: 'DATA_SIZE_LIMIT' });
  assert.deepEqual(reads, []);
  for (const index of [1, 2]) {
    await assert.rejects(smaller.readBlob(index), {
      icebergCode: 'DATA_SIZE_LIMIT',
      limitName: 'puffinBlobBytes',
      message: /Puffin blob decoded size/,
    });
  }
});

test('reports corrupt Puffin footer metadata', async () => {
  for (const firstByte of [0xff, 0x21]) {
    const { bytes } = encodePuffin([]);
    bytes[8] = firstByte;
    await assert.rejects(openPuffin(bytes), { icebergCode: 'CORRUPT_DATA' });
  }
});

test('reports a truncated Roaring run as corrupt data', () => {
  const bytes = Buffer.alloc(33);
  bytes.writeUInt32BE(bytes.length - 8);
  bytes.writeUInt32BE(0xd1d33964, 4);
  bytes.writeBigUInt64LE(1n, 8);
  bytes.writeUInt32LE(12347, 20);
  bytes[24] = 1;
  bytes.writeUInt32BE(crc32(bytes.subarray(4, -4)), 29);
  assert.throws(() => decodeDeletionVector(bytes), {
    icebergCode: 'CORRUPT_DATA',
    message: /Truncated Roaring runs/,
  });
});

test('reads liblz4 blobs and footers with block and content checksums', async () => {
  const bytes = await readFile(
    new URL('./fixtures/lz4.puffin', import.meta.url),
  );
  const puffin = await openPuffin(bytes);
  assert.equal(puffin.blobs[0].type, 'example');
  assert.equal(puffin.blobs[0]['compression-codec'], 'lz4');
  const payload = await puffin.readBlob(0);
  assert.equal(payload.length, 140_800);
  assert.deepEqual(payload, Buffer.alloc(payload.length, 'iceberg'));
});

test('rejects Puffin footer flags and blob ranges that overlap', async () => {
  const encoded = encodePuffin([blob(Buffer.of(1))]);
  const flags = Buffer.from(encoded.bytes);
  flags[flags.length - 8] = 2;
  await assert.rejects(openPuffin(flags), /footer flags/);
  const payload = Buffer.from(
    stringifyIcebergJson({ blobs: [encoded.blobs[0], encoded.blobs[0]] }),
  );
  const tail = Buffer.alloc(12);
  tail.writeInt32LE(payload.length);
  tail.write('PFA1', 8);
  const overlapping = Buffer.concat([
    encoded.bytes.subarray(0, 5),
    Buffer.from('PFA1'),
    payload,
    tail,
  ]);
  await assert.rejects(openPuffin(overlapping), /Overlapping Puffin blobs/);
});

test(
  'writes one Zstandard frame for a Puffin blob larger than a codec output chunk',
  async () => {
    const data = randomBytes(48 * 1024);
    const { bytes } = encodePuffin([blob(data, 'zstd')]);
    assert.deepEqual(await (await openPuffin(bytes)).readBlob(0), data);
  },
);

test(
  'registers one statistics file per snapshot and supports range-only access',
  async (t) => {
    const dir = await mkdtemp(join(tmpdir(), 'iceberg-table-puffin-'));
    t.after(() => rm(dir, { recursive: true, force: true }));
    const schema = {
      type: 'struct',
      'schema-id': 0,
      fields: [{ id: 1, name: 'id', type: 'long', required: true }],
    };
    let table = await LocalTable.create(dir, schema, { formatVersion: 3 });
    table = await table.append([{ id: 1n }]);
    const first = table.metadata['current-snapshot-id'];
    const stats = {
      type: 'example-statistics-v1',
      fields: [1],
      data: Buffer.from('first'),
      'compression-codec': 'zstd',
    };
    table = await table.writeTableStatistics([stats]);
    table = await table.append([{ id: 2n }]);
    assert.equal(await table.readTableStatistics(), undefined);
    table = await table.writeTableStatistics(
      [{ ...stats, data: Buffer.from('second') }],
      { compressFooter: true },
    );
    assert.equal(table.metadata.statistics.length, 2);
    const path = table.metadata.statistics.at(-1)['statistics-path'];
    const readOnly = await IcebergTable.fromMetadata(table.metadataLocation, {
      read(location) {
        assert.notEqual(location, path);
        return localFileIO.read(location);
      },
      readRange: localFileIO.readRange,
    });
    const file = await readOnly.readTableStatistics();
    assert.equal((await file.readBlob(0)).toString(), 'second');
    assert.equal(
      file.blobs[0]['snapshot-id'],
      table.metadata['current-snapshot-id'],
    );
    assert.equal(
      (
        await (
          await readOnly.readTableStatistics({ snapshotId: first })
        ).readBlob(0)
      ).toString(),
      'first',
    );
  },
);

test('preserves multiple and unusable Puffin registrations during ordinary I/O',
  async (t) => {
    const dir = await mkdtemp(join(tmpdir(), 'iceberg-optional-puffin-'));
    t.after(() => rm(dir, { recursive: true, force: true }));
    const schema = {
      type: 'struct', 'schema-id': 0,
      fields: [{ id: 1, name: 'id', type: 'int', required: true }],
    };
    let table = await LocalTable.create(dir, schema, { formatVersion: 3 });
    table = await table.append([{ id: 1 }]);
    const input = (value) => ({
      type: 'example-statistics-v1', fields: [1], data: Buffer.from(value),
    });
    table = await table.writeTableStatistics([input('first')]);
    const [first] = table.metadata.statistics;
    table = await table.writeTableStatistics([input('second')]);
    const metadata = structuredClone(table.metadata);
    const [second] = metadata.statistics;
    const bad = {
      ...first,
      'statistics-path': first['statistics-path'] + '-invalid',
      'file-footer-size-in-bytes': 1n,
    };
    metadata.statistics = [first, bad, null, second];
    await writeFile(
      new URL(table.metadataLocation), stringifyIcebergJson(metadata),
    );
    table = await LocalTable.open(dir);
    assert.deepEqual(await Array.fromAsync(table.scan()), [{ id: 1 }]);
    const defaultFile = await table.readTableStatistics();
    const secondFile = await table.readTableStatistics({
      path: second['statistics-path'],
    });
    assert.equal((await defaultFile.readBlob(0)).toString(), 'first');
    assert.equal((await secondFile.readBlob(0)).toString(), 'second');
    await assert.rejects(
      table.readTableStatistics({ path: bad['statistics-path'] }),
      { icebergCode: 'INVALID_METADATA' },
    );
    table = await table.updateProperties({ owner: 'example' });
    assert.equal(
      stringifyIcebergJson(table.metadata.statistics),
      stringifyIcebergJson([first, bad, null, second]),
    );
  },
);

test(
  'reads AES-GCM Puffin statistics and rejects an invalid authentication tag',
  async (t) => {
    const dir = await mkdtemp(join(tmpdir(), 'iceberg-encrypted-puffin-'));
    t.after(() => rm(dir, { recursive: true, force: true }));
    const schema = {
      type: 'struct',
      'schema-id': 0,
      fields: [{ id: 1, name: 'id', type: 'long', required: true }],
    };
    let table = await LocalTable.create(dir, schema, { formatVersion: 3 });
    table = await table.append([{ id: 1n }]);
    const payload = Buffer.alloc(2 * 1024 * 1024, 41);
    const encoded = encodePuffin([blob(payload)]);
    const { bytes, keyMetadata } = sealFile(encoded.bytes, { keyLength: 16 });
    const metadata = structuredClone(table.metadata);
    const path = 'file:///encrypted-statistics.puffin';
    metadata.statistics = [
      {
        'snapshot-id': metadata['current-snapshot-id'],
        'statistics-path': path,
        'file-size-in-bytes': BigInt(bytes.length),
        'file-footer-size-in-bytes': encoded.footerSize,
        'blob-metadata': encoded.blobs,
        'key-metadata': keyMetadata.toString('base64'),
      },
    ];
    const ranged = IcebergTable.fromMetadataJson(
      stringifyIcebergJson(metadata),
      table.metadataLocation,
      {
        async read() {
          assert.fail('Unexpected full-file read');
        },
        async size() {
          return BigInt(bytes.length);
        },
        async readRange(location, offset, length) {
          assert.equal(location, path);
          return bytes.subarray(Number(offset), Number(offset) + length);
        },
      },
    );
    const file = await ranged.readTableStatistics();
    assert.deepEqual(await file.readBlob(0), payload);
    bytes[bytes.length - 1] ^= 1;
    await assert.rejects(
      ranged.readTableStatistics(),
      /AES-GCM authentication failed/,
    );
  },
);

test(
  'computes distinct-value sketches by field ID across deletes and schema evolution',
  async (t) => {
    const dir = await mkdtemp(join(tmpdir(), 'iceberg-distinct-puffin-'));
    t.after(() => rm(dir, { recursive: true, force: true }));
    const id = { id: 1, name: 'id', type: 'long', required: true };
    const code = { id: 3, name: 'code', type: 'string', required: false };
    const info = {
      id: 2,
      name: 'info',
      type: { type: 'struct', fields: [code] },
      required: false,
    };
    const absent = { id: 4, name: 'absent', type: 'binary', required: false };
    const schema = {
      type: 'struct',
      'schema-id': 0,
      fields: [id, info, absent],
    };
    let table = await LocalTable.create(dir, schema, { formatVersion: 3 });
    assert.deepEqual(await table.computeDistinctValueStatistics([1]), []);
    table = await table.append([
      { id: 1n, info: { code: 'north' } },
      { id: 1n, info: { code: 'west' } },
      { id: 2n, info: { code: 'north' } },
      { id: 3n, info: null },
    ]);
    const original = table.metadata['current-snapshot-id'];
    table = await table.updateSchema({
      ...schema,
      fields: [
        id,
        {
          ...info,
          type: { type: 'struct', fields: [{ ...code, name: 'region' }] },
        },
        absent,
      ],
    });
    table = await table.deleteWhere({ op: 'eq', column: 'id', value: 1n });
    const current = table.metadata['current-snapshot-id'];
    const blobs = await table.computeDistinctValueStatistics([3, 1, 4]);
    assert.deepEqual(
      blobs.map((blob) => [
        blob.fields[0],
        blob['snapshot-id'],
        blob.properties.ndv,
      ]),
      [
        [3, current, '1'],
        [1, current, '2'],
        [4, current, '0'],
      ],
    );
    assert.deepEqual(blobs[2].data, Buffer.from('01030300001e0000', 'hex'));
    await assert.rejects(
      table.computeDistinctValueStatistics([1, 1]),
      /Duplicate statistics field ID/,
    );
    await assert.rejects(
      table.computeDistinctValueStatistics([2]),
      /No primitive statistics field/,
    );

    table = await table.writeDistinctValueStatistics([3, 1], {
      snapshotId: original,
    });
    assert.equal(table.metadata['current-snapshot-id'], current);
    assert.equal(await table.readTableStatistics(), undefined);
    const historical = await table.readTableStatistics({
      snapshotId: original,
    });
    assert.deepEqual(
      historical.blobs.map((blob) => [
        blob.fields[0],
        blob['snapshot-id'],
        blob.properties.ndv,
      ]),
      [
        [3, original, '2'],
        [1, original, '3'],
      ],
    );
    table = await table.writeDistinctValueStatistics([3, 1, 4]);
    const reader = await table.readTableStatistics();
    assert.deepEqual(await reader.readBlob(2), blobs[2].data);
  },
);
