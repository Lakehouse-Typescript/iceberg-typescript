import assert from 'node:assert/strict';
import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { test } from 'node:test';
import { LocalTable } from '../../dist/entrypoints/table.js';
import { localFileIO } from '../../dist/entrypoints/storage.js';
import {
  computeDistinctValueStatistics,
  readTableStatistics,
  readRegisteredTableStatistics,
  stageTableStatistics,
  statisticsKeysToAdd,
} from '../../dist/metrics/table-statistics.js';
import { sealFile } from '../../dist/encryption/index.js';
import { encodePuffin } from '../../dist/puffin/index.js';

const encryptedKey = (id, wrapped = 'wrapped', timestamp = '123') => ({
  'key-id': id,
  'encrypted-by-id': 'master',
  'encrypted-key-metadata': wrapped,
  properties: { KEY_TIMESTAMP: timestamp },
});

test('statistics encryption keys handle matches and conflicts', () => {
  const existing = encryptedKey('wrapping');
  const another = encryptedKey('another');

  assert.deepEqual(
    statisticsKeysToAdd({ 'encryption-keys': [existing] }, {
      keys: [another],
      wrappingKey: existing,
    }),
    [another],
  );

  assert.deepEqual(
    statisticsKeysToAdd({}, { keys: [existing], wrappingKey: existing }),
    [existing],
  );

  assert.deepEqual(
    statisticsKeysToAdd({ 'encryption-keys': [existing] }, {
      keys: [existing],
      wrappingKey: existing,
    }),
    [],
  );

  assert.throws(
    () => statisticsKeysToAdd({}, { wrappingKey: existing }),
    { icebergCode: 'ENCRYPTION_FAILED' },
  );
  assert.throws(
    () => statisticsKeysToAdd(
      { 'encryption-keys': [existing] },
      { wrappingKey: encryptedKey('wrapping', 'changed') },
    ),
    { icebergCode: 'ENCRYPTION_FAILED' },
  );
  assert.throws(
    () => statisticsKeysToAdd(
      { 'encryption-keys': [existing] },
      { keys: [encryptedKey('wrapping', 'changed')] },
    ),
    { icebergCode: 'INVALID_OPERATION' },
  );
});

test('registered statistics read files and validate metadata', async () => {
  const puffin = encodePuffin([{
    type: 'example-v1',
    fields: [1],
    'snapshot-id': 1n,
    'sequence-number': 1n,
    data: Buffer.of(7),
  }]);
  const descriptor = {
    'statistics-path': 'stats.puffin',
    'file-size-in-bytes': BigInt(puffin.bytes.length),
    'file-footer-size-in-bytes': puffin.footerSize,
  };
  let reads = 0;
  const io = {
    async read(path) {
      assert.equal(path, descriptor['statistics-path']);
      reads++;
      return puffin.bytes;
    },
  };

  const file = await readRegisteredTableStatistics(io, {}, descriptor, {
    signal: new AbortController().signal,
    maxDecodedBytes: 10,
    readLimits: { puffinBlobBytes: 10, puffinFooterBytes: 1024 },
  });
  assert.deepEqual(await file.readBlob(0), Buffer.of(7));
  assert.equal(reads, 1);

  await assert.rejects(
    readRegisteredTableStatistics(io, {}, {
      ...descriptor,
      'file-size-in-bytes': descriptor['file-size-in-bytes'] + 1n,
    }, {}),
    { icebergCode: 'CORRUPT_DATA' },
  );
  await assert.rejects(
    readRegisteredTableStatistics(io, {}, {
      ...descriptor,
      'key-metadata': '',
    }, {}),
    { icebergCode: 'INVALID_METADATA' },
  );
});

test('encrypted statistics use whole-file fallback reads', async () => {
  const puffin = encodePuffin([{
    type: 'example-v1',
    fields: [1],
    'snapshot-id': 1n,
    'sequence-number': 1n,
    data: Buffer.of(9),
  }]);
  const encrypted = sealFile(puffin.bytes, { keyLength: 16 });
  const descriptor = {
    'statistics-path': 'encrypted-stats.puffin',
    'file-size-in-bytes': BigInt(encrypted.bytes.length),
    'file-footer-size-in-bytes': puffin.footerSize,
    'key-metadata': Buffer.from(encrypted.keyMetadata).toString('base64'),
  };
  const controller = new AbortController();
  const file = await readRegisteredTableStatistics({
    async read(path, signal) {
      assert.equal(path, descriptor['statistics-path']);
      assert.equal(signal, controller.signal);
      return encrypted.bytes;
    },
  }, {}, descriptor, { signal: controller.signal });

  assert.deepEqual(await file.readBlob(0), Buffer.of(9));
});

test('distinct statistics scan nullable and spatial fields', async (t) => {
  const dir = await mkdtemp(join(tmpdir(), 'iceberg-statistics-branches-'));
  t.after(() => rm(dir, { recursive: true, force: true }));
  const schema = {
    type: 'struct',
    'schema-id': 0,
    fields: [
      { id: 1, name: 'id', type: 'int', required: true },
      { id: 2, name: 'label', type: 'string', required: false },
      { id: 3, name: 'shape', type: 'geometry', required: true },
    ],
  };
  const table = await LocalTable.create(dir, schema, { formatVersion: 3 });
  const point = Buffer.alloc(21);
  point[0] = 1;
  point.writeUInt32LE(1, 1);
  const written = await table.append([{ id: 1, label: null, shape: point }]);
  const metadata = {
    ...written.metadata,
    snapshots: written.metadata.snapshots.map((snapshot) => ({
      ...snapshot,
      'schema-id': undefined,
    })),
  };
  const stats = await computeDistinctValueStatistics(
    localFileIO,
    metadata,
    [2, 3],
    {
      encryption: { unwrapKey() { throw new Error('unexpected unwrap'); } },
      orc: { keyProvider() { throw new Error('unexpected ORC key'); } },
    },
  );
  assert.deepEqual(stats.map((blob) => blob.properties.ndv), ['0', '1']);
});

test('statistics staging handles empty and legacy inputs', async (t) => {
  const dir = await mkdtemp(join(tmpdir(), 'iceberg-statistics-stage-'));
  t.after(() => rm(dir, { recursive: true, force: true }));
  const schema = {
    type: 'struct',
    'schema-id': 0,
    fields: [{ id: 1, name: 'id', type: 'int', required: true }],
  };
  const table = await LocalTable.create(dir, schema, { formatVersion: 3 });
  const io = { async write() {} };
  const blob = { type: 'example-v1', fields: [1], data: Buffer.of(1) };

  assert.equal(
    await stageTableStatistics(io, table.metadata, dir, [blob], {}),
    undefined,
  );
  const written = await table.append([{ id: 1 }]);
  assert.equal(
    await stageTableStatistics(io, written.metadata, dir, [], {}),
    undefined,
  );
  const legacySnapshot = {
    ...written.metadata,
    snapshots: written.metadata.snapshots.map((snapshot) => ({
      ...snapshot,
      'sequence-number': undefined,
    })),
  };
  const staged = await stageTableStatistics(
    io, legacySnapshot, dir, [blob], {},
  );
  assert.equal(staged.file['blob-metadata'][0]['sequence-number'], 0n);
  await assert.rejects(
    stageTableStatistics(
      io, written.metadata, dir, [blob], { encrypt: true, encryption: {} },
    ),
    { icebergCode: 'UNSUPPORTED_FEATURE' },
  );
  assert.equal(
    await readTableStatistics(localFileIO, table.metadata), undefined,
  );
});

test(
  'distinct statistics default legacy sequences and reject unbounded types',
  async (t) => {
  const dir = await mkdtemp(join(tmpdir(), 'iceberg-legacy-statistics-'));
  t.after(() => rm(dir, { recursive: true, force: true }));
  const schema = {
    type: 'struct',
    'schema-id': 0,
    fields: [
      { id: 1, name: 'id', type: 'int', required: true },
      { id: 2, name: 'label', type: 'string', required: false },
    ],
  };
  let table = await LocalTable.create(join(dir, 'v1'), schema, {
    formatVersion: 1,
  });
  table = await table.append([{ id: 1, label: null }]);
  const [blob] = await computeDistinctValueStatistics(
    localFileIO, table.metadata, [1],
  );
  assert.equal(blob['sequence-number'], 0n);

  const unsupported = {
    'current-snapshot-id': 1n,
    'current-schema-id': 0,
    'format-version': 4,
    snapshots: [{ 'snapshot-id': 1n, 'schema-id': 0 }],
    schemas: [{
      'schema-id': 0,
      type: 'struct',
      fields: [{ id: 1, name: 'value', type: 'variant' }],
    }],
  };
  await assert.rejects(
    computeDistinctValueStatistics({}, unsupported, [1]),
    { icebergCode: 'UNSUPPORTED_FEATURE' },
  );
  },
);
