import assert from 'node:assert/strict';
import { test } from 'node:test';
import {
  encodeFileKey,
  openBlock,
  parseFileKey,
  unwrapSnapshotKey,
  wrapSnapshotKey,
} from '../../dist/encryption/index.js';

const masterKeyId = 'master-key';
const writer = (kms = {}) => ({
  masterKeyId,
  keyLength: 16,
  kms: {
    async wrapKey(key) {
      return Buffer.from(key);
    },
    async unwrapKey(wrapped) {
      return Buffer.from(wrapped);
    },
    ...kms,
  },
});

test('file key metadata supports current and legacy layouts', () => {
  for (const length of [16, 24, 32]) {
    const file = {
      key: Buffer.alloc(length, length),
      aad: Buffer.alloc(0),
      length: null,
    };
    assert.deepEqual(parseFileKey(encodeFileKey(file)), file);
  }

  const key = Buffer.alloc(16, 7);
  const legacy = Buffer.concat([
    Buffer.of(1, key.length * 2), key, Buffer.of(0),
  ]);
  assert.deepEqual(parseFileKey(legacy), {
    key,
    aad: Buffer.alloc(0),
    length: null,
  });

  assert.throws(() => parseFileKey(Buffer.of(2)), {
    icebergCode: 'UNSUPPORTED_FEATURE',
  });
  assert.throws(
    () => parseFileKey(encodeFileKey({
      key: Buffer.alloc(15), aad: Buffer.alloc(0), length: null,
    })),
    { icebergCode: 'ENCRYPTION_FAILED' },
  );
  assert.throws(
    () => parseFileKey(encodeFileKey({
      key, aad: Buffer.alloc(0), length: -1n,
    })),
    { icebergCode: 'INVALID_METADATA' },
  );
});

test('AES-GCM opening rejects truncated blocks and invalid keys', () => {
  assert.throws(
    () => openBlock(Buffer.alloc(0), Buffer.alloc(16), Buffer.alloc(0), 'file'),
    { icebergCode: 'CORRUPT_DATA' },
  );
  assert.throws(
    () => openBlock(Buffer.alloc(28), 'invalid', Buffer.alloc(0), 'file'),
    { icebergCode: 'ENCRYPTION_FAILED' },
  );
});

test('snapshot keys can be wrapped, reused, and unwrapped', async () => {
  const dataKey = Buffer.alloc(16, 3);
  const fileKey = Buffer.from('file-key-metadata');
  let wraps = 0;
  const kms = writer({
    async wrapKey(key) {
      wraps++;
      return Buffer.from(key);
    },
  });

  const fresh = await wrapSnapshotKey({}, fileKey, kms);
  assert.equal(wraps, 1);
  assert.equal(fresh.added.length, 2);
  const metadata = {
    'encryption-keys': fresh.added,
    properties: { 'encryption.key-id': masterKeyId },
  };
  assert.deepEqual(
    await unwrapSnapshotKey(metadata, fresh.keyId, kms.kms),
    fileKey,
  );

  const previous = {
    'key-id': 'previous',
    'encrypted-by-id': masterKeyId,
    'encrypted-key-metadata': dataKey.toString('base64'),
    properties: { KEY_TIMESTAMP: String(Date.now()) },
  };
  const reused = await wrapSnapshotKey(
    { 'encryption-keys': [previous] },
    fileKey,
    kms,
  );
  assert.equal(wraps, 1);
  assert.equal(reused.added.length, 1);
  assert.deepEqual(
    await unwrapSnapshotKey({
      ...metadata,
      'encryption-keys': [previous, ...reused.added],
    }, reused.keyId, kms.kms),
    fileKey,
  );
});

test('snapshot key generation validates KMS output and key age', async () => {
  const validKey = Buffer.alloc(16, 9);
  const generated = writer({
    async generateKey(_master, length) {
      return { key: Buffer.alloc(length, 9), wrapped: Buffer.of(1) };
    },
  });
  const fresh = await wrapSnapshotKey({}, Buffer.of(1), generated);
  assert.equal(fresh.added.length, 2);

  const future = {
    'key-id': 'future',
    'encrypted-by-id': masterKeyId,
    'encrypted-key-metadata': validKey.toString('base64'),
    properties: { KEY_TIMESTAMP: String(Date.now() + 60_000) },
  };
  await wrapSnapshotKey(
    { 'encryption-keys': [future] }, Buffer.of(1), writer(),
  );

  const expired = {
    ...future,
    'key-id': 'expired',
    properties: {
      KEY_TIMESTAMP: String(Date.now() - 800 * 24 * 60 * 60 * 1000),
    },
  };
  await wrapSnapshotKey(
    { 'encryption-keys': [expired] }, Buffer.of(1), writer(),
  );
  await wrapSnapshotKey({
    'encryption-keys': [
      {
        ...future,
        'key-id': 'wrong-master',
        'encrypted-by-id': 'another-master',
      },
      {
        ...future,
        'key-id': 'invalid-timestamp',
        properties: { KEY_TIMESTAMP: 'invalid' },
      },
    ],
  }, Buffer.of(1), writer());

  await assert.rejects(
    wrapSnapshotKey({}, Buffer.of(1), writer({
      async generateKey() {
        return { key: Buffer.alloc(8), wrapped: Buffer.of(1) };
      },
    })),
    { icebergCode: 'INVALID_RESPONSE' },
  );
  await assert.rejects(
    wrapSnapshotKey({}, Buffer.of(1), writer({
      async wrapKey() {
        return Buffer.alloc(0);
      },
    })),
    { icebergCode: 'INVALID_RESPONSE' },
  );
});

test('snapshot key unwrap rejects missing options and bad chains', async () => {
  await assert.rejects(
    unwrapSnapshotKey({}, 'file-key'),
    { icebergCode: 'ENCRYPTION_FAILED' },
  );
  await assert.rejects(
    unwrapSnapshotKey({
      'encryption-keys': [
        { 'key-id': 'duplicate' },
        { 'key-id': 'duplicate' },
      ],
    }, 'file-key', writer().kms),
    { icebergCode: 'INVALID_METADATA' },
  );
  await assert.rejects(
    unwrapSnapshotKey(
      { properties: { 'encryption.key-id': masterKeyId } },
      'missing',
      writer().kms,
    ),
    { icebergCode: 'INVALID_METADATA' },
  );
  await assert.rejects(
    unwrapSnapshotKey({
      'encryption-keys': [{ 'key-id': 'file' }],
      properties: { 'encryption.key-id': masterKeyId },
    }, 'file', writer().kms),
    { icebergCode: 'INVALID_METADATA' },
  );
  await assert.rejects(
    unwrapSnapshotKey({
      'encryption-keys': [{ 'key-id': 'file', 'encrypted-by-id': 'missing' }],
      properties: { 'encryption.key-id': masterKeyId },
    }, 'file', writer().kms),
    { icebergCode: 'INVALID_METADATA' },
  );

  const wrapping = {
    'key-id': 'wrapping',
    'encrypted-by-id': masterKeyId,
    'encrypted-key-metadata': Buffer.alloc(16, 1).toString('base64'),
    properties: { KEY_TIMESTAMP: 'invalid' },
  };
  await assert.rejects(
    unwrapSnapshotKey({
      'encryption-keys': [
        wrapping,
        { 'key-id': 'file', 'encrypted-by-id': 'wrapping' },
      ],
      properties: { 'encryption.key-id': masterKeyId },
    }, 'file', writer().kms),
    { icebergCode: 'INVALID_METADATA' },
  );

  for (const wrappedMetadata of [undefined, '', 'Zh==']) {
    await assert.rejects(
      unwrapSnapshotKey({
        'encryption-keys': [
          {
            'key-id': 'wrapping',
            'encrypted-by-id': masterKeyId,
            'encrypted-key-metadata': wrappedMetadata,
            properties: { KEY_TIMESTAMP: '123' },
          },
          { 'key-id': 'file', 'encrypted-by-id': 'wrapping' },
        ],
        properties: { 'encryption.key-id': masterKeyId },
      }, 'file', writer().kms),
      { icebergCode: 'INVALID_METADATA' },
    );
  }
});
