import assert from 'node:assert/strict';
import { randomBytes } from 'node:crypto';
import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { test } from 'node:test';
import {
  createAliyunKeyManagementClient,
  createAwsKeyManagementClient,
  createAzureKeyManagementClient,
  createGcpKeyManagementClient,
} from '../../dist/entrypoints/encryption.js';
import { LocalTable } from '../../dist/entrypoints/table.js';
import {
  fixtureEncryption,
  fixtureMasterKeyId,
} from './encryption-fixture.mjs';

test(
  'AWS KMS generates and unwraps a table key and supports an encrypt-only mode',
  async (t) => {
    const requests = [];
    const client = {
      async generateDataKey(input) {
        requests.push(['generate', input]);
        const plaintext = randomBytes(input.NumberOfBytes);
        return {
          Plaintext: plaintext,
          CiphertextBlob: fixtureEncryption.wrapKey(plaintext, input.KeyId),
        };
      },
      async encrypt(input) {
        requests.push(['encrypt', input]);
        return {
          CiphertextBlob: fixtureEncryption.wrapKey(
            input.Plaintext,
            input.KeyId,
          ),
        };
      },
      async decrypt(input) {
        requests.push(['decrypt', input]);
        return {
          Plaintext: fixtureEncryption.unwrapKey(
            input.CiphertextBlob,
            input.KeyId,
          ),
        };
      },
    };
    const dir = await mkdtemp(join(tmpdir(), 'iceberg-kms-'));
    t.after(() => rm(dir, { recursive: true, force: true }));
    const schema = {
      type: 'struct',
      'schema-id': 0,
      fields: [{ id: 1, name: 'id', type: 'int', required: true }],
    };
    const table = await LocalTable.create(dir, schema, {
      formatVersion: 3,
      properties: {
        'encryption.key-id': fixtureMasterKeyId,
        'encryption.data-key-length': '24',
      },
    });
    const encryption = createAwsKeyManagementClient(client);
    const invalid = {
      ...encryption,
      async generateKey() {
        return { key: Buffer.alloc(16), wrapped: Buffer.of(1) };
      },
    };
    await assert.rejects(
      table.append([{ id: 7 }], { encryption: invalid }),
      /invalid generated key/,
    );
    const written = await table.append([{ id: 7 }], { encryption });
    assert.deepEqual(requests, [
      ['generate', { KeyId: fixtureMasterKeyId, NumberOfBytes: 24 }],
    ]);
    assert.deepEqual(await Array.fromAsync(written.scan({ encryption })), [
      { id: 7 },
    ]);
    assert.equal(requests[1][0], 'decrypt');
    assert.equal(requests[1][1].EncryptionAlgorithm, 'SYMMETRIC_DEFAULT');

    const wrapOnly = createAwsKeyManagementClient(client, {
      generateDataKey: false,
    });
    assert.equal(wrapOnly.generateKey, undefined);
    const original = Buffer.alloc(16, 1);
    const wrapped = await wrapOnly.wrapKey(original, fixtureMasterKeyId);
    assert.deepEqual(
      await wrapOnly.unwrapKey(wrapped, fixtureMasterKeyId),
      original,
    );
    assert.deepEqual(
      requests.slice(-2).map(([method]) => method),
      ['encrypt', 'decrypt'],
    );
  },
);

test(
  'Google Cloud KMS accepts byte and Base64 SDK responses and forwards the resource ID',
  async () => {
    const resource =
      'projects/test/locations/global/keyRings/test/cryptoKeys/wrapping';
    const wrapped = Buffer.of(0, 1, 255);
    const key = Buffer.alloc(16, 1);
    const client = createGcpKeyManagementClient({
      async encrypt(request) {
        assert.deepEqual(request, { name: resource, plaintext: key });
        return [{ ciphertext: wrapped.toString('base64') }];
      },
      async decrypt(request) {
        assert.deepEqual(request, { name: resource, ciphertext: wrapped });
        return [{ plaintext: key }];
      },
    });
    assert.deepEqual(await client.wrapKey(key, resource), wrapped);
    assert.deepEqual(await client.unwrapKey(wrapped, resource), key);
    const broken = createGcpKeyManagementClient({
      async encrypt() {
        return [{ ciphertext: '>>??' }];
      },
    });
    await assert.rejects(broken.wrapKey(key, resource), /invalid ciphertext/);
  },
);

test('Azure Key Vault resolves each key and defaults to RSA-OAEP-256', async () => {
  const calls = [];
  const keyId = 'https://vault.example/keys/wrapping/1';
  const key = Buffer.alloc(16);
  const wrapped = Buffer.of(0, 1, 255);
  const encryption = createAzureKeyManagementClient((id) => {
    assert.equal(id, keyId);
    return {
      async wrapKey(algorithm, bytes) {
        calls.push([algorithm, bytes]);
        return { result: wrapped };
      },
      async unwrapKey(algorithm, bytes) {
        calls.push([algorithm, bytes]);
        return { result: key };
      },
    };
  });
  assert.deepEqual(await encryption.wrapKey(key, keyId), wrapped);
  assert.deepEqual(await encryption.unwrapKey(wrapped, keyId), key);
  assert.deepEqual(calls, [
    ['RSA-OAEP-256', key],
    ['RSA-OAEP-256', wrapped],
  ]);
});

test('Aliyun KMS uses SDK models and verifies the wrapping key ID', async () => {
  class Request {
    constructor(fields) {
      Object.assign(this, fields);
    }
  }
  const keyId = 'key-123';
  const arn = 'acs:kms:us-west-1:123:key/key-123';
  const key = Buffer.alloc(16, 5);
  const wrapped = Buffer.of(0, 1, 255);
  const encryption = createAliyunKeyManagementClient({
    async encrypt(request) {
      assert.ok(request instanceof Request);
      assert.equal(request.keyId, arn);
      assert.equal(request.plaintext, key.toString('base64'));
      return { body: { ciphertextBlob: wrapped.toString('base64') } };
    },
    async decrypt(request) {
      assert.deepEqual(request, new Request({
        ciphertextBlob: wrapped.toString('base64'),
      }));
      return { body: { keyId, plaintext: key.toString('base64') } };
    },
  }, { EncryptRequest: Request, DecryptRequest: Request });
  assert.deepEqual(await encryption.wrapKey(key, arn), wrapped);
  for (const id of [keyId, arn, 'acs:kms:us-west-1:123:alias/wrapping']) {
    assert.deepEqual(await encryption.unwrapKey(wrapped, id), key);
  }
  await assert.rejects(encryption.unwrapKey(wrapped, 'key-other'), {
    icebergCode: 'INVALID_RESPONSE',
  });
});
