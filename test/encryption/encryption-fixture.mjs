import assert from 'node:assert/strict';
import { createCipheriv, createDecipheriv, randomBytes } from 'node:crypto';

export const fixtureMasterKeyId = 'java-encryption-fixture';

export const fixtureEncryption = {
  wrapKey(key, masterKeyId) {
    assert.equal(masterKeyId, fixtureMasterKeyId);
    const nonce = randomBytes(12);
    const cipher = createCipheriv('aes-128-gcm', Buffer.alloc(16), nonce);
    return Buffer.concat([
      nonce,
      cipher.update(key),
      cipher.final(),
      cipher.getAuthTag(),
    ]);
  },
  unwrapKey(ciphertext, masterKeyId) {
    assert.equal(masterKeyId, fixtureMasterKeyId);
    const decipher = createDecipheriv(
      'aes-128-gcm',
      Buffer.alloc(16),
      ciphertext.subarray(0, 12),
    );
    decipher.setAuthTag(ciphertext.subarray(-16));
    return Buffer.concat([
      decipher.update(ciphertext.subarray(12, -16)),
      decipher.final(),
    ]);
  },
};
