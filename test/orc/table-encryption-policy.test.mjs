import assert from 'node:assert/strict';
import { test } from 'node:test';
import {
  assertExternalDataFilesAllowed,
  orcPrivateFields,
  orcTablePolicy,
  orcTableWriteEncryption,
  sameOrcTablePolicy,
} from '../../dist/orc/table-encryption.js';

const property = 'write.orc.column-encryption';
const key = (overrides = {}) => ({
  fieldId: 1,
  name: 'secret',
  version: 1,
  algorithm: 'aes-128-ctr',
  ...overrides,
});
const table = (value) => ({
  properties: { [property]: JSON.stringify(value) },
});
const schema = {
  fields: [{ id: 1, name: 'secret', type: 'string' }],
};
const options = (bytes = 1) => ({
  generateKey: async () => ({
    key: Buffer.alloc(16, bytes),
    encryptedKey: Buffer.of(bytes),
  }),
});

test('validates ORC table encryption policies and compares their meaning', () => {
  assert.equal(orcTablePolicy({}), undefined);
  for (const provider of [0, 1, 2, 3, 4]) {
    assert.deepEqual(
      orcTablePolicy(table({ provider, keys: [key()] })),
      { provider, keys: [key()] },
    );
  }
  assert.deepEqual(
    orcTablePolicy(table({
      provider: 4,
      keys: [key({ algorithm: 'aes-256-ctr' })],
    })),
    { provider: 4, keys: [key({ algorithm: 'aes-256-ctr' })] },
  );
  assert.throws(
    () => orcTablePolicy(table({ provider: 5, keys: [key()] })),
    { icebergCode: 'INVALID_METADATA' },
  );
  assert.throws(
    () => orcTablePolicy(table({ provider: 0, keys: [] })),
    { icebergCode: 'INVALID_METADATA' },
  );
  assert.throws(
    () => orcTablePolicy(table({
      provider: 0,
      keys: [key({ algorithm: 'aes-192-ctr' })],
    })),
    { icebergCode: 'INVALID_METADATA' },
  );

  const left = table({ provider: 0, keys: [key(), key({ fieldId: 2 })] });
  const sameMeaning = {
    properties: {
      [property]: JSON.stringify(
        { provider: 0, keys: [key({ fieldId: 2 }), key()] },
        null,
        2,
      ),
    },
  };
  assert.equal(sameOrcTablePolicy(left, left), true);
  assert.equal(sameOrcTablePolicy(left, sameMeaning), true);
  assert.equal(sameOrcTablePolicy(left, table({
    provider: 1,
    keys: [key(), key({ fieldId: 2 })],
  })), false);
  assert.equal(sameOrcTablePolicy(left, {}), false);
  assert.equal(sameOrcTablePolicy({}, {}), true);
  assert.doesNotThrow(() => assertExternalDataFilesAllowed({}));
  assert.throws(
    () => assertExternalDataFilesAllowed(table({ provider: 0, keys: [key()] })),
    { icebergCode: 'INVALID_OPERATION' },
  );
});

test('tracks private nested and file fields for ORC encryption', () => {
  const nestedSchema = {
    fields: [
      {
        id: 100,
        name: 'nested',
        type: {
          type: 'struct',
          fields: [
            {
              id: 101,
              name: 'items',
              type: {
                type: 'list',
                'element-id': 102,
                element: {
                  type: 'map',
                  'key-id': 103,
                  key: 'string',
                  'value-id': 104,
                  value: {
                    type: 'struct',
                    fields: [{ id: 105, name: 'blob', type: 'file' }],
                  },
                },
              },
            },
            { id: 120, name: 'leaf', type: 'string' },
            { id: 130, name: 'directFile', type: 'file' },
          ],
        },
      },
      { id: 200, name: 'other', type: 'string' },
    ],
  };
  const nested = orcPrivateFields(nestedSchema, [key({ fieldId: 100 })]);
  for (const id of [100, 101, 102, 103, 104, 105, 120, 130]) {
    assert.equal(nested.has(id), true);
  }
  for (const id of [
    106, 107, 108, 109, 110, 111, 131, 132, 133, 134, 135, 136,
  ]) {
    assert.equal(nested.has(id), true);
  }
  assert.deepEqual(
    [...orcPrivateFields(nestedSchema, [key({ fieldId: 200 })])],
    [200],
  );
  assert.throws(
    () => orcPrivateFields(nestedSchema, [key({ fieldId: 999 })]),
    { icebergCode: 'INVALID_METADATA' },
  );
});

test('requires valid table encryption options and protects partition values', async () => {
  assert.equal(orcTableWriteEncryption({}, schema, { fields: [] }), undefined);
  assert.throws(
    () => orcTableWriteEncryption(
      {}, schema, { fields: [] }, { keys: [key()] },
    ),
    { icebergCode: 'ENCRYPTION_FAILED' },
  );
  assert.throws(
    () => orcTableWriteEncryption({}, schema, { fields: [] }, options()),
    { icebergCode: 'INVALID_ARGUMENT' },
  );

  const policy = table({ provider: 0, keys: [key()] });
  assert.throws(
    () => orcTableWriteEncryption(policy, schema, { fields: [] }, {
      ...options(),
      provider: 1,
      keys: [key()],
    }),
    { icebergCode: 'ENCRYPTION_FAILED' },
  );
  assert.throws(
    () => orcTableWriteEncryption(policy, schema, { fields: [] }, {
      ...options(),
      provider: 0,
      keys: [key({ version: 2 })],
    }),
    { icebergCode: 'ENCRYPTION_FAILED' },
  );
  assert.throws(
    () => orcTableWriteEncryption(policy, schema, {
      fields: [{ transform: 'identity', 'source-id': 1 }],
    }, options()),
    { icebergCode: 'INVALID_OPERATION' },
  );
  assert.doesNotThrow(() => orcTableWriteEncryption(policy, schema, {
    fields: [{ transform: 'void', 'source-id': 1 }],
  }, options()));

  const write = orcTableWriteEncryption(
    policy, schema, { fields: [] }, options(),
  );
  assert.equal(write.privateFields.has(1), true);
  await write.keys.generateKey({});
  await assert.rejects(
    write.keys.generateKey({}),
    { icebergCode: 'ENCRYPTION_FAILED' },
  );

  const withoutPolicy = orcTableWriteEncryption({}, schema, { fields: [] }, {
    ...options(),
    keys: [key()],
  });
  assert.ok(withoutPolicy);
});
