import assert from 'node:assert/strict';
import { randomBytes } from 'node:crypto';
import { mkdtemp, readFile, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { test } from 'node:test';
import { LocalTable } from '../../dist/entrypoints/table.js';
import { encodeEncryptedOrc } from '../../dist/entrypoints/orc.js';
import { decodeOrc } from '../../dist/orc/index.js';
import { orcLayout } from '../../dist/orc/read/file-tail.js';
import { Proto } from '../../dist/orc/wire.js';
import {
  define,
  field,
  properties,
  sorted,
  tableSchema,
} from './write-fixture.mjs';

test(
  'writes native ORC column encryption with masked subtrees and independently wrapped keys',
  async () => {
    const id = field(1, 'id', 'long', true);
    const schema = define([
      id,
      field(2, 'message', 'string', true),
      field(3, 'details', {
        type: 'struct',
        fields: [field(4, 'note', 'string'), field(5, 'code', 'long')],
      }),
    ]);
    const rows = [
      {
        id: 1n,
        message: 'unmasked-message-one',
        details: { note: 'unmasked-private-note', code: 99n },
      },
      { id: 2n, message: 'unmasked-message-two', details: null },
    ];
    const keys = [
      { fieldId: 2, name: 'message', version: 1, algorithm: 'aes-128-ctr' },
      { fieldId: 3, name: 'details', version: 1, algorithm: 'aes-256-ctr' },
    ];
    const localKeys = new Map();
    const requests = [];
    const { bytes, splitOffsets } = await encodeEncryptedOrc(
      schema,
      rows,
      {
        provider: 0,
        keys,
        async generateKey(request) {
          requests.push([request.fieldId, request.purpose]);
          const key = randomBytes(
            request.algorithm === 'aes-128-ctr' ? 16 : 32,
          );
          const encryptedKey = randomBytes(32);
          localKeys.set(encryptedKey.toString('hex'), key);
          return { key, encryptedKey };
        },
      },
      {
        'write.orc.compression-codec': 'none',
        'write.orc.stripe-size-bytes': '64',
      },
    );
    assert.equal(splitOffsets.length, 2);
    assert.deepEqual(requests, [
      [2, 'data'],
      [2, 'footer'],
      [3, 'data'],
      [3, 'footer'],
    ]);
    assert.ok(!bytes.includes(Buffer.from('unmasked-')));
    const { footerOffset, footerLength, metadataOffset } = orcLayout(
      bytes, bytes.length,
    );
    const footer = new Proto(bytes.subarray(
      footerOffset, footerOffset + footerLength,
    ));
    assert.ok(footer.messages(7)[1].has(2));
    assert.ok(!footer.messages(7)[5].has(2));
    const metadata = new Proto(bytes.subarray(metadataOffset, footerOffset));
    for (const stripe of metadata.messages(1)) {
      assert.ok(stripe.messages(1)[1].has(2));
      assert.ok(!stripe.messages(1)[5].has(2));
    }

    assert.deepEqual(
      [...decodeOrc(bytes, define([id]))],
      [{ id: 1n }, { id: 2n }],
    );
    assert.throws(
      () => [...decodeOrc(bytes, schema)],
      /requires an encryption key/,
    );
    assert.deepEqual(
      [...decodeOrc(bytes, schema, { orc: { missingKey: 'masked' } })],
      rows.map(({ id }) => ({ id, message: null, details: null })),
    );
    const keyProvider = ({ encryptedKey }) =>
      localKeys.get(Buffer.from(encryptedKey).toString('hex'));
    assert.deepEqual(
      [...decodeOrc(bytes, schema, { orc: { keyProvider } })],
      rows,
    );
    const orcPruning = {
      fieldIds: new Set([5]),
      mightMatch({ upperBounds }) {
        const upper = upperBounds.get(5);
        return upper === undefined ||
          Buffer.from(upper).readBigInt64LE() > 99n;
      },
      onSkip() {},
    };
    assert.deepEqual(
      [...decodeOrc(bytes, schema, { orcPruning, orc: { keyProvider } })],
      [rows[1]],
    );
    assert.deepEqual(
      [...decodeOrc(bytes, schema, {
        orcPruning, orc: { missingKey: 'masked' },
      })],
      rows.map(({ id }) => ({ id, message: null, details: null })),
    );
    await assert.rejects(
      encodeEncryptedOrc(schema, rows, {
        provider: 0,
        keys: [keys[0]],
        generateKey: () => ({
          key: Buffer.alloc(16),
          encryptedKey: Buffer.of(1),
        }),
      }),
      /reused a local key/,
    );
  },
);

test(
  'applies native ORC table encryption through file rolling and maintenance without publishing private metrics',
  async (t) => {
    const dir = await mkdtemp(join(tmpdir(), 'iceberg-orc-policy-'));
    t.after(() => rm(dir, { recursive: true, force: true }));
    const keys = [
      { fieldId: 3, name: 'message', version: 1, algorithm: 'aes-128-ctr' },
    ];
    const localKeys = new Map();
    const orcEncryption = {
      generateKey() {
        const key = randomBytes(16);
        const encryptedKey = randomBytes(32);
        localKeys.set(encryptedKey.toString('hex'), key);
        return { key, encryptedKey };
      },
    };
    const orc = {
      keyProvider: ({ encryptedKey }) =>
        localKeys.get(Buffer.from(encryptedKey).toString('hex')),
    };
    const options = { orcEncryption, orc };
    const rows = [
      { id: 1n, region: 'west', message: 'private-one' },
      { id: 2n, region: 'east', message: 'private-two' },
    ];
    let table = await LocalTable.create(dir, tableSchema, {
      formatVersion: 4,
      properties: {
        'write.orc.column-encryption': JSON.stringify({ provider: 0, keys }),
        'write.orc.compression-codec': 'none',
      },
    });
    await assert.rejects(
      table.append(rows),
      /requires orcEncryption.generateKey/,
    );
    await assert.rejects(
      table.append(rows, { ...options, format: 'parquet' }),
      /requires ORC data files/,
    );
    table = await table.append(rows, { ...options, maxRowsPerFile: 1 });
    const tasks = await table.planFiles();
    assert.equal(tasks.length, 2);
    assert.ok(
      tasks.every(
        ({ file }) =>
          file.format === 'ORC' &&
          !file.lowerBounds?.has(3) &&
          !file.columnSizes?.has(3),
      ),
    );
    assert.ok(tasks.every(({ file }) => file.lowerBounds?.has(1)));
    for (const { file } of tasks) {
      assert.ok(
        !(await readFile(new URL(file.path))).includes(Buffer.from('private-')),
      );
    }
    assert.deepEqual(
      sorted(await Array.fromAsync(table.scan({ columns: ['id'] }))),
      [{ id: 1n }, { id: 2n }],
    );
    await assert.rejects(
      Array.fromAsync(table.scan()),
      /requires an encryption key/,
    );
    assert.deepEqual(sorted(await Array.fromAsync(table.scan({ orc }))), rows);
    table = await table.updateWhere(
      { op: 'eq', column: 'id', value: 1n },
      { message: 'updated' },
      { ...options, columnFiles: true },
    );
    table = await table.compact({
      ...options,
      paths: (await table.planFiles()).map(({ file }) => file.path),
    });
    assert.deepEqual(sorted(await Array.fromAsync(table.scan({ orc }))), [
      { ...rows[0], message: 'updated' },
      rows[1],
    ]);
    assert.ok(
      (await table.planFiles()).every(
        ({ file }) => file.format === 'ORC' && !file.lowerBounds?.has(3),
      ),
    );
  },
);

test(
  'streams encrypted ORC files and preserves exact v4 lineage when compacting',
  async (t) => {
    const { fixtureEncryption, fixtureMasterKeyId } =
      await import('../encryption/encryption-fixture.mjs');
    const dir = await mkdtemp(join(tmpdir(), 'iceberg-orc-write-encrypted-'));
    t.after(() => rm(dir, { recursive: true, force: true }));
    const schema = define([
      field(1, 'id', 'long', true),
      field(2, 'payload', 'file'),
    ]);
    const encryption = fixtureEncryption;
    let table = await LocalTable.create(dir, schema, {
      formatVersion: 4,
      properties: { ...properties, 'encryption.key-id': fixtureMasterKeyId },
    });
    table = await table.append(
      [
        { id: 1n, payload: { uri: 'a.bin' } },
        { id: 2n, payload: { inline: Buffer.of(8) } },
      ],
      { maxRowsPerFile: 1, encryption },
    );
    const tasks = await table.planFiles({ encryption });
    assert.equal(tasks.length, 2);
    for (const { file } of tasks) {
      assert.equal(file.format, 'ORC');
      assert.ok(file.keyMetadata);
      assert.equal(
        (await readFile(new URL(file.path))).subarray(0, 4).toString(),
        'AGS1',
      );
    }
    const before = sorted(
      await Array.fromAsync(table.scan({ lineage: true, encryption })),
    );
    table = await table.compact({
      paths: tasks.map((task) => task.file.path),
      selection: { minInputFiles: 2 },
      encryption,
    });
    assert.deepEqual(
      sorted(await Array.fromAsync(table.scan({ lineage: true, encryption }))),
      before,
    );
    assert.ok(
      (await table.planFiles({ encryption })).every(
        ({ file }) => file.format === 'ORC',
      ),
    );
  },
);
