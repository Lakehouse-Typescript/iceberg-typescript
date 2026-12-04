import assert from 'node:assert/strict';
import fs from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { basename, join } from 'node:path';
import { test } from 'node:test';
import { fileURLToPath } from 'node:url';
import { gunzipSync, gzipSync } from 'node:zlib';
import {
  CommitConflictError,
  LocalTable,
} from '../../dist/entrypoints/table.js';
import {
  createMetadata,
  IcebergTable,
  stringifyIcebergJson,
} from '../../dist/index.js';
import { parseMetadata } from '../../dist/entrypoints/metadata.js';
import { localFileIO } from '../../dist/entrypoints/storage.js';
import { mockMethod } from '../runtime/helpers.mjs';
import {
  cleanupProperty,
  codecProperty,
  create,
  limitProperty,
  schema,
  versions,
} from './local-metadata-fixture.mjs';

test('consumes the format version property during table creation', async (t) => {
  const dir = await fs.mkdtemp(join(tmpdir(), 'iceberg-format-version-'));
  t.after(() => fs.rm(dir, { recursive: true, force: true }));
  const properties = { 'format-version': '3', marker: 'retained' };
  const options = { properties };
  const created = await LocalTable.create(dir, schema, options);
  for (const metadata of [
    created.metadata,
    createMetadata('file:///table', schema, { ...options, formatVersion: 3 }),
  ]) {
    assert.equal(metadata['format-version'], 3);
    assert.equal(metadata['next-row-id'], 0n);
    assert.deepEqual(metadata.properties, { marker: 'retained' });
  }
  assert.equal(properties['format-version'], '3');
  await assert.rejects(
    LocalTable.create(join(dir, 'conflict'), schema, {
      ...options, formatVersion: 2,
    }),
    { icebergCode: 'INVALID_ARGUMENT' },
  );
});

test('validates legacy v1 partition specs and binds only the current spec', () => {
  const base = {
    'format-version': 1,
    location: 'file:///table',
    'last-updated-ms': 1,
    'last-column-id': 2,
    schema,
  };
  const parse = (layout) => parseMetadata(stringifyIcebergJson({
    ...base, ...layout,
  }));
  const field = {
    name: 'id_bucket', 'source-id': 1, transform: 'bucket[8]',
  };
  const dropped = { ...field, 'source-id': 2 };
  const invalid = { icebergCode: 'INVALID_METADATA' };

  assert.throws(() => parse({}), {
    ...invalid, message: /Missing partition spec/,
  });
  assert.throws(() => parse({
    'partition-spec': [field, { ...field, name: 'other', 'field-id': 1001 }],
  }), { ...invalid, message: /only some field IDs/ });
  assert.throws(() => parse({
    'partition-spec': [dropped],
  }), { ...invalid, message: /Invalid partition source ID 2/ });
  assert.throws(() => parse({
    'partition-spec': [{ ...field, transform: 'year' }],
  }), { ...invalid, message: /Unsupported partition or sort transform year/ });

  for (const fields of [[], [field], [{ ...field, transform: 'custom' }]]) {
    assert.doesNotThrow(() => parse({ 'partition-spec': fields }));
  }
  assert.doesNotThrow(() => parse({
    'default-spec-id': 1,
    'partition-specs': [
      { 'spec-id': 0, fields: [{ ...dropped, 'field-id': 1000 }] },
      {
        'spec-id': 1,
        fields: [{ ...dropped, 'field-id': 1000, transform: 'void' }],
      },
    ],
  }));
});

test('validates partition specs and sort orders when creating metadata', () => {
  for (const formatVersion of [2, 3, 4]) {
    const definition = {
      type: 'struct',
      'schema-id': 0,
      fields: [{ id: 1, name: 'flag', type: 'boolean', required: true }],
    };
    assert.throws(() => createMetadata('file:///table', definition, {
      formatVersion,
      partitionSpec: {
        'spec-id': 0,
        fields: [{
          'source-id': 1, 'field-id': 1000, name: 'year', transform: 'year',
        }],
      },
    }), /Unsupported partition or sort transform year for boolean/);
    assert.throws(() => createMetadata('file:///table', definition, {
      formatVersion,
      sortOrder: {
        'order-id': 1,
        fields: [{
          'source-id': 999, transform: 'identity', direction: 'asc',
          'null-order': 'nulls-first',
        }],
      },
    }), /Invalid sort field for source ID 999/);
  }
});

test('rejects invalid UUIDs and IDs when parsing v2 metadata', () => {
  const create = () => createMetadata('file:///table', schema, {
    formatVersion: 2,
    partitionSpec: {
      'spec-id': 0,
      fields: [{
        'source-id': 1, 'field-id': 1000, name: 'id', transform: 'identity',
      }],
    },
  });
  for (const key of [
    'current-schema-id', 'default-spec-id', 'last-partition-id',
    'default-sort-order-id', 'last-column-id',
  ]) {
    for (const invalid of [-1, 2 ** 31]) {
      const metadata = { ...create(), [key]: invalid };
      assert.throws(() => parseMetadata(stringifyIcebergJson(metadata)), {
        icebergCode: 'INVALID_METADATA',
        message: invalid < 0
          ? `Invalid negative ${key}`
          : `Expected non-negative 32-bit integer for ${key}`,
      });
    }
  }

  const invalidUuid = { ...create(), 'table-uuid': 'not-a-uuid' };
  assert.throws(() => parseMetadata(stringifyIcebergJson(invalidUuid)), {
    icebergCode: 'INVALID_METADATA', message: 'Invalid table-uuid',
  });
  for (const [message, edit] of [
    ['Invalid negative spec-id', (metadata) => {
      metadata['partition-specs'][0]['spec-id'] = -1;
    }],
    [
      'Expected non-negative 32-bit integer for partition field ID',
      (metadata) => {
        metadata['partition-specs'][0].fields[0]['field-id'] = 2 ** 31;
      },
    ],
    ['Expected non-negative 32-bit integer for sort order ID', (metadata) => {
      metadata['sort-orders'][0]['order-id'] = 2 ** 31;
    }],
  ]) {
    const metadata = create();
    edit(metadata);
    assert.throws(() => parseMetadata(stringifyIcebergJson(metadata)), {
      icebergCode: 'INVALID_METADATA', message,
    });
  }
});

test('publishes writes for v3 types after upgrading imported v2 metadata',
  async (t) => {
    const dir = await fs.mkdtemp(join(tmpdir(), 'iceberg-v2-schema-'));
    t.after(() => fs.rm(dir, { recursive: true, force: true }));
    const original = await LocalTable.create(dir, schema, { formatVersion: 2 });
    const metadata = structuredClone(original.metadata);
    metadata.schemas[0].fields[0].type = 'timestamp_ns';
    await fs.writeFile(new URL(original.metadataLocation),
      stringifyIcebergJson(metadata));
    const table = await LocalTable.open(dir);
    const error = {
      icebergCode: 'UNSUPPORTED_FEATURE', message: /requires format version 3/,
    };
    await assert.rejects(table.append([{ id: 71n }]), error);
    await assert.rejects(table.updateProperties({ key: 'value' }), error);
    assert.equal((await table.refresh()).metadataLocation,
      original.metadataLocation);
    const upgraded = await table.upgrade(3);
    const appended = await upgraded.append([{ id: 71n }]);
    assert.deepEqual(await Array.fromAsync(appended.scan()), [{ id: 71n }]);
  },
);

test('checks the declared schema version when strict checking is requested',
  async (t) => {
    const dir = await fs.mkdtemp(join(tmpdir(), 'iceberg-strict-version-'));
    t.after(() => fs.rm(dir, { recursive: true, force: true }));
    const table = await LocalTable.create(dir, schema, { formatVersion: 2 });
    const strict = { strictSchemaVersion: true };
    const unsupported = {
      icebergCode: 'UNSUPPORTED_FEATURE', message: /requires format version 3/,
    };
    const location = table.metadataLocation;
    const opened = await IcebergTable.fromMetadata(
      location, localFileIO, strict,
    );
    assert.equal(opened.metadata['format-version'], 2);
    for (const field of [
      { type: 'variant' }, { 'write-default': 1 },
    ]) {
      const metadata = structuredClone(table.metadata);
      Object.assign(metadata.schemas[0].fields[0], field);
      const contents = stringifyIcebergJson(metadata);
      await fs.writeFile(new URL(location), contents);
      assert.equal(parseMetadata(contents)['format-version'], 2);
      assert.throws(() => parseMetadata(contents, strict), unsupported);
      await IcebergTable.fromMetadata(location);
      await assert.rejects(
        IcebergTable.fromMetadata(location, localFileIO, strict), unsupported,
      );
    }
  },
);

test(
  'time travel selects the latest eligible snapshot and keeps the last timestamp tie',
  async (t) => {
    let table = await create(t, 'none');
    for (const id of [1n, 2n, 3n]) {
      table = await table.append([{ id }], { format: 'avro' });
    }
    const metadata = structuredClone(table.metadata);
    const [first, second, third] = metadata.snapshots.map(
      (snapshot) => snapshot['snapshot-id'],
    );
    metadata['snapshot-log'] = [
      { 'timestamp-ms': 300, 'snapshot-id': third },
      { 'timestamp-ms': 100, 'snapshot-id': first },
      { 'timestamp-ms': 300, 'snapshot-id': second },
      { 'timestamp-ms': 200, 'snapshot-id': second },
    ];
    const opened = IcebergTable.fromMetadataJson(
      stringifyIcebergJson(metadata),
      table.metadataLocation,
    );
    assert.equal(await opened.countRows({ asOf: new Date(300) }), 2n);
    assert.equal(await opened.countRows({ asOf: 250 }), 2n);
    assert.equal(await opened.countRows({ asOf: 100 }), 1n);
    await assert.rejects(
      opened.planFiles({ asOf: 99 }),
      /No snapshot at or before 99/,
    );

    const legacyDirectory = await fs.mkdtemp(
      join(tmpdir(), 'iceberg-v1-time-travel-'),
    );
    t.after(() => fs.rm(legacyDirectory, { recursive: true, force: true }));
    let legacy = await LocalTable.create(legacyDirectory, schema, {
      formatVersion: 1,
    });
    legacy = await legacy.append([{ id: 1n }]);
    legacy = await legacy.append([{ id: 2n }]);
    const legacyMetadata = structuredClone(legacy.metadata);
    const [legacyFirst, legacySecond] = legacyMetadata['snapshot-log'];
    const tiedTimestamp = legacySecond['timestamp-ms'];
    legacyFirst['timestamp-ms'] = tiedTimestamp;
    await fs.writeFile(
      new URL(legacy.metadataLocation), stringifyIcebergJson(legacyMetadata),
    );
    const reopenedLegacy = await LocalTable.open(legacyDirectory);
    const readLegacy = async (options) =>
      (await Array.fromAsync(reopenedLegacy.scan(options))).sort(
        (left, right) => Number(left.id - right.id),
      );
    assert.deepEqual(await readLegacy({ asOf: tiedTimestamp }), [
      { id: 1n }, { id: 2n },
    ]);
    assert.deepEqual(await readLegacy(), [{ id: 1n }, { id: 2n }]);
  },
);

test(
  'repeated local metadata opens isolate handles and read same-size replacements',
  async (t) => {
    const table = await (await create(t, 'none')).append([{ id: 1n }]);
    const location = table.metadataLocation;
    const path = fileURLToPath(location);
    const originalBytes = await fs.readFile(path);
    const first = await IcebergTable.fromMetadata(location);
    const second = await IcebergTable.fromMetadata(location);
    const third = await IcebergTable.fromMetadata(location);
    const copy = structuredClone(second.metadata);
    copy.schemas[0].fields[0].name = 'changed';
    copy.snapshots.length = 0;
    assert.equal(second.schema.fields[0].name, 'id');
    assert.equal(third.metadata.snapshots.length, 1);
    assert.deepEqual(await Array.fromAsync(third.scan()), [{ id: 1n }]);

    const replacement = originalBytes
      .toString('utf8')
      .replace(/("name"\s*:\s*)"id"/g, '$1"ix"');
    assert.equal(Buffer.byteLength(replacement), originalBytes.length);
    const { atime, mtime } = await fs.stat(path);
    await fs.writeFile(path, replacement);
    await fs.utimes(path, atime, mtime);
    const updated = await IcebergTable.fromMetadata(location);
    assert.deepEqual(await Array.fromAsync(updated.scan()), [{ ix: 1n }]);
    assert.deepEqual(await Array.fromAsync(first.scan()), [{ id: 1n }]);

    for (let index = 0; index < 8; index++) {
      const other = new URL(`cache-probe-${index}.metadata.json`, location);
      await fs.writeFile(other, originalBytes);
      await IcebergTable.fromMetadata(other.href);
    }
    await fs.writeFile(path, replacement.replace(/"ix"/g, '"iy"'));
    await fs.utimes(path, atime, mtime);
    assert.deepEqual(
      await Array.fromAsync((await IcebergTable.fromMetadata(location)).scan()),
      [{ iy: 1n }],
    );

    await fs.writeFile(path, replacement.replace(/"ix"/g, '"identifier"'));
    assert.deepEqual(
      await Array.fromAsync((await IcebergTable.fromMetadata(location)).scan()),
      [{ identifier: 1n }],
    );

    const custom = {
      read(input) {
        assert.equal(this, custom);
        assert.equal(input, location);
        return Promise.resolve(originalBytes);
      },
    };
    assert.equal(
      (await IcebergTable.fromMetadata(location, custom)).schema.fields[0].name,
      'id',
    );
    await fs.unlink(path);
    await assert.rejects(IcebergTable.fromMetadata(location), {
      code: 'ENOENT',
    });
  },
);

test('round-trips exact metadata timestamps beyond safe numbers', async (t) => {
  const directory = await fs.mkdtemp(join(tmpdir(), 'iceberg-time-'));
  t.after(() => fs.rm(directory, { recursive: true, force: true }));
  const before = Number.MAX_SAFE_INTEGER;
  const firstTimestamp = BigInt(before) + 1n;
  let table = await LocalTable.create(directory, schema, {
    formatVersion: 3,
    now: before,
  });
  assert.equal(table.metadata['last-updated-ms'], before);
  table = await table.append([{ id: 1n }]);
  table = await table.append([{ id: 2n }]);
  const opened = await LocalTable.open(directory);
  const secondTimestamp = firstTimestamp + 1n;
  const metadata = structuredClone(opened.metadata);
  assert.equal(metadata['last-updated-ms'], secondTimestamp);
  assert.equal(metadata['metadata-log'].at(-1)['timestamp-ms'], firstTimestamp);
  assert.deepEqual(
    metadata.snapshots.map((snapshot) => snapshot['timestamp-ms']),
    [firstTimestamp, secondTimestamp],
  );
  assert.equal(await opened.countRows({ asOf: firstTimestamp }), 1n);
  assert.equal(await opened.countRows({ asOf: secondTimestamp }), 2n);
  const rolledBack = await opened.rollbackToTime(secondTimestamp);
  assert.equal(await rolledBack.countRows(), 1n);
  assert.equal(rolledBack.metadata['last-updated-ms'], secondTimestamp + 1n);

  const max = (1n << 63n) - 1n;
  assert.equal(
    createMetadata('file:///table', schema, { now: max })['last-updated-ms'],
    max,
  );
  assert.throws(
    () => createMetadata('file:///table', schema, { now: max + 1n }),
    /signed 64-bit integer/,
  );
});

test(
  'revalidates repeated gzip metadata opens after same-size replacements and corruption',
  async (t) => {
    const table = await (await create(t, 'gzip')).append([{ id: 1n }]);
    const { metadataLocation: location } = table;
    const path = fileURLToPath(location);
    const original = gunzipSync(await fs.readFile(path)).toString('utf8');
    const encode = (text) => gzipSync(text, { level: 0 });
    const bytes = encode(original);
    await fs.writeFile(path, bytes);
    const first = await IcebergTable.fromMetadata(location);
    await IcebergTable.fromMetadata(location);
    const warm = await IcebergTable.fromMetadata(location);
    structuredClone(warm.schema).fields[0].name = 'changed';
    assert.deepEqual(await Array.fromAsync(warm.scan()), [{ id: 1n }]);

    const renamed = original.replace(/("name"\s*:\s*)"id"/g, '$1"ix"');
    const replacement = encode(renamed);
    assert.equal(replacement.byteLength, bytes.byteLength);
    const { atime, mtime } = await fs.stat(path);
    await fs.writeFile(path, replacement);
    await fs.utimes(path, atime, mtime);
    assert.deepEqual(
      await Array.fromAsync((await IcebergTable.fromMetadata(location)).scan()),
      [{ ix: 1n }],
    );
    assert.deepEqual(await Array.fromAsync(first.scan()), [{ id: 1n }]);

    const corrupt = Buffer.from(replacement);
    corrupt[corrupt.length - 8] ^= 1;
    await fs.writeFile(path, corrupt);
    await fs.utimes(path, atime, mtime);
    await assert.rejects(IcebergTable.fromMetadata(location), {
      code: 'Z_DATA_ERROR',
    });

    const large = structuredClone(first.metadata);
    large.properties = { ...large.properties, payload: 'x'.repeat(140 * 1024) };
    const compressed = gzipSync(stringifyIcebergJson(large));
    assert.ok(compressed.byteLength < 128 * 1024);
    await fs.writeFile(path, compressed);
    assert.equal(
      (await IcebergTable.fromMetadata(location)).metadata.properties.payload
        .length,
      140 * 1024,
    );
    assert.equal(
      (await IcebergTable.fromMetadata(location)).metadata.properties.payload
        .length,
      140 * 1024,
    );
    await fs.writeFile(path, gzipSync(bytes));
    await assert.rejects(
      IcebergTable.fromMetadata(location),
      { icebergCode: 'INVALID_METADATA' },
    );
  },
);

test('enforces the gzip metadata limit on direct and cached reads', {
  skip: Boolean(process.versions.bun || process.versions.deno),
}, async (t) => {
  const table = await create(t, 'gzip');
  const { metadata, metadataLocation: location } = table;
  const path = fileURLToPath(location);
  const json = stringifyIcebergJson(metadata);
  const atLimit = gzipSync(json);
  const overLimit = gzipSync(json + '\n');
  const expectedError = { icebergCode: 'DATA_SIZE_LIMIT' };

  const { default: zlib } = await import('node:zlib');
  const { syncBuiltinESMExports } = await import('node:module');
  const nativeGunzip = zlib.gunzipSync;
  zlib.gunzipSync = (bytes, options) => {
    assert.equal(options?.maxOutputLength, 256 * 1024 * 1024);
    return nativeGunzip(bytes, { maxOutputLength: Buffer.byteLength(json) });
  };
  t.after(() => {
    zlib.gunzipSync = nativeGunzip;
    syncBuiltinESMExports();
  });
  syncBuiltinESMExports();

  assert.throws(
    () => IcebergTable.fromMetadataJson(overLimit, location), expectedError,
  );
  await fs.writeFile(path, overLimit);
  await assert.rejects(IcebergTable.fromMetadata(location), expectedError);

  assert.deepEqual(
    IcebergTable.fromMetadataJson(atLimit, location).metadata, metadata,
  );
  await fs.writeFile(path, atLimit);
  const reopened = await IcebergTable.fromMetadata(location);
  assert.deepEqual(reopened.metadata, metadata);
});

test('checks the bytes of cached large local metadata on every open', async (
  t) => {
  const table = await (await create(t, 'none')).append([{ id: 1n }]);
  const { metadataLocation: location } = table;
  const metadata = structuredClone(table.metadata);
  const path = fileURLToPath(location);
  metadata.properties = {
    ...metadata.properties,
    description: 'a'.repeat(512 * 1024),
  };
  const original = stringifyIcebergJson(metadata);
  await fs.writeFile(path, original);
  const first = await IcebergTable.fromMetadata(location);
  await IcebergTable.fromMetadata(location);
  await IcebergTable.fromMetadata(location);

  const { atime, mtime } = await fs.stat(path);
  const replacement = original.replace(/("name"\s*:\s*)"id"/g, '$1"ix"');
  assert.equal(Buffer.byteLength(replacement), Buffer.byteLength(original));
  await fs.writeFile(path, replacement);
  await fs.utimes(path, atime, mtime);
  const replaced = await IcebergTable.fromMetadata(location);
  assert.equal(replaced.schema.fields[0].name, 'ix');
  assert.equal(await replaced.countRows(), 1n);
  assert.equal(first.schema.fields[0].name, 'id');

  await fs.unlink(path);
  await assert.rejects(IcebergTable.fromMetadata(location), { code: 'ENOENT' });
});

test(
  'schema updates and snapshot expiration preserve older table handles',
  async (t) => {
    let base = await create(t, 'none');
    base = await base.append([{ id: 1n }]);
    const firstSnapshot = base.metadata['current-snapshot-id'];
    base = await base.append([{ id: 2n }]);
    const before = base.metadata;
    const input = structuredClone(base.schema);
    input.fields.push({ id: 2, name: 'added', type: 'int', required: false });
    const evolved = await base.updateSchema(input);
    const evolvedMetadata = evolved.metadata;
    input.fields[1].name = 'changed';
    const expired = await evolved.expireSnapshots({
      olderThan: Number.MAX_SAFE_INTEGER,
      retainLast: 1,
    });
    assert.deepEqual(base.metadata, before);
    assert.deepEqual(evolved.metadata, evolvedMetadata);
    assert.equal(evolved.schema.fields[1].name, 'added');
    assert.equal(expired.metadata.snapshots.length, 1);
    assert.equal(
      expired.metadata.snapshots[0]['parent-snapshot-id'],
      firstSnapshot,
    );
    assert.equal(await base.countRows({ snapshotId: firstSnapshot }), 1n);
    assert.equal(await expired.countRows(), 2n);
    assert.deepEqual((await expired.refresh()).metadata, expired.metadata);
  },
);

test(
  'rejects stale writes to a replacement table at the same metadata version',
  async (t) => {
    const root = await fs.mkdtemp(join(tmpdir(), 'iceberg-replaced-table-'));
    t.after(() => fs.rm(root, { recursive: true, force: true }));
    const directory = join(root, 'table');
    const original = await (
      await LocalTable.create(directory, schema)
    ).append([{ id: 1n }]);
    const stale = await LocalTable.open(directory);
    await fs.rename(directory, join(root, 'original'));
    const replacement = await (
      await LocalTable.create(directory, schema)
    ).append([{ id: 2n }]);
    assert.equal(stale.metadataLocation, replacement.metadataLocation);
    assert.notEqual(
      stale.metadata['table-uuid'],
      replacement.metadata['table-uuid'],
    );

    await assert.rejects(
      original.updateProperties({ owner: 'stale' }),
      CommitConflictError,
    );
    await assert.rejects(
      stale.updateProperties({ owner: 'stale' }),
      CommitConflictError,
    );
    const current = await LocalTable.open(directory);
    assert.deepEqual(current.metadata, replacement.metadata);
    assert.deepEqual(await Array.fromAsync(current.scan()), [{ id: 2n }]);
    assert.equal((await fs.readdir(join(directory, 'data'))).length, 1);
    assert.deepEqual(await versions(directory), [
      'v1.metadata.json',
      'v2.metadata.json',
    ]);
    assert.ok(
      (await fs.readdir(join(directory, 'metadata'))).every(
        (name) => !name.startsWith('.'),
      ),
    );
  },
);

test(
  'rejects an append after a same-version replacement and cleans its staged files',
  async (t) => {
    const root = await fs.mkdtemp(
      join(tmpdir(), 'iceberg-replaced-empty-table-'),
    );
    t.after(() => fs.rm(root, { recursive: true, force: true }));
    const directory = join(root, 'table');
    const original = await LocalTable.create(directory, schema);
    await fs.rename(directory, join(root, 'original'));
    const replacement = await LocalTable.create(directory, schema);
    await assert.rejects(
      original.append([{ id: 1n }], { retries: 0 }),
      CommitConflictError,
    );
    await assert.rejects(original.append([{ id: 2n }]), CommitConflictError);
    const current = await LocalTable.open(directory);
    assert.deepEqual(current.metadata, replacement.metadata);
    assert.deepEqual(await fs.readdir(join(directory, 'data')), []);
    assert.deepEqual((await fs.readdir(join(directory, 'metadata'))).sort(), [
      'v1.metadata.json',
      'version-hint.text',
    ]);
  },
);

test(
  'an automatic append retry cannot retarget a replacement v1 table without a UUID',
  async (t) => {
    const root = await fs.mkdtemp(join(tmpdir(), 'iceberg-replaced-v1-table-'));
    t.after(() => fs.rm(root, { recursive: true, force: true }));
    const directory = join(root, 'table');
    const createLegacy = async () => {
      const table = await LocalTable.create(directory, schema, {
        formatVersion: 1,
        properties: { 'commit.retry.min-wait-ms': '0' },
      });
      const metadata = structuredClone(table.metadata);
      delete metadata['table-uuid'];
      await fs.writeFile(
        new URL(table.metadataLocation),
        stringifyIcebergJson(metadata),
      );
      return LocalTable.open(directory);
    };
    const stale = await createLegacy();
    await fs.rename(directory, join(root, 'original'));
    const replacement = await createLegacy();
    await assert.rejects(stale.append([{ id: 1n }]), CommitConflictError);
    assert.deepEqual(
      (await LocalTable.open(directory)).metadata,
      replacement.metadata,
    );
    assert.deepEqual(await fs.readdir(join(directory, 'data')), []);
    await replacement.append([{ id: 2n }]);
    const rebased = await replacement.append([{ id: 3n }]);
    assert.deepEqual(
      (await Array.fromAsync(rebased.scan())).map(({ id }) => id).sort(),
      [2n, 3n],
    );
  },
);

test('checks the expected metadata after a write progress callback', async (
  t) => {
  const stale = await create(t, 'none');
  const replacement = createMetadata(stale.metadata.location, schema, {
    formatVersion: 3,
  });
  const location = new URL(stale.metadataLocation);
  let replacements = 0;
  await assert.rejects(
    stale.append([{ id: 1n }], {
      async onProgress({ phase }) {
        if (phase !== 'commit') {
          return;
        }
        replacements++;
        await fs.rename(
          location,
          join(stale.directory, 'previous-metadata.json'),
        );
        await fs.writeFile(location, stringifyIcebergJson(replacement));
      },
    }),
    CommitConflictError,
  );
  assert.equal(replacements, 1);
  const current = await LocalTable.open(stale.directory);
  assert.equal(current.metadata['table-uuid'], replacement['table-uuid']);
  assert.equal(await current.countRows(), 0n);
  assert.deepEqual(await fs.readdir(join(stale.directory, 'data')), []);
  assert.deepEqual(await versions(stale.directory), ['v1.metadata.json']);
});

test(
  'reads legacy gzip metadata and uses the new codec after the property commit',
  async (t) => {
    let table = await create(t, 'GZIP');
    assert.equal(basename(table.metadataLocation), 'v1.gz.metadata.json');
    assert.equal(
      (await localFileIO.read(table.metadataLocation))
        .subarray(0, 2)
        .toString('hex'),
      '1f8b',
    );
    table = await table.append([{ id: 1n }]);
    const original = fileURLToPath(table.metadataLocation);
    const legacy = join(table.directory, 'metadata', 'v2.metadata.json.gz');
    await fs.rename(original, legacy);
    table = await table.refresh();
    assert.equal(fileURLToPath(table.metadataLocation), legacy);
    table = await table.updateProperties({}, [codecProperty]);
    assert.equal(basename(table.metadataLocation), 'v3.gz.metadata.json');
    assert.equal(
      fileURLToPath(table.metadata['metadata-log'].at(-1)['metadata-file']),
      legacy,
    );
    await assert.rejects(
      table.updateProperties({ [codecProperty]: 'zstd' }),
      /Invalid metadata compression codec/,
    );
    table = await table.transaction(async (tx) => {
      await tx.table.updateProperties({ [codecProperty]: 'gzip' });
      await tx.table.append([{ id: 2n }]);
    });
    assert.equal(basename(table.metadataLocation), 'v4.metadata.json');
    assert.equal((await localFileIO.read(table.metadataLocation))[0], 0x7b);
    table = await table.updateProperties({ marker: 'gzip again' });
    assert.equal(basename(table.metadataLocation), 'v5.gz.metadata.json');
    assert.deepEqual(
      (await Array.fromAsync((await table.refresh()).scan()))
        .map(({ id }) => id)
        .sort(),
      [1n, 2n],
    );
  },
);

test(
  'opening a table retries if a concurrent commit prunes the selected metadata file',
  { timeout: 15_000 },
  async (t) => {
    let table = await create(t, 'none', {
      [limitProperty]: '1',
      [cleanupProperty]: 'true',
    });
    table = await table.append([{ id: 1n }]);
    const selected = fileURLToPath(table.metadataLocation);
    const waiting = Promise.withResolvers();
    const resume = Promise.withResolvers();
    const open = fs.open;
    let paused = false;
    mockMethod(t, fs, 'open', async (...args) => {
      if (args[0] === selected && !paused) {
        paused = true;
        waiting.resolve();
        await resume.promise;
      }
      return open(...args);
    });

    const pending = LocalTable.open(table.directory);
    try {
      await Promise.race([waiting.promise, pending]);
      assert.equal(paused, true);
      table = await table.append([{ id: 2n }]);
      table = await table.append([{ id: 3n }]);
      assert.deepEqual(await versions(table.directory), [
        'v3.metadata.json',
        'v4.metadata.json',
      ]);
    } finally {
      resume.resolve();
      await pending;
    }
    assert.equal((await pending).metadataVersion, 4);
  },
);
