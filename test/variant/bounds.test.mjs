import assert from 'node:assert/strict';
import { mkdtemp, rm, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { pathToFileURL } from 'node:url';
import { test } from 'node:test';
import { LocalTable } from '../../dist/entrypoints/table.js';
import { encodeParquet } from '../../dist/entrypoints/parquet.js';
import { bindPredicate } from '../../dist/predicate/index.js';
import {
  encodeVariantDictionary,
  encodeVariantObject,
  unpackVariant,
  variantDictionary,
  variantObjectMembers,
} from '../../dist/variant/index.js';
import { readVariantPrimitive } from '../../dist/variant/values.js';
import {
  fixtureEncryption as encryption,
  fixtureMasterKeyId,
} from '../encryption/encryption-fixture.mjs';

const schema = {
  type: 'struct',
  'schema-id': 0,
  fields: [
    { id: 1, name: 'id', type: 'long', required: true },
    { id: 2, name: 'payload', type: 'variant', required: false },
  ],
};
const ref = { type: 'reference', name: 'payload' };
const extract = (path, type = 'long') => ({
  type: 'extract',
  source: ref,
  path,
  'data-type': type,
});
const literal = (value) => ({ type: 'literal', value });
const compare = (op, path, value, type) => ({
  op,
  left: extract(path, type),
  right: literal(value),
});
const empty = Uint8Array.of(1, 0, 0);
const variant = (value, metadata = empty) => ({ value, metadata });
const variantNull = variant(Uint8Array.of(0));
const short = (text) => {
  const bytes = Buffer.from(text);
  assert.ok(bytes.length < 64);
  return Uint8Array.of((bytes.length << 2) | 1, ...bytes);
};
function long(value, tag = 24) {
  const bytes = Buffer.alloc(9);
  bytes[0] = tag;
  bytes.writeBigInt64LE(value, 1);
  return bytes;
}
function array(values) {
  const offsets = [0];
  for (const value of values) {
    offsets.push(offsets.at(-1) + value.length);
  }
  assert.ok(offsets.at(-1) < 255);
  return Uint8Array.of(
    3,
    values.length,
    ...offsets,
    ...values.flatMap((value) => [...value]),
  );
}
function objects(names) {
  const dictionary = encodeVariantDictionary(names);
  const object = (entries) =>
    encodeVariantObject(
      new Map(
        Object.entries(entries).map(([name, bytes]) => [
          name,
          { id: names.indexOf(name), bytes },
        ]),
      ),
    );
  return {
    dictionary,
    object,
    value: (entries) => variant(object(entries), dictionary),
  };
}
function bounds(file, side, id = 2) {
  const packed = file[side].get(id);
  const { metadata, value } = unpackVariant(packed);
  return Object.fromEntries(
    [...variantObjectMembers(value, variantDictionary(metadata))].map(
      ([path, { bytes }]) => [path, readVariantPrimitive(bytes)],
    ),
  );
}
const ids = async (table, where, options = {}) =>
  (await Array.fromAsync(table.scan({ ...options, where, columns: ['id'] })))
    .map((row) => row.id)
    .sort((left, right) => {
      if (left < right) {
        return -1;
      }
      if (left > right) {
        return 1;
      }
      return 0;
    });

test(
  'collects v3 Variant bounds for Avro and Parquet and prunes extracted values without hiding nulls',
  async (t) => {
    const dir = await mkdtemp(join(tmpdir(), 'iceberg-variant-bounds-'));
    t.after(() => rm(dir, { recursive: true, force: true }));
    const start = 9_007_199_254_740_993n;
    let table = await LocalTable.create(dir, schema, {
      formatVersion: 3,
      properties: {
        'write.parquet.shred-variants': 'true',
        'write.metadata.metrics.default': 'full',
      },
    });
    table = await table.append(
      [
        { id: 1n, payload: variant(long(start)) },
        { id: 2n, payload: null },
      ],
      { format: 'avro' },
    );
    table = await table.append([
      { id: 3n, payload: variant(long(start + 10n)) },
      { id: 4n, payload: variantNull },
    ]);
    table = await LocalTable.open(dir);
    const files = (await table.planFiles()).map((task) => task.file);
    const old = files.find((file) => file.format === 'AVRO');
    const newer = files.find((file) => file.format === 'PARQUET');
    assert.deepEqual(bounds(old, 'lowerBounds'), { $: start });
    assert.deepEqual(bounds(newer, 'upperBounds'), { $: start + 10n });
    assert.equal(old.nullCounts.get(2), 1n);
    assert.equal(newer.nullCounts.get(2), 0n);
    const where = compare('gte', [], start + 1n);
    assert.deepEqual(
      (await table.planFiles({ where })).map((task) => task.file.path),
      [newer.path],
    );
    assert.deepEqual(await ids(table, where), [3n]);
    assert.equal(
      (await table.planFiles({ where: compare('lt', [], start) })).length,
      0,
    );
    assert.deepEqual(
      await ids(table, {
        op: 'in',
        child: extract([]),
        values: [literal(start), literal(start + 11n)],
      }),
      [1n],
    );
    assert.deepEqual(await ids(table, { op: 'is-null', child: extract([]) }), [
      2n,
      4n,
    ]);
    assert.deepEqual(await ids(table, { op: 'not', predicate: where }), [
      1n,
      2n,
      4n,
    ]);
    const malformed = {
      ...old,
      lowerBounds: new Map([[2, Uint8Array.of(1)]]),
      upperBounds: null,
    };
    assert.equal(bindPredicate(schema, where).mightMatch(malformed), true);
  },
);

test(
  'collects normalized object and array paths and omits bounds for mixed values and unrepresentable truncation',
  async (t) => {
    const dir = await mkdtemp(join(tmpdir(), 'iceberg-variant-member-bounds-'));
    t.after(() => rm(dir, { recursive: true, force: true }));
    const odd = "a.b'\\\n";
    const { object, value } = objects([
      odd,
      'items',
      'mixed',
      'name',
      'top',
      'zip',
    ]);
    const rows = [
      {
        id: 1n,
        payload: value({
          [odd]: long(2n),
          mixed: long(30n),
          name: short('aaaa'),
          top: short('😀a'),
          items: array([
            object({ zip: long(11n) }),
            object({ zip: long(19n) }),
          ]),
        }),
      },
      {
        id: 2n,
        payload: value({
          [odd]: long(8n),
          mixed: short('bad'),
          name: short('abz'),
          top: short('\u{10ffff}b'),
          items: array([object({ zip: long(12n) }), variantNull.value]),
        }),
      },
    ];
    let table = await LocalTable.create(dir, schema, {
      formatVersion: 3,
      properties: {
        'write.metadata.metrics.column.payload': 'truncate(1)',
      },
    });
    table = await table.append(rows);
    const [{ file }] = await table.planFiles();
    const path = "$['a.b\\'\\\\\\n']";
    assert.deepEqual(bounds(file, 'lowerBounds'), {
      [path]: 2n,
      "$['items']['zip']": 11n,
      "$['name']": 'a',
    });
    assert.deepEqual(bounds(file, 'upperBounds'), {
      [path]: 8n,
      "$['items']['zip']": 19n,
      "$['name']": 'b',
    });
    assert.equal(
      (await table.planFiles({ where: compare('gt', [odd], 8n) })).length,
      0,
    );
    assert.deepEqual(await ids(table, compare('gt', [odd], 4n)), [2n]);
    assert.equal(
      (await table.planFiles({ where: compare('eq', ['mixed'], 30n) })).length,
      1,
    );
    assert.deepEqual(await ids(table, compare('eq', ['mixed'], 30n)), [1n]);
    assert.deepEqual(
      await ids(table, { op: 'is-null', child: extract(['mixed']) }),
      [2n],
    );
    const prefix = compare('starts-with', ['name'], 'z', 'string');
    assert.equal((await table.planFiles({ where: prefix })).length, 0);
    assert.deepEqual(await ids(table, { ...prefix, right: literal('ab') }), [
      2n,
    ]);
    table = await table.append([
      { id: 3n, payload: value({ name: short('𐀀abc') }) },
      { id: 4n, payload: value({ name: short('😀abc') }) },
    ]);
    assert.deepEqual(await ids(table, { ...prefix, right: literal('😀') }), [
      4n,
    ]);
    await assert.rejects(
      ids(table, { ...prefix, right: literal('\ud83d') }),
      /unpaired surrogate/,
    );
  },
);

test(
  'applies Variant metrics modes to inspected and encrypted files and extracts supported primitive promotions',
  async (t) => {
    const dir = await mkdtemp(join(tmpdir(), 'iceberg-variant-metrics-modes-'));
    t.after(() => rm(dir, { recursive: true, force: true }));
    let table = await LocalTable.create(dir, schema, {
      formatVersion: 3,
      properties: {
        'encryption.key-id': fixtureMasterKeyId,
        'write.metadata.metrics.column.payload': 'counts',
      },
    });
    const path = pathToFileURL(join(dir, 'external.parquet'));
    await writeFile(
      path,
      encodeParquet(schema, [
        { id: 1n, payload: variant(Uint8Array.of(12, 42)) },
      ]),
    );
    const counts = await table.describeDataFile(path.href);
    assert.equal(counts.valueCounts.get(2), 1n);
    assert.equal(counts.lowerBounds?.has(2), false);
    table = await table.updateProperties({
      'write.metadata.metrics.column.payload': 'full',
    });
    const descriptor = await table.describeDataFile(path.href);
    assert.deepEqual(bounds(descriptor, 'lowerBounds'), { $: 42 });
    assert.equal(
      (await table.describeDataFile(path.href, { metrics: false })).lowerBounds,
      undefined,
    );
    table = await table.appendFiles([descriptor], { encryption });
    table = await table.append(
      [{ id: 2n, payload: variant(long(-1001n, 72)) }],
      {
        encryption,
      },
    );
    const where = compare('eq', [], 42n);
    assert.deepEqual(await ids(table, where, { encryption }), [1n]);
    assert.deepEqual(
      await ids(table, compare('eq', [], -2n, 'timestamptz'), { encryption }),
      [2n],
    );
    assert.deepEqual(
      await ids(table, compare('eq', [], -1, 'date'), { encryption }),
      [2n],
    );
    assert.throws(
      () =>
        bindPredicate(schema, { op: 'is-null', child: extract([], 'variant') }),
      /Variant extract requires/,
    );
    assert.throws(
      () => bindPredicate(schema, { op: 'is-null', child: extract(Array(1)) }),
      /Variant extract requires/,
    );
  },
);
