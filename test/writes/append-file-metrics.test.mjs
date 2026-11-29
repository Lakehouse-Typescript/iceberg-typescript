import assert from 'node:assert/strict';
import { writeFile } from 'node:fs/promises';
import { join } from 'node:path';
import { test } from 'node:test';
import { LocalTable } from '../../dist/entrypoints/table.js';
import { decodeSingleValue } from '../../dist/entrypoints/expressions.js';
import { encodeParquet } from '../../dist/entrypoints/parquet.js';
import { encodeAvro } from '../../dist/avro/index.js';
import { encryptionWriter, sealFile } from '../../dist/encryption/index.js';
import {
  fixtureEncryption as encryption,
  fixtureMasterKeyId,
} from '../encryption/encryption-fixture.mjs';
import { parquetWithoutFieldIds } from '../parquet/parquet-fixtures.mjs';
import { paths, row, schema, sorted } from './append-files-fixture.mjs';

test(
  'collects exact physical counts and safe bounds using metrics modes and name mapping',
  async (t) => {
    const path = await paths(t);
    const input = {
      ...schema,
      fields: [
        ...schema.fields,
        { id: 3, name: 'measurement', type: 'double', required: false },
        { id: 4, name: 'suppressed', type: 'string', required: false },
        {
          id: 5,
          name: 'added_later',
          type: 'long',
          required: false,
          'initial-default': 9n,
        },
      ],
    };
    const table = await LocalTable.create(path.table, input, {
      formatVersion: 3,
      properties: {
        'write.metadata.metrics.default': 'full',
        'write.metadata.metrics.column.region': 'truncate(2)',
        'write.metadata.metrics.column.suppressed': 'none',
        'schema.name-mapping.default': JSON.stringify([
          { 'field-id': 1, names: ['old_id'] },
          { 'field-id': 2, names: ['old_region'] },
          { 'field-id': 3, names: ['old_value'] },
          { 'field-id': 4, names: ['old_suppressed'] },
        ]),
      },
    });
    const source = join(path.root, 'legacy.avro');
    const physical = {
      type: 'record',
      name: 'legacy',
      fields: [
        { name: 'old_id', type: 'long' },
        { name: 'old_region', type: 'string' },
        { name: 'old_value', type: ['null', 'double'] },
        { name: 'old_suppressed', type: 'string' },
      ],
    };
    const rows = [Number.NaN, -0, 0, null].map((value, index) => ({
      old_id: BigInt(index + 1),
      old_region: 'a🍎' + index,
      old_value: value,
      old_suppressed: 'omit',
    }));
    await writeFile(source, encodeAvro(physical, rows));
    const desc = await table.describeDataFile(source);
    assert.deepEqual(
      desc.valueCounts,
      new Map([
        [1, 4n],
        [2, 4n],
        [3, 4n],
      ]),
    );
    assert.deepEqual(
      desc.nullCounts,
      new Map([
        [1, 0n],
        [2, 0n],
        [3, 1n],
      ]),
    );
    assert.deepEqual(desc.nanCounts, new Map([[3, 1n]]));
    assert.equal(decodeSingleValue('string', desc.lowerBounds.get(2)), 'a🍎');
    assert.equal(decodeSingleValue('string', desc.upperBounds.get(2)), 'a🍏');
    assert.ok(
      Object.is(decodeSingleValue('double', desc.lowerBounds.get(3)), -0),
    );
    assert.ok(
      Object.is(decodeSingleValue('double', desc.upperBounds.get(3)), 0),
    );
    assert.equal(desc.lowerBounds.has(4), false);
    assert.equal(desc.lowerBounds.has(5), false);

    const committed = await table.appendFiles([desc]);
    const filtered = await Array.fromAsync(
      committed.scan({ where: { op: 'eq', column: 'added_later', value: 9n } }),
    );
    assert.equal(filtered.length, 4);
    assert.ok(filtered.every((row) => row.added_later === 9n));
    const counts = await committed.updateProperties({
      'write.metadata.metrics.column.measurement': 'counts',
    });
    const countDesc = await counts.describeDataFile(source);
    assert.equal(countDesc.nanCounts.get(3), 1n);
    assert.equal(countDesc.lowerBounds.has(3), false);
  },
);

test(
  'evolves name mappings for ID-less Avro and Parquet while retaining their established values',
  async (t) => {
    const path = await paths(t);
    const id = schema.fields[0];
    const code = { id: 3, name: 'code', type: 'long', required: false };
    const details = {
      id: 2,
      name: 'details',
      required: false,
      type: { type: 'struct', fields: [code] },
    };
    const original = { ...schema, fields: [id, details] };
    const property = 'schema.name-mapping.default';
    const mapping = JSON.stringify(
      [
        { names: ['id', 'source.id'], 'field-id': 1 },
        {
          names: ['details'],
          'field-id': 2,
          fields: [{ names: ['code'], 'field-id': 3 }],
        },
        { names: ['external_only'] },
      ],
      null,
      2,
    );
    async function legacyAvro(name, parent, nested, reading, codes) {
      const avro = {
        type: 'record',
        name: 'legacy',
        fields: [
          ...Object.keys(reading).map((name) => ({ name, type: 'long' })),
          {
            name: parent,
            type: {
              type: 'record',
              name: nested,
              fields: Object.keys(codes).map((name) => ({
                name,
                type: 'long',
              })),
            },
          },
        ],
      };
      const target = join(path.root, name + '.avro');
      await writeFile(
        target,
        encodeAvro(avro, [{ ...reading, [parent]: codes }]),
      );
      return target;
    }
    async function legacyParquet(name, values) {
      const target = join(path.root, name + '.parquet');
      await writeFile(target, parquetWithoutFieldIds(values));
      return target;
    }
    const oldAvro = await legacyAvro(
      'old',
      'details',
      'old_details',
      { reading: 90n, id: 10n },
      { number: 90n, code: 1n },
    );
    const newAvro = await legacyAvro(
      'new',
      'info',
      'new_details',
      { reading: 30n },
      { number: 3n },
    );
    const oldParquet = await legacyParquet('old', { reading: 90n, id: 20n });
    const newParquet = await legacyParquet('new', { reading: 40n });
    const orderByReading = (rows) =>
      rows.sort((a, b) => Number(a.reading - b.reading));
    for (const formatVersion of [1, 2, 3]) {
      let table = await LocalTable.create(
        join(path.table, String(formatVersion)),
        original,
        { formatVersion, properties: { [property]: mapping } },
      );
      table = await table.appendFiles(
        await Promise.all(
          [oldAvro, oldParquet].map((file) => table.describeDataFile(file)),
        ),
      );
      const oldSnapshot = table.metadata['current-snapshot-id'];
      const evolved = {
        ...original,
        fields: [
          { ...id, name: 'reading' },
          {
            ...details,
            name: 'info',
            type: { ...details.type, fields: [{ ...code, name: 'number' }] },
          },
          { ...id, id: 4, required: false },
          {
            id: 5,
            name: 'labels',
            required: false,
            type: {
              type: 'list',
              'element-id': 6,
              'element-required': false,
              element: {
                type: 'map',
                'key-id': 7,
                key: 'string',
                'value-id': 8,
                value: 'string',
                'value-required': false,
              },
            },
          },
        ],
      };
      table = await table.updateSchema(evolved);
      assert.deepEqual(JSON.parse(table.metadata.properties[property]), [
        { names: ['id', 'source.id', 'reading'], 'field-id': 1 },
        {
          names: ['details', 'info'],
          'field-id': 2,
          fields: [{ names: ['code', 'number'], 'field-id': 3 }],
        },
        { names: ['external_only'] },
        { names: [], 'field-id': 4 },
        {
          names: ['labels'],
          'field-id': 5,
          fields: [
            {
              names: ['element'],
              'field-id': 6,
              fields: [
                { names: ['key'], 'field-id': 7 },
                { names: ['value'], 'field-id': 8 },
              ],
            },
          ],
        },
      ]);
      table = await table.appendFiles(
        await Promise.all(
          [newAvro, newParquet].map((file) => table.describeDataFile(file)),
        ),
      );
      table = await table.append([
        { reading: 50n, info: { number: 5n }, id: 60n },
      ]);
      const columns = ['reading', 'info', 'id'];
      assert.deepEqual(
        orderByReading(await Array.fromAsync(table.scan({ columns }))),
        [
          { reading: 10n, info: { number: 1n }, id: null },
          { reading: 20n, info: null, id: null },
          { reading: 30n, info: { number: 3n }, id: null },
          { reading: 40n, info: null, id: null },
          { reading: 50n, info: { number: 5n }, id: 60n },
        ],
      );
      for (const reading of [10n, 20n, 30n, 40n]) {
        assert.deepEqual(
          await Array.fromAsync(
            table.scan({
              columns: ['reading'],
              where: { op: 'eq', column: 'reading', value: reading },
            }),
          ),
          [{ reading }],
        );
      }
      assert.deepEqual(
        sorted(await Array.fromAsync(table.scan({ snapshotId: oldSnapshot }))),
        [
          { id: 10n, details: { code: 1n } },
          { id: 20n, details: null },
        ],
      );
    }
  },
);

test(
  'reports physical Parquet layout details only when they describe the stored file',
  async (t) => {
    const path = await paths(t);
    const table = await LocalTable.create(path.table, schema, {
      formatVersion: 3,
      properties: {
        'encryption.key-id': fixtureMasterKeyId,
      },
    });
    const encrypted = await table.append([row(1, 'west')], {
      encryption,
      format: 'parquet',
    });
    const [task] = await encrypted.planFiles({ encryption });
    const modular = await table.describeDataFile(task.file.path, {
      keyMetadata: task.file.keyMetadata,
      encryption,
    });
    assert.deepEqual(modular.splitOffsets, task.file.splitOffsets);
    assert.deepEqual(modular.columnSizes, task.file.columnSizes);

    const sealed = sealFile(
      encodeParquet(schema, [row(2, 'east')]),
      encryptionWriter(table.metadata, encryption),
    );
    const source = join(path.root, 'stream.parquet');
    await writeFile(source, sealed.bytes);
    const stream = await table.describeDataFile(source, {
      keyMetadata: sealed.keyMetadata,
      encryption,
    });
    assert.equal(stream.splitOffsets, undefined);
    assert.equal(stream.columnSizes, null);
    assert.equal(stream.valueCounts.get(1), 1n);
    assert.equal(decodeSingleValue('long', stream.lowerBounds.get(1)), 2n);
    const imported = await encrypted.appendFiles([stream], { encryption });
    assert.deepEqual(
      sorted(await Array.fromAsync(imported.scan({ encryption }))),
      [row(1, 'west'), row(2, 'east')],
    );
  },
);
