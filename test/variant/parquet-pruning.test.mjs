import assert from 'node:assert/strict';
import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { test } from 'node:test';
import { LocalTable } from '../../dist/entrypoints/table.js';
import {
  encodeVariantDictionary,
  encodeVariantObject,
} from '../../dist/variant/index.js';
import { extractVariant } from '../../dist/variant/values.js';
import {
  fixtureEncryption as encryption,
  fixtureMasterKeyId,
} from '../encryption/encryption-fixture.mjs';
import {
  compare,
  extract,
  long,
  observeReads,
  properties,
  scalar,
  schema,
} from './parquet-pruning-fixture.mjs';

const padding = (index) => String(index).padStart(1024, 'a');

function string(text) {
  const bytes = Buffer.from(text);
  return Uint8Array.of((bytes.length << 2) | 1, ...bytes);
}

function debugBytes(index) {
  const bytes = Buffer.alloc(4101, 97);
  bytes[0] = 60;
  bytes.writeUInt32LE(4096, 1);
  bytes.writeUInt32LE(index, 5);
  return bytes;
}

function rowGroupFor(columns, value) {
  return columns.findIndex(
    (column) =>
      column.statistics.min_value <= value &&
      column.statistics.max_value >= value,
  );
}

test(
  'Parquet Variant pruning skips unrelated groups and retains binary matches, row IDs, and deletion vectors',
  async (t) => {
    const dir = await mkdtemp(
      join(tmpdir(), 'iceberg-variant-parquet-groups-'),
    );
    t.after(() => rm(dir, { recursive: true, force: true }));
    let table = await LocalTable.create(dir, schema, {
      formatVersion: 3,
      properties,
    });
    const id = (index) => {
      if (index === 70) {
        return Uint8Array.of(20, 47, 0, 0, 0);
      }
      if (index === 84) {
        return Uint8Array.of(0);
      }
      return long(index);
    };
    table = await table.append(
      Array.from({ length: 95 }, (_, index) => ({
        id: BigInt(index),
        payload: scalar(id(index)),
        padding: padding(index),
      })),
    );
    const { opened, file, columns, readGroups } = await observeReads(table);
    const path = ['payload', 'typed_value'];
    const typed = columns(path);
    assert.ok(typed.length > 5);
    const normal = rowGroupFor(typed, 47n);
    const fallback = rowGroupFor(typed, 71n);
    assert.ok(normal >= 0 && fallback > normal);
    assert.deepEqual(
      Buffer.from(
        columns(['payload', 'value'])[rowGroupFor(typed, 85n)].statistics
          .min_value,
      ),
      Buffer.of(0),
    );

    const where = compare('eq', extract(), 47n);
    const options = { where, columns: ['id'], lineage: true };
    assert.deepEqual(await Array.fromAsync(opened.scan(options)), [
      { id: 47n, _row_id: 47n, _last_updated_sequence_number: 1n },
      { id: 70n, _row_id: 70n, _last_updated_sequence_number: 1n },
    ]);
    assert.deepEqual(readGroups(path), [normal, fallback]);
    table = await table.deletePositions([{ path: file.path, position: 47n }]);
    assert.deepEqual(await Array.fromAsync(table.scan(options)), [
      { id: 70n, _row_id: 70n, _last_updated_sequence_number: 1n },
    ]);
  },
);

test(
  'encrypted Parquet prunes nested Variant fields with partial objects and literal member names',
  async (t) => {
    const dir = await mkdtemp(
      join(tmpdir(), 'iceberg-variant-parquet-encrypted-groups-'),
    );
    t.after(() => rm(dir, { recursive: true, force: true }));
    const names = ['__proto__', 'a.b', 'debug', 'extra', 'score'];
    const dictionary = encodeVariantDictionary(names);
    const object = (fields) =>
      encodeVariantObject(
        new Map(
          fields.map(([name, bytes]) => [
            name,
            { id: names.indexOf(name), bytes },
          ]),
        ),
      );
    let table = await LocalTable.create(dir, schema, {
      formatVersion: 3,
      properties: {
        ...properties,
        'encryption.key-id': fixtureMasterKeyId,
      },
    });
    table = await table.append(
      Array.from({ length: 95 }, (_, index) => ({
        id: BigInt(index),
        padding: padding(index),
        payload: {
          metadata: dictionary,
          value: object([
            [
              'a.b',
              object([
                ['score', long(index)],
                ['__proto__', string(index === 47 ? 'yes' : 'no')],
                ['debug', debugBytes(index)],
              ]),
            ],
            ['extra', index % 2 ? string('outside layout') : long(index)],
          ]),
        },
      })),
      { encryption },
    );
    const { opened, columns, readGroups } = await observeReads(
      table,
      encryption,
    );
    const path = [
      'payload',
      'typed_value',
      'a.b',
      'typed_value',
      'score',
      'typed_value',
    ];
    const typed = columns(path);
    const expected = rowGroupFor(typed, 47n);
    assert.ok(typed.length > 5 && expected >= 0);
    assert.ok(
      columns(['payload', 'value']).every(
        (column) => column.statistics.null_count === 0n,
      ),
    );
    const where = {
      op: 'and',
      predicates: [
        {
          op: 'in',
          child: extract(['a.b', 'score']),
          values: [{ type: 'literal', value: 47n }],
        },
        compare('starts-with', extract(['a.b', '__proto__'], 'string'), 'ye'),
      ],
    };
    assert.deepEqual(
      await Array.fromAsync(
        opened.scan({ columns: ['id'], where, encryption }),
      ),
      [{ id: 47n }],
    );
    assert.deepEqual(readGroups(path), [expected]);
    const sibling = [
      'payload',
      'typed_value',
      'a.b',
      'typed_value',
      'debug',
      'typed_value',
    ];
    assert.deepEqual(readGroups(sibling), []);
  },
);

test(
  'predicate-only Variant projection skips sibling pages and respects other uses of the field',
  async (t) => {
    const dir = await mkdtemp(
      join(tmpdir(), 'iceberg-variant-parquet-projection-'),
    );
    t.after(() => rm(dir, { recursive: true, force: true }));
    const names = ['debug', 'late', 'score', 'status'];
    const metadata = encodeVariantDictionary(names);
    const object = (fields) => ({
      metadata,
      value: encodeVariantObject(
        new Map(
          fields.map(([name, bytes]) => [
            name,
            { id: names.indexOf(name), bytes },
          ]),
        ),
      ),
    });
    let table = await LocalTable.create(dir, schema, {
      formatVersion: 3,
      properties: {
        ...properties,
        'write.parquet.row-group-size-bytes': '48000',
      },
    });
    table = await table.append(
      Array.from({ length: 95 }, (_, index) => ({
        id: BigInt(index),
        padding: padding(index),
        payload:
          index === 71
            ? scalar(Uint8Array.of(0))
            : object([
                ['debug', debugBytes(index)],
                [
                  'score',
                  index === 70 ? Uint8Array.of(20, 47, 0, 0, 0) : long(index),
                ],
                ['status', string(index === 48 ? 'match' : 'other')],
                ...(index === 49 ? [['late', long(index)]] : []),
              ]),
      })),
    );
    const { opened, columns, readGroups, reads } = await observeReads(table);
    const debug = ['payload', 'typed_value', 'debug', 'typed_value'];
    const score = ['payload', 'typed_value', 'score', 'typed_value'];
    const status = ['payload', 'typed_value', 'status', 'typed_value'];
    const expected = rowGroupFor(columns(score), 47n);
    assert.ok(
      expected >= 0 && columns(debug)[expected].total_compressed_size > 8192n,
    );
    const where = {
      op: 'or',
      predicates: [
        compare('eq', extract(['score']), 47n),
        compare('eq', extract(['status'], 'string'), 'match'),
      ],
    };
    assert.deepEqual(
      await Array.fromAsync(opened.scan({ where, columns: ['id'] })),
      [{ id: 47n }, { id: 48n }, { id: 70n }],
    );
    assert.ok(readGroups(score).includes(expected));
    assert.ok(readGroups(status).includes(expected));
    assert.deepEqual(readGroups(debug), []);

    reads.length = 0;
    const full = await Array.fromAsync(
      opened.scan({ where, columns: ['id', 'payload'] }),
    );
    assert.deepEqual(
      full.map((row) => row.id),
      [47n, 48n, 70n],
    );
    assert.equal(
      Buffer.from(
        extractVariant(full[0].payload, ['debug'], 'binary'),
      ).readUInt32LE(),
      47,
    );
    assert.ok(readGroups(debug).includes(expected));

    reads.length = 0;
    assert.deepEqual(
      await Array.fromAsync(
        opened.scan({
          where,
          columns: ['id'],
          filter: (row) =>
            Buffer.from(
              extractVariant(row.payload, ['debug'], 'binary'),
            ).readUInt32LE() === 47,
        }),
      ),
      [{ id: 47n }],
    );
    assert.ok(readGroups(debug).includes(expected));

    reads.length = 0;
    const indirect = {
      type: 'apply',
      function: 'identity',
      arguments: [extract(['debug'], 'binary')],
    };
    assert.deepEqual(
      await Array.fromAsync(
        opened.scan({
          columns: ['id'],
          where: {
            op: 'and',
            predicates: [
              where,
              compare('eq', indirect, debugBytes(47).subarray(5)),
            ],
          },
        }),
      ),
      [{ id: 47n }],
    );
    assert.ok(readGroups(debug).includes(expected));

    assert.deepEqual(
      await Array.fromAsync(
        opened.scan({
          columns: ['id'],
          where: {
            op: 'or',
            predicates: [where, compare('eq', extract(['late']), 49n)],
          },
        }),
      ),
      [{ id: 47n }, { id: 48n }, { id: 49n }, { id: 70n }],
    );
    assert.deepEqual(
      await Array.fromAsync(
        opened.scan({
          columns: ['id'],
          where: {
            op: 'not',
            predicate: { op: 'not-null', child: extract(['score']) },
          },
        }),
      ),
      [{ id: 71n }],
    );
  },
);
