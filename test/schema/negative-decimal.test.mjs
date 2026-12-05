import { scanArrow } from 'iceberg-typescript/arrow';
import assert from 'node:assert/strict';
import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { test } from 'node:test';
import { LocalTable } from 'iceberg-typescript/table';
import { parseMetadata, RestCatalog, stringifyIcebergJson }
  from 'iceberg-typescript';
import {
  serializeIcebergPredicate,
} from 'iceberg-typescript/expressions';
import {
  compareValues,
  decodeSingleValue,
  encodeSingleValue,
} from '../../dist/metrics/index.js';
import { bindPredicate } from '../../dist/predicate/index.js';
import { parseRestPredicate } from '../../dist/catalog/rest/expressions.js';
import { decimalValue, formatDecimal } from '../../dist/values/index.js';

const base = {
  type: 'struct',
  'schema-id': 0,
  fields: [{ id: 1, name: 'id', type: 'int', required: true }],
};
const type = 'decimal(38, -2)';
const large = '9007199254740993123456E+2';
const projected = {
  ...base,
  fields: [
    ...base.fields,
    {
      id: 2,
      name: 'amount',
      type,
      required: true,
      'initial-default': '900719925474099312345600',
      'write-default': large,
    },
  ],
};

for (const formatVersion of [1, 2]) {
  test(
    `v${formatVersion} validates negative-scale schemas before publication`,
    async (t) => {
      const dir = await mkdtemp(join(tmpdir(), 'iceberg-negative-decimal-'));
      t.after(() => rm(dir, { force: true, recursive: true }));
      const amount = { id: 2, name: 'amount', type, required: false };
      const schema = { ...base, fields: [...base.fields, amount] };
      const rejection = { icebergCode: 'UNSUPPORTED_FEATURE',
        message: /negative-scale Iceberg decimal/ };
      const create = (definition) =>
        LocalTable.create(dir, definition, { formatVersion });
      await assert.rejects(create(schema), rejection);
      const table = await create(base);
      await assert.rejects(table.updateSchema(schema), rejection);
      const refreshed = await table.refresh();
      assert.equal(refreshed.metadataLocation, table.metadataLocation);
      const existing = {
        ...table.metadata, schemas: [schema], 'last-column-id': 2,
        ...(formatVersion === 1 && { schema }),
      };
      assert.deepEqual(parseMetadata(stringifyIcebergJson(existing)).schemas,
        [schema]);

      const catalog = await RestCatalog.connect('https://catalog.example', {
        fetch: (url) => {
          assert.equal(new URL(url).pathname, '/v1/config');
          return Response.json({ defaults: {}, overrides: {} });
        },
      });
      const id = { namespace: ['ns'], name: 'decimals' };
      await assert.rejects(
        catalog.createTable(id, schema, { formatVersion }),
        rejection,
      );
    },
  );
}

test(
  'serializes negative-scale defaults and scans old files by the evolved schema',
  async (t) => {
    const dir = await mkdtemp(join(tmpdir(), 'iceberg-negative-decimal-'));
    t.after(() => rm(dir, { force: true, recursive: true }));
    let table = await LocalTable.create(dir, base, { formatVersion: 3 });
    for (const [id, format] of ['avro', 'parquet', 'orc'].entries()) {
      table = await table.append([{ id }], { format });
    }
    table = await table.updateSchema(projected);
    const reopen = await LocalTable.open(dir);
    assert.deepEqual(reopen.schema.fields[1], {
      ...projected.fields[1],
      'initial-default': large,
    });
    assert.deepEqual(
      (await Array.fromAsync(reopen.scan())).sort((a, b) => a.id - b.id),
      [0, 1, 2].map((id) => ({ id, amount: large })),
    );
    const [batch] = await Array.fromAsync(
      scanArrow(reopen, { columns: ['amount'] }),
    );
    assert.equal(batch.schema.fields[0].type.scale, -2);
    assert.equal(batch.schema.fields[0].type.precision, 38);
    const previous = reopen.metadataLocation;
    for (const format of ['avro', 'parquet']) {
      await assert.rejects(
        reopen.append([{ id: 3 }], { format }),
        /cannot write negative-scale Iceberg decimal/,
      );
    }
    await assert.rejects(
      reopen.append([{ id: 3 }], { format: 'orc' }),
      /physical decimal precision exceeds 38/,
    );
    assert.equal((await LocalTable.open(dir)).metadataLocation, previous);
  },
);

test('keeps negative-scale typed literals and binary bounds exact', () => {
  const predicate = {
    op: 'eq',
    left: { type: 'reference', id: 2 },
    right: {
      type: 'literal',
      'data-type': type,
      value: 900719925474099312345600n,
    },
  };
  const wire = serializeIcebergPredicate(projected, predicate);
  assert.deepEqual(wire.right, {
    type: 'literal',
    'data-type': type,
    value: large,
  });
  const bound = bindPredicate(projected, parseRestPredicate(projected, wire));
  assert.equal(bound.evaluate({ amount: large }), true);
  assert.equal(bound.evaluate({ amount: '9007199254740993123457E+2' }), false);

  assert.deepEqual(encodeSingleValue(type, '-123E+2'), Buffer.of(0x85));
  const encoded = encodeSingleValue(type, large);
  assert.equal(decodeSingleValue(type, encoded), large);
  assert.equal(compareValues(type, '9E+3', '91E+2'), -1);
  assert.equal(formatDecimal(0n, -3), '0E+3');
  assert.equal(decimalValue('decimal(1,-2147483648)', '9E+2147483648'), 9n);
  assert.equal(formatDecimal(9n, -2147483648), '9E+2147483648');
  assert.throws(() => decimalValue(type, '12E+999999999999'), /precision/);
  assert.throws(() => decimalValue(type, '123'), /scale/);
  assert.throws(
    () => decimalValue('decimal(1,-2147483649)', '1E+2147483649'),
    /Invalid decimal type/,
  );
});
