import assert from 'node:assert/strict';
import test from 'node:test';
import { compile } from '../../dist/avro/schema/type.js';
import {
  primitives,
  unionLayout,
} from '../../dist/avro/schema/layout.js';

test('rejects invalid collection, fixed, enum, and record values', () => {
  assert.throws(() => compile({ type: 'array', items: 'int' }).toBuffer({}), {
    icebergCode: 'INVALID_ARGUMENT',
    message: 'Invalid Avro array',
  });
  assert.throws(() => compile({ type: 'map', values: 'int' }).toBuffer([]), {
    icebergCode: 'INVALID_ARGUMENT',
    message: 'Invalid Avro map',
  });
  assert.throws(() => compile({
    type: 'fixed', name: 'Digest', size: 2,
  }).toBuffer(Buffer.of(1)), {
    icebergCode: 'INVALID_ARGUMENT',
    message: 'Invalid Avro fixed value',
  });
  assert.throws(() => compile({
    type: 'fixed', name: 'EmptyDigest', size: 0,
  }), {
    icebergCode: 'INVALID_ARGUMENT',
    message: 'Invalid Avro fixed size',
  });
  assert.throws(() => compile({
    type: 'record', name: 'Row', fields: [],
  }).toBuffer(null), {
    icebergCode: 'INVALID_ARGUMENT',
    message: 'Invalid Avro record',
  });
});

test('validates enum symbols, defaults, values, and encoded indexes', () => {
  for (const symbols of [[], ['duplicate', 'duplicate'], ['bad-name']]) {
    assert.throws(() => compile({ type: 'enum', name: 'Invalid', symbols }), {
      icebergCode: 'INVALID_ARGUMENT',
      message: 'Invalid Avro enum symbols',
    });
  }
  assert.throws(() => compile({
    type: 'enum', name: 'InvalidDefault', symbols: ['ready'], default: 'done',
  }), {
    icebergCode: 'INVALID_ARGUMENT',
    message: 'Invalid Avro enum default',
  });

  const type = compile({ type: 'enum', name: 'State', symbols: ['ready'] });
  assert.throws(() => type.toBuffer(1), {
    icebergCode: 'INVALID_ARGUMENT',
    message: 'Invalid Avro enum symbol',
  });
  assert.throws(() => type.fromBuffer(Buffer.of(2)), {
    icebergCode: 'CORRUPT_DATA',
    message: 'Invalid Avro enum index',
  });
});

test('validates union layouts and only unwraps one named branch', () => {
  assert.throws(() => compile([]), {
    icebergCode: 'INVALID_ARGUMENT',
    message: 'Invalid Avro union branches',
  });
  assert.throws(() => compile(['int', 'int']), {
    icebergCode: 'INVALID_ARGUMENT',
    message: 'Invalid Avro union branches',
  });

  const type = compile(['int', 'float']);
  assert.equal(type.fromBuffer(type.toBuffer({ int: 5 })).unwrap(), 5);
  assert.equal(type.fromBuffer(type.toBuffer({ float: 1.5 })).unwrap(), 1.5);
  for (const value of [3, {}, { int: 1, float: 1.5 }]) {
    assert.throws(() => type.toBuffer(value), {
      icebergCode: 'INVALID_ARGUMENT',
      message: 'Invalid Avro union value',
    });
  }

  const primitive = compile(['null', 'int']);
  assert.equal(primitive.fromBuffer(primitive.toBuffer(null)), null);
  assert.equal(primitive.fromBuffer(primitive.toBuffer(3)), 3);

  const nullableWrapped = compile(['null', 'int', 'float']);
  assert.equal(
    nullableWrapped.fromBuffer(nullableWrapped.toBuffer(null)), null,
  );
  assert.equal(nullableWrapped.fromBuffer(
    nullableWrapped.toBuffer({ int: 4 }),
  ).unwrap(), 4);

  const enumUnion = compile([
    { type: 'enum', name: 'Status', symbols: ['ready'] }, 'string',
  ]);
  assert.equal(enumUnion.fromBuffer(
    enumUnion.toBuffer({ Status: 'ready' }),
  ).unwrap(), 'ready');

  const invalidIndex = compile(['int', 'string', 'boolean']);
  assert.throws(() => invalidIndex.fromBuffer(Buffer.of(10)), {
    icebergCode: 'CORRUPT_DATA',
    message: 'Invalid Avro union index',
  });

  const writer = compile({
    type: 'record',
    name: 'UnionReader',
    fields: [
      { name: 'skipped', type: ['int', 'string', 'boolean'] },
      { name: 'value', type: 'int' },
    ],
  });
  const reader = compile({
    type: 'record',
    name: 'UnionReader',
    fields: [{ name: 'value', type: 'int' }],
  });
  assert.throws(() => reader.fromBuffer(
    Buffer.of(10), reader.createResolver(writer),
  ), {
    icebergCode: 'CORRUPT_DATA',
    message: 'Invalid Avro union index',
  });

  const layout = unionLayout([primitives.get('int')]);
  assert.throws(() => layout.wrap(1, 5), {
    icebergCode: 'CORRUPT_DATA',
    message: 'Invalid Avro union index',
  });
});
