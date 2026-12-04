import assert from 'node:assert/strict';
import test from 'node:test';
import { avroType } from '../../dist/avro/table/schema.js';
import { compile } from '../../dist/avro/schema/type.js';

function record(name, fields) {
  return { type: 'record', name, fields };
}

function expectIncompatible(run) {
  assert.throws(run, { icebergCode: 'INVALID_ARGUMENT' });
}

test('writes geospatial Iceberg fields as Avro bytes', () => {
  assert.equal(avroType('geometry', 1), 'bytes');
  assert.equal(avroType('geography', 2), 'bytes');
});

test('reports truncated, trailing, and invalid Avro datum cursors', () => {
  const type = compile('long');
  assert.throws(() => type.fromBuffer(Buffer.alloc(0)), {
    icebergCode: 'CORRUPT_DATA',
    message: 'Truncated Avro record',
  });
  assert.throws(() => type.fromBuffer(Buffer.concat([
    type.toBuffer(4n), Buffer.of(0),
  ])), {
    icebergCode: 'CORRUPT_DATA',
    message: 'Unexpected data after Avro datum',
  });
  assert.deepEqual(type.decode(Buffer.of(0), 0, (cursor) => {
    cursor.pos = 2;
    return 4n;
  }), { value: undefined, offset: -1 });
});

test('resolves compatible union branches and rejects incompatible branches', () => {
  const writerUnion = compile(['int', 'string']);
  const readerLong = compile('long');
  const resolveLong = readerLong.createResolver(writerUnion);
  assert.throws(() => readerLong.fromBuffer(
    writerUnion.toBuffer('wrong branch'), resolveLong,
  ), { icebergCode: 'CORRUPT_DATA' });

  const readerUnion = compile(['null', 'long']);
  const writerInt = compile('int');
  assert.equal(readerUnion.fromBuffer(
    writerInt.toBuffer(7), readerUnion.createResolver(writerInt),
  ), 7n);
  expectIncompatible(() => compile(['null', 'boolean'])
    .createResolver(compile('string')));
  expectIncompatible(() => compile('int')
    .createResolver(compile(['string', 'bytes'])));
});

test('applies record defaults, skips removed fields, and rejects bad matches', () => {
  const writer = compile(record('row', [
    { name: 'id', type: 'int' },
    { name: 'removed', type: 'string' },
  ]));
  const reader = compile(record('row', [
    { name: 'id', type: 'long' },
    { name: 'added', type: 'int', default: 9 },
  ]));
  assert.deepEqual({ ...reader.fromBuffer(writer.toBuffer({
    id: 3,
    removed: 'skip me',
  }), reader.createResolver(writer)) }, { id: 3n, added: 9 });

  expectIncompatible(() => compile(record('other', [
    { name: 'id', type: 'int' },
  ])).createResolver(compile(record('row', [
    { name: 'id', type: 'int' },
  ]))));
  expectIncompatible(() => compile(record('row', [
    { name: 'id', type: 'int' },
    { name: 'missing', type: 'int' },
  ])).createResolver(compile(record('row', [
    { name: 'id', type: 'int' },
  ]))));
  expectIncompatible(() => compile(record('row', [
    { name: 'id', type: 'int' },
    { name: 'other', aliases: ['id'], type: 'int' },
  ])).createResolver(compile(record('row', [
    { name: 'id', type: 'int' },
  ]))));
});

test('resolves enums by name and rejects unsupported primitive promotions', () => {
  const writerEnum = compile({
    type: 'enum', name: 'Color', symbols: ['red', 'blue'],
  });
  const readerEnum = compile({
    type: 'enum', name: 'Color', symbols: ['red', 'green'], default: 'red',
  });
  assert.equal(readerEnum.fromBuffer(writerEnum.toBuffer('blue'),
    readerEnum.createResolver(writerEnum)), 'red');
  const strictReaderEnum = compile({
    type: 'enum', name: 'Color', symbols: ['red', 'green'],
  });
  assert.throws(() => strictReaderEnum.fromBuffer(
    writerEnum.toBuffer('blue'), strictReaderEnum.createResolver(writerEnum),
  ), { icebergCode: 'CORRUPT_DATA' });
  expectIncompatible(() => compile({
    type: 'enum', name: 'Shape', symbols: ['circle'],
  }).createResolver(compile({
    type: 'enum', name: 'OtherShape', symbols: ['circle'],
  })));

  for (const [readerType, writerType] of [
    ['long', 'boolean'],
    ['float', 'double'],
    ['double', 'boolean'],
    ['bytes', 'int'],
    ['string', 'int'],
  ]) {
    expectIncompatible(() => compile(readerType)
      .createResolver(compile(writerType)));
  }
});

test('resolves Avro arrays, maps, fixed values, and primitive promotions', () => {
  const writerArray = compile({ type: 'array', items: 'int' });
  const readerArray = compile({ type: 'array', items: 'long' });
  assert.deepEqual(readerArray.fromBuffer(writerArray.toBuffer([1, 2]),
    readerArray.createResolver(writerArray)), [1n, 2n]);

  const writerMap = compile({ type: 'map', values: 'int' });
  const readerMap = compile({ type: 'map', values: 'long' });
  assert.deepEqual(readerMap.fromBuffer(writerMap.toBuffer({ a: 3 }),
    readerMap.createResolver(writerMap)), { a: 3n });

  const fixed = { type: 'fixed', name: 'Digest', size: 2 };
  const writerFixed = compile(fixed);
  const readerFixed = compile({ ...fixed });
  assert.deepEqual(readerFixed.fromBuffer(
    writerFixed.toBuffer(Buffer.of(1, 2)),
    readerFixed.createResolver(writerFixed),
  ), Buffer.of(1, 2));

  for (const [readerSchema, writerSchema, input, expected] of [
    ['long', 'int', 4, 4n],
    ['float', 'int', 4, 4],
    ['float', 'long', 4n, 4],
    ['double', 'int', 4, 4],
    ['double', 'float', 1.25, 1.25],
    ['double', 'long', 4n, 4],
    ['bytes', 'string', 'data', Buffer.from('data')],
    ['string', 'bytes', Buffer.from('data'), 'data'],
  ]) {
    const writer = compile(writerSchema);
    const reader = compile(readerSchema);
    assert.deepEqual(reader.fromBuffer(writer.toBuffer(input),
      reader.createResolver(writer)), expected);
  }
});
