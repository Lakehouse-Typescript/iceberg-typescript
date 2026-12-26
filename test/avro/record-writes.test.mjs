import assert from 'node:assert/strict';
import { test } from 'node:test';
import { compile, decodeAvro, decodeRows, encodeRows }
  from '../../dist/avro/index.js';
import { avroChunkEncoder } from '../../dist/avro/container/index.js';

test('writes Avro longs exactly across varint boundaries', () => {
  const long = compile('long');
  for (const shift of [31n, 34n, 41n, 48n, 53n, 55n, 59n, 62n, 63n]) {
    const edge = 1n << shift;
    for (const value of [edge - 1n, edge, -edge, -edge - 1n]) {
      if (BigInt.asIntN(64, value) !== value) {
        assert.throws(() => long.toBuffer(value), /Invalid Avro long/);
        continue;
      }
      let bits = value < 0n ? -2n * value - 1n : 2n * value;
      const expected = [];
      while (bits >= 128n) {
        expected.push(Number(bits % 128n) + 128);
        bits /= 128n;
      }
      expected.push(Number(bits));
      assert.deepEqual([...long.toBuffer(value)], expected);
    }
  }
});

test('flushes empty datums by count and large blocks by size', () => {
  const empty = avroChunkEncoder('null', {}, 'null');
  const chunks = [...empty.blocks(Array(1025).fill(null))];
  assert.deepEqual([...chunks[0]], [128, 16]);
  assert.equal(chunks[2].length, 0);
  assert.deepEqual([...chunks[4]], [2]);
  assert.equal(chunks[6].length, 0);
  assert.deepEqual([...empty.blocks([])], []);

  const strings = avroChunkEncoder('string', {}, 'null');
  const rows = ['a'.repeat(65533), 'b', '界'.repeat(24000), 'c'];
  const blocks = [...strings.blocks(rows)];
  assert.equal(blocks[2].length, 65536);
  const file = decodeAvro(Buffer.concat([...strings.header, ...blocks]));
  assert.deepEqual([...file.records], rows);
});

test('keeps nested field collisions and defaults local to each row', () => {
  const schema = {
    type: 'struct', 'schema-id': 0, fields: [{
      id: 1, name: 'item', required: true, type: {
        type: 'struct',
        fields: [
          { id: 2, name: 'a-b', type: 'long', required: true },
          {
            id: 3, name: 'a_x2Db', type: 'int', required: false,
            'write-default': 7,
          },
        ],
      },
    }],
  };
  const rows = [
    { item: { 'a-b': 1n, a_x2Db: 42 } },
    { item: { 'a-b': 2n } },
    { item: { 'a-b': 3n, a_x2Db: null } },
  ];
  const file = decodeAvro(encodeRows(schema, rows));
  assert.deepEqual([...decodeRows(file, schema)], [
    rows[0], { item: { 'a-b': 2n, a_x2Db: 7 } }, rows[2],
  ]);
  assert.throws(
    () => encodeRows(schema, [...rows, { item: { 'a-b': 4n, extra: 1 } }]),
    /Unknown field extra/,
  );
  assert.throws(() => encodeRows(schema, [...rows, { item: {} }]),
    /Missing required value for a-b/);
});
