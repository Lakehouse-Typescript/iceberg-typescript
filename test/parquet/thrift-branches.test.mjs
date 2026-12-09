import assert from 'node:assert/strict';
import test from 'node:test';
import {
  compactStruct,
  readCompactStruct,
  WireNumber,
  wireList,
  wireStruct,
  wireStructures,
  writeCompactStruct,
} from '../../dist/parquet/thrift.js';
import { ByteWriter } from
  '../../dist/parquet/write/pages/byte-writer.js';

function reader(bytes) {
  const data = Uint8Array.from(bytes);
  return {
    view: new DataView(data.buffer, data.byteOffset, data.byteLength),
    offset: 0,
  };
}

function decode(bytes, depth = 0) {
  return readCompactStruct(reader(bytes), depth);
}

function invalid(run, code = 'CORRUPT_DATA') {
  assert.throws(run, { icebergCode: code });
}

function compactVarint(value) {
  const bytes = [];
  while (value > 0x7f) {
    bytes.push((value & 0x7f) | 0x80);
    value >>>= 7;
  }
  bytes.push(value);
  return bytes;
}

test('validates wire values and malformed compact protocol inputs', () => {
  assert.deepEqual(wireList([]), []);
  assert.equal(wireList({}), undefined);
  assert.deepEqual(wireStruct({ field_1: true }), { field_1: true });
  assert.equal(wireStruct(null), undefined);
  assert.equal(wireStruct(new Uint8Array()), undefined);
  assert.equal(wireStruct(new WireNumber(3, 1)), undefined);
  assert.deepEqual(wireStructures([{}], 'metadata'), [{}]);
  invalid(() => wireStructures({}, 'metadata'));
  invalid(() => wireStructures([null], 'metadata'));

  assert.deepEqual(decode([0x13, 0x80, 0]), { field_1: -128 });
  const int32 = decode(compactStruct({ field_1: -2_147_483_648 }));
  assert.deepEqual(int32, { field_1: -2_147_483_648 });
  invalid(() => decode([0x15, 0x80, 0x80, 0x80, 0x80, 0x10]));
  invalid(() => decode(compactStruct({
    field_1: new WireNumber(4, 32_768),
  })));
  invalid(() => decode([0x17]));
  invalid(() => decode([0x18, 4, 1]));
  invalid(() => decode([0x19, 0x20]));
  invalid(() => decode([0x19, 0x12, 3, 0]));
  assert.deepEqual(decode([0x19, 0x12, 0, 0]), { field_1: [false] });
  assert.deepEqual(decode([0x19, 0x11, 2, 0]), { field_1: [false] });
  invalid(() => decode([0x1a, 0]), 'UNSUPPORTED_FEATURE');
});

test('decodes high field IDs and reports missing stops or deep nesting', () => {
  assert.deepEqual(decode(compactStruct({ field_64: true })), {
    field_64: true,
  });
  invalid(() => decode([0x15, 0]));
  invalid(() => readCompactStruct(reader([0]), 256), 'DATA_SIZE_LIMIT');
  invalid(() => decode([0x19, ...Array(257).fill(0x19)]), 'DATA_SIZE_LIMIT');
});

test('bounds compact lists and fuzzes malformed wire values', () => {
  invalid(() => decode([
    0x19, 0xf5, ...compactVarint(1_000_001),
  ]), 'DATA_SIZE_LIMIT');

  let state = 0x6d2b79f5;
  const random = () => {
    state ^= state << 13;
    state ^= state >>> 17;
    state ^= state << 5;
    return state >>> 0;
  };
  for (let sample = 0; sample < 2_000; sample++) {
    const bytes = Uint8Array.from(
      { length: random() % 96 },
      () => random() & 0xff,
    );
    try {
      decode(bytes);
    } catch (error) {
      assert.ok(error instanceof Error);
      assert.equal(typeof error.icebergCode, 'string');
    }
  }
});

test('rejects malformed writer values and handles ordered fields', () => {
  invalid(() => compactStruct({ field_1: null }), 'UNSUPPORTED_FEATURE');
  invalid(() => compactStruct({ field_0: true }), 'INVALID_ARGUMENT');
  invalid(() => writeCompactStruct(new ByteWriter(), {
    field_2: true,
    field_1: true,
  }, true), 'INVALID_ARGUMENT');

  const output = new ByteWriter();
  writeCompactStruct(output, { field_1: true, field_2: 'ok' }, true);
  assert.deepEqual(decode(output.getBytes()), {
    field_1: true,
    field_2: new TextEncoder().encode('ok'),
  });
  const extended = new ByteWriter();
  writeCompactStruct(extended, { field_40: true }, true);
  assert.deepEqual(decode(extended.getBytes()), { field_40: true });

  invalid(() => compactStruct({
    field_1: [new WireNumber(3, 1), 2],
  }), 'INVALID_ARGUMENT');
  invalid(() => compactStruct({ field_1: [1, 'not an integer'] }),
    'INVALID_ARGUMENT');
  invalid(() => compactStruct({ field_1: [1.5, 'not a double'] }),
    'INVALID_ARGUMENT');
  invalid(() => compactStruct({ field_1: [[], 1] }), 'INVALID_ARGUMENT');
  invalid(() => compactStruct({
    field_1: [{}, new Uint8Array()],
  }), 'INVALID_ARGUMENT');
  invalid(() => compactStruct({
    field_1: [new Uint8Array(), 1],
  }), 'INVALID_ARGUMENT');
  assert.deepEqual(decode(compactStruct({
    field_1: [new WireNumber(7, 1.25)],
  })), { field_1: [1.25] });
});
