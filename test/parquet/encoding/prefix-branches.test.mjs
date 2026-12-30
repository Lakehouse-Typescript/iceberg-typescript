import assert from 'node:assert/strict';
import test from 'node:test';
import {
  parquetEncodingId as encodings,
} from '../../../dist/parquet/format.js';
import { ByteWriter } from '../../../dist/parquet/write/pages/byte-writer.js';
import { writeDeltaInt32 } from '../../../dist/parquet/delta.js';
import { decodeFlatPagePrefix } from
  '../../../dist/parquet/read/pages/prefix.js';

function decoder(type) {
  return {
    column: { type },
    convert: undefined,
    levels: { definition: 0, repetition: 0 },
  };
}

function threeBitPayload(present, trailing = 0) {
  const groups = Math.ceil(present / 8);
  const payload = new Uint8Array(2 + groups * 3 + trailing);
  payload[0] = 3;
  payload[1] = (groups << 1) | 1;
  return payload;
}

test(
  'handles eight-entry fast paths and rejects malformed three-bit runs',
  () => {
    const partial = decodeFlatPagePrefix(
      threeBitPayload(257),
      257,
      encodings.RLE_DICTIONARY,
      { values: ['only'] },
      decoder('INT32'),
      undefined,
      128,
      257,
    );
    assert.deepEqual(partial.values, Array(128).fill('only'));

    const values = Array.from(
      { length: 8 },
      (_, index) => `value-${index}`,
    );
    const decoded = decodeFlatPagePrefix(
      threeBitPayload(256),
      256,
      encodings.RLE_DICTIONARY,
      { values },
      decoder('INT32'),
      undefined,
      128,
      256,
    );
    assert.deepEqual(decoded.values, Array(128).fill(values[0]));

    assert.throws(() => decodeFlatPagePrefix(
      threeBitPayload(256, 1),
      256,
      encodings.RLE_DICTIONARY,
      { values: ['only'] },
      decoder('INT32'),
      undefined,
      128,
      256,
    ), { icebergCode: 'CORRUPT_DATA' });

    const invalidUpperHalf = threeBitPayload(256);
    invalidUpperHalf[3] = 0x10;
    assert.throws(() => decodeFlatPagePrefix(
      invalidUpperHalf,
      256,
      encodings.RLE_DICTIONARY,
      { values: ['only'] },
      decoder('INT32'),
      undefined,
      128,
      256,
    ), { icebergCode: 'CORRUPT_DATA' });
  },
);

test('rejects trailing values in a Parquet delta page', () => {
  const writer = new ByteWriter();
  writeDeltaInt32(writer, Int32Array.from([10, 13, 16, 19]));
  const payload = new Uint8Array(writer.getBytes().length + 1);
  payload.set(writer.getBytes());

  assert.throws(() => decodeFlatPagePrefix(
    payload,
    4,
    encodings.DELTA_BINARY_PACKED,
    undefined,
    decoder('INT32'),
    undefined,
    2,
    4,
  ), { icebergCode: 'CORRUPT_DATA' });
});
