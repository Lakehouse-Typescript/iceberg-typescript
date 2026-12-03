import assert from 'node:assert/strict';
import test from 'node:test';
import {
  copyUtf8Spans,
  deferredUtf8Backing,
  packUtf8,
  packUtf8Dictionary,
  retainedUtf8Bytes,
  unpackUtf8,
  validity,
  writeOffset,
} from '../../dist/rows/packed-utf8.js';

test('tracks nulls and rejects invalid UTF-8 values and offsets', () => {
  assert.deepEqual(validity([]), { length: 0, nullCount: 0 });
  assert.deepEqual(validity(['a', null, 'b', null]), {
    length: 4,
    nullCount: 2,
    nullBitmap: Uint8Array.of(0b0101),
  });
  const packed = packUtf8(['a', null, 'é'], 'label');
  assert.deepEqual(unpackUtf8(packed), ['a', null, 'é']);
  assert.throws(() => packUtf8([42], 'label'), {
    icebergCode: 'INVALID_ARGUMENT',
  });

  const offsets = new Int32Array(2);
  writeOffset(offsets, 1, 7);
  assert.deepEqual(offsets, Int32Array.of(0, 7));
  assert.throws(() => writeOffset(offsets, 0, 0x80000000), {
    icebergCode: 'DATA_SIZE_LIMIT',
  });
});

test('honors UTF-8 byte budgets and separately encodes unmatched surrogates', () => {
  assert.equal(packUtf8(['a'], 'label', 7), undefined);
  assert.equal(packUtf8([null], 'label', 8), undefined);
  assert.equal(packUtf8(['abc'], 'label', 10), undefined);
  assert.equal(packUtf8(['é'], 'label', 9), undefined);

  const unicode = packUtf8(['é'], 'label');
  assert.deepEqual(unicode.data, Uint8Array.of(0xc3, 0xa9));
  const separated = packUtf8(['\ud83d', '\ude00'], 'label');
  assert.deepEqual([...separated.valueOffsets], [0, 3, 6]);
  assert.deepEqual(unpackUtf8(separated), ['�', '�']);

  const long = packUtf8(['x'.repeat(4 * 1024 * 1024 + 1)], 'label');
  assert.equal(long.data.byteLength, 4 * 1024 * 1024 + 1);
});

test('packs dictionary pages with and without nulls and enforces budgets', () => {
  const longValue = 'x'.repeat(40);
  const dictionary = packUtf8(['a', longValue, 'bc'], 'label');
  const nullable = packUtf8Dictionary(
    dictionary,
    Uint8Array.of(0, 1, 2),
    4,
    Uint8Array.of(1, 1, 1, 0),
    Infinity,
    'ORC',
  );
  assert.ok(nullable);
  assert.deepEqual(unpackUtf8(nullable), ['a', longValue, 'bc', null]);
  assert.equal(retainedUtf8Bytes(nullable),
    nullable.data.byteLength + nullable.valueOffsets.byteLength + 1);

  const sparse = packUtf8Dictionary(
    dictionary, Uint8Array.of(2, 0), 2, undefined, Infinity, 'ORC',
  );
  assert.deepEqual(unpackUtf8(sparse), ['bc', 'a']);
  assert.equal(
    packUtf8Dictionary(dictionary, Uint8Array.of(0), 1, undefined, 7, 'ORC'),
    undefined,
  );
  assert.equal(
    packUtf8Dictionary(dictionary, Uint8Array.of(1), 1, undefined, 9, 'ORC'),
    undefined,
  );
  assert.throws(
    () => packUtf8Dictionary(
      dictionary, Uint8Array.of(3), 1, undefined, Infinity, 'ORC',
    ),
    { icebergCode: 'CORRUPT_DATA' },
  );

  const owned = [{ packed: sparse, start: 0, end: 2, owned: true }];
  assert.equal(copyUtf8Spans(owned, 2), sparse);
});

test('keeps large dictionary pages deferred until both buffers are requested', () => {
  const length = 4_096;
  const dictionary = packUtf8(['v'], 'label');
  const definitions = new Uint8Array(length).fill(1);
  definitions[length - 1] = 0;
  const indexes = new Uint16Array(length - 1);
  const packed = packUtf8Dictionary(
    dictionary, indexes, length, definitions, Infinity, 'Parquet',
  );
  assert.ok(packed);
  assert.ok(deferredUtf8Backing(packed));
  assert.ok(retainedUtf8Bytes(packed) > packed.length * 4);

  const tail = copyUtf8Spans(
    [{ packed, start: length - 8, end: length }],
    8,
  );
  assert.deepEqual(unpackUtf8(tail), ['v', 'v', 'v', 'v', 'v', 'v', 'v', null]);

  void packed.data;
  assert.ok(deferredUtf8Backing(packed));
  assert.ok(retainedUtf8Bytes(packed) > packed.length * 4);
  void packed.valueOffsets;
  assert.equal(deferredUtf8Backing(packed), undefined);
  assert.deepEqual(unpackUtf8(packed), [
    ...Array(length - 1).fill('v'), null,
  ]);
});
