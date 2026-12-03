import assert from 'node:assert/strict';
import { test } from 'node:test';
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

test('covers UTF-8 budgets, lengths, and surrogate boundaries', () => {
  assert.equal(packUtf8([], 'value', 0), undefined);
  assert.equal(packUtf8([null], 'value', 8), undefined);
  assert.equal(packUtf8(['a'], 'value', 8), undefined);
  assert.equal(packUtf8(['é'], 'value', 9), undefined);

  const ascii = packUtf8(['a', 'b'], 'value');
  assert.deepEqual(unpackUtf8(ascii), ['a', 'b']);

  const multibyte = packUtf8(['é', '東京'], 'value');
  assert.deepEqual(unpackUtf8(multibyte), ['é', '東京']);

  const splitPair = packUtf8(['\ud83d', '\ude00'], 'value');
  assert.deepEqual(unpackUtf8(splitPair), ['�', '�']);

  const large = packUtf8(['x'.repeat(4 * 1024 * 1024 + 1)], 'value');
  assert.equal(large.data.byteLength, 4 * 1024 * 1024 + 1);
  assert.equal(large.valueOffsets[1], 4 * 1024 * 1024 + 1);
});

test('validates dictionary budgets and malformed dictionary indexes', () => {
  const dictionary = packUtf8(['x'.repeat(40), 'y'], 'dictionary');

  assert.equal(
    packUtf8Dictionary(
      dictionary, Uint8Array.of(0), 1, undefined, 7, 'Parquet',
    ),
    undefined,
  );
  assert.equal(
    packUtf8Dictionary(
      dictionary, Uint8Array.of(0), 1, undefined, 47, 'Parquet',
    ),
    undefined,
  );
  assert.throws(() => packUtf8Dictionary(
    dictionary, Uint8Array.of(2), 1, undefined, Infinity, 'Parquet',
  ), { icebergCode: 'CORRUPT_DATA' });
  assert.throws(() => packUtf8Dictionary(
    dictionary, new Uint8Array(), 1, Uint8Array.of(1), Infinity, 'Parquet',
  ), { icebergCode: 'CORRUPT_DATA' });
});

test('copies large deferred dictionary runs and releases either access order', () => {
  const length = 4096;
  const dictionary = packUtf8(['x'.repeat(40), 'y'], 'dictionary');
  const indexes = Uint16Array.from({ length }, (_, row) => row % 2);
  const expected = Array.from({ length }, (_, row) =>
    row % 2 ? 'y' : 'x'.repeat(40)
  );
  const size = length / 2 * 41;

  const dataFirst = packUtf8Dictionary(
    dictionary, indexes, length, undefined, Infinity, 'Parquet',
  );
  assert.ok(dataFirst);
  assert.equal(
    deferredUtf8Backing(dataFirst).expansionBytes,
    size + (length + 1) * Int32Array.BYTES_PER_ELEMENT,
  );
  assert.ok(retainedUtf8Bytes(dataFirst) > size);

  const copied = copyUtf8Spans(
    [{ packed: dataFirst, start: 0, end: length }],
    length,
  );
  assert.deepEqual(unpackUtf8(copied), expected);
  assert.equal(deferredUtf8Backing(dataFirst).expansionBytes,
    size + (length + 1) * Int32Array.BYTES_PER_ELEMENT);

  assert.equal(dataFirst.data.byteLength, size);
  assert.equal(
    deferredUtf8Backing(dataFirst).expansionBytes,
    (length + 1) * Int32Array.BYTES_PER_ELEMENT,
  );
  assert.ok(retainedUtf8Bytes(dataFirst) > size);
  assert.equal(dataFirst.valueOffsets[length], size);
  assert.equal(deferredUtf8Backing(dataFirst), undefined);
  assert.deepEqual(unpackUtf8(dataFirst), expected);

  const offsetsFirst = packUtf8Dictionary(
    dictionary, indexes, length, undefined, Infinity, 'Parquet',
  );
  assert.ok(offsetsFirst);
  assert.equal(offsetsFirst.valueOffsets[length], size);
  assert.equal(deferredUtf8Backing(offsetsFirst).expansionBytes, size);
  assert.equal(offsetsFirst.data.byteLength, size);
  assert.equal(deferredUtf8Backing(offsetsFirst), undefined);
});

test('copies short dictionary bytes, nullable spans, and owned buffers', () => {
  const first = packUtf8(['', 'first'], 'value');
  const second = packUtf8([null, 'café'], 'value');
  const combined = copyUtf8Spans([
    { packed: first, start: 0, end: 2 },
    { packed: second, start: 0, end: 2 },
  ], 4);
  assert.deepEqual(unpackUtf8(combined), ['', 'first', null, 'café']);
  assert.equal(combined.nullCount, 1);

  assert.strictEqual(copyUtf8Spans([
    { packed: first, start: 0, end: 2, owned: true },
  ], 2), first);
  assert.equal(retainedUtf8Bytes(first),
    first.data.byteLength + first.valueOffsets.byteLength);

  const shortDictionary = packUtf8(['x', 'y'], 'dictionary');
  const shortPage = packUtf8Dictionary(
    shortDictionary,
    new Uint8Array(4096).fill(1),
    4096,
    undefined,
    Infinity,
    'Parquet',
  );
  assert.ok(shortPage);
  const expanded = copyUtf8Spans([
    { packed: shortPage, start: 0, end: shortPage.length },
  ], shortPage.length);
  assert.deepEqual(unpackUtf8(expanded).slice(0, 2), ['y', 'y']);

  const definitions = Uint8Array.from(
    { length: 4096 }, (_, row) => Number(row !== 0),
  );
  const nullablePage = packUtf8Dictionary(
    shortDictionary,
    new Uint8Array(4095),
    4096,
    definitions,
    Infinity,
    'Parquet',
  );
  assert.ok(nullablePage);
  assert.ok(retainedUtf8Bytes(nullablePage) > 0);
  assert.equal(nullablePage.valueOffsets[10], 9);
  const nullableSlice = copyUtf8Spans([
    { packed: nullablePage, start: 0, end: 10 },
  ], 10);
  assert.deepEqual(unpackUtf8(nullableSlice), [null, ...Array(9).fill('x')]);

  const nullableCombined = copyUtf8Spans([
    { packed: first, start: 0, end: 2 },
    { packed: nullablePage, start: 0, end: 10 },
  ], 12);
  assert.deepEqual(unpackUtf8(nullableCombined), [
    '', 'first', null, ...Array(9).fill('x'),
  ]);
  assert.deepEqual(unpackUtf8(copyUtf8Spans([
    { packed: nullablePage, start: 4096, end: 4096 },
  ], 0)), []);

  const dataReadyPage = packUtf8Dictionary(
    shortDictionary,
    new Uint8Array(4096),
    4096,
    undefined,
    Infinity,
    'Parquet',
  );
  assert.ok(dataReadyPage);
  void dataReadyPage.data;
  assert.ok(retainedUtf8Bytes(dataReadyPage) > 0);
});

test('builds validity bitmaps and enforces signed offset limits', () => {
  assert.deepEqual(
    validity([null, undefined, 'a', null, '', 'b', null, 'c', 'd']),
    {
      length: 9,
      nullCount: 4,
      nullBitmap: Uint8Array.of(0b10110100, 0b00000001),
    },
  );
  assert.deepEqual(validity(['a', 'b']), { length: 2, nullCount: 0 });

  assert.throws(
    () => writeOffset(new Int32Array(1), 0, 0x80000000),
    { icebergCode: 'DATA_SIZE_LIMIT' },
  );
});

test('copies offset slices and deferred dictionary spans in both layouts', () => {
  const source = packUtf8(['skip', 'alpha', null, '東京', 'tail'], 'value');
  const slice = copyUtf8Spans([
    { packed: source, start: 1, end: 5 },
  ], 4);
  assert.deepEqual(unpackUtf8(slice), ['alpha', null, '東京', 'tail']);
  assert.notStrictEqual(slice, source);
  assert.equal(deferredUtf8Backing(source), undefined);

  const partialOwned = copyUtf8Spans([
    { packed: source, start: 1, end: 3, owned: true },
  ], 2);
  assert.deepEqual(unpackUtf8(partialOwned), ['alpha', null]);
  assert.notStrictEqual(partialOwned, source);
  assert.deepEqual(unpackUtf8(copyUtf8Spans([], 0)), []);

  const dictionary = packUtf8(['a', 'bc'], 'dictionary');
  const length = 4_096;
  const indexes = Uint8Array.from({ length }, (_, index) => index % 2);
  const deferred = packUtf8Dictionary(
    dictionary, indexes, length, undefined, Infinity, 'Parquet',
  );
  assert.ok(deferred);
  const expected = (start, end) => Array.from(
    { length: end - start },
    (_, row) => (start + row) % 2 ? 'bc' : 'a',
  );

  const deferredSlice = copyUtf8Spans([
    { packed: deferred, start: 31, end: 80 },
  ], 49);
  assert.deepEqual(unpackUtf8(deferredSlice), expected(31, 80));

  const combined = copyUtf8Spans([
    { packed: source, start: 1, end: 3 },
    { packed: deferred, start: 31, end: 36 },
  ], 7);
  assert.deepEqual(unpackUtf8(combined), [
    'alpha', null, ...expected(31, 36),
  ]);
  assert.equal(deferredUtf8Backing(deferred).expansionBytes, length / 2 * 3);

  const offsetsReadySlice = copyUtf8Spans([
    { packed: deferred, start: 0, end: 10 },
  ], 10);
  assert.deepEqual(unpackUtf8(offsetsReadySlice), expected(0, 10));
  void deferred.data;
  assert.equal(deferredUtf8Backing(deferred), undefined);
});

test('covers nullable deferred indexes, empty entries, and joined surrogates', () => {
  const splitAroundNull = packUtf8(['\ud83d', null, '\ude00'], 'value');
  assert.deepEqual(unpackUtf8(splitAroundNull), ['�', null, '�']);

  const dictionary = packUtf8(['a', 'b'], 'dictionary');
  const consecutive = packUtf8Dictionary(
    dictionary,
    Uint8Array.of(0, 1),
    2,
    undefined,
    Infinity,
    'ORC',
  );
  assert.deepEqual(unpackUtf8(consecutive), ['a', 'b']);

  const emptyDictionary = packUtf8([''], 'dictionary');
  const emptyPage = packUtf8Dictionary(
    emptyDictionary, Uint8Array.of(0), 1, undefined, Infinity, 'ORC',
  );
  assert.deepEqual(unpackUtf8(emptyPage), ['']);
  const nullPage = packUtf8Dictionary(
    dictionary, new Uint8Array(), 1, Uint8Array.of(0), Infinity, 'ORC',
  );
  assert.deepEqual(unpackUtf8(nullPage), [null]);

  const nullableDictionary = {
    ...packUtf8(['x'], 'dictionary'),
    nullBitmap: Uint8Array.of(1),
  };
  const length = 4096;
  const definitions = new Uint8Array(length).fill(1);
  definitions[0] = 0;
  const indexes = new Uint16Array(length - 1);
  const deferred = packUtf8Dictionary(
    nullableDictionary, indexes, length, definitions, Infinity, 'Parquet',
  );
  assert.equal(retainedUtf8Bytes(deferred) > 0, true);
  assert.equal(deferred.valueOffsets[1], 0);
  assert.equal(deferred.valueOffsets[length], length - 1);
  assert.deepEqual(unpackUtf8(deferred).slice(0, 2), [null, 'x']);
});

test('falls back for malformed packed offsets', () => {
  const malformed = {
    length: 2,
    nullCount: 0,
    valueOffsets: Int32Array.of(0, 2, 1),
    data: Uint8Array.of(1, 2),
  };
  assert.throws(() => copyUtf8Spans([
    { packed: malformed, start: 1, end: 2 },
  ], 1), RangeError);
});
