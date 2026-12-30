import assert from 'node:assert/strict';
import { gzipSync as nodeGzipSync } from 'node:zlib';
import { test } from 'node:test';
import { prepareParquetGzip } from '../../../dist/web/parquet/gzip.js';
import { parquetPageTypeId } from '../../../dist/parquet/format.js';
import {
  compactStruct,
  readCompactStruct,
} from '../../../dist/parquet/thrift.js';
import { parquetV1Page } from '../parquet-fixtures.mjs';

const source = Buffer.from('column data for a prepared gzip page '.repeat(700));

function pageColumn(bytes, options = {}) {
  return {
    offset: 0,
    end: bytes.length,
    rowStart: 0,
    rowEnd: 1,
    column: { codec: options.codec ?? 'GZIP' },
  };
}

function payloadOffset(bytes) {
  const view = new DataView(bytes.buffer, bytes.byteOffset, bytes.byteLength);
  const cursor = { view, offset: 0 };
  readCompactStruct(cursor);
  return cursor.offset;
}

function dataPageV2(decoded, options = {}) {
  const levelBytes = Buffer.of(1, 0);
  const compressed = nodeGzipSync(decoded);
  const payload = options.compressed === false
    ? Buffer.concat([levelBytes, decoded])
    : Buffer.concat([levelBytes, compressed]);
  const header = compactStruct({
    field_1: parquetPageTypeId.DATA_PAGE_V2,
    field_2: decoded.length + (options.compressed === false ? 0 : 2),
    field_3: payload.length,
    field_8: {
      field_1: 1,
      field_2: 0,
      field_3: 1,
      field_4: 0,
      field_5: 1,
      field_6: 1,
      field_7: options.compressed !== false,
    },
  });
  return Buffer.concat([header, payload]);
}

test('prepares complete GZIP V1 and V2 Parquet pages', async () => {
  const v1 = Uint8Array.from(parquetV1Page(
    nodeGzipSync(source),
    1,
    0,
    source.length,
  ).bytes);
  const v1Compressor = await prepareParquetGzip(
    v1,
    0,
    [pageColumn(v1)],
    undefined,
    undefined,
    1,
  );
  assert.equal(typeof v1Compressor, 'function');
  assert.deepEqual(
    Buffer.from(
      v1Compressor(v1.subarray(payloadOffset(v1)), source.length),
    ),
    source,
  );

  const v2 = Uint8Array.from(dataPageV2(source));
  const v2Compressor = await prepareParquetGzip(
    v2,
    0,
    [pageColumn(v2)],
    undefined,
    undefined,
    1,
  );
  assert.equal(typeof v2Compressor, 'function');
  assert.deepEqual(
    Buffer.from(
      v2Compressor(v2.subarray(payloadOffset(v2) + 2), source.length),
    ),
    source,
  );
});

test('skips non-GZIP, limited, unsupported, and non-ArrayBuffer inputs', () => {
  const bytes = Uint8Array.from(parquetV1Page(
    nodeGzipSync(source),
    1,
    0,
    source.length,
  ).bytes);
  assert.equal(prepareParquetGzip(
    bytes, 0, [pageColumn(bytes, { codec: 'SNAPPY' })], undefined,
    undefined, undefined,
  ), undefined);
  assert.equal(prepareParquetGzip(
    bytes, 0, [pageColumn(bytes)], {}, undefined, undefined,
  ), undefined);

  const nativeStream = globalThis.DecompressionStream;
  try {
    globalThis.DecompressionStream = undefined;
    assert.equal(prepareParquetGzip(
      bytes, 0, [pageColumn(bytes)], undefined, undefined, undefined,
    ), undefined);
  } finally {
    globalThis.DecompressionStream = nativeStream;
  }

  const shared = new Uint8Array(new SharedArrayBuffer(bytes.length));
  assert.equal(prepareParquetGzip(
    shared, 0, [pageColumn(shared)], undefined, undefined, undefined,
  ), undefined);
});

test('falls back on malformed, truncated, and uncompressed pages', async () => {
  const malformed = Uint8Array.of(0, 1, 2);
  assert.equal(await prepareParquetGzip(
    malformed, 0, [pageColumn(malformed)], undefined, undefined, undefined,
  ), undefined);

  const compressed = nodeGzipSync(source);
  const truncated = Uint8Array.from(parquetV1Page(
    compressed,
    1,
    0,
    source.length,
  ).bytes.subarray(0, 12));
  assert.equal(await prepareParquetGzip(
    truncated, 0, [pageColumn(truncated)], undefined, undefined, undefined,
  ), undefined);

  const plainV2 = Uint8Array.from(dataPageV2(source, { compressed: false }));
  assert.equal(await prepareParquetGzip(
    plainV2, 0, [pageColumn(plainV2)], undefined, undefined, undefined,
  ), undefined);
});

test('respects output size and abort signals during browser inflation', async () => {
  const compressed = nodeGzipSync(source);
  const bytes = Uint8Array.from(parquetV1Page(
    compressed,
    1,
    0,
    source.length,
  ).bytes);
  const compressor = await prepareParquetGzip(
    bytes, 0, [pageColumn(bytes)], undefined, undefined, undefined,
  );
  assert.equal(typeof compressor, 'function');
  assert.throws(() => compressor(
    bytes.subarray(payloadOffset(bytes)), source.length - 1,
  ));

  const controller = new AbortController();
  controller.abort();
  await assert.rejects(
    prepareParquetGzip(
      bytes,
      0,
      [pageColumn(bytes)],
      undefined,
      controller.signal,
      undefined,
    ),
    { name: 'AbortError' },
  );
});
