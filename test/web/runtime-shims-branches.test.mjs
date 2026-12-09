import assert from 'node:assert/strict';
import test from 'node:test';
import * as web from '../../dist/web/index.js';
import * as append from '../../dist/write/append/index.js';
import * as fileDelta from '../../dist/write/file-delta/index.js';
import * as arrow from '../../dist/arrow/index.js';
import * as derivedMetrics from '../../dist/derived-file-metrics/index.js';
import {
  readSharedManifest,
  readSharedManifestList,
  registerLocalScanManifestCache,
  scanManifestCacheFor,
  shareDecodedManifest,
} from '../../dist/web/parquet/manifest-cache.js';
import {
  cacheParquetProjection,
  cachedParquetReadLayout,
  reusableParquetFooter,
  tryCachedIntegerBatches,
} from '../../dist/web/parquet/projection-cache.js';
import { matchesOrderedLongs } from '../../dist/web/parquet/long-order.js';
import {
  decodeFlatParquetInWorker,
  encodeColumnsInParallel,
  encodePartitionInWorker,
  enableParquetWorkers,
  hasIdleParquetWriteWorkers,
} from '../../dist/web/parquet/workers.js';
import {
  cachedParquetChunks,
  localParquetScanCache,
} from '../../dist/web/parquet/scan-cache.js';
import { runLocalColumnPartitions } from
  '../../dist/web/parquet/column-partitions.js';
import {
  localCleanupTarget,
  localPath,
} from '../../dist/web/storage/local-path.js';
import {
  consumeLocalMetadata,
  isBuiltInLocalRangeRead,
  isBuiltInLocalRead,
  isLocalFileIO,
  readMetadataArtifact,
  writeMetadataArtifact,
} from '../../dist/web/storage/local-file-io.js';
import { createRestTableStorage } from
  '../../dist/web/storage/rest-table-storage.js';
import { httpReadRequest } from '../../dist/web/storage/http-read-request.js';
import { preventRedirects as fetchRedirects } from
  '../../dist/web/storage/fetch-redirect.js';
import {
  hrtime,
  versions,
} from '../../dist/web/runtime/process.js';
import { runtimeCodeGeneration } from '../../dist/web/runtime/codegen.js';
import { Buffer as webBuffer } from '../../dist/web/runtime/globals.js';
import * as optionalAvroCodecs from '../../dist/web/codecs/avro-optional.js';
import { setTimeout as delay } from '../../dist/web/runtime/timers.js';

test('loads public barrels and exposes browser-safe substitutions', () => {
  assert.equal(typeof web.decodeAvro, 'function');
  assert.equal(typeof web.scanRows, 'function');
  assert.equal(typeof append.prepareFileAppend, 'function');
  assert.equal(typeof fileDelta.prepareFileDelta, 'function');
  assert.equal(typeof arrow.arrowScanOutput, 'function');
  assert.equal(typeof derivedMetrics.prepareDerivedFileMetrics, 'function');
  assert.equal(typeof optionalAvroCodecs.decompressBzip2, 'function');
  assert.equal(typeof optionalAvroCodecs.decompressXz, 'function');
  assert.equal(webBuffer, Buffer);
  assert.equal(isLocalFileIO(), false);
  assert.equal(isBuiltInLocalRead(), false);
  assert.equal(isBuiltInLocalRangeRead(), false);
  assert.equal(consumeLocalMetadata(), undefined);
  assert.equal(localCleanupTarget('/tmp/table'), undefined);
  assert.equal(
    localPath('https://example.invalid/table'),
    'https://example.invalid/table',
  );
  assert.equal(localPath('file:///tmp/table'), '/tmp/table');
  assert.equal(fetchRedirects, 'manual');
  assert.equal(httpReadRequest('https://example.invalid'), undefined);
  assert.equal(runtimeCodeGeneration, false);
  assert.deepEqual(versions, {});
  assert.equal(typeof hrtime.bigint(), 'bigint');
});

test('delegates web metadata reads and writes and blocks direct REST storage',
  async () => {
    const bytes = Uint8Array.of(1, 2, 3);
    const calls = [];
    const io = {
      async read(path) {
        calls.push(['read', path]);
        return bytes;
      },
      async write(path, value) {
        calls.push(['write', path, value]);
      },
    };

    assert.equal(
      await readMetadataArtifact(io, 'https://storage.invalid/meta'), bytes,
    );
    await writeMetadataArtifact(io, 'https://storage.invalid/meta', bytes);
    assert.deepEqual(calls, [
      ['read', 'https://storage.invalid/meta'],
      ['write', 'https://storage.invalid/meta', bytes],
    ]);
    assert.throws(() => createRestTableStorage()(), {
      icebergCode: 'ACCESS_DENIED',
    });
  });

test('uses uncached manifest and Parquet paths in browser runtimes', async () => {
  const bytes = Uint8Array.of(4, 5);
  let registered = false;
  registerLocalScanManifestCache();
  registered = true;
  assert.equal(registered, true);
  assert.equal(scanManifestCacheFor({}, 'manifest'), undefined);

  const list = await readSharedManifestList(
    { async read() { return bytes; } },
    'manifest-list',
    (value) => value.length,
    (value) => value,
  );
  assert.deepEqual(list, { kind: 'list', value: 2, size: 2 });
  const manifest = await readSharedManifest(
    {}, {}, false,
    async () => bytes,
    function* (value) { yield value[0]; yield value[1]; },
  );
  assert.deepEqual(manifest, { entries: [4, 5], length: 2, shared: false });
  assert.deepEqual(
    shareDecodedManifest({}, {}, bytes, false, () => [1, 2]), [1, 2],
  );

  assert.equal(localParquetScanCache, undefined);
  assert.deepEqual(cachedParquetChunks({ chunks: ['a', 'b'] }), ['a', 'b']);
  assert.equal(reusableParquetFooter(), undefined);
  assert.equal(tryCachedIntegerBatches(), undefined);
  assert.throws(() => cachedParquetReadLayout(), {
    icebergCode: 'UNSUPPORTED_FEATURE',
  });
  assert.throws(() => cacheParquetProjection(), {
    icebergCode: 'UNSUPPORTED_FEATURE',
  });
  assert.equal(await runLocalColumnPartitions(), undefined);
});

test('keeps worker and ordered-long scan paths disabled in browsers', async () => {
  enableParquetWorkers();
  assert.equal(decodeFlatParquetInWorker(), undefined);
  assert.equal(encodePartitionInWorker(), undefined);
  assert.equal(encodeColumnsInParallel(), undefined);
  assert.equal(hasIdleParquetWriteWorkers(), false);
  assert.equal(matchesOrderedLongs([0n, 1n, 3n, 5n], 1n, 2n), true);
  assert.equal(matchesOrderedLongs([0n, 1n, 4n, 5n], 1n, 2n), false);
  assert.equal(matchesOrderedLongs([0n, 1n], 1n, 2n), true);

  assert.equal(await delay(0, 'ready'), 'ready');
  const controller = new AbortController();
  controller.abort(new Error('cancelled'));
  await assert.rejects(
    delay(1_000, undefined, { signal: controller.signal }), /cancelled/,
  );
});
