import assert from 'node:assert/strict';
import { text } from 'node:stream/consumers';
import { pathToFileURL } from 'node:url';

const entry = pathToFileURL(process.argv[2]);
const { IcebergTable } = await import(new URL('entrypoints/table.js', entry));
const job = JSON.parse(await text(process.stdin));
let io;
if (job.origin) {
  const { createHttpFileIO } =
    await import(new URL('io/http/file-io.js', entry));
  io = createHttpFileIO({
    retries: 0,
    resolve(path) {
      const url = new URL(job.origin);
      url.searchParams.set('path', path);
      url.searchParams.set('delay', job.delay);
      return url;
    },
  });
}
const arrow = job.mode === 'scan'
  ? await import(new URL('entrypoints/arrow.js', entry))
  : undefined;
const scan = job.mode === 'scan'
  ? undefined
  : await import(new URL('entrypoints/scan.js', entry));
if (arrow) {
  await arrow.prepareArrowScan({
    includeDeleteReaders: job.includeDeleteReaders === true,
  });
} else {
  await scan.prepareScan({
    includeDeleteReaders: job.includeDeleteReaders === true,
  });
}
const rssAtStartKiB = Math.ceil(process.memoryUsage.rss() / 1024);
const start = performance.now();
const table = await IcebergTable.fromMetadata(job.metadata, io);
if (job.verify && job.formatVersion !== undefined) {
  assert.equal(table.metadata['format-version'], job.formatVersion);
}
const hasLineage = job.formatVersion === 3;
const options = job.filter && {
  where: {
    op: 'and',
    predicates: [
      { op: 'gte', column: job.filter.column, value: job.filter.lower },
      { op: 'lt', column: job.filter.column, value: job.filter.upper },
    ],
  },
};
function valueHash(value) {
  if (value == null) {
    return 0x9e3779b9;
  }
  if (typeof value === 'number') {
    return Math.imul(value, 0x01000193) >>> 0;
  }
  if (typeof value === 'bigint') {
    const low = Number(value & 0xffff_ffffn);
    const high = Number(value >> 32n);
    return Math.imul(Math.imul(low, 0x01000193) ^ high, 0x01000193) >>> 0;
  }
  let hash = 2166136261;
  for (let index = 0; index < value.length; index++) {
    hash = Math.imul(hash ^ value.charCodeAt(index), 0x01000193);
  }
  return hash >>> 0;
}

function addPlanMetrics(sums, file, pathHash) {
  const maps = [file.columnSizes, file.valueCounts, file.nullCounts,
    file.nanCounts, file.lowerBounds, file.upperBounds];
  for (const [index, map] of maps.entries()) {
    for (const [id, value] of map ?? []) {
      let hash = Math.imul(pathHash ^ id, 0x01000193);
      if (typeof value === 'bigint') {
        const number = Number(value);
        const safe = Number.isSafeInteger(number);
        const low = safe ? number | 0 : Number(value & 0xffff_ffffn);
        const high = safe
          ? Math.floor(number / 0x1_0000_0000) : Number(value >> 32n);
        hash = Math.imul(hash ^ low, 0x01000193);
        hash = Math.imul(hash ^ high, 0x01000193);
      } else {
        for (let i = 0; i < value.length; i++) {
          hash = Math.imul(hash ^ value[i], 0x01000193);
        }
      }
      sums[index] += hash;
    }
  }
}

const planFingerprintSize = hasLineage ? 3 : 2;
const fingerprintSize =
  job.mode === 'plan' ? planFingerprintSize : job.columns.length;
const fingerprint = job.verify ? new Uint32Array(fingerprintSize) : undefined;
const metrics =
  job.statsFields?.length && (job.verify || job.consumePlanMetrics)
  ? new Uint32Array(6)
  : undefined;
let firstMs;
let units;
let rows;
let sum;
for (let round = 0; round < (job.repetitions ?? 1); round++) {
  fingerprint?.fill(0);
  metrics?.fill(0);
  units = 0;
  rows = 0;
  sum = 0;
  if (job.mode === 'plan') {
    const tasks = await table.planFiles({
      ...options, statsFields: job.statsFields,
    });
    if (tasks.length) {
      firstMs ??= performance.now() - start;
    }
    units = tasks.length;
    for (const { file, deletes } of tasks) {
      rows += Number(file.recordCount);
      if (fingerprint || metrics) {
        const dataHash = valueHash(file.path);
        if (fingerprint) {
          fingerprint[0] += dataHash;
          for (const deletion of deletes) {
            const { path, contentOffset, contentSize } = deletion.file;
            let hash = valueHash(path);
            if (contentOffset != null && contentSize != null) {
              hash = Math.imul(hash ^ valueHash(contentOffset), 0x01000193);
              hash = Math.imul(hash ^ valueHash(contentSize), 0x01000193);
            }
            fingerprint[1] += Math.imul(dataHash, hash);
          }
          if (hasLineage) {
            fingerprint[2] += Math.imul(dataHash, valueHash(file.firstRowId));
          }
        }
        if (metrics) {
          addPlanMetrics(metrics, file, dataHash);
        }
      }
    }
  } else {
    const settings = {
      ...options, columns: job.columns, limit: job.limit,
      batchSize: job.batchSize ?? 16_384, fileConcurrency: job.concurrency,
      arrowStringEncoding: job.arrowStringEncoding,
    };
    const batches = arrow.scanArrow(table, settings);
    for await (const batch of batches) {
      if (batch.numRows === 0) {
        continue;
      }
      firstMs ??= performance.now() - start;
      units++;
      rows += batch.numRows;
      const idColumn = batch.columns[0];
      assert.equal(idColumn.type, 'int32');
      const bytes = idColumn.buffers[1];
      const ids = new Int32Array(bytes.buffer, bytes.byteOffset, batch.numRows);
      assert(ids instanceof Int32Array && ids.length === batch.numRows);
      if (!job.countRowsOnly || job.verify) {
        for (let index = 0; index < ids.length; index++) {
          sum += ids[index];
        }
      }
      if (fingerprint) {
        for (let index = 0; index < fingerprint.length; index++) {
          const column = batch.columns[index];
          assert.equal(batch.schema.fields[index].name, job.columns[index]);
          let row = 0;
          for (const value of column) {
            fingerprint[index] += Math.imul(ids[row++] + 1, valueHash(value));
          }
        }
      }
    }
  }
}
console.log(JSON.stringify({
  units, rows, sum, rssAtStartKiB,
  ...(fingerprint && { fingerprint: [...fingerprint] }),
  metricsFingerprint: metrics ? [...metrics] : null,
  firstMs: firstMs ?? null, ms: performance.now() - start,
}));
