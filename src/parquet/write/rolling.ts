import type { EncryptionWriter } from '../../encryption/index.js';
import type { Schema } from '../../metadata/index.js';
import { ParquetEncryptionSizeError } from '../encryption/modules.js';
import { sealParquet } from '../encryption/write.js';
import type { ParquetColumnBatch } from './column/prepare-batch.js';
import { ParquetDataSizeLimitError } from './size.js';
import { parquetFileLayout } from './layout.js';
import { encodeParquetForRoll } from './index.js';

function parquetBatchEstimate(
  rows: number,
  bytes: number,
  target: number,
): number {
  return Math.floor(rows * (target / bytes) * 0.94);
}

function smallerParquetBatch(
  count: number,
  measuredRows: number,
  measuredBytes: number,
  target: number,
): number {
  // Leave room for later modules and make progress even if the estimate is
  // optimistic.
  return Math.max(
    1,
    Math.min(
      count - Math.ceil(count / 16),
      parquetBatchEstimate(measuredRows, measuredBytes, target),
    ),
  );
}

function retryAfterDataSizeError(
  error: ParquetDataSizeLimitError,
  count: number,
  target: bigint,
  targetBytes: number,
): number {
  const oversizedRow =
    error.rows === error.rowsBeforeGroup + 1 &&
    BigInt(error.bytes - error.bytesBeforeGroup) >= target;
  return oversizedRow
    ? Math.max(1, error.rowsBeforeGroup)
    : smallerParquetBatch(count, error.rows, error.bytes, targetBytes);
}

interface ParquetCandidate<Batch> {
  rows: Batch;
  bytes: Uint8Array;
  modular: ReturnType<typeof sealParquet> | undefined;
  metadata: ReturnType<typeof encodeParquetForRoll>['metadata'];
}

function parquetCandidateLayout<Batch>(
  trial: ParquetCandidate<Batch>,
  deleteFile: boolean,
) {
  const plaintextLayout = parquetFileLayout(trial.metadata, !deleteFile);
  const layout = trial.modular ?? plaintextLayout;
  return {
    rows: trial.rows,
    bytes: trial.bytes,
    keyMetadata: trial.modular?.keyMetadata ?? null,
    splitOffsets: layout.splitOffsets,
    columnSizes: layout.columnSizes,
    columnMetrics: plaintextLayout.columnMetrics,
  };
}

type SliceableParquetBatch<Batch> = {
  slice(start: number, end: number): Batch;
} & (unknown[] | ParquetColumnBatch);

export function* encodeRolledParquetFiles<
  Batch extends SliceableParquetBatch<Batch>,
>(
  schema: Schema,
  rows: Batch,
  properties: Readonly<Record<string, string>> | undefined,
  target: bigint,
  encryption: EncryptionWriter | undefined,
  deleteFile = false,
) {
  const targetBytes = Number(target);
  let start = 0;
  let count = rows.length;
  let moduleRowLimit = rows.length;
  let smaller: ParquetCandidate<Batch> | undefined;
  let shrinking = false;
  while (start < rows.length) {
    const end = start + count;
    const batch =
      start === 0 && end === rows.length ? rows : rows.slice(start, end);
    let trial: ParquetCandidate<Batch> | { retryCount: number };
    try {
      const { bytes: plaintext, metadata } = encodeParquetForRoll(
        schema,
        batch,
        properties,
        deleteFile,
        count > 1 ? target : undefined,
      );
      const modular = encryption && sealParquet(plaintext, encryption);
      const bytes = modular?.bytes ?? plaintext;
      trial =
        BigInt(bytes.length) > target && count > 1
          ? {
              retryCount: smallerParquetBatch(
                count,
                count,
                bytes.length,
                targetBytes,
              ),
            }
          : { rows: batch, bytes, modular, metadata };
    } catch (error) {
      if (count === 1) {
        throw error;
      }
      if (error instanceof ParquetDataSizeLimitError) {
        trial = {
          retryCount: retryAfterDataSizeError(
            error, count, target, targetBytes,
          ),
        };
      } else if (error instanceof ParquetEncryptionSizeError) {
        moduleRowLimit = Math.max(
          smaller?.rows.length ?? 1,
          Math.floor(count / 2),
        );
        trial = { retryCount: moduleRowLimit };
      } else {
        throw error;
      }
    }
    if ('retryCount' in trial) {
      shrinking = true;
      if (!smaller || trial.retryCount > smaller.rows.length) {
        count = trial.retryCount;
        continue;
      }
      trial = smaller;
    }
    const used = trial.rows.length;
    const estimate = Math.max(
      used,
      parquetBatchEstimate(used, trial.bytes.length, targetBytes),
    );
    if (!shrinking && trial.bytes.length < targetBytes / 2) {
      const expanded = Math.min(
        rows.length - start,
        moduleRowLimit,
        used * 16,
        estimate,
      );
      if (expanded > used) {
        smaller = trial;
        count = expanded;
        continue;
      }
    }
    yield parquetCandidateLayout(trial, deleteFile);
    start += used;
    count = Math.min(rows.length - start, moduleRowLimit, used * 4, estimate);
    smaller = undefined;
    shrinking = false;
  }
}
