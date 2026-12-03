import { requiredValue } from '../../required-value.js';
import { parentPort } from 'node:worker_threads';
import { getIcebergErrorCode, IcebergError } from '../../errors.js';
import { isRecord } from '../../metadata/schema/values.js';
import { IcebergTable } from '../../table/iceberg-table.js';
import type { ColumnBatch } from './index.js';
import type { ColumnScanOptions } from '../planning/options.js';
import type { ColumnPartitionJob, ColumnPartitionReply }
  from './partitions.js';

interface ColumnPartitionProgram {
  run(
    batches: AsyncIterable<ColumnBatch, void, unknown>,
    data: unknown,
  ): Promise<unknown>;
  transfer?(value: unknown): ArrayBuffer[];
}

function isColumnPartitionProgram(
  program: unknown,
): program is ColumnPartitionProgram {
  return isRecord(program) && typeof program.run === 'function' &&
    (program.transfer === undefined || typeof program.transfer === 'function');
}

const port = requiredValue(parentPort, "reader parentPort value");

function observePartition(
  table: IcebergTable,
  { options, tasks, observe }: ColumnPartitionJob,
) {
  const reads = observe?.reads ? new Map<string, number>() : undefined;
  const dataFiles = observe?.dataFiles ? new Set<string>() : undefined;
  const settings: ColumnScanOptions = {
    ...options,
    ...(reads && {
      readObserver(path, bytes) {
        reads.set(path, (reads.get(path) ?? 0) + bytes);
      },
    }),
    ...(dataFiles && { dataFileObserver: (path) => { dataFiles.add(path); } }),
  };
  const input = table.scanColumns(settings, tasks);
  let rows = 0n;
  async function* countRows() {
    for await (const batch of input) {
      rows += BigInt(batch.rowCount);
      yield batch;
    }
  }
  return {
    batches: observe?.rows ? countRows() : input,
    profile: () => ({
      ...(reads && { reads: [...reads] }),
      ...(dataFiles && { dataFiles: [...dataFiles] }),
      ...(observe?.rows && { rows }),
    }),
  };
}

port.on('message', async (job: ColumnPartitionJob) => {
  const { location, metadata, options, tasks, program, input, observe } = job;
  try {
    const loaded: unknown = await import(program);
    if (!isColumnPartitionProgram(loaded)) {
      throw new IcebergError('INVALID_ARGUMENT', 'Invalid column program');
    }
    const { run, transfer } = loaded;
    const table = IcebergTable.fromMetadataJson(metadata, location);
    const measured = observe && observePartition(table, job);
    const value = await run(
      measured?.batches ?? table.scanColumns(options, tasks), input,
    );
    port.postMessage(
      { value, ...measured?.profile() } satisfies ColumnPartitionReply,
      transfer?.(value),
    );
  } catch (cause) {
    // Worker replies carry caller-thrown values as Error objects.
    // oxlint-disable-next-line iceberg/no-plain-error
    const error = cause instanceof Error ? cause : new Error(String(cause));
    const code = getIcebergErrorCode(error);
    port.postMessage({
      error, ...(code && { code }),
    } satisfies ColumnPartitionReply);
  }
});
