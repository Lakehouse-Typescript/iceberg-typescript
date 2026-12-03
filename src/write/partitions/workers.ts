import type { PartitionFileWriters } from '../../partition/writer.js';
import type {
  EncodedParquetPartition,
} from '../../parquet/write/column/fragments.js';
import {
  supportsFlatPartitionWorkerSchema,
} from '../../parquet/write/column/buffered-workers.js';
import type { BufferedFileSettings } from '../data-files/buffered.js';
import type { WriteGroup } from '../data-files/buffer.js';
import { bytesPerMebibyte } from '../../units/bytes.js';

const partitionBytesPerWorker = 2 * bytesPerMebibyte;
let sawLocalPartitionedAppend = false;

export async function encodePartitionGroups(
  settings: BufferedFileSettings & { parquetWorkerCapacity: number },
  groups: ReadonlyMap<string, WriteGroup>,
  writers: PartitionFileWriters,
  bufferedBytes: number,
): Promise<{
  files: Map<string, Promise<EncodedParquetPartition | undefined>>;
  schedule: () => void;
} | undefined> {
  const { fileSchema, metadata } = settings;
  const { parquet, parquetWorkerCapacity } = settings;
  if (
    !parquet ||
    parquetWorkerCapacity < 1 ||
    !supportsFlatPartitionWorkerSchema(fileSchema)
  ) {
    return Promise.resolve(undefined);
  }
  const workerGroups = [...groups].filter(
    ([key]) => !writers.has(key),
  );
  if (workerGroups.length < 2) {
    return Promise.resolve(undefined);
  }
  const countWorkerLimit = Math.ceil(workerGroups.length / 128);
  const workerLimit = Math.min(
    parquetWorkerCapacity,
    Math.max(
      1,
      Math.ceil(bufferedBytes / partitionBytesPerWorker),
      countWorkerLimit,
    ),
  );
  const startSmallWorkers =
    sawLocalPartitionedAppend || workerGroups.length >= 128;
  sawLocalPartitionedAppend = true;
  if (startSmallWorkers && workerGroups.length >= 128) {
    await parquet.waitForIdleParquetWriteWorkers(workerLimit);
  }
  const files = new Map<
    string,
    Promise<EncodedParquetPartition | undefined>
  >();
  const partitions = workerGroups[Symbol.iterator]();
  // Encode the first partition here while the workers handle the next ones.
  partitions.next();
  const schedule = () => {
    while (files.size < workerLimit) {
      const next = partitions.next();
      if (next.done) {
        return;
      }
      const [key, { rows }] = next.value;
      const job = parquet.encodeFlatPartitionInWorker(
        fileSchema,
        rows,
        startSmallWorkers,
        workerLimit,
        metadata.properties,
      );
      if (job) {
        files.set(key, job);
      }
    }
  };
  schedule();
  return { files, schedule };
}
