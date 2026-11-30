import type { PartitionFileWriters } from '../partition/writer.js';
import { FlatParquetRows } from '../parquet/write/flat-rows.js';
import type {
  EncodedParquetPartition,
} from '../parquet/write/column-fragments.js';
import type { BufferedFileSettings } from './buffered-files.js';
import type { WriteGroup } from './data-file-buffer.js';
import { bytesPerMebibyte } from '../units/bytes.js';

const partitionBytesPerWorker = 2 * bytesPerMebibyte;
let sawLocalPartitionedAppend = false;

export function encodePartitionGroups(
  settings: BufferedFileSettings & { parquetWorkerCapacity: number },
  groups: ReadonlyMap<string, WriteGroup>,
  writers: PartitionFileWriters,
  bufferedBytes: number,
) {
  const { fileSchema, metadata } = settings;
  const { parquet, parquetWorkerCapacity } = settings;
  if (!parquet || groups.size < 2) {
    return;
  }
  const workerLimit = Math.min(
    parquetWorkerCapacity,
    Math.max(1, Math.ceil(bufferedBytes / partitionBytesPerWorker)),
  );
  // Small appends can use idle workers, but defer starting them until a later
  // append.
  const startSmallWorkers = sawLocalPartitionedAppend;
  sawLocalPartitionedAppend = true;
  const files = new Map<
    string,
    Promise<EncodedParquetPartition | undefined>
  >();
  const partitions = groups.entries();
  // Encode the first partition here while the workers handle the next ones.
  partitions.next();
  const schedule = () => {
    while (files.size < workerLimit) {
      const next = partitions.next();
      if (next.done) {
        return;
      }
      const [key, { rows }] = next.value;
      if (writers.has(key) || !(rows instanceof FlatParquetRows)) {
        continue;
      }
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
