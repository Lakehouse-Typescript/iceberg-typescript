import { mainBranch } from '../../metadata/schema/values.js';
import { isUnpartitioned, schemaFor } from '../../metadata/index.js';
import type { PartitionSpec, TableMetadata } from '../../metadata/index.js';
import { iterateScanRows, writeRowsFromScan } from '../../rows/batches.js';
import type { Row } from '../../rows/index.js';
import type { WritableFileIO } from '../../io/files/file-io.js';
import type { ScanOptions } from '../../scan/planning/options.js';
import type { FileScanTask } from '../../scan/planning/index.js';
import { scanRowsForWrite } from '../../scan/index.js';
import { partitionKey } from '../../values/index.js';
import {
  cleanupFiles,
  rowPartitioner,
  writeDataFiles,
} from '../../write/index.js';
import type { ContentFileDescriptor } from '../../manifests/index.js';
import type { CompactOptions } from './index.js';
import type { compactionOrder } from './order.js';

export async function writeCompactionGroups(
  io: WritableFileIO,
  table: TableMetadata,
  tableLocation: string,
  options: CompactOptions,
  outputSpec: PartitionSpec,
  order: ReturnType<typeof compactionOrder> | undefined,
  groups: readonly { tasks: FileScanTask[]; bytes: bigint }[],
  pipelineLocalCommit = false,
): Promise<{
  files: ContentFileDescriptor[];
  created: string[];
  waitForFinalWrite?: () => Promise<void>;
}> {
  const lineage = table['format-version'] >= 3;
  const partition =
    order && !isUnpartitioned(outputSpec)
      ? rowPartitioner(
          schemaFor(table),
          outputSpec,
          undefined,
          lineage ? options.transformResolver : undefined,
        )
      : undefined;
  const read: ScanOptions = {
    ref: options.branch ?? mainBranch,
    encryption: options.encryption,
    lineage,
    ...(options.signal && { signal: options.signal }),
    ...(options.orc && { orc: { ...options.orc, missingKey: 'error' } }),
  };
  const files: ContentFileDescriptor[] = [];
  const created: string[] = [];
  const pendingWrites: {
    wait: () => Promise<void>;
    paths: string[];
  }[] = [];
  let settled: Promise<void> | undefined;
  const waitForFinalWrite = async () => {
    settled ??= (async () => {
      const results = await Promise.allSettled(
        pendingWrites.map(async ({ wait, paths }) => {
          await wait();
          created.push(...paths);
        }),
      );
      const failure = results.find((result) => result.status === 'rejected');
      if (failure?.status === 'rejected') {
        throw failure.reason;
      }
    })();
    return settled;
  };
  try {
    for (const [index, { tasks }] of groups.entries()) {
      const input = scanRowsForWrite(io, table, read, { tasks });
      const rows = order
        ? await clusteredRows(input, order, partition, options.signal)
        : writeRowsFromScan(input);
      const prepared = await writeDataFiles(
        io,
        table,
        tableLocation,
        rows,
        options,
        {
          preserveLineage: lineage,
          reuseScannedRows: true,
          outputSpec,
          preserveInputOrder: order !== undefined,
          ...(pipelineLocalCommit && {
            overlapLocalWrites:
              index === groups.length - 1 ? 'commit' : 'files',
          }),
        },
      );
      files.push(...prepared.files);
      if (prepared.waitForFinalWrite) {
        pendingWrites.push({
          wait: prepared.waitForFinalWrite,
          paths: prepared.files.map(({ path }) => path),
        });
      } else {
        created.push(...prepared.files.map(({ path }) => path));
      }
    }
  } catch (error) {
    await waitForFinalWrite().catch(() => {});
    await cleanupFiles(io, created);
    throw error;
  }
  return {
    files,
    created,
    ...(pendingWrites.length && { waitForFinalWrite }),
  };
}

async function clusteredRows(
  input: ReturnType<typeof scanRowsForWrite>,
  order: ReturnType<typeof compactionOrder>,
  partition: ReturnType<typeof rowPartitioner> | undefined,
  signal?: AbortSignal,
) {
  const records: { row: Row; key: Buffer; partition: string }[] = [];
  for await (const row of iterateScanRows(input, () => true, signal)) {
    records.push({
      row,
      key: order(row),
      partition: partition ? partitionKey(partition(row)) : '',
    });
  }
  signal?.throwIfAborted();
  records.sort((left, right) => {
    if (left.partition === right.partition) {
      return left.key.compare(right.key);
    }
    return left.partition < right.partition ? -1 : 1;
  });
  return records.map(({ row }) => row);
}
