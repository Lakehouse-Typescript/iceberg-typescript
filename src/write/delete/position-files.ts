import type { PositionSet } from '../../deletes/position-set.js';
import type { Row } from '../../rows/index.js';
import { requiredValue } from '../../required-value.js';
import { ManifestContent } from '../../manifests/wire.js';
import { METRICS_DEFAULT } from '../../table/properties.js';
import { randomUUID } from 'node:crypto';
import {
  dataLocation,
  partitionDirectory,
} from '../../io/locations/data-location.js';
import type { PositionDeletePayload } from './payload.js';
import { IcebergError } from '../../errors.js';
import type { WritableFileIO } from '../../io/files/file-io.js';
import {
  FileContent,
  historicalPartitionLayoutKey,
  type HistoricalPartitionLayout,
  type Partition,
} from '../../manifests/index.js';
import type { PartitionSpec, TableMetadata } from '../../metadata/index.js';
import { compareValues } from '../../metrics/bounds-values.js';
import { fileMetricsWriter } from '../../metrics/file-metrics.js';
import { encodeRolledFiles, targetFileSize } from '../rolling-writer.js';
import { positionDeleteSchema } from '../../scan/deletes.js';
import type { FileScanTask } from '../../scan/planning/index.js';
import { partitionKey } from '../../values/index.js';
import {
  cleanupFiles,
  deleteFileFormat,
  maxPendingLocalWriteBytes,
  schemaForPartitionSpec,
  writeFileFormat,
  type ContentGroup,
  type PreparedChange,
} from '../index.js';
import { PositionDeleteColumns } from './position-columns.js';
import { positionDeleteSpec } from './partition.js';
import { positionDeleteSummary } from './summary.js';
import type { Positions, RowDeleteOptions } from './types.js';

interface PositionDeleteGroup {
  task: FileScanTask;
  manifestKey: string;
  historicalLayout: HistoricalPartitionLayout | undefined;
  entries: [string, PositionSet][];
}

function groupPositionDeletes(
  positions: Positions,
  granularity: 'file' | 'partition',
  historicalLayouts: ReadonlyMap<string, HistoricalPartitionLayout> | undefined,
): ReadonlyMap<string, PositionDeleteGroup> {
  const deleteGroups = new Map<string, PositionDeleteGroup>();
  for (const [path, { task, values }] of positions) {
    const historicalLayout = historicalLayouts?.get(path);
    const manifestKey = JSON.stringify([
      task.specId,
      historicalPartitionLayoutKey(historicalLayout),
    ]);
    const key =
      granularity === 'file'
        ? path
        : JSON.stringify([manifestKey, partitionKey(task.file.partition)]);
    const group = deleteGroups.get(key) ?? {
      task,
      manifestKey,
      historicalLayout,
      entries: [],
    };
    group.entries.push([path, values]);
    deleteGroups.set(key, group);
  }
  return deleteGroups;
}

function orderedDeleteRows(
  entries: PositionDeleteGroup['entries'],
  payload?: PositionDeletePayload,
) {
  const rows: { file_path: string; pos: bigint; row?: Row | undefined }[] = [];
  for (const [path, values] of entries) {
    const records = payload?.rows.get(path);
    for (const pos of values) {
      rows.push({
        file_path: path, pos, ...(payload && { row: records?.get(pos) }),
      });
    }
  }
  return rows;
}

interface PositionDeleteFileWriter {
  io: WritableFileIO;
  table: TableMetadata;
  location: ReturnType<typeof dataLocation>;
  specs: ReadonlyMap<number, PartitionSpec>;
  partitionPaths: Map<string, (partition: Partition) => string>;
  groups: Map<string, ContentGroup>;
  created: string[];
  format: ReturnType<typeof deleteFileFormat>;
  fileSize: bigint;
  schema: ReturnType<typeof positionDeleteSchema>;
  metrics: ReturnType<typeof fileMetricsWriter>;
  payload: PositionDeletePayload | undefined;
  mayStage: boolean;
  signal: AbortSignal | undefined;
  stagedFile?: PreparedChange['stagedFile'];
}

async function writePositionDeleteGroup(
  { task, manifestKey, historicalLayout, entries }: PositionDeleteGroup,
  writer: PositionDeleteFileWriter,
): Promise<void> {
  const {
    io, table, location, specs, groups, partitionPaths, format, fileSize,
    schema, metrics, payload, mayStage, signal, created,
  } = writer;
  const spec = positionDeleteSpec(specs, task.specId);
  const group: ContentGroup = groups.get(manifestKey) ?? {
    content: ManifestContent.Deletes,
    files: [],
    spec,
    ...(historicalLayout && { historicalLayout }),
  };
  let partitionPath = partitionPaths.get(manifestKey);
  if (!partitionPath) {
    partitionPath = partitionDirectory(
      historicalLayout?.schema ?? schemaForPartitionSpec(table, spec),
      spec,
    );
    partitionPaths.set(manifestKey, partitionPath);
  }
  const directory = partitionPath(task.file.partition);
  entries.sort(([left], [right]) => compareValues('string', left, right));
  const rows = format === 'parquet' && !payload
    ? PositionDeleteColumns.fromSorted(entries)
    : orderedDeleteRows(entries, payload);
  const batches = Array.isArray(rows)
    ? encodeRolledFiles(
        schema, rows, format, table.properties, fileSize, undefined, true,
      )
    : (await import('../../parquet/write/rolling.js')).encodeRolledParquetFiles(
        schema, rows, table.properties, fileSize, undefined, true,
      );
  for await (const batch of batches) {
    const target = location(`${randomUUID()}-pos.${format}`, directory);
    const first = requiredValue(batch.rows.at(0), 'First position delete');
    const last = requiredValue(batch.rows.at(-1), 'Last position delete');
    const path = first.file_path;
    const single = path === last.file_path;
    // For a single path, the two endpoints give exact file and position
    // bounds. Payload fields still need statistics from every row.
    let measured: ReturnType<typeof metrics> | undefined;
    if (payload && Array.isArray(batch.rows)) {
      measured = metrics(batch.rows, batch.columnSizes);
    } else if (single) {
      measured = metrics([first, last], batch.columnSizes);
    }
    const { lowerBounds = null, upperBounds = null } = measured ?? {};
    if (
      mayStage &&
      batch.rows.length === rows.length &&
      batch.bytes.byteLength <= maxPendingLocalWriteBytes
    ) {
      writer.stagedFile = { path: target, bytes: batch.bytes };
    } else {
      await io.write(target, batch.bytes, signal);
      created.push(target);
    }
    group.files.push({
      path: target,
      format: writeFileFormat[format],
      content: FileContent.PositionDeletes,
      partition: task.file.partition,
      recordCount: BigInt(batch.rows.length),
      fileSize: BigInt(batch.bytes.length),
      referencedDataFile: single ? path : null,
      splitOffsets: batch.splitOffsets,
      columnSizes: batch.columnSizes,
      lowerBounds,
      upperBounds,
      ...(payload && measured),
    });
  }
  if (group.files.length) {
    groups.set(manifestKey, group);
  }
}

export async function preparePositionDeleteFiles(
  io: WritableFileIO,
  table: TableMetadata,
  tableLocation: string,
  specs: ReadonlyMap<number, PartitionSpec>,
  positions: Positions,
  options: RowDeleteOptions,
  historicalLayouts: ReadonlyMap<string, HistoricalPartitionLayout> | undefined,
  stageLocalFile: boolean,
  payload?: PositionDeletePayload,
): Promise<PreparedChange> {
  const location = dataLocation(table, tableLocation);
  const created: string[] = [];
  const groups = new Map<string, ContentGroup>();
  try {
    const format = deleteFileFormat(table, options.format);
    const fileSize = targetFileSize(table.properties, true);
    const schema = positionDeleteSchema(payload?.fields);
    const metrics = fileMetricsWriter(schema, {
      [METRICS_DEFAULT]: 'full',
    });
    const granularity = (
      table.properties?.['write.delete.granularity'] ?? 'partition'
    ).toLowerCase();
    if (granularity !== 'file' && granularity !== 'partition') {
      throw new IcebergError(
        'INVALID_ARGUMENT',
        `Unknown delete granularity: ${granularity}`,
      );
    }
    const deleteGroups = groupPositionDeletes(
      positions, granularity, historicalLayouts,
    );
    const writer: PositionDeleteFileWriter = {
      io, table, location, specs, groups, created, format, fileSize, schema,
      metrics, payload, signal: options.signal,
      partitionPaths: new Map<string, (partition: Partition) => string>(),
      mayStage: stageLocalFile && deleteGroups.size === 1,
    };
    for (const group of deleteGroups.values()) {
      await writePositionDeleteGroup(group, writer);
    }
    const { stagedFile } = writer;
    const content = [...groups.values()];
    const added = content.flatMap((group) => group.files);
    return {
      groups: content,
      removed: [],
      created,
      ...(stagedFile && { stagedFile }),
      summary: {
        operation: 'delete',
        ...positionDeleteSummary(added, []),
      },
    };
  } catch (error) {
    await cleanupFiles(io, created);
    throw error;
  }
}
