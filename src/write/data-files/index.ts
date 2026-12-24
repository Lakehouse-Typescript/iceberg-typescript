import type { WritableFileIO } from '../../io/files/file-io.js';
import type { TableMetadata, PartitionSpec } from '../../metadata/index.js';
import { assertSchemaFields } from '../../metadata/schema/binding.js';
import type { ScannedWriteRows } from '../../rows/batches.js';
import type { ContentFileDescriptor } from '../../manifests/index.js';
import { encryptionWriter as assertWritableMetadata }
  from '../../encryption/index.js';
import {
  asLong,
  schemaFor,
  lineageFields,
  object,
} from '../../metadata/index.js';
import { prepareWriteDefaults } from '../../expressions/defaults.js';
import { requiresJavaCompatibleTruncate, validatePartitionWrite }
  from '../../metadata/partitioning/layout.js';
import { defaultPartitionSpec } from '../../partition/spec.js';
import { orcTableWriteEncryption } from '../../orc/table-encryption.js';
import { IcebergError } from '../../errors.js';
import {
  isScannedWriteRows,
  writeRowBatches,
  scanRowBatch,
} from '../../rows/batches.js';
import { awaitWithSignal } from '../../runtime/abort.js';
import { writeInput } from '../control.js';
import { measureWriteTiming } from '../timing.js';
import {
  prepareDerivedFileMetrics,
} from '../../derived-file-metrics/writer.js';
import { cleanupFiles } from '../../io/files/file-io.js';
import type { AppendOptions, PreparedAppend, Rows, WriteFormat }
  from '../types.js';
import { dataFormat } from '../format.js';
import { isStandardRowArray, isImmediateRow } from '../rows/input.js';
import { DataFileWrites } from './writes.js';
import { bufferColumnInput } from './column-input.js';
import { DataFileBuffer } from './buffer.js';

const immutableRowTypes = new Set([
  'boolean',
  'int',
  'long',
  'float',
  'double',
  'string',
  'uuid',
  'date',
  'time',
  'timestamp',
  'timestamptz',
  'timestamp_ns',
  'timestamptz_ns',
]);

interface DataWriteMode {
  preserveLineage?: boolean;
  reuseScannedRows?: boolean;
  overlapLocalWrites?: 'files' | 'commit' | undefined;
  outputSpec?: PartitionSpec;
  preserveInputOrder?: boolean;
}

/**
 * Writes rows into new data files for the table's current schema and partition
 * spec, and returns the
 * files without committing them. Rows can be an array, an iterable, or batches
 * from an internal scan.
 */
export function writeDataFiles(
  io: WritableFileIO,
  metadata: TableMetadata,
  tableLocation: string,
  rows: Rows | ScannedWriteRows,
  options: AppendOptions,
  mode: DataWriteMode = {},
): Promise<PreparedAppend> {
  return measureWriteTiming(
    options.onTiming,
    'data-files',
    () => writeDataFilesInternal(
      io, metadata, tableLocation, rows, options, mode,
    ),
    (prepared) => prepared.waitForFinalWrite?.(),
  );
}

async function writeDataFilesInternal(
  io: WritableFileIO,
  metadata: TableMetadata,
  tableLocation: string,
  rows: Rows | ScannedWriteRows,
  options: AppendOptions,
  {
    preserveLineage = false,
    reuseScannedRows = false,
    overlapLocalWrites,
    outputSpec,
    preserveInputOrder = false,
  }: DataWriteMode = {},
): Promise<PreparedAppend> {
  const signal = options.signal;
  signal?.throwIfAborted();
  validateSchemaGuard(options, metadata);
  const targetFileSizeBytes = targetFileSizeOverride(
    options.targetFileSizeBytes,
  );
  const {
    encryption, schema, defaults, writeSchema, fileSchema, reuse, spec,
    columnCompatible,
    orcEncryption, format,
  } = prepareDataWrite(
    metadata, options, preserveLineage, reuseScannedRows, outputSpec,
  );
  const scanned = isScannedWriteRows(rows);
  const { array, writes } = prepareFileWrites(
    io, scanned ? undefined : rows, signal, scanned, format, overlapLocalWrites,
  );
  const maxRowsPerFile = writeRowLimit(options);
  const [parquet, parquetWorkers] =
    format === 'parquet'
      ? await Promise.all([
          import('../../parquet/write/index.js'),
          import('../../parquet/write/column/pool.js'),
        ])
      : [];
  signal?.throwIfAborted();
  const buffer = new DataFileBuffer({
    parquet,
    parquetWorkerCapacity: parquetWorkers?.parquetWriteWorkerCapacity ?? 0,
    metadata,
    schema: writeSchema,
    fileSchema,
    spec,
    format,
    tableLocation,
    encryption,
    reuse,
    maxRowsPerFile,
    targetFileSizeBytes,
    signal,
    writes,
    io,
    ...(orcEncryption && { orcEncryption: orcEncryption.keys }),
    partitionWriter: options.partitionWriter,
    sortedInput: options.sortedInput,
    inputArrayLength: array?.length ?? 0,
    fillDefaults: defaults?.fill,
    preserveInputOrder,
    transformResolver:
      metadata['format-version'] >= 3 ? options.transformResolver : undefined,
  });
  try {
    if (scanned) {
      await bufferScannedRows(buffer, rows, reuse, signal);
    } else if (array) {
      await bufferRowArray(buffer, array, !defaults && !reuse, writes, signal);
    } else {
      await bufferStream(buffer, rows, columnCompatible, signal);
    }
    await buffer.finish();
    const derive = prepareDerivedFileMetrics(
      metadata,
      schema,
      spec,
      options.statsFunctions,
      options.transformResolver,
      orcEncryption?.privateFields,
    );
    if (derive) {
      await writes.drain();
      await derive(io, writes.files, options.encryption, signal);
    }
    if (orcEncryption) {
      removePrivateMetrics(writes.files, orcEncryption.privateFields);
    }
    return { schema, spec, ...(await writes.finish()) };
  } catch (error) {
    await buffer.abandon();
    const written = await writes.abandon();
    await cleanupFiles(
      io,
      written.map((file) => file.path),
    );
    throw error;
  }
}

function validateSchemaGuard(options: AppendOptions, metadata: TableMetadata) {
  if (options.expectedSchema) {
    assertSchemaFields(options.expectedSchema, schemaFor(metadata));
  }
}

function targetFileSizeOverride(
  value: AppendOptions['targetFileSizeBytes'],
): bigint | undefined {
  if (value === undefined) {
    return;
  }
  const target = asLong(value, 'targetFileSizeBytes');
  if (target <= 0n) {
    throw new IcebergError(
      'INVALID_ARGUMENT', 'targetFileSizeBytes must be a positive integer',
    );
  }
  return target;
}

function prepareDataWrite(
  metadata: TableMetadata,
  options: AppendOptions,
  preserveLineage: boolean,
  reuseScannedRows: boolean,
  outputSpec: PartitionSpec | undefined,
) {
  const encryption = assertWritableMetadata(metadata, options.encryption);
  const schema = schemaFor(metadata);
  const defaults =
    metadata['format-version'] === 4
      ? prepareWriteDefaults(schema, options.writeDefaultFunctions, Date.now())
      : undefined;
  const writeSchema = defaults?.schema ?? schema;
  const fileSchema = preserveLineage
    ? {
        ...writeSchema,
        fields: [
          ...writeSchema.fields,
          ...lineageFields(writeSchema.fields, metadata['format-version']),
        ],
      }
    : writeSchema;
  // Internal scans allocate their records. Keep copying rows that can retain
  // views of decoded pages.
  const columnCompatible =
    !defaults &&
    fileSchema.fields.every(
      ({ type }) => typeof type === 'string' &&
        (immutableRowTypes.has(type) || type.startsWith('decimal(')),
    );
  const reuse = reuseScannedRows && columnCompatible;
  const spec = outputSpec ?? defaultPartitionSpec(metadata);
  validatePartitionWrite(
    schema, spec, metadata['format-version'], undefined,
    requiresJavaCompatibleTruncate(metadata),
  );
  const orcEncryption = orcTableWriteEncryption(
    metadata,
    schema,
    spec,
    options.orcEncryption,
  );
  const format = dataFormat(
    metadata,
    fileSchema,
    options.format ?? (orcEncryption ? 'orc' : undefined),
  );
  if (orcEncryption && format !== 'orc') {
    throw new IcebergError(
      'UNSUPPORTED_FEATURE',
      'Native ORC column encryption requires ORC data files',
    );
  }
  return {
    encryption, schema, defaults, writeSchema, fileSchema, reuse, spec,
    columnCompatible,
    orcEncryption, format,
  };
}

function prepareFileWrites(
  io: WritableFileIO,
  rows: Rows | undefined,
  signal: AbortSignal | undefined,
  scanned: boolean,
  format: WriteFormat,
  overlapLocalWrites: 'files' | 'commit' | undefined,
) {
  const array = rows && isStandardRowArray(rows) ? rows : undefined;
  const writes = new DataFileWrites(
    io,
    signal,
    overlapLocalWrites !== undefined &&
      (array !== undefined || scanned) &&
      format === 'parquet',
    overlapLocalWrites === 'commit',
  );
  return { array, writes };
}

function writeRowLimit(options: AppendOptions): number | undefined {
  const maxRowsPerFile = options.maxRowsPerFile ?? undefined;
  if (
    maxRowsPerFile !== undefined &&
    (!Number.isSafeInteger(maxRowsPerFile) || maxRowsPerFile < 1)
  ) {
    throw new IcebergError(
      'INVALID_ARGUMENT',
      'maxRowsPerFile must be a positive integer',
    );
  }
  return maxRowsPerFile;
}

async function bufferStream(
  buffer: DataFileBuffer,
  rows: Rows,
  columnCompatible: boolean,
  signal: AbortSignal | undefined,
): Promise<void> {
  if (columnCompatible && buffer.flatRows &&
      await bufferColumnInput(buffer, rows, signal)) {
    return;
  }
  for await (const row of writeInput(rows, signal)) {
    if (buffer.add(object(row, 'row'))) {
      await buffer.flush();
    }
  }
}

async function bufferScannedRows(
  buffer: DataFileBuffer,
  rows: ScannedWriteRows,
  reuse: boolean,
  signal: AbortSignal | undefined,
): Promise<void> {
  for await (const item of writeInput(rows[writeRowBatches], signal)) {
    if (!(scanRowBatch in item)) {
      if (buffer.add(item)) {
        await buffer.flush();
      }
      continue;
    }
    const batch = item[scanRowBatch];
    const { flatRows } = buffer;
    const source =
      flatRows && reuse
        ? (batch.readRewriteColumns?.() ?? batch.readColumns?.())
        : undefined;
    if (source && flatRows?.matchesColumns(source.names)) {
      await buffer.addColumns(source);
      continue;
    }
    for (const row of batch) {
      signal?.throwIfAborted();
      if (buffer.add(row, true)) {
        await buffer.flush();
      }
    }
  }
}

async function bufferRowArray(
  buffer: DataFileBuffer,
  array: object[],
  bulkAllowed: boolean,
  writes: DataFileWrites,
  signal: AbortSignal | undefined,
): Promise<void> {
  const bulk =
    bulkAllowed &&
    array.length >= buffer.minArrayRows &&
    buffer.canBufferArray;
  for (let index = 0; index < array.length;) {
    const run =
      index > 0 && bulk ? buffer.addArray(array, index) : undefined;
    if (run) {
      index = run.next;
      if (run.full) {
        await buffer.flush();
        continue;
      }
      if (!run.stopped) {
        break;
      }
    } else {
      signal?.throwIfAborted();
    }
    const source = run ? run.source : array[index];
    if (source === undefined) {
      throw new IcebergError('INVALID_ARGUMENT', 'Expected a row object');
    }
    // Yield before buffering the first row and resolve thenable values.
    let row = source;
    const immediate =
      run?.immediate ?? (index > 0 && isImmediateRow(source));
    if (!immediate) {
      if (writes.hasPending) {
        await writes.drain();
      }
      row = await awaitWithSignal(source, signal);
    }
    if (buffer.add(object(row, 'row'), false, immediate)) {
      await buffer.flush();
    }
    index++;
  }
}

function removePrivateMetrics(
  files: readonly ContentFileDescriptor[],
  privateFields: ReadonlySet<number>,
): void {
  for (const file of files) {
    for (const id of privateFields) {
      for (const metrics of [
        file.lowerBounds,
        file.upperBounds,
        file.valueCounts,
        file.nullCounts,
        file.nanCounts,
        file.columnSizes,
        file.totalBytes,
      ]) {
        metrics?.delete(id);
      }
    }
  }
}
