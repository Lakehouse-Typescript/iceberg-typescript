import { encryptedParquetMagic } from '../../parquet/format.js';
import { IcebergError } from '../../errors.js';
import type { EncryptionOptions } from '../../encryption/index.js';
import {
  checksRangeSize,
  openRangeFile,
  readSignalSource,
  readWholeFile,
  scanRangeOpeners,
  yieldToIO,
} from '../files/file-io.js';
import type {
  FileIO,
  BufferRangeFile,
  ScanRangeFile,
} from '../files/file-io.js';
import { isBuiltInLocalRangeRead } from '../local/file-io.js';
import type { ContentFileDescriptor } from '../../manifests/model.js';
import type { Schema, TableMetadata } from '../../metadata/index.js';
import type {
  AvroReadProjection, OrcReadProjection, ParquetReadProjection, ReadProjection,
} from './projection.js';
import {
  smallParquetRangeBytes, validateImportDefaults,
} from './projection.js';
import { hasOrcReadLimits } from './limits.js';
import { readBudgetLimit } from './budget.js';
import { readAheadDemand } from './ahead-budget.js';
import { rowsFromBatches } from '../../rows/batches.js';
import type { RowBatch } from '../../rows/batches.js';
import type { Row, RowStream } from '../../rows/index.js';
import { fileReadTypeContext } from './types.js';
import { parquetFooterOpening, prefetchParquetOpening }
  from '../../parquet/read/file/opening-range.js';
import { bytesPerMebibyte } from '../../units/bytes.js';

let avroDecoder: typeof import('../../avro/table/reader.js') | undefined;
let orcDecoder: typeof import('../../orc/index.js') | undefined;
let parquetDecoder:
  typeof import('../../parquet/read/plaintext.js') | undefined;
let parquetLoading: Promise<NonNullable<typeof parquetDecoder>> | undefined;

function loadParquetDecoder(reading = false) {
  const load = () => import('../../parquet/read/plaintext.js');
  return (parquetLoading ??= (reading ? yieldToIO().then(load) : load())
    .then((decoder) => (parquetDecoder = decoder)));
}

export function preloadParquetDecoder(): void {
  if (!parquetDecoder) {
    void loadParquetDecoder(true).catch(() => {});
  }
}

export function readRows(
  io: FileIO,
  file: ContentFileDescriptor,
  schema: Schema,
  projection?: ReadProjection,
  encryption?: EncryptionOptions,
): RowStream<Row, void> {
  return rowsFromBatches(
    readRowBatches(io, file, schema, projection, encryption),
  );
}

interface FileReadSource {
  io: FileIO;
  file: ContentFileDescriptor;
}

interface FileRead<Projection> extends FileReadSource {
  schema: Schema;
  projection: Projection;
}

type RowBatches =
  | Iterable<RowBatch, unknown, unknown>
  | AsyncIterable<RowBatch, unknown, unknown>;

function fileLayoutProjection(
  file: ContentFileDescriptor,
  projection: ReadProjection | undefined,
  table: TableMetadata | undefined,
): ReadProjection {
  const onFileLayout = projection?.onFileLayout;
  const version = table?.['format-version'] ??
    projection?.[fileReadTypeContext]?.version;
  return {
    ...projection,
    [fileReadTypeContext]: {
      path: file.path,
      ...(version !== undefined && { version }),
    },
    ...(file.keyMetadata != null && onFileLayout
      ? {
          includeColumnSizes: false,
          onFileLayout: ({ fieldIds }) => onFileLayout({ fieldIds }),
        }
      : {}),
  };
}

function openDataRange(
  { io, file }: FileReadSource,
): Promise<BufferRangeFile | undefined> {
  const { path, fileSize, keyMetadata } = file;
  if (keyMetadata == null) {
    return openRangeFile(io, path, fileSize);
  }
  return import('../../encryption/stream.js').then(({ openEncryptedRange }) =>
    openEncryptedRange(io, path, keyMetadata, fileSize),
  );
}

function openLocalRange(
  { io, file }: FileReadSource,
): Promise<ScanRangeFile | undefined> | undefined {
  return scanRangeOpeners.get(io)?.(file.path, file.fileSize);
}

async function* readLocalBatches(
  range: ScanRangeFile,
  read: () => RowBatches,
): AsyncGenerator<RowBatch, void, unknown> {
  try {
    yield* read();
  } finally {
    const closing = range.close();
    if (closing) {
      await closing;
    }
  }
}

function capturedFile(
  file: ContentFileDescriptor,
  range: ScanRangeFile,
  tableRead: boolean,
) {
  if (tableRead && range.fingerprint !== undefined) {
    return { path: file.path, fingerprint: range.fingerprint };
  }
}

async function* readAvroBatches(
  read: FileRead<AvroReadProjection>,
  avro: NonNullable<typeof avroDecoder>,
  tableRead: boolean,
): AsyncGenerator<RowBatch, void, unknown> {
  const { io, file, schema, projection } = read;
  const streaming = file.fileSize > BigInt(avro.AVRO_READ_WINDOW);
  const local = tableRead && isBuiltInLocalRangeRead(io);
  if ((streaming || local) && file.keyMetadata == null) {
    const range = await openLocalRange(read);
    if (range) {
      yield* readLocalBatches(range, () =>
        avro.decodeAvroFileBatches(
          range, schema, projection, capturedFile(file, range, tableRead),
        ),
      );
      return;
    }
  }
  if (streaming) {
    const range = await openDataRange(read);
    if (range) {
      yield* avro.decodeAvroFileBatches(range, schema, projection);
      return;
    }
  }
  yield* avro.decodeAvroBatches(await dataBytes(io, file), schema, projection);
}

async function* readLocalOrc(
  { file, schema, projection }: FileRead<OrcReadProjection>,
  orc: NonNullable<typeof orcDecoder>,
  range: ScanRangeFile,
): AsyncGenerator<RowBatch, void, unknown> {
  const local = range.fingerprint === undefined
    ? undefined
    : { path: file.path, fingerprint: range.fingerprint };
  // One bounded read can serve the footer and every stripe of a small file.
  if (
    range.size <= bytesPerMebibyte &&
    !projection.orcPruning &&
    !hasOrcReadLimits(projection.readLimits)
  ) {
    yield* orc.decodeOrcBatches(
      await range.read(0, range.size), schema, projection, local,
    );
  } else {
    yield* orc.decodeOrcFileBatches(range, schema, projection, local);
  }
}

async function* readOrcBatches(
  read: FileRead<OrcReadProjection>,
  orc: NonNullable<typeof orcDecoder>,
): AsyncGenerator<RowBatch, void, unknown> {
  const { io, file, schema, projection } = read;
  if (
    file.fileSize >= 5n &&
    !projection.orc?.keyProvider &&
    isBuiltInLocalRangeRead(readSignalSource(io)) &&
    file.keyMetadata == null
  ) {
    const range = await openLocalRange(read);
    if (range) {
      yield* readLocalBatches(range, () => readLocalOrc(read, orc, range));
      return;
    }
  }
  const range = await openDataRange(read);
  if (range) {
    yield* orc.decodeOrcFileBatches(range, schema, projection);
    return;
  }
  const bytes = await dataBytes(io, file);
  yield* projection.orc?.keyProvider
    ? orc.decodeOrcFileBatches(orc.orcBufferFile(bytes), schema, projection)
    : orc.decodeOrcBatches(bytes, schema, projection);
}

async function* readLocalParquet(
  { file, schema, projection }: FileRead<ParquetReadProjection>,
  parquet: NonNullable<typeof parquetDecoder>,
  range: ScanRangeFile,
  tableRead: boolean,
): AsyncGenerator<RowBatch, void, unknown> {
  const signal = projection.parquetReadSignal;
  signal?.throwIfAborted();
  const local = capturedFile(file, range, tableRead);
  const readSmallFile = parquet.canReadSmallLocalParquet(schema, projection);
  const load = await parquet.openParquetFileReader(
    range,
    local && { ...local, ...(readSmallFile && { readSmallFile }) },
    undefined,
    false,
    projection.readLimits?.parquetFooterBytes,
    projection.parquetPruning !== undefined,
  );
  const batches = load(schema, projection);
  if (Array.isArray(batches)) {
    for (const batch of batches) {
      signal?.throwIfAborted();
      yield batch;
    }
  } else {
    yield* batches;
  }
}

async function readEncryptedParquet(
  { io, file, schema, projection }: FileRead<ParquetReadProjection>,
  parquet: NonNullable<typeof parquetDecoder>,
  keyMetadata: Uint8Array,
  originalProjection: ParquetReadProjection | undefined,
  encryption: EncryptionOptions | undefined,
): Promise<RowBatches | undefined> {
  let source = await openRangeFile(io, file.path, file.fileSize);
  let full: Uint8Array | undefined;
  if (!source) {
    await projection[readAheadDemand]?.wait();
    const bytes = await storedDataBytes(io, file);
    full = bytes;
    source = {
      size: bytes.byteLength,
      async read(offset, length) {
        return Buffer.from(bytes.subarray(offset, offset + length));
      },
    };
  }
  const magic = (await source.read(0, 4)).toString('ascii');
  if (magic === encryptedParquetMagic) {
    const { decodeModularParquetBatches } =
      await import('../../parquet/read/encoding/modular.js');
    return decodeModularParquetBatches(
      source, keyMetadata, file.path, schema, originalProjection,
      encryption?.allowParquetCtr,
    );
  }
  if (magic !== 'AGS1') {
    throw new IcebergError(
      'UNSUPPORTED_FEATURE',
      `Unsupported encrypted Parquet footer mode for ${file.path}`,
    );
  }
  if (full) {
    const { readEncrypted } = await import('../../encryption/stream.js');
    const bytes = await readEncrypted(
      { read: async () => full }, file.path, keyMetadata, file.fileSize,
    );
    return parquet.decodeParquetBatches(bytes, schema, projection);
  }
}

async function* readParquetBatches(
  read: FileRead<ParquetReadProjection>,
  tableRead: boolean,
  skipLocal: boolean,
  originalProjection: ParquetReadProjection | undefined,
  encryption: EncryptionOptions | undefined,
): AsyncGenerator<RowBatch, void, unknown> {
  const { io, file, schema, projection } = read;
  const demand = projection[readAheadDemand];
  const whole = projection.parquetReadWhole && demand?.needed !== false;
  if (
    !parquetDecoder && !whole && file.keyMetadata == null &&
    (skipLocal || !scanRangeOpeners.has(io)) &&
    file.fileSize >= 12n && checksRangeSize(io, file.path)
  ) {
    const range = await openRangeFile(io, file.path, file.fileSize);
    if (range) {
      const selected = rangeParquetProjection(io, file, range, projection);
      yield* readColdParquetRange(range, schema, selected);
      return;
    }
  }
  const parquet = parquetDecoder ?? await loadParquetDecoder();
  if (file.keyMetadata == null) {
    if (whole) {
      // A size-checking reader can validate a single whole-object request.
      const range = checksRangeSize(io, file.path)
        ? await openRangeFile(io, file.path, file.fileSize)
        : undefined;
      const bytes = range
        ? await range.read(0, range.size)
        : await dataBytes(io, file);
      yield* parquet.decodeParquetBatches(bytes, schema, projection);
      return;
    }
    if (!skipLocal) {
      const range = await openLocalRange(read);
      if (range) {
        yield* readLocalBatches(range, () =>
          readLocalParquet(read, parquet, range, tableRead),
        );
        return;
      }
    }
  } else {
    const batches = await readEncryptedParquet(
      read, parquet, file.keyMetadata, originalProjection, encryption,
    );
    if (batches) {
      yield* batches;
      return;
    }
  }
  const range = await openDataRange(read);
  if (range) {
    yield* parquet.decodeParquetFileBatches(
      range, schema, rangeParquetProjection(io, file, range, projection),
    );
    return;
  }
  await demand?.wait();
  yield* parquet.decodeParquetBatches(
    await dataBytes(io, file), schema, projection,
  );
}

async function* readColdParquetRange(
  range: BufferRangeFile, schema: Schema, projection: ParquetReadProjection,
): AsyncGenerator<RowBatch, void, unknown> {
  const { window, mergeLeading } = parquetFooterOpening(range.size, projection);
  const demand = projection[readAheadDemand];
  const size = demand?.decodeOnDemand && range.size <= smallParquetRangeBytes
    ? range.size : Math.min(range.size, window);
  if (size < range.size && !mergeLeading) {
    const parquet = await loadParquetDecoder();
    yield* parquet.decodeParquetFileBatches(range, schema, projection);
    return;
  }
  // Start the same range the decoder will request once its modules are loaded.
  const opening = prefetchParquetOpening(
    range, size, projection.parquetReadSignal,
  );
  try {
    const parquet = await loadParquetDecoder(true);
    yield* parquet.decodeParquetFileBatches(opening.file, schema, projection);
  } finally {
    await opening.close();
  }
}

function rangeParquetProjection(
  io: FileIO, file: ContentFileDescriptor, range: BufferRangeFile,
  projection: ParquetReadProjection,
): ParquetReadProjection {
  if (file.keyMetadata != null || !checksRangeSize(io, file.path)) {
    return projection;
  }
  return range.size <= Math.min(smallParquetRangeBytes, readBudgetLimit(io))
    ? { ...projection, parquetFooterWindow: smallParquetRangeBytes }
    : { ...projection, parquetMergeLeadingRange: true };
}

export async function* readRowBatches(
  io: FileIO,
  file: ContentFileDescriptor,
  schema: Schema,
  projection?: ReadProjection,
  encryption?: EncryptionOptions,
  table?: TableMetadata,
  skipLocalParquet = false,
): AsyncGenerator<RowBatch, void, unknown> {
  if (file.columnFiles?.length) {
    await projection?.[readAheadDemand]?.wait();
    const { readColumnFiles } = await import('./column-files.js');
    const { columnFiles, ...base } = file;
    yield* readColumnFiles(
      io, base, schema, columnFiles, projection, encryption,
    );
    return;
  }
  const streamProjection = fileLayoutProjection(file, projection, table);
  const validateDefaults = projection?.[validateImportDefaults];
  if (validateDefaults) {
    const validate = streamProjection.validateStoredSchema;
    streamProjection.validateStoredSchema =
      (hasField, childIds, isRequired) => {
        validate?.(hasField, childIds, isRequired);
        validateDefaults(schema, hasField);
      };
  }
  const source = { io, file, schema };
  switch (file.format) {
    case 'AVRO': {
      const avro = (avroDecoder ??= await import('../../avro/table/reader.js'));
      yield* readAvroBatches(
        { ...source, projection: streamProjection }, avro, table !== undefined,
      );
      return;
    }
    case 'ORC': {
      const orc = (orcDecoder ??= await import('../../orc/index.js'));
      if (projection?.orc?.keyProvider) {
        const { orcKeyLocation } = await import('../../orc/read/encryption.js');
        streamProjection.orc = orcKeyLocation(projection.orc, file.path);
      }
      yield* readOrcBatches({ ...source, projection: streamProjection }, orc);
      return;
    }
    case 'PARQUET': {
      const demand = streamProjection[readAheadDemand];
      if (demand?.prefetchedParquet) {
        const bytes = demand.prefetchedParquet;
        demand.prefetchedParquet = undefined;
        await demand.wait();
        const parquet = parquetDecoder ?? await loadParquetDecoder();
        yield* parquet.decodeParquetBatches(bytes, schema, streamProjection);
        return;
      }
      yield* readParquetBatches(
        { ...source, projection: streamProjection },
        table !== undefined, skipLocalParquet, projection, encryption,
      );
      return;
    }
    default:
      throw new IcebergError(
        'UNSUPPORTED_FEATURE',
        `Unsupported data format ${file.format} in ${file.path}`,
      );
  }
}

export async function dataBytes(
  io: FileIO,
  file: ContentFileDescriptor,
): Promise<Uint8Array> {
  if (file.keyMetadata != null) {
    const { readEncrypted } = await import('../../encryption/stream.js');
    return readEncrypted(io, file.path, file.keyMetadata, file.fileSize);
  }
  return storedDataBytes(io, file);
}

async function storedDataBytes(
  io: FileIO,
  file: ContentFileDescriptor,
): Promise<Uint8Array> {
  const bytes = await readWholeFile(io, file.path, file.fileSize);
  if (BigInt(bytes.length) !== file.fileSize) {
    throw new IcebergError(
      'CORRUPT_DATA',
      `Unexpected length for data file ${file.path}`,
    );
  }
  return bytes;
}
