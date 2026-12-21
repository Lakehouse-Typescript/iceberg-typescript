import type { DataFormat } from '../../io/files/formats.js';
import { randomUUID } from 'node:crypto';
import { encodeTableAvro } from '../../avro/table/writer.js';
import { prepareWriteDefaults } from '../../expressions/defaults.js';
import { sealFile, type EncryptionWriter } from '../../encryption/index.js';
import { IcebergError } from '../../errors.js';
import type { WritableFileIO } from '../../io/files/file-io.js';
import type { ContentFileDescriptor } from '../../manifests/index.js';
import { indexSchema } from '../../metadata/index.js';
import type {
  Field, PartitionSpec, Schema, TableMetadata,
} from '../../metadata/index.js';
import { encodeOrc } from '../../orc/write/index.js';
import { encodeParquet } from '../../parquet/write/index.js';
import {
  prepareDerivedFileMetrics,
} from '../../derived-file-metrics/writer.js';
import type { UpdateOptions } from '../update.js';
import type { ReadonlyRow } from '../../rows/index.js';

function omitStats<T>(
  stats: Map<number, T> | null | undefined,
  fields: ReadonlySet<number>,
): Map<number, T> | null {
  if (!stats) {
    return null;
  }
  return new Map([...stats].filter(([id]) => !fields.has(id)));
}

export interface OverlayWriter {
  io: WritableFileIO;
  table: TableMetadata;
  schema: Schema;
  sequence: Field;
  timestamp: Field;
  requiredNames: ReadonlySet<string>;
  format: NonNullable<UpdateOptions['format']>;
  fileFormat: DataFormat;
  options: UpdateOptions;
  encryption: EncryptionWriter | undefined;
  location: (name: string) => string;
  now: number;
  derivedDependencies: ReadonlyMap<number, ReadonlySet<number> | undefined>;
  created: string[];
}

function projectOverlayRows(
  rows: readonly (ReadonlyRow | null)[],
  fields: readonly Field[],
  requiredNames: ReadonlySet<string>,
) {
  return rows.map((row) =>
    Object.fromEntries(
      fields.map((field) => {
        const value = row?.[field.name] ?? null;
        if (row && value === null && requiredNames.has(field.name)) {
          throw new IcebergError(
            'INVALID_ARGUMENT',
            `Missing required field ${field.name}`,
          );
        }
        return [field.name, value];
      }),
    ),
  );
}

function encodeOverlay(
  { table, format, encryption }: OverlayWriter,
  schema: Schema,
  rows: ReadonlyRow[],
) {
  if (format === 'orc') {
    return encodeOrc(schema, rows, table.properties, encryption);
  }
  const bytes = format === 'avro'
    ? encodeTableAvro(schema, rows, table.properties)
    : encodeParquet(schema, rows, table.properties);
  return sealFile(bytes, encryption);
}

function clearOverlayStats(
  file: ContentFileDescriptor,
  columnFiles: NonNullable<ContentFileDescriptor['columnFiles']>,
  fieldIds: Set<number>,
  derivedDependencies: OverlayWriter['derivedDependencies'],
) {
  for (const [id, dependencies] of derivedDependencies) {
    if (
      dependencies === undefined ||
      [...dependencies].some((source) => fieldIds.has(source))
    ) {
      fieldIds.add(id);
    }
  }
  const updated = {
    ...file,
    columnFiles,
    tightStats: false,
    columnSizes: omitStats(file.columnSizes, fieldIds),
    valueCounts: omitStats(file.valueCounts, fieldIds),
    nullCounts: omitStats(file.nullCounts, fieldIds),
    nanCounts: omitStats(file.nanCounts, fieldIds),
    totalBytes: omitStats(file.totalBytes, fieldIds),
    lowerBounds: omitStats(file.lowerBounds, fieldIds),
    upperBounds: omitStats(file.upperBounds, fieldIds),
  };
  delete updated.deletionVector;
  return updated;
}

export async function writeOverlay(
  writer: OverlayWriter,
  file: ContentFileDescriptor,
  spec: PartitionSpec,
  changed: ReadonlySet<string>,
  rows: readonly (ReadonlyRow | null)[],
): Promise<ContentFileDescriptor> {
  const {
    io, table, schema, sequence, timestamp, requiredNames,
    format, fileFormat, options,
    location, now, derivedDependencies, created,
  } = writer;
  const updated = schema.fields.filter((field) => changed.has(field.name));
  const fields: Field[] = [
    ...updated.map((field) => ({ ...field, required: false })),
    sequence,
    timestamp,
  ];
  const overlaySchema = { ...schema, fields };
  const defaults = prepareWriteDefaults(
    overlaySchema, options.writeDefaultFunctions, now,
  );
  const overlayRows = projectOverlayRows(rows, fields, requiredNames);
  const fieldIds = new Set(indexSchema(overlaySchema, true).keys());
  const physicalRows = defaults ? overlayRows.map(defaults.fill) : overlayRows;
  const physicalSchema = defaults?.schema ?? overlaySchema;
  const physical = encodeOverlay(writer, physicalSchema, physicalRows);
  const path = location(`${randomUUID()}-columns.${format}`);
  await io.write(path, physical.bytes, options.signal);
  created.push(path);
  const descriptors =
    file.columnFiles?.flatMap((descriptor) => {
      const retained = descriptor.fieldIds.filter((id) => !fieldIds.has(id));
      return retained.length ? [{ ...descriptor, fieldIds: retained }] : [];
    }) ?? [];
  descriptors.push({
    location: path,
    fileFormat,
    fieldIds: [...updated.map((field) => field.id), sequence.id, timestamp.id],
    fileSize: BigInt(physical.bytes.byteLength),
    ...(physical.keyMetadata && { keyMetadata: physical.keyMetadata }),
  });
  const updatedFile = clearOverlayStats(
    file, descriptors, fieldIds, derivedDependencies,
  );
  const derive = prepareDerivedFileMetrics(
    table, schema, spec, options.statsFunctions, options.transformResolver,
  );
  if (derive) {
    await derive(io, [updatedFile], options.encryption, options.signal);
  }
  return updatedFile;
}
