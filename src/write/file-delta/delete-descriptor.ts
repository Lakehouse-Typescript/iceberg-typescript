import { isFileFormat } from '../../io/files/formats.js';
import type { FileIO } from '../../io/files/file-io.js';
import type { TableMetadata, PartitionSpec } from '../../metadata/index.js';
import type { ContentFileDescriptor, HistoricalPartitionLayout, Partition }
  from '../../manifests/index.js';
import {
  FileContent,
  partitionTypes,
  validateDeletionVectorMetadata,
  validateRuntimePartitionLayout,
} from '../../manifests/index.js';
import { IcebergError } from '../../errors.js';
import { resolveExternalFileLocation } from '../append/locations.js';
import { schemaForPartitionSpec } from '../index.js';
import { asLong, schemaFor } from '../../metadata/index.js';
import { primitiveValue } from '../../values/index.js';
import {
  defaultNameMappingProperty,
  parseNameMapping,
} from '../../metadata/name-mapping.js';
import { readRowBatches } from '../../io/read/data-file.js';
import type { StoredFieldPath } from '../../io/read/projection.js';
import { fieldPath } from '../../metadata/schema/fields.js';
import { hasBounds } from '../../metrics/index.js';
import { allowsPrimitivePromotion } from '../../table-evolution/index.js';
import type { DeleteFileDescriptor, RowDeltaOptions } from './types.js';

export async function deleteDescriptor(
  io: FileIO,
  table: TableMetadata,
  input: DeleteFileDescriptor,
  options: RowDeltaOptions,
): Promise<ContentFileDescriptor> {
  const version = validateDeleteKind(table, input);
  const path = await resolveExternalFileLocation(io, input.path);
  const {
    contentOffset,
    contentSize,
    dataSequenceNumber: _sequence,
    ...rest
  } = input;
  const file: ContentFileDescriptor = {
    ...rest,
    path,
    fileSize: asLong(input.fileSize, 'delete file size'),
    recordCount: asLong(input.recordCount, 'delete file record count'),
    partition: input.partition ?? {},
    ...(input.format !== 'PUFFIN' && {
      splitOffsets: null,
      columnSizes: null,
      valueCounts: null,
      nullCounts: null,
      nanCounts: null,
      lowerBounds: null,
      upperBounds: null,
      totalBytes: null,
      ...((version === 2 || input.content === FileContent.PositionDeletes) && {
        sortOrderId: null,
      }),
    }),
    ...(contentOffset !== undefined && {
      contentOffset: asLong(contentOffset, 'deletion vector offset'),
    }),
    ...(contentSize !== undefined && {
      contentSize: asLong(contentSize, 'deletion vector size'),
    }),
    ...(input.referencedDataFile != null && {
      referencedDataFile: await resolveExternalFileLocation(
        io,
        input.referencedDataFile,
      ),
    }),
  };
  if (
    file.fileSize <= 0n ||
    file.recordCount < 0n ||
    (io.size && (await io.size(path)) !== file.fileSize)
  ) {
    throw new IcebergError(
      'INVALID_ARGUMENT',
      `Invalid imported delete file length or record count: ${path}`,
    );
  }
  if (
    file.keyMetadata != null &&
    (version < 3 || !(file.keyMetadata instanceof Uint8Array))
  ) {
    throw new IcebergError('INVALID_ARGUMENT', 'Invalid delete key metadata');
  }
  if (
    file.format !== 'PUFFIN' &&
    (contentOffset !== undefined || contentSize !== undefined)
  ) {
    throw new IcebergError(
      'INVALID_ARGUMENT',
      'Only deletion vectors use blob offsets',
    );
  }
  if (file.content === FileContent.EqualityDeletes) {
    await validateImportedEqualityDelete(io, table, file, options, version);
  } else if (file.equalityIds?.length) {
    throw new IcebergError(
      'INVALID_ARGUMENT',
      'Position deletes cannot contain equality field IDs',
    );
  }
  validateDeletionVectorMetadata(file, version);
  return file;
}

function validateDeleteKind(
  table: TableMetadata,
  input: DeleteFileDescriptor,
): TableMetadata['format-version'] {
  if (
    input.content !== FileContent.PositionDeletes &&
    input.content !== FileContent.EqualityDeletes
  ) {
    throw new IcebergError(
      'INVALID_ARGUMENT',
      'An imported delete file requires position or equality content',
    );
  }
  const version = table['format-version'];
  if (
    version < 2 ||
    (version === 4 && input.format !== 'PUFFIN') ||
    (version >= 3 &&
      input.content === FileContent.PositionDeletes &&
      input.format !== 'PUFFIN')
  ) {
    throw new IcebergError(
      'UNSUPPORTED_FEATURE',
      `This delete format cannot be added to an Iceberg v${version} table`,
    );
  }
  if (!isFileFormat(input.format)) {
    throw new IcebergError(
      'UNSUPPORTED_FEATURE',
      'Unsupported delete file format',
    );
  }
  return version;
}

export function importedDeletePartition(
  table: TableMetadata,
  spec: PartitionSpec,
  partition: Partition,
  options: RowDeltaOptions,
  layout?: HistoricalPartitionLayout,
): Partition {
  const schema = layout?.schema ?? schemaForPartitionSpec(table, spec);
  const resolve =
    table['format-version'] >= 3 ? options.transformResolver : undefined;
  const types = layout?.types ?? partitionTypes(schema, spec, resolve);
  validateRuntimePartitionLayout(schema, spec, types, resolve);
  if (Object.keys(partition).some((name) => !types.has(name))) {
    throw new IcebergError(
      'INVALID_ARGUMENT', 'Unexpected delete partition field',
    );
  }
  return Object.fromEntries(
    spec.fields.map((field) => {
      const type = types.get(field.name);
      if (
        !type ||
        (!Object.hasOwn(partition, field.name) && field.transform !== 'void')
      ) {
        throw new IcebergError(
          'INVALID_ARGUMENT',
          `Missing delete partition field ${field.name}`,
        );
      }
      const value = partition[field.name] ?? null;
      if (value !== null && field.transform === 'void') {
        throw new IcebergError(
          'INVALID_ARGUMENT', `Void partition field ${field.name} must be null`,
        );
      }
      return [
        field.name,
        value === null ? null : primitiveValue(type, value),
      ];
    }),
  );
}

async function validateImportedEqualityDelete(
  io: FileIO,
  table: TableMetadata,
  file: ContentFileDescriptor,
  options: RowDeltaOptions,
  version: TableMetadata['format-version'],
): Promise<void> {
  const keys = file.equalityIds;
  if (
    file.referencedDataFile ||
    !keys?.length ||
    new Set(keys).size !== keys.length
  ) {
    throw new IcebergError(
      'INVALID_ARGUMENT',
      'Invalid equality delete field IDs',
    );
  }
  const schema = schemaFor(table);
  const mapping = table.properties?.[defaultNameMappingProperty];
  let count = 0n;
  const projection = { ...schema, fields: [] };
  const batches = readRowBatches(
    io,
    file,
    projection,
    {
      ...(mapping !== undefined && {
        nameMapping: parseNameMapping(mapping),
      }),
      ...(options.orc?.keyProvider && {
        orc: { keyProvider: options.orc.keyProvider },
      }),
      resolveSchema(_fieldType, fieldPath) {
        validateEqualityKeys(table, file, keys, fieldPath, version);
        return projection;
      },
    },
    options.encryption,
  );
  for await (const batch of batches) {
    options.signal?.throwIfAborted();
    if (batch.rowCount !== undefined) {
      count += BigInt(batch.rowCount);
    } else {
      for (const _row of batch) {
        count++;
      }
    }
  }
  validateDeleteRecordCount(file, count);
}

export function validateDeleteRecordCount(
  file: ContentFileDescriptor, actual: bigint,
): void {
  if (file.recordCount !== actual) {
    throw new IcebergError(
      'INVALID_ARGUMENT',
      `Delete file ${file.path} has ${actual} records, expected ${
        file.recordCount}`,
    );
  }
}

function validateEqualityKeys(
  table: TableMetadata,
  file: ContentFileDescriptor,
  keys: readonly number[],
  paths: StoredFieldPath,
  version: TableMetadata['format-version'],
): void {
  const schemas = [schemaFor(table), ...(table.schemas ?? []).toReversed()];
  for (const id of keys) {
    const stored = paths(id)?.at(-1)?.type;
    if (stored === undefined) {
      throw new IcebergError(
        'INVALID_METADATA',
        `Missing equality field ID ${id} in delete file ${file.path}`,
      );
    }
    const type = schemas
      .map((candidate) => fieldPath(candidate.fields, id)?.at(-1)?.type)
      .find((value) => value !== undefined);
    if (
      typeof type !== 'string' ||
      !hasBounds(type) ||
      type === 'float' ||
      type === 'double' ||
      typeof stored !== 'string' ||
      !allowsPrimitivePromotion(stored, type, version)
    ) {
      throw new IcebergError(
        'INVALID_METADATA',
        `Invalid equality field ID ${id} in delete file ${file.path}`,
      );
    }
  }
}
