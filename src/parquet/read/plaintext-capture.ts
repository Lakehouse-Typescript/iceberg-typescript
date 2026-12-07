import type { Schema } from '../../metadata/index.js';
import { rowIdField, sequenceField } from '../../metadata/schema/columns.js';
import type { ParquetReadProjection } from '../../io/read/projection.js';
import { onFileRowCount } from '../../io/read/projection.js';
import { readAheadDemand } from '../../io/read/ahead-budget.js';
import type { FileMetaData } from '../types.js';
import { hasParquetPageLimits } from '../../io/read/limits.js';

export function canReadFlatCaptureLayout(metadata: FileMetaData): boolean {
  return metadata.num_rows > 0n && metadata.num_rows <= 65_536n &&
    metadata.row_groups.length === 1 &&
    metadata.row_groups[0]?.num_rows === metadata.num_rows;
}

export function readsWholeFile(
  metadata: FileMetaData,
  options: ParquetReadProjection,
): boolean {
  const prefix = options.parquetFilePrefix;
  return prefix !== undefined &&
    !options.parquetFilter && !options.parquetRange &&
    prefix >= Number(metadata.num_rows) && metadata.num_rows <= 262_144n;
}

export function canDecodeReadAheadCapture(
  schema: Schema, projection: ParquetReadProjection,
): boolean {
  const filterDecodedIntegers = projection.parquetFilterDecodedIntegers &&
    schema.fields.every(({ type, required }) => type === 'int' && required);
  return !hasParquetPageLimits(projection.readLimits) &&
    canReadFlatCapture(schema, projection) &&
    (!projection.parquetPruning || filterDecodedIntegers === true);
}

export function canReadSmallLocalParquet(
  schema: Schema,
  projection: ParquetReadProjection,
): boolean {
  return projection.parquetSerialDecode === true &&
    !projection.readLimits && !projection[readAheadDemand] &&
    (!projection.parquetPruning ||
      projection.parquetFilterDecodedIntegers === true) &&
    canReadFlatCapture(schema, projection);
}

export function canReadFlatCapture(
  schema: Schema,
  projection: ParquetReadProjection,
): boolean {
  return !projection[onFileRowCount] &&
    !projection.nameMapping && !projection.resolveSchema &&
    !projection.validateStoredSchema && !projection.onFileLayout &&
    !projection.validateStoredFieldIds &&
    !projection.parquetFilter &&
    !projection.parquetRange && projection.parquetFilePrefix === undefined &&
    schema.fields.some(({ type }) => type === 'int' || type === 'string') &&
    schema.fields.every(({ id, type }) =>
      type === 'int' || type === 'string' ||
      (type === 'long' && (id === rowIdField.id || id === sequenceField.id)),
    );
}
