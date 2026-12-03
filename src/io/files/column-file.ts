import { IcebergError } from '../../errors.js';
import type { ContentFileDescriptor } from '../../manifests/model.js';
import type { V4ColumnFile } from '../../manifests/v4/types.js';
import { FileContent } from '../../manifests/wire.js';
import type { ReadProjection } from '../read/projection.js';

export function columnFileDescriptor(
  column: V4ColumnFile,
  recordCount: bigint,
  path = column.location,
): ContentFileDescriptor {
  return {
    content: FileContent.Data,
    path,
    fileSize: column.fileSize,
    format: column.fileFormat,
    recordCount,
    partition: {},
    ...(column.keyMetadata && { keyMetadata: column.keyMetadata }),
  };
}

export function columnFileProjection(
  column: V4ColumnFile,
  projection?: ReadProjection,
): ReadProjection {
  return {
    ...projection,
    validateStoredFieldIds(ids) {
      for (const id of column.fieldIds) {
        if (!ids.has(id)) {
          throw new IcebergError(
            'CORRUPT_DATA',
            `Column file ${column.location} is missing field ID ${id}`,
          );
        }
      }
    },
  };
}
