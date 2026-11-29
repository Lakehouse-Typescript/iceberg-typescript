import { INT_MAX } from '../../../metadata/values.js';
import { isDataFormat } from '../../../io/formats.js';
import { rowIdField } from '../../../metadata/columns.js';
import { IcebergError } from '../../../errors.js';
import { array, integer, object, string } from '../../../metadata/index.js';
import { resolveMetadataPath } from '../../../metadata/location.js';
import type { V4ColumnFile } from '../../../manifests/v4/types.js';
import { bytes, positiveLong } from './wire-values.js';

export function scanColumnFiles(
  value: unknown,
  tableLocation: string,
): V4ColumnFile[] {
  if (value == null) {
    throw new IcebergError(
      'INVALID_RESPONSE',
      'Draft v4 server scan tasks must specify column-files',
    );
  }
  const ids = new Set<number>();
  return array(value, 'scan column files').map((value) => {
    const column = object(value, 'scan column file');
    const fileFormat = string(
      column['file-format'],
      'scan column file format',
    ).toUpperCase();
    if (!isDataFormat(fileFormat)) {
      throw new IcebergError(
        'INVALID_RESPONSE',
        'Invalid scan column file format',
      );
    }
    const path = string(column.location, 'scan column file location');
    if (!path.length) {
      throw new IcebergError(
        'INVALID_RESPONSE',
        'Missing scan column file location',
      );
    }
    const fieldIds = array(
      column['field-ids'],
      'scan column file field IDs',
    ).map((value) => {
      const id = integer(value, 'scan column file field ID');
      if (id < 1 || id > INT_MAX || id === rowIdField.id || ids.has(id)) {
        throw new IcebergError(
          'INVALID_RESPONSE',
          'Invalid scan column file field ID',
        );
      }
      ids.add(id);
      return id;
    });
    if (!fieldIds.length) {
      throw new IcebergError(
        'INVALID_RESPONSE',
        'Missing scan column file field IDs',
      );
    }
    return {
      location: resolveMetadataPath(tableLocation, path),
      fileFormat,
      fieldIds,
      fileSize: positiveLong(
        column['file-size-in-bytes'],
        'scan column file size',
        1n,
      ),
      ...(column['key-metadata'] != null && {
        keyMetadata: bytes(
          column['key-metadata'],
          'scan column file key metadata',
        ),
      }),
    };
  });
}
