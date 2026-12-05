import { IcebergError, invalidMetadata } from '../../errors.js';
import type { StatisticsBlobMetadata, TableStatisticsFile } from '../types.js';
import {
  INT_MIN,
  INT_MAX,
  array,
  asLong,
  integer,
  isRecord,
  metadataArray,
  object,
  string,
} from '../schema/values.js';

export function statisticsBlobMetadata(value: unknown): StatisticsBlobMetadata {
  const input = object(value, 'statistics blob metadata');
  const type = string(input.type, 'blob type');
  if (!type) {
    invalidMetadata('Missing blob type');
  }
  const fields = array(input.fields, 'blob fields').map((item) => {
    const id = integer(item, 'blob field ID');
    if (id < INT_MIN || id > INT_MAX) {
      invalidMetadata('Invalid blob field ID');
    }
    return id;
  });
  const properties =
    input.properties === undefined
      ? undefined
      : Object.fromEntries(
          Object.entries(object(input.properties, 'blob properties')).map(
            ([key, item]) => [key, string(item, key)],
          ),
        );
  return {
    type,
    fields,
    'snapshot-id': asLong(input['snapshot-id'], 'blob snapshot ID'),
    'sequence-number': asLong(input['sequence-number'], 'blob sequence number'),
    ...(properties && { properties }),
  };
}

export function tableStatisticsEntries<File>(
  table: { statistics?: readonly File[] } | undefined,
): File[];
export function tableStatisticsEntries(
  table: { statistics?: unknown } | undefined,
): unknown[];
export function tableStatisticsEntries(
  table: { statistics?: unknown } | undefined,
): unknown[] {
  return Array.isArray(table?.statistics) ? table.statistics : [];
}

export function statisticsSnapshotId(file: unknown): bigint | undefined {
  if (isRecord(file)) {
    try {
      return asLong(file['snapshot-id'], 'statistics snapshot ID');
    } catch (error) {
      if (!(error instanceof IcebergError)) {
        throw error;
      }
    }
  }
}

export function isStatisticsPath(
  file: unknown,
): file is Record<string, unknown> & { 'statistics-path': string } {
  return isRecord(file) && typeof file['statistics-path'] === 'string' &&
    file['statistics-path'].length > 0;
}

export function tableStatisticsFile(value: unknown): TableStatisticsFile {
  const file = object(value, 'table statistics file');
  const id = asLong(file['snapshot-id'], 'statistics snapshot ID');
  const size = asLong(file['file-size-in-bytes'], 'statistics file size');
  const footerSize = asLong(
    file['file-footer-size-in-bytes'], 'statistics footer size',
  );
  const path = string(file['statistics-path'], 'statistics path');
  if (!path || footerSize < 16n || size < footerSize + 4n) {
    invalidMetadata(`Invalid table statistics file for snapshot ${id}`);
  }
  const key = file['key-metadata'];
  return {
    ...file,
    'snapshot-id': id,
    'statistics-path': path,
    'file-size-in-bytes': size,
    'file-footer-size-in-bytes': footerSize,
    'blob-metadata': array(file['blob-metadata'], 'statistics blob metadata')
      .map(statisticsBlobMetadata),
    ...(key === undefined ? {} : {
      'key-metadata': string(key, 'statistics key metadata'),
    }),
  };
}

/** Checks partition statistics and normalizes usable Puffin entries. */
export function checkStatisticsFiles(table: Record<string, unknown>): void {
  const statsSnapshots = new Set<bigint>();
  for (const item of metadataArray(table, 'partition-statistics')) {
    const file = object(item, 'partition statistics file');
    const id = asLong(file['snapshot-id'], 'partition statistics snapshot ID');
    const size = asLong(
      file['file-size-in-bytes'],
      'partition statistics file size',
    );
    if (
      statsSnapshots.has(id) ||
      size < 0n ||
      !string(file['statistics-path'], 'partition statistics path')
    ) {
      invalidMetadata(`Invalid partition statistics file for snapshot ${id}`);
    }
    statsSnapshots.add(id);
    file['snapshot-id'] = id;
    file['file-size-in-bytes'] = size;
  }
  if (Array.isArray(table.statistics)) {
    table.statistics = tableStatisticsEntries(table).map((item) => {
      try {
        return tableStatisticsFile(item);
      } catch (error) {
        if (!(error instanceof IcebergError)) {
          throw error;
        }
        return item;
      }
    });
  }
}
