import { catalogCommitConflictError, catalogError } from '../../errors.js';
import { locationsOverlap } from './location.js';
import type { StorageLocationPathCache } from './location.js';

export function assertProbesDoNotOverlap(
  probes: readonly string[],
  reservedLocations: readonly string[],
  pathCache: StorageLocationPathCache,
  tableLocationProbe = true,
  tableLocationOverlapCode: 'CATALOG_ALREADY_EXISTS' | 'INVALID_ARGUMENT' =
    'INVALID_ARGUMENT',
): void {
  const tableLocation = tableLocationProbe ? probes[0] : undefined;
  const referencedLocations = tableLocationProbe ? probes.slice(1) : probes;
  if (
    tableLocation !== undefined &&
    reservedLocations.some((reserved) =>
      locationsOverlap(tableLocation, reserved, pathCache)
    )
  ) {
    throw catalogError(
      tableLocationOverlapCode, 'Table locations must not overlap',
    );
  }
  if (
    referencedLocations.some((referenced) =>
      reservedLocations.some((reserved) =>
        locationsOverlap(referenced, reserved, pathCache)
      )
    )
  ) {
    throw catalogError(
      'INVALID_METADATA',
      'Table metadata references a path overlapping another table',
    );
  }
}

export function assertReservationLocationsDoNotOverlap(
  location: string,
  rows: readonly Record<string, unknown>[],
  pathCache?: StorageLocationPathCache,
): void {
  for (const row of rows) {
    if (
      typeof row.table_location !== 'string' ||
      locationsOverlap(location, row.table_location, pathCache)
    ) {
      throw catalogCommitConflictError(
        'Table locations must not overlap', 'CATALOG_ALREADY_EXISTS',
      );
    }
  }
}

export interface UnregisteredTableReservation {
  key: readonly [string, string, string];
  location: string;
  metadataJson: string;
}

export function matchesTableReservation(
  row: Record<string, unknown>,
  reservation: UnregisteredTableReservation | undefined,
): boolean {
  return reservation !== undefined &&
    row.catalog_name === reservation.key[0] &&
    row.table_namespace === reservation.key[1] &&
    row.table_name === reservation.key[2] &&
    row.table_location === reservation.location;
}
