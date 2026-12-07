import { catalogError } from '../../errors.js';
import type { StorageLocationPathCache } from
  '../../../io/locations/storage-location.js';
import { locationsOverlap } from './location.js';

export function assertNoReservedPathOverlap(
  referencedLocations: ReadonlySet<string>,
  reservedLocations: readonly string[] | undefined,
  pathCache: StorageLocationPathCache,
): void {
  for (const referencedLocation of referencedLocations) {
    if (
      reservedLocations?.some((reservedLocation) =>
        locationsOverlap(referencedLocation, reservedLocation, pathCache)
      )
    ) {
      throw catalogError(
        'INVALID_METADATA',
        'Table metadata references a path overlapping another table',
      );
    }
  }
}
