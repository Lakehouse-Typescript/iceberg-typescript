import { randomUUID } from 'node:crypto';
import { catalogError } from '../../../errors.js';
import type { TableIdentifier } from '../../../types.js';
import {
  assertLocationStrictlyWithinRoot,
  assertLocationWithinRoot,
  assertTableLocationEmpty,
  createStorageLocationPathCache,
  locationsOverlap,
  metastoreDirectory,
  metastoreLocation,
  metastoreObjectLocation,
} from '../../locations/location.js';
import {
  assertTableLocationDoesNotOverlapOtherNamespaces,
} from '../../locations/namespace-boundary.js';
import { SQLiteCatalogDeletedTabulars } from '../tables/deleted-tabulars.js';

export class SQLiteCatalogTableLocationValidation
  extends SQLiteCatalogDeletedTabulars
{
  protected async assertTableLocationAvailable(
    id: TableIdentifier,
    location: string,
    options: {
      namespaceLocation?: string;
      checkEmpty?: boolean;
      overlapCode?: 'CATALOG_ALREADY_EXISTS' | 'INVALID_ARGUMENT';
      signal?: AbortSignal | undefined;
    } = {},
  ): Promise<void> {
    const pathCache = createStorageLocationPathCache();
    assertLocationWithinRoot(
      this.warehouse, location, 'INVALID_ARGUMENT', pathCache,
    );
    const namespaceLocation = options.namespaceLocation ??
      await this.resolveNamespaceLocation(id);
    assertLocationStrictlyWithinRoot(
      namespaceLocation, location, 'INVALID_ARGUMENT', pathCache,
    );
    assertTableLocationDoesNotOverlapOtherNamespaces(
      location,
      id.namespace,
      await this.listNamespaceLocations(
        options.signal ? { signal: options.signal } : {},
      ),
      this.warehouse,
      this.storage !== undefined,
      'INVALID_ARGUMENT',
      pathCache,
    );
    await this.listTableLocationsWithPathCache(
      {
        signal: options.signal,
        overlappingLocation: location,
      },
      pathCache,
    );
    const key = this.objectKey(id);
    await this.assertNoOverlappingReservedLocations(
      key,
      [location],
      pathCache,
      true,
      options.overlapCode ?? 'CATALOG_ALREADY_EXISTS',
    );
    const ownReservations = this.db.prepare(
      'SELECT table_location FROM ' +
        'iceberg_catalog_table_location_reservations WHERE ' +
        'catalog_name = ? AND table_namespace = ? AND table_name = ? ' +
        'AND expires_at_ms > ?',
    ).all(...this.objectKey(id), Date.now());
    for (const row of ownReservations) {
      if (
        typeof row.table_location !== 'string' ||
        locationsOverlap(location, row.table_location, pathCache)
      ) {
        throw catalogError(
          'CATALOG_ALREADY_EXISTS',
          'Table locations must not overlap',
        );
      }
    }
    if (options.checkEmpty) {
      await assertTableLocationEmpty(this.io, location, options.signal);
    }
  }

  protected async resolveNamespaceLocation(
    id: TableIdentifier,
  ): Promise<string> {
    const properties = this.namespacePropertiesForTable(id.namespace);
    const location = properties.location ?? metastoreLocation(
      this.warehouse, ...id.namespace,
    );
    const resolved = metastoreDirectory(location, this.storage !== undefined);
    assertLocationWithinRoot(this.warehouse, resolved);
    return resolved;
  }

  protected async resolveCreateTableLocation(
    id: TableIdentifier,
    custom?: string | URL,
    stageCreate = false,
  ): Promise<{ namespaceLocation: string; root: string }> {
    const namespaceLocation = await this.resolveNamespaceLocation(id);
    if (stageCreate && custom !== undefined) {
      throw catalogError(
        'INVALID_ARGUMENT',
        'Staged table creation uses the catalog-managed table location',
      );
    }
    let root: string;
    if (stageCreate) {
      root = metastoreLocation(
        namespaceLocation, `__stage_${randomUUID()}`,
      );
    } else if (custom === undefined) {
      root = metastoreLocation(namespaceLocation, id.name);
    } else {
      root = metastoreObjectLocation(
        this.warehouse, id, this.storage !== undefined, custom,
      );
    }
    return { namespaceLocation, root };
  }
}
