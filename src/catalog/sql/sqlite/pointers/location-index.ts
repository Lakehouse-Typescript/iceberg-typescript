import type { DatabaseSync } from 'node:sqlite';
import type { CatalogObjectKey } from '../database.js';
import { tableLocationPrefixHashes } from '../../locations/location.js';
import type { StorageLocationPathCache } from '../../locations/location.js';
import {
  markSQLiteLocationIndexComplete,
} from '../catalog/location-tracking.js';

export function writeSQLiteLocationIndex(options: {
  db: DatabaseSync;
  key: CatalogObjectKey;
  tableLocation: string;
  metadataLocation: string;
  pathCache: StorageLocationPathCache;
  rebuildLocation: boolean;
  rebuildMetadata: boolean;
}): void {
  const {
    db, key, tableLocation, metadataLocation, pathCache,
    rebuildLocation, rebuildMetadata,
  } = options;
  if (rebuildLocation) {
    db.prepare(
      'DELETE FROM iceberg_catalog_table_location_prefixes WHERE ' +
        'catalog_name = ? AND table_namespace = ? AND table_name = ?',
    ).run(...key);
  }
  if (rebuildMetadata) {
    db.prepare(
      'DELETE FROM iceberg_catalog_table_metadata_prefixes WHERE ' +
        'catalog_name = ? AND table_namespace = ? AND table_name = ?',
    ).run(...key);
  }
  db.prepare(
    'INSERT INTO iceberg_catalog_table_locations (' +
      'catalog_name, table_namespace, table_name, metadata_location, ' +
      'table_location) VALUES (?, ?, ?, ?, ?) ' +
      'ON CONFLICT (catalog_name, table_namespace, table_name) DO UPDATE ' +
      'SET metadata_location = excluded.metadata_location, ' +
      'table_location = excluded.table_location',
  ).run(...key, metadataLocation, tableLocation);
  const prefixes = rebuildLocation
    ? tableLocationPrefixHashes(tableLocation, pathCache)
    : undefined;
  if (prefixes) {
    const insert = db.prepare(
      'INSERT INTO iceberg_catalog_table_location_prefixes (' +
        'catalog_name, table_namespace, table_name, prefix_hash, ' +
        'is_table_root) VALUES (?, ?, ?, ?, ?) ON CONFLICT DO NOTHING',
    );
    for (const prefix of prefixes) {
      insert.run(...key, prefix.hash, prefix.isRoot ? 1 : 0);
    }
  }
  const metadataPrefixes = rebuildMetadata
    ? tableLocationPrefixHashes(metadataLocation, pathCache)
    : undefined;
  if (metadataPrefixes) {
    const insert = db.prepare(
      'INSERT INTO iceberg_catalog_table_metadata_prefixes (' +
        'catalog_name, table_namespace, table_name, prefix_hash, ' +
        'is_metadata_root) VALUES (?, ?, ?, ?, ?) ON CONFLICT DO NOTHING',
    );
    for (const prefix of metadataPrefixes) {
      insert.run(...key, prefix.hash, prefix.isRoot ? 1 : 0);
    }
  }
  if ((!rebuildLocation || prefixes?.length) &&
    (!rebuildMetadata || metadataPrefixes?.length)) {
    markSQLiteLocationIndexComplete(db, key);
  }
}
