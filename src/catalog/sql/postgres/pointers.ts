import { IcebergError } from '../../../errors.js';
import {
  CommitConflictError,
  LocalCommitUnknownError,
} from '../../../table/local/metadata.js';
import { readTableMetadata } from '../../../table/local/metadata-cache.js';
import {
  checkCommitStatus,
} from '../../../commit/status.js';
import type { CommitStatusPolicy } from '../../../commit/status.js';
import { parseMetadata, string } from '../../../metadata/index.js';
import type { TableMetadata } from '../../../metadata/index.js';
import {
  readMetastorePointer,
  metastoreMetadataVersion,
} from '../metadata.js';

import {
  metadataCleanupCandidates,
  metadataReferences,
} from '../retention.js';
import type {
  MetadataCleanupOptions,
  MetadataCleanupResult,
  MetadataHistoryChange,
} from '../retention.js';
import type { FileIO } from '../../../io/file-io.js';

import { tableLocationPrefixHashes } from '../location.js';
import type {
  LocalTableVersion,
} from '../../../table/local-table.js';

import type {
  TableIdentifier,
} from '../../types.js';

import {
  tableKey,
  objectRelation,
  assertPostgresCleanupClaims,
  postgresCleanupQueue,
  queuePostgresMetadataCleanup,
} from './common.js';
import type {
  TableKey, CatalogObjectKind, PostgreSQLQueries,
} from './common.js';
import { PostgreSQLCatalogNamespaces } from './namespaces.js';

export class PostgreSQLCatalogPointers extends PostgreSQLCatalogNamespaces {
  protected managesMetadataCleanup = false;

  async runMetadataCleanup(
    options: MetadataCleanupOptions = {},
  ): Promise<MetadataCleanupResult> {
    if (!this.managesMetadataCleanup) {
      throw new IcebergError(
        'INVALID_OPERATION', 'Managed remote metadata cleanup is disabled',
      );
    }
    const { drainMetadataCleanup } = await import('../cleanup.js');
    return drainMetadataCleanup(
      postgresCleanupQueue(this.pool, this.name), this.io, options,
    );
  }

  protected async assertCleanupReferences(
    client: PostgreSQLQueries,
    locations: string[],
    state?: TableMetadata,
  ): Promise<void> {
    await assertPostgresCleanupClaims(
      client, metadataReferences(locations, state),
    );
  }

  protected async enqueueMetadataCleanup(
    client: PostgreSQLQueries,
    changes: readonly MetadataHistoryChange[],
  ): Promise<void> {
    await queuePostgresMetadataCleanup(
      client, metadataCleanupCandidates(this.name, changes),
    );
  }

  protected async pointer(
    key: TableKey,
    kind: CatalogObjectKind,
  ): Promise<string | undefined> {
    if (kind === 'function' && !(await this.hasFunctionRelation(this.pool))) {
      return;
    }
    const { rows } = await this.pool.query(
      `SELECT metadata_location FROM ${objectRelation(kind)} WHERE ` +
        tableKey +
        this.objectFilter(kind),
      key,
    );
    const [row] = rows;
    if (!row) {
      return;
    }
    const location = string(row.metadata_location, 'metadata location');
    if (!location) {
      throw new IcebergError(
        'INVALID_METADATA',
        'Empty PostgreSQL catalog metadata pointer',
      );
    }
    return location;
  }

  protected async publishedMetadata(
    key: TableKey,
    kind: CatalogObjectKind,
    location: string,
  ): Promise<true | undefined> {
    const { rows } = await this.pool.query(
      `SELECT metadata_location, previous_metadata_location FROM ${
        objectRelation(kind)} WHERE ` +
        tableKey +
        this.objectFilter(kind),
      key,
    );
    const [row] = rows;
    if (!row) {
      return;
    }
    if (
      row.metadata_location === location ||
      row.previous_metadata_location === location
    ) {
      return true;
    }
    if (kind === 'table') {
      const current = parseMetadata(
        await this.io.read(string(row.metadata_location, 'metadata location')),
      );
      if (
        current['metadata-log']?.some(
          (entry) => entry['metadata-file'] === location,
        )
      ) {
        return true;
      }
    }
  }

  protected async confirmPublication(
    key: TableKey,
    kind: CatalogObjectKind,
    location: string,
    policy: CommitStatusPolicy,
    publish: () => Promise<void>,
  ): Promise<void> {
    try {
      await publish();
    } catch (error) {
      if (!(error instanceof LocalCommitUnknownError)) {
        throw error;
      }
      const status = await checkCommitStatus(policy, () =>
        this.publishedMetadata(key, kind, location),
      );
      if (!('value' in status)) {
        throw error;
      }
    }
  }

  async tableExists(id: TableIdentifier): Promise<boolean> {
    return (await this.pointer(this.key(id), 'table')) !== undefined;
  }

  async viewExists(id: TableIdentifier): Promise<boolean> {
    await this.requireViewSupport();
    return (await this.pointer(this.key(id), 'view')) !== undefined;
  }

  protected async readMetadata<T>(
    key: TableKey,
    kind: CatalogObjectKind,
    read: (io: FileIO, location: string) => Promise<T>,
  ): Promise<{ metadata: T; metadataLocation: string }> {
    return readMetastorePointer(
      await this.pointer(key, kind),
      () => this.pointer(key, kind),
      (location) => read(this.io, location),
      'No such PostgreSQL ' + kind + ' ' + key.slice(1).join('.'),
    );
  }

  protected async loadVersion(key: TableKey): Promise<LocalTableVersion> {
    const { metadata: state, metadataLocation: location } =
      await this.readMetadata(key, 'table', readTableMetadata);
    return { state, location, version: metastoreMetadataVersion(location) };
  }

  protected async swapPointer(
    key: TableKey,
    kind: CatalogObjectKind,
    expected: string,
    location: string,
    client: PostgreSQLQueries = this.pool,
    tableLocation?: string,
  ): Promise<void> {
    let changed: number | null;
    try {
      ({ rowCount: changed } = await client.query(
        'UPDATE ' +
          `${objectRelation(kind)}` +
          ' SET metadata_location = $5, previous_metadata_location = $4 ' +
          'WHERE ' +
          tableKey +
          ' AND metadata_location = $4' +
          this.objectFilter(kind),
        [...key, expected, location],
      ));
    } catch (error) {
      if (client === this.pool) {
        throw new LocalCommitUnknownError(location, error);
      }
      throw error;
    }
    if (changed === 0) {
      throw new CommitConflictError(
        kind === 'view' ? 'View metadata changed during the commit' : undefined,
      );
    }
    if (changed !== 1) {
      throw new LocalCommitUnknownError(
        location,
        new IcebergError(
          'INTERNAL_ERROR',
          'Unexpected PostgreSQL update row count',
        ),
      );
    }
    if (kind === 'table' && tableLocation !== undefined) {
      await this.writeTableLocation(client, key, location, tableLocation);
    }
  }

  protected async writeTableLocation(
    client: PostgreSQLQueries,
    key: TableKey,
    metadataLocation: string,
    tableLocation: string,
  ): Promise<void> {
    const { rows: current } = await client.query(
      'SELECT table_location FROM iceberg_catalog_table_locations WHERE ' +
        tableKey + ' FOR UPDATE',
      key,
    );
    const locationChanged = current[0]?.table_location !== tableLocation;
    if (locationChanged) {
      await client.query(
        'DELETE FROM iceberg_catalog_table_location_prefixes WHERE ' +
          tableKey,
        key,
      );
    }
    await client.query(
      'INSERT INTO iceberg_catalog_table_locations (' +
        'catalog_name, table_namespace, table_name, metadata_location, ' +
        'table_location) VALUES ($1, $2, $3, $4, $5) ' +
        'ON CONFLICT (catalog_name, table_namespace, table_name) DO UPDATE ' +
        'SET metadata_location = EXCLUDED.metadata_location, ' +
        'table_location = EXCLUDED.table_location',
      [...key, metadataLocation, tableLocation],
    );
    const prefixes = locationChanged
      ? tableLocationPrefixHashes(tableLocation)
      : undefined;
    if (prefixes) {
      for (const prefix of prefixes) {
        await client.query(
          'INSERT INTO iceberg_catalog_table_location_prefixes (' +
            'catalog_name, table_namespace, table_name, prefix_hash, ' +
            'is_table_root) VALUES ($1, $2, $3, $4, $5) ON CONFLICT ' +
            'DO NOTHING',
          [...key, prefix.hash, prefix.isRoot],
        );
      }
    }
    await client.query(
      'DELETE FROM iceberg_catalog_table_location_dirty WHERE ' + tableKey,
      key,
    );
  }

  protected async deleteTableLocation(
    client: PostgreSQLQueries,
    key: TableKey,
  ): Promise<void> {
    await client.query(
      'DELETE FROM iceberg_catalog_table_location_prefixes WHERE ' +
        tableKey,
      key,
    );
    await client.query(
      'DELETE FROM iceberg_catalog_table_locations WHERE ' +
        tableKey,
      key,
    );
    await client.query(
      'DELETE FROM iceberg_catalog_table_location_dirty WHERE ' + tableKey,
      key,
    );
  }


















}
