import {
  catalogLocalCommitUnknownError,
  catalogCommitConflictError,
  catalogError,
} from '../../../errors.js';
import {
  LocalCommitUnknownError,
} from '../../../../table/local/metadata.js';
import { readTableMetadata } from '../../../../table/local/metadata-cache.js';
import {
  checkCommitStatus,
} from '../../../../commit/status.js';
import type { CommitStatusPolicy } from '../../../../commit/status.js';
import { parseMetadata, string } from '../../../../metadata/index.js';
import type { TableMetadata } from '../../../../metadata/index.js';
import {
  readMetastorePointer,
  metastoreMetadataVersion,
} from '../../catalog/metadata.js';

import {
  metadataCleanupCandidates,
  metadataReferences,
} from '../../maintenance/retention.js';
import type {
  MetadataCleanupOptions,
  MetadataCleanupResult,
  MetadataHistoryChange,
} from '../../maintenance/retention.js';
import type { FileIO } from '../../../../io/files/file-io.js';

import type {
  LocalTableVersion,
} from '../../../../table/local-table.js';

import type {
  CatalogOperationOptions,
  TableIdentifier,
} from '../../../types.js';
import { awaitWithSignal } from '../../../../runtime/abort.js';

import {
  tableKey,
  objectRelation,
  assertPostgresCleanupClaims,
  postgresCleanupQueue,
  queuePostgresMetadataCleanup,
} from '../database.js';
import type {
  TableKey, CatalogObjectKind, PostgreSQLQueries,
} from '../database.js';
import { PostgreSQLCatalogLocationIndex } from '../locations/index.js';

export class PostgreSQLCatalogPointers extends PostgreSQLCatalogLocationIndex {
  protected managesMetadataCleanup = false;
  protected automaticallyDrainsMetadataCleanup = false;

  async runMetadataCleanup(
    options: MetadataCleanupOptions = {},
  ): Promise<MetadataCleanupResult> {
    if (!this.managesMetadataCleanup) {
      throw catalogError(
        'INVALID_OPERATION', 'Managed remote metadata cleanup is disabled',
      );
    }
    const { drainMetadataCleanup } =
      await import('../../maintenance/cleanup.js');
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
      throw catalogError(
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

  async tableExists(
    id: TableIdentifier,
    { signal }: CatalogOperationOptions = {},
  ): Promise<boolean> {
    signal?.throwIfAborted();
    return (await awaitWithSignal(
      this.pointer(this.key(id), 'table'),
      signal,
    )) !== undefined;
  }

  async viewExists(
    id: TableIdentifier,
    { signal }: CatalogOperationOptions = {},
  ): Promise<boolean> {
    signal?.throwIfAborted();
    await this.requireViewSupport();
    return (await awaitWithSignal(
      this.pointer(this.key(id), 'view'),
      signal,
    )) !== undefined;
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
    allowStableTableLocation = false,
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
        throw catalogLocalCommitUnknownError(location, error);
      }
      throw error;
    }
    if (changed === 0) {
      throw catalogCommitConflictError(
        kind === 'view' ? 'View metadata changed during the commit' : undefined,
      );
    }
    if (changed !== 1) {
      throw catalogLocalCommitUnknownError(
        location,
        catalogError(
          'INTERNAL_ERROR',
          'Unexpected PostgreSQL update row count',
        ),
      );
    }
    if (kind === 'table' && tableLocation !== undefined) {
      await this.writeTableLocation(
        client,
        key,
        location,
        tableLocation,
        false,
        false,
        false,
        [],
        undefined,
        allowStableTableLocation,
      );
    }
  }


}
