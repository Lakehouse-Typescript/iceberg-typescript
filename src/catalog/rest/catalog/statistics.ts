import { assertNoReadRestrictions } from './restriction-shape.js';
import type { StatisticsUpdate } from '../commit-types.js';
import { writableRestStorage } from './publication.js';
import { mainBranch } from '../../../metadata/values.js';
import { IcebergError } from '../../../errors.js';
import type { TableIdentifier } from '../../types.js';
import {
  commitRetryPolicy,
  metadataCommitRetryPolicy,
  retryCommit,
} from '../../../commit/retry.js';
import { commitStatusPolicy } from '../../../commit/status.js';
import { asLong, selectSnapshot } from '../../../metadata/index.js';
import {
  isStatisticsPath, statisticsSnapshotId, tableStatisticsEntries,
} from '../../../metadata/statistics.js';
import type {
  LongLike,
  PartitionStatisticsFile,
  SnapshotSelection,
  TableMetadata,
} from '../../../metadata/index.js';
import type {
  PartitionStatisticsScanOptions,
  WritePartitionStatisticsOptions,
} from '../../../partition-statistics/index.js';
import type {
  PartitionStatisticsFileInput,
} from '../../../partition-statistics/registration.js';
import {
  confirmRestCommit,
  isRestCommitConflict,
  RestCommitUnknownError,
} from '../errors.js';
import { assertClientPlanning } from '../scan/planning-mode.js';
import type {
  CommitRequirement,
  RestLoadOptions,
  RestTableResponse,
  TableUpdate,
} from '../types.js';
import type { WritableFileIO } from '../../../io/file-io.js';
import {
  cancellableReadIterator,
  cleanupFiles,
} from '../../../io/file-io.js';
import type {
  StagedStatistics,
  StatisticsBlobInput,
  StatisticsCommitOptions,
  WriteDistinctValueStatisticsOptions,
  WriteTableStatisticsOptions,
} from '../../../metrics/table-statistics.js';
import { WriteControl } from '../../../write/control.js';
import { CatalogMaintenance } from './maintenance.js';

function statisticsEntries(
  metadata: TableMetadata,
  field: 'statistics' | 'partition-statistics',
): readonly unknown[] {
  return field === 'statistics'
    ? tableStatisticsEntries(metadata)
    : metadata[field] ?? [];
}

function statisticsConfirmation<T extends PartitionStatisticsFile>(
  uuid: string,
  field: 'statistics' | 'partition-statistics',
  { file, keys = [], wrappingKey }: StagedStatistics<T>,
) {
  const encryptionKeys =
    wrappingKey &&
    !keys.some((key) => key['key-id'] === wrappingKey['key-id'])
      ? [...keys, wrappingKey]
      : keys;
  const referencesStagedFiles = (result: RestTableResponse): boolean =>
    result.metadata['table-uuid'] === uuid &&
    statisticsEntries(result.metadata, field).some(
      (candidate) => isStatisticsPath(candidate) &&
        candidate['statistics-path'] === file['statistics-path'],
    );
  const matches = (result: RestTableResponse): boolean =>
    result.metadata['table-uuid'] === uuid &&
    !!result.metadata.snapshots?.some(
      (snapshot) => snapshot['snapshot-id'] === file['snapshot-id'],
    ) &&
    statisticsEntries(result.metadata, field).some(
      (candidate) =>
        isStatisticsPath(candidate) &&
        statisticsSnapshotId(candidate) === file['snapshot-id'] &&
        candidate['statistics-path'] === file['statistics-path'] &&
        candidate['file-size-in-bytes'] === file['file-size-in-bytes'] &&
        (!('key-metadata' in file) ||
          ('key-metadata' in candidate &&
            candidate['key-metadata'] === file['key-metadata'])),
    ) &&
    encryptionKeys.every((key) =>
      result.metadata['encryption-keys']?.some(
        (candidate) =>
          candidate['key-id'] === key['key-id'] &&
          candidate['encrypted-key-metadata'] ===
            key['encrypted-key-metadata'],
      ),
    );
  return { matches, referencesStagedFiles };
}

function statisticsReference(
  metadata: TableMetadata,
  target: PartitionStatisticsFile['snapshot-id'],
  attempt: number,
  selectedRef: string | undefined,
  pinSnapshot: boolean,
): string | undefined {
  if (!pinSnapshot) {
    return attempt === 0 ? selectedRef : undefined;
  }
  // Older retained snapshots may have no ref.
  return metadata['current-snapshot-id'] === target
    ? mainBranch
    : Object.entries(metadata.refs ?? {}).find(
        ([, value]) => value['snapshot-id'] === target,
      )?.[0];
}

export abstract class CatalogStatistics extends CatalogMaintenance {
  scanPartitionStatistics(
    id: TableIdentifier,
    options: PartitionStatisticsScanOptions & RestLoadOptions = {},
  ): AsyncGenerator<Record<string, unknown>, void, unknown> {
    const catalog = this;
    return cancellableReadIterator(options.signal, async function* (signal) {
      const scoped = { ...options, signal };
      const table = await catalog.openTable(id, scoped);
      yield* table.scanPartitionStatistics(scoped);
    });
  }

  async writePartitionStatistics(
    id: TableIdentifier,
    options: WritePartitionStatisticsOptions = {},
  ): Promise<RestTableResponse> {
    options = { ...options };
    const { stagePartitionStatistics } =
      await import('../../../partition-statistics/index.js');
    return this.registerStatistics(
      id,
      options,
      'partition-statistics',
      async (io, table, root) => {
        const file = await stagePartitionStatistics(io, table, root, options);
        return file && { file };
      },
      (file) => ({
        action: 'set-partition-statistics',
        'partition-statistics': file,
      }),
      true,
    );
  }

  /** Associates an existing statistics file with its retained snapshot. */
  async registerPartitionStatistics(
    id: TableIdentifier,
    input: PartitionStatisticsFileInput,
    options: StatisticsCommitOptions = {},
  ): Promise<RestTableResponse> {
    const settings = { ...options };
    const descriptor = { ...input };
    const table = await this.loadTableMetadata(id, {
      signal: settings.signal,
      snapshots: 'all',
    });
    const { partitionStatisticsDescriptor } =
      await import('../../../partition-statistics/registration.js');
    const file = partitionStatisticsDescriptor(table.metadata, descriptor);
    return this.publishStatistics(
      id,
      table,
      { ...settings, snapshotId: file['snapshot-id'] },
      'partition-statistics',
      { file },
      (descriptor) => ({
        action: 'set-partition-statistics',
        'partition-statistics': descriptor,
      }),
      true,
    );
  }

  async removePartitionStatistics(
    id: TableIdentifier,
    snapshotId: LongLike,
  ): Promise<RestTableResponse> {
    return this.removeRegisteredStatistics(
      id,
      snapshotId,
      'partition-statistics',
    );
  }

  async writeTableStatistics(
    id: TableIdentifier,
    blobs: readonly StatisticsBlobInput[],
    options: WriteTableStatisticsOptions = {},
  ): Promise<RestTableResponse> {
    options = { ...options };
    const { stageTableStatistics } =
      await import('../../../metrics/table-statistics.js');
    return this.registerStatistics(
      id,
      options,
      'statistics',
      (io, table, root) =>
        stageTableStatistics(io, table, root, blobs, options),
      (file) => ({ action: 'set-statistics', statistics: file }),
    );
  }

  async removeStatistics(
    id: TableIdentifier,
    snapshotId: LongLike,
  ): Promise<RestTableResponse> {
    return this.removeRegisteredStatistics(id, snapshotId, 'statistics');
  }

  private async removeRegisteredStatistics(
    id: TableIdentifier,
    snapshotId: LongLike,
    field: 'statistics' | 'partition-statistics',
  ): Promise<RestTableResponse> {
    const target = asLong(snapshotId, 'statistics snapshot ID');
    const base = await this.loadTableMetadata(id, { snapshots: 'all' });
    const hasStatistics = (metadata: TableMetadata) =>
      statisticsEntries(metadata, field).some(
        (file) => statisticsSnapshotId(file) === target,
      );
    const uuid = base.metadata['table-uuid'];
    return this.retrySnapshotPublication(
      id,
      base,
      metadataCommitRetryPolicy(base.metadata),
      async ({ metadata }) => {
        if (metadata['table-uuid'] !== uuid) {
          throw new IcebergError(
            'COMMIT_BASE_REPLACED',
            'Table UUID changed during statistics removal',
          );
        }
        return hasStatistics(metadata);
      },
      (current, registered) => {
        if (!registered) {
          return Promise.resolve(current);
        }
        if (!uuid) {
          throw new IcebergError(
            'INVALID_METADATA',
            'REST statistics removal requires a table UUID',
          );
        }
        return confirmRestCommit(
          () =>
            this.commitTable(
              {
                identifier: id,
                requirements: [{ type: 'assert-table-uuid', uuid }],
                updates: [
                  {
                    action:
                      field === 'statistics'
                        ? 'remove-statistics'
                        : 'remove-partition-statistics',
                    'snapshot-id': target,
                  },
                ],
              },
              { authConfig: current.config },
            ),
          {
            policy: commitStatusPolicy(current.metadata),
            refresh: (signal) =>
              this.loadTableMetadata(id, { signal, snapshots: 'all' }),
            matches: ({ metadata }) =>
              metadata['table-uuid'] === uuid && !hasStatistics(metadata),
            message: 'REST catalog response retained the removed statistics',
          },
        );
      },
    );
  }

  async writeDistinctValueStatistics(
    id: TableIdentifier,
    fieldIds: readonly number[],
    options: WriteDistinctValueStatisticsOptions = {},
  ): Promise<RestTableResponse> {
    options = { ...options };
    const { computeDistinctValueStatistics, stageTableStatistics } =
      await import('../../../metrics/table-statistics.js');
    return this.registerStatistics(
      id,
      options,
      'statistics',
      async (io, table, root) => {
        const snapshot = selectSnapshot(table, options);
        if (!snapshot) {
          return;
        }
        const selected = { ...options, snapshotId: snapshot['snapshot-id'] };
        delete selected.ref;
        delete selected.asOf;
        const blobs = await computeDistinctValueStatistics(
          io,
          table,
          fieldIds,
          selected,
        );
        return stageTableStatistics(io, table, root, blobs, selected);
      },
      (file) => ({ action: 'set-statistics', statistics: file }),
      true,
    );
  }

  private async registerStatistics<T extends PartitionStatisticsFile>(
    id: TableIdentifier,
    options: SnapshotSelection & StatisticsCommitOptions,
    field: 'statistics' | 'partition-statistics',
    stage: (
      io: WritableFileIO,
      table: TableMetadata,
      root: string,
    ) => Promise<StagedStatistics<T> | undefined>,
    update: (file: T) => StatisticsUpdate,
    requiresPlanning = false,
  ): Promise<RestTableResponse> {
    const control = new WriteControl(options);
    const table = await this.loadTableMetadata(id, {
      signal: options.signal,
      snapshots: 'all',
    });
    assertNoReadRestrictions(table);
    if (requiresPlanning) {
      assertClientPlanning(table);
    }
    if (!table.metadataLocation) {
      throw new IcebergError(
        'INVALID_RESPONSE',
        'Missing committed metadata location',
      );
    }
    const { metadata } = table;
    const uuid = metadata['table-uuid'];
    if (!uuid) {
      throw new IcebergError(
        'INVALID_METADATA',
        'REST statistics require a table UUID',
      );
    }
    // Validate retry settings before staging output that would need cleanup.
    commitRetryPolicy(metadata, options);
    const io = writableRestStorage(
      await this.tables.fileIO(this.table(id), table),
      'REST statistics require writable file I/O',
    );
    const { metadataArtifactRoot } =
      await import('../transaction/stage-snapshot.js');
    const root = metadataArtifactRoot(metadata);
    const staged = await stage(control.fileIO(io), metadata, root);
    if (!staged) {
      return table;
    }
    try {
      return await this.publishStatistics(
        id,
        table,
        options,
        field,
        staged,
        update,
      );
    } catch (error) {
      if (!(error instanceof RestCommitUnknownError)) {
        await cleanupFiles(io, [staged.file['statistics-path']]);
      }
      throw error;
    }
  }

  private async publishStatistics<T extends PartitionStatisticsFile>(
    id: TableIdentifier,
    table: RestTableResponse,
    options: SnapshotSelection & StatisticsCommitOptions,
    field: 'statistics' | 'partition-statistics',
    staged: StagedStatistics<T>,
    update: (file: T) => StatisticsUpdate,
    pinSnapshot = false,
  ): Promise<RestTableResponse> {
    const { metadata } = table;
    const uuid = metadata['table-uuid'];
    if (!uuid) {
      throw new IcebergError(
        'INVALID_METADATA',
        'REST statistics require a table UUID',
      );
    }
    const waitForRetry = commitRetryPolicy(metadata, options);
    const policy = commitStatusPolicy(metadata);
    const { file } = staged;
    const target = file['snapshot-id'];
    const selectedRef =
      options.ref ??
      (options.snapshotId === undefined && options.asOf === undefined
        ? mainBranch
        : undefined);
    const { matches, referencesStagedFiles } = statisticsConfirmation(
      uuid, field, staged,
    );
    const { statisticsKeysToAdd } =
      await import('../../../metrics/table-statistics.js');
    return retryCommit(
      table,
      waitForRetry,
      async (current, attempt) => {
        options.signal?.throwIfAborted();
        if (current.metadata['table-uuid'] !== uuid) {
          throw new IcebergError(
            'COMMIT_BASE_REPLACED',
            'Table UUID changed during statistics registration',
          );
        }
        assertNoReadRestrictions(current);
        selectSnapshot(current.metadata, { snapshotId: target });
        const requirements: CommitRequirement[] = [
          { type: 'assert-table-uuid', uuid },
        ];
        const ref = statisticsReference(
          current.metadata, target, attempt, selectedRef, pinSnapshot,
        );
        if (ref !== undefined) {
          requirements.push({
            type: 'assert-ref-snapshot-id',
            ref,
            'snapshot-id': target,
          });
        }
        const updates = statisticsKeysToAdd(
          current.metadata,
          staged,
        ).map<TableUpdate>((key) => ({
          action: 'add-encryption-key',
          'encryption-key': key,
        }));
        updates.push(update(file));
        const expectedMetadataLocation =
          pinSnapshot && this.metadataLocationGuard
            ? current.metadataLocation
            : undefined;
        if (
          pinSnapshot &&
          this.metadataLocationGuard &&
          !expectedMetadataLocation
        ) {
          throw new IcebergError(
            'INVALID_RESPONSE',
            'Missing committed metadata location',
          );
        }
        return {
          requirements,
          updates,
          ...(expectedMetadataLocation !== undefined && {
            expectedMetadataLocation,
          }),
        };
      },
      (current, change) =>
        confirmRestCommit(
          () =>
            this.commitTable(
              { identifier: id, ...change },
              { authConfig: current.config },
            ),
          {
            policy,
            refresh: (signal) =>
              this.loadTableMetadata(id, { signal, snapshots: 'all' }),
            matches,
            referencesStagedFiles,
            message: 'REST catalog response omitted the registered statistics',
          },
        ),
      {
        canRetry: isRestCommitConflict,
        refresh: () =>
          this.loadTableMetadata(id, {
            signal: options.signal, snapshots: 'all',
          }),
      },
    );
  }
}
