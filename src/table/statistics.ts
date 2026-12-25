import { commitRetryPolicy, retryCommitConflicts } from '../commit/retry.js';
import { LocalImports } from './local/imports.js';
import { metadataState } from './iceberg-table.js';
import { writeMetadataArtifact } from '../io/local/file-io.js';
import { asLong, selectSnapshot } from '../metadata/index.js';
import {
  statisticsSnapshotId, tableStatisticsEntries,
} from '../metadata/metrics/statistics.js';
import type {
  LongLike,
  PartitionStatisticsFile,
  TableMetadata,
} from '../metadata/index.js';
import type {
  PartitionStatisticsFileInput,
} from '../partition-statistics/registration.js';
import type {
  WritePartitionStatisticsOptions,
} from '../partition-statistics/index.js';
import type {
  StagedStatistics,
  StatisticsBlobInput,
  StatisticsCommitOptions,
  WriteDistinctValueStatisticsOptions,
  WriteTableStatisticsOptions,
} from '../metrics/table-statistics.js';
import type { WritableFileIO } from '../io/files/file-io.js';
import { WriteControl } from '../write/control.js';
import type { LocalTable } from './local-table.js';
import type { LocalTableInternal } from './local-table-internal.js';
import { LocalTableStorage } from './storage.js';
import { cleanupFailedCommit } from './setup.js';

export abstract class LocalTableStatistics extends LocalTableStorage {
  async writePartitionStatistics(
    options: WritePartitionStatisticsOptions = {},
  ): Promise<LocalTable> {
    const self = this.localTableHandle();
    const settings = { ...options };
    const { preparePartitionStatistics } =
      await import('../partition-statistics/index.js');
    const { setPartitionStatisticsDescriptor } =
      await import('../partition-statistics/registration.js');
    return self.registerLocalStatistics(
      settings,
      async (io, base, root) => {
        const statistics = await preparePartitionStatistics(
          io,
          base,
          root,
          settings,
        );
        if (!statistics) {
          return;
        }
        const { file, bytes } = statistics;
        return {
          file,
          persist: () =>
            writeMetadataArtifact(io, file['statistics-path'], bytes),
        };
      },
      setPartitionStatisticsDescriptor,
    );
  }

  /** Associates an existing statistics file with its retained snapshot. */
  async registerPartitionStatistics(
    file: PartitionStatisticsFileInput,
    options: StatisticsCommitOptions = {},
  ): Promise<LocalTable> {
    const self = this.localTableHandle();
    const { partitionStatisticsDescriptor, setPartitionStatisticsDescriptor } =
      await import('../partition-statistics/registration.js');
    return self.registerLocalStatistics(
      options,
      async (_io, table) => ({
        file: partitionStatisticsDescriptor(table, file),
      }),
      setPartitionStatisticsDescriptor,
      false,
    );
  }

  async removePartitionStatistics(snapshotId: LongLike): Promise<LocalTable> {
    const self = this.localTableHandle();
    const id = asLong(snapshotId, 'partition statistics snapshot ID');
    return self.updateMetadata((base) => {
      const files = base['partition-statistics'];
      if (!files?.some((file) => file['snapshot-id'] === id)) {
        return;
      }
      return {
        ...base,
        'partition-statistics': files.filter(
          (file) => file['snapshot-id'] !== id,
        ),
      };
    });
  }

  async writeTableStatistics(
    blobs: readonly StatisticsBlobInput[],
    options: WriteTableStatisticsOptions = {},
  ): Promise<LocalTable> {
    const self = this.localTableHandle();
    const settings = { ...options };
    const { stageTableStatistics } =
      await import('../metrics/table-statistics.js');
    return self.registerLocalStatistics(
      settings,
      (io, base, root) => stageTableStatistics(io, base, root, blobs, settings),
      (metadata, file) => {
        metadata.statistics = [
          ...tableStatisticsEntries(metadata).filter(
            (candidate) =>
              statisticsSnapshotId(candidate) !== file['snapshot-id'],
          ),
          file,
        ];
      },
    );
  }

  async removeStatistics(snapshotId: LongLike): Promise<LocalTable> {
    const self = this.localTableHandle();
    const id = asLong(snapshotId, 'statistics snapshot ID');
    return self.updateMetadata((base) => {
      const files = tableStatisticsEntries(base);
      const retained = files.filter(
        (file) => statisticsSnapshotId(file) !== id,
      );
      if (retained.length === files.length) {
        return;
      }
      return {
        ...base,
        statistics: retained,
      };
    });
  }

  async registerLocalStatistics<T extends PartitionStatisticsFile>(
    this: LocalTableInternal,
    options: StatisticsCommitOptions,
    stage: (
      io: WritableFileIO,
      table: TableMetadata,
      root: string,
    ) => Promise<
      (StagedStatistics<T> & { persist?: () => Promise<void> }) | undefined
    >,
    apply: (metadata: TableMetadata, file: T) => void,
    ownsFile = true,
  ): Promise<LocalTableInternal> {
    const base = this[metadataState];
    const control = new WriteControl(options);
    control.signal?.throwIfAborted();
    const waitForRetry = commitRetryPolicy(base, options);
    const staged = await stage(
      control.fileIO(this.io),
      base,
      this.metadataArtifactLocation(base),
    );
    if (!staged) {
      return this;
    }
    const { file, persist } = staged;
    if (!ownsFile && !this.store) {
      control.imports = new LocalImports();
      await control.imports.capture(file['statistics-path']);
    }
    let written = !persist;
    let pending: Promise<void> | undefined;
    const persistOnce =
      persist &&
      (() =>
        (pending ??= persist().then(() => {
          written = true;
        })));
    const { statisticsKeysToAdd } =
      await import('../metrics/table-statistics.js');
    try {
      const start = this.localTableHandle();
      return await retryCommitConflicts(
        start,
        waitForRetry,
        async (table) => {
          control.signal?.throwIfAborted();
          const active = table[metadataState];
          selectSnapshot(active, { snapshotId: file['snapshot-id'] });
          const metadata = table.nextMetadata(active);
          const keys = statisticsKeysToAdd(active, staged);
          if (keys.length) {
            metadata['encryption-keys'] = [
              ...(active['encryption-keys'] ?? []),
              ...keys,
            ];
          }
          apply(metadata, file);
          return metadata;
        },
        (table, metadata) => table.save(metadata, persistOnce, control),
        control,
      );
    } catch (error) {
      if (ownsFile && written) {
        await cleanupFailedCommit(
          this.io,
          [file['statistics-path']],
          error,
          control,
        );
      }
      throw error;
    }
  }

  async writeDistinctValueStatistics(
    fieldIds: readonly number[],
    options: WriteDistinctValueStatisticsOptions = {},
  ): Promise<LocalTable> {
    const self = this.localTableHandle();
    const settings = { ...options };
    settings.signal?.throwIfAborted();
    const base = self[metadataState];
    const snapshot = selectSnapshot(base, settings);
    if (!snapshot) {
      return self;
    }
    delete settings.ref;
    delete settings.asOf;
    settings.snapshotId = snapshot['snapshot-id'];
    const { computeDistinctValueStatistics } =
      await import('../metrics/table-statistics.js');
    const blobs = await computeDistinctValueStatistics(
      new WriteControl(settings).fileIO(self.io),
      base,
      fieldIds,
      settings,
    );
    return self.writeTableStatistics(blobs, settings);
  }
}
