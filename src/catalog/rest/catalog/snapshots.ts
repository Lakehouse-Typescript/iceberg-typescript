import { assertNoReadRestrictions } from './restriction-shape.js';
import { mainBranch } from '../../../metadata/schema/values.js';
import { catalogError } from '../../errors.js';
import type { TableIdentifier } from '../../types.js';
import type { CherryPickOptions } from '../../../table/cherry-pick/index.js';
import { commitRetryPolicy } from '../../../commit/retry.js';
import { commitStatusPolicy } from '../../../commit/status.js';
import { LocalSnapshotCleanupError } from '../../../commit/errors.js';
import type {
  cleanExpiredMetadata,
  planSnapshotExpiration,
  removeExpiredSnapshots,
  SnapshotExpirationPlan,
} from '../../../maintenance/expiration/index.js';
import {
  assertSnapshotCleanupEnabled, planLocalSnapshotCleanup,
} from '../../../table/local/snapshot-cleanup.js';
import { snapshotCleanupLevel }
  from '../../../maintenance/expiration/cleanup-level.js';
import { isMissingFile } from '../../../io/files/file-error.js';
import { isWritableFileIO } from '../../../io/files/file-io.js';
import type { SnapshotFileCleanup }
  from '../../../maintenance/expiration/files.js';
import type { WritableFileIO } from '../../../io/files/file-io.js';
import { asLong } from '../../../metadata/index.js';
import {
  statisticsSnapshotId, tableStatisticsEntries,
} from '../../../metadata/metrics/statistics.js';
import type {
  LongLike,
  TableMetadata,
} from '../../../metadata/index.js';
import { confirmRestCommit } from '../errors.js';
import { assertClientPlanning } from '../scan/planning-mode.js';
import type {
  CommitRequirement,
  RestSnapshotExpirationOptions,
  RestTableResponse,
  TableCommit,
  TableUpdate,
} from '../types.js';
import { WriteControl } from '../../../write/control.js';
import { CatalogSnapshotRefs } from './snapshot-refs.js';
import { snapshotWriteAttempt, writableRestStorage } from './publication.js';

function referencesExpiredSnapshotStatistics(
  metadata: TableMetadata,
  expired: ReadonlySet<bigint>,
): boolean {
  const referencesExpired = (file: unknown) => {
    const id = statisticsSnapshotId(file);
    return id !== undefined && expired.has(id);
  };
  return tableStatisticsEntries(metadata).some(referencesExpired) ||
    metadata['partition-statistics']?.some(referencesExpired) === true;
}

interface PreparedSnapshotExpiration extends SnapshotExpirationPlan {
  schemaIds: number[];
  specIds: number[];
  expiredFiles: string[];
  cleanup: { io: WritableFileIO; request: SnapshotFileCleanup } | undefined;
}

function snapshotExpirationUpdates(
  plan: PreparedSnapshotExpiration,
): TableUpdate[] {
  const updates = plan.refNames.map<TableUpdate>((name) => ({
    action: 'remove-snapshot-ref',
    'ref-name': name,
  }));
  if (plan.snapshotIds.length) {
    updates.push({
      action: 'remove-snapshots',
      'snapshot-ids': plan.snapshotIds,
    });
  }
  if (plan.schemaIds.length) {
    updates.push({
      action: 'remove-schemas',
      'schema-ids': plan.schemaIds,
    });
  }
  if (plan.specIds.length) {
    updates.push({
      action: 'remove-partition-specs',
      'spec-ids': plan.specIds,
    });
  }
  return updates;
}

export abstract class CatalogSnapshots extends CatalogSnapshotRefs {
  async cherryPick(
    id: TableIdentifier,
    snapshotId: LongLike,
    options: CherryPickOptions = {},
  ): Promise<RestTableResponse> {
    const selected = asLong(snapshotId, 'snapshotId');
    const settings = { ...options };
    const control = new WriteControl(settings);
    const table = await this.loadTableForWrite(id, { signal: control.signal });
    const uuid = table.metadata['table-uuid'];
    const waitForRetry = commitRetryPolicy(table.metadata, settings);
    const { planCherryPick } =
      await import('../../../table/cherry-pick/index.js');
    return this.retrySnapshotPublication(
      id,
      table,
      waitForRetry,
      async (current) => {
        if (current.metadata['table-uuid'] !== uuid) {
          throw catalogError(
            'COMMIT_BASE_REPLACED',
            'Table UUID changed during cherry-pick',
          );
        }
        const io = await this.tables.fileIO(this.table(id), current);
        assertNoReadRestrictions(current);
        return {
          io,
          plan: await planCherryPick(io, current.metadata, selected, settings),
        };
      },
      (current, { io, plan }) => {
        if ('fastForward' in plan) {
          return this.commitRefChanges(id, current, plan.fastForward);
        }
        const branch = settings.branch ?? mainBranch;
        const { parent, write } = snapshotWriteAttempt(
          current,
          branch,
          settings.encryption,
          this.metadataLocationGuard !== undefined,
        );
        return this.publishSnapshot(
          id,
          current,
          parent,
          branch,
          writableRestStorage(
            io, 'REST cherry-pick replay requires writable file I/O',
          ),
          plan.replay,
          write,
          control,
        );
      },
      control,
      undefined,
      { resolveSpecs: true },
    );
  }

  /**
   * Expires snapshots and optionally prunes metadata or removes files.
   */
  async expireSnapshots(
    id: TableIdentifier,
    options: RestSnapshotExpirationOptions = {},
  ): Promise<RestTableResponse> {
    const settings = { ...options, now: options.now ?? Date.now() };
    const control = new WriteControl(settings);
    const base = await this.loadTableMetadata(id, {
      snapshots: 'all',
      signal: control.signal,
    });
    const uuid = base.metadata['table-uuid'];
    if (!uuid) {
      throw catalogError(
        'INVALID_METADATA',
        'REST snapshot expiration requires a table UUID',
      );
    }
    const {
      cleanExpiredMetadata,
      planSnapshotExpiration,
      removeExpiredSnapshots,
    } =
      await import('../../../maintenance/expiration/index.js');
    return this.retrySnapshotPublication(
      id,
      base,
      commitRetryPolicy(base.metadata, { signal: control.signal }),
      (current) => this.prepareExpiration(
        current, id, uuid, settings, cleanExpiredMetadata,
        planSnapshotExpiration, removeExpiredSnapshots,
      ),
      (current, plan) => this.commitExpiration(
        id, uuid, control, current, plan,
      ),
      control,
      undefined,
      { allSnapshots: true },
    );
  }

  private async prepareExpiration(
    current: RestTableResponse,
    id: TableIdentifier,
    uuid: string,
    settings: RestSnapshotExpirationOptions,
    clean: typeof cleanExpiredMetadata,
    expirationPlan: typeof planSnapshotExpiration,
    removeExpired: typeof removeExpiredSnapshots,
  ): Promise<PreparedSnapshotExpiration> {
    const { metadata } = current;
    if (metadata['table-uuid'] !== uuid) {
      throw catalogError(
        'COMMIT_BASE_REPLACED',
        'Table UUID changed during snapshot expiration',
      );
    }
    const plan = expirationPlan(metadata, settings);
    const cleanupLevel = snapshotCleanupLevel(settings.cleanupLevel);
    assertSnapshotCleanupEnabled(metadata, cleanupLevel);
    if (
      settings.cleanExpiredMetadata ||
      (cleanupLevel !== 'none' && plan.snapshotIds.length > 0)
    ) {
      assertNoReadRestrictions(current);
      assertClientPlanning(current);
    }
    let expiredFiles: string[] = [];
    let cleanup: PreparedSnapshotExpiration['cleanup'];
    if (cleanupLevel !== 'none' && plan.snapshotIds.length) {
      if (!current.metadataLocation) {
        throw catalogError(
          'INVALID_RESPONSE',
          'Missing committed metadata location',
        );
      }
      const io = await this.tables.fileIO(this.table(id), current);
      if (!isWritableFileIO(io)) {
        throw catalogError(
          'UNSUPPORTED_FEATURE',
          'REST snapshot cleanup requires writable FileIO',
        );
      }
      const request = {
        before: metadata,
        snapshotIds: plan.snapshotIds,
        level: cleanupLevel,
        encryption: settings.encryption,
      } satisfies SnapshotFileCleanup;
      cleanup = { io, request };
      expiredFiles = await planLocalSnapshotCleanup(
        [request],
        removeExpired(metadata, plan.snapshotIds, plan.refNames),
        current.metadataLocation,
        [],
        io,
      );
    }
    let schemaIds: number[] = [];
    let specIds: number[] = [];
    if (settings.cleanExpiredMetadata) {
      if (!current.metadataLocation) {
        throw catalogError(
          'INVALID_RESPONSE',
          'Missing committed metadata location',
        );
      }
      const expired = new Set(plan.snapshotIds);
      const retained: TableMetadata = {
        ...metadata,
        snapshots: (metadata.snapshots ?? []).filter(
          (snapshot) => !expired.has(snapshot['snapshot-id']),
        ),
      };
      const io = cleanup?.io ?? await this.tables.fileIO(this.table(id), current);
      if (await clean(io, retained, settings.encryption)) {
        const retainedSchemas = new Set(
          retained.schemas?.map((schema) => schema['schema-id']),
        );
        const retainedSpecs = new Set(
          retained['partition-specs']?.map((spec) => spec['spec-id']),
        );
        schemaIds = (metadata.schemas ?? [])
          .map((schema) => schema['schema-id'])
          .filter((id) => !retainedSchemas.has(id));
        specIds = (metadata['partition-specs'] ?? [])
          .map((spec) => spec['spec-id'])
          .filter((id) => !retainedSpecs.has(id));
      }
    }
    return {
      ...plan, schemaIds, specIds, expiredFiles, cleanup,
    };
  }

  private async commitExpiration(
    id: TableIdentifier,
    uuid: string,
    control: WriteControl,
    current: RestTableResponse,
    plan: PreparedSnapshotExpiration,
  ): Promise<RestTableResponse> {
    const {
      snapshotIds, refNames, schemaIds, specIds, expiredFiles, cleanup,
    } = plan;
    const { snapshotRef } = await import('../../../table/snapshot-refs.js');
    await control.committing();
    if (
      snapshotIds.length === 0 && refNames.length === 0 &&
      schemaIds.length === 0 && specIds.length === 0
    ) {
      return current;
    }
    const updates = snapshotExpirationUpdates(plan);
    const expired = new Set(snapshotIds);
    const removedSchemas = new Set(schemaIds);
    const removedSpecs = new Set(specIds);
    const refsToGuard = new Set([
      mainBranch,
      ...Object.keys(current.metadata.refs ?? {}),
      ...refNames,
    ]);
    const expectedMetadataLocation = this.metadataLocationGuard
      ? current.metadataLocation
      : undefined;
    if (this.metadataLocationGuard && !expectedMetadataLocation) {
      throw catalogError(
        'INVALID_RESPONSE',
        'Missing committed metadata location',
      );
    }
    const matches = ({ metadata }: RestTableResponse): boolean =>
      metadata['table-uuid'] === uuid &&
      !metadata.snapshots?.some((snapshot) =>
        expired.has(snapshot['snapshot-id']),
      ) &&
      !referencesExpiredSnapshotStatistics(metadata, expired) &&
      !metadata.schemas?.some((schema) =>
        removedSchemas.has(schema['schema-id']),
      ) &&
      !metadata['partition-specs']?.some((spec) =>
        removedSpecs.has(spec['spec-id']),
      ) &&
      refNames.every((name) => snapshotRef(metadata, name) === undefined);
    const change: TableCommit = {
      identifier: id,
      ...(expectedMetadataLocation !== undefined && {
        expectedMetadataLocation,
      }),
      requirements: [
        { type: 'assert-table-uuid', uuid },
        ...[...refsToGuard].map<CommitRequirement>((ref) => ({
          type: 'assert-ref-snapshot-id',
          ref,
          'snapshot-id': snapshotRef(current.metadata, ref)?.['snapshot-id'] ??
            null,
        })),
      ],
      updates,
    };
    const published = await confirmRestCommit(
      () => this.commitTable(change, { authConfig: current.config }),
      {
        policy: commitStatusPolicy(current.metadata),
        refresh: (signal) =>
          this.loadTableMetadata(id, { signal, snapshots: 'all' }),
        matches,
        message:
          'REST catalog response retained metadata selected for expiration',
      },
    );
    if (expiredFiles.length && cleanup) {
      await this.deleteExpiredSnapshotFiles(
        id, current, published, cleanup, expiredFiles, control.signal,
      );
    }
    return published;
  }

  private async deleteExpiredSnapshotFiles(
    id: TableIdentifier,
    before: RestTableResponse,
    published: RestTableResponse,
    { io, request }: NonNullable<PreparedSnapshotExpiration['cleanup']>,
    paths: string[],
    signal?: AbortSignal,
  ): Promise<void> {
    const metadataLocation = published.metadataLocation ??
      before.metadataLocation ?? '';
    try {
      if (!metadataLocation) {
        throw catalogError(
          'INVALID_RESPONSE',
          'Missing committed metadata location',
        );
      }
      const latest = await this.loadTableMetadata(id, {
        snapshots: 'all', signal,
      });
      if (
        latest.metadataLocation !== metadataLocation ||
        latest.metadata['table-uuid'] !== before.metadata['table-uuid']
      ) {
        throw catalogError(
          'COMMIT_CONFLICT',
          'Table metadata changed before REST snapshot file cleanup',
        );
      }
      assertNoReadRestrictions(latest);
      assertClientPlanning(latest);
      // A new branch can inherit expired files without moving any guarded ref.
      if (!this.metadataLocationGuard) {
        const candidates = new Set(paths);
        paths = [];
        const safe = await planLocalSnapshotCleanup(
          [request], latest.metadata, metadataLocation, [], io,
        );
        paths = safe.filter((path) => candidates.has(path));
      }
    } catch (error) {
      throw new LocalSnapshotCleanupError(metadataLocation, paths, [error]);
    }
    const pending: string[] = [];
    const errors: unknown[] = [];
    for (const path of paths) {
      try {
        signal?.throwIfAborted();
        await io.delete(path);
      } catch (error) {
        if (isMissingFile(error)) {
          continue;
        }
        pending.push(path);
        errors.push(error);
      }
    }
    if (errors.length) {
      throw new LocalSnapshotCleanupError(metadataLocation, pending, errors);
    }
  }

}
