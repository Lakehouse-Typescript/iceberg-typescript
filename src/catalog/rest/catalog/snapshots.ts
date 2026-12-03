import { assertNoReadRestrictions } from './restriction-shape.js';
import { mainBranch } from '../../../metadata/schema/values.js';
import { catalogError } from '../../errors.js';
import type { TableIdentifier } from '../../types.js';
import type { CherryPickOptions } from '../../../table/cherry-pick/index.js';
import {
  commitRetryPolicy,
  metadataCommitRetryPolicy,
} from '../../../commit/retry.js';
import { commitStatusPolicy } from '../../../commit/status.js';
import type {
  cleanExpiredMetadata,
  planSnapshotExpiration,
  RefRetentionOptions,
  SnapshotExpirationPlan,
} from '../../../maintenance/expiration/index.js';
import { asLong } from '../../../metadata/index.js';
import {
  statisticsSnapshotId, tableStatisticsEntries,
} from '../../../metadata/metrics/statistics.js';
import type {
  LongLike,
  SnapshotReference,
  TableMetadata,
} from '../../../metadata/index.js';
import { confirmRestCommit } from '../errors.js';
import { assertClientPlanning } from '../scan/planning-mode.js';
import type {
  CommitRequirement,
  RestLoadOptions,
  RestSnapshotExpirationOptions,
  RestTableResponse,
  TableCommit,
  TableUpdate,
} from '../types.js';
import type {
  FastForwardBranchOptions,
  SnapshotRefChanges,
} from '../../../table/snapshot-refs.js';
import { WriteControl } from '../../../write/control.js';
import { CatalogMetadataEdits } from './metadata-edits.js';
import { snapshotWriteAttempt, writableRestStorage } from './publication.js';

export abstract class CatalogSnapshots extends CatalogMetadataEdits {
  async setRef(
    id: TableIdentifier,
    name: string,
    snapshotId: LongLike,
    type: SnapshotReference['type'] = 'branch',
    retention: RefRetentionOptions & Pick<RestLoadOptions, 'signal'> = {},
  ): Promise<RestTableResponse> {
    const settings = { ...retention };
    const { planSetRef } = await import('../../../table/snapshot-refs.js');
    return this.updateRefs(
      id, (metadata) => planSetRef(metadata, name, snapshotId, type, settings),
      settings,
    );
  }

  async createRef(
    id: TableIdentifier,
    name: string,
    snapshotId: LongLike,
    type: SnapshotReference['type'],
    ifNotExists = false,
    options: RestLoadOptions = {},
  ): Promise<RestTableResponse> {
    const { planSetRef } = await import('../../../table/snapshot-refs.js');
    return this.updateRefs(
      id,
      (metadata) =>
        planSetRef(metadata, name, snapshotId, type, {}, { ifNotExists }),
      options,
    );
  }

  async fastForwardBranch(
    id: TableIdentifier,
    from: string,
    to: string,
    options: FastForwardBranchOptions = {},
  ): Promise<RestTableResponse> {
    const settings = { ...options };
    const { planFastForward } = await import('../../../table/snapshot-refs.js');
    return this.updateRefs(
      id, (metadata) => planFastForward(metadata, from, to, settings), settings,
    );
  }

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
        const { parent, write } = snapshotWriteAttempt(
          current,
          mainBranch,
          settings.encryption,
          this.metadataLocationGuard !== undefined,
        );
        return this.publishSnapshot(
          id,
          current,
          parent,
          mainBranch,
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

  async removeRef(
    id: TableIdentifier,
    name: string,
    options: RestLoadOptions = {},
  ): Promise<RestTableResponse> {
    const { planRemoveRef } = await import('../../../table/snapshot-refs.js');
    return this.updateRefs(
      id, (metadata) => planRemoveRef(metadata, name), options,
    );
  }

  async renameBranch(
    id: TableIdentifier,
    name: string,
    newName: string,
    options: RestLoadOptions = {},
  ): Promise<RestTableResponse> {
    const { planRenameBranch } =
      await import('../../../table/snapshot-refs.js');
    return this.updateRefs(
      id, (metadata) => planRenameBranch(metadata, name, newName), options,
    );
  }

  async rollback(
    id: TableIdentifier,
    snapshotId: LongLike,
    options: RestLoadOptions = {},
  ): Promise<RestTableResponse> {
    const { planRollback } = await import('../../../table/snapshot-refs.js');
    return this.updateRefs(
      id, (metadata) => planRollback(metadata, snapshotId), options,
    );
  }

  async rollbackToTime(
    id: TableIdentifier,
    timestamp: LongLike | Date,
    options: RestLoadOptions = {},
  ): Promise<RestTableResponse> {
    const time = timestamp instanceof Date ? timestamp.getTime() : timestamp;
    let selected: bigint | undefined;
    const { planRollback, rollbackSnapshotIdAt } =
      await import('../../../table/snapshot-refs.js');
    return this.updateRefs(
      id, (metadata) => planRollback(
        metadata,
        (selected ??= rollbackSnapshotIdAt(metadata, time)),
      ),
      options,
    );
  }

  async setCurrentSnapshot(
    id: TableIdentifier,
    snapshotId: LongLike,
    options: RestLoadOptions = {},
  ): Promise<RestTableResponse> {
    const { planSetCurrentSnapshot } =
      await import('../../../table/snapshot-refs.js');
    return this.updateRefs(
      id, (metadata) => planSetCurrentSnapshot(metadata, snapshotId), options,
    );
  }

  /** Expires snapshots and references in the catalog metadata. */
  async expireSnapshots(
    id: TableIdentifier,
    options: RestSnapshotExpirationOptions = {},
  ): Promise<RestTableResponse> {
    const settings = { ...options, now: options.now ?? Date.now() };
    const control = new WriteControl(settings);
    if (settings.cleanExpiredMetadata && !this.metadataLocationGuard) {
      throw catalogError(
        'UNSUPPORTED_FEATURE',
        'REST historical metadata cleanup requires a metadata location guard',
      );
    }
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
    const { cleanExpiredMetadata, planSnapshotExpiration } =
      await import('../../../maintenance/expiration/index.js');
    return this.retrySnapshotPublication(
      id,
      base,
      commitRetryPolicy(base.metadata, { signal: control.signal }),
      (current) => this.prepareExpiration(
        current, id, uuid, settings, cleanExpiredMetadata,
        planSnapshotExpiration,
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
  ) {
    const { metadata } = current;
    if (metadata['table-uuid'] !== uuid) {
      throw catalogError(
        'COMMIT_BASE_REPLACED',
        'Table UUID changed during snapshot expiration',
      );
    }
    const plan = expirationPlan(metadata, settings);
    let schemaIds: number[] = [];
    let specIds: number[] = [];
    if (settings.cleanExpiredMetadata) {
      assertNoReadRestrictions(current);
      assertClientPlanning(current);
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
      const io = await this.tables.fileIO(this.table(id), current);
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
    return { ...plan, schemaIds, specIds };
  }

  private async commitExpiration(
    id: TableIdentifier,
    uuid: string,
    control: WriteControl,
    current: RestTableResponse,
    plan: SnapshotExpirationPlan & {
      schemaIds: number[];
      specIds: number[];
    },
  ): Promise<RestTableResponse> {
    const { snapshotIds, refNames, schemaIds, specIds } = plan;
    const { snapshotRef } = await import('../../../table/snapshot-refs.js');
    await control.committing();
    if (
      snapshotIds.length === 0 && refNames.length === 0 &&
      schemaIds.length === 0 && specIds.length === 0
    ) {
      return current;
    }
    const updates = refNames.map<TableUpdate>((name) => ({
      action: 'remove-snapshot-ref',
      'ref-name': name,
    }));
    if (snapshotIds.length) {
      updates.push({
        action: 'remove-snapshots',
        'snapshot-ids': snapshotIds,
      });
    }
    if (schemaIds.length) {
      updates.push({ action: 'remove-schemas', 'schema-ids': schemaIds });
    }
    if (specIds.length) {
      updates.push({
        action: 'remove-partition-specs',
        'spec-ids': specIds,
      });
    }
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
    const stillRegistered = (file: unknown) => {
      const id = statisticsSnapshotId(file);
      return id !== undefined && expired.has(id);
    };
    const matches = ({ metadata }: RestTableResponse): boolean =>
      metadata['table-uuid'] === uuid &&
      !metadata.snapshots?.some((snapshot) =>
        expired.has(snapshot['snapshot-id']),
      ) &&
      !tableStatisticsEntries(metadata).some(stillRegistered) &&
      !metadata['partition-statistics']?.some(stillRegistered) &&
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
    return confirmRestCommit(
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
  }

  private async updateRefs(
    id: TableIdentifier,
    plan: (metadata: TableMetadata) => SnapshotRefChanges | undefined,
    options: RestLoadOptions = {},
  ): Promise<RestTableResponse> {
    const control = new WriteControl(options);
    const base = await this.loadTableMetadata(id, { signal: control.signal });
    const uuid = base.metadata['table-uuid'];
    return this.retrySnapshotPublication(
      id,
      base,
      metadataCommitRetryPolicy(base.metadata, control.signal),
      async ({ metadata }) => {
        if (metadata['table-uuid'] !== uuid) {
          throw catalogError(
            'COMMIT_BASE_REPLACED',
            'Table UUID changed during reference update',
          );
        }
        return plan(metadata);
      },
      async (current, change) => {
        if (!change) {
          control.signal?.throwIfAborted();
          return current;
        }
        return this.commitRefChanges(id, current, change, control);
      },
      control,
    );
  }

  private async commitRefChanges(
    id: TableIdentifier,
    base: RestTableResponse,
    change: SnapshotRefChanges,
    control?: WriteControl,
  ): Promise<RestTableResponse> {
    const uuid = base.metadata['table-uuid'];
    if (!uuid) {
      throw catalogError(
        'INVALID_METADATA',
        'REST reference changes require a table UUID',
      );
    }
    const { snapshotRef } = await import('../../../table/snapshot-refs.js');
    const matches = ({ metadata }: RestTableResponse): boolean =>
      metadata['table-uuid'] === uuid &&
      change.updates.every(([name, ref]) => {
        const actual = snapshotRef(metadata, name);
        if (!ref) {
          return actual === undefined;
        }
        return (
          actual?.['snapshot-id'] === ref['snapshot-id'] &&
          actual.type === ref.type &&
          actual['max-ref-age-ms'] === ref['max-ref-age-ms'] &&
          actual['max-snapshot-age-ms'] === ref['max-snapshot-age-ms'] &&
          actual['min-snapshots-to-keep'] === ref['min-snapshots-to-keep']
        );
      });
    await control?.committing();
    return confirmRestCommit(
      () =>
        this.commitTable(
          {
            identifier: id,
            requirements: [
              { type: 'assert-table-uuid', uuid },
              ...change.expectedHeads.map<CommitRequirement>(
                ([ref, snapshotId]) => ({
                  type: 'assert-ref-snapshot-id',
                  ref,
                  'snapshot-id': snapshotId,
                }),
              ),
            ],
            updates: change.updates.map(([name, ref]) =>
              ref
                ? { ...ref, action: 'set-snapshot-ref', 'ref-name': name }
                : { action: 'remove-snapshot-ref', 'ref-name': name },
            ),
          },
          { authConfig: base.config, signal: control?.signal },
        ),
      {
        policy: commitStatusPolicy(base.metadata),
        signal: control?.signal,
        refresh: (signal) => this.loadTableMetadata(id, { signal }),
        matches,
        message: 'REST catalog response omitted the expected reference changes',
      },
    );
  }
}
