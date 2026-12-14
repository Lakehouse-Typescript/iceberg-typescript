import type { TableIdentifier } from '../../types.js';
import { catalogError } from '../../errors.js';
import type {
  LongLike,
  SnapshotReference,
  TableMetadata,
} from '../../../metadata/index.js';
import { metadataCommitRetryPolicy } from '../../../commit/retry.js';
import { commitStatusPolicy } from '../../../commit/status.js';
import type {
  FastForwardBranchOptions,
  SnapshotRefChanges,
} from '../../../table/snapshot-refs.js';
import type {
  RefRetentionOptions,
} from '../../../maintenance/expiration/index.js';
import type {
  CommitRequirement,
  RestLoadOptions,
  RestTableResponse,
} from '../types.js';
import { WriteControl } from '../../../write/control.js';
import { confirmRestCommit } from '../errors.js';
import { CatalogMetadataEdits } from './metadata-edits.js';

export abstract class CatalogSnapshotRefs extends CatalogMetadataEdits {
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
    options: RestLoadOptions & RefRetentionOptions = {},
  ): Promise<RestTableResponse> {
    const { planSetRef } = await import('../../../table/snapshot-refs.js');
    return this.updateRefs(
      id,
      (metadata) =>
        planSetRef(metadata, name, snapshotId, type, options, { ifNotExists }),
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

  protected async commitRefChanges(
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
