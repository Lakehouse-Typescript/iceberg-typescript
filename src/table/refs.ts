import { mainBranch } from '../metadata/schema/values.js';
import type { CherryPickOptions } from './cherry-pick/index.js';
import { commitRetryPolicy } from '../commit/retry.js';
import type { RefRetentionOptions } from '../maintenance/expiration/index.js';
import { metadataState } from './iceberg-table.js';
import { asLong } from '../metadata/index.js';
import type { LongLike, SnapshotReference, TableMetadata }
  from '../metadata/index.js';
import type {
  FastForwardBranchOptions,
  SnapshotRefChanges,
} from './snapshot-refs.js';
import { WriteControl } from '../write/control.js';
import type { WriteOptions } from '../write/control.js';
import type { LocalTable } from './local-table.js';
import type { LocalTableInternal } from './local-table-internal.js';
import { LocalTableStorage } from './storage.js';

export abstract class LocalTableRefs extends LocalTableStorage {
  async setRef(
    name: string,
    snapshotId: LongLike,
    type: SnapshotReference['type'] = 'branch',
    retention: RefRetentionOptions = {},
  ): Promise<LocalTable> {
    const self = this.localTableHandle();
    const settings = { ...retention };
    const { planSetRef } = await import('./snapshot-refs.js');
    return self.updateRefs((base) =>
      planSetRef(base, name, snapshotId, type, settings),
    );
  }

  async createRef(
    name: string,
    snapshotId: LongLike,
    type: SnapshotReference['type'],
    ifNotExists = false,
    options: Pick<WriteOptions, 'signal'> = {},
  ): Promise<LocalTable> {
    const self = this.localTableHandle();
    const { planSetRef } = await import('./snapshot-refs.js');
    return self.updateRefs(
      (base) => planSetRef(base, name, snapshotId, type, {}, { ifNotExists }),
      options,
    );
  }

  async fastForwardBranch(
    from: string,
    to: string,
    options: FastForwardBranchOptions = {},
  ): Promise<LocalTable> {
    const self = this.localTableHandle();
    const settings = { ...options };
    const { planFastForward } = await import('./snapshot-refs.js');
    return self.updateRefs(
      (base) => planFastForward(base, from, to, settings), settings,
    );
  }

  async cherryPick(
    snapshotId: LongLike,
    options: CherryPickOptions = {},
  ): Promise<LocalTable> {
    const self = this.localTableHandle();
    const id = asLong(snapshotId, 'snapshotId');
    const settings = { ...options };
    const control = new WriteControl(settings);
    const waitForRetry = commitRetryPolicy(self[metadataState], settings);
    const { planCherryPick } = await import('./cherry-pick/index.js');
    return self.retryWriteCommit(
      waitForRetry,
      async (table) => {
        const base = table[metadataState];
        return {
          base,
          plan: await planCherryPick(self.io, base, id, settings),
        };
      },
      (table, { base, plan }) => {
        if ('fastForward' in plan) {
          return table.commitRefs(base, plan.fastForward);
        }
        return table.commitContent(plan.replay, {
          branch: settings.branch ?? mainBranch,
          encryption: settings.encryption,
          control,
        });
      },
      control,
    );
  }

  async removeRef(name: string): Promise<LocalTable> {
    const self = this.localTableHandle();
    const { planRemoveRef } = await import('./snapshot-refs.js');
    return self.updateRefs((base) => planRemoveRef(base, name));
  }

  async renameBranch(name: string, newName: string): Promise<LocalTable> {
    const self = this.localTableHandle();
    const { planRenameBranch } = await import('./snapshot-refs.js');
    return self.updateRefs((base) => planRenameBranch(base, name, newName));
  }

  updateRefs(
    this: LocalTableInternal,
    plan: (base: TableMetadata) => SnapshotRefChanges | undefined,
    options: Pick<WriteOptions, 'signal'> = {},
  ): Promise<LocalTableInternal> {
    const control = options.signal && new WriteControl(options);
    return this.retryMetadataCommit(
      (table) => plan(table[metadataState]),
      (table, prepared) =>
        table.commitRefs(table[metadataState], prepared, control),
      control,
    );
  }

  async commitRefs(
    this: LocalTableInternal,
    base: TableMetadata,
    plan: SnapshotRefChanges | undefined,
    control?: WriteControl,
  ): Promise<LocalTableInternal> {
    if (!plan) {
      return this;
    }
    const metadata = this.nextMetadata(base);
    const refs = new Map(Object.entries(base.refs ?? {}));
    for (const [name, ref] of plan.updates) {
      if (ref) {
        refs.set(name, ref);
      } else {
        refs.delete(name);
      }
      if (
        name === mainBranch &&
        ref &&
        ref['snapshot-id'] !== base['current-snapshot-id']
      ) {
        metadata['current-snapshot-id'] = ref['snapshot-id'];
        metadata['snapshot-log'] = [
          ...(base['snapshot-log'] ?? []),
          {
            'snapshot-id': ref['snapshot-id'],
            'timestamp-ms': metadata['last-updated-ms'],
          },
        ];
      }
    }
    const explicitRefs = plan.updates.some(
      ([name, ref]) =>
        ref &&
        (name !== mainBranch ||
          ref['min-snapshots-to-keep'] !== undefined ||
          ref['max-snapshot-age-ms'] !== undefined),
    );
    if (base['format-version'] >= 2 || base.refs || explicitRefs) {
      const current = metadata['current-snapshot-id'];
      if (current != null && current !== -1n && !refs.has(mainBranch)) {
        refs.set(mainBranch, { type: 'branch', 'snapshot-id': current });
      }
      metadata.refs = Object.fromEntries(refs);
    }
    return this.save(metadata, undefined, control);
  }

  async rollback(
    snapshotId: LongLike,
    options: Pick<WriteOptions, 'signal'> = {},
  ): Promise<LocalTable> {
    const self = this.localTableHandle();
    const { planRollback } = await import('./snapshot-refs.js');
    return self.updateRefs((base) => planRollback(base, snapshotId), options);
  }

  /** Moves main to its latest ancestor strictly before the given time. */
  async rollbackToTime(
    timestamp: LongLike | Date,
    options: Pick<WriteOptions, 'signal'> = {},
  ): Promise<LocalTable> {
    options.signal?.throwIfAborted();
    const self = this.localTableHandle();
    const { rollbackSnapshotIdAt } = await import('./snapshot-refs.js');
    return self.rollback(
      rollbackSnapshotIdAt(self[metadataState], timestamp), options,
    );
  }

  /**
   * Makes any retained snapshot current, including one outside main's ancestry.
   */
  async setCurrentSnapshot(snapshotId: LongLike): Promise<LocalTable> {
    const self = this.localTableHandle();
    const { planSetCurrentSnapshot } = await import('./snapshot-refs.js');
    return self.updateRefs((base) => planSetCurrentSnapshot(base, snapshotId));
  }
}
