import { catalogCommitConflictError, catalogError } from '../../errors.js';
import type { TableIdentifier } from '../../types.js';
import { commitRetryPolicy, noCommitRetry, retryCommit }
  from '../../../commit/retry.js';
import type { WaitForCommitRetry } from '../../../commit/retry.js';
import {
  checkCommitStatus,
  commitStatusPolicy,
} from '../../../commit/status.js';
import { isWritableFileIO } from '../../../io/files/file-io.js';
import type { TableMetadata } from '../../../metadata/index.js';
import type { RestCatalog } from '../catalog.js';
import {
  restCommitUnknownError,
  confirmRestCommit,
  isRestCommitConflict,
  RestCommitUnknownError,
} from '../errors.js';
import type { RestTableAccess } from '../table-access.js';
import { assertClientPlanning } from '../scan/planning-mode.js';
import { RestTransactionDraft } from './index.js';
import type {
  RestMultiTableTransaction,
  RestTransaction,
} from './index.js';
import type { RestTableLoadOptions, RestTableResponse } from '../types.js';
import { awaitWithSignal } from '../../../runtime/abort.js';
import type { WriteControl } from '../../../write/control.js';

export type SingleTableWork = (
  transaction: RestTransaction,
) => void | Promise<void>;
export type MultiTableWork = (
  transaction: RestMultiTableTransaction,
) => void | Promise<void>;

interface FinishedTable {
  identifier: TableIdentifier;
  base: RestTableResponse;
  draft: RestTransactionDraft<string>;
  commit: ReturnType<RestTransactionDraft<string>['finish']> & {
    identifier: TableIdentifier;
  };
  policy: ReturnType<typeof commitStatusPolicy> | undefined;
}

export class RestTransactionPublisher {
  constructor(
    private readonly catalog: Pick<
      RestCatalog,
      'loadTableMetadata' | 'commitTable' | 'commitTransaction'
    >,
    private readonly tables: RestTableAccess,
    private readonly tablePath: (id: TableIdentifier) => string,
    private readonly supportsMultiTableCommit: boolean,
    private readonly metadataLocationGuard = false,
  ) {}

  private async transactionDraft(
    identifier: TableIdentifier,
    control: WriteControl,
    previous?: RestTransactionDraft<string>,
  ) {
    const scope = { signal: control.signal };
    const table = await this.catalog.loadTableMetadata(identifier, scope);
    assertClientPlanning(table);
    const { metadataLocation } = table;
    if (!metadataLocation) {
      throw catalogError(
        'INVALID_RESPONSE',
        'Missing committed metadata location',
      );
    }
    const path = this.tablePath(identifier);
    const io = await this.tables.fileIO(path, table, scope);
    const base = await this.tables.withWriteSpecs(path, table, scope, io);
    return {
      base,
      draft: new RestTransactionDraft(
        base,
        metadataLocation,
        io,
        isWritableFileIO(io) ? control.fileIO(io) : undefined,
        {
          metadataLocationGuard: this.metadataLocationGuard,
          constraintFunctions: control.constraintFunctions,
        },
        previous === undefined,
        previous,
      ),
    };
  }

  async single(
    id: TableIdentifier,
    work: SingleTableWork,
    control: WriteControl,
    retries?: number,
    verificationSignal?: () => AbortSignal,
  ): Promise<RestTableResponse> {
    const identifier = { namespace: [...id.namespace], name: id.name };
    let active = await this.transactionDraft(identifier, control);
    const original = active.draft;
    const wait = commitRetryPolicy(active.base.metadata, {
      ...(retries !== undefined && { retries }), signal: control.signal,
    });
    let retain = false;
    try {
      control.signal?.throwIfAborted();
      await awaitWithSignal(work(original), control.signal);
      control.signal?.throwIfAborted();
      return await retryCommit(
        active.base,
        wait,
        async () => active.draft,
        (base, draft) => this.publishDraft(identifier, base, draft, () => {
          retain = true;
        }, control, verificationSignal),
        {
          canRetry: isRestCommitConflict,
          refresh: async () => {
            active = await this.transactionDraft(identifier, control, original);
            await original.replayOnto(active.draft);
            return active.base;
          },
        },
      );
    } finally {
      await active.draft.cleanup(retain);
    }
  }

  async metadata(
    id: TableIdentifier,
    work: (transaction: RestTransaction<undefined>) => void,
    retryPolicy?: (metadata: TableMetadata) => WaitForCommitRetry,
    control?: WriteControl,
    options: Pick<RestTableLoadOptions, 'expectedUuid'> & {
      needsSpecs?: boolean;
    } = {},
  ): Promise<RestTableResponse> {
    const identifier = { namespace: [...id.namespace], name: id.name };
    const { expectedUuid, needsSpecs = true } = options;
    const scope = {
      signal: control?.signal,
      ...(expectedUuid !== undefined && { expectedUuid }),
    };
    const load = async (): Promise<RestTableResponse> => {
      const table = await this.catalog.loadTableMetadata(identifier, scope);
      return needsSpecs
        ? this.tables.withWriteSpecs(this.tablePath(identifier), table, scope)
        : table;
    };
    const base = await load();
    const uuid = base.metadata['table-uuid'];
    const retry = retryPolicy?.(base.metadata) ?? noCommitRetry;
    return retryCommit(
      base,
      retry,
      async (current) => {
        if (current.metadata['table-uuid'] !== uuid) {
          throw catalogError(
            'COMMIT_BASE_REPLACED',
            'Table UUID changed during metadata update',
          );
        }
        return new RestTransactionDraft(current, undefined);
      },
      (current, draft) =>
        this.commitDraft(identifier, current, draft, work, control),
      {
        canRetry: (error) =>
          !control?.failedBeforeCommit(error) && isRestCommitConflict(error),
        refresh: load,
      },
    );
  }

  async commitDraft<Location extends string | undefined>(
    identifier: TableIdentifier,
    base: RestTableResponse,
    draft: RestTransactionDraft<Location>,
    work: (transaction: RestTransaction<Location>) => void | Promise<void>,
    control?: WriteControl,
  ): Promise<RestTableResponse> {
    let retain = false;
    try {
      control?.signal?.throwIfAborted();
      await awaitWithSignal(work(draft), control?.signal);
      control?.signal?.throwIfAborted();
      return await this.publishDraft(identifier, base, draft, () => {
        retain = true;
      }, control);
    } finally {
      await draft.cleanup(retain);
    }
  }

  private async publishDraft<Location extends string | undefined>(
    identifier: TableIdentifier,
    base: RestTableResponse,
    draft: RestTransactionDraft<Location>,
    retainFiles: () => void,
    control?: WriteControl,
    verificationSignal?: () => AbortSignal,
  ): Promise<RestTableResponse> {
    const commit = draft.finish();
    if (!commit.updates.length) {
      return base;
    }
    const policy = commitStatusPolicy(base.metadata, verificationSignal);
    if (control) {
      await control.committing();
    }
    if (
      draft.replacesTable &&
      commit.expectedMetadataLocation === undefined
    ) {
      // A stage-only commit can advance the sequence number without moving
      // any reference.
      const current = await this.catalog.loadTableMetadata(identifier, {
        signal: control?.signal,
      });
      if (current.metadataLocation !== base.metadataLocation) {
        throw catalogCommitConflictError(
          'Table metadata changed while staging the REST replacement',
        );
      }
      control?.signal?.throwIfAborted();
    }
    try {
      const response = await confirmRestCommit(
        () =>
          this.catalog.commitTable(
            { identifier, ...commit },
            { authConfig: base.config, signal: control?.signal },
          ),
        {
          policy,
          signal: control?.signal,
          refresh: (signal) =>
            this.catalog.loadTableMetadata(identifier, {
              signal, snapshots: 'all',
            }),
          matches: (observed) => draft.matches(observed),
          matchesReceipt: (observed) => draft.matchesReceipt(observed),
          ...(draft.hasSnapshotReceipt && {
            referencesStagedFiles: (observed) =>
              draft.referencesStagedFiles(observed),
          }),
          message:
            'REST catalog response did not verify the transaction updates',
        },
      );
      retainFiles();
      return response;
    } catch (error) {
      if (error instanceof RestCommitUnknownError) {
        retainFiles();
      }
      throw error;
    }
  }

  async multi(
    ids: readonly TableIdentifier[],
    work: MultiTableWork,
    control: WriteControl,
    retries?: number,
    verificationSignal?: () => AbortSignal,
  ): Promise<RestTableResponse[]> {
    if (!ids.length) {
      throw catalogError(
        'INVALID_ARGUMENT',
        'Choose at least one table for the REST transaction',
      );
    }
    if (!this.supportsMultiTableCommit) {
      throw catalogError(
        'UNSUPPORTED_FEATURE',
        'The REST catalog does not advertise multi-table commits',
      );
    }
    const targets = ids.map(({ namespace, name }) => {
      const identifier = { namespace: [...namespace], name };
      return { identifier, path: this.tablePath(identifier) };
    });
    if (new Set(targets.map(({ path }) => path)).size !== targets.length) {
      throw catalogError(
        'INVALID_ARGUMENT',
        'A table cannot be declared twice in a REST transaction',
      );
    }
    const tables = await Promise.all(
      targets.map(async (target) => ({
        ...target,
        ...(await this.transactionDraft(target.identifier, control)),
      })),
    );
    const drafts = new Map(tables.map(({ path, draft }) => [path, draft]));
    const policies = tables.map(({ base }) => commitRetryPolicy(base.metadata, {
      ...(retries !== undefined && { retries }), signal: control.signal,
    }));
    let active = tables;
    let open = true;
    let retain = false;
    try {
      control.signal?.throwIfAborted();
      await awaitWithSignal(
        work({
          table: (identifier) => {
            if (!open) {
              throw catalogError(
                'INVALID_OPERATION',
                'REST transaction is closed',
              );
            }
            const draft = drafts.get(this.tablePath(identifier));
            if (!draft) {
              throw catalogError(
                'INVALID_ARGUMENT',
                'Table was not declared in the REST transaction',
              );
            }
            return draft;
          },
        }),
        control.signal,
      );
      control.signal?.throwIfAborted();
      open = false;
      return await retryCommit(
        active.map(({ base }) => base),
        async (attempt, started) => (await Promise.all(policies.map((wait) =>
          wait(attempt, started)
        ))).every(Boolean),
        async () => active.map((table) => {
          const commit = {
            identifier: table.identifier,
            ...table.draft.finish(true),
          };
          return {
            ...table,
            commit,
            policy: commit.updates.length
              ? commitStatusPolicy(table.base.metadata, verificationSignal)
              : undefined,
          };
        }),
        (bases, finished) => finished.every(({ policy }) => !policy)
          ? Promise.resolve(bases)
          : this.publishMulti(finished, control, () => { retain = true; }),
        {
          canRetry: isRestCommitConflict,
          refresh: async () => {
            active = await Promise.all(tables.map(async (table) => ({
              ...table,
              ...(await this.transactionDraft(
                table.identifier, control, table.draft,
              )),
            })));
            const replayed = await Promise.allSettled(
              active.map(({ draft }, i) => tables[i]?.draft.replayOnto(draft)),
            );
            for (const replay of replayed) {
              if (replay.status === 'rejected') {
                throw replay.reason;
              }
            }
            return active.map(({ base }) => base);
          },
        },
      );
    } finally {
      open = false;
      await Promise.all(active.map(({ draft }) => draft.cleanup(retain)));
    }
  }

  private async publishMulti(
    finished: readonly FinishedTable[],
    control: WriteControl,
    retainFiles: () => void,
  ): Promise<RestTableResponse[]> {
    await control.committing();
    let unknown: RestCommitUnknownError | undefined;
    try {
      await this.catalog.commitTransaction(
        finished.map(({ commit }) => commit),
      );
    } catch (error) {
      if (
        isRestCommitConflict(error) &&
        finished.some(({ draft }) => draft.hasSnapshotReceipt)
      ) {
        const checked = await Promise.all(
          finished.map(async ({ identifier, base, draft, policy }) => {
            if (!policy) {
              return { table: base, committed: true, referenced: false };
            }
            const result = await checkCommitStatus(policy, async (signal) => {
              const table = await this.catalog.loadTableMetadata(identifier, {
                signal,
                snapshots: 'all',
              });
              return {
                table,
                committed: draft.matchesReceipt(table),
                referenced: draft.referencesStagedFiles(table),
              };
            });
            return 'value' in result ? result.value : undefined;
          }),
        );
        if (checked.every((result) => result?.referenced === false)) {
          throw error;
        }
        retainFiles();
        if (
          checked.every(
            (result): result is NonNullable<typeof result> =>
              result?.committed === true,
          )
        ) {
          return checked.map((result) => result.table);
        }
        throw restCommitUnknownError(
          'REST catalog did not confirm the outcome of the multi-table ' +
            'commit',
          error,
        );
      }
      if (!(error instanceof RestCommitUnknownError)) {
        throw error;
      }
      unknown = error;
    }
    retainFiles();
    // Matching mutable values alone cannot identify a multi-table commit.
    if (unknown && !finished.some(({ draft }) => draft.hasSnapshotReceipt)) {
      throw unknown;
    }
    const observed = await Promise.all(
      finished.map(async ({ identifier, base, draft, policy }) => {
        if (!policy) {
          return { value: base };
        }
        return checkCommitStatus(policy, async (signal) => {
          const response = await this.catalog.loadTableMetadata(identifier, {
            signal,
            snapshots: 'all',
          });
          if (draft.matchesReceipt(response)) {
            return response;
          }
        });
      }),
    );
    return observed.map((result) => {
      if ('value' in result) {
        return result.value;
      }
      throw (
        unknown ??
        restCommitUnknownError(
          'REST catalog acknowledged the multi-table commit but could ' +
            'not verify the updated table metadata',
          result.cause,
        )
      );
    });
  }
}
