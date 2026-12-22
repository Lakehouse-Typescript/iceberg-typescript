import { assertNoReadRestrictions } from './restriction-shape.js';
import { measureWriteTiming } from '../../../write/timing.js';
import { hrtime } from 'node:process';
import { catalogError } from '../../errors.js';
import type { TableIdentifier } from '../../types.js';
import { retryCommit } from '../../../commit/retry.js';
import { commitStatusPolicy } from '../../../commit/status.js';
import {
  assertWritableConstraints,
} from '../../../metadata/schema/constraints.js';
import type { WaitForCommitRetry } from '../../../commit/retry.js';
import type { EncryptionWriteOptions } from '../../../encryption/index.js';
import {
  object,
  schemaFor,
  string,
} from '../../../metadata/index.js';
import { writeBranchSnapshot } from '../../../metadata/snapshot/index.js';
import type { Snapshot } from '../../../metadata/index.js';
import { validateSchema } from '../../../metadata/schema/schema.js';
import { wireSchema } from '../../../metadata/schema/wire-schema.js';
import type { SnapshotChanges, SnapshotWriteContext }
  from '../transaction/stage-snapshot.js';
import {
  restCommitUnknownError,
  confirmRestCommit,
  RestCatalogError,
  RestCommitUnknownError,
} from '../errors.js';
import { assertClientPlanning } from '../scan/planning-mode.js';
import type { RequestScope, RestResponse } from '../transport/transport.js';
import type {
  RestTableCommitOptions,
  RestTableLoadOptions,
  RestTableResponse,
  TableCommit,
} from '../types.js';
import type { FileIO, WritableFileIO } from '../../../io/files/file-io.js';
import { cleanupFiles, isWritableFileIO } from '../../../io/files/file-io.js';
import type { WriteControl } from '../../../write/control.js';
import {
  encryptionWriter as assertWritableMetadata,
} from '../../../encryption/index.js';
import { defaultPartitionSpec } from '../../../partition/spec.js';
import { CatalogTables } from './tables.js';

export function writableRestStorage(
  io: FileIO,
  message: string,
): WritableFileIO {
  if (!isWritableFileIO(io)) {
    throw catalogError('UNSUPPORTED_FEATURE', message);
  }
  return io;
}

export function snapshotWriteAttempt(
  table: RestTableResponse,
  branch: string,
  kms: EncryptionWriteOptions | undefined,
  guarded: boolean,
): { parent: Snapshot | undefined; write: SnapshotWriteContext } {
  assertNoReadRestrictions(table);
  if (!table.metadataLocation) {
    throw catalogError(
      'INVALID_RESPONSE',
      'Missing committed metadata location',
    );
  }
  const { metadata } = table;
  if (!guarded) {
    assertWritableConstraints(metadata);
  } else if (metadata.constraints?.some((constraint) => constraint.enforced)) {
    assertClientPlanning(table);
  }
  const encryption = assertWritableMetadata(metadata, kms);
  return {
    parent: writeBranchSnapshot(metadata, branch),
    write: { kms, encryption, constraintsChecked: !guarded },
  };
}

export abstract class CatalogPublication extends CatalogTables {
  protected async loadTableForWrite(
    id: TableIdentifier,
    options: RestTableLoadOptions = {},
  ): Promise<RestTableResponse> {
    const table = await this.loadTableMetadata(id, options);
    return this.tables.withWriteSpecs(
      this.table(id), table, this.loadScope(options),
    );
  }

  protected retrySnapshotPublication<Prepared>(
    id: TableIdentifier,
    table: RestTableResponse,
    waitForRetry: WaitForCommitRetry,
    prepare: (current: RestTableResponse, attempt: number) => Promise<Prepared>,
    publish: (
      current: RestTableResponse,
      prepared: Prepared,
    ) => Promise<RestTableResponse>,
    control?: WriteControl,
    stagedRoot?: (prepared: Prepared) => boolean,
    refresh: Pick<RestTableLoadOptions, 'expectedUuid'> & {
      allSnapshots?: boolean;
      resolveSpecs?: boolean;
    } = {},
  ): Promise<RestTableResponse> {
    return retryCommit(table, waitForRetry, prepare, publish, {
      canRetry: (error, current, prepared) =>
        !control?.failedBeforeCommit(error) &&
        error instanceof RestCatalogError &&
        (error.icebergCode === 'COMMIT_CONFLICT' ||
          (error.status === 400 &&
            current.metadata['format-version'] === 2 &&
            stagedRoot?.(prepared) === true &&
            error.type === 'ValidationException' &&
            new RegExp(
              '^Invalid snapshot with sequence number \\d+ greater than ' +
                'last sequence number \\d+$',
            ).test(error.message))),
      refresh: async (error, current) => {
        const scope: RestTableLoadOptions = {
          signal: control?.signal,
          expectedUuid: refresh.expectedUuid,
          ...(refresh.allSnapshots && { snapshots: 'all' }),
        };
        const refreshed = refresh.resolveSpecs
          ? await this.loadTableForWrite(id, scope)
          : await this.loadTableMetadata(id, scope);
        // The v2 staged-root exception is retryable only if the sequence has
        // actually advanced.
        if (
          error instanceof RestCatalogError &&
          error.status === 400 &&
          (refreshed.metadata['last-sequence-number'] ?? 0n) <=
            (current.metadata['last-sequence-number'] ?? 0n)
        ) {
          return;
        }
        return refreshed;
      },
    });
  }

  protected async publishSnapshot(
    id: TableIdentifier,
    table: RestTableResponse,
    parent: Snapshot | undefined,
    branch: string,
    io: WritableFileIO,
    changes: SnapshotChanges,
    write: SnapshotWriteContext,
    control?: WriteControl,
  ): Promise<RestTableResponse> {
    control?.signal?.throwIfAborted();
    const base = table.metadata;
    const uuid = base['table-uuid'];
    if (!uuid) {
      throw catalogError(
        'INVALID_METADATA',
        'REST snapshot commits require a table UUID',
      );
    }
    const { orcTablePolicy } = await import('../../../orc/table-encryption.js');
    const guarded =
      this.metadataLocationGuard !== undefined &&
      (base['format-version'] === 4 || orcTablePolicy(base) !== undefined);
    const expectedMetadataLocation = guarded
      ? table.metadataLocation
      : undefined;
    if (guarded && !expectedMetadataLocation) {
      throw catalogError(
        'INVALID_RESPONSE',
        'Missing committed metadata location',
      );
    }
    const policy = commitStatusPolicy(base);
    const { hasSnapshot, snapshotUpdates, stageSnapshot } =
      await import('../transaction/stage-snapshot.js');
    const prepare = () =>
      stageSnapshot(io, base, parent, changes, write.kms, {
        engine: control?.snapshotEngine,
        snapshotSummary: control?.snapshotSummary,
        transformResolver: control?.transformResolver,
        guarded,
        signal: control?.signal,
        constraintFunctions: control?.constraintFunctions,
        orc: control?.orc,
        validatedWrite: write,
        onTiming: control?.onTiming,
      });
    const receipt = await (control ? control.preparing(prepare) : prepare());
    const { snapshot, staged, keys } = receipt;
    try {
      if (control) {
        await control.committing();
      }
      return await confirmRestCommit(
        () => measureWriteTiming(control?.onTiming, 'commit', () =>
          this.commitTable(
            {
              identifier: id,
              ...(expectedMetadataLocation !== undefined && {
                expectedMetadataLocation,
              }),
              requirements: [
                { type: 'assert-table-uuid', uuid },
                {
                  type: 'assert-ref-snapshot-id',
                  ref: branch,
                  'snapshot-id': parent?.['snapshot-id'] ?? null,
                },
                {
                  type: 'assert-current-schema-id',
                  'current-schema-id': schemaFor(base)['schema-id'],
                },
                {
                  type: 'assert-default-spec-id',
                  'default-spec-id': defaultPartitionSpec(base)['spec-id'],
                },
              ],
              updates: snapshotUpdates(
                base,
                branch,
                receipt,
                changes.stageOnly,
              ),
            },
            { authConfig: table.config },
          )),
        {
          policy,
          refresh: (signal) =>
            this.loadTableMetadata(id, { signal, snapshots: 'all' }),
          matches: (committed) =>
            hasSnapshot(committed, uuid, snapshot, keys, guarded),
          referencesStagedFiles: ({ metadata }) =>
            metadata['table-uuid'] === uuid &&
            !!metadata.snapshots?.some(
              (item) => item['snapshot-id'] === snapshot['snapshot-id'],
            ),
          message:
            'REST catalog response omitted the committed snapshot or its keys',
        },
      );
    } catch (error) {
      if (
        !(error instanceof RestCommitUnknownError) ||
        control?.failedBeforeCommit(error)
      ) {
        await cleanupFiles(io, staged);
      }
      throw error;
    }
  }

  private wireCommit(
    change: TableCommit,
    extensions: readonly Record<string, unknown>[] = [],
  ) {
    const { expectedMetadataLocation, ...commit } = change;
    const requirements: Record<string, unknown>[] = [...commit.requirements];
    if (expectedMetadataLocation !== undefined) {
      const guard = this.metadataLocationGuard;
      if (!guard) {
        throw catalogError(
          'UNSUPPORTED_FEATURE',
          'The REST catalog requires a metadata location guard adapter',
        );
      }
      if (!expectedMetadataLocation.trim()) {
        throw catalogError(
          'INVALID_ARGUMENT',
          'Missing expected metadata location',
        );
      }
      const requirement = object(
        guard(expectedMetadataLocation, change.identifier),
        'metadata location guard',
      );
      if (!string(requirement.type, 'metadata location guard type').trim()) {
        throw catalogError(
          'INVALID_ARGUMENT',
          'Missing metadata location guard type',
        );
      }
      requirements.push(requirement);
    }
    const updates = commit.updates.map((update) => {
      if (update.action !== 'add-schema') {
        return update;
      }
      validateSchema(update.schema);
      return { ...update, schema: wireSchema(update.schema, true) };
    });
    return {
      ...commit,
      ...(expectedMetadataLocation !== undefined && {
        'expected-metadata-location': expectedMetadataLocation,
      }),
      requirements,
      updates: [...updates, ...extensions],
    };
  }

  protected commit(
    path: string,
    body: unknown,
    scope?: RequestScope,
  ): Promise<RestResponse> {
    return this.transport.request('POST', path, {}, body, {
      errorOperation: 'commit',
      ...scope,
      commit: true,
    });
  }

  async commitTable(
    change: TableCommit,
    options: RestTableCommitOptions = {},
  ): Promise<RestTableResponse> {
    return this.commitTableWithUpdates(change, options, []);
  }

  protected async commitTableWithUpdates(
    change: TableCommit,
    options: RestTableCommitOptions,
    extensions: readonly Record<string, unknown>[],
  ): Promise<RestTableResponse> {
    const path = this.table(change.identifier);
    const started = this.metrics.start();
    const response = await this.commit(
      path,
      this.wireCommit(change, extensions),
      options,
    );
    let committed: RestTableResponse;
    try {
      committed = this.tables.parse(change.identifier, response);
    } catch (error) {
      throw restCommitUnknownError(
        'REST catalog returned an invalid commit response',
        error,
      );
    }
    if (started !== undefined) {
      this.metrics.queueCommit(
        change,
        hrtime.bigint() - started,
        committed,
        options,
      );
    }
    return committed;
  }

  async commitTransaction(changes: TableCommit[]): Promise<void> {
    if (!changes.length) {
      throw catalogError(
        'INVALID_ARGUMENT',
        'Choose at least one table change',
      );
    }
    const started = this.metrics.start();
    const wire = changes.map((change) => this.wireCommit(change));
    await this.commit(`v1${this.prefix}/transactions/commit`, {
      'table-changes': wire,
    });
    if (started !== undefined) {
      const duration = hrtime.bigint() - started;
      for (const change of changes) {
        this.metrics.queueCommit(change, duration);
      }
    }
  }
}
