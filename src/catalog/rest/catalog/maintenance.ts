import { snapshotSchemaGuard } from '../../../write/guards.js';
import { requiredValue } from '../../../required-value.js';
import { assertNoReadRestrictions } from './restriction-shape.js';
import {
  mainBranch,
  nextMetadataTimestamp,
} from '../../../metadata/schema/values.js';
import { catalogError } from '../../errors.js';
import { isDeepStrictEqual } from 'node:util';
import type { TableIdentifier } from '../../types.js';
import {
  commitRetryPolicy,
  metadataCommitRetryPolicy,
  noCommitRetry,
} from '../../../commit/retry.js';
import { commitStatusPolicy } from '../../../commit/status.js';
import type {
  ValidateConstraintsOptions,
} from '../../../write/constraint-validation.js';
import { planConstraintEdits } from '../../../metadata/schema/constraints.js';
import type {
  Constraint,
  ConstraintEdit,
} from '../../../metadata/schema/constraints.js';
import type {
  CompactOptions,
  CompactionBatch,
  CompactionPlan,
  CompactionPlanOptions,
} from '../../../maintenance/compaction/index.js';
import type {
  RewritePositionDeleteFilesOptions,
} from '../../../maintenance/deletes/position-rewrite.js';
import type { ConvertEqualityDeletesOptions }
  from '../../../maintenance/deletes/equality-conversion.js';
import type {
  FileMetricsRepairReport, FileMetricsRepairResult, RepairFileMetricsOptions,
} from '../../../maintenance/files/repair-metrics.js';
import {
  array,
  object,
  parseIcebergJson,
  string,
  stringifyIcebergJson,
} from '../../../metadata/index.js';
import { confirmRestCommit } from '../errors.js';
import { assertClientPlanning } from '../scan/planning-mode.js';
import type { RestTableResponse } from '../types.js';
import type {
  RewriteManifestsOptions,
} from '../../../maintenance/manifests/rewrite.js';
import type { DeleteOptions } from '../../../write/delete/index.js';
import { WriteControl } from '../../../write/control.js';
import { CatalogRowUpdates } from './row-updates.js';
import { snapshotWriteAttempt, writableRestStorage } from './publication.js';

function canonicalConstraints(
  constraints: readonly Constraint[] = [],
): unknown {
  return parseIcebergJson(
    stringifyIcebergJson(
      constraints.toSorted(
        (left, right) => left['constraint-id'] - right['constraint-id'],
      ),
    ),
  );
}

export abstract class CatalogMaintenance extends CatalogRowUpdates {
  async updateConstraints(
    id: TableIdentifier,
    edits: readonly ConstraintEdit[],
  ): Promise<RestTableResponse> {
    const encode = this.constraintUpdates;
    if (!encode || !this.metadataLocationGuard) {
      throw catalogError(
        'UNSUPPORTED_FEATURE',
        'REST constraint edits require a constraint update adapter and ' +
          'metadata location guard',
      );
    }
    const changes = structuredClone(edits);
    const initial = await this.loadTableMetadata(id);
    const uuid = initial.metadata['table-uuid'];
    if (!uuid) {
      throw catalogError(
        'INVALID_METADATA',
        'REST constraint edits require a table UUID',
      );
    }
    return this.retrySnapshotPublication(
      id,
      initial,
      metadataCommitRetryPolicy(initial.metadata),
      async (current) => {
        const { metadata } = current;
        if (metadata['table-uuid'] !== uuid) {
          throw catalogError(
            'COMMIT_BASE_REPLACED',
            'Table UUID changed during constraint edits',
          );
        }
        const next = planConstraintEdits(
          metadata,
          changes,
          nextMetadataTimestamp(metadata['last-updated-ms']),
        );
        if (!next) {
          return;
        }
        if (!current.metadataLocation) {
          throw catalogError(
            'INVALID_RESPONSE',
            'Missing committed metadata location',
          );
        }
        const constraints = requiredValue(
          next.constraints,
          "updateConstraints next.constraints value",
        );
        const lastConstraintId = requiredValue(
          next['last-constraint-id'],
          "updateConstraints next element",
        );
        const wire = array(
          encode({
            identifier: structuredClone(id),
            previous: structuredClone(metadata.constraints ?? []),
            constraints: structuredClone(constraints),
            lastConstraintId,
          }),
          'constraint update actions',
        ).map((value) => {
          const update = object(value, 'constraint update action');
          if (!string(update.action, 'constraint update action name').trim()) {
            throw catalogError(
              'INVALID_ARGUMENT',
              'Missing constraint update action name',
            );
          }
          return update;
        });
        if (!wire.length) {
          throw catalogError(
            'INVALID_ARGUMENT',
            'The REST constraint update adapter did not encode any changes',
          );
        }
        return {
          wire,
          constraints: canonicalConstraints(constraints),
          lastConstraintId,
          expectedMetadataLocation: current.metadataLocation,
        };
      },
      async (current, next) => {
        if (!next) {
          return current;
        }
        return confirmRestCommit(
          () =>
            this.commitTableWithUpdates(
              {
                identifier: id,
                expectedMetadataLocation: next.expectedMetadataLocation,
                requirements: [{ type: 'assert-table-uuid', uuid }],
                updates: [],
              },
              { authConfig: current.config },
              next.wire,
            ),
          {
            policy: commitStatusPolicy(current.metadata),
            refresh: (signal) => this.loadTableMetadata(id, { signal }),
            matches: ({ metadata }) =>
              metadata['table-uuid'] === uuid &&
              metadata['last-constraint-id'] === next.lastConstraintId &&
              isDeepStrictEqual(
              canonicalConstraints(metadata.constraints),
                next.constraints,
              ),
            message: 'REST catalog response omitted the committed constraints',
          },
        );
      },
    );
  }

  async validateConstraints(
    id: TableIdentifier,
    options: ValidateConstraintsOptions = {},
  ): Promise<RestTableResponse> {
    const settings = {
      ...options,
      ...(options.names && { names: options.names.slice() }),
    };
    const control = new WriteControl(settings);
    if (!this.metadataLocationGuard) {
      throw catalogError(
        'UNSUPPORTED_FEATURE',
        'REST constraint validation requires a metadata location guard',
      );
    }
    const table = await this.loadTableMetadata(id, { signal: control.signal });
    const uuid = table.metadata['table-uuid'];
    const branch = settings.branch ?? mainBranch;
    const waitForRetry =
      settings.retries === undefined
        ? noCommitRetry
        : commitRetryPolicy(table.metadata, settings);
    const { prepareConstraintValidation } =
      await import('../../../write/constraint-validation.js');
    return this.retrySnapshotPublication(
      id,
      table,
      waitForRetry,
      async (current) => {
        if (current.metadata['table-uuid'] !== uuid) {
          throw catalogError(
            'COMMIT_BASE_REPLACED',
            'Table UUID changed during constraint validation',
          );
        }
        assertClientPlanning(current);
        const { parent, write } = snapshotWriteAttempt(
          current,
          branch,
          settings.encryption,
          true,
        );
        const storage = writableRestStorage(
          await this.tables.fileIO(this.table(id), current),
          'REST constraint validation requires writable file I/O',
        );
        const io = control.fileIO(storage);
        const content = await control.preparing(() =>
          prepareConstraintValidation(io, current.metadata, settings),
        );
        return content && { io, parent, content, write };
      },
      (current, prepared) =>
        prepared
          ? this.publishSnapshot(
              id,
              current,
              prepared.parent,
              branch,
              prepared.io,
              prepared.content,
              prepared.write,
              control,
            )
          : Promise.resolve(current),
      control,
    );
  }

  async planCompaction(
    id: TableIdentifier,
    options: CompactionPlanOptions = {},
  ): Promise<CompactionPlan> {
    const scope = options.signal ? { signal: options.signal } : {};
    const table = await this.loadTableMetadata(id, scope);
    assertClientPlanning(table);
    assertNoReadRestrictions(table);
    const { planCompaction } = await import(
      '../../../maintenance/compaction/index.js'
    );
    return planCompaction(
      await this.tables.fileIO(this.table(id), table, scope),
      table.metadata,
      options,
      table.metadataLocation,
    );
  }

  async compact(
    id: TableIdentifier,
    options: CompactOptions = {},
  ): Promise<RestTableResponse> {
    const settings = snapshotSchemaGuard(options);
    const { commitPartialCompaction, prepareCompaction } =
      await import('../../../maintenance/compaction/index.js');
    const apply = (settings: CompactOptions, batch?: CompactionBatch) =>
      this.applyRowChange(
        id,
        settings,
        (io, base, root) =>
          prepareCompaction(io, base, root, settings, false, batch),
        settings.retries,
        settings.expectedSnapshotId === undefined &&
          settings.partialProgress === undefined,
      );
    if (settings.partialProgress === undefined) {
      return apply(settings);
    }
    return (
      (await commitPartialCompaction<RestTableResponse>(
        settings,
        () => this.planCompaction(id, settings),
        (options, batch) => apply(options, batch),
      )) ?? this.loadTableMetadata(id, { signal: settings.signal })
    );
  }

  async rewritePositionDeleteFiles(
    id: TableIdentifier,
    options: RewritePositionDeleteFilesOptions = {},
  ): Promise<RestTableResponse> {
    const settings = { ...options };
    const { preparePositionDeleteRewrite } =
      await import('../../../maintenance/deletes/position-rewrite.js');
    return this.applyRowChange(
      id,
      settings,
      (io, base, root) =>
        preparePositionDeleteRewrite(io, base, root, settings),
      settings.retries,
    );
  }

  async convertEqualityDeletes(
    id: TableIdentifier,
    options: ConvertEqualityDeletesOptions = {},
  ): Promise<RestTableResponse> {
    const settings = { ...options, ...(options.paths && {
      paths: [...options.paths],
    }) };
    const { prepareEqualityDeleteConversion } =
      await import('../../../maintenance/deletes/equality-conversion.js');
    return this.applyRowChange(
      id,
      settings,
      (io, base, root) =>
        prepareEqualityDeleteConversion(io, base, root, settings),
      settings.retries,
    );
  }

  async repairFileMetrics(
    id: TableIdentifier,
    options: RepairFileMetricsOptions = {},
  ): Promise<FileMetricsRepairResult<RestTableResponse>> {
    const settings = { ...options };
    const { fileMetricsRepairSnapshot, planFileMetricsRepair } =
      await import('../../../maintenance/files/repair-metrics.js');
    if (settings.dryRun !== false) {
      const scope = { signal: settings.signal };
      const table = await this.loadTableMetadata(id, scope);
      assertClientPlanning(table);
      assertNoReadRestrictions(table);
      const io = await this.tables.fileIO(this.table(id), table, scope);
      const parent = fileMetricsRepairSnapshot(table.metadata, settings);
      const { report } = await planFileMetricsRepair(
        io, table.metadata, parent, settings,
      );
      return { ...report, table };
    }
    let report: FileMetricsRepairReport | undefined;
    const table = await this.applyRowChange(id, settings, async (io, base) => {
      const parent = fileMetricsRepairSnapshot(base, settings);
      const plan = await planFileMetricsRepair(io, base, parent, settings);
      report = plan.report;
      return plan.change;
    }, settings.retries);
    return { ...requiredValue(
      report,
      "repairFileMetrics report value",
    ), table };
  }

  async rewriteManifests(
    id: TableIdentifier,
    options: RewriteManifestsOptions = {},
  ): Promise<RestTableResponse> {
    const settings = { ...options };
    const control = new WriteControl(settings);
    const table = await this.loadTableForWrite(id, { signal: control.signal });
    const uuid = table.metadata['table-uuid'];
    const waitForRetry = commitRetryPolicy(table.metadata, settings);
    const branch = settings.branch ?? mainBranch;
    const { planManifestRewrite } =
      await import('../../../maintenance/manifests/rewrite.js');
    return this.retrySnapshotPublication(
      id,
      table,
      waitForRetry,
      async (current) => {
        const { metadata } = current;
        if (metadata['table-uuid'] !== uuid) {
          throw catalogError(
            'COMMIT_BASE_REPLACED',
            'Table UUID changed during manifest rewrite',
          );
        }
        const { parent, write } = snapshotWriteAttempt(
          current,
          branch,
          settings.encryption,
          this.metadataLocationGuard !== undefined,
        );
        const storage = writableRestStorage(
          await this.tables.fileIO(this.table(id), current),
          'REST manifest rewrites require writable file I/O',
        );
        const io = control.fileIO(storage);
        const rewrite = await planManifestRewrite(
          io,
          metadata,
          parent,
          settings,
        );
        control.signal?.throwIfAborted();
        return rewrite && { parent, io, rewrite, write };
      },
      async (current, prepared) =>
        prepared
          ? this.publishSnapshot(
              id,
              current,
              prepared.parent,
              branch,
              prepared.io,
              {
                groups: [],
                removed: [],
                summary: prepared.rewrite.summary,
                rewrite: prepared.rewrite,
              },
              prepared.write,
              control,
            )
          : current,
      control,
      undefined,
      { resolveSpecs: true },
    );
  }

  async finalizeV4Upgrade(
    id: TableIdentifier,
    options: DeleteOptions = {},
  ): Promise<RestTableResponse> {
    const settings = { ...options };
    if (!this.metadataLocationGuard) {
      throw catalogError(
        'UNSUPPORTED_FEATURE',
        'REST v4 finalization requires a metadata location guard',
      );
    }
    return this.transaction(
      id,
      (transaction) => transaction.finalizeV4Upgrade(settings),
      settings,
    );
  }
}
