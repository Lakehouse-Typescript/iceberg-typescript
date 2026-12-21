import { mayHaveAddedOrExistingFiles } from '../../manifests/model.js';
import { ManifestContent } from '../../manifests/wire.js';
import { ENCRYPTION_KEY_ID } from '../../table/properties.js';
import { IcebergError } from '../../errors.js';
import { CommitConflictError } from '../../commit/errors.js';
import type { FileIO } from '../../io/files/file-io.js';
import {
  colocatedDeletionFile,
  EntryStatus,
  FileContent,
  loadManifest,
  manifestKey,
  partitionTypes,
} from '../../manifests/index.js';
import type {
  ContentFileDescriptor,
  LoadedManifest,
  ManifestFile,
} from '../../manifests/index.js';
import {
  partitionSpecsById,
  isUnpartitioned,
  partitionSpecKey,
  requirePartitionSpec,
  schemaFor,
  specsFor,
  transformSourceIds,
} from '../../metadata/index.js';
import type { TableMetadata } from '../../metadata/index.js';
import { assertSchemaFields } from '../../metadata/schema/binding.js';
import { compareValues, decodeSingleValue, hasBounds }
  from '../../metrics/index.js';
import { requiresJavaCompatibleTruncate, validatePartitionWrite }
  from '../../metadata/partitioning/layout.js';
import { sameOrcTablePolicy } from '../../orc/table-encryption.js';
import type { TransformResolver } from '../../partition/runtime-transform.js';
import { changedSourceTypes } from '../../scan/planning/manifest-pruning.js';
import type { SnapshotContent } from '../snapshot/prepare.js';
import {
  ambiguousUuidBounds, isKnownTransform, partitionKey,
} from '../../values/index.js';
import { replacementPartitionGuard } from '../partitions/replacement.js';
import {
  appendSummary,
  defaultPartitionSpec,
  fileIdentity,
  replacementSummary,
} from '../index.js';
import type {
  ContentGroup,
  PreparedAppend,
  ReplacePartitionsOptions,
} from '../index.js';

export type RowWriteOperation = 'append' | 'partition replacement';

export function validateRowChangeRetry(
  initial: TableMetadata,
  refreshed: TableMetadata,
): void {
  if (initial['table-uuid'] !== refreshed['table-uuid']) {
    throw new IcebergError(
      'COMMIT_BASE_REPLACED',
      'Table UUID changed during row change',
    );
  }
  if (initial.location !== refreshed.location) {
    throw new IcebergError(
      'INVALID_OPERATION',
      'Table location changed during row change',
    );
  }
  if (initial['format-version'] !== refreshed['format-version']) {
    throw new CommitConflictError(
      'Table format version changed during row change',
    );
  }
  if (
    schemaFor(initial)['schema-id'] !== schemaFor(refreshed)['schema-id'] ||
    defaultPartitionSpec(initial)['spec-id'] !==
      defaultPartitionSpec(refreshed)['spec-id']
  ) {
    throw new CommitConflictError(
      'Schema or partition spec changed during row change',
    );
  }
  if (
    initial.properties?.[ENCRYPTION_KEY_ID] !==
    refreshed.properties?.[ENCRYPTION_KEY_ID]
  ) {
    throw new CommitConflictError(
      'Table encryption key changed during row change',
    );
  }
  if (!sameOrcTablePolicy(initial, refreshed)) {
    throw new CommitConflictError(
      'ORC table encryption policy changed during row change',
    );
  }
}

/**
 * Plans publication of data files already produced by one row write, including
 * after a commit retry.
 */
export class RowWritePlan {
  private startingFiles: ReadonlySet<string> | undefined;

  constructor(
    private readonly written: PreparedAppend,
    private readonly operation: RowWriteOperation,
    private readonly staging: Record<string, string>,
    private readonly options: ReplacePartitionsOptions,
  ) {}

  validateMetadata(initial: TableMetadata, active: TableMetadata): void {
    if (this.options.expectedSchema) {
      assertSchemaFields(this.options.expectedSchema, schemaFor(active));
    }
    if (active === initial) {
      return;
    }
    if (initial.location !== active.location) {
      throw new IcebergError(
        'INVALID_OPERATION',
        `Table location changed during ${this.operation}`,
      );
    }
    const { schema, spec } = this.written;
    validatePartitionWrite(
      schema, spec, active['format-version'], undefined,
      requiresJavaCompatibleTruncate(active),
    );
    if (this.operation === 'append') {
      const retained = specsFor(active).find(
        (candidate) => candidate['spec-id'] === spec['spec-id'],
      );
      if (
        !retained ||
        partitionSpecKey(retained.fields) !== partitionSpecKey(spec.fields) ||
        retained.fields.some(
          (field, index) =>
            field['field-id'] !== spec.fields[index]?.['field-id'],
        )
      ) {
        throw new IcebergError(
          'INVALID_OPERATION',
          `Original partition spec ${spec['spec-id']
            } is unavailable during append`,
        );
      }
    } else if (
      schemaFor(active)['schema-id'] !== schema['schema-id'] ||
      defaultPartitionSpec(active)['spec-id'] !== spec['spec-id']
    ) {
      throw new IcebergError(
        'INVALID_OPERATION',
        `Schema or partition spec changed during ${this.operation}`,
      );
    }
    if (
      active.properties?.[ENCRYPTION_KEY_ID] !==
      initial.properties?.[ENCRYPTION_KEY_ID]
    ) {
      throw new IcebergError(
        'INVALID_OPERATION',
        `Table encryption key changed during ${this.operation}`,
      );
    }
    if (!sameOrcTablePolicy(initial, active)) {
      throw new IcebergError(
        'INVALID_OPERATION',
        `ORC table encryption policy changed during ${this.operation}`,
      );
    }
  }

  async prepareContent(
    io: FileIO,
    table: TableMetadata,
    prior?: ManifestFile[],
  ): Promise<SnapshotContent | undefined> {
    const { files, spec, schema } = this.written;
    const group: ContentGroup = { content: ManifestContent.Data, files, spec };
    if (this.operation === 'append') {
      // An append can publish files prepared under a previous schema or
      // partition spec.
      if (schema['schema-id'] !== schemaFor(table)['schema-id']) {
        group.historicalLayout = {
          schema,
          types: partitionTypes(schema, spec, this.options.transformResolver),
        };
      }
      return {
        groups: files.length ? [group] : [],
        prior,
        removed: [],
        summary: { ...appendSummary(files), ...this.staging },
      };
    }
    if (this.options.overwriteByRowFilter) {
      const { prepareWrittenFileOverwrite } = await import(
        '../overwrite-files.js'
      );
      const change = await prepareWrittenFileOverwrite(
        io,
        table,
        this.options.overwriteByRowFilter,
        this.written,
        this.options,
      );
      // A retry re-reads the latest table. Rows that another writer added
      // under the filter since the first attempt were never read by this
      // overwrite, so replacing them would drop them silently.
      const targets = new Set(
        (change?.removed ?? []).map((file) => fileIdentity(file)),
      );
      this.startingFiles ??= targets;
      if (
        this.options.conflict !== 'replace-latest' &&
        !sameReplacement(this.startingFiles, targets)
      ) {
        throw new CommitConflictError(
          'Data or deletes changed in the overwritten rows',
        );
      }
      return change
        ? { ...change, summary: { ...change.summary, ...this.staging } }
        : undefined;
    }
    if (!prior) {
      throw new IcebergError(
        'INVALID_OPERATION',
        'Partition replacement requires prior manifests',
      );
    }
    const { removed, watched, loaded } = await partitionReplacement(
      io,
      table,
      prior,
      this.written,
      this.options.transformResolver,
    );
    this.startingFiles ??= watched;
    if (
      this.options.conflict !== 'replace-latest' &&
      !sameReplacement(this.startingFiles, watched)
    ) {
      throw new CommitConflictError(
        'Data or deletes changed in a replaced partition',
      );
    }
    return {
      groups: [group],
      removed,
      loaded,
      prior,
      summary: { ...replacementSummary(files, removed), ...this.staging },
    };
  }
}

function collectReplacedEntries(
  entries: LoadedManifest['entries'],
  matchesPartition: (file: ContentFileDescriptor) => boolean,
  globalDeletes: boolean,
  removed: ContentFileDescriptor[],
  watched: Set<string>,
): void {
  for (const entry of entries) {
    if (entry.status === EntryStatus.Deleted) {
      continue;
    }
    const { file } = entry;
    const matches = matchesPartition(file);
    const vector = colocatedDeletionFile(file);
    if (matches) {
      removed.push(file);
      if (vector) {
        removed.push(vector);
      }
    }
    if (
      matches ||
      (globalDeletes && file.content === FileContent.EqualityDeletes)
    ) {
      watched.add(
        JSON.stringify([
          fileIdentity(file),
          entry.dataSequenceNumber?.toString(),
          entry.fileSequenceNumber?.toString(),
        ]),
      );
      if (vector) {
        watched.add(fileIdentity(vector));
      }
    }
  }
}

async function partitionReplacement(
  io: FileIO,
  table: TableMetadata,
  manifests: ManifestFile[],
  prepared: PreparedAppend,
  transformResolver?: TransformResolver,
) {
  const specId = prepared.spec['spec-id'];
  const specKey = partitionSpecKey(prepared.spec.fields);
  const replaceAll = isUnpartitioned(prepared.spec);
  const targets = new Map(
    prepared.files.map((file) => [
      partitionKey(file.partition),
      file.partition,
    ]),
  );
  const guard = replacementPartitionGuard(prepared);
  const specs = partitionSpecsById(table);
  let mightReplace: ReturnType<typeof partitionSummaryFilter> | undefined;
  const removed: ContentFileDescriptor[] = [];
  const watched = new Set<string>();
  const loaded = new Map<string, LoadedManifest>();
  for (const manifest of manifests) {
    if (!mayHaveAddedOrExistingFiles(manifest)) {
      continue;
    }
    const spec = requirePartitionSpec(specs, manifest.partitionSpecId);
    // Older writers could store the same definition under more than one spec
    // ID.
    const matchSpec =
      replaceAll ||
      manifest.partitionSpecId === specId ||
      partitionSpecKey(spec.fields) === specKey;
    const globalDeletes =
      manifest.content === ManifestContent.Deletes && isUnpartitioned(spec);
    if (!matchSpec && !globalDeletes) {
      continue;
    }
    if (
      !replaceAll &&
      !globalDeletes &&
      manifest.partitions?.length === prepared.spec.fields.length
    ) {
      mightReplace ??= partitionSummaryFilter(
        table,
        prepared,
        [...targets.values()],
        transformResolver,
        guard?.fields,
      );
      if (!mightReplace(manifest.partitions)) {
        continue;
      }
    }
    const content = await loadManifest(io, manifest, spec, table);
    loaded.set(manifestKey(manifest), content);
    collectReplacedEntries(
      content.entries,
      (file) => {
        if (matchSpec) {
          guard?.check(file);
        }
        return replaceAll ||
          (matchSpec && targets.has(partitionKey(file.partition)));
      },
      globalDeletes,
      removed,
      watched,
    );
  }
  return { removed, watched, loaded };
}

function partitionSummaryFilter(
  table: TableMetadata,
  { schema, spec }: PreparedAppend,
  targets: readonly ContentFileDescriptor['partition'][],
  transformResolver?: TransformResolver,
  ignoreFields?: ReadonlySet<string>,
) {
  const types = partitionTypes(schema, spec, transformResolver);
  const changed = changedSourceTypes(table, schema);
  const fields = spec.fields.flatMap((field, index) => {
    const type = types.get(field.name);
    return type &&
      hasBounds(type) &&
      isKnownTransform(field.transform) &&
      field.transform !== 'void' &&
      !ignoreFields?.has(field.name) &&
      !transformSourceIds(field).some((id) => changed.has(id))
      ? [{ index, name: field.name, type }]
      : [];
  });
  return (summaries: NonNullable<ManifestFile['partitions']>): boolean => {
    const excludes = fields.flatMap(({ index, name, type }) => {
      const summary = summaries[index];
      if (!summary) {
        return [];
      }
      const { containsNull, containsNaN, lowerBound, upperBound } = summary;
      if (
        (lowerBound === null) !== (upperBound === null) ||
        (lowerBound === null && !containsNull && containsNaN !== true) ||
        (type === 'uuid' && ambiguousUuidBounds(lowerBound, upperBound))
      ) {
        return [];
      }
      try {
        const lower =
          lowerBound === null ? undefined : decodeSingleValue(type, lowerBound);
        const upper =
          upperBound === null ? undefined : decodeSingleValue(type, upperBound);
        if (
          Number.isNaN(lower) ||
          Number.isNaN(upper) ||
          (lower !== undefined &&
            upper !== undefined &&
            compareValues(type, lower, upper) > 0)
        ) {
          return [];
        }
        return [
          (partition: ContentFileDescriptor['partition']) => {
            const value = partition[name];
            if (value === undefined) {
              return false;
            }
            if (value === null) {
              return !containsNull;
            }
            if (Number.isNaN(value)) {
              return containsNaN === false;
            }
            return (
              (lower !== undefined && compareValues(type, value, lower) < 0) ||
              (upper !== undefined && compareValues(type, value, upper) > 0)
            );
          },
        ];
      } catch {
        return [];
      }
    });
    return targets.some((partition) =>
      excludes.every((excludesPartition) => !excludesPartition(partition)),
    );
  };
}

function sameReplacement(
  before: ReadonlySet<string>,
  after: ReadonlySet<string>,
): boolean {
  return (
    before.size === after.size &&
    [...before].every((identity) => after.has(identity))
  );
}
