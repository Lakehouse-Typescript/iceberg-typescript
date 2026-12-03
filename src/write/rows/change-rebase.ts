import { mainBranch } from '../../metadata/schema/values.js';
import { ManifestContent } from '../../manifests/wire.js';
import { isDeepStrictEqual } from 'node:util';
import { CommitConflictError } from '../../commit/errors.js';
import type { DeleteOptions } from '../delete/index.js';
import { fieldPath } from '../../metadata/schema/fields.js';
import {
  deleteCouldAffectRewrite,
  liveFiles,
} from '../file-delta/history.js';
import type { LiveFile } from '../file-delta/types.js';
import type { FileIO } from '../../io/files/file-io.js';
import {
  FileContent,
  fileIdentity,
  manifestKey,
  referencedPositionDeletePath,
} from '../../manifests/index.js';
import type { ContentFileDescriptor, ManifestFile }
  from '../../manifests/index.js';
import {
  isUnpartitioned,
  schemaFor,
  selectSnapshot,
  snapshotAncestors,
  partitionSpecsById,
  storedSnapshotRef,
} from '../../metadata/index.js';
import type {
  PartitionSpec,
  Schema,
  Snapshot,
  TableMetadata,
} from '../../metadata/index.js';
import { compareValues, decodeMetricBounds, hasBounds }
  from '../../metrics/bounds-values.js';
import { valueKinds } from '../../predicate/statistics.js';
import { validateRowChangeRetry } from './plan.js';
import { dataPruning } from '../../scan/planning/manifest-pruning.js';
import { loadSnapshotManifests } from '../../manifests/snapshot-manifests.js';
import { partitionKey } from '../../values/index.js';
import type { PreparedChange } from '../index.js';
import type { ContentGroup } from '../types.js';

function possiblySharesKey(
  data: ContentFileDescriptor,
  deletion: ContentFileDescriptor,
  schema: Schema,
) {
  return deletion.equalityIds?.every((id) => {
    const path = fieldPath(schema.fields, id);
    const type = path?.at(-1)?.type;
    if (!path || typeof type !== 'string' || !hasBounds(type)) {
      return true;
    }
    const field = {
      id,
      nullableParent: path.slice(0, -1).some((parent) => !parent.required),
    };
    const floating = type === 'float' || type === 'double';
    const left = valueKinds(data, field, floating);
    const right = valueKinds(deletion, field, floating);
    if ((left.nulls && right.nulls) || (left.nans && right.nans)) {
      return true;
    }
    if (!left.ordinary || !right.ordinary) {
      return false;
    }
    try {
      const [dataLower, dataUpper] = decodeMetricBounds(
        type, data.lowerBounds?.get(id), data.upperBounds?.get(id),
      );
      const [deleteLower, deleteUpper] = decodeMetricBounds(
        type, deletion.lowerBounds?.get(id), deletion.upperBounds?.get(id),
      );
      const separated = (upper: unknown, lower: unknown) =>
        upper !== undefined && lower !== undefined &&
        compareValues(type, upper, lower) < 0;
      return (
        !separated(dataUpper, deleteLower) &&
        !separated(deleteUpper, dataLower)
      );
    } catch {
      // Bounds from an earlier schema may be ambiguous after promotion.
      return true;
    }
  }) ?? true;
}

function fileChanged(
  before: LiveFile | undefined,
  after: LiveFile | undefined,
) {
  return before?.sequence !== after?.sequence ||
    before?.specId !== after?.specId ||
    !isDeepStrictEqual(
      before?.file.deletionVector, after?.file.deletionVector,
    ) ||
    !isDeepStrictEqual(before?.file.columnFiles, after?.file.columnFiles);
}

function equalityDeleteConflict(
  file: ContentFileDescriptor,
  specId: number,
  groups: readonly ContentGroup[],
  schema: Schema,
): boolean {
  return groups.some(({ spec: deleteSpec, files }) =>
    files.some((deletion) =>
      deletion.content === FileContent.EqualityDeletes &&
      (isUnpartitioned(deleteSpec) ||
        (deleteSpec['spec-id'] === specId &&
          partitionKey(deletion.partition) === partitionKey(file.partition))) &&
      possiblySharesKey(file, deletion, schema),
    ),
  );
}

function concurrentFileConflict(input: {
  changed: LiveFile;
  prior: LiveFile | undefined;
  next: LiveFile | undefined;
  key: string;
  removed: ReadonlySet<string>;
  additions: ReadonlySet<string>;
  matches: (entry: LiveFile | undefined) => boolean;
  targets: ReadonlySet<string>;
  equality: readonly ContentGroup[];
  schema: Schema;
  scope: PreparedChange['conflictScope'];
  specs: ReadonlyMap<number, PartitionSpec>;
}): boolean {
  const {
    changed,
    prior,
    next,
    key,
    removed,
    additions,
    matches,
    targets,
    equality,
    schema,
    scope,
    specs,
  } = input;
  const { file, specId } = changed;
  let conflict =
    removed.has(key) || (next !== undefined && additions.has(key)) ||
    matches(prior) || matches(next);
  if (file.content === FileContent.Data) {
    return conflict || targets.has(file.path) || (next !== undefined &&
      equalityDeleteConflict(file, specId, equality, schema));
  }
  const rewriteDataSequenceNumber = scope?.rewriteDataSequenceNumber;
  if (
    file.content === FileContent.EqualityDeletes &&
    scope?.rewriteTargets &&
    rewriteDataSequenceNumber !== undefined
  ) {
    conflict ||= scope.rewriteTargets.some((target) =>
      deleteCouldAffectRewrite(
        changed,
        target,
        specs.get(specId),
        rewriteDataSequenceNumber,
      ),
    );
    return conflict;
  }
  const path = referencedPositionDeletePath(file);
  return conflict || (path ? targets.has(path) : targets.size > 0);
}

async function checkChanges(
  io: FileIO,
  table: TableMetadata,
  before: readonly ManifestFile[],
  after: readonly ManifestFile[],
  plan: PreparedChange,
  signal?: AbortSignal,
): Promise<void> {
  const schema = schemaFor(table);
  const scope = plan.conflictScope;
  const filter = scope?.filter;
  const specs = partitionSpecsById(table);
  const pruning = dataPruning(
    table, schema, filter === true ? undefined : filter, scope?.caseSensitive,
  );
  const matches = (entry: LiveFile | undefined) => {
    if (!entry || filter === undefined) {
      return false;
    }
    const spec = specs.get(entry.specId);
    return !spec || pruning.file(entry.file, spec);
  };
  const targets = new Set(scope?.targets);
  for (const file of plan.removed) {
    if (file.content === FileContent.Data) {
      targets.add(file.path);
    }
  }
  const removed = new Set(plan.removed.map(fileIdentity));
  const additions = new Set(
    plan.groups.flatMap((group) => group.files.map(fileIdentity)),
  );
  const equality = plan.groups.filter(
    (group) => group.content === ManifestContent.Deletes,
  );
  const difference = (
    one: readonly ManifestFile[], other: readonly ManifestFile[],
  ) => {
    const shared = new Set(other.map(manifestKey));
    return one.filter((manifest) => !shared.has(manifestKey(manifest)));
  };
  const [oldFiles, newFiles] = await Promise.all([
    liveFiles(io, table, difference(before, after), specs, signal),
    liveFiles(io, table, difference(after, before), specs, signal),
  ]);
  for (const key of new Set([...oldFiles.keys(), ...newFiles.keys()])) {
    const prior = oldFiles.get(key);
    const next = newFiles.get(key);
    const changed = next ?? prior;
    if (!changed || !fileChanged(prior, next)) {
      continue;
    }
    if (concurrentFileConflict({
      changed,
      prior,
      next,
      key,
      removed,
      additions,
      matches,
      targets,
      equality,
      schema,
      scope,
      specs,
    })) {
      throw new CommitConflictError(
        `Concurrent file change may affect the write: ${changed.file.path}`,
      );
    }
  }
}

export async function rebaseRowChange(
  io: FileIO,
  initial: TableMetadata,
  table: TableMetadata,
  plan: PreparedChange,
  options: DeleteOptions,
  parents?: { from: Snapshot | undefined; head: Snapshot | undefined },
): Promise<PreparedChange> {
  validateRowChangeRetry(initial, table);
  const branch = options.branch ?? mainBranch;
  if (
    branch !== mainBranch && storedSnapshotRef(table, branch)?.type !== 'branch'
  ) {
    throw new CommitConflictError(
      `The target branch ${branch} changed during the write`,
    );
  }
  const from = parents
    ? parents.from : selectSnapshot(initial, { ref: branch });
  const head = parents ? parents.head : selectSnapshot(table, { ref: branch });
  if (from?.['snapshot-id'] === head?.['snapshot-id']) {
    return plan;
  }
  if (!head || plan.conflictScope?.fixedHead) {
    throw new CommitConflictError(
      'The target snapshot changed during the write',
    );
  }
  const snapshots = new Map(
    (table.snapshots ?? []).map((snap) => [snap['snapshot-id'], snap]),
  );
  const ancestors: Snapshot[] = [];
  for (const ancestor of snapshotAncestors(head, snapshots)) {
    ancestors.push(ancestor);
    if (ancestor['snapshot-id'] === from?.['snapshot-id']) {
      break;
    }
  }
  if (from && ancestors.at(-1)?.['snapshot-id'] !== from['snapshot-id']) {
    throw new CommitConflictError(
      'The original snapshot is no longer on the target branch',
    );
  }
  const manifests = (snapshot: Snapshot | undefined) => snapshot
    ? loadSnapshotManifests(io, snapshot, table, options.encryption)
    : Promise.resolve([]);
  let after = await manifests(head);
  const prior = after;
  const transitions = ancestors.length - Number(from !== undefined);
  for (let index = 0; index < transitions; index++) {
    options.signal?.throwIfAborted();
    const before = await manifests(ancestors[index + 1]);
    await checkChanges(io, table, before, after, plan, options.signal);
    after = before;
  }
  const { loaded: _loaded, ...rebased } = plan;
  return { ...rebased, prior };
}
