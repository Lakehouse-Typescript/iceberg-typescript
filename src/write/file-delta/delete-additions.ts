import { ManifestContent } from '../../manifests/wire.js';
import { IcebergError } from '../../errors.js';
import type { FileIO } from '../../io/files/file-io.js';
import {
  FileContent, historicalPartitionLayoutKey,
} from '../../manifests/model.js';
import { hasPartitionSources } from '../../manifests/index.js';
import type {
  ContentFileDescriptor, HistoricalPartitionLayout,
} from '../../manifests/index.js';
import { asLong, mainBranch, schemaFor, usesV4RootManifests }
  from '../../metadata/index.js';
import type { PartitionSpec, TableMetadata } from '../../metadata/index.js';
import { defaultPartitionSpec } from '../index.js';
import type { ContentGroup } from '../index.js';
import { dataFileLocation, resolveFileLocation } from '../append/locations.js';
import { deleteDescriptor, importedDeletePartition }
  from './delete-descriptor.js';
import { historicalEqualityPartition } from '../delete/equality-partition.js';
import {
  placeDeletionVector,
  retireReplacedPositionDeletes,
  validatePositionTargets,
} from './delete-targets.js';
import type { DeleteTargets } from './delete-targets.js';
import type {
  DeleteFileDescriptor,
  LiveFile,
  RewriteFilesOptions,
} from './types.js';

interface DeleteAppendPlan {
  rewrite: boolean;
  specs: ReadonlyMap<number, PartitionSpec>;
  live: ReadonlyMap<string, LiveFile>;
  data: ReadonlyMap<string, LiveFile>;
  removed: Map<string, ContentFileDescriptor>;
  newFiles: ReadonlySet<ContentFileDescriptor>;
  signal: AbortSignal | undefined;
}

async function importedLocation(
  io: FileIO, file: ContentFileDescriptor,
): Promise<string> {
  return (await resolveFileLocation(io, dataFileLocation(file.path))).key;
}

async function liveFileLocations(
  io: FileIO, plan: DeleteAppendPlan,
): Promise<Map<string, Set<bigint | null>>> {
  const locations = new Map<string, Set<bigint | null>>();
  const add = async (file: ContentFileDescriptor): Promise<void> => {
    const key = await importedLocation(io, file);
    const offsets = locations.get(key) ?? new Set<bigint | null>();
    offsets.add(file.contentOffset ?? null);
    locations.set(key, offsets);
  };
  for (const { file } of plan.live.values()) {
    plan.signal?.throwIfAborted();
    await add(file);
  }
  for (const file of plan.newFiles) {
    await add(file);
  }
  return locations;
}

export async function appendDeleteFiles(
  io: FileIO,
  table: TableMetadata,
  inputs: readonly DeleteFileDescriptor[],
  options: RewriteFilesOptions,
  plan: DeleteAppendPlan,
) {
  const deleteGroups = new Map<string, ContentGroup>();
  const nativeV4 = usesV4RootManifests(table);
  const { specs, live, data, removed, newFiles, signal } = plan;
  const vectors = new Set<string>();
  const coveredVectors = new Set<string>();
  const locations = inputs.length
    ? await liveFileLocations(io, plan)
    : new Map<string, Set<bigint | null>>();
  const addedDeletes: ContentFileDescriptor[] = [];
  const equalityLayouts = new Map<number, HistoricalPartitionLayout>();
  const targets: DeleteTargets = {
    live, data, removed, newFiles, vectors, nativeV4, signal,
    replacedPositionDeletes: new Map<string, LiveFile>(),
    coveredVectors,
  };
  for (const input of inputs) {
    signal?.throwIfAborted();
    const specId = input.specId ?? defaultPartitionSpec(table)['spec-id'];
    const spec = specs.get(specId);
    if (!spec) {
      throw new IcebergError(
        'INVALID_METADATA',
        `Unknown delete partition spec ${specId}`,
      );
    }
    const file = await deleteDescriptor(io, table, input, options);
    const key = await importedLocation(io, file);
    const offset = file.contentOffset ?? null;
    const offsets = locations.get(key);
    if (
      offsets && (offset === null || offsets.has(null) || offsets.has(offset))
    ) {
      throw new IcebergError(
        'INVALID_OPERATION',
        `Delete file is already live or repeated: ${file.path}`,
      );
    }
    locations.set(key, (offsets ?? new Set<bigint | null>()).add(offset));
    const deleteSequence = appendedDeleteSequence(
      table, input, file, specId, plan, nativeV4,
    );
    const historicalLayout =
      file.content === FileContent.PositionDeletes && file.format !== 'PUFFIN'
        ? await validatePositionTargets(
            io, table, file, spec, deleteSequence, options, data,
          )
        : await importedDeleteLayout(
            io, table, file, spec, options, equalityLayouts,
          );
    addedDeletes.push(file);
    if (file.format === 'PUFFIN' && await placeDeletionVector(
      io, table, file, specId, deleteSequence, options, targets,
    )) {
      continue;
    }
    const groupKey = JSON.stringify([
      specId, deleteSequence?.toString(),
      historicalPartitionLayoutKey(historicalLayout),
    ]);
    const group = deleteGroups.get(groupKey) ?? {
      content: ManifestContent.Deletes,
      spec,
      files: [],
      ...(historicalLayout && { historicalLayout }),
      ...(deleteSequence !== undefined && {
        dataSequenceNumber: deleteSequence,
      }),
    };
    group.files.push(file);
    deleteGroups.set(groupKey, group);
  }
  await retireReplacedPositionDeletes(io, options, targets);
  return { deleteGroups, vectors, addedDeletes, coveredVectors };
}

async function importedDeleteLayout(
  io: FileIO,
  table: TableMetadata,
  file: ContentFileDescriptor,
  spec: PartitionSpec,
  options: RewriteFilesOptions,
  equalityLayouts: Map<number, HistoricalPartitionLayout>,
): Promise<HistoricalPartitionLayout | undefined> {
  const specId = spec['spec-id'];
  let layout = equalityLayouts.get(specId);
  if (
    file.content === FileContent.EqualityDeletes && !layout &&
    !hasPartitionSources(schemaFor(table), spec)
  ) {
    ({ layout } = await historicalEqualityPartition(
      io, table, spec, options.branch ?? mainBranch, options,
    ));
    equalityLayouts.set(specId, layout);
  }
  file.partition = importedDeletePartition(
    table, spec, file.partition, options, layout,
  );
  return layout;
}

function appendedDeleteSequence(
  table: TableMetadata,
  input: DeleteFileDescriptor,
  file: ContentFileDescriptor,
  specId: number,
  { rewrite, live, removed }: DeleteAppendPlan,
  nativeV4: boolean,
): bigint | undefined {
  let deleteSequence =
    input.dataSequenceNumber === undefined
      ? undefined
      : asLong(input.dataSequenceNumber, 'delete data sequence');
  if (deleteSequence === undefined && rewrite) {
    const matches = new Set(
      [...removed.keys()].flatMap((key) => {
        const old = live.get(key);
        return old?.specId === specId && old.file.content === file.content
          ? [old.sequence]
          : [];
      }),
    );
    if (matches.size === 1) {
      [deleteSequence] = matches;
    } else if (file.content === FileContent.EqualityDeletes) {
      throw new IcebergError(
        'INVALID_ARGUMENT',
        'Specify the data sequence for rewritten equality deletes',
      );
    }
  }
  if (
    deleteSequence !== undefined &&
    (deleteSequence < 0n ||
      deleteSequence > (table['last-sequence-number'] ?? 0n) + 1n ||
      (nativeV4 &&
        input.format === 'PUFFIN' &&
        input.dataSequenceNumber !== undefined))
  ) {
    throw new IcebergError(
      'INVALID_ARGUMENT',
      'Invalid delete data sequence',
    );
  }
  return deleteSequence;
}
