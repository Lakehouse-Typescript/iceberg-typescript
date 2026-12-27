import type { PositionSet } from '../../deletes/position-set.js';
import { requiredValue } from '../../required-value.js';
import { mainBranch } from '../../metadata/schema/values.js';
import { randomUUID } from 'node:crypto';
import {
  dataLocation,
  partitionDirectory,
} from '../../io/locations/data-location.js';
import { validateDeletionVectorPositions }
  from '../../deletes/deletion-vector.js';
import { writeDeletionVectorPuffin }
  from '../../deletes/write-vector-puffin.js';
import { sealFile, type EncryptionWriter } from '../../encryption/index.js';
import { IcebergError } from '../../errors.js';
import type { WritableFileIO } from '../../io/files/file-io.js';
import { ManifestContent } from '../../manifests/wire.js';
import {
  FileContent,
  historicalPartitionLayoutKey,
  type ContentFileDescriptor,
  type HistoricalPartitionLayout,
} from '../../manifests/index.js';
import { retainedMetadataPath } from '../../metadata/location.js';
import { partitionSpecsById, usesV4RootManifests }
  from '../../metadata/partitioning/layout.js';
import type { TableMetadata } from '../../metadata/index.js';
import { puffinTableWriteLimits } from '../../puffin/index.js';
import type { TransformResolver } from '../../partition/runtime-transform.js';
import { readVectorGroup } from '../../scan/delete-files/vectors.js';
import { readPositionDeleteEntries }
  from '../../scan/delete-files/positions.js';
import { planFiles } from '../../scan/planning/file-plans.js';
import type { FileScanTask, PlannedFile } from '../../scan/planning/index.js';
import { isKnownTransform } from '../../values/index.js';
import {
  maxPendingLocalWriteBytes,
  schemaForPartitionSpec,
  type ContentGroup,
  type PreparedChange,
} from '../index.js';
import { positionDeleteSpec } from './partition.js';
import { positionDeleteSummary } from './summary.js';
import type { DeleteOptions, Positions, RowDeleteOptions } from './types.js';

interface DeletionVectorTarget {
  task: PlannedFile;
  values: PositionSet;
  dataSequenceNumber?: bigint;
}

export async function prepareDeletionVectors(
  io: WritableFileIO,
  table: TableMetadata,
  tableLocation: string,
  positions: ReadonlyMap<string, DeletionVectorTarget>,
  removed: ContentFileDescriptor[],
  options: {
    operation: 'delete' | 'replace';
    encryption: EncryptionWriter | undefined;
    signal: AbortSignal | undefined;
    historicalLayouts?:
      ReadonlyMap<string, HistoricalPartitionLayout> | undefined;
    stageLocalFile?: boolean | undefined;
    transformResolver?: TransformResolver | undefined;
  },
): Promise<PreparedChange> {
  if (!positions.size) {
    return {
      groups: [],
      removed,
      created: [],
      summary: {
        operation: options.operation,
        ...positionDeleteSummary([], removed),
      },
    };
  }
  const vectors = Array.from(
    positions,
    ([path, { values, task, dataSequenceNumber }]) => ({
      path,
      positions: values,
      task,
      dataSequenceNumber,
    }),
  );
  const { bytes: plaintext, blobs } = writeDeletionVectorPuffin(
    usesV4RootManifests(table)
      ? vectors.map(({ path, positions }) => ({
          path: retainedMetadataPath(table.location, path),
          positions,
        }))
      : vectors,
    puffinTableWriteLimits(table.properties),
  );
  const { bytes, keyMetadata } = sealFile(plaintext, options.encryption);
  const target = dataLocation(table, tableLocation)(`${randomUUID()}.puffin`);
  const specs = partitionSpecsById(table);
  const groups = new Map<string, ContentGroup>();
  for (const [index, blob] of blobs.entries()) {
    const vector = requiredValue(
      vectors[index],
      "prepareDeletionVectors vectors element",
    );
    const { path, task, dataSequenceNumber } = vector;
    const spec = positionDeleteSpec(
      specs,
      task.specId,
      options.transformResolver,
    );
    const historicalLayout = options.historicalLayouts?.get(path);
    if (
      table['format-version'] === 4 &&
      spec.fields.some((field) => !isKnownTransform(field.transform))
    ) {
      partitionDirectory(
        historicalLayout?.schema ?? schemaForPartitionSpec(table, spec),
        spec,
        options.transformResolver,
      );
    }
    const key = JSON.stringify([
      task.specId,
      dataSequenceNumber?.toString(),
      historicalPartitionLayoutKey(historicalLayout),
    ]);
    const group = groups.get(key) ?? {
      content: ManifestContent.Deletes,
      files: [],
      spec,
      ...(historicalLayout && { historicalLayout }),
      ...(dataSequenceNumber !== undefined && { dataSequenceNumber }),
    };
    group.files.push({
      path: target,
      format: 'PUFFIN',
      content: FileContent.PositionDeletes,
      partition: task.file.partition,
      recordCount: blob.cardinality,
      fileSize: BigInt(bytes.length),
      referencedDataFile: path,
      keyMetadata,
      contentOffset: blob.offset,
      contentSize: blob.length,
    });
    groups.set(key, group);
  }
  const content = [...groups.values()];
  const summary = {
    operation: options.operation,
    ...positionDeleteSummary(
      content.flatMap((group) => group.files),
      removed,
    ),
  };
  if (options.stageLocalFile && bytes.byteLength <= maxPendingLocalWriteBytes) {
    return {
      groups: content,
      removed,
      created: [],
      summary,
      stagedFile: { path: target, bytes },
    };
  }
  await io.write(target, bytes, options.signal);
  return { groups: content, removed, created: [target], summary };
}

interface LegacyPositionFile {
  file: ContentFileDescriptor;
  paths: Set<string>;
  migrated: Set<string>;
}

async function readLegacyPositionFile(
  io: WritableFileIO,
  file: ContentFileDescriptor,
  positions: Positions,
  options: RowDeleteOptions,
): Promise<LegacyPositionFile> {
  const index: LegacyPositionFile = {
    file,
    paths: new Set<string>(),
    migrated: new Set<string>(),
  };
  let last: string | undefined;
  let values: PositionSet | undefined;
  for await (const [path, position] of readPositionDeleteEntries(
    io, file, options.encryption, options.orc, { signal: options.signal },
  )) {
    if (path !== last) {
      index.paths.add(path);
      const target = positions.get(path);
      values = target?.task.deletes.some((item) => item.file.path === file.path)
        ? target.values
        : undefined;
      if (values) {
        index.migrated.add(path);
      }
      last = path;
    }
    values?.add(position);
  }
  return index;
}

interface PreviousVector {
  file: ContentFileDescriptor;
  recordCount: bigint;
  values: PositionSet;
}

export async function migratePositionDeletes(
  io: WritableFileIO,
  table: TableMetadata,
  positions: Positions,
  options: RowDeleteOptions,
): Promise<ContentFileDescriptor[]> {
  const removed: ContentFileDescriptor[] = [];
  const previous = new Map<string, LegacyPositionFile>();
  const groups = new Map<string, PreviousVector[]>();
  for (const { task, values } of positions.values()) {
    for (const { file } of task.deletes) {
      options.signal?.throwIfAborted();
      if (file.format === 'PUFFIN') {
        const group = groups.get(file.path) ?? [];
        group.push({ file, recordCount: task.file.recordCount, values });
        groups.set(file.path, group);
        removed.push(file);
      } else if (
        file.content === FileContent.PositionDeletes && !previous.has(file.path)
      ) {
        previous.set(
          file.path, await readLegacyPositionFile(io, file, positions, options),
        );
      }
    }
  }
  for (const group of groups.values()) {
    await readVectorGroup(
      io,
      group,
      options.signal,
      ({ recordCount, values }, vector) => {
        validateDeletionVectorPositions(vector, recordCount);
        for (const position of vector.positions()) {
          values.add(position);
        }
      },
    );
  }
  for (const [path, { task, values }] of positions) {
    if (values.max >= task.file.recordCount) {
      throw new IcebergError(
        'INVALID_ARGUMENT',
        `Invalid position ${values.max} in ${path}`,
      );
    }
  }
  for (const file of await retiredPositionDeletes(
    io, table, previous.values(), options,
  )) {
    removed.push(file);
  }
  return removed;
}

async function retiredPositionDeletes(
  io: WritableFileIO,
  table: TableMetadata,
  files: Iterable<LegacyPositionFile, unknown, unknown>,
  options: DeleteOptions,
): Promise<ContentFileDescriptor[]> {
  const retired: ContentFileDescriptor[] = [];
  let live: Map<string, FileScanTask> | undefined;
  for (const { file, paths, migrated } of files) {
    if (!migrated.size) {
      continue;
    }
    if (migrated.size === paths.size) {
      retired.push(file);
      continue;
    }
    const liveFiles = (live ??= new Map(
      (
        await planFiles(io, table, {
          ref: options.branch ?? mainBranch,
          encryption: options.encryption,
        })
      ).map((task) => [task.file.path, task]),
    ));
    // Planning omits legacy deletes for data files already covered by a vector.
    let remaining = false;
    for (const path of paths) {
      if (
        !migrated.has(path) &&
        liveFiles.get(path)?.deletes.some(
          (entry) => entry.file.path === file.path,
        )
      ) {
        remaining = true;
        break;
      }
    }
    if (!remaining) {
      retired.push(file);
    }
  }
  return retired;
}
