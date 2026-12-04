import { parseAvroHeader } from '../avro/container/header.js';
import { IcebergError } from '../errors.js';
import {
  openRangeFile,
  readWholeFile,
  withReadSignal,
  type FileIO,
} from '../io/files/file-io.js';
import { withReadBudget } from '../io/read/budget.js';
import type { ReadLimits } from '../io/read/limits.js';
import { parseIcebergJson } from '../metadata/json.js';
import {
  checkPartitionSpecs, legacyPartitionFieldsKey, specsFor,
} from '../metadata/partitioning/layout.js';
import { selectSnapshot } from '../metadata/snapshot/index.js';
import type { SnapshotSelection } from '../metadata/snapshot/index.js';
import type { PartitionField, PartitionSpec, Snapshot, TableMetadata }
  from '../metadata/types.js';
import { array, integer, INT_MAX, object, string }
  from '../metadata/schema/values.js';
import { avroManifestSpecId } from './avro/partition-layout.js';
import { readSnapshotManifestList } from './snapshot-manifests.js';
import {
  initialLastAssignedPartitionFieldId,
  legacyPartitionFieldIdStart,
} from '../partition/field-ids.js';
import { bytesPerKibibyte } from '../units/bytes.js';

const recoveredCatalogRepairs = new WeakSet<TableMetadata>();

export function needsCatalogSpecRepair(table: TableMetadata): boolean {
  return recoveredCatalogRepairs.has(table);
}

export function hasLegacySpecs(table: TableMetadata): boolean {
  return table['format-version'] === 1 && !table['partition-specs'] &&
    (table.snapshots?.some((snapshot) =>
      snapshot['manifest-list'] !== undefined || !!snapshot.manifests?.length
    ) ?? false);
}

export function hasLegacyInlineSpecs(table: TableMetadata): boolean {
  return hasLegacySpecs(table) &&
    (table.snapshots?.some((snapshot) =>
      !!snapshot.manifests?.length
    ) ?? false);
}

async function readSpec(io: FileIO, path: string, listed?: {
  id: number;
  length: bigint;
}): Promise<{ id: number | undefined; fields: PartitionField[] }> {
  const prefixBytes = 16 * bytesPerKibibyte;
  const file = listed && listed.length > BigInt(prefixBytes)
    ? await openRangeFile(io, path, listed.length)
    : undefined;
  const prefix = file && parseAvroHeader(
    await file.read(0, prefixBytes), true,
  );
  let header = prefix;
  if (!header) {
    const bytes = await readWholeFile(io, path, listed?.length);
    header = parseAvroHeader(
      Buffer.from(bytes.buffer, bytes.byteOffset, bytes.byteLength), true,
    );
  }
  if (!header) {
    throw new IcebergError(
      'CORRUPT_DATA', `Truncated manifest header at ${path}`,
    );
  }
  const { metadata } = header;
  if ((metadata['format-version']?.toString('utf8') ?? '1') !== '1') {
    throw new IcebergError(
      'INVALID_METADATA', `Expected an Iceberg v1 manifest at ${path}`,
    );
  }
  const spec = metadata['partition-spec']?.toString('utf8');
  if (spec === undefined) {
    throw new IcebergError(
      'INVALID_METADATA', `Missing partition spec in manifest ${path}`,
    );
  }
  const values = array(parseIcebergJson(spec), 'manifest partition spec');
  checkPartitionSpecs({ 'partition-spec': values }, 1);
  const fields: PartitionField[] = values.map((value, index) => {
    const field = object(value, 'manifest partition field');
    return {
      name: string(field.name, 'partition field name'),
      'field-id': integer(
        field['field-id'] ?? legacyPartitionFieldIdStart + index,
        'field-id',
      ),
      'source-id': integer(field['source-id'], 'source-id'),
      transform: string(field.transform, 'partition transform'),
    };
  });
  const id = avroManifestSpecId(metadata);
  if (listed && id !== undefined && id !== listed.id) {
    throw new IcebergError(
      'INVALID_METADATA', `Manifest ${path} spec ID disagrees with its list`,
    );
  }
  return { id: listed?.id ?? id, fields };
}

function recoverSpecs(
  table: TableMetadata,
  layouts: readonly Awaited<ReturnType<typeof readSpec>>[],
  requireKnownIds: boolean,
  verifyDefault: boolean,
): TableMetadata {
  const defaultFields = specsFor(table)[0]?.fields ?? [];
  const byId = new Map<number, PartitionSpec>();
  const byLayout = new Map<string, number | null>();
  function add(id: number, fields: PartitionField[]): void {
    const key = legacyPartitionFieldsKey(fields);
    const previous = byId.get(id);
    if (previous && legacyPartitionFieldsKey(previous.fields) !== key) {
      throw new IcebergError(
        'INVALID_METADATA', `Conflicting legacy partition specs for ID ${id}`,
      );
    }
    byId.set(id, { 'spec-id': id, fields });
    const known = byLayout.get(key);
    byLayout.set(key, known === undefined || known === id ? id : null);
  }
  let defaultId = table['default-spec-id'];
  if (requireKnownIds && defaultId === undefined) {
    const key = legacyPartitionFieldsKey(defaultFields);
    if (!layouts.every(({ id, fields }) => (id === undefined || id === 0) &&
      legacyPartitionFieldsKey(fields) === key)) {
      throw new IcebergError(
        'UNSUPPORTED_FEATURE',
        'REST writes require the current spec ID for evolved V1 partitions',
      );
    }
    defaultId = 0;
  }
  if (defaultId !== undefined) {
    add(defaultId, defaultFields);
  }
  for (const { id, fields } of layouts) {
    if (id !== undefined) {
      add(id, fields);
    }
  }
  let nextId = 0;
  function resolve(fields: PartitionField[]): number {
    const known = byLayout.get(legacyPartitionFieldsKey(fields));
    if (known === null) {
      throw new IcebergError(
        'INVALID_METADATA', 'Ambiguous partition spec in legacy manifests',
      );
    }
    if (known !== undefined) {
      return known;
    }
    if (requireKnownIds) {
      throw new IcebergError(
        'UNSUPPORTED_FEATURE',
        'REST writes require partition spec IDs for retained V1 manifests',
      );
    }
    while (byId.has(nextId)) {
      nextId++;
    }
    add(nextId, fields);
    return nextId++;
  }
  const knownSpecCount = byId.size;
  for (const { id, fields } of layouts) {
    if (id === undefined) {
      resolve(fields);
    }
  }
  if (verifyDefault && defaultId === undefined && byId.size &&
    byLayout.get(legacyPartitionFieldsKey(defaultFields)) === undefined) {
    let highest = -1;
    for (const id of byId.keys()) {
      highest = Math.max(highest, id);
    }
    if (byId.size !== knownSpecCount || highest >= INT_MAX) {
      throw new IcebergError(
        'INVALID_METADATA', 'Cannot establish the current v1 partition spec ID',
      );
    }
    // The active layout has no retained files. Preserve all historical IDs.
    defaultId = highest + 1;
    add(defaultId, defaultFields);
  }
  const selected = defaultId ?? resolve(defaultFields);
  const specs = [...byId.values()].sort((a, b) => a['spec-id'] - b['spec-id']);
  let last = Math.max(
    initialLastAssignedPartitionFieldId,
    table['last-partition-id'] ?? initialLastAssignedPartitionFieldId,
  );
  for (const { fields } of specs) {
    for (const field of fields) {
      last = Math.max(last, field['field-id']);
    }
  }
  return {
    ...table,
    'partition-specs': specs,
    'default-spec-id': selected,
    'last-partition-id': last,
  };
}

async function legacyManifestPaths(
  io: FileIO,
  table: TableMetadata,
  snapshots: readonly Snapshot[],
  readLimits: ReadLimits | undefined,
) {
  const listed = new Map<string, { id: number; length: bigint }>();
  const paths = new Set<string>();
  for (const snapshot of snapshots) {
    if (snapshot['manifest-list'] !== undefined) {
      const manifests = await readSnapshotManifestList(
        io, snapshot, table, undefined, readLimits,
      );
      for (const { path, partitionSpecId: id, length } of manifests) {
        const previous = listed.get(path);
        if (previous && (previous.id !== id || previous.length !== length)) {
          throw new IcebergError(
            'INVALID_METADATA', `Conflicting manifest list entries for ${path}`,
          );
        }
        listed.set(path, { id, length });
        paths.add(path);
      }
    } else {
      for (const path of snapshot.manifests ?? []) {
        paths.add(path);
      }
    }
  }
  return { listed, paths };
}

function orderInlineLayouts(
  table: TableMetadata,
  layouts: Map<string, Awaited<ReturnType<typeof readSpec>>>,
): Awaited<ReturnType<typeof readSpec>>[] {
  if (![...layouts.values()].some(({ id }) => id === undefined)) {
    return [...layouts.values()];
  }
  const ordered = new Array<Awaited<ReturnType<typeof readSpec>>>();
  // Inline history gives the original order without opening its manifests.
  for (const snapshot of table.snapshots ?? []) {
    if (snapshot['manifest-list'] !== undefined) {
      continue;
    }
    for (const path of snapshot.manifests ?? []) {
      const layout = layouts.get(path);
      if (layout) {
        ordered.push(layout);
        layouts.delete(path);
      }
    }
  }
  return [...ordered, ...layouts.values()];
}

export async function recoverLegacySpecs(
  io: FileIO,
  table: TableMetadata,
  options?: {
    signal?: AbortSignal | undefined;
    readLimits?: ReadLimits | undefined;
    requireKnownIds?: boolean;
    verifyDefault?: boolean;
    snapshots?: readonly Snapshot[];
  },
): Promise<TableMetadata> {
  if (!hasLegacySpecs(table)) {
    return table;
  }
  const read = withReadBudget(
    withReadSignal(io, options?.signal), options?.readLimits?.inFlightReadBytes,
  );
  const snapshots = options?.snapshots ?? table.snapshots ?? [];
  const { listed, paths } = await legacyManifestPaths(
    read, table, snapshots,
    options?.readLimits,
  );
  const layouts = new Map<string, Awaited<ReturnType<typeof readSpec>>>();
  for (const path of paths) {
    layouts.set(path, await readSpec(read, path, listed.get(path)));
  }
  const ordered = options?.snapshots
    ? orderInlineLayouts(table, layouts)
    : [...layouts.values()];
  const recovered = recoverSpecs(
    table, ordered, options?.requireKnownIds === true,
    options?.verifyDefault === true && listed.size > 0,
  );
  if (options?.requireKnownIds && (recovered['default-spec-id'] !== 0 ||
    recovered['partition-specs']?.length !== 1)) {
    recoveredCatalogRepairs.add(recovered);
  }
  return recovered;
}

export function recoverLegacyScanSpecs(
  io: FileIO,
  table: TableMetadata,
  options: SnapshotSelection & {
    signal?: AbortSignal | undefined;
    readLimits?: ReadLimits | undefined;
  },
): Promise<TableMetadata> {
  const snapshot = selectSnapshot(table, options);
  return recoverLegacySpecs(io, table, {
    ...options, snapshots: snapshot ? [snapshot] : [],
  });
}
