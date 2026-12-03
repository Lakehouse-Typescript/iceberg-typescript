import { IcebergError } from '../errors.js';
import { decodeInternalAvro } from '../avro/container/index.js';
import type { EncryptionOptions } from '../encryption/index.js';
import { withReadSignal } from '../io/files/file-io.js';
import type { FileIO } from '../io/files/file-io.js';
import { manifestKey } from '../manifests/model.js';
import { manifestPartitionTypes } from '../manifests/avro/partition-layout.js';
import { loadManifest, readManifestBytes } from '../manifests/read-manifest.js';
import type { ManifestReadDescriptor } from '../manifests/index.js';
import { loadSnapshotManifests } from '../manifests/snapshot-manifests.js';
import { partitionSpecsById } from '../metadata/index.js';
import type { PartitionSpec, Primitive, Snapshot, TableMetadata }
  from '../metadata/index.js';
import { collectStoredTypes, needsStoredTypes, resolvePartitionFields }
  from './projection.js';
import type { PartitionProjection } from './projection.js';

async function readStoredTypes(
  io: FileIO,
  manifests: readonly ManifestReadDescriptor[],
  specs: ReadonlyMap<number, PartitionSpec>,
  ids: ReadonlySet<number>,
  storedTypes: Map<number, Primitive>,
  examined: Set<string>,
): Promise<void> {
  for (const manifest of manifests) {
    const key = manifestKey(manifest);
    if (examined.has(key)) {
      continue;
    }
    examined.add(key);
    const spec = specs.get(manifest.partitionSpecId);
    if (!spec) {
      throw new IcebergError(
        'INVALID_METADATA',
        `Unknown partition spec ${manifest.partitionSpecId}`,
      );
    }
    if (!needsStoredTypes(spec, ids)) {
      continue;
    }
    if (manifest.decoded || manifest.preview) {
      const types = (await loadManifest(io, manifest, spec)).historicalLayout
        ?.types;
      if (types) {
        collectStoredTypes(spec, types, ids, storedTypes);
      }
    } else {
      const { schema } = decodeInternalAvro(
        await readManifestBytes(io, manifest),
      );
      collectStoredTypes(
        spec,
        manifestPartitionTypes(schema, spec),
        ids,
        storedTypes,
      );
    }
  }
}

interface PartitionProjectionOptions {
  snapshot?: Snapshot | undefined;
  snapshots?: readonly Snapshot[] | undefined;
  encryption?: EncryptionOptions | undefined;
  signal?: AbortSignal | undefined;
}

export async function recoverHistoricalTypes(
  io: FileIO,
  table: TableMetadata,
  specs: ReadonlyMap<number, PartitionSpec>,
  unfamiliar: ReadonlySet<number>,
  storedTypes: Map<number, Primitive>,
  examined: Set<string>,
  options: PartitionProjectionOptions,
): Promise<void> {
  const missing = new Set([...unfamiliar].filter((id) => !storedTypes.has(id)));
  if (!missing.size) {
    return;
  }
  for (const snapshot of (table.snapshots ?? []).toReversed()) {
    options.signal?.throwIfAborted();
    const id = snapshot['snapshot-id'];
    if (
      options.snapshots?.some((selected) => selected['snapshot-id'] === id) ??
      id === options.snapshot?.['snapshot-id']
    ) {
      continue;
    }
    await readStoredTypes(
      io,
      await loadSnapshotManifests(io, snapshot, table, options.encryption),
      specs,
      missing,
      storedTypes,
      examined,
    );
    for (const id of missing) {
      if (storedTypes.has(id)) {
        missing.delete(id);
      }
    }
    if (!missing.size) {
      return;
    }
  }
}

export async function resolvePartitionProjection(
  io: FileIO,
  table: TableMetadata,
  projection: PartitionProjection,
  options: PartitionProjectionOptions,
): Promise<PartitionProjection> {
  options.signal?.throwIfAborted();
  if (!projection.unfamiliar.size) {
    return projection;
  }
  const read = withReadSignal(io, options.signal);
  const specs = partitionSpecsById(table);
  const storedTypes = new Map<number, Primitive>();
  const examined = new Set<string>();
  for (const snapshot of options.snapshots ??
    (options.snapshot ? [options.snapshot] : [])) {
    const manifests = await loadSnapshotManifests(
      read,
      snapshot,
      table,
      options.encryption,
    );
    await readStoredTypes(
      read,
      manifests,
      specs,
      projection.unfamiliar,
      storedTypes,
      examined,
    );
  }
  await recoverHistoricalTypes(
    read,
    table,
    specs,
    projection.unfamiliar,
    storedTypes,
    examined,
    options,
  );
  return {
    fields: resolvePartitionFields(projection, (id) => storedTypes.get(id)),
    unfamiliar: new Set(
      [...projection.unfamiliar].filter((id) => !storedTypes.has(id)),
    ),
  };
}
