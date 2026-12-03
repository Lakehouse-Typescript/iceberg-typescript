import { mayHaveAddedOrExistingFiles } from '../../manifests/model.js';
import { mainBranch } from '../../metadata/schema/values.js';
import { ManifestContent } from '../../manifests/wire.js';
import { IcebergError } from '../../errors.js';
import { withReadSignal, type FileIO } from '../../io/files/file-io.js';
import {
  EntryStatus,
  hasPartitionSources,
  loadManifest,
  type HistoricalPartitionLayout,
} from '../../manifests/index.js';
import { schemaFor } from '../../metadata/schema/schema.js';
import { selectSnapshot } from '../../metadata/snapshot/index.js';
import type { PartitionSpec, TableMetadata } from '../../metadata/index.js';
import type { TransformResolver } from '../../partition/runtime-transform.js';
import { loadSnapshotManifests } from '../../manifests/snapshot-manifests.js';
import { isKnownTransform } from '../../values/index.js';
import type { Positions, RowDeleteOptions } from './types.js';

export function positionDeleteSpec(
  specs: ReadonlyMap<number, PartitionSpec>,
  id: number,
  resolve?: TransformResolver,
): PartitionSpec {
  const spec = specs.get(id);
  if (!spec) {
    throw new IcebergError('INVALID_METADATA', `Unknown partition spec ${id}`);
  }
  const unknown = spec.fields.find(
    (field) => !isKnownTransform(field.transform),
  );
  if (unknown && !resolve) {
    throw new IcebergError(
      'UNSUPPORTED_FEATURE',
      'Cannot write position deletes under unknown partition transform ' +
        `${unknown.transform}`,
    );
  }
  return spec;
}

export async function positionDeleteLayouts(
  io: FileIO,
  table: TableMetadata,
  specs: ReadonlyMap<number, PartitionSpec>,
  positions: Positions,
  options: RowDeleteOptions,
): Promise<ReadonlyMap<string, HistoricalPartitionLayout> | undefined> {
  const current = schemaFor(table);
  const resolve =
    table['format-version'] >= 3 ? options.transformResolver : undefined;
  const currentSources = new Map<number, boolean>();
  const targets = new Set<string>();
  for (const [path, { task }] of positions) {
    let known = currentSources.get(task.specId);
    if (known === undefined) {
      const spec = positionDeleteSpec(specs, task.specId, resolve);
      known =
        hasPartitionSources(current, spec) &&
        spec.fields.every((field) => isKnownTransform(field.transform));
      currentSources.set(task.specId, known);
    }
    if (!known) {
      targets.add(path);
    }
  }
  if (!targets.size) {
    return;
  }
  const snapshot = selectSnapshot(table, { ref: options.branch ?? mainBranch });
  const read = withReadSignal(io, options.signal);
  const manifests = snapshot
    ? await loadSnapshotManifests(read, snapshot, table, options.encryption)
    : [];
  const layouts = new Map<string, HistoricalPartitionLayout>();
  for (const manifest of manifests) {
    if (!targets.size) {
      break;
    }
    if (
      manifest.content !== ManifestContent.Data ||
      currentSources.get(manifest.partitionSpecId) !== false ||
      !mayHaveAddedOrExistingFiles(manifest)
    ) {
      continue;
    }
    const spec = positionDeleteSpec(specs, manifest.partitionSpecId, resolve);
    const { entries, historicalLayout } = await loadManifest(
      read,
      manifest,
      spec,
      table,
    );
    for (const { file, status } of entries) {
      if (status === EntryStatus.Deleted || !targets.has(file.path)) {
        continue;
      }
      if (!historicalLayout?.schema) {
        throw new IcebergError(
          'INVALID_METADATA',
          `Missing historical partition schema for ${file.path}`,
        );
      }
      layouts.set(file.path, historicalLayout);
      targets.delete(file.path);
    }
  }
  if (targets.size) {
    throw new IcebergError(
      'INVALID_METADATA',
      `Missing historical partition layout for ${targets.values().next(
        ).value}`,
    );
  }
  return layouts;
}
