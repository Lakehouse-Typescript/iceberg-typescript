import { mayHaveAddedOrExistingFiles } from '../../manifests/model.js';
import { ManifestContent } from '../../manifests/wire.js';
import { IcebergError } from '../../errors.js';
import type { EncryptionOptions } from '../../encryption/index.js';
import type { SnapshotCleanupLevel } from './files.js';
import type { FileIO } from '../../io/files/file-io.js';
import {
  EntryStatus,
  FileContent,
  loadManifest,
  manifestKey,
} from '../../manifests/index.js';
import type { ManifestFile } from '../../manifests/index.js';
import {
  indexSchema,
  schemaFor,
  specsFor,
  transformSourceIds,
} from '../../metadata/index.js';
import type {
  PartitionSpec,
  Schema,
  Snapshot,
  TableMetadata,
} from '../../metadata/index.js';
import { loadSnapshotManifests } from '../../manifests/snapshot-manifests.js';

import type { SnapshotExpirationOptions } from './plan.js';

export { planSnapshotExpiration, removeExpiredSnapshots } from './plan.js';
export type {
  RefRetentionOptions,
  SnapshotExpirationOptions,
  SnapshotExpirationPlan,
} from './plan.js';

export interface LocalSnapshotExpirationOptions
  extends SnapshotExpirationOptions {
  signal?: AbortSignal | undefined;
  cleanExpiredMetadata?: boolean;
  cleanupLevel?: SnapshotCleanupLevel;
  encryption?: EncryptionOptions;
}

function retainPartitionSchemas(
  specs: PartitionSpec[],
  schemas: Schema[],
  retainedIds: Set<number>,
): void {
  const indexed = schemas.map((schema) => ({
    id: schema['schema-id'],
    fields: indexSchema(schema),
  }));
  const sourceIds = new Set<number>();
  for (const spec of specs) {
    const sources = spec.fields
      .filter((field) => field.transform !== 'void')
      .flatMap(transformSourceIds);
    const complete = indexed.find((schema) =>
      sources.every((id) => schema.fields.has(id)),
    );
    if (complete) {
      retainedIds.add(complete.id);
    }
    for (const id of sources) {
      sourceIds.add(id);
    }
  }
  // Keep the source types used to interpret partition statistics and detect
  // promotions during pruning.
  for (const id of sourceIds) {
    const types = new Set<string>();
    for (const schema of indexed) {
      const type = schema.fields.get(id)?.type;
      if (typeof type !== 'string' || types.has(type)) {
        continue;
      }
      types.add(type);
      retainedIds.add(schema.id);
    }
  }
}

async function appendEqualityFieldIds(
  io: FileIO,
  manifest: ManifestFile,
  spec: PartitionSpec,
  equalityIds: Set<number>,
): Promise<void> {
  for (const { file, status } of (await loadManifest(io, manifest, spec))
    .entries) {
    if (
      status === EntryStatus.Deleted ||
      file.content !== FileContent.EqualityDeletes
    ) {
      continue;
    }
    for (const id of file.equalityIds) {
      equalityIds.add(id);
    }
  }
}

async function collectManifestRetention(
  io: FileIO,
  metadata: TableMetadata,
  snapshots: readonly Snapshot[],
  specsById: ReadonlyMap<number, PartitionSpec>,
  specCount: number,
  {
    retainedSpecIds, retainedSchemaIds, equalityIds,
  }: {
    retainedSpecIds: Set<number>;
    retainedSchemaIds: Set<number>;
    equalityIds: Set<number>;
  },
  checkEquality: boolean,
  encryption: EncryptionOptions | undefined,
): Promise<void> {
  const checkedDeletes = new Set<string>();
  for (const snapshot of snapshots) {
    for (const manifest of await loadSnapshotManifests(
      io,
      snapshot,
      metadata,
      encryption,
    )) {
      const spec = specsById.get(manifest.partitionSpecId);
      if (!spec) {
        throw new IcebergError(
          'INVALID_METADATA',
          `Unknown manifest partition spec ${manifest.partitionSpecId}`,
        );
      }
      retainedSpecIds.add(manifest.partitionSpecId);
      if (manifest.schemaId !== undefined) {
        retainedSchemaIds.add(manifest.schemaId);
      }
      const key = manifestKey(manifest);
      if (
        !checkEquality ||
        manifest.content !== ManifestContent.Deletes ||
        checkedDeletes.has(key) ||
        !mayHaveAddedOrExistingFiles(manifest)
      ) {
        continue;
      }
      checkedDeletes.add(key);
      await appendEqualityFieldIds(io, manifest, spec, equalityIds);
    }
    if (!checkEquality && retainedSpecIds.size === specCount) {
      break;
    }
  }
}

function retainEqualitySchemas(
  historical: readonly Schema[],
  equalityIds: Set<number>,
  retainedSchemaIds: Set<number>,
): void {
  if (equalityIds.size) {
    for (const schema of historical) {
      const fields = indexSchema(schema);
      for (const id of equalityIds) {
        if (!fields.has(id)) {
          continue;
        }
        retainedSchemaIds.add(schema['schema-id']);
        equalityIds.delete(id);
      }
      if (!equalityIds.size) {
        break;
      }
    }
  }
}

export async function cleanExpiredMetadata(
  io: FileIO,
  metadata: TableMetadata,
  encryption?: EncryptionOptions,
): Promise<boolean> {
  const current = schemaFor(metadata);
  const schemas = metadata.schemas ?? [current];
  const specs = specsFor(metadata);
  const snapshots = metadata.snapshots ?? [];
  const knownSchemaIds = new Set(schemas.map((schema) => schema['schema-id']));
  knownSchemaIds.add(current['schema-id']);
  const retainedSchemaIds = new Set([current['schema-id']]);
  for (const snapshot of snapshots) {
    const id = snapshot['schema-id'];
    if (id === undefined || !knownSchemaIds.has(id)) {
      // A retained legacy snapshot may not identify the schema used to write
      // it.
      for (const schemaId of knownSchemaIds) {
        retainedSchemaIds.add(schemaId);
      }
      break;
    }
    retainedSchemaIds.add(id);
  }

  const mayPruneSchemas = schemas.some(
    (schema) => !retainedSchemaIds.has(schema['schema-id']),
  );
  const mayPruneSpecs = specs.length > 1;
  if (!mayPruneSchemas && !mayPruneSpecs) {
    return false;
  }

  const retainedSpecIds = new Set([metadata['default-spec-id'] ?? 0]);
  const specsById = new Map(specs.map((spec) => [spec['spec-id'], spec]));
  const equalityIds = new Set<number>();
  const checkEquality = mayPruneSchemas && metadata['format-version'] >= 2;
  if (mayPruneSpecs || checkEquality) {
    await collectManifestRetention(
      io,
      metadata,
      snapshots,
      specsById,
      specs.length,
      { retainedSpecIds, retainedSchemaIds, equalityIds },
      checkEquality,
      encryption,
    );
  }

  const retainedSpecs = specs.filter((spec) =>
    retainedSpecIds.has(spec['spec-id']),
  );
  if (mayPruneSchemas) {
    const historical = schemas.toReversed();
    retainPartitionSchemas(
      retainedSpecs,
      [current, ...historical],
      retainedSchemaIds,
    );
    retainEqualitySchemas(historical, equalityIds, retainedSchemaIds);
  }

  const retainedSchemas = schemas.filter((schema) =>
    retainedSchemaIds.has(schema['schema-id']),
  );
  if (retainedSpecs.length < specs.length) {
    metadata['partition-specs'] = retainedSpecs;
  }
  if (retainedSchemas.length < schemas.length) {
    metadata.schemas = retainedSchemas;
  }
  return (
    retainedSpecs.length < specs.length ||
    retainedSchemas.length < schemas.length
  );
}
