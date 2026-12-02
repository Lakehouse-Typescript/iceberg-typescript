import { indexSchema, schemaFor } from '../../metadata/index.js';
import type {
  DeepReadonly, Field, Schema, Snapshot, SnapshotSelection, TableMetadata,
} from '../../metadata/index.js';

type ScanSchemaOptions = SnapshotSelection & { useSnapshotSchema?: boolean };

export function scanSchema(
  metadata: TableMetadata,
  snapshot: Snapshot,
  options: ScanSchemaOptions,
): Schema;
export function scanSchema(
  metadata: DeepReadonly<TableMetadata>,
  snapshot: DeepReadonly<Snapshot>,
  options: ScanSchemaOptions,
): DeepReadonly<Schema>;
export function scanSchema(
  metadata: TableMetadata | DeepReadonly<TableMetadata>,
  snapshot: Snapshot | DeepReadonly<Snapshot>,
  options: ScanSchemaOptions,
): Schema | DeepReadonly<Schema> {
  const asOfSchema =
    options.useSnapshotSchema ?? (
      options.snapshotId !== undefined ||
      options.asOf !== undefined ||
      (options.ref !== undefined &&
        metadata.refs?.[options.ref]?.type === 'tag')
    );
  return schemaFor(
    metadata,
    asOfSchema
      ? (snapshot['schema-id'] ?? metadata['current-schema-id'])
      : metadata['current-schema-id'],
  );
}

export function* historicalSourceFields(
  metadata: TableMetadata,
  schema: Schema,
): Generator<Field, void, unknown> {
  const current = indexSchema(schema);
  const previous = metadata.schema
    ? [metadata.schema, ...(metadata.schemas ?? [])]
    : (metadata.schemas ?? []);
  for (const oldSchema of previous) {
    const old = indexSchema({
      ...oldSchema,
      'schema-id': oldSchema['schema-id'] ?? 0,
    });
    for (const [id, field] of old) {
      const type = current.get(id)?.type;
      if (typeof type === 'string' && type !== field.type) {
        yield field;
      }
    }
  }
}

export function changedSourceTypes(
  metadata: TableMetadata,
  schema: Schema,
): Set<number> {
  const changed = new Set<number>();
  for (const { id } of historicalSourceFields(metadata, schema)) {
    changed.add(id);
  }
  return changed;
}

export function sourceTypeChangesForPlan(
  metadata: TableMetadata,
  schema: Schema,
): () => ReadonlySet<number> {
  let changed: ReadonlySet<number> | undefined;
  return () => (changed ??= changedSourceTypes(metadata, schema));
}
