import type {
  TableMetadata,
  PartitionSpec,
  Schema,
  Field,
  Primitive,
} from '../../metadata/index.js';
import {
  parseIcebergJson,
  schemaFor,
  indexSchema,
  transformSourceIds,
  decimalParts,
  object,
  sameIcebergType,
} from '../../metadata/index.js';
import {
  indexedSchema,
  type IndexedSchema,
} from '../../metadata/schema/schema.js';
import { IcebergError } from '../../errors.js';
import { evolveSchema, allowsPrimitivePromotion }
  from '../../table-evolution/index.js';
import type { AvroContainer } from '../../avro/container/index.js';
import { manifestPartitionTypes, partitionTypes }
  from '../../manifests/index.js';
import { isKnownTransform, transformType } from '../../values/index.js';
import { avroManifestSpecId, matchManifestPartitionSpec }
  from '../../manifests/avro/partition-layout.js';
import type { AppendFilesOptions } from './types.js';

function manifestSourceSchema(
  table: TableMetadata,
  spec: PartitionSpec,
  path: string,
  metadata: Record<string, Buffer>,
  version: number,
  currentSchema: IndexedSchema,
  index: (schema: Schema) => ReadonlyMap<number, Field>,
): IndexedSchema {
  const raw = metadata.schema?.toString('utf8');
  const id = metadata['schema-id']?.toString('utf8');
  const source = raw === undefined
    ? undefined : object(parseIcebergJson(raw), 'manifest schema');
  if (version === 1 && source && source['schema-id'] === undefined) {
    source['schema-id'] = id === undefined ? 0 : Number(id);
  }
  const stored = indexedSchema(source);
  if (
    id !== undefined &&
    (!/^\d+$/.test(id) || stored.schema['schema-id'] !== Number(id))
  ) {
    throw new IcebergError(
      'INVALID_METADATA',
      `Prewritten manifest ${path} has an inconsistent schema ID`,
    );
  }
  // These fields already have IDs. Check how they would evolve into the current
  // read schema.
  evolveSchema(stored, currentSchema, table['format-version'], 0);
  const partitionIds = new Set(
    spec.fields
      .filter((field) => field.transform !== 'void')
      .flatMap(transformSourceIds),
  );
  for (const fieldId of partitionIds) {
    const type = stored.fields.get(fieldId)?.type;
    const current = currentSchema.fields.get(fieldId)?.type;
    // Scan predicates can only project from sources present in the current
    // schema.
    if (current === undefined || type === current) {
      continue;
    }
    const priorDecimal = typeof type === 'string' && decimalParts(type);
    const nextDecimal = typeof current === 'string' && decimalParts(current);
    if (
      priorDecimal &&
      nextDecimal &&
      priorDecimal[0] === nextDecimal[0] &&
      priorDecimal[1] === nextDecimal[1]
    ) {
      continue;
    }
    // Scan pruning accounts for changed partition source types recorded in
    // table schema history.
    if (
      !table.schemas?.some(
        (schema) => index(schema).get(fieldId)?.type === type,
      )
    ) {
      throw new IcebergError(
        'INVALID_METADATA',
        `Prewritten manifest ${path
          } uses an unknown historical type for partition source ID ${fieldId}`,
      );
    }
  }
  return stored;
}

export function mergeRetiredPartitionType(
  types: Map<number, Primitive>,
  id: number,
  type: Primitive,
  path: string,
): void {
  const known = types.get(id);
  // Partition results keep their units. Date-to-timestamp promotion is for
  // source columns.
  if (known === undefined || allowsPrimitivePromotion(known, type, 2)) {
    types.set(id, type);
  } else if (!allowsPrimitivePromotion(type, known, 2)) {
    throw new IcebergError(
      'INVALID_METADATA',
      `Manifest ${path
        } uses an incompatible historical partition type for field ID ${id}`,
    );
  }
}

function checkManifestAppendSpec(
  path: string,
  table: TableMetadata,
  metadata: AvroContainer['metadata'],
): { version: 1 | 2 | 3; specId: number; spec: PartitionSpec } {
  const version = Number(
    metadata['format-version']?.toString('utf8') ?? '1',
  );
  const content = metadata.content?.toString('utf8');
  if (
    (version !== 1 && version !== 2 && version !== 3) ||
    version > table['format-version'] ||
    (content !== 'data' && (version !== 1 || content !== undefined))
  ) {
    throw new IcebergError(
      'INVALID_METADATA',
      `Prewritten manifest ${path
        } must be a compatible Iceberg v1, v2, or v3 data manifest`,
    );
  }
  const spec = matchManifestPartitionSpec(
    metadata, table, version, path, avroManifestSpecId(metadata),
  );
  return { version, specId: spec['spec-id'], spec };
}

export function manifestAppendLayouts(
  table: TableMetadata,
  options: AppendFilesOptions,
) {
  const current = indexedSchema(schemaFor(table));
  const indexes = new Map([[current.schema, current.fields]]);
  function index(schema: Schema): ReadonlyMap<number, Field> {
    let fields = indexes.get(schema);
    if (!fields) {
      fields = indexSchema(schema);
      indexes.set(schema, fields);
    }
    return fields;
  }

  const retired = retiredPartitionTypes(table, current.fields, index);
  return {
    retiredTypes: retired.types,
    readNative(
      path: string,
      schemaId: number,
      spec: PartitionSpec,
      partitionFields: readonly Field[],
    ): Map<string, Primitive> {
      const schema = schemaFor(table, schemaId);
      const fields = index(schema);
      const types = partitionTypes(
        schema, spec, options.transformResolver, fields,
      );
      const physical = new Map(
        partitionFields.map((field) => [field.id, field.type]),
      );
      for (const field of spec.fields) {
        const storedType = physical.get(field['field-id']);
        const expected = types.get(field.name);
        if (
          storedType === undefined
            ? field.transform !== 'void' && expected !== 'unknown'
            : expected === undefined || !sameIcebergType(storedType, expected)
        ) {
          throw new IcebergError(
            'INVALID_METADATA',
            `Prewritten manifest ${path} uses a different partition type ` +
              `for field ID ${field['field-id']}`,
          );
        }
      }
      retired.collect(path, spec, types, fields);
      return types;
    },
    read(path: string, container: AvroContainer) {
      const { version, specId, spec } = checkManifestAppendSpec(
        path, table, container.metadata,
      );
      const types = manifestPartitionTypes(container.schema, spec);
      const stored = manifestSourceSchema(
        table, spec, path, container.metadata, version, current, index,
      );
      const resolve =
        table['format-version'] >= 3 ? options.transformResolver : undefined;
      const expectedTypes = partitionTypes(
        stored.schema, spec, resolve, stored.fields,
      );
      if (
        spec.fields.some(({ name, transform }) => {
          const type = types.get(name);
          const expected = expectedTypes.get(name);
          const legacyInt = type === 'int' &&
            (transform === 'day' || transform === 'void');
          return expected === undefined || type === undefined ||
            (!legacyInt && !sameIcebergType(type, expected));
        })
      ) {
        throw new IcebergError(
          'INVALID_METADATA',
          `Prewritten manifest ${path} uses different partition types`,
        );
      }
      retired.collect(path, spec, types, stored.fields);
      return { version, specId, spec, types, stored };
    },
  };
}

export type ManifestAppendLayout =
  ReturnType<ReturnType<typeof manifestAppendLayouts>['read']>;

function retiredPartitionTypes(
  table: TableMetadata,
  activeFields: ReadonlyMap<number, Field>,
  index: (schema: Schema) => ReadonlyMap<number, Field>,
) {
  const retiredTypes = new Map<number, Primitive>();
  let retainedFields: ReadonlyMap<number, Field>[] | undefined;
  function collect(
    path: string,
    spec: PartitionSpec,
    types: ReadonlyMap<string, Primitive>,
    storedFields: ReadonlyMap<number, Field>,
  ): void {
    for (const field of spec.fields) {
      const type = types.get(field.name);
      if (type === undefined || field.transform === 'void') {
        continue;
      }
      const sources = transformSourceIds(field).filter(
        (id) => !activeFields.has(id),
      );
      if (!sources.length) {
        continue;
      }
      const schemas = (retainedFields ??= (table.schemas ?? [])
        .toReversed()
        .map(index));
      for (const sourceId of sources) {
        const retained = schemas
          .find((schema) => schema.has(sourceId))
          ?.get(sourceId)?.type;
        if (retained === undefined) {
          continue;
        }
        const embedded = storedFields.get(sourceId)?.type;
        const version = table['format-version'];
        if (
          typeof retained !== 'string' ||
          typeof embedded !== 'string' ||
          (!allowsPrimitivePromotion(retained, embedded, version) &&
            !allowsPrimitivePromotion(embedded, retained, version))
        ) {
          throw new IcebergError(
            'INVALID_METADATA',
            'Prewritten manifest ' +
              `${path}` +
              ' uses an incompatible historical type for partition source ' +
              'ID ' +
              `${sourceId}`,
          );
        }
        if (
          field['source-ids'] === undefined &&
          isKnownTransform(field.transform)
        ) {
          mergeRetiredPartitionType(
            retiredTypes,
            field['field-id'],
            transformType(field.transform, retained),
            path,
          );
        }
      }
      mergeRetiredPartitionType(retiredTypes, field['field-id'], type, path);
    }

  }
  return { types: retiredTypes, collect };
}
