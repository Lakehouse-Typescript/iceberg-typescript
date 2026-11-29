import { IcebergError } from '../errors.js';
import {
  decimalParts,
  indexSchema,
  partitionTransformKey,
  schemaFor,
  singleTransformSource,
  specsFor,
  transformSourceIds,
} from '../metadata/index.js';
import type { Field, PartitionSpec, Primitive, TableMetadata }
  from '../metadata/index.js';
import { partitionParameter, partitionTypeMayWiden, transformType }
  from '../values/index.js';

export interface StatisticsPartitionField extends Field {
  type: Primitive;
}

export interface PartitionProjection {
  fields: StatisticsPartitionField[];
  unfamiliar: ReadonlySet<number>;
}

export function partitionProjection(table: TableMetadata): PartitionProjection {
  const current = indexSchema(schemaFor(table));
  const retained = (table.schemas ?? [])
    .toReversed()
    .map((schema) => indexSchema(schema));
  const fields = new Map<
    number,
    {
      field: StatisticsPartitionField;
      sources: readonly number[];
      transform: string;
      unresolved: boolean;
    }
  >();
  for (const spec of specsFor(table).toSorted(
    (a, b) => b['spec-id'] - a['spec-id'],
  )) {
    for (const field of spec.fields) {
      const id = field['field-id'];
      const sources = transformSourceIds(field);
      const transform = partitionTransformKey(field.transform);
      const previous = fields.get(id);
      if (
        previous &&
        (sources.length !== previous.sources.length ||
          sources.some((id, i) => id !== previous.sources[i]) ||
          (transform !== previous.transform &&
            transform !== 'void' &&
            previous.transform !== 'void'))
      ) {
        throw new IcebergError(
          'INVALID_METADATA',
          `Conflicting definitions for partition field ID ${id}`,
        );
      }
      if (previous && (previous.transform !== 'void' || transform === 'void')) {
        continue;
      }
      let type: Primitive = 'unknown';
      let unresolved = true;
      const kind = partitionParameter(transform)?.kind;
      if (kind !== undefined) {
        const source = singleTransformSource(field);
        const active = current.get(source);
        const column =
          active ?? retained.find((schema) => schema.has(source))?.get(source);
        if (column) {
          type = transformType(transform, column.type);
        } else if (kind === 'day') {
          type = 'date';
        } else if (kind !== 'identity' && kind !== 'truncate') {
          type = 'int';
        }
        unresolved = !active && partitionTypeMayWiden(transform, type);
      }
      fields.set(id, {
        sources,
        transform,
        unresolved,
        field: {
          id,
          name: previous?.field.name ?? field.name,
          required: false,
          type,
        },
      });
    }
  }
  const names = new Set<string>();
  const unfamiliar = new Set<number>();
  const projected = Array.from(fields.values(), ({ field, unresolved }) => {
    if (unresolved) {
      unfamiliar.add(field.id);
    }
    let name = field.name;
    while (names.has(name)) {
      name += `_${field.id}`;
    }
    names.add(name);
    return { ...field, name };
  }).sort((a, b) => a.id - b.id);
  return { fields: projected, unfamiliar };
}

export function resolvePartitionFields(
  projection: PartitionProjection,
  typeOf: (id: number) => Primitive | undefined,
): StatisticsPartitionField[] {
  return projection.fields.map((field) =>
    projection.unfamiliar.has(field.id)
      ? {
          ...field,
          type: widenPartitionType(
            field.id,
            field.type,
            typeOf(field.id) ?? 'unknown',
          ),
        }
      : field,
  );
}

function widenPartitionType(
  id: number,
  previous: Primitive | undefined,
  next: Primitive,
): Primitive {
  if (previous === undefined || previous === 'unknown') {
    return next;
  }
  if (next === 'unknown' || previous === next) {
    return previous;
  }
  if (
    (previous === 'int' && next === 'long') ||
    (previous === 'long' && next === 'int')
  ) {
    return 'long';
  }
  if (
    (previous === 'float' && next === 'double') ||
    (previous === 'double' && next === 'float')
  ) {
    return 'double';
  }
  const oldDecimal = decimalParts(previous);
  const newDecimal = decimalParts(next);
  if (oldDecimal && newDecimal && oldDecimal[1] === newDecimal[1]) {
    return `decimal(${Math.max(oldDecimal[0], newDecimal[0])},${oldDecimal[
      1]})`;
  }
  throw new IcebergError(
    'INVALID_METADATA',
    `Conflicting stored types for partition field ID ${id}: ${previous} and ${
      next}`,
  );
}

export function collectStoredTypes(
  spec: PartitionSpec,
  layout: ReadonlyMap<string, Primitive>,
  unfamiliar: ReadonlySet<number>,
  storedTypes: Map<number, Primitive>,
): void {
  for (const field of spec.fields) {
    const id = field['field-id'];
    if (!unfamiliar.has(id) || field.transform === 'void') {
      continue;
    }
    const type = layout.get(field.name);
    if (type === undefined) {
      throw new IcebergError(
        'INVALID_METADATA',
        `Missing stored type for partition field ID ${id}`,
      );
    }
    storedTypes.set(id, widenPartitionType(id, storedTypes.get(id), type));
  }
}

export function needsStoredTypes(
  spec: PartitionSpec,
  ids: ReadonlySet<number>,
): boolean {
  return spec.fields.some(
    (field) => field.transform !== 'void' && ids.has(field['field-id']),
  );
}
