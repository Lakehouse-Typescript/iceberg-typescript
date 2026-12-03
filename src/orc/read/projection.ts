import { orcAttribute } from '../constants.js';
import { type OrcType, OrcKind } from '../schema.js';
import { type NameMappingField, firstMappedField }
  from '../../metadata/name-mapping.js';
import { onFileRowCount, type OrcReadProjection }
  from '../../io/read/projection.js';
import { IcebergError } from '../../errors.js';
import { geospatialType } from '../../geospatial/index.js';
import {
  checkReadType,
  fileReadTypeContext,
  type FileReadTypeContext,
  type ReadField,
} from '../../io/read/types.js';
import type { Primitive, Field, Schema } from '../../metadata/index.js';
import {
  fixedSize,
  decimalParts,
  indexSchema,
} from '../../metadata/schema/schema.js';
import { orcFieldColumns, orcTypeAt } from './file-tail.js';
import { fileFields } from '../../values/file-value.js';
import type { OrcTail } from './file-tail.js';

function mapFields(
  types: OrcType[],
  index: number,
  mapping: NameMappingField[],
  identity?: ReadonlyMap<number, unknown>,
): void {
  const parent = orcTypeAt(types, index);
  if (parent.attrs.get(orcAttribute.structType) === 'VARIANT') {
    return;
  }
  let names: string[];
  if (parent.kind === OrcKind.List) {
    names = ['element'];
  } else if (parent.kind === OrcKind.Map) {
    names = ['key', 'value'];
  } else {
    names = parent.names;
  }
  for (const alias of mapping) {
    const child = firstMappedField(
      alias,
      (name) => parent.children[names.indexOf(name)],
    );
    if (child === undefined) {
      continue;
    }
    const id = alias['field-id'];
    if (id !== undefined && !identity?.has(id)) {
      orcTypeAt(types, child).fieldId = id;
    }
    if (alias.fields) {
      mapFields(types, child, alias.fields, identity);
    }
  }
}

function applyNameMapping(tail: OrcTail, projection: OrcReadProjection): void {
  if (
    projection.nameMapping &&
    !tail.types.some((type) => type.fieldId !== undefined)
  ) {
    mapFields(tail.types, 0, projection.nameMapping, projection.identity);
  }
}

export function reportFileLayout(
  tail: OrcTail,
  projection: OrcReadProjection,
  encryptedSizes?: ReadonlyMap<number, bigint>,
): void {
  if (projection.onFileLayout) {
    const fieldIds = new Set<number>();
    const columnSizes = new Map<number, bigint>();
    for (const [index, type] of tail.types.entries()) {
      if (type.fieldId === undefined) {
        continue;
      }
      fieldIds.add(type.fieldId);
      const size = encryptedSizes?.get(index) ?? tail.diskSizes?.[index];
      if (size !== undefined) {
        columnSizes.set(type.fieldId, size);
      }
    }
    projection.onFileLayout({
      fieldIds,
      ...(projection.includeColumnSizes !== false && { columnSizes }),
      splitOffsets: tail.stripes.map((stripe) => BigInt(stripe.offset)),
    });
  }
}

function storedOrcChildIds(tail: OrcTail, path: readonly number[]): number[] {
  return (
    storedOrcField(tail, path)?.children.map((child) => {
      const id = orcTypeAt(tail.types, child).fieldId;
      if (id === undefined) {
        throw new IcebergError('CORRUPT_DATA', 'Missing stored ORC field ID');
      }
      return id;
    }) ?? []
  );
}

function storedOrcField(tail: OrcTail, path: readonly number[]) {
  let node = orcTypeAt(tail.types, 0);
  for (const id of path) {
    const column = orcFieldColumns(tail.types, node).get(id);
    if (column === undefined) {
      return;
    }
    node = orcTypeAt(tail.types, column);
  }
  return node;
}

function orcBinaryType(node: OrcType): Primitive | undefined {
  const type = node.attrs.get(orcAttribute.binaryType);
  if (type === 'UUID') {
    return 'uuid';
  }
  if (type === 'GEOMETRY' || type === 'GEOGRAPHY') {
    return type === 'GEOMETRY' ? 'geometry' : 'geography';
  }
  if (type === 'FIXED') {
    const fixed: Primitive = `fixed[${Number(node.attrs.get(
      orcAttribute.length))}]`;
    if (fixedSize(fixed)) {
      return fixed;
    }
  }
  if (!type || type === 'BINARY') {
    return 'binary';
  }
}

function orcTimestampType(node: OrcType): Primitive | undefined {
  const unit = node.attrs.get(orcAttribute.timestampUnit);
  const zoned = node.kind === OrcKind.TimestampInstant;
  if (unit === 'NANOS') {
    return zoned ? 'timestamptz_ns' : 'timestamp_ns';
  }
  if (unit === undefined || unit === 'MICROS') {
    return zoned ? 'timestamptz' : 'timestamp';
  }
}

function orcPrimitiveType(node: OrcType): Primitive | undefined {
  switch (node.kind) {
    case OrcKind.Boolean:
      return 'boolean';
    case OrcKind.Byte:
    case OrcKind.Short:
    case OrcKind.Int:
      return 'int';
    case OrcKind.Long: {
      const type = node.attrs.get(orcAttribute.longType);
      if (type === 'TIME') {
        return 'time';
      }
      if (!type || type === 'LONG') {
        return 'long';
      }
      break;
    }
    case OrcKind.Float:
      return 'float';
    case OrcKind.Double:
      return 'double';
    case OrcKind.Date:
      return 'date';
    case OrcKind.Char:
    case OrcKind.Varchar:
    case OrcKind.String:
      return 'string';
    case OrcKind.Binary:
      return orcBinaryType(node);
    case OrcKind.Decimal: {
      if (node.precision === undefined || node.scale === undefined) {
        break;
      }
      const decimal: Primitive = `decimal(${node.precision},${node.scale})`;
      if (decimalParts(decimal)) {
        return decimal;
      }
      break;
    }
    case OrcKind.Timestamp:
    case OrcKind.TimestampInstant:
      return orcTimestampType(node);
    case OrcKind.Geometry:
      return 'geometry';
    case OrcKind.Geography:
      return 'geography';
  }
}

function storedOrcType(
  tail: OrcTail,
  path: readonly number[],
): Primitive | undefined {
  const node = storedOrcField(tail, path);
  if (!node) {
    return;
  }
  const type = orcPrimitiveType(node);
  if (!type) {
    throw new IcebergError(
      'UNSUPPORTED_FEATURE',
      `Unsupported stored ORC type for field ${path.at(-1)}`,
    );
  }
  return type;
}

function storedOrcPath(tail: OrcTail, id: number): Field[] | undefined {
  const path: Field[] = [];
  let found: Field[] | undefined;
  const visit = (parent: OrcType): void => {
    for (const [index, column] of parent.children.entries()) {
      const child = orcTypeAt(tail.types, column);
      const name = parent.names[index];
      const fieldId = child.fieldId;
      if (fieldId === undefined || name === undefined) {
        continue;
      }
      const field = {
        name,
        id: fieldId,
        required: child.attrs.get(orcAttribute.required) === 'true',
      };
      if (
        child.kind === OrcKind.Struct &&
        !child.attrs.has(orcAttribute.structType)
      ) {
        path.push({ ...field, type: { type: 'struct', fields: [] } });
        visit(child);
        path.pop();
      } else if (fieldId === id && child.children.length === 0) {
        const type = orcPrimitiveType(child);
        if (!type) {
          continue;
        }
        if (found) {
          throw new IcebergError(
            'CORRUPT_DATA',
            `Duplicate stored ORC field ID ${id}`,
          );
        }
        found = [...path, { ...field, type }];
      }
    }
  };
  visit(orcTypeAt(tail.types, 0));
  return found;
}

function projectedColumns(
  tail: OrcTail,
  schema: Schema,
  unmasked?: ReadonlySet<number>,
): ReadonlyMap<number, boolean> {
  const projected = indexSchema(
    { ...schema, 'identifier-field-ids': [] },
    true,
  );
  const columns = new Map<number, boolean>();
  for (const [index, type] of tail.types.entries()) {
    const field =
      type.fieldId === undefined ? undefined : projected.get(type.fieldId);
    if (!field || field.type === 'unknown') {
      continue;
    }
    const requiresKey =
      unmasked?.has(field.id) === true || columns.get(index) === true;
    columns.set(index, requiresKey);
    if (field.type === 'variant') {
      for (const child of type.children) {
        columns.set(child, requiresKey || columns.get(child) === true);
      }
    }
  }
  return columns;
}

function orcReadType(node: OrcType, target: ReadField['type']): string {
  switch (node.kind) {
    case OrcKind.List:
      return 'list';
    case OrcKind.Map:
      return 'map';
    case OrcKind.Struct:
      switch (node.attrs.get(orcAttribute.structType)) {
        case 'VARIANT': return 'variant';
        case 'FILE': return 'file';
        default: return 'struct';
      }
  }
  const stored = orcPrimitiveType(node);
  if ((stored === 'geometry' || stored === 'geography') &&
      typeof target === 'string' &&
      geospatialType(target)?.type.toLowerCase() === stored) {
    return target;
  }
  if (node.kind === OrcKind.Binary && target === 'uuid' &&
      !node.attrs.has(orcAttribute.binaryType)) {
    return 'uuid';
  }
  const storedDecimal = stored ? decimalParts(stored) : undefined;
  const targetDecimal = typeof target === 'string'
    ? decimalParts(target)
    : undefined;
  if (
    node.kind === OrcKind.Decimal &&
    storedDecimal?.[1] === 0 &&
    targetDecimal !== undefined &&
    targetDecimal[1] < 0 &&
    targetDecimal[0] - targetDecimal[1] <= 38 &&
    storedDecimal[0] <= targetDecimal[0] - targetDecimal[1]
  ) {
    // Iceberg negative scales use ORC's scale-zero decimal representation.
    return `decimal(${targetDecimal[0]},${targetDecimal[1]})`;
  }
  return stored ?? String(OrcKind[node.kind] ?? node.kind);
}

function validateOrcField(
  types: OrcType[],
  node: OrcType | undefined,
  field: ReadField,
  file: FileReadTypeContext | undefined,
): void {
  const { type, path } = field;
  if (!node || type === 'unknown') {
    return;
  }
  checkReadType('ORC', orcReadType(node, type), field, file);
  if (type === 'file') {
    const fields = fileFields(field.id);
    const ids = new Set(fields.map(({ id }) => id));
    if (node.children.some((child) => {
      const id = orcTypeAt(types, child).fieldId;
      return id === undefined || !ids.has(id);
    })) {
      throw new IcebergError('CORRUPT_DATA', 'Invalid ORC FILE field IDs');
    }
    validateOrcProjection(types, node, fields, file, path);
    return;
  }
  if (typeof type === 'string') {
    return;
  }
  const child = (index: number, id: number) => {
    const ordinal = node.children[index];
    const stored =
      ordinal === undefined ? undefined : orcTypeAt(types, ordinal);
    return stored?.fieldId === id ? stored : undefined;
  };
  switch (type.type) {
    case 'struct':
      validateOrcProjection(types, node, type.fields, file, path);
      break;
    case 'list':
      validateOrcField(types, child(0, type['element-id']), {
        path: [...path, 'element'], id: type['element-id'], type: type.element,
      }, file);
      break;
    case 'map':
      validateOrcField(types, child(0, type['key-id']), {
        path: [...path, 'key'], id: type['key-id'], type: type.key,
      }, file);
      validateOrcField(types, child(1, type['value-id']), {
        path: [...path, 'value'], id: type['value-id'], type: type.value,
      }, file);
      break;
  }
}

function validateOrcProjection(
  types: OrcType[],
  node: OrcType,
  fields: readonly Field[],
  file: FileReadTypeContext | undefined,
  parent: readonly string[] = [],
): void {
  const columns = orcFieldColumns(types, node);
  for (const { id, name, type } of fields) {
    const column = columns.get(id);
    validateOrcField(
      types, column === undefined ? undefined : orcTypeAt(types, column),
      { path: [...parent, name], id, type }, file,
    );
  }
}

export function resolveOrcProjection(
  tail: OrcTail,
  requested: Schema,
  projection: OrcReadProjection,
) {
  projection[onFileRowCount]?.(tail.rowCount);
  projection.validateStoredFieldIds?.(new Set(
    tail.types.slice(1).flatMap(
      ({ fieldId }) => fieldId === undefined ? [] : [fieldId],
    ),
  ));
  applyNameMapping(tail, projection);
  projection.validateStoredSchema?.(
    (path) => storedOrcField(tail, path) !== undefined,
    (path) => storedOrcChildIds(tail, path),
    (path) => storedOrcField(tail, path)?.attrs.get(orcAttribute.required) ===
      'true',
  );
  const schema = projection.resolveSchema
    ? projection.resolveSchema(
        (path) => storedOrcType(tail, path),
        (id) => storedOrcPath(tail, id),
      )
    : requested;
  const root = orcTypeAt(tail.types, 0);
  const file = projection[fileReadTypeContext];
  const validation = projection.validationSchema;
  if (validation && validation !== schema) {
    validateOrcProjection(tail.types, root, validation.fields, file);
  }
  if (schema) {
    validateOrcProjection(tail.types, root, schema.fields, file);
  }
  const needed = projectedColumns(
    tail, schema ?? requested, projection.orcUnmaskedFieldIds,
  );
  return { schema, needed };
}
