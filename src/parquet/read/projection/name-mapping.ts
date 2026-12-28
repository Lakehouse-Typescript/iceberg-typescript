import { IcebergError } from '../../../errors.js';
import { firstMappedField, type NameMappingField }
  from '../../../metadata/name-mapping.js';
import { parquetChildById, parquetListElement } from '../../schema.js';
import type { SchemaTree } from '../../types.js';

const mapChildNames = ['key', 'value'];

export function applyParquetNameMapping(
  node: SchemaTree,
  mapping: NameMappingField[],
  usedIds: Set<number>,
  identity?: ReadonlyMap<number, unknown>,
): void {
  // A list element can itself be a collection. Dispatch on the current
  // logical type at every level, skipping only the physical wrappers.
  const logicalType =
    node.element.logical_type?.type ?? node.element.converted_type;
  if (logicalType === 'LIST') {
    const element = parquetListElement(node);
    if (!element) {
      return;
    }
    const mapped = mapping.find((field) => field.names.includes('element')) ??
      mapping.find((field) => field.names.includes(element.element.name));
    if (mapped) {
      applyMappedField(element, mapped, usedIds, identity);
    }
    return;
  }
  const mapEntry = logicalType === 'MAP';
  const parent = mapEntry ? node.children[0] : node;
  if (!parent) {
    return;
  }
  for (const alias of mapping) {
    const id = alias['field-id'];
    const child = (id === undefined ? undefined : parquetChildById(parent, id))
      ?? firstMappedField(alias, (name) => {
        const position = mapEntry ? mapChildNames.indexOf(name) : -1;
        const match = position >= 0
          ? parent.children[position]
          : parent.children.find((child) => child.element.name === name &&
            (id === undefined || child.element.field_id === undefined));
        if (id === undefined || match?.element.field_id === undefined) {
          return match;
        }
      });
    if (child) {
      applyMappedField(child, alias, usedIds, identity);
    }
  }
}

function applyMappedField(
  node: SchemaTree,
  field: NameMappingField,
  usedIds: Set<number>,
  identity?: ReadonlyMap<number, unknown>,
): void {
  const id = field['field-id'];
  const storedId = node.element.field_id;
  if (id !== undefined && storedId !== undefined && id !== storedId) {
    return;
  }
  assignParquetMappedId(node, id, usedIds, identity);
  if (field.fields) {
    applyParquetNameMapping(node, field.fields, usedIds, identity);
  }
}

function assignParquetMappedId(
  node: SchemaTree,
  id: number | undefined,
  usedIds: Set<number>,
  identity?: ReadonlyMap<number, unknown>,
): void {
  if (id === undefined || node.element.field_id !== undefined ||
      identity?.has(id)) {
    return;
  }
  if (usedIds.has(id)) {
    throw new IcebergError(
      'CORRUPT_DATA', `Parquet name mapping would duplicate field ID ${id}`,
    );
  }
  usedIds.add(id);
  node.element = { ...node.element, field_id: id };
}
