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
  mapEntry = false,
): void {
  for (const alias of mapping) {
    const id = alias['field-id'];
    const child = (id === undefined ? undefined : parquetChildById(node, id)) ??
      firstMappedField(alias, (name) => {
        const position = mapEntry ? mapChildNames.indexOf(name) : -1;
        const match = position >= 0
          ? node.children[position]
          : node.children.find((child) => child.element.name === name &&
            (id === undefined || child.element.field_id === undefined));
        if (id === undefined || match?.element.field_id === undefined) {
          return match;
        }
      });
    if (!child) {
      continue;
    }
    assignParquetMappedId(child, id, usedIds, identity);
    if (!alias.fields) {
      continue;
    }
    const logicalType =
      child.element.logical_type?.type ?? child.element.converted_type;
    if (logicalType === 'LIST') {
      const element = parquetListElement(child);
      const mapped =
        element &&
        alias.fields.find(
          (field) =>
            field.names.includes(element.element.name) ||
            field.names.includes('element'),
        );
      if (!element || !mapped) {
        continue;
      }
      const id = mapped['field-id'];
      const storedId = element.element.field_id;
      if (id !== undefined && storedId !== undefined && id !== storedId) {
        continue;
      }
      assignParquetMappedId(element, id, usedIds, identity);
      if (mapped.fields) {
        applyParquetNameMapping(element, mapped.fields, usedIds, identity);
      }
      continue;
    }
    const wrapper = logicalType === 'MAP' ? child.children[0] : child;
    if (wrapper) {
      applyParquetNameMapping(
        wrapper, alias.fields, usedIds, identity, logicalType === 'MAP',
      );
    }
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
