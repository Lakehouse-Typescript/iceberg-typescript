import { IcebergError } from '../errors.js';
import { isArray, object } from '../metadata/schema/values.js';
import type { SchemaTree } from '../parquet/types.js';
import { binary } from '../values/index.js';
import type { Variant } from './index.js';
import {
  encodeContainer, encodeVariantObject, variantDictionary, variantObjectMembers,
} from './containers.js';
import type { Member, VariantDictionary } from './containers.js';
import { encodeShreddedVariantPrimitive, variantNull } from './primitive.js';

function isList(node: SchemaTree): boolean {
  return (
    node.element.logical_type?.type === 'LIST' ||
    node.element.converted_type === 'LIST'
  );
}

function assembleValue(
  source: SchemaTree,
  group: Record<string, unknown>,
  dict: VariantDictionary,
  aliases: ReadonlyMap<SchemaTree, string>,
): Uint8Array | undefined {
  const raw = group.value == null ? undefined : binary(group.value);
  if (group.typed_value == null) {
    return raw;
  }
  const typed = source.children.find(
    (node) => node.element.name === 'typed_value',
  );
  if (!typed) {
    throw new IcebergError(
      'CORRUPT_DATA',
      'Missing typed_value in Variant schema',
    );
  }
  if (isList(typed)) {
    const element = typed.children[0]?.children[0];
    if (raw || !element || !isArray(group.typed_value)) {
      throw new IcebergError('CORRUPT_DATA', 'Invalid shredded Variant array');
    }
    const items = group.typed_value.map(
      (item) =>
        assembleValue(
          element,
          object(item, 'Variant array element'),
          dict,
          aliases,
        ) ?? variantNull(),
    );
    return encodeContainer(items);
  }
  if (!typed.children.length) {
    if (raw) {
      throw new IcebergError(
        'CORRUPT_DATA',
        'Conflicting value and typed_value in shredded Variant',
      );
    }
    return encodeShreddedVariantPrimitive(typed.element, group.typed_value);
  }
  const shredded = object(group.typed_value, 'shredded Variant object');
  const fields = raw
    ? variantObjectMembers(raw, dict)
    : new Map<string, Member>();
  for (const child of typed.children) {
    const { name } = child.element;
    if (fields.has(name)) {
      throw new IcebergError(
        'CORRUPT_DATA',
        `Conflicting shredded Variant field ${name}`,
      );
    }
    const alias = aliases.get(child) ?? name;
    const value = Object.hasOwn(shredded, alias) ? shredded[alias] : undefined;
    if (value == null) {
      continue;
    }
    const bytes = assembleValue(
      child,
      object(value, 'Variant object field'),
      dict,
      aliases,
    );
    if (bytes === undefined) {
      continue;
    }
    const id = dict.ids.get(name);
    if (id === undefined) {
      throw new IcebergError(
        'CORRUPT_DATA',
        `Variant dictionary is missing field ${name}`,
      );
    }
    fields.set(name, { id, bytes });
  }
  return encodeVariantObject(fields);
}

export function parquetVariant(
  source: SchemaTree,
  input: unknown,
  aliases: ReadonlyMap<SchemaTree, string>,
): Variant {
  if (source.element.logical_type?.type !== 'VARIANT') {
    throw new IcebergError('CORRUPT_DATA', 'Expected a Parquet VARIANT group');
  }
  const group = object(input, 'Parquet Variant');
  const metadata = binary(group.metadata);
  if (group.typed_value == null && group.value != null) {
    return { metadata, value: binary(group.value) };
  }
  if (group.typed_value == null) {
    return { metadata, value: variantNull() };
  }
  return {
    metadata,
    value:
      assembleValue(source, group, variantDictionary(metadata), aliases) ??
      variantNull(),
  };
}
