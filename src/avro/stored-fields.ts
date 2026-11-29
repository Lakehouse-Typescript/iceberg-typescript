import { IcebergError } from '../errors.js';
import type { Field, IcebergType } from '../metadata/index.js';
import { firstMappedField, type NameMappingField }
  from '../metadata/name-mapping.js';
import type { AvroReadProjection } from '../io/read-projection.js';
import { avroPrimitiveType } from './primitive-type.js';
import {
  avroNode,
  branchType,
  type AvroField,
  type AvroNode,
  type AvroSchema,
  type avroNodeResolver,
} from './schema.js';

export function hasAvroIds(schema: AvroSchema): boolean {
  if (typeof schema === 'string') {
    return false;
  }
  if (Array.isArray(schema)) {
    return schema.some(hasAvroIds);
  }
  return (
    schema['element-id'] !== undefined ||
    schema['key-id'] !== undefined ||
    schema['value-id'] !== undefined ||
    (schema.items !== undefined && hasAvroIds(schema.items)) ||
    (schema.values !== undefined && hasAvroIds(schema.values)) ||
    (schema.fields?.some(
      (field) => field['field-id'] !== undefined || hasAvroIds(field.type),
    ) ??
      false)
  );
}

export function validateAvroTableSchema(
  schema: AvroSchema,
): ReadonlySet<number> {
  const ids = new Set<number>();
  const add = (id: unknown): void => {
    if (typeof id === 'number') {
      if (ids.has(id)) {
        throw new IcebergError('CORRUPT_DATA', `Duplicate Avro field ID ${id}`);
      }
      ids.add(id);
    }
  };
  function visit(node: AvroSchema): void {
    if (typeof node === 'string') {
      return;
    }
    if (Array.isArray(node)) {
      if (node.length !== 2 || !node.some(
        (branch) => branchType(branch) === 'null',
      )) {
        throw new IcebergError(
          'CORRUPT_DATA', 'Iceberg Avro unions must contain null and one type',
        );
      }
      node.forEach(visit);
      return;
    }
    if (node.type === 'array' && node.items !== undefined) {
      add(node['element-id']);
      visit(node.items);
    } else if (node.type === 'map' && node.values !== undefined) {
      add(node['key-id']);
      add(node['value-id']);
      visit(node.values);
    } else if (node.type === 'record') {
      for (const field of node.fields ?? []) {
        add(field['field-id']);
        visit(field.type);
      }
    }
  }
  visit(schema);
  return ids;
}

export const findMapping = (
  fields: NameMappingField[] | undefined,
  id: number,
): NameMappingField | undefined =>
  fields?.find((field) => field['field-id'] === id);

function mappedField(
  writer: AvroNode,
  id: number,
  alias: NameMappingField | undefined,
  options: AvroReadProjection,
): AvroField | undefined {
  return options.identity?.has(id)
    ? undefined
    : firstMappedField(alias, (name) =>
        writer.fields?.find(
          (item) => item['field-id'] === undefined &&
            (item['iceberg-field-name'] === name || item.name === name),
        ),
      );
}

export const fieldsById = (writer: AvroNode) =>
  new Map(
    writer.fields
      ?.filter((field) => field['field-id'] !== undefined)
      .map((field) => [field['field-id'], field]),
  );

export function incomingField(
  writer: AvroNode,
  byId: ReturnType<typeof fieldsById>,
  id: number,
  alias: NameMappingField | undefined,
  options: AvroReadProjection,
): AvroField | undefined {
  return byId.get(id) ?? mappedField(writer, id, alias, options);
}

function avroFieldRequired(field: AvroField, stored: AvroNode): boolean {
  return (
    stored.type !== 'null' &&
    (!Array.isArray(field.type) ||
      !field.type.some((branch) => avroNode(branch).type === 'null'))
  );
}

function collectionMember(
  schema: AvroNode, id: number, alias: NameMappingField | undefined,
): AvroSchema | undefined {
  if (schema.type !== 'array' && schema.type !== 'map') {
    return;
  }
  const matches = (stored: unknown, name: string) =>
    stored === undefined ? alias?.names.includes(name) === true : stored === id;
  if (schema.type === 'array') {
    return matches(schema['element-id'], 'element') ? schema.items : undefined;
  }
  if (schema.type === 'map') {
    if (matches(schema['key-id'], 'key')) {
      return 'string';
    }
    if (matches(schema['value-id'], 'value')) {
      return schema.values;
    }
  }
}

export function resolveStoredFields(
  writer: AvroNode,
  node: ReturnType<typeof avroNodeResolver>,
  rootMapping: NameMappingField[] | undefined,
  options: AvroReadProjection,
) {
  function fieldAt(
    path: readonly number[],
    mapping?: NameMappingField[],
  ): { schema: AvroNode; field: AvroField | undefined } | undefined {
    let schema = writer;
    let field: AvroField | undefined;
    for (const id of path) {
      const alias = findMapping(mapping, id);
      if (schema.type === 'array' && schema.logicalType === 'map' &&
          schema.items !== undefined) {
        schema = node(schema.items, schema);
      }
      const member = collectionMember(schema, id, alias);
      if (member !== undefined) {
        field = undefined;
        schema = node(member, schema);
        mapping = alias?.fields;
        continue;
      }
      const matches =
        schema.fields?.filter((child) => child['field-id'] === id) ?? [];
      if (matches.length > 1) {
        throw new IcebergError(
          'CORRUPT_DATA',
          `Duplicate stored Avro field ID ${id}`,
        );
      }
      field = matches[0] ?? mappedField(schema, id, alias, options);
      if (!field) {
        return;
      }
      schema = node(field.type, schema);
      mapping = alias?.fields;
    }
    return { schema, field };
  }
  function requiredAt(
    path: readonly number[],
    mapping?: NameMappingField[],
  ): boolean {
    const stored = fieldAt(path, mapping);
    return !!stored?.field && avroFieldRequired(stored.field, stored.schema);
  }
  function storedFieldPath(target: number): Field[] | undefined {
    const ancestors = new Set<AvroNode>();
    function visit(
      record: AvroNode,
      mapping?: NameMappingField[],
    ): [Field, ...Field[]] | undefined {
      if (
        record.type !== 'record' ||
        record.logicalType === 'variant' ||
        ancestors.has(record)
      ) {
        return;
      }
      ancestors.add(record);
      const mapped = new Map<AvroField, NameMappingField>();
      for (const alias of mapping ?? []) {
        const id = alias['field-id'];
        if (id === undefined) {
          continue;
        }
        const field = mappedField(record, id, alias, options);
        if (field) {
          mapped.set(field, alias);
        }
      }
      let match: [Field, ...Field[]] | undefined;
      for (const field of record.fields ?? []) {
        const alias = mapped.get(field);
        const id = field['field-id'] ?? alias?.['field-id'];
        if (id === undefined) {
          continue;
        }
        const stored = node(field.type, record);
        const child = visit(stored, alias?.fields);
        if (
          !child &&
          (id !== target ||
            stored.type === 'record' ||
            stored.type === 'array' ||
            stored.type === 'map')
        ) {
          continue;
        }
        if (match) {
          throw new IcebergError(
            'CORRUPT_DATA',
            `Duplicate stored Avro field ID ${target}`,
          );
        }
        const type: IcebergType = child
          ? { type: 'struct', fields: [child[0]] }
          : avroPrimitiveType(stored);
        const required = avroFieldRequired(field, stored);
        match = [
          {
            id,
            name: field['iceberg-field-name'] ?? field.name,
            type,
            required,
          },
          ...(child ?? []),
        ];
      }
      ancestors.delete(record);
      return match;
    }
    return visit(writer, rootMapping);
  }
  return { fieldAt, requiredAt, storedFieldPath };
}
