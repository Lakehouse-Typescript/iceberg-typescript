import type { Row } from '../../rows/index.js';
import {
  type AvroSchema,
  type AvroNode,
  avroNodeResolver,
} from '../schema/index.js';
import type { Schema, Field, IcebergType, Primitive }
  from '../../metadata/index.js';
import type { NameMappingField } from '../../metadata/name-mapping.js';
import { avroImportSchema, type AvroReadProjection }
  from '../../io/read/projection.js';
import { IcebergError } from '../../errors.js';
import { missingValue } from '../../metadata/schema/field-values.js';
import { object, isArray, asLong } from '../../metadata/schema/values.js';
import { decimalParts } from '../../metadata/schema/schema.js';
import { fileFields, readFileValue } from '../../values/file-value.js';
import { mapValue, type MapEntry } from '../../values/map.js';
import {
  formatUuid,
  binary,
  formatDecimal,
  signedValue,
  int32,
  decodeUtf8,
} from '../../values/conversion.js';
import { primitiveValue } from '../../values/primitive.js';
import { dateToTimestamp } from '../../values/temporal.js';
import { variantBytes } from '../../variant/value.js';
import type { AvroContainer } from '../container/index.js';
import {
  avroPrimitiveType,
  avroDecimalScale,
} from '../schema/primitive-type.js';
import { avroMapFields, validateAvroProjection } from './types.js';

import {
  validateAvroTableSchema,
  fieldsById,
  findMapping,
  hasAvroIds,
  incomingField,
  resolveStoredFields,
} from '../records/stored-fields.js';
import {
  microsecondsPerMillisecond,
  nanosecondsPerMicrosecond,
  nanosecondsPerMillisecond,
} from '../../units/time.js';

interface ProjectionContext {
  node: ReturnType<typeof avroNodeResolver>;
  options: AvroReadProjection;
}

export function avroRowProjector(
  writerSchema: AvroSchema,
  schema: Schema,
  options: AvroReadProjection,
): ((row: unknown) => Row) | undefined {
  const ids = validateAvroTableSchema(writerSchema);
  options.validateStoredFieldIds?.(ids);
  const node = avroNodeResolver(writerSchema);
  const writer = node(writerSchema);
  const hasIds = hasAvroIds(writerSchema);
  const rootMapping = hasIds ? undefined : options.nameMapping;
  const imported = options[avroImportSchema];
  if (hasIds && imported && options.nameMapping) {
    validateAvroProjection(
      { node, options, requirePhysicalIds: true },
      writer, imported.fields, options.nameMapping,
    );
  }
  const { fieldAt, requiredAt, storedFieldPath } = resolveStoredFields(
    writer, node, rootMapping, options,
  );
  options.validateStoredSchema?.(
    (path) => fieldAt(path, rootMapping) !== undefined,
    (path) =>
      fieldAt(path, rootMapping)?.schema.fields?.map((field) => {
        if (field['field-id'] === undefined) {
          throw new IcebergError(
            'CORRUPT_DATA',
            'Missing stored Avro field ID',
          );
        }
        return field['field-id'];
      }) ?? [],
    (path) => requiredAt(path, rootMapping),
  );
  const projection = options.resolveSchema
    ? options.resolveSchema((path) => {
        const field = fieldAt(path)?.schema;
        return field && avroPrimitiveType(field);
      }, storedFieldPath)
    : schema;
  const context = { node, options };
  const validation = options.validationSchema;
  if (validation && validation !== projection) {
    validateAvroProjection(context, writer, validation.fields, rootMapping);
  }
  if (projection === null) {
    return;
  }
  validateAvroProjection(context, writer, projection.fields, rootMapping);
  if (options.onFileLayout) {
    options.onFileLayout(
      storedAvroLayout(writer, projection.fields, rootMapping, context),
    );
  }
  let project: ((row: unknown) => Row) | undefined;
  return (row) =>
    (project ??= recordProjector(
      context, writer, projection.fields, rootMapping,
    ))(row);
}

function recordProjector(
  context: ProjectionContext,
  writer: AvroNode,
  fields: Field[],
  mapping?: NameMappingField[],
): (row: unknown) => Row {
  const { node, options } = context;
  const byId = fieldsById(writer);
  function readField(
    field: Field,
  ): (row: Row) => unknown {
    const alias = findMapping(mapping, field.id);
    const incoming = incomingField(
      writer, byId, field.id, alias, options,
    );
    if (field.type === 'unknown') {
      return () => null;
    }
    if (!incoming) {
      return () => missingValue(field, options);
    }
    const { name } = incoming;
    let convert: ((value: unknown) => unknown) | undefined;
    return (row: Row) => {
      const value = row[name];
      if (value == null) {
        return null;
      }
      return (convert ??= valueProjector(
        context,
        node(incoming.type, writer),
        field.type,
        field.id,
        alias?.fields,
      ))(value);
    };
  }
  const reads = fields.map((field) => ({ field, read: readField(field) }));
  const template = Object.fromEntries(
    fields.map((field) => [field.name, undefined]),
  );
  return (row) => {
    if (writer.type !== 'record') {
      throw new IcebergError(
        'CORRUPT_DATA',
        'Expected an Avro record for Iceberg struct',
      );
    }
    const record = object(row, 'Avro record');
    const projected: Row = { ...template };
    for (const { field, read } of reads) {
      const value = read(record);
      if (value == null && field.required) {
        throw new IcebergError(
          'CORRUPT_DATA',
          `Missing required field ${field.name} (ID ${field.id})`,
        );
      }
      projected[field.name] = value;
    }
    return projected;
  };
}

function valueProjector(
  context: ProjectionContext,
  from: AvroNode,
  target: IcebergType,
  id: number,
  mapping?: NameMappingField[],
): (value: unknown) => unknown {
  if (target === 'file') {
    const project = recordProjector(context, from, fileFields(id), mapping);
    return (value) =>
      readFileValue(
        project(value), context.options.tableLocation,
        context.options.retainFileUris,
      );
  }
  if (typeof target === 'string') {
    return primitiveProjector(from, target);
  }
  switch (target.type) {
    case 'struct':
      return recordProjector(context, from, target.fields, mapping);
    case 'list':
      return listProjector(context, from, target, mapping);
    case 'map':
      return mapProjector(context, from, target, mapping);
  }
}

function listProjector(
  context: ProjectionContext,
  from: AvroNode,
  target: Extract<IcebergType, { type: 'list' }>,
  mapping: NameMappingField[] | undefined,
): (value: unknown) => unknown {
  const { node } = context;
  const elementId = target['element-id'];
  let projectElement: ((value: unknown) => unknown) | undefined;
  return (value) => {
    const items = from.items;
    if (
      from.type !== 'array' ||
      !items ||
      !Array.isArray(value) ||
      (from['element-id'] !== undefined &&
        from['element-id'] !== elementId)
    ) {
      throw new IcebergError('CORRUPT_DATA', 'Invalid Iceberg list');
    }
    return value.map((item: unknown) => {
      if (item == null) {
        if (target['element-required']) {
          throw new IcebergError(
            'CORRUPT_DATA',
            'Null required list element',
          );
        }
        return null;
      }
      return (projectElement ??= valueProjector(
        context,
        node(items, from),
        target.element,
        elementId,
        findMapping(mapping, elementId)?.fields,
      ))(item);
    });
  };
}

function mapProjector(
  context: ProjectionContext,
  from: AvroNode,
  target: Extract<IcebergType, { type: 'map' }>,
  mapping: NameMappingField[] | undefined,
): (value: unknown) => unknown {
  const { node } = context;
  const keyId = target['key-id'];
  const valueId = target['value-id'];
  const { pair, key, value: data, keyMapping, valueMapping } = avroMapFields(
    node, from, keyId, valueId, mapping,
  );
  const nativeMapItem =
    from.type === 'map' &&
    target.key === 'string' &&
    (from['key-id'] ?? keyMapping?.['field-id']) === keyId &&
    (from['value-id'] ?? valueMapping?.['field-id']) === valueId
      ? from.values
      : undefined;
  let projectKey: ((value: unknown) => unknown) | undefined;
  let projectItem: ((value: unknown) => unknown) | undefined;
  return (value: unknown) => {
    const entries: MapEntry[] = [];
    const add = (
      rawKey: unknown,
      item: unknown,
      keyType: AvroSchema,
      valueType: AvroSchema,
      enclosing: AvroNode,
    ): void => {
      if (rawKey == null || (item == null && target['value-required'])) {
        throw new IcebergError('CORRUPT_DATA', 'Null required map entry');
      }
      entries.push([
        (projectKey ??= valueProjector(
          context,
          node(keyType, enclosing),
          target.key,
          keyId,
          keyMapping?.fields,
        ))(rawKey),
        item == null
          ? null
          : (projectItem ??= valueProjector(
              context,
              node(valueType, enclosing),
              target.value,
              valueId,
              valueMapping?.fields,
            ))(item),
      ]);
    };
    if (pair && isArray(value)) {
      if (!key || !data) {
        throw new IcebergError('CORRUPT_DATA', 'Invalid Iceberg map IDs');
      }
      for (const item of value) {
        const entry = object(item, 'map pair');
        add(entry[key.name], entry[data.name], key.type, data.type, pair);
      }
    } else if (nativeMapItem) {
      for (const [key, item] of Object.entries(object(value, 'map'))) {
        add(key, item, 'string', nativeMapItem, from);
      }
    } else {
      throw new IcebergError('CORRUPT_DATA', 'Invalid Iceberg map');
    }
    return mapValue(entries);
  };
}

function primitiveProjector(
  from: AvroNode,
  target: Primitive,
): (value: unknown) => unknown {
  if (target === 'uuid') {
    return (value) => formatUuid(binary(value));
  }
  if (target === 'variant') {
    return variantBytes;
  }
  const decimal = decimalParts(target);
  if (decimal) {
    return (value) => {
      if (
        from.logicalType !== 'decimal' ||
        avroDecimalScale(from) !== decimal[1]
      ) {
        throw new IcebergError(
          'UNSUPPORTED_FEATURE',
          'Incompatible Avro decimal',
        );
      }
      return primitiveValue(
        target,
        formatDecimal(signedValue(binary(value)), decimal[1]),
      );
    };
  }
  if (
    (target === 'timestamp' || target === 'timestamp_ns') &&
    from.logicalType === 'date'
  ) {
    return (value) => dateToTimestamp(int32(value, 'Avro date'), target);
  }
  if (
    target.startsWith('timestamp') &&
    (from.logicalType === 'timestamp-millis' ||
      from.logicalType === 'local-timestamp-millis')
  ) {
    const scale = target.endsWith('_ns')
      ? nanosecondsPerMillisecond
      : microsecondsPerMillisecond;
    if (from.type !== 'long') {
      throw new IcebergError(
        'CORRUPT_DATA',
        'Invalid Avro millisecond timestamp type',
      );
    }
    return (value) => asLong(asLong(value, target) * scale, target);
  }
  if (target.endsWith('_ns') && from.logicalType === 'timestamp-micros') {
    return (value) => asLong(
      asLong(value, target) * nanosecondsPerMicrosecond,
      target,
    );
  }
  if (target === 'string' && from.type === 'bytes') {
    return (value) => decodeUtf8(binary(value));
  }
  if (target === 'binary' && from.type === 'string') {
    return (value) => Buffer.from(String(value));
  }
  return (value) => primitiveValue(target, value);
}

function storedAvroLayout(
  writer: AvroNode,
  fields: Field[],
  mapping: NameMappingField[] | undefined,
  { node, options }: ProjectionContext,
): { fieldIds: Set<number> } {
  const fieldIds = new Set<number>();
  const visit = (
    writer: AvroNode,
    fields: Field[],
    mapping: NameMappingField[] | undefined,
  ): void => {
    const byId = fieldsById(writer);
    for (const { id, type } of fields) {
      const alias = findMapping(mapping, id);
      const incoming = incomingField(writer, byId, id, alias, options);
      if (!incoming) {
        continue;
      }
      if (type === 'file') {
        visit(node(incoming.type, writer), fileFields(id), alias?.fields);
      } else if (typeof type === 'string') {
        fieldIds.add(id);
      } else if (type.type === 'struct') {
        visit(node(incoming.type, writer), type.fields, alias?.fields);
      }
    }
  };
  visit(writer, fields, mapping);
  return { fieldIds };
}

export function decodeRows(
  container: AvroContainer,
  schema: Schema,
  options: Omit<AvroReadProjection, 'readLimits'> = {},
): Iterable<Row, unknown, unknown> {
  const project = avroRowProjector(container.schema, schema, options);
  if (!project) {
    return [];
  }
  return {
    *[Symbol.iterator]() {
      for (const row of container.records) {
        yield project(row);
      }
    },
  };
}
