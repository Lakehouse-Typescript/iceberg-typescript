import type { IcebergType, Field } from '../../metadata/index.js';
import type { AvroField, AvroNonUnionSchema } from '../schema/index.js';
import { IcebergError } from '../../errors.js';
import { fileStruct } from '../../values/file-value.js';
import { geospatialType } from '../../geospatial/index.js';
import { decimalParts, fixedSize } from '../../metadata/schema/schema.js';
import { isVectorType, requireVectorParts }
  from '../../metadata/schema/vector.js';
import { decimalByteWidth } from '../../values/conversion.js';
import { record, avroFieldNames, avroField } from '../records/schema.js';
import { avroVectorElement } from '../schema/vector.js';

type DefaultEncoder = (field: Field) => { value: unknown } | undefined;

export function avroType(
  type: IcebergType,
  id: number,
  name?: string,
  encodeDefault?: DefaultEncoder,
): AvroNonUnionSchema {
  if (typeof type === 'string' && isVectorType(type)) {
    const { element } = requireVectorParts(type);
    return { type: 'array', items: avroVectorElement(element) };
  }
  if (typeof type === 'string') {
    return avroValueType(type, id, name, encodeDefault);
  }
  switch (type.type) {
    case 'struct':
      return record(
        name ?? `r${id}`,
        avroFieldNames(type.fields, (field) => field.id).map(
          ({ field, name }) => tableAvroField(field, name, encodeDefault),
        ),
      );
    case 'list': {
      const item = avroType(
        type.element, type['element-id'], undefined, encodeDefault,
      );
      return {
        type: 'array',
        'element-id': type['element-id'],
        items:
          type['element-required'] || item === 'null' ? item : ['null', item],
      };
    }
    case 'map':
      return {
        type: 'array',
        logicalType: 'map',
        items: record(`k${type['key-id']}_v${type['value-id']}`, [
          avroField(
            'key',
            type['key-id'],
            avroType(type.key, type['key-id'], undefined, encodeDefault),
          ),
          avroField(
            'value',
            type['value-id'],
            avroType(type.value, type['value-id'], undefined, encodeDefault),
            type['value-required'],
          ),
        ]),
      };
  }
}

function avroValueType(
  type: Extract<IcebergType, string>,
  id: number,
  name: string | undefined,
  encodeDefault: DefaultEncoder | undefined,
): AvroNonUnionSchema {
  switch (type) {
    case 'boolean':
    case 'int':
    case 'long':
    case 'float':
    case 'double':
    case 'string':
      return type;
    case 'binary':
      return 'bytes';
    case 'unknown':
      return 'null';
    case 'file':
      return avroType(fileStruct(id), id, name, encodeDefault);
    case 'date':
      return { type: 'int', logicalType: 'date' };
    case 'time':
      return { type: 'long', logicalType: 'time-micros' };
    case 'timestamp':
    case 'timestamptz':
    case 'timestamp_ns':
    case 'timestamptz_ns':
      return {
        type: 'long',
        logicalType: type.endsWith('_ns')
          ? 'timestamp-nanos'
          : 'timestamp-micros',
        'adjust-to-utc': type.startsWith('timestamptz'),
      };
    case 'uuid':
      return {
        type: 'fixed',
        name: `uuid_${id}`,
        size: 16,
        logicalType: 'uuid',
      };
    case 'variant':
      return {
        ...record(`variant_${id}`, [
          { name: 'metadata', type: 'bytes' },
          { name: 'value', type: 'bytes' },
        ]),
        logicalType: 'variant',
      };
    default: {
      const decimal = decimalParts(type);
      if (decimal && decimal[1] < 0) {
        throw new IcebergError(
          'UNSUPPORTED_FEATURE',
          `Avro cannot write negative-scale Iceberg decimal ${type}`,
        );
      }
      if (decimal) {
        return {
          type: 'fixed',
          name: `decimal_${id}`,
          size: decimalByteWidth(decimal[0]),
          logicalType: 'decimal',
          precision: decimal[0],
          scale: decimal[1],
        };
      }
      const width = fixedSize(type);
      if (width !== undefined) {
        return { type: 'fixed', name: `fixed_${id}`, size: width };
      }
      if (geospatialType(type)) {
        return 'bytes';
      }
      throw new IcebergError(
        'UNSUPPORTED_FEATURE',
        `Cannot encode Avro type ${type}`,
      );
    }
  }
}

function tableAvroField(
  field: Field,
  safeName: string,
  encodeDefault: DefaultEncoder | undefined,
): AvroField {
  const fieldType = avroType(field.type, field.id, undefined, encodeDefault);
  const result = avroField(
    safeName,
    field.id,
    fieldType,
    field.required,
  );
  const encoded = encodeDefault?.(field);
  if (encoded) {
    result.type = field.required ? fieldType : [fieldType, 'null'];
    result.default = encoded.value;
  }
  if (field.name !== safeName) {
    result['iceberg-field-name'] = field.name;
  }
  return result;
}

