import { IcebergError } from '../../errors.js';
import { fileFields } from '../../values/file-value.js';
import { geospatialType } from '../../geospatial/index.js';
import { decimalParts, fixedSize } from '../../metadata/schema/schema.js';
import { isVectorType, requireVectorParts }
  from '../../metadata/schema/vector.js';
import { vectorParquetElement } from '../vector.js';
import type { IcebergType } from '../../metadata/index.js';
import { signedBytes } from '../../values/index.js';
import type { SchemaElement } from '../types.js';

export function element(
  type: IcebergType,
  name: string,
  id: number | undefined,
  required: boolean,
): SchemaElement[] {
  const base: SchemaElement = {
    name,
    repetition_type: required ? 'REQUIRED' : 'OPTIONAL',
  };
  if (id !== undefined) {
    base.field_id = id;
  }
  if (typeof type === 'string' && isVectorType(type)) {
    const { element: kind, dimension } = requireVectorParts(type);
    return [
      { ...base, num_children: 1, converted_type: 'LIST',
        logical_type: { type: 'FINITE_VECTOR', numElements: dimension } },
      { name: 'list', repetition_type: 'REPEATED', num_children: 1 },
      vectorParquetElement(kind),
    ];
  }
  return typeof type === 'string'
    ? primitiveElement(type, base, id)
    : nestedElements(type, base);
}

function nestedElements(
  type: Exclude<IcebergType, string>,
  base: SchemaElement,
): SchemaElement[] {
  switch (type.type) {
    case 'struct': {
      const fields = type.fields.filter((field) => field.type !== 'unknown');
      if (!fields.length) {
        throw new IcebergError(
          'UNSUPPORTED_FEATURE',
          `Parquet requires a physical column in each struct (${base.name
            }); use Avro or ORC`,
        );
      }
      return [
        { ...base, num_children: fields.length },
        ...fields.flatMap((field) =>
          element(field.type, field.name, field.id, field.required),
        ),
      ];
    }
    case 'list':
      if (type.element === 'unknown') {
        throw new IcebergError(
          'UNSUPPORTED_FEATURE',
          `Parquet cannot write unknown list elements (${base.name}); use Avro`,
        );
      }
      return [
        {
          ...base,
          num_children: 1,
          logical_type: { type: 'LIST' },
          converted_type: 'LIST',
        },
        { name: 'list', repetition_type: 'REPEATED', num_children: 1 },
        ...element(
          type.element,
          'element',
          type['element-id'],
          type['element-required'],
        ),
      ];
    case 'map': {
      const values = type.value === 'unknown' ? [] : element(
        type.value, 'value', type['value-id'], type['value-required'],
      );
      return [
        {
          ...base,
          num_children: 1,
          logical_type: { type: 'MAP' },
          converted_type: 'MAP',
        },
        {
          name: 'key_value',
          repetition_type: 'REPEATED',
          num_children: type.value === 'unknown' ? 1 : 2,
        },
        ...element(type.key, 'key', type['key-id'], true),
        ...values,
      ];
    }
    default:
      return specialPrimitive(type, base);
  }
}

function primitiveElement(
  type: Extract<IcebergType, string>,
  base: SchemaElement,
  id: number | undefined,
): SchemaElement[] {
  switch (type) {
    case 'boolean':
      return [{ ...base, type: 'BOOLEAN' }];
    case 'int':
      return [{ ...base, type: 'INT32' }];
    case 'long':
      return [{ ...base, type: 'INT64' }];
    case 'float':
      return [{ ...base, type: 'FLOAT' }];
    case 'double':
      return [{ ...base, type: 'DOUBLE' }];
    case 'date':
      return [
        {
          ...base,
          type: 'INT32',
          logical_type: { type: 'DATE' },
          converted_type: 'DATE',
        },
      ];
    case 'time':
      return [
        {
          ...base,
          type: 'INT64',
          converted_type: 'TIME_MICROS',
          logical_type: {
            type: 'TIME',
            unit: 'MICROS',
            isAdjustedToUTC: false,
          },
        },
      ];
    case 'timestamp':
    case 'timestamptz':
    case 'timestamp_ns':
    case 'timestamptz_ns': {
      const unit = type.endsWith('_ns') ? 'NANOS' : 'MICROS';
      return [
        {
          ...base,
          type: 'INT64',
          ...(unit === 'MICROS' && { converted_type: 'TIMESTAMP_MICROS' }),
          logical_type: {
            type: 'TIMESTAMP',
            unit,
            isAdjustedToUTC: type.startsWith('timestamptz'),
          },
        },
      ];
    }
    case 'string':
      return [
        {
          ...base,
          type: 'BYTE_ARRAY',
          logical_type: { type: 'STRING' },
          converted_type: 'UTF8',
        },
      ];
    case 'uuid':
      return [
        {
          ...base,
          type: 'FIXED_LEN_BYTE_ARRAY',
          type_length: 16,
          logical_type: { type: 'UUID' },
        },
      ];
    case 'binary':
      return [{ ...base, type: 'BYTE_ARRAY' }];
    case 'file': {
      if (id === undefined) {
        throw new IcebergError(
          'INVALID_ARGUMENT',
          'Parquet FILE requires an Iceberg field ID',
        );
      }
      const fields = fileFields(id);
      return [
        {
          ...base,
          num_children: fields.length,
          logical_type: { type: 'FILE' },
        },
        ...fields.flatMap((field) =>
          element(field.type, field.name, field.id, field.required),
        ),
      ];
    }
    case 'variant':
      return [
        {
          ...base,
          num_children: 2,
          logical_type: { type: 'VARIANT', specification_version: 1 },
        },
        { name: 'metadata', type: 'BYTE_ARRAY', repetition_type: 'REQUIRED' },
        { name: 'value', type: 'BYTE_ARRAY', repetition_type: 'REQUIRED' },
      ];
    default:
      return specialPrimitive(type, base);
  }
}

function specialPrimitive(
  type: Extract<IcebergType, string>,
  base: SchemaElement,
): SchemaElement[] {
  const geospatial = geospatialType(type);
  if (geospatial) {
    return [{ ...base, type: 'BYTE_ARRAY', logical_type: geospatial }];
  }
  const width = fixedSize(type);
  if (width !== undefined) {
    return [{ ...base, type: 'FIXED_LEN_BYTE_ARRAY', type_length: width }];
  }
  const decimal = decimalParts(type);
  if (decimal) {
    const [precision, scale] = decimal;
    if (scale < 0) {
      throw new IcebergError(
        'UNSUPPORTED_FEATURE',
        `Parquet cannot write negative-scale Iceberg decimal ${type}`,
      );
    }
    let physicalType: SchemaElement['type'] = 'FIXED_LEN_BYTE_ARRAY';
    if (precision <= 9) {
      physicalType = 'INT32';
    } else if (precision <= 18) {
      physicalType = 'INT64';
    }
    return [
      {
        ...base,
        precision,
        scale,
        converted_type: 'DECIMAL',
        logical_type: { type: 'DECIMAL', precision, scale },
        type: physicalType,
        ...(physicalType === 'FIXED_LEN_BYTE_ARRAY' &&
          { type_length: signedBytes(10n ** BigInt(precision) - 1n).length }),
      },
    ];
  }
  throw new IcebergError(
    'UNSUPPORTED_FEATURE',
    `Parquet writing does not support ${type}. Use Avro for this schema.`,
  );
}
