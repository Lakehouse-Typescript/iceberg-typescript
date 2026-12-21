import { arrowIcebergType } from './metadata.js';
import type { Type } from 'apache-arrow/enum';
import type { RecordBatch } from 'apache-arrow/recordbatch';
import { Field, Schema } from 'apache-arrow/schema';
import {
  Binary,
  Bool,
  DateDay,
  Decimal,
  Dictionary,
  FixedSizeBinary,
  Float16,
  Float32,
  Float64,
  Int8,
  Int16,
  Int32,
  Int64,
  List,
  Map_,
  Null,
  Struct,
  TimeMicrosecond,
  TimestampMicrosecond,
  TimestampNanosecond,
  Uint32,
  Utf8,
} from 'apache-arrow/type';
import type { DataType, TypeMap } from 'apache-arrow/type';
import { IcebergError } from '../errors.js';
import { fileStruct } from '../values/file-value.js';
import { geospatialType } from '../geospatial/index.js';
import { isLineageMetadataId } from '../metadata/schema/columns.js';
import {
  decimalParts,
  fixedSize,
  lineageFields,
} from '../metadata/schema/schema.js';
import type {
  Field as IcebergField,
  FormatVersion,
  IcebergType,
  Schema as IcebergSchema,
} from '../metadata/index.js';
import type { ColumnScanOptions } from '../scan/planning/options.js';
import { projectedFields } from '../scan/projection.js';
import { isVectorType, requireVectorParts } from '../metadata/schema/vector.js';

export interface ArrowValueType extends DataType<Type, ArrowColumns> {
  readonly TArray: unknown;
  readonly TOffsetArray: unknown;
  readonly TValue: unknown;
  readonly ArrayType: unknown;
}

export type ArrowColumns = Record<string, ArrowValueType>;
export type ArrowBatch = RecordBatch<ArrowColumns>;

class ScanArrowSchema extends Schema<ArrowColumns> {
  override assign<R extends TypeMap>(
    schema: Schema<R>,
  ): Schema<ArrowColumns & R>;
  override assign<R extends TypeMap>(
    ...fields: (Field<R[keyof R]> | Field<R[keyof R]>[])[]
  ): Schema<ArrowColumns & R>;
  override assign(
    ...args: [Schema<TypeMap>] | (Field<DataType> | Field<DataType>[])[]
  ): Schema<TypeMap> {
    const first = args[0];
    const { fields } = this;
    // RecordBatch passes back the same fields when their lengths already match.
    if (
      args.length === 1 &&
      Array.isArray(first) &&
      first.length === fields.length &&
      fields.every((field, index) => first[index] === field)
    ) {
      return new Schema(
        fields.map((field) =>
          field.clone({ metadata: new Map(field.metadata) }),
        ),
        new Map(this.metadata),
        new Map(this.dictionaries),
      );
    }
    if (first instanceof Schema) {
      return super.assign(first);
    }
    return super.assign(
      ...args.filter(
        (field): field is Field<DataType> | Field<DataType>[] =>
          !(field instanceof Schema),
      ),
    );
  }
}

function arrowVectorType(type: string): ArrowValueType {
  const { element } = requireVectorParts(type);
  let physical: ArrowValueType;
  switch (element) {
    case 'int8': physical = new Int8(); break;
    case 'int16': physical = new Int16(); break;
    case 'int32': physical = new Int32(); break;
    case 'int64': physical = new Int64(); break;
    case 'float16': physical = new Float16(); break;
    case 'float32': physical = new Float32(); break;
    case 'float64': physical = new Float64(); break;
  }
  return new List(new Field('element', physical, false));
}

function arrowNestedType(type: Exclude<IcebergType, string>): ArrowValueType {
  switch (type.type) {
      case 'struct':
        return new Struct<ArrowColumns>(
          type.fields.map((field) => arrowField(field)),
        );
      case 'list':
        return new List<ArrowValueType>(
          arrowField({
            name: 'element',
            id: type['element-id'],
            type: type.element,
            required: type['element-required'],
          }),
        );
      case 'map': {
        const key = arrowField({
          name: 'key',
          id: type['key-id'],
          type: type.key,
          required: true,
        });
        const value = arrowField({
          name: 'value',
          id: type['value-id'],
          type: type.value,
          required: type['value-required'],
        });
        return new Map_<ArrowValueType, ArrowValueType>(
          new Field(
            'entries',
            new Struct<{ key: ArrowValueType; value: ArrowValueType }>([
              key,
              value,
            ]),
            false,
          ),
        );
      }
  }
}

function arrowType(type: IcebergType): ArrowValueType {
  if (typeof type !== 'string') {
    return arrowNestedType(type);
  }
  if (isVectorType(type)) {
    return arrowVectorType(type);
  }
  switch (type) {
    case 'boolean':
      return new Bool();
    case 'int':
      return new Int32();
    case 'long':
      return new Int64();
    case 'float':
      return new Float32();
    case 'double':
      return new Float64();
    case 'date':
      return new DateDay();
    case 'time':
      return new TimeMicrosecond();
    case 'timestamp':
      return new TimestampMicrosecond();
    case 'timestamptz':
      return new TimestampMicrosecond('UTC');
    case 'timestamp_ns':
      return new TimestampNanosecond();
    case 'timestamptz_ns':
      return new TimestampNanosecond('UTC');
    case 'string':
      return new Utf8();
    case 'uuid':
      return new FixedSizeBinary(16);
    case 'binary':
      return new Binary();
    case 'unknown':
      return new Null();
    case 'variant':
      return new Struct<{ metadata: Binary; value: Binary }>([
        new Field('metadata', new Binary(), false),
        new Field('value', new Binary(), false),
      ]);
  }
  const decimal = decimalParts(type);
  if (decimal) {
    return new Decimal(decimal[1], decimal[0], 128);
  }
  const width = fixedSize(type);
  if (width !== undefined) {
    return new FixedSizeBinary(width);
  }
  if (geospatialType(type)) {
    return new Binary();
  }
  throw new IcebergError(
    'UNSUPPORTED_FEATURE',
    `Unsupported Iceberg type for Arrow: ${type}`,
  );
}

function arrowField(
  field: IcebergField,
  topLevel = false,
): Field<ArrowValueType> {
  const metadata = new Map([['PARQUET:field_id', String(field.id)]]);
  if (field.doc !== undefined) {
    metadata.set('iceberg.doc', field.doc);
  }
  const type = field.type;
  if (typeof type === 'string') {
    metadata.set(arrowIcebergType, type);
    if (type === 'uuid' || type === 'variant') {
      metadata.set(
        'ARROW:extension:name',
        type === 'uuid' ? 'arrow.uuid' : 'arrow.parquet.variant',
      );
      metadata.set('ARROW:extension:metadata', '');
    } else {
      const geo = topLevel ? geospatialType(type) : undefined;
      if (geo) {
        metadata.set('ARROW:extension:name', 'geoarrow.wkb');
        metadata.set(
          'ARROW:extension:metadata',
          JSON.stringify({
            crs: geo.crs,
            ...(/^[\w.-]+:[\w.-]+$/.test(geo.crs) && {
              crs_type: 'authority_code',
            }),
            ...(geo.type === 'GEOGRAPHY' && {
              edges: geo.algorithm.toLowerCase(),
            }),
          }),
        );
      }
    }
  }
  return new Field(
    field.name,
    arrowType(type === 'file' ? fileStruct(field.id) : type),
    !field.required,
    metadata,
  );
}

export function scanArrowLayout(
  schema: IcebergSchema,
  options: ColumnScanOptions,
  version: FormatVersion = 3,
) {
  const projection = projectedFields(
    schema,
    options.columns,
    options.caseSensitive,
  );
  const additional = options.lineage
    ? lineageFields(
        schema.fields.filter((field) => !isLineageMetadataId(field.id)),
        version,
      ).filter((field) => !projection.some((item) => item.id === field.id))
    : [];
  let dictionaryId = 0;
  const fields = (
    additional.length ? [...projection, ...additional] : projection
  ).map((field) => {
    const output = arrowField(field, true);
    if (
      options.arrowStringEncoding !== 'utf8' &&
      field.type === 'string'
    ) {
      return new Field<ArrowValueType>(
        output.name,
        new Dictionary(new Utf8(), new Uint32(), dictionaryId++, false),
        output.nullable,
        output.metadata,
      );
    }
    return output;
  });
  const metadata = new Map([
    ['iceberg.schema-id', String(schema['schema-id'])],
  ]);
  const uniqueFields =
    fields.length < 2 ||
    new Set(fields.map((field) => field.name)).size === fields.length;
  const outputSchema = uniqueFields
    ? new ScanArrowSchema(fields, metadata)
    : new Schema<ArrowColumns>(fields, metadata);
  const struct = new Struct<ArrowColumns>(fields);
  return { fields, outputSchema, struct, uniqueFields };
}
