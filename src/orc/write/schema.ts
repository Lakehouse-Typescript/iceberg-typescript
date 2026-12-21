import { orcAttribute } from '../constants.js';
import { IcebergError } from '../../errors.js';
import { isVectorType } from '../../metadata/schema/vector.js';
import { fileFields } from '../../values/file-value.js';
import { geospatialType } from '../../geospatial/index.js';
import { decimalParts, fixedSize } from '../../metadata/index.js';
import type { Field, IcebergType, Schema } from '../../metadata/index.js';
import { OrcKind } from '../schema.js';
import { OrcProtoWriter } from './wire.js';

type ColumnField = Omit<Field, 'id'> & { id?: number };

export interface OrcWriteColumn {
  column: number;
  field: ColumnField;
  kind: OrcKind;
  fields: readonly ColumnField[];
  children: OrcWriteColumn[];
  attributes: Map<string, string>;
  decimal?: [precision: number, scale: number];
}

const kinds: Readonly<Record<string, OrcKind>> = {
  boolean: OrcKind.Boolean,
  int: OrcKind.Int,
  long: OrcKind.Long,
  time: OrcKind.Long,
  date: OrcKind.Date,
  float: OrcKind.Float,
  double: OrcKind.Double,
  string: OrcKind.String,
  binary: OrcKind.Binary,
  uuid: OrcKind.Binary,
  timestamp: OrcKind.Timestamp,
  timestamp_ns: OrcKind.Timestamp,
  timestamptz: OrcKind.TimestampInstant,
  timestamptz_ns: OrcKind.TimestampInstant,
  variant: OrcKind.Struct,
  file: OrcKind.Struct,
};

function collectionFields(
  type: Exclude<IcebergType, string>,
  name: string,
): { kind: OrcKind; fields: readonly Field[] } {
  switch (type.type) {
    case 'struct':
      return { kind: OrcKind.Struct, fields: type.fields };
    case 'list':
      if (type.element === 'unknown') {
        throw new IcebergError(
          'UNSUPPORTED_FEATURE',
          `ORC cannot write unknown list elements (${name}); use Avro`,
        );
      }
      return {
        kind: OrcKind.List,
        fields: [
          {
            id: type['element-id'],
            name: 'element',
            required: type['element-required'],
            type: type.element,
          },
        ],
      };
    case 'map':
      if (type.value === 'unknown') {
        throw new IcebergError(
          'UNSUPPORTED_FEATURE',
          `ORC cannot write unknown map values (${name}); use Avro`,
        );
      }
      return {
        kind: OrcKind.Map,
        fields: [
          { id: type['key-id'], name: 'key', required: true, type: type.key },
          {
            id: type['value-id'],
            name: 'value',
            required: type['value-required'],
            type: type.value,
          },
        ],
      };
  }
}

function schemaNode(column: number, field: ColumnField): OrcWriteColumn {
  const { id, required, type } = field;
  const attributes = new Map<string, string>();
  if (id !== undefined) {
    attributes.set(orcAttribute.fieldId, String(id));
    attributes.set(orcAttribute.required, String(required));
  }
  if (typeof type !== 'string') {
    return {
      column,
      field,
      ...collectionFields(type, field.name),
      children: [],
      attributes,
    };
  }
  if (isVectorType(type)) {
    throw new IcebergError(
      'UNSUPPORTED_FEATURE', 'ORC does not support vectors',
    );
  }
  const fixed = fixedSize(type);
  const decimal = decimalParts(type);
  if (decimal && decimal[0] - decimal[1] > 38) {
    throw new IcebergError(
      'UNSUPPORTED_FEATURE',
      `ORC cannot write ${type}: physical decimal precision exceeds 38`,
    );
  }
  const geo = geospatialType(type);
  let kind: OrcKind | undefined;
  if (decimal) {
    kind = OrcKind.Decimal;
  } else if (fixed !== undefined || geo) {
    kind = OrcKind.Binary;
  } else {
    kind = kinds[type];
  }
  if (kind === undefined) {
    throw new IcebergError(
      'UNSUPPORTED_FEATURE',
      `ORC writing does not support ${type}`,
    );
  }
  let fields: ColumnField[] = [];
  if (type === 'time') {
    attributes.set(orcAttribute.longType, 'TIME');
  }
  if (kind === OrcKind.Timestamp || kind === OrcKind.TimestampInstant) {
    attributes.set(
      orcAttribute.timestampUnit,
      type.endsWith('_ns') ? 'NANOS' : 'MICROS',
    );
  }
  if (type === 'uuid') {
    attributes.set(orcAttribute.binaryType, 'UUID');
  }
  if (fixed !== undefined) {
    attributes.set(orcAttribute.binaryType, 'FIXED');
    attributes.set(orcAttribute.length, String(fixed));
  }
  if (geo) {
    attributes.set(orcAttribute.binaryType, geo.type);
  }
  if (type === 'variant') {
    attributes.set(orcAttribute.structType, 'VARIANT');
    fields = [
      { type: 'binary', name: 'metadata', required: true },
      { type: 'binary', name: 'value', required: true },
    ];
  } else if (type === 'file') {
    if (id === undefined) {
      throw new IcebergError(
        'INVALID_ARGUMENT',
        'ORC FILE requires an Iceberg field ID',
      );
    }
    attributes.set(orcAttribute.structType, 'FILE');
    fields = fileFields(id);
  }
  return {
    column,
    field,
    kind,
    fields,
    children: [],
    attributes,
    ...(decimal && { decimal }),
  };
}

export function orcWriteSchema(schema: Schema): OrcWriteColumn[] {
  const columns: OrcWriteColumn[] = [];
  const add = (field: ColumnField): OrcWriteColumn => {
    const node = schemaNode(columns.length, field);
    columns.push(node);
    for (const child of node.fields) {
      if (child.type !== 'unknown') {
        node.children.push(add(child));
      }
    }
    return node;
  };
  add({ name: 'row', type: schema, required: true });
  return columns;
}

export function orcTypeMessage(node: OrcWriteColumn): OrcProtoWriter {
  const type = new OrcProtoWriter().uint(1, node.kind).packed(
    2,
    node.children.map((child) => child.column),
  );
  if (node.kind === OrcKind.Struct) {
    for (const child of node.children) {
      type.text(3, child.field.name);
    }
  }
  if (node.decimal) {
    const scale = node.decimal[1];
    type
      .uint(5, node.decimal[0] - Math.min(0, scale))
      .uint(6, Math.max(0, scale));
  }
  for (const [key, value] of node.attributes) {
    type.message(7, new OrcProtoWriter().text(1, key).text(2, value));
  }
  return type;
}
