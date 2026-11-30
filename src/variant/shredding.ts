import {
  variantDecimals, type VariantDecimalType,
} from './scalar.js';
import { IcebergError } from '../errors.js';
import type { SchemaElement } from '../parquet/types.js';
import { signedBytes } from '../values/index.js';
import {
  maxVariantObservationDepth,
  maxVariantShreddedFieldCount,
} from './limits.js';
import {
  encodeVariantObject,
  variantArrayItems,
  variantDictionary,
  variantObjectMembers,
} from './index.js';
import type { Variant, VariantDictionary } from './index.js';
import {
  readVariantPrimitive,
  variantDecimalDigits,
  variantDecimalType,
  variantIntegerType,
  variantType,
  VariantType as ValueType,
  variantTypeFamily,
} from './values.js';

interface Observations {
  type?: ValueType;
  mixed: boolean;
  count: number;
  scale: number;
  integerDigits: number;
  fields?: Map<string, Observations>;
  items?: Observations;
}

type Layout =
  | { type: ValueType.Object; fields: Map<string, Layout> }
  | { type: ValueType.Array; items: Layout }
  | {
      type: Exclude<ValueType, ValueType.Object | ValueType.Array>;
      element: SchemaElement;
    };

interface ShreddedValue {
  value: Uint8Array | null;
  typed_value: unknown;
}

const typedName = 'typed_value';
const optional: Required<Pick<SchemaElement, 'name' | 'repetition_type'>> = {
  name: typedName,
  repetition_type: 'OPTIONAL',
};
const optionalValue: SchemaElement = {
  name: 'value',
  type: 'BYTE_ARRAY',
  repetition_type: 'OPTIONAL',
};

export function variantInferenceRows(
  properties: Readonly<Record<string, string>>,
): number {
  if (properties['write.parquet.shred-variants']?.toLowerCase() !== 'true') {
    return 0;
  }
  const key = 'write.parquet.variant-inference-buffer-size';
  const value = properties[key];
  if (value === undefined) {
    return 100;
  }
  const rows = /^\+?\d+$/.test(value) ? Number(value) : 0;
  if (!Number.isInteger(rows) || rows < 1 || rows > 0x7fffffff) {
    throw new IcebergError(
      'INVALID_ARGUMENT',
      `Invalid property ${key}=${value}`,
    );
  }
  return rows;
}

function newObservations(): Observations {
  return { count: 0, mixed: false, scale: 0, integerDigits: 0 };
}

function observe(
  node: Observations,
  bytes: Uint8Array,
  dictionary: () => VariantDictionary,
  depth: number,
): void {
  const type = variantTypeFamily(variantType(bytes));
  if (type === ValueType.Null) {
    return;
  }
  node.count++;
  if (node.mixed) {
    return;
  }
  const previous = node.type;
  if (previous === undefined || previous === type) {
    node.type = type;
  } else if (
    (variantIntegerType(previous) && variantIntegerType(type)) ||
    (variantDecimalType(previous) && variantDecimalType(type))
  ) {
    node.type = Math.max(previous, type);
  } else {
    node.mixed = true;
    return;
  }
  if (variantDecimalType(type)) {
    const unscaled = readVariantPrimitive(bytes, type);
    const scale = bytes[1];
    if (typeof unscaled !== 'bigint' || scale === undefined) {
      return;
    }
    node.scale = Math.max(node.scale, scale);
    node.integerDigits = Math.max(
      node.integerDigits,
      variantDecimalDigits(unscaled) - scale,
    );
  }
  if (depth >= maxVariantObservationDepth) {
    return;
  }
  if (type === ValueType.Object) {
    const fields = (node.fields ??= new Map());
    for (const [name, member] of variantObjectMembers(bytes, dictionary())) {
      let field = fields.get(name);
      if (!field) {
        if (fields.size >= maxVariantShreddedFieldCount) {
          continue;
        }
        fields.set(name, (field = newObservations()));
      }
      observe(field, member.bytes, dictionary, depth + 1);
    }
  } else if (type === ValueType.Array) {
    const items = (node.items ??= newObservations());
    for (const item of variantArrayItems(bytes)) {
      observe(items, item, dictionary, depth + 1);
    }
  }
}

function decimalElement(
  type: VariantDecimalType,
  node: Observations,
): SchemaElement {
  const { width, min: lower, max: upper } = variantDecimals[type];
  const scale = Math.min(node.scale, upper - node.integerDigits);
  const precision = Math.max(lower, node.integerDigits + scale);
  return {
    ...optional,
    converted_type: 'DECIMAL',
    precision,
    scale,
    logical_type: { type: 'DECIMAL', precision, scale },
    ...(() => {
      if (width === 4) {
        return { type: 'INT32' };
      }
      if (width === 8) {
        return { type: 'INT64' };
      }
      return {
        type: 'FIXED_LEN_BYTE_ARRAY',
        type_length: signedBytes(10n ** BigInt(precision) - 1n).length,
      };
    })(),
  };
}

function timestampElement(type: ValueType): SchemaElement {
  const nanos =
    type === ValueType.TimestampTzNanos || type === ValueType.TimestampNanos;
  return {
    ...optional,
    type: 'INT64',
    ...(nanos ? {} : { converted_type: 'TIMESTAMP_MICROS' }),
    logical_type: {
      type: 'TIMESTAMP',
      unit: nanos ? 'NANOS' : 'MICROS',
      isAdjustedToUTC:
        type === ValueType.TimestampTz || type === ValueType.TimestampTzNanos,
    },
  };
}

function scalarElement(
  type: ValueType,
  node: Observations,
): SchemaElement | undefined {
  switch (type) {
    case ValueType.True:
      return { ...optional, type: 'BOOLEAN' };
    case ValueType.Int8:
    case ValueType.Int16:
      return {
        ...optional,
        type: 'INT32',
        converted_type: type === ValueType.Int8 ? 'INT_8' : 'INT_16',
        logical_type: {
          type: 'INTEGER',
          bitWidth: type === ValueType.Int8 ? 8 : 16,
          isSigned: true,
        },
      };
    case ValueType.Int32:
      return { ...optional, type: 'INT32' };
    case ValueType.Int64:
      return { ...optional, type: 'INT64' };
    case ValueType.Float:
      return { ...optional, type: 'FLOAT' };
    case ValueType.Double:
      return { ...optional, type: 'DOUBLE' };
    case ValueType.Decimal4:
    case ValueType.Decimal8:
    case ValueType.Decimal16:
      return decimalElement(type, node);
    case ValueType.Date:
      return {
        ...optional,
        type: 'INT32',
        converted_type: 'DATE',
        logical_type: { type: 'DATE' },
      };
    case ValueType.Time:
      return {
        ...optional,
        type: 'INT64',
        converted_type: 'TIME_MICROS',
        logical_type: { type: 'TIME', unit: 'MICROS', isAdjustedToUTC: false },
      };
    case ValueType.TimestampTz:
    case ValueType.Timestamp:
    case ValueType.TimestampTzNanos:
    case ValueType.TimestampNanos:
      return timestampElement(type);
    case ValueType.String:
      return {
        ...optional,
        type: 'BYTE_ARRAY',
        converted_type: 'UTF8',
        logical_type: { type: 'STRING' },
      };
    case ValueType.Binary:
      return { ...optional, type: 'BYTE_ARRAY' };
    case ValueType.Uuid:
      return {
        ...optional,
        type: 'FIXED_LEN_BYTE_ARRAY',
        type_length: 16,
        logical_type: { type: 'UUID' },
      };
  }
}

function compareNames(left: string, right: string): number {
  if (left < right) {
    return -1;
  }
  if (left > right) {
    return 1;
  }
  return 0;
}

function infer(node: Observations, sampleValues: number): Layout | undefined {
  if (node.mixed || node.type === undefined) {
    return;
  }
  const type = node.type;
  if (type === ValueType.Object) {
    const fields = new Map<string, Layout>();
    const common = [...(node.fields ?? [])]
      .filter(([, child]) => child.count >= sampleValues / 10)
      .sort(
        ([left, a], [right, b]) =>
          b.count - a.count || compareNames(left, right),
      )
      .slice(0, 300)
      .sort(([left], [right]) => compareNames(left, right));
    for (const [name, child] of common) {
      const layout = infer(child, sampleValues);
      if (layout) {
        fields.set(name, layout);
      }
    }
    return fields.size ? { type, fields } : undefined;
  }
  if (type === ValueType.Array) {
    const items = node.items && infer(node.items, sampleValues);
    return items ? { type, items } : undefined;
  }
  const element = scalarElement(type, node);
  if (element) {
    return { type, element };
  }
}

function typedElements(layout: Layout): SchemaElement[] {
  if (layout.type === ValueType.Object) {
    return [
      { ...optional, num_children: layout.fields.size },
      ...Array.from(layout.fields, ([name, child]): SchemaElement[] => [
        { name, num_children: 2, repetition_type: 'REQUIRED' },
        optionalValue,
        ...typedElements(child),
      ]).flat(),
    ];
  }
  if (layout.type === ValueType.Array) {
    return [
      {
        ...optional,
        num_children: 1,
        logical_type: { type: 'LIST' },
        converted_type: 'LIST',
      },
      { name: 'list', repetition_type: 'REPEATED', num_children: 1 },
      { name: 'element', repetition_type: 'REQUIRED', num_children: 2 },
      optionalValue,
      ...typedElements(layout.items),
    ];
  }
  return [layout.element];
}

function shred(
  layout: Layout,
  bytes: Uint8Array,
  dictionary: () => VariantDictionary,
): ShreddedValue {
  const type = variantTypeFamily(variantType(bytes));
  if (type !== layout.type) {
    return { value: bytes, typed_value: null };
  }
  if (layout.type === ValueType.Object) {
    const rest = variantObjectMembers(bytes, dictionary());
    const typed = Object.fromEntries(
      Array.from(layout.fields, ([name, child]) => {
        const field = rest.get(name);
        rest.delete(name);
        return [
          name,
          field
            ? shred(child, field.bytes, dictionary)
            : { value: null, typed_value: null },
        ];
      }),
    );
    return {
      value: rest.size ? encodeVariantObject(rest) : null,
      typed_value: typed,
    };
  }
  if (layout.type === ValueType.Array) {
    return {
      value: null,
      typed_value: Array.from(variantArrayItems(bytes), (item) =>
        shred(layout.items, item, dictionary),
      ),
    };
  }
  const typed = readVariantPrimitive(bytes, type);
  const { precision, scale } = layout.element;
  const decimalFits =
    !variantDecimalType(type) ||
    (typeof typed === 'bigint' &&
      precision !== undefined &&
      bytes[1] === scale &&
      variantDecimalDigits(typed) <= precision);
  // Keep the original bits of NaNs.
  return typed === undefined || Number.isNaN(typed) || !decimalFits
    ? { value: bytes, typed_value: null }
    : { value: null, typed_value: typed };
}

function dictionaryFor(metadata: Uint8Array): () => VariantDictionary {
  let dictionary: VariantDictionary | undefined;
  return () => (dictionary ??= variantDictionary(metadata));
}

export function planVariantShredding(
  values: readonly (Variant | null)[],
  sampleRows: number,
) {
  const root = newObservations();
  for (const row of values.slice(0, sampleRows)) {
    if (row) {
      observe(root, row.value, dictionaryFor(row.metadata), 0);
    }
    if (root.mixed) {
      return;
    }
  }
  const layout = infer(root, root.count);
  if (!layout) {
    return;
  }
  return {
    elements: [optionalValue, ...typedElements(layout)],
    encode(input: readonly (Variant | null)[]) {
      return input.map(
        (row) =>
          row && {
            metadata: row.metadata,
            ...shred(layout, row.value, dictionaryFor(row.metadata)),
          },
      );
    },
  };
}
