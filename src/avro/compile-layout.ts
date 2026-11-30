import { getIcebergErrorCode } from '../errors.js';
import { asLong, array, isArray, string } from '../metadata/values.js';
import { AvroWriter } from './datum.js';
import { bindRowReader } from './record-readers.js';
import type { AvroRecordReuseSlot } from './record-readers.js';
import {
  arrayLayout,
  enumLayout,
  fixedLayout,
  invalidDatum,
  isRecordValue,
  mapLayout,
  primitives,
  recordLayout,
  unionLayout,
} from './layout.js';
import type { ArrayProjection, Layout, RecordField } from './layout.js';
import {
  avroFullName,
  avroNamePattern,
  type AvroField,
  type AvroNode,
  type AvroSchema,
} from './schema.js';

function writeUnionDefault(
  branches: readonly Layout[],
  writer: AvroWriter,
  value: unknown,
): void {
  for (const [index, branch] of branches.entries()) {
    const encoded = new AvroWriter(Infinity);
    try {
      writeDefault(branch, encoded, value);
    } catch (error) {
      const code = getIcebergErrorCode(error);
      if (code !== 'INVALID_ARGUMENT' && code !== 'INVALID_METADATA') {
        throw error;
      }
      continue;
    }
    writer.int(index);
    writer.datum(encoded.finishDatum());
    return;
  }
  invalidDatum('union default');
}

function writeDefault(
  type: Layout,
  writer: AvroWriter,
  value: unknown,
): void {
  switch (type.kind) {
    case 'union':
      return writeUnionDefault(type.branches, writer, value);
    case 'long': {
      const long = asLong(
        typeof value === 'string' && /^-?\\d+$/.test(value)
          ? BigInt(value)
          : value,
        'Avro long',
      );
      return type.write(writer, long);
    }
    case 'bytes':
    case 'fixed':
      if (typeof value === 'string') {
        return type.write(writer, Buffer.from(value, 'latin1'));
      }
      break;
    case 'array':
      if (isArray(value)) {
        if (value.length) {
          writer.collectionCount(value.length);
          for (const item of value) {
            writeDefault(type.items, writer, item);
          }
        }
        return writer.int(0);
      }
      break;
    case 'map':
      if (isRecordValue(value)) {
        const entries = Object.entries(value);
        if (entries.length) {
          writer.collectionCount(entries.length);
          for (const [key, item] of entries) {
            writer.string(key);
            writeDefault(type.values, writer, item);
          }
        }
        return writer.int(0);
      }
      break;
    case 'record':
      if (isRecordValue(value)) {
        for (const { name, layout, initial } of type.fields) {
          if (Object.hasOwn(value, name)) {
            writeDefault(layout, writer, value[name]);
          } else if (initial !== undefined) {
            writer.datum(initial);
          } else {
            invalidDatum('record default field ' + name);
          }
        }
        return;
      }
      break;
  }
  type.write(writer, value);
}

function aliases(value: unknown, namespace: string): string[] {
  if (value === undefined) {
    return [];
  }
  return array(value, 'Avro aliases').map(
    (name) => avroFullName(string(name, 'Avro alias'), namespace),
  );
}

class LayoutCompiler {
  private readonly names = new Map<string, Layout>();
  private readonly defaults: Array<[RecordField, unknown]> = [];
  private reusableReads?: Map<object, Layout['read']>;

  constructor(
    private readonly omitDefaults: boolean,
    private readonly projections?: ArrayProjection,
    private readonly reuse?: ReadonlyMap<object, AvroRecordReuseSlot>,
  ) {}

  compile(schema: AvroSchema): Layout {
    const result = this.layout(schema, '');
    for (const [field, value] of this.defaults) {
      const writer = new AvroWriter(Infinity);
      writeDefault(field.layout, writer, value);
      field.initial = writer.finishDatum();
    }
    const reused = typeof schema === 'object'
      ? this.reusableReads?.get(schema) : undefined;
    return reused ? { ...result, read: reused } : result;
  }

  private layout(
    schema: AvroSchema, namespace: string, generateRecordReader = true,
  ): Layout {
    if (Array.isArray(schema)) {
      return unionLayout(
        schema.map((branch) =>
          this.layout(branch, namespace, generateRecordReader),
        ),
      );
    }
    if (typeof schema === 'string') {
      const name = avroFullName(schema, namespace);
      const found = primitives.get(schema) ?? this.names.get(name);
      return found ?? invalidDatum('undefined type name: ' + schema);
    }
    switch (schema.type) {
      case 'array': {
        const projected = this.projections?.get(schema);
        const items = schema.items ?? invalidDatum('items schema');
        return arrayLayout(
          // The projection reads the array directly. Its item layout still
          // validates the element schema and supports named references.
          this.layout(items, namespace, projected === undefined),
          projected,
        );
      }
      case 'map':
        return mapLayout(
          this.layout(
            schema.values ?? invalidDatum('values schema'),
            namespace,
          ),
        );
      case 'record':
      case 'error':
      case 'enum':
      case 'fixed':
        return this.named(schema, namespace, generateRecordReader);
      default:
        return primitives.get(schema.type) ?? invalidDatum(schema.type);
    }
  }

  private named(
    schema: AvroNode, namespace: string, generateRecordReader: boolean,
  ): Layout {
    const name = avroFullName(
      schema.name ?? invalidDatum('type name'),
      typeof schema.namespace === 'string' ? schema.namespace : namespace,
    );
    if (name.split('.').some((part) => !avroNamePattern.test(part))) {
      return invalidDatum('type name: ' + name);
    }
    if (this.names.has(name)) {
      return invalidDatum('duplicate type name: ' + name);
    }
    const scope = name.slice(0, Math.max(0, name.lastIndexOf('.')));
    const named = { name, aliases: aliases(schema.aliases, scope) };
    if (schema.type === 'fixed' || schema.type === 'enum') {
      const result = schema.type === 'fixed'
        ? fixedLayout(named, schema)
        : enumLayout(named, schema);
      this.names.set(name, result);
      return result;
    }
    const fields: RecordField[] = [];
    const result = recordLayout(named, fields);
    this.names.set(name, result);
    const seen = new Set<string>();
    for (const field of schema.fields ?? []) {
      if (!avroNamePattern.test(field.name) || seen.has(field.name)) {
        invalidDatum('record field name: ' + field.name);
      }
      seen.add(field.name);
      fields.push(this.field(field, scope));
    }
    if (this.projections && generateRecordReader) {
      const names = fields.map((field) => field.name);
      const plan = fields.map((field, index) => ({
        index, read: field.layout.read,
      }));
      const read = bindRowReader(names, plan);
      if (read) {
        Object.assign(result, { read });
      }
      const slot = this.reuse?.get(schema);
      if (slot) {
        // Named references keep the ordinary reader. Only the projected
        // entry and its direct file field borrow the cursor's records.
        const reusable = bindRowReader(names, plan.map(({ index, read }) => {
          const type = schema.fields?.[index]?.type;
          return {
            index,
            read: typeof type === 'object'
              ? this.reusableReads?.get(type) ?? read : read,
          };
        }), slot);
        if (reusable) {
          (this.reusableReads ??= new Map()).set(schema, reusable);
        }
      }
    }
    return result;
  }

  private field(schema: AvroField, namespace: string): RecordField {
    const field = {
      name: schema.name,
      aliases: aliases(schema.aliases, ''),
      layout: this.layout(schema.type, namespace),
      initial: undefined,
    };
    if (!this.omitDefaults && schema.default !== undefined) {
      this.defaults.push([field, schema.default]);
    }
    return field;
  }
}

export function compileLayout(
  schema: AvroSchema,
  omitDefaults: boolean,
  projections?: ArrayProjection,
  reuse?: ReadonlyMap<object, AvroRecordReuseSlot>,
): Layout {
  return new LayoutCompiler(omitDefaults, projections, reuse).compile(schema);
}
