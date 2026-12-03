import { requiredValue } from '../../../required-value.js';
import { IcebergError } from '../../../errors.js';
import { types } from 'node:util';
import { jsonDefault } from '../../../metadata/schema/field-values.js';
import type { Field } from '../../../metadata/index.js';
import { object } from '../../../metadata/schema/values.js';
import type { Row } from '../../../rows/index.js';
import { runtimeCodeGeneration } from '../../../runtime/codegen.js';
import { normalizedValue, wellFormed } from '../flat-rows/shape-writer.js';

export type DirectColumn = { field: Field; data: unknown[] | Int32Array };

type DirectRecordWriter = (
  row: Row,
  keys: readonly string[],
  columns: DirectColumn[],
  index: number,
  normalize: typeof normalizedValue,
  defaultValue: typeof jsonDefault,
  wellFormed: typeof String.prototype.isWellFormed,
) => boolean;

type CachedDirectRecordWriter = {
  signature: string;
  writer: DirectRecordWriter | undefined;
};

const directRecordWriters = new WeakMap<Field[], CachedDirectRecordWriter>();

export function isDirectFlatField(
  field: Field,
): field is Field & {
  type: 'boolean' | 'int' | 'long' | 'float' | 'double' | 'string';
} {
  switch (field.type) {
    case 'boolean':
    case 'int':
    case 'long':
    case 'float':
    case 'double':
    case 'string':
      return true;
    default:
      return false;
  }
}

function directFlatRecordWriter(
  fields: Field[],
): DirectRecordWriter | undefined {
  if (
    !runtimeCodeGeneration ||
    fields.length < 2 ||
    fields.length > 8 ||
    !fields.every(isDirectFlatField)
  ) {
    return;
  }
  const signature = JSON.stringify(
    fields.map(({ name, type }) => [name, type]),
  );
  const cached = directRecordWriters.get(fields);
  if (cached?.signature === signature) {
    return cached.writer;
  }
  if (signature.length > 2048) {
    directRecordWriters.set(fields, { signature, writer: undefined });
    return;
  }
  const names = fields.map(({ name }) => JSON.stringify(name));
  const mismatch = names
    .map((name, index) => `keys[${index}] !== ${name}`)
    .join(' || ');
  const targets = fields.map((_, index) => `
    const column${index} = columns[${index}];
    const field${index} = column${index}.field;
    const data${index} = column${index}.data;
  `).join('\n');
  const writes = fields.map((_, index) => `
    {
      const name = field${index}.name;
      const present = Object.hasOwn(row, name);
      const value = present
        ? row[name]
        : defaultValue(
          field${index}.type, field${index}['write-default'], 'write-default',
        );
      data${index}[index] = value;
      const type = field${index}.type;
      let encoded;
      if (
        type === 'int' && typeof value === 'number' &&
        (value | 0) === value
      ) {
        encoded = value | 0;
      } else if (
        type === 'long' && typeof value === 'bigint' &&
        value >= -0x8000000000000000n && value <= 0x7fffffffffffffffn
      ) {
        encoded = value;
      } else if (type === 'double' && typeof value === 'number') {
        encoded = value;
      } else if (type === 'float' && typeof value === 'number') {
        encoded = Math.fround(value);
      } else if (type === 'boolean' && typeof value === 'boolean') {
        encoded = value;
      } else if (
        type === 'string' && typeof value === 'string' &&
        String.prototype.isWellFormed === wellFormed &&
        wellFormed.call(value)
      ) {
        encoded = value;
      } else {
        encoded = normalize(field${index}, data${index}, index, value);
      }
      data${index}[index] = encoded;
    }
  `).join('\n');
  try {
    const generated = new Function(
      'row', 'keys', 'columns', 'index', 'normalize', 'defaultValue',
      'wellFormed',
      `
        if (keys.length !== ${fields.length} || ${mismatch}) return false;
        ${targets}
        ${writes}
        return true;
      `,
    );
    const writer: DirectRecordWriter = (
      row, keys, columns, index, normalize, defaultValue, wellFormed,
    ) => generated.call(
      undefined,
      row,
      keys,
      columns,
      index,
      normalize,
      defaultValue,
      wellFormed,
    ) === true;
    directRecordWriters.set(fields, { signature, writer });
    return writer;
  } catch (error) {
    if (!(error instanceof EvalError)) {
      throw error;
    }
    directRecordWriters.set(fields, { signature, writer: undefined });
  }
}

export function unpackInt32Columns(
  columns: DirectColumn[], capacity: number, used: number,
): void {
  for (const column of columns) {
    const { data } = column;
    const values = new Array<unknown>(capacity);
    for (let row = 0; row < used; row++) {
      values[row] = data[row];
    }
    column.data = values;
  }
}

export interface DirectRecordPrefix {
  columns: DirectColumn[];
  next: number;
  resume?: { row: Row; keys: string[] };
}

export function directFlatRecordColumns(
  fields: Field[],
  input: unknown[],
): DirectRecordPrefix | undefined {
  if (
    types.isProxy(input) ||
    Object.getPrototypeOf(input) !== Array.prototype
  ) {
    return;
  }
  const writer = directFlatRecordWriter(fields);
  if (!writer) {
    return;
  }
  let packedInts = input.length >= 512 && fields.every(
    (field) => field.type === 'int' && field.required,
  );
  const columns: DirectColumn[] = fields.map((field) => ({
    field,
    data: packedInts
      ? new Int32Array(input.length)
      : new Array<unknown>(input.length),
  }));
  for (let next = 0; next < input.length; next++) {
    if (!(next in input)) {
      if (packedInts) {
        unpackInt32Columns(columns, input.length, next);
        packedInts = false;
      }
      continue;
    }
    const row = object(input[next], 'row');
    const keys = Object.keys(row);
    if (!writer(
      row,
      keys,
      columns,
      next,
      normalizedValue,
      jsonDefault,
      wellFormed,
    )) {
      return { columns, next, resume: { row, keys } };
    }
  }
  return { columns, next: input.length };
}

export function mergeDirectColumns(
  prefix: DirectColumn[],
  suffix: { field: Field; data: unknown[] }[],
  start: number,
  input: unknown[],
): DirectColumn[] {
  if (prefix.some(({ data }) => data instanceof Int32Array)) {
    for (let row = start; row < input.length; row++) {
      if (!(row in input)) {
        unpackInt32Columns(prefix, input.length, start);
        break;
      }
    }
  }
  for (const [index, column] of prefix.entries()) {
    const tail = requiredValue(
      suffix[index],
      "mergeDirectColumns suffix element",
    );
    for (let row = 0; row < tail.data.length; row++) {
      if (!Object.hasOwn(tail.data, row)) {
        continue;
      }
      const offset = start + row;
      const value = tail.data[row];
      if (column.data instanceof Int32Array) {
        if (typeof value !== 'number') {
          throw new IcebergError(
            'INTERNAL_ERROR',
            'Expected a number in the packed integer write column',
          );
        }
        column.data[offset] = value;
      } else {
        column.data[offset] = value;
      }
    }
  }
  return prefix;
}
