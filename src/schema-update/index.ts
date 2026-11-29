import { fieldDefaultKeys } from '../metadata/field-values.js';
import { IcebergError } from '../errors.js';
import { isDeepStrictEqual } from 'node:util';
import { allowsPrimitivePromotion } from '../values/index.js';
import { fileChildCount } from '../values/file.js';
import type { ColumnReference } from '../metadata/fields.js';
import {
  MAX_USER_FIELD_ID,
  schemaFor,
  validateSchema,
} from '../metadata/index.js';
import type {
  Field,
  FormatVersion,
  IcebergType,
  ListType,
  MapType,
  Primitive,
  Schema,
  TableMetadata,
} from '../metadata/index.js';
import { rekeyDefault } from './defaults.js';
import { assignFieldIds, assignTypeIds } from './field-ids.js';

export { rekeyDefault } from './defaults.js';

export interface AddColumnOptions {
  parent?: ColumnReference;
  required?: boolean;
  doc?: string;
  defaultValue?: unknown;
}

export type SchemaEdit = (update: SchemaUpdate) => void | SchemaUpdate;

function pathParts(
  fields: readonly Field[],
  ref: ColumnReference,
): readonly string[] {
  if (typeof ref !== 'string') {
    return ref;
  }
  return fields.some((field) => field.name === ref) ? [ref] : ref.split('.');
}

function parentFields(
  type: IcebergType,
  remaining: readonly string[],
): Field[] | undefined {
  if (typeof type === 'string') {
    return;
  }
  if (type.type === 'struct') {
    if (!remaining.length) {
      return type.fields;
    }
    const child = type.fields.find((field) => field.name === remaining[0]);
    if (child) {
      return parentFields(child.type, remaining.slice(1));
    }
    return;
  }
  if (type.type === 'list') {
    return parentFields(
      type.element,
      remaining[0] === 'element' ? remaining.slice(1) : remaining,
    );
  }
  if (remaining[0] === 'key') {
    throw new IcebergError('INVALID_OPERATION', 'Cannot edit map keys');
  }
  return parentFields(
    type.value,
    remaining[0] === 'value' ? remaining.slice(1) : remaining,
  );
}

type StructColumn = { field: Field; siblings: Field[] };
type LocatedColumn = StructColumn | ListType | MapType;

function findColumn(
  type: IcebergType,
  path: readonly string[],
): LocatedColumn | undefined {
  if (!path.length || typeof type === 'string') {
    return;
  }
  const name = path[0];
  if (type.type === 'struct') {
    const field = type.fields.find((item) => item.name === name);
    if (field) {
      return path.length === 1
        ? { field, siblings: type.fields }
        : findColumn(field.type, path.slice(1));
    }
    return;
  }
  if (type.type === 'list') {
    if (name === 'element' && path.length === 1) {
      return type;
    }
    return findColumn(type.element, name === 'element' ? path.slice(1) : path);
  }
  if (name === 'key') {
    throw new IcebergError('INVALID_OPERATION', 'Cannot edit map keys');
  }
  if (name === 'value' && path.length === 1) {
    return type;
  }
  return findColumn(type.value, name === 'value' ? path.slice(1) : path);
}

function locateColumn(schema: Schema, ref: ColumnReference): LocatedColumn {
  const path = pathParts(schema.fields, ref);
  const found = findColumn(schema, path);
  if (!found) {
    throw new IcebergError(
      'INVALID_ARGUMENT',
      `Unknown column ${path.join('.')}`,
    );
  }
  return found;
}

function locate(schema: Schema, ref: ColumnReference): StructColumn {
  const column = locateColumn(schema, ref);
  if (!('field' in column)) {
    throw new IcebergError(
      'INVALID_OPERATION', 'This edit requires a named struct field',
    );
  }
  return column;
}

function checkName(
  fields: readonly Field[],
  name: string,
  current?: Field,
): void {
  if (
    typeof name !== 'string' ||
    !name ||
    fields.some((field) => field !== current && field.name === name)
  ) {
    throw new IcebergError(
      'INVALID_ARGUMENT',
      `Invalid or duplicate column name ${name}`,
    );
  }
}

type UnionContext = { version: FormatVersion; nextId: () => number };

function unionNestedTypes(
  before: Exclude<IcebergType, string>,
  incoming: Exclude<IcebergType, string>,
  context: UnionContext,
): IcebergType | undefined {
  if (before.type === 'struct' && incoming.type === 'struct') {
    return {
      ...before,
      fields: unionFields(before.fields, incoming.fields, context),
    };
  }
  if (before.type === 'list' && incoming.type === 'list') {
    return {
      ...before,
      element: unionTypes(
        before.element,
        incoming.element,
        before['element-id'],
        context,
      ),
      'element-required':
        before['element-required'] && incoming['element-required'],
    };
  }
  if (before.type === 'map' && incoming.type === 'map') {
    if (
      !isDeepStrictEqual(
        before.key,
        unionTypes(before.key, incoming.key, before['key-id'], context),
      )
    ) {
      throw new IcebergError('INVALID_OPERATION', 'Cannot change a map key');
    }
    return {
      ...before,
      value: unionTypes(
        before.value,
        incoming.value,
        before['value-id'],
        context,
      ),
      'value-required':
        before['value-required'] && incoming['value-required'],
    };
  }
}

function unionTypes(
  before: IcebergType,
  incoming: IcebergType,
  id: number,
  context: UnionContext,
): IcebergType {
  const { version, nextId } = context;
  if (before === 'unknown' && incoming === 'file' && version >= 4) {
    for (let offset = 1; offset <= fileChildCount; offset++) {
      if (nextId() !== id + offset) {
        throw new IcebergError(
          'DATA_SIZE_LIMIT',
          `File field ID ${id} requires six unassigned IDs after it`,
        );
      }
    }
    return incoming;
  }
  if (typeof before === 'string' && typeof incoming === 'string') {
    if (allowsPrimitivePromotion(incoming, before, version)) {
      return before;
    }
    if (allowsPrimitivePromotion(before, incoming, version)) {
      return incoming;
    }
  }
  if (before === 'unknown' && incoming !== 'file' && version >= 3) {
    return assignTypeIds(incoming, nextId);
  }
  if (incoming === 'unknown' && version >= 3) {
    return before;
  }
  if (typeof before !== 'string' && typeof incoming !== 'string') {
    const nested = unionNestedTypes(before, incoming, context);
    if (nested) {
      return nested;
    }
  }
  const name = (type: IcebergType) =>
    typeof type === 'string' ? type : type.type;
  throw new IcebergError(
    'UNSUPPORTED_FEATURE',
    `Cannot union incompatible types ${name(before)} and ${name(incoming)}`,
  );
}

function unionFields(
  before: readonly Field[],
  incoming: readonly Field[],
  context: UnionContext,
): Field[] {
  const beforeByName = new Map(before.map((field) => [field.name, field]));
  const updates = new Map<string, Field>();
  const additions: Field[] = [];
  for (const field of incoming) {
    const old = beforeByName.get(field.name);
    if (!old) {
      additions.push(field);
      continue;
    }
    const type = unionTypes(old.type, field.type, old.id, context);
    const result: Field = {
      ...old,
      type,
      required: old.required && field.required,
    };
    if (field.doc !== undefined) {
      result.doc = field.doc;
    }
    if (old['initial-default'] !== undefined) {
      result['initial-default'] = rekeyDefault(
        old.type,
        type,
        old['initial-default'],
      );
    }
    if (field['write-default'] != null) {
      result['write-default'] = rekeyDefault(
        field.type,
        type,
        field['write-default'],
        true,
      );
    } else if (old['write-default'] !== undefined) {
      result['write-default'] = rekeyDefault(
        old.type,
        type,
        old['write-default'],
      );
    }
    updates.set(field.name, result);
  }
  return [
    ...before.map((field) => updates.get(field.name) ?? field),
    ...additions.map((field) =>
      assignFieldIds({ ...field, required: false }, context.nextId),
    ),
  ];
}

export class SchemaUpdate {
  readonly #schema: Schema;
  #lastId: number;

  constructor(
    schema: Schema,
    lastId: number,
    private readonly version: FormatVersion,
  ) {
    this.#schema = structuredClone(schema);
    this.#lastId = lastId;
  }

  addColumn(
    name: string,
    type: IcebergType,
    options: AddColumnOptions = {},
  ): this {
    const { parent, required = false, doc, defaultValue } = options;
    const fields =
      parent === undefined
        ? this.#schema.fields
        : parentFields(this.#schema, pathParts(this.#schema.fields, parent));
    if (!fields) {
      throw new IcebergError(
        'INVALID_ARGUMENT',
        `Column parent ${String(parent)} must identify a struct`,
      );
    }
    checkName(fields, name);
    const field = structuredClone({
      name,
      type,
      required,
      ...(doc !== undefined && { doc }),
      ...(defaultValue != null && {
        'initial-default': defaultValue,
        'write-default': defaultValue,
      }),
    });
    fields.push(assignFieldIds(field, this.nextId));
    return this;
  }

  renameColumn(ref: ColumnReference, name: string): this {
    const { field, siblings } = locate(this.#schema, ref);
    checkName(siblings, name, field);
    field.name = name;
    return this;
  }

  deleteColumn(ref: ColumnReference): this {
    const { field, siblings } = locate(this.#schema, ref);
    siblings.splice(siblings.indexOf(field), 1);
    return this;
  }

  updateColumn(ref: ColumnReference, type: Primitive): this {
    const column = locateColumn(this.#schema, ref);
    let before: IcebergType;
    if ('field' in column) {
      before = column.field.type;
    } else {
      before = column.type === 'list' ? column.element : column.value;
    }
    if (before === type) {
      return this;
    }
    if (typeof before !== 'string' ||
      !allowsPrimitivePromotion(before, type, this.version)) {
      throw new IcebergError(
        'INVALID_ARGUMENT', `Cannot promote column ${String(ref)} to ${type}`,
      );
    }
    if ('field' in column) {
      const { field } = column;
      for (const key of fieldDefaultKeys) {
        if (field[key] !== undefined) {
          field[key] = rekeyDefault(before, type, field[key]);
        }
      }
      field.type = type;
    } else if (column.type === 'list') {
      column.element = type;
    } else {
      column.value = type;
    }
    return this;
  }

  makeColumnOptional(ref: ColumnReference): this {
    const column = locateColumn(this.#schema, ref);
    if ('field' in column) {
      column.field.required = false;
    } else if (column.type === 'list') {
      column['element-required'] = false;
    } else {
      column['value-required'] = false;
    }
    return this;
  }

  updateColumnDoc(ref: ColumnReference, doc: string | null): this {
    const { field } = locate(this.#schema, ref);
    if (doc === null) {
      delete field.doc;
    } else {
      field.doc = doc;
    }
    return this;
  }

  /** Sets the default for future writes. Pass null to clear it. */
  updateColumnDefault(ref: ColumnReference, value: unknown): this {
    const { field } = locate(this.#schema, ref);
    if (value === undefined) {
      throw new IcebergError(
        'INVALID_ARGUMENT', 'Pass a default value or null to clear it',
      );
    }
    if (value === null) {
      delete field['write-default'];
    } else {
      field['write-default'] = structuredClone(value);
    }
    return this;
  }

  setIdentifierFields(fields: readonly ColumnReference[]): this {
    const ids = new Set(fields.map((ref) =>
      locate(this.#schema, ref).field.id,
    ));
    if (ids.size) {
      this.#schema['identifier-field-ids'] = [...ids];
    } else {
      delete this.#schema['identifier-field-ids'];
    }
    return this;
  }

  moveFirst(ref: ColumnReference): this {
    const { field, siblings } = locate(this.#schema, ref);
    siblings.splice(siblings.indexOf(field), 1);
    siblings.unshift(field);
    return this;
  }

  moveBefore(ref: ColumnReference, before: ColumnReference): this {
    return this.move(ref, before, 0);
  }

  moveAfter(ref: ColumnReference, after: ColumnReference): this {
    return this.move(ref, after, 1);
  }

  private move(
    ref: ColumnReference, anchor: ColumnReference, offset: number,
  ): this {
    const source = locate(this.#schema, ref);
    const target = locate(this.#schema, anchor);
    if (source.field === target.field || source.siblings !== target.siblings) {
      throw new IcebergError(
        'INVALID_ARGUMENT',
        'Choose two distinct columns in the same struct',
      );
    }
    const fields = source.siblings;
    fields.splice(fields.indexOf(source.field), 1);
    fields.splice(fields.indexOf(target.field) + offset, 0, source.field);
    return this;
  }

  unionByNameWith(schema: Schema): this {
    const input = structuredClone(schema);
    validateSchema(input);
    const start = this.#lastId;
    try {
      this.#schema.fields = unionFields(this.#schema.fields, input.fields, {
        version: this.version,
        nextId: this.nextId,
      });
    } catch (error) {
      this.#lastId = start;
      throw error;
    }
    return this;
  }

  private readonly nextId = (): number => {
    if (this.#lastId >= MAX_USER_FIELD_ID) {
      throw new IcebergError(
        'DATA_SIZE_LIMIT',
        'Table has no available field IDs',
      );
    }
    return ++this.#lastId;
  };

  proposal(): Schema {
    return structuredClone(this.#schema);
  }
}

export function proposeSchemaEdit(
  metadata: TableMetadata,
  edit: SchemaEdit,
): Schema | undefined {
  const before = schemaFor(metadata);
  const update = new SchemaUpdate(
    before,
    metadata['last-column-id'],
    metadata['format-version'],
  );
  const result: unknown = edit(update);
  if (result !== undefined && result !== update) {
    if (result instanceof Promise) {
      void result.catch(() => {});
    }
    throw new IcebergError(
      'INVALID_ARGUMENT',
      'A schema edit must complete synchronously',
    );
  }
  const after = update.proposal();
  if (!isDeepStrictEqual(before, after)) {
    return after;
  }
}
