import { isDeepStrictEqual } from 'node:util';
import { fieldDefaultKeys } from '../metadata/schema/field-values.js';
import { IcebergError } from '../errors.js';
import { allowsPrimitivePromotion } from '../values/index.js';
import { namedField } from '../metadata/schema/fields.js';
import { cloneSchema } from '../metadata/schema/schema.js';
import type { ColumnReference } from '../metadata/schema/fields.js';
import {
  MAX_USER_FIELD_ID,
  schemaFor,
  validateSchema,
} from '../metadata/index.js';
import type {
  Field,
  FormatVersion,
  IcebergType,
  Primitive,
  Schema,
  SchemaInput,
  TableMetadata,
} from '../metadata/index.js';
import { rekeyDefault } from './defaults.js';
import { assignFieldIds } from './field-ids.js';
import { unionFields } from './union.js';
import {
  checkName,
  locate,
  locateColumn,
  parentFields,
  pathParts,
  validateCaseInsensitiveNames,
} from './locate.js';

export { rekeyDefault } from './defaults.js';

export interface AddColumnOptions {
  parent?: ColumnReference;
  required?: boolean;
  doc?: string;
  defaultValue?: unknown;
}

function containsIdentifierField(
  type: IcebergType,
  identifiers: ReadonlySet<number>,
): boolean {
  if (typeof type === 'string') {
    return false;
  }
  switch (type.type) {
    case 'struct':
      return type.fields.some((field) =>
        identifiers.has(field.id) ||
        containsIdentifierField(field.type, identifiers),
      );
    case 'list':
      return identifiers.has(type['element-id']) ||
        containsIdentifierField(type.element, identifiers);
    case 'map':
      return identifiers.has(type['key-id']) ||
        identifiers.has(type['value-id']) ||
        containsIdentifierField(type.key, identifiers) ||
        containsIdentifierField(type.value, identifiers);
  }
}

export type SchemaEdit = (update: SchemaUpdate) => void | SchemaUpdate;

export interface SchemaEditProposal {
  schema: Schema;
  allowIncompatibleChanges: boolean;
}

function samePathPart(
  left: string | undefined,
  right: string,
  caseSensitive: boolean,
): boolean {
  return left !== undefined && (caseSensitive
    ? left === right
    : left.toLowerCase() === right.toLowerCase());
}

function promoteFieldType(
  field: Field,
  path: readonly string[],
  type: Primitive,
  caseSensitive: boolean,
): Field {
  const nextType = promoteTypeAtPath(
    field.type, path, type, caseSensitive,
  );
  const result: Field = { ...field, type: nextType };
  for (const key of fieldDefaultKeys) {
    if (field[key] !== undefined) {
      result[key] = rekeyDefault(field.type, nextType, field[key]);
    }
  }
  return result;
}

function promoteTypeAtPath(
  before: IcebergType,
  path: readonly string[],
  type: Primitive,
  caseSensitive: boolean,
): IcebergType {
  if (typeof before === 'string') {
    return type;
  }
  if (before.type === 'struct') {
    const name = path[0];
    const field = name === undefined
      ? undefined
      : namedField(before.fields, name, caseSensitive);
    if (!field) {
      throw new IcebergError(
        'INVALID_ARGUMENT', `Unknown column ${path.join('.')}`,
      );
    }
    return {
      ...before,
      fields: before.fields.map((child) =>
        child === field
          ? promoteFieldType(child, path.slice(1), type, caseSensitive)
          : child,
      ),
    };
  }
  if (before.type === 'list') {
    const elementPath = samePathPart(path[0], 'element', caseSensitive)
      ? path.slice(1)
      : path;
    return {
      ...before,
      element: promoteTypeAtPath(
        before.element, elementPath, type, caseSensitive,
      ),
    };
  }
  if (samePathPart(path[0], 'key', caseSensitive)) {
    throw new IcebergError('INVALID_OPERATION', 'Cannot edit map keys');
  }
  const valuePath = samePathPart(path[0], 'value', caseSensitive)
    ? path.slice(1)
    : path;
  return {
    ...before,
    value: promoteTypeAtPath(before.value, valuePath, type, caseSensitive),
  };
}

export class SchemaUpdate {
  readonly #schema: Schema;
  #lastId: number;
  #caseSensitive = true;
  #allowIncompatibleChanges = false;

  constructor(
    schema: SchemaInput,
    lastId: number,
    private readonly version: FormatVersion,
  ) {
    this.#schema = cloneSchema(schema);
    this.#lastId = lastId;
  }

  /** Sets name matching for edits. Defaults to case-sensitive. */
  caseSensitive(caseSensitive: boolean): this {
    this.#caseSensitive = caseSensitive;
    return this;
  }

  /** Enables a required-field change after the caller validates stored rows. */
  allowIncompatibleChanges(): this {
    this.#allowIncompatibleChanges = true;
    return this;
  }

  allowsIncompatibleChanges(): boolean {
    return this.#allowIncompatibleChanges;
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
        : parentFields(
          this.#schema,
          pathParts(this.#schema.fields, parent, this.#caseSensitive),
          this.#caseSensitive,
        );
    if (!fields) {
      throw new IcebergError(
        'INVALID_ARGUMENT',
        `Column parent ${String(parent)} must identify a struct`,
      );
    }
    checkName(fields, name, this.#caseSensitive);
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
    const { field, siblings } = locate(
      this.#schema, ref, this.#caseSensitive,
    );
    checkName(siblings, name, this.#caseSensitive, field);
    field.name = name;
    return this;
  }

  deleteColumn(ref: ColumnReference): this {
    const { field, siblings } = locate(
      this.#schema, ref, this.#caseSensitive,
    );
    const identifiers = new Set(this.#schema['identifier-field-ids'] ?? []);
    if (
      identifiers.has(field.id) ||
      containsIdentifierField(field.type, identifiers)
    ) {
      throw new IcebergError(
        'INVALID_OPERATION',
        `Cannot delete ${field.name} while it contains an identifier field`,
      );
    }
    siblings.splice(siblings.indexOf(field), 1);
    return this;
  }

  updateColumn(ref: ColumnReference, type: Primitive): this {
    const column = locateColumn(this.#schema, ref, this.#caseSensitive);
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
    const [name, ...path] = pathParts(
      this.#schema.fields, ref, this.#caseSensitive,
    );
    const field = name === undefined
      ? undefined
      : namedField(this.#schema.fields, name, this.#caseSensitive);
    if (!field) {
      throw new IcebergError(
        'INVALID_ARGUMENT', `Unknown column ${String(ref)}`,
      );
    }
    const promoted = promoteFieldType(
      field, path, type, this.#caseSensitive,
    );
    this.#schema.fields = this.#schema.fields.map((current) =>
      current === field ? promoted : current,
    );
    return this;
  }

  makeColumnOptional(ref: ColumnReference): this {
    const column = locateColumn(this.#schema, ref, this.#caseSensitive);
    if ('field' in column) {
      column.field.required = false;
    } else if (column.type === 'list') {
      column['element-required'] = false;
    } else {
      column['value-required'] = false;
    }
    return this;
  }

  requireColumn(ref: ColumnReference): this {
    if (!this.#allowIncompatibleChanges) {
      throw new IcebergError(
        'INVALID_OPERATION',
        'Requiring a column needs allowIncompatibleChanges()',
      );
    }
    const column = locateColumn(this.#schema, ref, this.#caseSensitive);
    if (!('field' in column)) {
      throw new IcebergError(
        'INVALID_ARGUMENT',
        `Cannot require collection element ${String(ref)}`,
      );
    }
    column.field.required = true;
    return this;
  }

  updateColumnDoc(ref: ColumnReference, doc: string | null): this {
    const { field } = locate(this.#schema, ref, this.#caseSensitive);
    if (doc === null) {
      delete field.doc;
    } else {
      field.doc = doc;
    }
    return this;
  }

  /** Sets the default for future writes. Pass null to clear it. */
  updateColumnDefault(ref: ColumnReference, value: unknown): this {
    const { field } = locate(this.#schema, ref, this.#caseSensitive);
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
      locate(this.#schema, ref, this.#caseSensitive).field.id,
    ));
    if (ids.size) {
      this.#schema['identifier-field-ids'] = [...ids];
    } else {
      delete this.#schema['identifier-field-ids'];
    }
    return this;
  }

  moveFirst(ref: ColumnReference): this {
    const { field, siblings } = locate(
      this.#schema, ref, this.#caseSensitive,
    );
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
    const source = locate(this.#schema, ref, this.#caseSensitive);
    const target = locate(this.#schema, anchor, this.#caseSensitive);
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

  /**
   * Merges fields by name and keeps existing field IDs and spelling.
   * Case-insensitive matching requires unique names within each struct
   * after lowercasing.
   */
  unionByNameWith(schema: SchemaInput): this {
    const input = cloneSchema(schema);
    validateSchema(input);
    if (!this.#caseSensitive) {
      validateCaseInsensitiveNames(input.fields);
    }
    const start = this.#lastId;
    try {
      this.#schema.fields = unionFields(this.#schema.fields, input.fields, {
        version: this.version,
        nextId: this.nextId,
        caseSensitive: this.#caseSensitive,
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
    if (!this.#caseSensitive) {
      validateCaseInsensitiveNames(this.#schema.fields);
    }
    return structuredClone(this.#schema);
  }
}

export function proposeSchemaEdit(
  metadata: TableMetadata,
  edit: SchemaEdit,
): SchemaEditProposal | undefined {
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
    return {
      schema: after,
      allowIncompatibleChanges: update.allowsIncompatibleChanges(),
    };
  }
}
