import { IcebergError } from '../errors.js';
import { isDeepStrictEqual } from 'node:util';
import { validateTableConstraints } from '../metadata/schema/constraints.js';
import { validateSchemaVersion, validateWriteTypes }
  from '../metadata/schema/field-values.js';
import { fileFields } from '../values/file-value.js';
import { fieldPath } from '../metadata/schema/fields.js';
import {
  indexedSchema,
  type IndexedSchema,
} from '../metadata/schema/schema.js';
import {
  schemaFor,
  singleTransformSource,
  specsFor,
  transformSourceIds,
} from '../metadata/index.js';
import type {
  Field,
  FormatVersion,
  IcebergType,
  Schema,
  TableMetadata,
} from '../metadata/index.js';
import {
  schemaTypeDefinition,
  validateNewSchemaDefaults,
} from '../metadata/schema/wire-schema.js';
import {
  allowsPrimitivePromotion,
  isKnownTransform,
  transformType,
} from '../values/index.js';

import { sameInitialDefault } from './initial-default.js';
import { partitionTypeChange } from './partition-type.js';
import { defaultPartitionSpec, validateSpec } from '../partition/spec.js';
import { validatePartitionNames } from '../metadata/partitioning/layout.js';

export { planPartitionSpecChange } from './partition.js';
export { partitionTypeChange } from './partition-type.js';
export { upgradeTableMetadata } from './upgrade.js';
export { allowsPrimitivePromotion } from '../values/index.js';

function parents(schema: Schema): Map<number, string> {
  const result = new Map<number, string>();
  const child = (id: number, type: IcebergType, parent: string): void => {
    result.set(id, parent);
    visit(type, String(id));
  };
  const visit = (type: IcebergType, parent: string): void => {
    if (type === 'file') {
      for (const field of fileFields(Number(parent))) {
        result.set(field.id, `file:${parent}`);
      }
    }
    if (typeof type === 'string') {
      return;
    }
    switch (type.type) {
      case 'struct':
        type.fields.forEach((field) =>
          child(field.id, field.type, `struct:${parent}`),
        );
        break;
      case 'list':
        child(type['element-id'], type.element, `element:${parent}`);
        break;
      case 'map':
        child(type['key-id'], type.key, `key:${parent}`);
        child(type['value-id'], type.value, `value:${parent}`);
        break;
    }
  };
  visit(schema, 'root');
  return result;
}

function compatible(
  before: Field,
  after: Field,
  version: FormatVersion,
  allowRequiredFieldChanges = false,
): boolean {
  if (!allowRequiredFieldChanges && !before.required && after.required) {
    return false;
  }
  const a = before.type;
  const b = after.type;
  if (a === 'unknown' && version >= 3) {
    return b !== 'file' || version >= 4;
  }
  if (typeof a === 'string' || typeof b === 'string') {
    return (
      typeof a === 'string' &&
      typeof b === 'string' &&
      allowsPrimitivePromotion(a, b, version)
    );
  }
  if (a.type === 'struct') {
    return b.type === 'struct';
  }
  if (a.type === 'list') {
    return b.type === 'list' && a['element-id'] === b['element-id'];
  }
  return (
    b.type === 'map' &&
    a['key-id'] === b['key-id'] &&
    a['value-id'] === b['value-id'] &&
    isDeepStrictEqual(schemaTypeDefinition(a.key), schemaTypeDefinition(b.key))
  );
}

export function allowsFieldEvolution(
  before: Field,
  after: Field,
  version: FormatVersion,
  allowRequiredFieldChanges = false,
): boolean {
  return (
    compatible(before, after, version, allowRequiredFieldChanges) &&
    sameInitialDefault(
      before.type,
      after.type,
      before['initial-default'],
      after['initial-default'],
    )
  );
}

export function evolveSchema(
  before: IndexedSchema,
  after: IndexedSchema,
  version: FormatVersion,
  lastId: number,
  allowRequiredFieldChanges = false,
): number {
  validateSchemaVersion(after.schema, version, after.fields.values());
  const old = before.fields;
  const oldParents = parents(before.schema);
  const newParents = parents(after.schema);
  let highest = lastId;
  for (const field of after.fields.values()) {
    highest = Math.max(highest, field.id);
    const previous = old.get(field.id);
    if (previous) {
      if (
        oldParents.get(field.id) !== newParents.get(field.id) ||
        !allowsFieldEvolution(
          previous, field, version, allowRequiredFieldChanges,
        )
      ) {
        throw new IcebergError(
          'INVALID_ARGUMENT',
          `Incompatible change for field ${field.name} (ID ${field.id})`,
        );
      }
      continue;
    }
    if (field.id <= lastId) {
      throw new IcebergError(
        'INVALID_ARGUMENT',
        `Field ID ${field.id} was already assigned`,
      );
    }
    const parent = newParents.get(field.id);
    if (!parent) {
      throw new IcebergError(
        'INVALID_ARGUMENT',
        `Missing parent for field ${field.name} (ID ${field.id})`,
      );
    }
    const parentId = parent.slice(parent.indexOf(':') + 1);
    const previousParentType = old.get(Number(parentId))?.type;
    if (
      field.required &&
      parent.startsWith('struct:') &&
      (parentId === 'root' ||
        (typeof previousParentType === 'object' &&
          previousParentType.type === 'struct')) &&
      (version < 3 ||
        field['initial-default'] == null ||
        field['write-default'] == null)
    ) {
      throw new IcebergError(
        'INVALID_ARGUMENT',
        `New required field ${field.name} needs an initial default in v3`,
      );
    }
  }
  return highest;
}

export function validateSchemaChange(
  table: TableMetadata,
  schema: Schema,
  allowRequiredFieldChanges = false,
): number {
  const version = table['format-version'];
  const before = schemaFor(table);
  const previous = indexedSchema(before);
  const next = indexedSchema(schema);
  validateWriteTypes(schema, version, next.fields.values());
  validateNewSchemaDefaults(previous.fields, next.fields);
  const highest = evolveSchema(
    previous,
    next,
    version,
    table['last-column-id'],
    allowRequiredFieldChanges,
  );
  if (table.constraints?.length) {
    validateTableConstraints(table, schema, () => next.fields);
  }
  const specs = specsFor(table);
  const active = defaultPartitionSpec(table);
  validatePartitionNames(schema, specs.filter((spec) =>
    spec['spec-id'] !== active['spec-id'],
  ));
  for (const spec of specs) {
    for (const field of spec.fields) {
      for (const id of transformSourceIds(field)) {
        const source = fieldPath(before.fields, id)?.at(-1);
        const target = fieldPath(schema.fields, id)?.at(-1);
        if (!source || !target) {
          continue;
        }
        const problem = partitionTypeChange(
          source,
          target,
          field.transform,
          spec['spec-id'],
        );
        if (problem) {
          throw new IcebergError('INVALID_ARGUMENT', problem);
        }
      }
    }
  }
  validateSpec(schema, active, version, true);
  const order = table['sort-orders']?.find(
    (order) => order['order-id'] === table['default-sort-order-id'],
  );
  for (const field of order?.fields ?? []) {
    if (!isKnownTransform(field.transform)) {
      for (const id of transformSourceIds(field)) {
        const source = fieldPath(before.fields, id)?.at(-1);
        const target = fieldPath(schema.fields, id)?.at(-1);
        if (!source || !target || source.type !== target.type) {
          throw new IcebergError(
            'UNSUPPORTED_FEATURE',
            `Cannot change source ID ${id} used by unknown sort transform ${
              field.transform}`,
          );
        }
      }
      continue;
    }
    const sourceId = singleTransformSource(field);
    const source = fieldPath(schema.fields, sourceId)?.at(-1);
    if (!source) {
      throw new IcebergError(
        'INVALID_METADATA',
        `Missing sort source ID ${sourceId}`,
      );
    }
    transformType(field.transform, source.type);
  }
  return highest;
}
