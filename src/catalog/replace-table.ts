import {
  formatVersionProperty, mainBranch, nextMetadataId, tableCreationVersion,
} from '../metadata/schema/values.js';
import { ENCRYPTION_KEY_ID } from '../table/properties.js';
import { catalogError } from './errors.js';
import { isDeepStrictEqual } from 'node:util';
import {
  planColumnPropertyChanges,
} from '../metadata/schema/column-properties.js';
import {
  allowsFieldEvolution,
  evolveSchema,
  partitionTypeChange,
  planPartitionSpecChange,
  upgradeTableMetadata,
} from '../table-evolution/index.js';
import { fieldDefaultKeys, validateSchemaVersion, validateWriteTypes }
  from '../metadata/schema/field-values.js';
import { fileChildCount } from '../values/file-value.js';
import { indexedSchema } from '../metadata/schema/schema.js';
import {
  MAX_USER_FIELD_ID,
  indexSchema,
  partitionTransformKey,
  sortOrderKey,
  schemaFor,
  specsFor,
  transformSourceIds,
} from '../metadata/index.js';
import type {
  CreateMetadataOptions,
  Field,
  FormatVersion,
  IcebergType,
  PartitionFieldInput,
  Schema,
  SortField,
  TableMetadata,
} from '../metadata/index.js';
import {
  schemaDefinition,
  validateNewSchemaDefaults,
} from '../metadata/schema/wire-schema.js';
import { rekeyDefault } from '../schema-update/index.js';
import { defaultPartitionSpec } from '../partition/spec.js';
import { validatePartitionNames, validateSortOrderWrite }
  from '../metadata/partitioning/layout.js';
import { rowOrdering } from '../write/sort.js';

class ReplacementFields {
  lastId: number;
  private readonly partitionUses = new Map<
    number,
    { transform: string; specId: number }[]
  >();

  constructor(
    table: TableMetadata,
    private readonly version: FormatVersion,
  ) {
    this.lastId = table['last-column-id'];
    for (const spec of specsFor(table)) {
      for (const field of spec.fields) {
        for (const id of transformSourceIds(field)) {
          const uses = this.partitionUses.get(id) ?? [];
          uses.push({ transform: field.transform, specId: spec['spec-id'] });
          this.partitionUses.set(id, uses);
        }
      }
    }
  }

  fields(fields: readonly Field[], previous: readonly Field[]): Field[] {
    const byName = new Map(previous.map((field) => [field.name, field]));
    return fields.map((field) => this.field(field, byName.get(field.name)));
  }

  private field(field: Field, previous: Field | undefined): Field {
    const start = this.lastId;
    const newFile = field.type === 'file' && previous?.type !== 'file';
    if (newFile && previous && previous.id !== start) {
      return this.field(field, undefined);
    }
    if (!previous && start >= MAX_USER_FIELD_ID) {
      throw catalogError(
        'DATA_SIZE_LIMIT',
        'Table has no available field IDs',
      );
    }
    const id = previous?.id ?? ++this.lastId;
    if (newFile) {
      this.lastId += fileChildCount;
      if (this.lastId > MAX_USER_FIELD_ID) {
        throw catalogError(
          'DATA_SIZE_LIMIT',
          'Table has no available file field IDs',
        );
      }
    }
    const type = this.type(field.type, previous?.type);
    const target = { ...field, id, type };
    for (const key of fieldDefaultKeys) {
      if (field[key] !== undefined) {
        target[key] = rekeyDefault(field.type, type, field[key]);
      }
    }
    if (
      previous &&
      (!allowsFieldEvolution(previous, target, this.version) ||
        this.partitionUses
          .get(id)
          ?.some(({ transform, specId }) =>
            partitionTypeChange(previous, target, transform, specId),
          ))
    ) {
      this.lastId = start;
      return this.field(field, undefined);
    }
    return target;
  }

  private type(
    type: IcebergType,
    previous: IcebergType | undefined,
  ): IcebergType {
    if (typeof type === 'string') {
      return type;
    }
    const old = typeof previous === 'string' ? undefined : previous;
    switch (type.type) {
      case 'struct':
        return {
          ...type,
          fields: this.fields(
            type.fields,
            old?.type === 'struct' ? old.fields : [],
          ),
        };
      case 'list': {
        const element = this.field(
          {
            id: type['element-id'],
            name: 'element',
            type: type.element,
            required: type['element-required'],
          },
          old?.type === 'list'
            ? {
                id: old['element-id'],
                name: 'element',
                type: old.element,
                required: old['element-required'],
              }
            : undefined,
        );
        return { ...type, 'element-id': element.id, element: element.type };
      }
      case 'map': {
        const key = this.field(
          { id: type['key-id'], name: 'key', type: type.key, required: true },
          old?.type === 'map'
            ? { id: old['key-id'], name: 'key', type: old.key, required: true }
            : undefined,
        );
        const value = this.field(
          {
            id: type['value-id'],
            name: 'value',
            type: type.value,
            required: type['value-required'],
          },
          old?.type === 'map'
            ? {
                id: old['value-id'],
                name: 'value',
                type: old.value,
                required: old['value-required'],
              }
            : undefined,
        );
        return {
          ...type,
          'key-id': key.id,
          key: key.type,
          'value-id': value.id,
          value: value.type,
        };
      }
    }
  }
}

function retainV1PartitionSlots(
  table: TableMetadata,
  fields: PartitionFieldInput[],
): PartitionFieldInput[] {
  const pending = [...fields];
  const names = new Set(fields.map((field) => field.name));
  const carried = defaultPartitionSpec(table).fields.map((old) => {
    const equivalent = (field: PartitionFieldInput): boolean =>
      field['source-id'] === old['source-id'] &&
      partitionTransformKey(field.transform) ===
        partitionTransformKey(old.transform);
    const named = pending.find(
      (field) => field.name === old.name && equivalent(field),
    );
    const match = named ?? pending.find(equivalent);
    if (match) {
      pending.splice(pending.indexOf(match), 1);
      return match;
    }
    let name = names.has(old.name)
      ? old.name + '_' + old['field-id']
      : old.name;
    while (names.has(name)) {
      name += '_';
    }
    names.add(name);
    return { ...old, name, transform: 'void' };
  });
  return [...carried, ...pending];
}

export function planTableReplacement(
  base: TableMetadata,
  proposal: Schema,
  options: CreateMetadataOptions,
  location: string,
): TableMetadata {
  const version = tableCreationVersion(
    options.formatVersion, options.properties?.[formatVersionProperty],
  ) ?? base['format-version'];
  if (version < base['format-version']) {
    throw catalogError(
      'INVALID_OPERATION',
      'Cannot downgrade Iceberg during table replacement',
    );
  }
  const table = version === 1 ? base : upgradeTableMetadata(base, version);
  const before = schemaFor(table);
  const prior = table.schemas ?? [before];
  const proposalFields = indexSchema(proposal);
  const inputIds = [...proposalFields.keys()];
  validateWriteTypes(proposal, version, proposalFields.values());
  validateSchemaVersion(proposal, version, proposalFields.values());
  const assigner = new ReplacementFields(table, version);
  const { 'identifier-field-ids': identifiers, ...input } = proposal;
  const schema = {
    ...input,
    fields: assigner.fields(input.fields, before.fields),
  };
  const freshIds = [...indexSchema(schema).keys()];
  const ids = new Map(inputIds.map((id, index) => [id, freshIds[index]]));
  const remapId = (id: number): number => {
    const mapped = ids.get(id);
    if (mapped === undefined) {
      throw catalogError(
        'INVALID_ARGUMENT',
        'Unknown replacement schema field ID ' + id,
      );
    }
    return mapped;
  };
  const definition: Schema = {
    ...schema,
    ...(identifiers && { 'identifier-field-ids': identifiers.map(remapId) }),
  };
  const previous = indexedSchema(before);
  validateNewSchemaDefaults(previous.fields, indexSchema(definition));
  const key = schemaDefinition(definition);
  const existing = prior.find((schema) =>
    schema.fields.length === definition.fields.length &&
    isDeepStrictEqual(schemaDefinition(schema), key),
  );
  const current = existing ?? {
    ...definition,
    'schema-id': nextMetadataId(prior, 'schema-id'),
  };
  const refs = { ...table.refs };
  delete refs[mainBranch];
  // A retained snapshot can become a mutable branch again.
  if (table.snapshots?.length) {
    evolveSchema(
      previous, indexedSchema(current), version, table['last-column-id'],
    );
  }
  const properties = {
    ...(planColumnPropertyChanges(before, current, table.properties)
      ?.properties ?? table.properties),
    ...options.properties,
  };
  delete properties[formatVersionProperty];
  if (
    properties[ENCRYPTION_KEY_ID] !== table.properties?.[ENCRYPTION_KEY_ID]
  ) {
    throw catalogError(
      'INVALID_OPERATION',
      'The table encryption key ID is immutable',
    );
  }
  const result: TableMetadata = {
    ...table,
    location,
    properties,
    refs,
    'current-snapshot-id': version >= 3 ? null : -1n,
    schemas: existing ? prior : [...prior, current],
    'current-schema-id': current['schema-id'],
    'last-column-id': assigner.lastId,
    ...(version === 1 && { schema: current }),
  };
  replacePartitionLayout(table, result, version, options, remapId);
  replaceSortOrder(table, result, current, version, options, remapId);
  return result;
}

function replacePartitionLayout(
  table: TableMetadata,
  result: TableMetadata,
  version: FormatVersion,
  options: CreateMetadataOptions,
  remapId: (id: number) => number,
): void {
  const partitions =
    options.partitionSpec?.fields.map(
      ({ name, transform, ...field }): PartitionFieldInput => ({
        name,
        transform,
        ...(field['source-ids']
          ? { 'source-ids': field['source-ids'].map(remapId) }
          : { 'source-id': remapId(field['source-id']) }),
      }),
    ) ?? [];
  const requested =
    version === 1 ? retainV1PartitionSlots(table, partitions) : partitions;
  const { spec, added, highest } = planPartitionSpecChange(
    result,
    requested,
    options.transformResolver,
  );
  result['partition-specs'] = added
    ? [...specsFor(table), spec]
    : specsFor(table);
  validatePartitionNames(schemaFor(result), result['partition-specs'].filter(
    (retained) => retained['spec-id'] !== spec['spec-id'],
  ));
  result['default-spec-id'] = spec['spec-id'];
  result['last-partition-id'] = highest;
  if (version === 1) {
    result['partition-spec'] = spec.fields;
  }
}

function replaceSortOrder(
  table: TableMetadata,
  result: TableMetadata,
  current: Schema,
  version: FormatVersion,
  options: CreateMetadataOptions,
  remapId: (id: number) => number,
): void {
  const fields =
    options.sortOrder?.fields.map(
      ({
        transform,
        direction,
        'null-order': nullOrder,
        ...field
      }): SortField => ({
        transform,
        direction,
        'null-order': nullOrder,
        ...(field['source-ids']
          ? { 'source-ids': field['source-ids'].map(remapId) }
          : { 'source-id': remapId(field['source-id']) }),
      }),
    ) ?? [];
  const orders = table['sort-orders'] ?? [{ 'order-id': 0, fields: [] }];
  const orderKey = sortOrderKey(fields);
  const oldOrder = orders.find(
    (order) => sortOrderKey(order.fields) === orderKey,
  );
  const order = oldOrder ?? {
    'order-id': fields.length
      ? nextMetadataId(orders, 'order-id')
      : 0,
    fields,
  };
  rowOrdering(
    current,
    order,
    version >= 3 ? options.transformResolver : undefined,
  );
  validateSortOrderWrite(current, order, version);
  result['sort-orders'] = oldOrder ? orders : [...orders, order];
  result['default-sort-order-id'] = order['order-id'];
}
