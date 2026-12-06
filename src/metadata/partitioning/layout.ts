import { IcebergError, invalidMetadata } from '../../errors.js';
import { legacyPartitionFieldIdStart } from '../../partition/field-ids.js';
import { fieldPath, schemaMembers } from '../schema/fields.js';
import {
  isKnownTransform, maxIntTruncateWidthWithoutOverflow,
  partitionParameter,
} from '../../values/partition.js';
import type {
  DeepReadonly,
  FormatVersion,
  PartitionFieldInput,
  PartitionSpec,
  SortField,
  SortOrder,
  IcebergType,
  Primitive,
  Schema,
  TableMetadata,
  TransformSource,
} from '../types.js';
import {
  MAX_USER_FIELD_ID, array, integer, metadataId, object,
  optionalMetadataValue, string,
} from '../schema/values.js';

export const v4ManifestLayoutProperty = 'write.v4.manifest-layout';
export const javaV4PreviewManifestLayout = 'java-1.12-preview';

export function usesV4RootManifests(table: TableMetadata): boolean {
  return (
    table['format-version'] === 4 &&
    table.properties?.[v4ManifestLayoutProperty] !== javaV4PreviewManifestLayout
  );
}

export function usesJavaV4Preview(
  table: Pick<TableMetadata, 'format-version' | 'properties'>,
): boolean {
  return table['format-version'] === 4 &&
    table.properties?.[v4ManifestLayoutProperty] ===
      javaV4PreviewManifestLayout;
}

export function requiresJavaCompatibleTruncate(
  table: Pick<TableMetadata, 'format-version' | 'properties'>,
): boolean {
  return table.properties?.['write.partition.truncate-mode'] ===
    'java-compatible';
}

export function validateV4LayoutChange(
  table: TableMetadata,
  layout: string | undefined,
  retainsPreview?: boolean,
): void {
  const previous = table.properties?.[v4ManifestLayoutProperty];
  if (table['format-version'] !== 4 || previous === layout) {
    return;
  }
  const preview = layout === javaV4PreviewManifestLayout;
  if (layout !== undefined && layout !== 'draft' && !preview) {
    throw new IcebergError(
      'INVALID_ARGUMENT',
      `Invalid ${v4ManifestLayoutProperty}`,
    );
  }
  if (preview && table.snapshots?.some((snap) => snap['root-manifest'])) {
    throw new IcebergError(
      'INVALID_OPERATION',
      'Java preview layout cannot retain native v4 root manifests',
    );
  }
  if (
    !preview &&
    (retainsPreview ??
      (previous === javaV4PreviewManifestLayout &&
        table.snapshots?.some((snap) => snap['manifest-list'])))
  ) {
    throw new IcebergError(
      'INVALID_OPERATION',
      'Keep the Java preview layout while the table retains its snapshots',
    );
  }
}

export function transformSourceIds(field: TransformSource): readonly number[] {
  return field['source-ids'] ?? [field['source-id']];
}

export function singleTransformSource(
  field: TransformSource & { transform: string },
): number {
  if (field['source-id'] === undefined) {
    throw new IcebergError(
      'UNSUPPORTED_FEATURE',
      `Unsupported partition or sort transform ${field.transform
        } with multiple source columns`,
    );
  }
  return field['source-id'];
}

export function partitionTransformKey(transform: string): string {
  return transform.replace(
    /^(bucket|truncate)\[(0\d+)\]$/,
    (_, name: string, width: string) =>
      `${name}[${width.replace(/^0+(?=\d)/, '')}]`,
  );
}

export function partitionSpecKey(
  fields: readonly PartitionFieldInput[],
): string {
  return JSON.stringify(
    fields.map((field) => [
      transformSourceIds(field),
      partitionTransformKey(field.transform),
      field.name,
    ]),
  );
}
export function sortOrderKey(fields: readonly SortField[]): string {
  return JSON.stringify(
    fields.map((field) => [
      transformSourceIds(field),
      partitionTransformKey(field.transform),
      field.direction,
      field['null-order'],
    ]),
  );
}

export function legacySortOrders(table: TableMetadata): {
  'default-sort-order-id': number;
  'sort-orders': SortOrder[];
} {
  const orders = table['sort-orders'] ?? [];
  const [firstOrder, secondOrder] = orders;
  const defaultId = table['default-sort-order-id'] ??
    (secondOrder ? 0 : (firstOrder?.['order-id'] ?? 0));
  return {
    'default-sort-order-id': defaultId,
    'sort-orders': defaultId === 0 && !orders.some(
      (order) => order['order-id'] === 0,
    ) ? [...orders, { 'order-id': 0, fields: [] }] : orders,
  };
}

export function isUnpartitioned(spec: PartitionSpec): boolean {
  return spec.fields.every((field) => field.transform === 'void');
}

export function specsFor(metadata: TableMetadata): PartitionSpec[];
export function specsFor(
  metadata: DeepReadonly<TableMetadata>,
): readonly DeepReadonly<PartitionSpec>[];
export function specsFor(
  metadata: TableMetadata | DeepReadonly<TableMetadata>,
): readonly (PartitionSpec | DeepReadonly<PartitionSpec>)[];
export function specsFor(
  metadata: TableMetadata | DeepReadonly<TableMetadata>,
): readonly (PartitionSpec | DeepReadonly<PartitionSpec>)[] {
  return (
    metadata['partition-specs'] ?? [
      {
        'spec-id': metadata['default-spec-id'] ?? 0,
        fields: (metadata['partition-spec'] ?? []).map((field, i) => ({
          ...field,
          'field-id': field['field-id'] ?? legacyPartitionFieldIdStart + i,
        })),
      },
    ]
  );
}

export function partitionSpecsById(
  metadata: TableMetadata,
): Map<number, PartitionSpec>;
export function partitionSpecsById(
  metadata: DeepReadonly<TableMetadata>,
): ReadonlyMap<number, DeepReadonly<PartitionSpec>>;
export function partitionSpecsById(
  metadata: TableMetadata | DeepReadonly<TableMetadata>,
): ReadonlyMap<number, PartitionSpec | DeepReadonly<PartitionSpec>>;
export function partitionSpecsById(
  metadata: TableMetadata | DeepReadonly<TableMetadata>,
): Map<number, PartitionSpec | DeepReadonly<PartitionSpec>> {
  return new Map(specsFor(metadata).map((spec) => [spec['spec-id'], spec]));
}

export function requirePartitionSpec<Spec>(
  specs: ReadonlyMap<number, Spec>,
  id: number,
): Spec {
  const spec = specs.get(id);
  if (spec === undefined || spec === null) {
    invalidMetadata(`Missing partition spec ${id}`);
  }
  return spec;
}

export function legacyPartitionFieldsKey(fields: readonly unknown[]): string {
  return JSON.stringify(fields.map((value, index) => {
    const field = object(value, 'partition field');
    return [
      field.name,
      field['source-id'],
      field['field-id'] ?? legacyPartitionFieldIdStart + index,
      partitionTransformKey(string(field.transform, 'partition transform')),
    ];
  }));
}

function validateTransformSources(
  value: unknown,
  version: FormatVersion,
): void {
  const field = object(value, 'partition or sort field');
  const single = Object.hasOwn(field, 'source-id');
  const multiple = Object.hasOwn(field, 'source-ids');
  if (single === multiple || (multiple && version < 3)) {
    invalidMetadata('Invalid partition or sort source IDs');
  }
  const ids = single
    ? [field['source-id']]
    : array(field['source-ids'], 'transform source IDs');
  if (multiple && ids.length < 2) {
    invalidMetadata('Multi-argument transforms need at least two source IDs');
  }
  for (const id of ids) {
    const source = integer(id, 'transform source ID');
    if (source < 1 || source > MAX_USER_FIELD_ID) {
      invalidMetadata(`Invalid transform source ID ${source}`);
    }
  }
  const transform = string(field.transform, 'transform');
  if (!transform) {
    invalidMetadata('Missing partition or sort transform');
  }
  if (multiple && isKnownTransform(transform)) {
    invalidMetadata(`Built-in transform ${transform} accepts one source ID`);
  }
}

function checkPartitionFields(
  fields: readonly unknown[],
  legacy: boolean,
  specId: number,
  version: FormatVersion,
  lastPartition: unknown,
): void {
  const parseId = version >= 2 ? metadataId : integer;
  const names = new Set<string>();
  const ids = new Set<number>();
  let recovered = 0;
  for (const [index, value] of fields.entries()) {
    const field = object(value, 'partition field');
    validateTransformSources(field, version);
    const name = string(field.name, 'partition field name');
    if (!name || names.has(name)) {
      invalidMetadata(
        `Invalid or duplicate partition field name ${name} in spec ${specId}`,
      );
    }
    names.add(name);
    let id = legacy
      ? optionalMetadataValue(field, 'field-id')
      : field['field-id'];
    if (version === 1 && id == null) {
      recovered++;
      if (!legacy) {
        id = field['field-id'] = legacyPartitionFieldIdStart + index;
      }
    }
    const assigned =
      legacy && id === undefined
        ? legacyPartitionFieldIdStart + index
        : parseId(id, 'partition field ID');
    if (ids.has(assigned)) {
      invalidMetadata(
        `Duplicate partition field ID ${assigned} in spec ${specId}`,
      );
    }
    ids.add(assigned);
    if (
      (!legacy || id !== undefined) &&
      typeof lastPartition === 'number' &&
      assigned > lastPartition
    ) {
      invalidMetadata(
        `Partition field ID ${assigned} exceeds last-partition-id ${
          lastPartition}`,
      );
    }
  }
  if (recovered && recovered !== fields.length) {
    invalidMetadata(`Partition spec ${specId} has only some field IDs`);
  }
}

export function checkPartitionSpecs(
  table: Record<string, unknown>,
  version: FormatVersion,
): void {
  const lastPartition = table['last-partition-id'];
  const parseId = version >= 2 ? metadataId : integer;
  const legacy = optionalMetadataValue(table, 'partition-spec');
  const legacyFields =
    legacy === undefined ? [] : array(legacy, 'partition-spec');
  checkPartitionFields(legacyFields, true, 0, version, lastPartition);
  const specIds = new Set<number>();
  const specs = optionalMetadataValue(table, 'partition-specs');
  if (version === 1 && legacy === undefined && specs === undefined) {
    invalidMetadata('Missing partition spec');
  }
  const recover = version === 1 && specs !== undefined &&
    table['default-spec-id'] === undefined;
  const legacyKey = recover && legacy !== undefined
    ? legacyPartitionFieldsKey(legacyFields)
    : undefined;
  const candidates: number[] = [];
  if (specs === undefined) {
    const id = table['default-spec-id'] ?? 0;
    if (typeof id === 'number' && id >= 0) {
      specIds.add(id);
    }
  }
  for (const item of specs === undefined
    ? []
    : array(specs, 'partition-specs')) {
    const spec = object(item, 'partition spec');
    const id = parseId(spec['spec-id'], 'spec-id');
    if (specIds.has(id)) {
      invalidMetadata(`Duplicate partition spec ID ${id}`);
    }
    specIds.add(id);
    const fields = array(spec.fields, 'partition fields');
    checkPartitionFields(fields, false, id, version, lastPartition);
    if (
      recover &&
      (legacyKey === undefined ||
        legacyPartitionFieldsKey(fields) === legacyKey)
    ) {
      candidates.push(id);
    }
  }
  if (recover) {
    if (candidates.length !== 1) {
      invalidMetadata('Missing default partition spec');
    }
    table['default-spec-id'] = candidates[0];
  }
  const selected = table['default-spec-id'] ?? 0;
  if (typeof selected !== 'number' || !specIds.has(selected)) {
    invalidMetadata('Missing default partition spec');
  }
}

export function checkSortOrders(
  table: Record<string, unknown>,
  version: FormatVersion,
): void {
  const ids = new Set<number>();
  const parseId = version >= 2 ? metadataId : integer;
  const orders = optionalMetadataValue(table, 'sort-orders');
  for (const item of orders === undefined ? [] : array(orders, 'sort-orders')) {
    const order = object(item, 'sort order');
    const id = parseId(order['order-id'], 'sort order ID');
    if (ids.has(id)) {
      invalidMetadata(`Duplicate sort order ID ${id}`);
    }
    ids.add(id);
    const fields = array(order.fields, 'sort fields');
    if ((id === 0) !== (fields.length === 0)) {
      invalidMetadata('Sort order ID 0 is reserved for the unsorted order');
    }
    for (const value of fields) {
      validateTransformSources(value, version);
      const field = object(value, 'sort field');
      if (field.direction !== 'asc' && field.direction !== 'desc') {
        invalidMetadata('Invalid sort direction');
      }
      if (
        field['null-order'] !== 'nulls-first' &&
        field['null-order'] !== 'nulls-last'
      ) {
        invalidMetadata('Invalid sort null order');
      }
    }
  }
  if (version === 1 && orders !== undefined &&
    table['default-sort-order-id'] === undefined && ids.size === 1) {
    table['default-sort-order-id'] = ids.values().next().value;
  }
  const selected = table['default-sort-order-id'];
  if (typeof selected === 'number' && selected !== 0 && !ids.has(selected)) {
    invalidMetadata(`Missing default sort order ${selected}`);
  }
}

export function validatePartitionWrite(
  schema: Schema,
  spec: PartitionSpec,
  version: FormatVersion,
  storedTypes?: ReadonlyMap<string, Primitive>,
  javaCompatible = false,
): void {
  for (const { transform } of spec.fields) {
    partitionParameter(transform);
  }
  if (!javaCompatible) {
    return;
  }
  for (const field of spec.fields) {
    const truncate = integralTruncate(
      schema, field, storedTypes?.get(field.name),
    );
    if (!truncate) {
      continue;
    }
    const { type, width } = truncate;
    // Power-of-two widths divide the minimum signed value exactly, keeping
    // Java's range projection monotone at the lower boundary.
    if ((width & (width - 1)) === 0) {
      continue;
    }
    const limit = type === 'int'
      ? ` of at most ${maxIntTruncateWidthWithoutOverflow}` : '';
    throw new IcebergError(
      'INVALID_ARGUMENT',
      `Iceberg v${version} partition field ${field.name} requires a ` +
        `power-of-two ${type} truncate width${limit} for Java compatibility.`,
    );
  }
}

function integralTruncate(
  schema: Schema,
  field: Pick<SortField, 'source-id' | 'transform'>,
  storedType?: Primitive,
): { type: 'int' | 'long'; width: number } | undefined {
  const id = field['source-id'];
  if (id === undefined || !field.transform.startsWith('truncate[')) {
    return;
  }
  const source = fieldPath(schema.fields, id)?.at(-1)?.type;
  const transform = partitionParameter(field.transform);
  if (transform?.kind !== 'truncate') {
    return;
  }
  if (source === 'int' || storedType === 'int') {
    return { type: 'int', width: transform.width };
  }
  if (source === 'long' || storedType === 'long') {
    return { type: 'long', width: transform.width };
  }
}

export function canWriteSortOrder(
  schema: Schema, order: SortOrder, version: FormatVersion,
): boolean {
  return version === 4 || !order.fields.some((field) => {
    const truncate = integralTruncate(schema, field);
    return truncate?.type === 'int' &&
      truncate.width > maxIntTruncateWidthWithoutOverflow;
  });
}

export function validateSortOrderWrite(
  schema: Schema, order: SortOrder, version: FormatVersion,
): void {
  if (!canWriteSortOrder(schema, order, version)) {
    rejectWideIntTruncate(version, 'sort order');
  }
}

function rejectWideIntTruncate(version: FormatVersion, layout: string): never {
  throw new IcebergError(
    'INVALID_ARGUMENT',
    `Iceberg v${version} ${layout} requires an int truncate width of at most ` +
      `${maxIntTruncateWidthWithoutOverflow} for Java compatibility.`,
  );
}

function partitionColumnNames(schema: Schema) {
  const names = new Map<string, number>();
  const aliases = new Map<string, number>();
  const ids = new Set<number>();
  const visit = (
    type: IcebergType, prefix: string, shortPrefix: string,
  ): void => {
    if (typeof type === 'string') {
      return;
    }
    for (const field of schemaMembers(type)) {
      const name = prefix + field.name;
      const alias = shortPrefix + field.name;
      // Java resolves items.code alongside items.element.code.
      const short = typeof field.type !== 'string' &&
        field.type.type === 'struct' &&
        (type.type === 'list' ||
          (type.type === 'map' && field.name === 'value'));
      visit(field.type, name + '.', short ? shortPrefix : alias + '.');
      names.set(name, field.id);
      if (!aliases.has(alias)) {
        aliases.set(alias, field.id);
      }
      ids.add(field.id);
    }
  };
  visit(schema, '', '');
  return { names, aliases, ids };
}

export function validatePartitionNames(
  schema: Schema,
  specs: readonly PartitionSpec[],
): void {
  let columns: ReturnType<typeof partitionColumnNames> | undefined;
  for (const spec of specs) {
    for (const field of spec.fields) {
      const source = field['source-id'];
      if (source === undefined) {
        continue;
      }
      const { names, aliases, ids } =
        (columns ??= partitionColumnNames(schema));
      const column = names.get(field.name) ?? aliases.get(field.name);
      if (column !== undefined && column !== source && ids.has(source)) {
        throw new IcebergError(
          'INVALID_ARGUMENT',
          `Partition field ${field.name} in spec ${spec['spec-id']
            } conflicts with a different schema column`,
        );
      }
    }
  }
}
