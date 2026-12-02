import { IcebergError } from '../errors.js';
import type { SchemaElement, SchemaTree } from './types.js';

const maxSchemaDepth = 128;
export const maxSchemaElements = 100_000;

const unavailableFields = new WeakSet<SchemaTree>();

export function markParquetFieldUnavailable(field: SchemaTree): void {
  unavailableFields.add(field);
}

export function parquetFieldIsUnavailable(field: SchemaTree): boolean {
  return unavailableFields.has(field);
}

export function parquetHasFieldIds(schema: readonly SchemaElement[]): boolean {
  return schema.some((element) => element.field_id !== undefined);
}

export function parquetSchema({
  schema,
}: {
  schema: readonly SchemaElement[];
}): SchemaTree {
  if (schema.length > maxSchemaElements) {
    throw new IcebergError(
      'DATA_SIZE_LIMIT',
      'Parquet schema has too many elements',
    );
  }
  let next = 0;
  function visit(path: string[], parentIsMap = false): SchemaTree {
    const start = next;
    const stored = schema[next++];
    if (!stored) {
      throw new IcebergError('CORRUPT_DATA', 'Missing Parquet schema element');
    }
    const element: SchemaElement =
      !parentIsMap && !stored.type && !stored.logical_type &&
      stored.converted_type === 'MAP_KEY_VALUE'
        ? { ...stored, converted_type: 'MAP' }
        : stored;
    const isMap = (element.logical_type?.type ?? element.converted_type) ===
      'MAP';
    const length = element.num_children ?? 0;
    if (
      !Number.isSafeInteger(length) ||
      length < 0 ||
      length > schema.length - next
    ) {
      throw new IcebergError(
        'CORRUPT_DATA',
        `Invalid child count for Parquet schema element ${element.name}`,
      );
    }
    if (length && path.length >= maxSchemaDepth) {
      throw new IcebergError(
        'DATA_SIZE_LIMIT',
        'Parquet schema is too deeply nested',
      );
    }
    const children: SchemaTree[] = [];
    for (let child = 0; child < length; child++) {
      children.push(visit([...path, schema[next]?.name ?? ''], isMap));
    }
    return { element, path, children, count: next - start };
  }
  const root = visit([]);
  if (next !== schema.length) {
    throw new IcebergError(
      'CORRUPT_DATA',
      'Unexpected trailing Parquet schema elements',
    );
  }
  return root;
}

export function parquetChildById(
  source: SchemaTree,
  id: number,
  children: readonly SchemaTree[] = source.children,
): SchemaTree | undefined {
  const matches = children.filter(
    (child) => child.element.field_id === id,
  );
  if (matches.length > 1) {
    throw new IcebergError('CORRUPT_DATA', `Duplicate Parquet field ID ${id}`);
  }
  const match = matches[0];
  return match && !unavailableFields.has(match) ? match : undefined;
}

export function parquetListElement<
  Node extends { element: SchemaElement; children: readonly Node[] },
>(list: Node): Node | undefined {
  const [repeated] = list.children;
  if (
    list.children.length !== 1 ||
    repeated?.element.repetition_type !== 'REPEATED'
  ) {
    return;
  }
  const [child] = repeated.children;
  if (
    !child ||
    repeated.children.length !== 1 ||
    child.element.repetition_type === 'REPEATED' ||
    repeated.element.name === 'array' ||
    repeated.element.name === list.element.name + '_tuple'
  ) {
    return repeated;
  }
  return child;
}

export function parquetPhysicalName(
  node: SchemaTree,
  aliases: ReadonlyMap<SchemaTree, string>,
): string {
  return aliases.get(node) ?? node.element.name;
}
