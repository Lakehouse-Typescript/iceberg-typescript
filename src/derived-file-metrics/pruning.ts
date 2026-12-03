import type { Field, Primitive, Schema, TableMetadata }
  from '../metadata/index.js';
import { indexSchema, specsFor } from '../metadata/index.js';
import { statsOnlyFieldType } from '../metadata/metrics/fields.js';
import { hasBounds } from '../metrics/bounds-values.js';
import { parseStoredValueExpression } from '../expression-json/decode.js';
import { bindStoredRowValue, statsTransformKey } from '../predicate/index.js';
import { transformType } from '../values/index.js';
import type { ContentFileDescriptor } from '../manifests/index.js';

/**
 * Matches only expressions that are known to have the same semantics during
 * writes and scans.
 */
export function statsFieldsForPruning(
  table: TableMetadata,
  schema: Schema,
  changedTypes: ReadonlySet<number>,
) {
  if (!table['stats-fields']?.length) {
    return;
  }
  const expressionFieldIds = new Map<string, number>();
  const partitionStatsBySpec = new Map<number, Map<string, number>>();
  const fields = indexSchema(schema);
  for (const stat of table['stats-fields']) {
    const type = statsOnlyFieldType(table, stat);
    if (type === undefined || !hasBounds(type)) {
      continue;
    }
    const statsFieldId = stat['field-id'];
    try {
      if (stat.type === 'expr-value') {
        const key = expressionMetricKey(schema, stat.expr, type, changedTypes);
        if (key !== undefined) {
          expressionFieldIds.set(key, statsFieldId);
        }
      } else if (stat.type === 'partition-value') {
        indexPartitionMetrics(
          table, stat['partition-field-id'], type, statsFieldId, fields,
          changedTypes,
          partitionStatsBySpec,
        );
      }
    } catch {
      // Optional stats can have unrecognized expressions or historical field
      // types.
    }
  }
  if (!expressionFieldIds.size && !partitionStatsBySpec.size) {
    return;
  }
  return (file: ContentFileDescriptor, partitionSpecId: number) =>
    (key: string): number | undefined => {
      const usable = (id: number | undefined) =>
        id !== undefined &&
        (file.valueCounts?.has(id) ||
          file.lowerBounds?.has(id) ||
          file.upperBounds?.has(id));
      const expressionFieldId = expressionFieldIds.get(key);
      if (usable(expressionFieldId)) {
        return expressionFieldId;
      }
      const partitionStatsFieldId =
        partitionStatsBySpec.get(partitionSpecId)?.get(key);
      if (usable(partitionStatsFieldId)) {
        return partitionStatsFieldId;
      }
    };
}

function expressionMetricKey(
  schema: Schema,
  input: unknown,
  type: Primitive,
  changedTypes: ReadonlySet<number>,
): string | undefined {
  const expression = parseStoredValueExpression(schema, input);
  if (expression.type === 'apply') {
    const ref = expression.function;
    if (
      typeof ref !== 'object' ||
      !('catalog' in ref) ||
      ref.catalog !== 'iceberg_functions'
    ) {
      return;
    }
  }
  const bound = bindStoredRowValue(schema, expression, type);
  if (
    bound.statsKey !== undefined &&
    bound.type === type &&
    [...bound.fieldIds].every((field) => !changedTypes.has(field))
  ) {
    return bound.statsKey;
  }
}

function indexPartitionMetrics(
  table: TableMetadata,
  partitionFieldId: number | undefined,
  type: Primitive,
  id: number,
  fields: ReadonlyMap<number, Field>,
  changedTypes: ReadonlySet<number>,
  bySpec: Map<number, Map<string, number>>,
): void {
  for (const spec of specsFor(table)) {
    const partition = spec.fields.find(
      (field) => field['field-id'] === partitionFieldId,
    );
    const sourceId = partition?.['source-id'];
    const source =
      sourceId === undefined ? undefined : fields.get(sourceId);
    if (
      !partition ||
      !source ||
      changedTypes.has(source.id) ||
      transformType(partition.transform, source.type) !== type
    ) {
      continue;
    }
    const key = statsTransformKey(
      source.id,
      source.type,
      partition.transform,
    );
    if (key === undefined) {
      continue;
    }
    const fieldIdsByTransform =
      bySpec.get(spec['spec-id']) ?? new Map<string, number>();
    fieldIdsByTransform.set(key, id);
    bySpec.set(spec['spec-id'], fieldIdsByTransform);
  }
}
