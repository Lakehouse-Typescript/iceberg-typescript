import type { SchemaTree, RowGroup } from '../../types.js';
import type { Schema, Field } from '../../../metadata/index.js';
import type { ParquetReadProjection } from '../../../io/read/projection.js';
import { fieldPath, nestedValue } from '../../../metadata/schema/fields.js';
import { parquetChildById } from '../../schema.js';
import { missingValue } from '../../../metadata/schema/field-values.js';
import {
  hasBounds, encodeSingleValue,
} from '../../../metrics/bounds-values.js';
import { geospatialType } from '../../../geospatial/index.js';
import type { PredicateMetrics } from '../../../predicate/index.js';
import type { ParquetPruningStatistics } from '../../layout.js';
import type { ParquetVariantField } from './variant-pruning.js';
import {
  parquetVariantField,
  parquetVariantStatistics,
  parquetVariantRanges,
} from './variant-pruning.js';
import type {
  ParquetPageField, ParquetPagePredicate,
} from '../../page-index.js';
import { readParquetBound } from '../../layout.js';
import type {
  MissingParquetColumn,
  ParquetReadPruning,
  ParquetMatch,
  PruningFields,
  PruningColumn,
  ParquetMembership,
  ParquetGroupMatcher,
} from '../pruning/types.js';
import {
  addMissingParquetMetrics,
  orderedPrimitive,
  parquetBounds,
} from '../pruning/bounds.js';
import { parquetGroupMatcher } from '../pruning/group.js';

export type { ParquetMembership } from '../pruning/types.js';
export { plaintextParquetMembership } from '../pruning/membership.js';
import { parquetPageLimits } from '../limits.js';

export function parquetMissingColumns(
  tree: SchemaTree,
  schema: Schema,
  options: ParquetReadProjection,
): MissingParquetColumn[] {
  const columns: MissingParquetColumn[] = [];
  for (const id of options.parquetPruning?.fieldIds ?? []) {
    const path = fieldPath(schema.fields, id);
    const target = path?.at(-1);
    if (!path || !target) {
      continue;
    }
    let parent = tree;
    let nullableParent = false;
    for (const [index, field] of path.entries()) {
      const stored = parquetChildById(parent, field.id);
      if (stored) {
        if (stored.element.repetition_type === 'REPEATED') {
          break;
        }
        nullableParent ||= stored.element.repetition_type !== 'REQUIRED';
        parent = stored;
        continue;
      }
      const initial = missingValue(field, options);
      if (initial == null && field.required) {
        break;
      }
      const children = path.slice(index + 1);
      const value =
        children.length && initial != null
          ? nestedValue(initial, children)
          : initial;
      const { type } = target;
      const isNaN = Number.isNaN(value);
      const bound =
        value != null && !isNaN && typeof type === 'string' && hasBounds(type)
          ? encodeSingleValue(type, value)
          : undefined;
      columns.push({
        id,
        isNull: value == null,
        isNaN,
        nullableParent,
        ...(bound && { bound }),
      });
      break;
    }
  }
  return columns;
}

export function matchMissingParquetColumns(
  pruning: ParquetReadPruning | undefined,
  columns: readonly MissingParquetColumn[],
  rows: number,
  onlyMissingColumns: boolean,
): ParquetMatch {
  if (!pruning || !columns.length || rows <= 0) {
    return 'some';
  }
  const metrics: PredicateMetrics = { recordCount: BigInt(rows) };
  addMissingParquetMetrics(metrics, columns);
  if (!pruning.mightMatch(metrics)) {
    return 'none';
  }
  return onlyMissingColumns && pruning.allMatch?.(metrics) === true
    ? 'all'
    : 'some';
}

function parquetPruningColumns(
  tree: SchemaTree,
  schema: Schema,
  identity: ParquetReadProjection['identity'],
  predicate: ParquetReadPruning,
  statistics: ParquetPruningStatistics,
): PruningFields {
  const leaves: SchemaTree[] = [];
  const collect = (node: SchemaTree): void => {
    if (node.children.length) {
      node.children.forEach(collect);
    } else {
      leaves.push(node);
    }
  };
  tree.children.forEach(collect);
  const orders =
    statistics.typeOrders?.length === leaves.length
      ? statistics.typeOrders
      : undefined;
  const ordinals = new Map(leaves.map((node, index) => [node, index]));
  const order = (leaf: SchemaTree): boolean | undefined => {
    const index = ordinals.get(leaf);
    return index === undefined ? undefined : orders?.[index];
  };
  const columns = new Map<string, PruningColumn>();
  const variants: ParquetVariantField[] = [];
  const visit = (node: SchemaTree, fields: readonly Field[]): void => {
    for (const { id, type } of fields) {
      const child = parquetChildById(node, id);
      if (
        !child ||
        child.element.repetition_type === 'REPEATED' ||
        identity?.has(id)
      ) {
        continue;
      }
      if (typeof type !== 'string') {
        if (type.type === 'struct') {
          visit(child, type.fields);
        }
        continue;
      }
      if (type === 'variant') {
        for (const term of predicate.variantFields ?? []) {
          if (term.id !== id) {
            continue;
          }
          const variant = parquetVariantField(child, term, order);
          if (variant) {
            variants.push(variant);
          }
        }
      } else if (
        predicate.fieldIds.has(id) &&
        !child.children.length
      ) {
        const spatial = geospatialType(type);
        const geospatial = spatial?.type === child.element.logical_type?.type &&
          spatial !== undefined;
        if (!geospatial && !hasBounds(type)) {
          continue;
        }
        columns.set(JSON.stringify(child.path), {
          node: child,
          id,
          type,
          order: order(child),
          ...(geospatial && { geospatial: true }),
        });
      }
    }
  };
  visit(tree, schema.fields);
  return { columns, variants };
}

function parquetPageFields(
  fields: PruningFields,
  paths: ReadonlyMap<string, string[]>,
): Map<string, ParquetPageField> {
  const result = new Map<string, ParquetPageField>();
  for (const [key, { node, id, type, order, geospatial }] of fields.columns) {
    if (geospatial) {
      continue;
    }
    const path = paths.get(key);
    const physicalType = node.element.type;
    if (!path || order !== true || !physicalType || !orderedPrimitive(node)) {
      continue;
    }
    result.set(JSON.stringify(path), {
      id,
      physicalType,
      floating: physicalType === 'FLOAT' || physicalType === 'DOUBLE',
      bounds(min, max) {
        const bounds = parquetBounds(node, type, min, max);
        if (bounds?.[0] !== undefined && bounds[1] !== undefined) {
          return [bounds[0], bounds[1]];
        }
      },
    });
  }
  for (const { typed, fallback } of fields.variants) {
    for (const leaf of fallback ? [typed, fallback] : [typed]) {
      const path = paths.get(leaf.path);
      const physicalType = leaf.element.type;
      if (
        !path ||
        leaf.order !== true ||
        !physicalType ||
        !orderedPrimitive(leaf)
      ) {
        continue;
      }
      result.set(JSON.stringify(path), {
        path: leaf.path,
        physicalType,
        floating: physicalType === 'FLOAT' || physicalType === 'DOUBLE',
        bounds(min, max) {
          const lo = readParquetBound(leaf.element, min);
          const hi = readParquetBound(leaf.element, max);
          if (
            lo !== undefined &&
            hi !== undefined &&
            !Number.isNaN(lo) &&
            !Number.isNaN(hi)
          ) {
            return [min, max];
          }
        },
      });
    }
  }
  return result;
}

interface ParquetPruningInput {
  tree: SchemaTree;
  schema: Schema;
  options: ParquetReadProjection;
  statistics: ParquetPruningStatistics | undefined;
  membership: ParquetMembership | undefined;
  missingColumns: readonly MissingParquetColumn[];
  paths: ReadonlyMap<string, string[]>;
  rowGroupCount: number;
}

interface ParquetPruningPlan {
  matchGroup: ParquetGroupMatcher | undefined;
  pageFields: ReadonlyMap<string, ParquetPageField>;
  pageMatcher(group: RowGroup, index: number): ParquetPagePredicate;
}

export function planParquetPruning(
  input: ParquetPruningInput,
): ParquetPruningPlan | undefined {
  const {
    tree,
    schema,
    options,
    statistics,
    membership,
    missingColumns,
    paths,
    rowGroupCount,
  } = input;
  const predicate = options.parquetPruning;
  if (!predicate || !statistics) {
    return;
  }
  const fields = parquetPruningColumns(
    tree,
    schema,
    options.identity,
    predicate,
    statistics,
  );
  return {
    matchGroup:
      statistics.groups.length === rowGroupCount
        ? parquetGroupMatcher(
            fields,
            predicate,
            statistics,
            membership,
            missingColumns,
            parquetPageLimits(options.readLimits),
          )
        : undefined,
    pageFields: parquetPageFields(fields, paths),
    pageMatcher(group, index) {
      const { variants } = fields;
      const raw = statistics.groups[index];
      const groupRows = group.num_rows;
      const groupStats =
        variants.length && raw?.length === group.columns.length
          ? parquetVariantStatistics(group, raw, groupRows)
          : undefined;
      return (metrics) => {
        addMissingParquetMetrics(metrics, missingColumns);
        const variantFieldRange = parquetVariantRanges(
          variants,
          metrics.recordCount,
          (path, type) => {
            const stats = metrics.variantStats?.get(path);
            // An all-null chunk can supply null counts even when it has no page
            // index.
            return (
              stats ??
              (groupStats?.(path, type)?.nullCount === groupRows
                ? { nullCount: metrics.recordCount }
                : undefined)
            );
          },
        );
        return predicate.mightMatch(
          variantFieldRange ? { ...metrics, variantFieldRange } : metrics,
        );
      };
    },
  };
}
