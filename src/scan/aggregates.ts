import {
  hasLegacySpecs, recoverLegacyScanSpecs,
} from '../manifests/legacy-specs.js';
import { IcebergError } from '../errors.js';
import { requireManifestPartitionSpec } from '../manifests/partition-spec.js';
import { columnPath, nestedValue } from '../metadata/schema/fields.js';
import type { ColumnReference } from '../metadata/schema/fields.js';
import { withReadSignal } from '../io/files/file-io.js';
import { withReadBudget } from '../io/read/budget.js';
import type { FileIO } from '../io/files/file-io.js';
import type { ContentFileDescriptor } from '../manifests/index.js';
import {
  decimalParts,
  indexSchema,
  schemaFor,
  selectSnapshot,
  partitionSpecsById,
} from '../metadata/index.js';
import type { Field, Primitive, Schema, Snapshot, TableMetadata }
  from '../metadata/index.js';
import { compareValues, decodeSingleValue, hasBounds }
  from '../metrics/index.js';
import { ambiguousUuidBounds } from '../values/conversion.js';
import { bindScanPredicate } from '../predicate/index.js';
import type { BoundPredicate } from '../predicate/expression/types.js';
import { scanMetadataColumns } from './metadata/columns.js';
import {
  identityPartitionValues,
  isDirectColumnPredicate,
  manifestPredicatesMatch,
  matchesIdentityPartition,
} from './planning/file-match.js';
import { checkConcurrency } from './planning/options.js';
import type { CountRowsOptions } from './planning/options.js';
import { scanSchema, sourceTypeChangesForPlan }
  from './planning/manifest-pruning.js';
import { planSnapshotFiles } from './planning/snapshot-plan.js';
import type { FileScanTask } from './planning/index.js';
import { countRows } from './count.js';
import { columnScanOutput, type ColumnBatch } from './output/index.js';
import { scanResult } from './output/snapshot.js';
import { cancellableScan } from './row-stream.js';
import { requiredValue } from '../required-value.js';
import { decimalValue, formatDecimal, primitiveValue }
  from '../values/index.js';
import type { ColumnPath } from './projection-types.js';
import type { Row } from '../rows/index.js';

export type ScanAggregate =
  | { op: 'count'; column?: ColumnReference }
  | { op: 'count-null'; column: ColumnReference }
  | { op: 'min' | 'max'; column: ColumnReference };
export type ScanAggregateValue =
  bigint | number | string | boolean | Uint8Array | null;

type Extremum<Value, Path> =
  Path extends readonly [infer Head, ...infer Tail]
    ? Head extends keyof Value
      ? Extremum<NonNullable<Value[Head]>, Tail>
      : ScanAggregateValue
    : Value extends ScanAggregateValue ? Value | null : ScanAggregateValue;

type AggregateResult<Request, TRow> = Request extends {
  op: infer Operation; column?: infer Column;
} ? Operation extends 'min' | 'max'
    ? Extremum<TRow, ColumnPath<TRow, Column>>
    : bigint
  : never;

/** One result per request, with exact counts and nullable extrema. */
export type ScanAggregateResults<
  Requests extends readonly ScanAggregate[], TRow extends object = Row,
> = {
  -readonly [Index in keyof Requests]: AggregateResult<Requests[Index], TRow>;
};

type BoundAggregate =
  | {
      op: 'count';
      path: Field[] | undefined;
      type: Primitive | undefined;
      value: bigint;
    }
  | {
      op: 'count-null';
      path: Field[];
      type: Primitive | undefined;
      value: bigint;
    }
  | {
      op: 'min' | 'max';
      path: Field[];
      type: Primitive;
      value: ScanAggregateValue;
    };

function bindAggregates(
  schema: Schema,
  requests: readonly ScanAggregate[],
  caseSensitive: boolean | undefined,
): BoundAggregate[] {
  return requests.map(({ op, column }) => {
    if (op !== 'count' && op !== 'count-null' && op !== 'min' && op !== 'max') {
      throw new IcebergError('INVALID_ARGUMENT', 'Unknown scan aggregate');
    }
    const path =
      column === undefined
        ? undefined
        : columnPath(schema.fields, column, caseSensitive);
    if (op === 'count' && column === undefined) {
      return { op, path, type: undefined, value: 0n };
    }
    if (!path) {
      throw new IcebergError(
        'INVALID_ARGUMENT',
        `Unknown aggregate column ${String(column)}`,
      );
    }
    const type = path.at(-1)?.type;
    const comparable =
      typeof type === 'string' && hasBounds(type) ? type : undefined;
    if (op === 'min' || op === 'max') {
      if (!comparable) {
        throw new IcebergError(
          'INVALID_ARGUMENT',
          `Cannot aggregate ${String(column)} with ${op}`,
        );
      }
      return { op, path, type: comparable, value: null };
    }
    return { op, path, type: comparable, value: 0n };
  });
}

function add(aggregate: BoundAggregate, value: ScanAggregateValue): void {
  if (aggregate.op === 'count' || aggregate.op === 'count-null') {
    if (typeof value !== 'bigint') {
      throw new IcebergError(
        'INTERNAL_ERROR', 'Count aggregate values must be bigint',
      );
    }
    aggregate.value += value;
  } else if (
    value !== null &&
    (aggregate.value === null ||
      (aggregate.op === 'min'
        ? compareValues(aggregate.type, value, aggregate.value) < 0
        : compareValues(aggregate.type, value, aggregate.value) > 0))
  ) {
    aggregate.value = value;
  }
}

type AggregateKey = NonNullable<ScanAggregateValue>;
type BatchReducer = (batch: ColumnBatch) => void;

function bindBatch(group: readonly BoundAggregate[]): BatchReducer {
  const { path, type } = requiredValue(group[0], 'Aggregate request');
  if (!path) {
    return ({ rowCount }) => {
      for (const aggregate of group) {
        add(aggregate, BigInt(rowCount));
      }
    };
  }
  const [head, ...children] = path;
  const name = requiredValue(head, 'Aggregate column').name;
  const minimum = group.some(({ op }) => op === 'min');
  const maximum = group.some(({ op }) => op === 'max');
  const extrema = minimum || maximum;
  const decimal = type && decimalParts(type);
  // A fixed-scale coefficient preserves decimal order. Canonical UUID strings
  // have fixed separators and lowercase hex digits in unsigned byte order.
  const direct = decimal || type === 'uuid' || type === 'int' ||
    type === 'long' || type === 'date';
  function less(type: Primitive, left: AggregateKey, right: AggregateKey) {
    return direct ? left < right : compareValues(type, left, right) < 0;
  }
  function result(value: ScanAggregateValue) {
    return decimal && typeof value === 'bigint'
      ? formatDecimal(value, decimal[1]) : value;
  }
  return ({ columns, rowCount }) => {
    const column = requiredValue(columns[name], 'Aggregate values');
    let nulls = 0;
    let min: ScanAggregateValue = null;
    let max: ScanAggregateValue = null;
    for (const entry of column) {
      const raw = children.length ? nestedValue(entry, children) : entry;
      if (raw == null) {
        nulls++;
      } else if (extrema && type) {
        const value = decimal
          ? decimalValue(type, raw) : primitiveValue(type, raw);
        if (minimum && (min === null || less(type, value, min))) {
          min = value;
        }
        if (maximum && (max === null || less(type, max, value))) {
          max = value;
        }
      }
    }
    for (const aggregate of group) {
      switch (aggregate.op) {
        case 'count':
          aggregate.value += BigInt(rowCount - nulls);
          break;
        case 'count-null':
          aggregate.value += BigInt(nulls);
          break;
        case 'min':
          add(aggregate, result(min));
          break;
        case 'max':
          add(aggregate, result(max));
          break;
      }
    }
  };
}

function fileValue(
  aggregate: BoundAggregate,
  file: ContentFileDescriptor,
  identity: ReadonlyMap<number, unknown>,
  changedTypes: ReadonlySet<number>,
): ScanAggregateValue | undefined {
  const { recordCount } = file;
  const { path } = aggregate;
  const field = path?.at(-1);
  if (!field) {
    return recordCount;
  }
  if (recordCount === 0n) {
    return aggregate.op === 'count' || aggregate.op === 'count-null'
      ? 0n
      : null;
  }
  const { id } = field;
  const constant = identity.get(id);
  if (constant !== undefined && !changedTypes.has(id) && path?.length === 1) {
    const result = constantFileValue(aggregate, constant, recordCount);
    if (result !== undefined) {
      return result;
    }
  }
  // With an optional ancestor, stored counts may omit null rows from that
  // level.
  if (
    file.tightStats === false ||
    path?.slice(0, -1).some((parent) => !parent.required) ||
    file.valueCounts?.get(id) !== recordCount
  ) {
    return;
  }
  const nulls = file.nullCounts?.get(id);
  if (nulls === undefined || nulls < 0n || nulls > recordCount) {
    return;
  }
  if (aggregate.op === 'count') {
    return recordCount - nulls;
  }
  if (aggregate.op === 'count-null') {
    return nulls;
  }
  if (nulls === recordCount) {
    return null;
  }
  if (changedTypes.has(id)) {
    return;
  }
  return fileExtremum(
    aggregate, file, id, aggregate.type, recordCount - nulls,
  );
}

function constantFileValue(
  aggregate: BoundAggregate,
  constant: unknown,
  recordCount: bigint,
): ScanAggregateValue | undefined {
  if (aggregate.op === 'count') {
    return constant === null ? 0n : recordCount;
  }
  if (aggregate.op === 'count-null') {
    return constant === null ? recordCount : 0n;
  }
  return constant === null
    ? null
    : primitiveValue(aggregate.type, constant);
}

function fileExtremum(
  aggregate: BoundAggregate,
  file: ContentFileDescriptor,
  id: number,
  type: Primitive,
  nonNullCount: bigint,
): ScanAggregateValue | undefined {
  const { op } = aggregate;
  const nans =
    type === 'float' || type === 'double' ? file.nanCounts?.get(id) : 0n;
  if (nans === undefined || nans < 0n || nans > nonNullCount) {
    return;
  }
  if (nans > 0n && (op === 'max' || nans === nonNullCount)) {
    return NaN;
  }
  const low = file.lowerBounds?.get(id);
  const high = file.upperBounds?.get(id);
  if (low === undefined || high === undefined) {
    return;
  }
  return boundedExtremum(aggregate, type, low, high, file.tightStats === true);
}

function boundedExtremum(
  { op, value }: BoundAggregate,
  type: Primitive,
  low: Uint8Array,
  high: Uint8Array,
  tightStats: boolean,
): ScanAggregateValue | undefined {
  if (type === 'uuid' && ambiguousUuidBounds(low, high)) {
    return;
  }
  try {
    const lower = decodeSingleValue(type, low);
    const upper = decodeSingleValue(type, high);
    if (Number.isNaN(lower) || Number.isNaN(upper)) {
      return;
    }
    const boundsOrder = compareValues(type, lower, upper);
    if (boundsOrder > 0) {
      return;
    }
    if (tightStats && type !== 'string' && type !== 'binary') {
      return op === 'min' ? lower : upper;
    }
    // Iceberg bounds can be wider than the actual extrema. Equal bounds prove
    // an exact value.
    if (boundsOrder === 0) {
      return lower;
    }
    if (
      value !== null &&
      (op === 'min'
        ? compareValues(type, value, lower) <= 0
        : compareValues(type, value, upper) >= 0)
    ) {
      return null;
    }
  } catch {
    return undefined;
  }
}

/** Computes whole-table aggregates over visible rows in request order. */
export function aggregateRows<const Requests extends readonly ScanAggregate[]>(
  io: FileIO, metadata: TableMetadata, requests: Requests,
  options?: CountRowsOptions,
): Promise<ScanAggregateResults<Requests>>;
export async function aggregateRows(
  io: FileIO,
  metadata: TableMetadata,
  requests: readonly ScanAggregate[],
  options: CountRowsOptions = {},
): Promise<ScanAggregateValue[]> {
  const { signal } = options;
  signal?.throwIfAborted();
  checkConcurrency('fileConcurrency', options.fileConcurrency);
  checkConcurrency('rowGroupConcurrency', options.rowGroupConcurrency);
  if (hasLegacySpecs(metadata)) {
    metadata = await recoverLegacyScanSpecs(io, metadata, options);
  }
  const snapshot = selectSnapshot(metadata, options);
  const schema = snapshot
    ? scanSchema(metadata, snapshot, options)
    : schemaFor(metadata);
  const aggregates = bindAggregates(schema, requests, options.caseSensitive);
  const metadataColumns = scanMetadataColumns(metadata, schema, options);
  const predicate =
    options.where &&
    bindScanPredicate(
      metadataColumns?.schema ?? schema,
      options.where,
      false,
      options.caseSensitive,
      options.functions,
    );
  if (!snapshot || !aggregates.length) {
    return aggregates.map((item) => item.value);
  }
  if (aggregates.every(({ op, path }) => op === 'count' && !path)) {
    const count = await countRows(io, metadata, options);
    return aggregates.map(() => count);
  }
  io = withReadSignal(
    withReadBudget(io, options.readLimits?.inFlightReadBytes), signal,
  );
  if (metadataColumns?.hasPredicate) {
    await aggregateBatches(io, metadata, options, aggregates);
  } else {
    await aggregatePlannedFiles(
      io, metadata, schema, snapshot, options, aggregates, predicate,
    );
  }
  return aggregates.map((item) =>
    item.value instanceof Uint8Array ? Uint8Array.from(item.value) : item.value,
  );
}

async function aggregatePlannedFiles(
  io: FileIO,
  metadata: TableMetadata,
  schema: Schema,
  snapshot: Snapshot,
  options: CountRowsOptions,
  aggregates: readonly BoundAggregate[],
  predicate: BoundPredicate | undefined,
): Promise<void> {
  const sourceTypeChanges = sourceTypeChangesForPlan(metadata, schema);
  const tasks = await planSnapshotFiles(
    io,
    metadata,
    snapshot,
    schema,
    options,
    undefined,
    undefined,
    undefined,
    { sourceTypeChanges },
  );
  const specs = partitionSpecsById(metadata);
  const changedTypes = sourceTypeChanges();
  const fields = indexSchema(schema);
  const fallback: FileScanTask[] = [];
  const direct = options.where && isDirectColumnPredicate(options.where);
  for (const task of tasks) {
    options.signal?.throwIfAborted();
    const { file, specId } = task;
    const spec = requireManifestPartitionSpec(specs, specId);
    if (requiresRowAggregation(task, options)) {
      fallback.push(task);
      continue;
    }
    const identity = identityPartitionValues(spec, file.partition);
    const matches = matchesIdentityPartition(
      predicate || undefined,
      schema,
      identity,
      changedTypes,
    );
    if (matches === false) {
      continue;
    }
    if (
      matches === undefined &&
      !(
        predicate &&
        direct &&
        manifestPredicatesMatch(file, predicate, undefined, fields)
      )
    ) {
      fallback.push(task);
      continue;
    }
    const values = aggregates.map((aggregate) =>
      fileValue(aggregate, file, identity, changedTypes),
    );
    if (values.some((value) => value === undefined)) {
      fallback.push(task);
    } else {
      for (const [index, aggregate] of aggregates.entries()) {
        add(aggregate, values[index] ?? null);
      }
    }
  }
  if (fallback.length) {
    await aggregateBatches(io, metadata, options, aggregates, fallback);
  }
}

function requiresRowAggregation(
  task: FileScanTask,
  options: CountRowsOptions,
): boolean {
  return !!options.filter || task.deletes.length > 0 ||
    (!!options.orc && task.file.format === 'ORC');
}

// Both metadata filters and files with inconclusive statistics use the
// ordinary scan pipeline so deletes and row positions stay aligned.
async function aggregateBatches(
  io: FileIO,
  metadata: TableMetadata,
  options: CountRowsOptions,
  aggregates: readonly BoundAggregate[],
  tasks?: readonly FileScanTask[],
): Promise<void> {
  const groups = Map.groupBy(aggregates, ({ path }) => path?.at(-1)?.id);
  const reducers: BatchReducer[] = [];
  const columns: string[][] = [];
  for (const group of groups.values()) {
    reducers.push(bindBatch(group));
    const path = group[0]?.path;
    if (path) {
      columns.push(path.map((field) => field.name));
    }
  }
  const batches = cancellableScan({ ...options, columns }, (settings) =>
    scanResult(io, metadata, settings, columnScanOutput(
      undefined, settings.signal,
    ), { tasks, readEqualityManifests: true }),
  );
  for await (const batch of batches) {
    for (const reduce of reducers) {
      reduce(batch);
    }
  }
}
