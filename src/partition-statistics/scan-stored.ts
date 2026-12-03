import type { Row } from '../rows/index.js';
import type { FileIO } from '../io/files/file-io.js';
import type { TableMetadata, Field, Schema } from '../metadata/index.js';
import {
  withReadSignal,
  cancellableReadIterator,
} from '../io/files/file-io.js';
import { selectSnapshot } from '../metadata/index.js';
import {
  partitionProjection,
  resolvePartitionFields,
} from '../partition/projection.js';
import type { BoundPredicate } from '../predicate/index.js';
import { projectedFields, projectRow } from '../scan/output/index.js';
import { bindPredicate } from '../predicate/index.js';
import { fieldPath, includePath } from '../metadata/schema/fields.js';
import type { ReadProjection } from '../io/read/projection.js';
import type {
  ReadPartitionStatisticsOptions,
  PartitionStatistics,
  PartitionStatisticsScanOptions,
} from './model.js';
import {
  readStatisticsRow,
  readStatisticsFile,
} from './read-file.js';
import { statsSchema } from './schema.js';

export async function readPartitionStatistics(
  io: FileIO,
  table: TableMetadata,
  options: ReadPartitionStatisticsOptions = {},
): Promise<PartitionStatistics[]> {
  const rows: PartitionStatistics[] = [];
  for await (const row of scanStoredPartitionStatistics(
    withReadSignal(io, options.signal),
    table,
    options,
  )) {
    rows.push(readStatisticsRow(row));
  }
  return rows;
}

export function scanPartitionStatistics(
  io: FileIO,
  table: TableMetadata,
  options: PartitionStatisticsScanOptions = {},
): AsyncGenerator<Row, void, unknown> {
  return cancellableReadIterator(options.signal, (signal) =>
    scanStoredPartitionStatistics(withReadSignal(io, signal), table, {
      ...options,
      signal,
    }),
  );
}

async function* scanStoredPartitionStatistics(
  io: FileIO,
  table: TableMetadata,
  options: PartitionStatisticsScanOptions,
): AsyncGenerator<Row, void, unknown> {
  options.signal?.throwIfAborted();
  const snapshot = selectSnapshot(table, options);
  const descriptor = table['partition-statistics']?.find(
    (file) => file['snapshot-id'] === snapshot?.['snapshot-id'],
  );
  if (
    !descriptor &&
    options.columns === undefined &&
    options.where === undefined
  ) {
    return;
  }
  const partition = partitionProjection(table);
  let projected: Field[] | undefined;
  let predicate: BoundPredicate | undefined;
  const configure = (fields: Field[]) => {
    const schema = statsSchema(table, fields, false);
    projected =
      options.columns === undefined
        ? undefined
        : projectedFields(schema, options.columns);
    predicate =
      options.where === undefined
        ? undefined
        : bindPredicate(schema, options.where);
    if (!projected) {
      return schema;
    }
    let readFields = projected;
    for (const id of predicate?.fieldIds ?? []) {
      const path = fieldPath(schema.fields, id);
      if (path) {
        readFields = includePath(readFields, path);
      }
    }
    return { ...schema, fields: readFields };
  };
  const projection: ReadProjection = {};
  let schema: Schema;
  if (partition.unfamiliar.size && descriptor) {
    schema = statsSchema(table, partition.fields, false);
    projection.resolveSchema = (typeOf) =>
      configure(resolvePartitionFields(partition, (id) => typeOf([1, id])));
  } else {
    schema = configure(partition.fields);
    if (predicate?.fieldIds.size) {
      const bound = predicate;
      const bloomFieldIds = bound.bloomFields?.();
      const pruning = {
        fieldIds: bound.fieldIds,
        ...(bloomFieldIds && { bloomFieldIds: new Set(bloomFieldIds) }),
        mightMatch: bound.mightMatch,
        onSkip() {},
      };
      projection.parquetPruning = pruning;
      projection.orcPruning = pruning;
    }
  }
  if (!descriptor) {
    return;
  }
  if (options.orc?.keyProvider) {
    projection.orc = { keyProvider: options.orc.keyProvider };
  }
  for await (const row of readStatisticsFile(
    io,
    descriptor,
    schema,
    projection,
  )) {
    options.signal?.throwIfAborted();
    if (predicate && predicate.evaluate(row) !== true) {
      continue;
    }
    yield projected ? projectRow(row, projected) : row;
  }
}
