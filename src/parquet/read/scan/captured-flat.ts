import { requiredValue } from '../../../required-value.js';
import type { Field, Schema } from '../../../metadata/index.js';
import { IcebergError } from '../../../errors.js';
import { combineReadSignals } from '../../../io/files/file-io.js';
import type { BufferRangeFile } from '../../../io/files/file-io.js';
import { readAheadBufferBudget, readAheadDemand }
  from '../../../io/read/ahead-budget.js';
import { rowIdField, sequenceField } from '../../../metadata/schema/columns.js';
import { missingValue } from '../../../metadata/schema/field-values.js';
import { parquetNativeColumns } from '../../../metadata/name-mapping.js';
import type { ParquetReadProjection } from '../../../io/read/projection.js';
import type { RowBatch } from '../../../rows/batches.js';
import { rowTemplate } from '../../../rows/wide-row-factory.js';
import { parquetSchema } from '../../schema.js';
import type {
  ColumnData, FileMetaData, SchemaElement, SchemaTree,
} from '../../types.js';
import { parquetChunkRows } from '../file/chunk-rows.js';
import { parquetChunkColumn } from '../columns/page-values.js';
import { decodeFlatParquetRun } from '../pages/index.js';
import type { FlatParquetRange } from '../pages/index.js';
import { decodeFlatParquetInWorker } from '../worker-pool.js';
import {
  coalesceParquetPageReads, readParquetRanges,
} from '../file/ranges.js';
import { parquetCompressors, parquetPrimitiveReader } from '../values/index.js';
import { canReadFlatCaptureLayout } from '../plaintext-capture.js';
import { smallFlatRanges } from './flat-ranges.js';
import { bytesPerMebibyteBigInt } from '../../../units/bytes.js';

function flatLeavesByColumn(
  metadata: FileMetaData,
): (SchemaElement | undefined)[] | undefined {
  const [root, ...stored] = metadata.schema;
  if (root?.num_children === stored.length) {
    return new Set(stored.map(({ name }) => name)).size === stored.length
      ? stored : undefined;
  }
  const tree = parquetSchema(metadata);
  const names = new Set<string>();
  const ids = new Set<number>();
  for (const { element: { name, field_id: id } } of tree.children) {
    if (names.has(name) || (id !== undefined && ids.has(id))) {
      return;
    }
    names.add(name);
    if (id !== undefined) {
      ids.add(id);
    }
  }
  const leaves: (SchemaElement | undefined)[] = [];
  function visit(node: SchemaTree): void {
    if (!node.children.length) {
      // Nested leaves still occupy physical column ordinals.
      leaves.push(node.path.length === 1 ? node.element : undefined);
      return;
    }
    node.children.forEach(visit);
  }
  tree.children.forEach(visit);
  return leaves;
}

function projectedFlatFields(
  stored: readonly (SchemaElement | undefined)[],
  fields: readonly Field[],
): (Field | undefined)[] | undefined {
  const ids = new Map<number, number>();
  for (const [index, element] of stored.entries()) {
    if (!element) {
      continue;
    }
    const id = element.field_id;
    if (id === undefined || ids.has(id) || !element.type ||
        element.num_children || element.repetition_type === 'REPEATED') {
      return;
    }
    ids.set(id, index);
  }
  const projected: (Field | undefined)[] = Array.from(stored, () => undefined);
  for (const field of fields) {
    const index = ids.get(field.id);
    if (index === undefined && !field.required && field.type === 'long' &&
        (field.id === rowIdField.id || field.id === sequenceField.id)) {
      continue;
    }
    if (index === undefined || projected[index] ||
        (field.type !== 'int' && field.type !== 'string' &&
          field.type !== 'long' && field.type !== 'double' &&
          field.type !== 'float')) {
      return;
    }
    projected[index] = field;
  }
  return projected;
}

interface FlatReadPlan {
  ranges: FlatParquetRange[];
  count: number;
}

function flatReadPlan(
  metadata: FileMetaData, schema: Schema, footerOffset: number,
): FlatReadPlan | undefined {
  const [group] = metadata.row_groups;
  if (!group || !canReadFlatCaptureLayout(metadata)) {
    return;
  }
  const stored = flatLeavesByColumn(metadata);
  if (!stored || stored.length !== group.columns.length) {
    return;
  }
  const fields = projectedFlatFields(stored, schema.fields);
  const count = Number(group.num_rows);
  const ranges = fields && smallFlatRanges(
    stored, fields, group, count, footerOffset,
  );
  if (!ranges?.length) {
    return;
  }
  let bytesRemaining = 16n * bytesPerMebibyteBigInt;
  for (const { column } of ranges) {
    const size = column.total_uncompressed_size;
    bytesRemaining -= size;
    if (size < 0n || bytesRemaining < 0n ||
        (column.codec !== 'UNCOMPRESSED' && column.codec !== 'SNAPPY' &&
          column.codec !== 'ZSTD')) {
      return;
    }
  }
  return { ranges, count };
}

interface FlatRead {
  start: number;
  bytes: Uint8Array;
  ranges: readonly FlatParquetRange[];
}

async function flatParquetBatch(
  { ranges, count }: FlatReadPlan,
  schema: Schema,
  projection: ParquetReadProjection,
  reads: readonly FlatRead[],
): Promise<RowBatch> {
  const chunks = new Map<string, ColumnData[]>();
  const packed = projection[parquetNativeColumns] === 'utf8';
  const onPage = (page: ColumnData) => {
    const pages = chunks.get(page.columnName);
    if (pages) {
      pages.push(page);
    } else {
      chunks.set(page.columnName, [page]);
    }
  };
  for (const { bytes, start, ranges } of reads) {
    const pending = decodeFlatParquetInWorker(
      bytes,
      start,
      ranges,
      packed,
      projection.parquetReadSignal,
      projection.requestParquetWorker,
    );
    const decoded = pending && await pending;
    projection.parquetReadSignal?.throwIfAborted();
    if (decoded) {
      decoded.forEach(onPage);
      continue;
    }
    decodeFlatParquetRun(
      bytes, start, ranges, parquetCompressors, packed, onPage, undefined, true,
    );
  }
  const elements = new Map(ranges.map(({ element }) =>
    [element.field_id, element],
  ));
  const { fields: outputFields } = schema;
  const names = outputFields.map(({ name }) => name);
  const integerColumns = outputFields.every(({ type, required }) =>
    type === 'int' && required,
  );
  const direct = integerColumns
    ? { chunks, physicalNames: names, privateChunks: true }
    : undefined;
  const loadColumns = () =>
    outputFields.map((field) => {
      const element = elements.get(field.id);
      const pages = element && chunks.get(element.name);
      const physicalType = field.type;
      if (physicalType !== 'long' && physicalType !== 'int' &&
          physicalType !== 'float' && physicalType !== 'double' &&
          physicalType !== 'string') {
        throw new RangeError('Unsupported flat Parquet field');
      }
      const read = element
        ? parquetPrimitiveReader(element, physicalType)
        : () => missingValue(field, projection);
      return parquetChunkColumn(field, pages, read, 0, count, !element);
    });
  return parquetChunkRows(
    names, rowTemplate(names), 0, count, loadColumns, direct,
  );
}

export function readCapturedFlatParquet(
  bytes: Uint8Array,
  metadata: FileMetaData,
  schema: Schema,
  projection: ParquetReadProjection,
  footerOffset: number,
): Promise<RowBatch | undefined> {
  const plan = flatReadPlan(metadata, schema, footerOffset);
  return plan
    ? flatParquetBatch(
      plan, schema, projection, [{ bytes, start: 0, ranges: plan.ranges }],
    )
    : Promise.resolve(undefined);
}

export async function readProjectedFlatParquet(
  file: BufferRangeFile,
  metadata: FileMetaData,
  schema: Schema,
  projection: ParquetReadProjection,
  footerOffset: number,
  parent: AbortSignal,
): Promise<RowBatch | undefined> {
  const plan = flatReadPlan(metadata, schema, footerOffset);
  const readLimit = projection.readLimits?.inFlightReadBytes ?? file.size;
  if (
    !plan || plan.ranges.some(({ offset, end }) => end - offset > readLimit)
  ) {
    return;
  }
  const pageRanges = plan.ranges.map(({ offset, end }) => ({
    start: offset, end,
  }));
  const coalesced = coalesceParquetPageReads(pageRanges);
  let readRanges = coalesced?.every(({ start, end }) =>
    end - start <= readLimit
  ) ? coalesced : pageRanges;
  const budget = projection[readAheadBufferBudget];
  const release = budget?.tryReserve(
    readRanges.reduce((sum, { start, end }) => sum + end - start, 0),
  );
  if (budget && !release) {
    return;
  }
  const controller = new AbortController();
  const signal = combineReadSignals(parent, controller.signal);
  async function fetchRanges(ranges: readonly { start: number; end: number }[],
    abortOnFailure: boolean) {
    const buffers = new Array<Uint8Array | undefined>(ranges.length);
    let failure: { error: unknown } | undefined;
    await readParquetRanges(
      (start, end) => file.read(start, end - start, signal),
      ranges.map(({ start, end }, index) => ({
        start,
        end,
        resolve(bytes) {
          buffers[index] = bytes;
        },
        reject(error) {
          failure ??= { error };
          if (abortOnFailure) {
            controller.abort(error);
          }
        },
      })),
      readLimit,
      4,
      signal,
    );
    return { buffers, failure };
  }
  try {
    let fetched = await fetchRanges(readRanges, readRanges === pageRanges);
    if (fetched.failure && readRanges !== pageRanges) {
      signal?.throwIfAborted();
      readRanges = pageRanges;
      fetched = await fetchRanges(readRanges, true);
    }
    if (fetched.failure) {
      throw fetched.failure.error;
    }
    await projection[readAheadDemand]?.wait();
    signal?.throwIfAborted();
    const reads = plan.ranges.map((range) => {
      const sourceIndex = readRanges.findIndex(({ start, end }) =>
        start <= range.offset && end >= range.end);
      const source = requiredValue(
        readRanges[sourceIndex],
        "readProjectedFlatParquet readRanges element",
      );
      const buffer = requiredValue(
        fetched.buffers[sourceIndex],
        "readProjectedFlatParquet buffers element",
      );
      const bytes = buffer.subarray(
        range.offset - source.start, range.end - source.start,
      );
      if (bytes.byteLength !== range.end - range.offset) {
        throw new IcebergError(
          'INVALID_RESPONSE', 'Unexpected Parquet byte count',
        );
      }
      return { start: range.offset, bytes, ranges: [range] };
    });
    return flatParquetBatch(plan, schema, projection, reads);
  } finally {
    release?.();
  }
}
