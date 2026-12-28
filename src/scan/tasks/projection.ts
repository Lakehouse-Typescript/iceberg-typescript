import type { LineageFields } from '../../metadata/schema/schema.js';
import { decimalParts, lineageFields } from '../../metadata/index.js';
import { parquetNativeColumns } from '../../metadata/name-mapping.js';
import { columnSelection } from '../output/index.js';
import type { ColumnSelection } from '../output/index.js';
import type { Field } from '../../metadata/index.js';
import { fieldPath, includePath } from '../../metadata/schema/fields.js';
import { IcebergError } from '../../errors.js';
import type { ContentFileDescriptor } from '../../manifests/index.js';
import type { BoundPredicate, Predicate, VariantField }
  from '../../predicate/index.js';
import type { ReadProjection } from '../../io/read/projection.js';
import type { EqualityDelete } from '../deletes.js';
import type { ScanSourceTask, FileScanRange } from '../planning/index.js';
import type { OrcReadOptions } from '../../orc/read/encryption.js';
import type { ScanContext } from './types.js';
import { lineageColumns } from '../metadata/lineage-columns.js';
import { snapshotHasAssignedRowIds } from '../../metadata/snapshot/lineage.js';

export function scanFieldPath(fields: readonly Field[], id: number): Field[] {
  const path = fieldPath(fields, id);
  if (!path) {
    throw new IcebergError('INTERNAL_ERROR', `Missing scan field ID ${id}`);
  }
  return path;
}

function statisticsPruning(
  file: ContentFileDescriptor,
  predicate: BoundPredicate | undefined,
  residual: BoundPredicate | undefined,
  position: { row: bigint },
): NonNullable<ReadProjection['parquetPruning']> | undefined {
  if (
    (file.format !== 'PARQUET' && file.format !== 'ORC') ||
    !(residual || predicate?.fieldIds.size)
  ) {
    return;
  }
  return {
    fieldIds: new Set([
      ...(predicate?.fieldIds ?? []),
      ...(residual?.fieldIds ?? []),
    ]),
    bloomFieldIds: new Set([
      ...(predicate?.bloomFields?.() ?? []),
      ...(residual?.bloomFields?.() ?? []),
    ]),
    ...(file.format === 'PARQUET' && {
      variantFields: [
        ...(predicate?.variantFields ?? []),
        ...(residual?.variantFields ?? []),
      ],
    }),
    mightMatch: (metrics) =>
      (predicate?.mightMatch(metrics) ?? true) &&
      (residual?.mightMatch(metrics) ?? true),
    onSkip(rows) {
      position.row += rows;
    },
  };
}

function decimalOutputFields(
  projection: readonly Field[],
  equalityIds: ReadonlySet<number>,
  predicate?: BoundPredicate,
  residual?: BoundPredicate,
): ReadonlySet<number> {
  return new Set(projection.flatMap(({ id, type }) =>
    typeof type === 'string' && decimalParts(type) && !equalityIds.has(id) &&
    !predicate?.fieldIds.has(id) && !residual?.fieldIds.has(id) ? [id] : [],
  ));
}

/**
 * A Parquet page filter for a single equality or IN predicate on a primitive
 * column.
 */
function parquetValueFilter(
  file: ContentFileDescriptor,
  predicate: BoundPredicate | undefined,
  where: Predicate | undefined,
  fields: readonly Field[],
): ReadProjection['parquetFilter'] {
  if (
    file.format !== 'PARQUET' ||
    !predicate ||
    !where ||
    (where.op !== 'eq' && where.op !== 'in') ||
    !('column' in where) ||
    where.transform !== undefined
  ) {
    return;
  }
  const field = fields.find((candidate) =>
    predicate.fieldIds.has(candidate.id),
  );
  if (!field || typeof field.type !== 'string') {
    return;
  }
  return { field, matches: (row) => predicate.evaluate(row) === true };
}

/**
 * Variant paths to read in place of whole variant columns, for variants the
 * scan neither outputs nor reads in full.
 */
function variantProjection(
  terms: readonly VariantField[],
  fullFieldIds: ReadonlySet<number>,
  projection: readonly Field[],
): Map<number, VariantField[]> {
  const paths = new Map<number, VariantField[]>();
  for (const term of terms) {
    if (fullFieldIds.has(term.id) || fieldPath(projection, term.id)) {
      continue;
    }
    const fieldTerms = paths.get(term.id) ?? [];
    fieldTerms.push(term);
    paths.set(term.id, fieldTerms);
  }
  return paths;
}

function sameFieldNames(
  first: LineageFields,
  second: LineageFields,
): boolean {
  return first.length === second.length &&
    first.every((field, index) => field.name === second[index]?.name);
}

export function requiredReadFields<T, Task extends ScanSourceTask>(
  scan: ScanContext<T, Task>,
): Field[] {
  const {
    options, schema, restrictions, predicate, projection, metadataColumns,
  } = scan;
  let readFields = options.filter ? schema.fields : projection;
  if (!options.filter) {
    for (const source of [predicate, restrictions]) {
      const allFields =
        source === predicate && metadataColumns
          ? metadataColumns.schema.fields
          : schema.fields;
      for (const id of source?.fieldIds ?? []) {
        const path = scanFieldPath(allFields, id);
        if (!path[0] || !metadataColumns?.ids.has(path[0].id)) {
          readFields = includePath(readFields, path);
        }
      }
    }
  }
  return readFields;
}

function addVariantProjection(
  dataRead: ReadProjection,
  equalityIds: ReadonlySet<number>,
  predicate: BoundPredicate | undefined,
  residual: BoundPredicate | undefined,
  projection: readonly Field[],
): void {
  const variantFields = dataRead.parquetPruning?.variantFields;
  if (variantFields?.length) {
    const fullFieldIds = new Set<number>(equalityIds);
    for (const source of [predicate, residual]) {
      for (const id of source?.fullFieldIds ?? source?.fieldIds ?? []) {
        fullFieldIds.add(id);
      }
    }
    const paths = variantProjection(variantFields, fullFieldIds, projection);
    if (paths.size) {
      dataRead.parquetVariantProjection = paths;
    }
  }
}

function orcUnmaskedFields(
  fields: readonly Field[],
  readLineage: readonly Field[] | undefined,
  predicate: BoundPredicate | undefined,
  residual: BoundPredicate | undefined,
  equalityIds: ReadonlySet<number>,
): ReadonlySet<number> {
  const unmasked = new Set(readLineage?.map((field) => field.id));
  // A masked parent can change the apparent value of a nested key.
  for (const fieldIds of [
    predicate?.fieldIds,
    residual?.fieldIds,
    equalityIds,
  ]) {
    for (const id of fieldIds ?? []) {
      for (const field of scanFieldPath(fields, id)) {
        unmasked.add(field.id);
      }
    }
  }
  return unmasked;
}

export function taskReadProjection<T, Task extends ScanSourceTask>(
  scan: ScanContext<T, Task>,
  file: ContentFileDescriptor,
  fields: readonly Field[],
  sharedOptions: ReadProjection,
  maskedOrc: OrcReadOptions | undefined,
  read: {
    position: { row: bigint };
    range: FileScanRange | undefined;
    identity: Map<number, unknown>;
    predicate: BoundPredicate | undefined;
    residual: BoundPredicate | undefined;
    equalityIds: ReadonlySet<number>;
    equalityDeletes: readonly EqualityDelete[];
    readLineage: LineageFields | undefined;
  },
): ReadProjection {
  const { options, output, restrictions, projection, metadataColumns } = scan;
  const { position, range, predicate, residual, equalityIds } = read;
  const dataRead: ReadProjection = {
    ...sharedOptions,
    identity: read.identity,
  };
  if (range) {
    dataRead.parquetRange = {
      start: range.start,
      end: range.start + range.length,
      onSkip(rows) {
        position.row += rows;
      },
    };
  }

  // Restricted rows are filtered after masking, so stored statistics cannot
  // prune for the user predicate.
  const statisticsPredicate = restrictions ? undefined : predicate;
  const pruning = statisticsPruning(
    file,
    statisticsPredicate,
    residual,
    position,
  );
  if (pruning && file.format === 'ORC') {
    dataRead.orcPruning = pruning;
  }
  if (pruning && file.format === 'PARQUET') {
    dataRead.parquetPruning = pruning;
    if (
      output.countFile &&
      !restrictions &&
      !options.filter &&
      !read.equalityDeletes.length &&
      !metadataColumns
    ) {
      pruning.allMatch = (metrics) =>
        (!statisticsPredicate ||
          statisticsPredicate.allMatch?.(metrics) === true) &&
        (!residual || residual.allMatch?.(metrics) === true);
    }
  }

  // Deletes and updates need physical positions before filtering.
  const filter =
    !output.positioned && !restrictions && !residual && !options.filter
      ? parquetValueFilter(file, predicate, options.where, fields)
      : undefined;
  if (filter) {
    dataRead.parquetFilter = filter;
  }

  if (!options.filter && !restrictions) {
    addVariantProjection(
      dataRead, equalityIds, predicate, residual, projection,
    );
    if (output.decimalCoefficients && file.format === 'PARQUET' &&
        !metadataColumns) {
      dataRead.parquetDecimalFields = decimalOutputFields(
        projection, equalityIds, predicate, residual,
      );
    }
  }
  if (file.format === 'ORC' && maskedOrc) {
    dataRead.orc = maskedOrc;
    dataRead.orcUnmaskedFieldIds = orcUnmaskedFields(
      fields, read.readLineage, predicate, residual, equalityIds,
    );
  }
  return dataRead;
}

export function taskLineageFields<T, Task extends ScanSourceTask>(
  scan: ScanContext<T, Task>,
  task: Task,
  fields: Field[],
  outputLineage: LineageFields | undefined,
) {
  const { options, metadataColumns, projection, restrictions, output } = scan;
  const { file } = task;
  const readLineage =
    options.lineage || metadataColumns?.lineageFields.length
      ? lineageFields(fields, scan.metadata['format-version'])
      : undefined;
  const alreadyProjected =
    fields === projection &&
    !restrictions &&
    !options.filter &&
    !metadataColumns &&
    (!readLineage ||
      (output.rowBatches?.enabled === true &&
        outputLineage !== undefined &&
        sameFieldNames(readLineage, outputLineage)));
  if (
    readLineage && file.firstRowId != null &&
    snapshotHasAssignedRowIds(scan.metadata, task.snapshotId)
  ) {
    fields = [...fields, ...readLineage];
  }
  return { fields, readLineage, alreadyProjected };
}

export function taskColumnSelection<T, Task extends ScanSourceTask>(
  scan: ScanContext<T, Task>,
  task: Task,
  fields: readonly Field[],
  readLineage: LineageFields | undefined,
  equalityDeletes: readonly EqualityDelete[],
  predicate: BoundPredicate | undefined,
  residual: BoundPredicate | undefined,
  position: { row: bigint },
) {
  const { output, restrictions, options, metadataColumns, projection } = scan;
  const { file } = task;
  const lineage = projectedLineageColumns(
    scan, task, readLineage, position, predicate, residual,
    equalityDeletes.length > 0,
  );
  if (lineage) {
    return { columnOutput: lineage, selection: undefined };
  }
  const canSelectColumns =
    (file.format === 'PARQUET' ||
      file.format === 'ORC' ||
      file.format === 'AVRO') &&
    !readLineage &&
    !restrictions &&
    !options.filter &&
    !metadataColumns;
  if (output.positioned) {
    const columnOutput = canSelectColumns
      ? positionedColumnOutput(
          output, task, position, predicate, residual, equalityDeletes,
        )
      : undefined;
    return { columnOutput, selection: undefined };
  }
  const columnOutput = canSelectColumns ? output.columns : undefined;
  const selectIntegerRows =
    canSelectColumns &&
    output.rowBatches?.enabled &&
    !output.rowBatches.map &&
    !residual &&
    !equalityDeletes.length &&
    (predicate?.integerRange || predicate?.integerMembership);
  const selection =
    (columnOutput && (predicate || residual || equalityDeletes.length)) ||
    selectIntegerRows
      ? columnSelection(
          fields,
          projection,
          equalityDeletes,
          residual,
          predicate,
        )
      : undefined;
  return { columnOutput, selection };
}

function positionedColumnOutput<T, Task extends ScanSourceTask>(
  output: ScanContext<T, Task>['output'],
  task: Task,
  position: { row: bigint },
  predicate: BoundPredicate | undefined,
  residual: BoundPredicate | undefined,
  equalityDeletes: readonly EqualityDelete[],
): typeof output.columns {
  const consume = output.positionedColumns;
  if (!consume || task.file.format !== 'PARQUET' ||
      predicate || residual || equalityDeletes.length) {
    return;
  }
  // The callback needs the original offsets, including gaps in the mask.
  return (source, exclusions) => {
    consume(source, task, position.row, exclusions);
    return [];
  };
}

function projectedLineageColumns<T, Task extends ScanSourceTask>(
  scan: ScanContext<T, Task>,
  task: Task,
  readLineage: LineageFields | undefined,
  position: { row: bigint },
  predicate: BoundPredicate | undefined,
  residual: BoundPredicate | undefined,
  hasEqualityDeletes: boolean,
): ScanContext<T, Task>['output']['columns'] {
  const { file, dataSequenceNumber } = task;
  const { output, restrictions, options, metadataColumns } = scan;
  const { firstRowId } = file;
  const columns = output.columns;
  if (
    scan.metadata['format-version'] === 3 && readLineage && !predicate &&
    !residual &&
    file.format === 'PARQUET' && columns && !output.positioned &&
    !restrictions && !options.filter && !hasEqualityDeletes &&
    !file.deletionVector && firstRowId != null && dataSequenceNumber != null &&
    snapshotHasAssignedRowIds(scan.metadata, task.snapshotId)
  ) {
    const projection = columnLineageProjection(scan, metadataColumns);
    if (!projection) {
      return;
    }
    // Position masks preserve file offsets for lineage inheritance.
    return (source, exclusions) => columns(lineageColumns(
      source, projection, readLineage,
      firstRowId + position.row, dataSequenceNumber,
    ), exclusions);
  }
}

function columnLineageProjection<T, Task extends ScanSourceTask>(
  scan: ScanContext<T, Task>,
  metadata: ScanContext<T, Task>['metadataColumns'],
): readonly Field[] | undefined {
  const { options, outputProjection, schema } = scan;
  if (options.lineage) {
    if (!metadata) {
      return [
        ...outputProjection,
        ...lineageFields(schema.fields, scan.metadata['format-version']),
      ];
    }
  } else if (metadata && metadata.ids.size === metadata.lineageFields.length) {
    return outputProjection;
  }
}

function parquetNativeMode(
  fields: readonly Field[],
  deleted: boolean,
): ReadProjection[typeof parquetNativeColumns] {
  if (deleted) {
    return fields.length && fields.every(
      (field) => field.type === 'int' || field.type === 'string',
    ) ? 'utf8' : undefined;
  }
  if (fields.some((field) => typeof field.type !== 'string')) {
    return 'nested';
  }
  if (fields.some(
    (field) =>
      field.type === 'string' || (field.type === 'int' && !field.required),
  )) {
    return 'utf8';
  }
}

export function configureNativeTaskRead(
  dataRead: ReadProjection,
  format: ContentFileDescriptor['format'],
  fields: readonly Field[],
  selection: ColumnSelection | undefined,
  hasDeleteMask: boolean,
  range: FileScanRange | undefined,
  limited: boolean,
): void {
  if (format === 'ORC' && !selection && !hasDeleteMask) {
    dataRead.orcNativeColumns = true;
  }
  if (format !== 'PARQUET') {
    return;
  }
  if (
    selection?.integers &&
    'lower' in selection.integers &&
    !hasDeleteMask &&
    !range
  ) {
    dataRead.parquetFilterDecodedIntegers = true;
    if (
      fields.some((field) => field.type === 'string') &&
      parquetNativeMode(fields, false) === 'utf8'
    ) {
      dataRead[parquetNativeColumns] = 'utf8';
    }
  }
  if (!selection && !limited) {
    const mode = parquetNativeMode(fields, hasDeleteMask);
    if (mode) {
      dataRead[parquetNativeColumns] = mode;
    }
  }
}

export function trackTaskPositions<T, Task extends ScanSourceTask>(
  scan: ScanContext<T, Task>,
  file: ContentFileDescriptor,
  readLineage: LineageFields | undefined,
  hasPositionDeletes: boolean,
): boolean {
  return (
    file.format !== 'PARQUET' ||
    scan.output.positioned === true ||
    readLineage !== undefined ||
    hasPositionDeletes ||
    scan.metadataColumns?.tracksPosition === true
  );
}
