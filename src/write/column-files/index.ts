import { isDataFormat } from '../../io/files/formats.js';
import { dataLocation } from '../../io/locations/data-location.js';
import { IcebergError } from '../../errors.js';
import { fieldPath } from '../../metadata/schema/fields.js';
import type { WritableFileIO } from '../../io/files/file-io.js';
import { partitionTypes, type ContentFileDescriptor }
  from '../../manifests/index.js';
import {
  partitionSpecsById,
  lineageFields, schemaFor, specsFor, transformSourceIds,
} from '../../metadata/index.js';
import type { Schema, TableMetadata } from '../../metadata/index.js';
import { bindPredicate, type Predicate } from '../../predicate/index.js';
import type { ScanOptions } from '../../scan/planning/options.js';
import { planFiles } from '../../scan/index.js';
import { validateStoredValue } from '../../expressions/stored-expression.js';
import { readAlignedRows } from './read.js';
import type { ColumnPatch } from './read.js';
import {
  writeColumnDeleteVectors, type ColumnDeleteVectors,
} from './vectors.js';
import {
  writeOverlay, type OverlayWriter,
} from './write.js';
import type { UpdateOptions } from '../update.js';
import { predicateColumns } from '../rows/projection.js';
import { isKnownTransform } from '../../values/index.js';
import {
  assertWritableMetadata, cleanupFiles, schemaForPartitionSpec, writeFileFormat,
} from '../index.js';
import type { PreparedChange } from '../index.js';

function protectedColumns(schema: Schema, table: TableMetadata): Set<string> {
  const fields = specsFor(table)
    .flatMap((spec) =>
      spec.fields.filter((field) => field.transform !== 'void'),
    )
    .flatMap(transformSourceIds);
  const sort =
    table['sort-orders']
      ?.flatMap((order) => order.fields)
      .flatMap(transformSourceIds) ?? [];
  return new Set(
    [...fields, ...sort].flatMap(
      (id) => fieldPath(schema.fields, id)?.[0]?.name ?? [],
    ),
  );
}

function statsDependencies(table: TableMetadata) {
  const result = new Map<number, Set<number> | undefined>();
  for (const field of table['stats-fields'] ?? []) {
    if (field.type === 'partition-value') {
      continue;
    }
    const dependencies =
      field.type === 'expr-value' ? new Set<number>() : undefined;
    if (dependencies) {
      validateStoredValue(field.expr, (id) => {
        dependencies.add(id);
      });
    }
    result.set(field['field-id'], dependencies);
  }
  return result;
}

/**
 * An aligned file has one physical position for every base row, including
 * deleted rows.
 */
export async function prepareColumnFileUpdate(
  io: WritableFileIO,
  table: TableMetadata,
  tableLocation: string,
  where: Predicate,
  patch: ColumnPatch,
  read: ScanOptions,
  options: UpdateOptions,
): Promise<PreparedChange | null | undefined> {
  if (table['format-version'] !== 4) {
    throw new IcebergError(
      'UNSUPPORTED_FEATURE',
      'Column-file updates require Iceberg format v4',
    );
  }
  const schema = schemaFor(table);
  const fields = new Map(schema.fields.map((field) => [field.name, field]));
  const requiredNames = new Set(
    schema.fields.filter((field) => field.required).map((field) => field.name),
  );
  const protectedNames = protectedColumns(schema, table);
  const format = options.format ?? 'parquet';
  const fileFormat = writeFileFormat[format];
  if (
    !isDataFormat(fileFormat)
  ) {
    throw new IcebergError(
      'UNSUPPORTED_FEATURE',
      `Unsupported column file format ${format}`,
    );
  }

  const predicate = bindPredicate(schema, where);
  const tasks = await planFiles(io, table, {
    ...read,
    where,
    ignoreResiduals: true,
  });
  const [, sequence, timestamp] = lineageFields(schema.fields, 4);
  const specs = partitionSpecsById(table);
  const encryption = assertWritableMetadata(table, options.encryption);
  const now = Date.now();
  const derivedDependencies = statsDependencies(table);
  const location = dataLocation(table, tableLocation);
  const created: string[] = [];
  const columnUpdates = new Map<string, ContentFileDescriptor>();
  const vectors: ColumnDeleteVectors = [];
  const reader = {
    io, table, patch, predicate, fields, protectedNames,
    // Keep every physical position. Callbacks can inspect arbitrary columns.
    read: 'fixed' in patch ? {
      ...read,
      ...predicateColumns(schema, predicate, patch.fixed.map(([name]) => name)),
    } : read,
    sequence, timestamp,
  };
  const writer: OverlayWriter = {
    io, table, schema, sequence, timestamp, requiredNames,
    format, fileFormat, options,
    encryption, location, now, derivedDependencies, created,
  };

  try {
    for (const task of tasks) {
      const aligned = await readAlignedRows(reader, task);
      if (aligned === null) {
        await cleanupFiles(io, created);
        return null;
      }
      const { changed, input, positions, fillUntil } = aligned;
      if (!changed.size) {
        continue;
      }
      const spec = specs.get(task.specId);
      if (!spec) {
        throw new IcebergError(
          'INVALID_METADATA',
          `Unknown partition spec ${task.specId}`,
        );
      }
      if (spec.fields.some((field) => !isKnownTransform(field.transform))) {
        partitionTypes(
          schemaForPartitionSpec(table, spec), spec, options.transformResolver,
        );
      }
      const { file } = task;
      fillUntil(file.recordCount);
      const updated = await writeOverlay(writer, file, spec, changed, input);
      if (positions.size) {
        vectors.push({ path: file.path, positions });
      }
      columnUpdates.set(file.path, updated);
    }
    if (!columnUpdates.size) {
      return;
    }
    if (vectors.length) {
      await writeColumnDeleteVectors(
        io, table, location, vectors, columnUpdates,
        encryption, created, options.signal,
      );
    }
    return {
      groups: [],
      removed: [],
      created,
      columnUpdates,
      // Each overlay replaces values for the entire base file, including
      // rows outside the filter. Retrying must protect both sets of rows.
      conflictScope: { filter: where, targets: new Set(columnUpdates.keys()) },
      summary: { operation: 'overwrite' },
      preservesUnchangedRows: true,
    };
  } catch (error) {
    await cleanupFiles(io, created);
    throw error;
  }
}
