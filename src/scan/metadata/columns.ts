import type { Row } from '../../rows/index.js';
import { isLineageMetadataId, partitionField, scanMetadataFields }
  from '../../metadata/schema/columns.js';
import { IcebergError } from '../../errors.js';
import type { FileIO } from '../../io/files/file-io.js';
import { columnPath } from '../../metadata/schema/fields.js';
import type { ColumnReference } from '../../metadata/schema/fields.js';
import { partitionSpecsById, requirePartitionSpec }
  from '../../metadata/index.js';
import type { Field, Schema, Snapshot, TableMetadata }
  from '../../metadata/index.js';
import { partitionProjection } from '../../partition/projection.js';
import type { Predicate, ValueExpression } from '../../predicate/index.js';
import type { ScanOptions } from '../planning/options.js';
import type { ScanSourceTask } from '../planning/index.js';
import { primitiveValue } from '../../values/index.js';

const fields = scanMetadataFields;
const byName = new Map(fields.map((field) => [field.name, field]));
const byId = new Map(fields.map((field) => [field.id, field]));
const partitionColumn = partitionField.name;

type Reference = ColumnReference | number;
type Visit = (reference: Reference) => void;

function visitExpression(expression: ValueExpression, visit: Visit): void {
  switch (expression.type) {
    case 'reference':
      visit('id' in expression ? expression.id : expression.name);
      break;
    case 'extract':
      visitExpression(expression.source, visit);
      break;
    case 'apply':
      for (const input of expression.arguments) {
        if ('op' in input) {
          visitPredicate(input, visit);
        } else {
          visitExpression(input, visit);
        }
      }
      break;
  }
}

function visitPredicate(predicate: Predicate, visit: Visit): void {
  if (predicate.op === 'runtime') {
    return;
  }
  if ('column' in predicate) {
    visit(predicate.column);
  } else if ('predicates' in predicate) {
    for (const child of predicate.predicates) {
      visitPredicate(child, visit);
    }
  } else if (predicate.op === 'not') {
    visitPredicate(predicate.predicate, visit);
  } else if ('child' in predicate) {
    visitExpression(predicate.child, visit);
  } else if ('left' in predicate) {
    visitExpression(predicate.left, visit);
    visitExpression(predicate.right, visit);
  }
}

function metadataField(
  schema: Schema,
  reference: Reference,
  caseSensitive: boolean,
): Field | undefined {
  if (typeof reference === 'number') {
    const field = byId.get(reference);
    if (field && columnPath(schema.fields, [field.name], caseSensitive)) {
      throw new IcebergError(
        'INVALID_ARGUMENT',
        `Metadata column ${field.name} conflicts with a table field`,
      );
    }
    return field;
  }
  const name = typeof reference === 'string' ? reference : reference[0];
  if (!name?.startsWith('_')) {
    return;
  }
  const first = caseSensitive ? name : name.toLowerCase();
  const field =
    byName.get(first) ??
    (typeof reference === 'string' && first.startsWith('_partition.')
      ? byName.get(partitionColumn)
      : undefined);
  if (
    field &&
    !columnPath(schema.fields, [field.name], caseSensitive) &&
    !columnPath(schema.fields, reference, caseSensitive)
  ) {
    return field;
  }
}

function hasMetadataPredicate(
  schema: Schema,
  predicate: Predicate | undefined,
  caseSensitive = true,
): boolean {
  let found = false;
  if (predicate) {
    visitPredicate(predicate, (reference) => {
      found ||= metadataField(schema, reference, caseSensitive) !== undefined;
    });
  }
  return found;
}

/** Keeps the data conditions that can safely prune files during planning. */
export function dataPlanningPredicate(
  schema: Schema,
  predicate: Predicate | undefined,
  caseSensitive = true,
): Predicate | undefined {
  if (!predicate || !hasMetadataPredicate(schema, predicate, caseSensitive)) {
    return predicate;
  }
  return project(predicate);

  function project(term: Predicate, negated = false): Predicate | undefined {
    if (term.op === 'not') {
      return project(term.predicate, !negated);
    }
    if ('predicates' in term) {
      const conjunction = (term.op === 'and') !== negated;
      const predicates: Predicate[] = [];
      for (const child of term.predicates) {
        const projected = project(child, negated);
        if (projected) {
          predicates.push(projected);
        } else if (!conjunction) {
          return;
        }
      }
      if (predicates.length === 1) {
        return predicates[0];
      }
      if (predicates.length > 0 || !conjunction) {
        return { op: conjunction ? 'and' : 'or', predicates };
      }
      return;
    }
    if (!hasMetadataPredicate(schema, term, caseSensitive)) {
      return negated ? { op: 'not', predicate: term } : term;
    }
  }
}

type PartitionProjection = ReturnType<typeof partitionProjection>;

export interface ScanMetadataColumns {
  schema: Schema;
  ids: ReadonlySet<number>;
  hasPredicate: boolean;
  includesDeleted: boolean;
  tracksPosition: boolean;
  lineageFields: Field[];
  hasProjection: boolean;
  partitionProjection: PartitionProjection | undefined;
  values(
    task: ScanSourceTask,
  ): (position: bigint, deleted: boolean) => Row;
}

export function scanMetadataColumns(
  table: TableMetadata,
  schema: Schema,
  options: Pick<ScanOptions, 'columns' | 'where' | 'caseSensitive'>,
  resolvedPartition?: PartitionProjection,
): ScanMetadataColumns | undefined {
  let selected: Map<string, Field> | undefined;
  const add = (reference: Reference): boolean => {
    const field = metadataField(
      schema,
      reference,
      options.caseSensitive ?? true,
    );
    if (!field) {
      return false;
    }
    if (isLineageMetadataId(field.id) && table['format-version'] < 3) {
      throw new IcebergError(
        'UNSUPPORTED_FEATURE',
        `Metadata column ${field.name} requires format version 3`,
      );
    }
    if (field.name === '_last_updated_timestamp' &&
      table['format-version'] < 4) {
      throw new IcebergError(
        'UNSUPPORTED_FEATURE', 'Timestamp lineage requires format version 4',
      );
    }
    (selected ??= new Map()).set(field.name, field);
    return true;
  };
  for (const column of options.columns ?? []) {
    add(column);
  }
  const hasProjection = selected !== undefined;
  let hasPredicate = false;
  if (options.where) {
    visitPredicate(options.where, (reference) => {
      if (add(reference)) {
        hasPredicate = true;
      }
    });
  }
  const requested = selected;
  if (!requested) {
    return;
  }
  const partition = requested.get(partitionColumn);
  const layout = partition && (resolvedPartition ?? partitionProjection(table));
  if (partition && layout) {
    requested.set(partitionColumn, {
      ...partition,
      type: { type: 'struct', fields: layout.fields },
    });
  }
  const metadataFields = [...requested.values()];
  const allSpecs = layout && partitionSpecsById(table);
  const selectedLineage = metadataFields.filter((field) =>
    isLineageMetadataId(field.id),
  );
  const includesDeleted = requested.has('_deleted');
  const tracksPosition = includesDeleted || requested.has('_pos');
  return {
    schema: { ...schema, fields: [...schema.fields, ...metadataFields] },
    ids: new Set(metadataFields.map((field) => field.id)),
    hasPredicate,
    hasProjection,
    includesDeleted,
    tracksPosition,
    lineageFields: selectedLineage,
    partitionProjection: layout,
    values(task) {
      const constants: Row = {};
      if (requested.has('_file')) {
        constants._file = task.file.path;
      }
      if (requested.has('_spec_id')) {
        constants._spec_id = task.specId;
      }
      let partition: Row | null = null;
      if (layout?.fields.length && allSpecs) {
        const spec = requirePartitionSpec(allSpecs, task.specId);
        const names = new Map(
          spec.fields.map((field) => [field['field-id'], field.name]),
        );
        partition = Object.fromEntries(
          layout.fields.map((field) => {
            const name = names.get(field.id);
            const value = name === undefined ? null : task.file.partition[name];
            return [
              field.name,
              value == null ? null : primitiveValue(field.type, value),
            ];
          }),
        );
      }
      return (position, deleted) => ({
        ...constants,
        ...(requested.has('_pos') && { _pos: position }),
        ...(includesDeleted && { _deleted: deleted }),
        ...(layout && { _partition: partition && structuredClone(partition) }),
      });
    },
  };
}

export async function resolveScanMetadataColumns(
  io: FileIO,
  table: TableMetadata,
  schema: Schema,
  options: ScanOptions<object>,
  snapshot?: Snapshot | Snapshot[],
  selected = scanMetadataColumns(table, schema, options),
): Promise<ScanMetadataColumns | undefined> {
  const projection = selected?.partitionProjection;
  if (!projection?.unfamiliar.size) {
    return selected;
  }
  const { resolvePartitionProjection } =
    await import('../../partition/projection-history.js');
  const resolved = await resolvePartitionProjection(io, table, projection, {
    ...(Array.isArray(snapshot) ? { snapshots: snapshot } : { snapshot }),
    encryption: options.encryption,
    signal: options.signal,
  });
  return scanMetadataColumns(table, schema, options, resolved);
}
