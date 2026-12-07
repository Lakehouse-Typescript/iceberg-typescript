import type { Row } from '../rows/index.js';
import { mainBranch } from '../metadata/schema/values.js';
import { ManifestContent } from '../manifests/wire.js';
import { IcebergError } from '../errors.js';
import type { Constraint, ConstraintStatuses }
  from '../metadata/schema/constraints.js';
import { equalKey } from '../deletes/equality-key-index.js';
import type { EncryptionWriteOptions } from '../encryption/index.js';
import { fieldPath, nestedValue } from '../metadata/schema/fields.js';
import type { FileIO } from '../io/files/file-io.js';
import {
  lineageFields,
  schemaFor,
  selectSnapshot,
  storedSnapshotRef,
} from '../metadata/index.js';
import type { Schema, Snapshot, TableMetadata } from '../metadata/index.js';
import type { OrcKeyOptions } from '../orc/read/encryption.js';
import { bindPredicate } from '../predicate/index.js';
import type { WriteDefaultFunctionResolver } from '../predicate/index.js';
import { parseRestPredicate } from '../expression-json/decode.js';
import { scanRowsWithPosition } from '../scan/index.js';
import type { ScanOptions } from '../scan/planning/options.js';
import type { SnapshotContent } from './snapshot/prepare.js';
import type { SnapshotWriteOptions } from './control.js';

type DeterministicFunction = NonNullable<
  ReturnType<WriteDefaultFunctionResolver>
> & { deterministic: true };
export type ConstraintFunctionResolver = (
  ...args: Parameters<WriteDefaultFunctionResolver>
) => DeterministicFunction | undefined;

export interface ValidateConstraintsOptions extends SnapshotWriteOptions {
  branch?: string;
  /** Validate all constraints when omitted. */
  names?: readonly string[];
  encryption?: EncryptionWriteOptions;
  retries?: number;
}

function previousStatus(parent: Snapshot | undefined, id: number): boolean {
  const statuses = parent?.['constraint-statuses'];
  return (
    statuses?.validated?.includes(id) === true ||
    statuses?.valid?.includes(id) === true
  );
}

function checkConstraint(
  schema: Schema,
  definition: Constraint,
  functions?: ConstraintFunctionResolver,
): {
  fieldIds: readonly number[] | ReadonlySet<number>;
  violates(row: Row, changed: boolean): boolean;
  invalid: boolean;
} {
  if (definition.type === 'check') {
    const predicate = parseRestPredicate(
      schema,
      definition.expression,
      true,
      true,
    );
    const bound = bindPredicate(
      schema,
      predicate,
      true,
      true,
      (reference, types) => {
        const resolved = functions?.(reference, types);
        if (resolved?.deterministic === true) {
          return resolved;
        }
        throw new IcebergError(
          'INVALID_ARGUMENT',
          `Check constraint ${definition
            .name} requires a deterministic function ${JSON.stringify(
            reference)}`,
        );
      },
    );
    let invalid = false;
    return {
      fieldIds: bound.fieldIds,
      get invalid() {
        return invalid;
      },
      violates(row, changed) {
        const violation = bound.evaluate(row) !== true;
        invalid ||= violation;
        return changed && violation;
      },
    };
  }
  const paths = definition['field-ids'].map((id) => {
    const path = fieldPath(schema.fields, id);
    if (!path) {
      throw new IcebergError(
        'INVALID_METADATA',
        `Unknown constraint field ID ${id}`,
      );
    }
    return path;
  });
  const prior = new Map<string, boolean>();
  return {
    fieldIds: definition['field-ids'],
    invalid: false,
    violates(row, changed) {
      const values = paths.map((path) => nestedValue(row, path));
      if (values.some((value) => value == null)) {
        if (definition.type === 'primary-key') {
          this.invalid = true;
          return changed;
        }
        return false;
      }
      const key = equalKey(values);
      const existing = prior.get(key);
      if (existing === undefined) {
        prior.set(key, changed);
        return false;
      }
      this.invalid = true;
      return changed || existing;
    },
  };
}

function constraintColumns(
  schema: Schema,
  checks: Iterable<ReturnType<typeof checkConstraint>, unknown, unknown>,
): string[][] {
  const ids = new Set([...checks].flatMap((check) => [...check.fieldIds]));
  return [...ids].map((id) => {
    const path = fieldPath(schema.fields, id);
    if (!path) {
      throw new IcebergError(
        'INVALID_METADATA',
        `Unknown constraint field ID ${id}`,
      );
    }
    return path.map((field) => field.name);
  });
}

function scanStatuses(
  definitions: readonly Constraint[],
  selected: readonly Constraint[],
  pending: ReadonlyMap<number, ReturnType<typeof checkConstraint>>,
  prior: Snapshot['constraint-statuses'],
): ConstraintStatuses {
  const statuses: ConstraintStatuses = {};
  const validated = new Set(
    selected.map((definition) => definition['constraint-id']),
  );
  const previous = new Map<number, keyof ConstraintStatuses>();
  const statusNames = [
    'validated',
    'valid',
    'invalid',
  ] satisfies (keyof ConstraintStatuses)[];
  for (const status of statusNames) {
    for (const id of prior?.[status] ?? []) {
      previous.set(id, status);
    }
  }
  for (const definition of definitions) {
    const id = definition['constraint-id'];
    let status: keyof ConstraintStatuses;
    if (validated.has(id)) {
      if (pending.has(id)) {
        status = 'validated';
      } else {
        status = 'invalid';
      }
    } else {
      status = previous.get(id) ?? 'unvalidated';
    }
    (statuses[status] ??= []).push(id);
  }
  return statuses;
}

function onlyRetainsConstraintStatus(content: SnapshotContent) {
  const operation = content.summary.operation;
  const added =
    content.groups.some(
      (group) =>
        group.content === ManifestContent.Data && group.files.length > 0,
    ) ||
    content.imported?.some((manifest) => manifest.files.length > 0) ||
    Boolean(content.columnUpdates?.size);
  return (
    content.verifyRewriteRows !== undefined ||
    (!content.validateNewlyVisibleRows && (
      content.removesRowsOnly ||
      operation === 'delete' ||
      (operation === 'replace' && !content.validateReplacedRows) ||
      !added
    ))
  );
}

function constraintStatus(
  invalid: boolean,
  definition: Constraint,
  allChanged: boolean,
  inherited: boolean,
): keyof ConstraintStatuses {
  let status: keyof ConstraintStatuses;
  if (invalid) {
    status = 'invalid';
  } else if (allChanged || definition.type !== 'check') {
    status = 'validated';
  } else if (inherited) {
    status = 'valid';
  } else {
    status = 'unvalidated';
  }
  return status;
}

export async function prepareConstraintValidation(
  io: FileIO,
  table: TableMetadata,
  options: ValidateConstraintsOptions,
): Promise<SnapshotContent | undefined> {
  if (table['format-version'] !== 4) {
    throw new IcebergError(
      'UNSUPPORTED_FEATURE',
      'Constraint validation requires Iceberg format version 4',
    );
  }
  const branch = options.branch ?? mainBranch;
  if (
    branch !== mainBranch &&
    storedSnapshotRef(table, branch)?.type !== 'branch'
  ) {
    throw new IcebergError('INVALID_ARGUMENT', `Unknown branch ${branch}`);
  }
  const definitions = table.constraints ?? [];
  const names = options.names && new Set(options.names);
  for (const name of names ?? []) {
    if (!definitions.some((definition) => definition.name === name)) {
      throw new IcebergError('INVALID_ARGUMENT', `Unknown constraint ${name}`);
    }
  }
  const selected = definitions.filter(
    (definition) => !names || names.has(definition.name),
  );
  if (!selected.length) {
    return;
  }
  const schema = schemaFor(table);
  const pending = new Map(
    selected.map((definition) => [
      definition['constraint-id'],
      checkConstraint(schema, definition, options.constraintFunctions),
    ]),
  );
  const columns = constraintColumns(schema, pending.values());
  const prior = selectSnapshot(table, { ref: branch })?.['constraint-statuses'];
  for await (const { row } of scanRowsWithPosition(io, table, {
    ref: branch,
    columns,
    encryption: options.encryption,
    ...(options.orc && { orc: { ...options.orc, missingKey: 'error' } }),
    ...(options.signal && { signal: options.signal }),
  })) {
    for (const [id, check] of pending) {
      if (check.violates(row, true)) {
        pending.delete(id);
      }
    }
    if (!pending.size) {
      break;
    }
  }
  options.signal?.throwIfAborted();
  return {
    groups: [],
    removed: [],
    summary: { operation: 'replace' },
    constraintStatuses: scanStatuses(definitions, selected, pending, prior),
  };
}

async function visiblePositions(
  io: FileIO,
  table: TableMetadata,
  parent: Snapshot | undefined,
  options: ScanOptions,
): Promise<Map<string, Set<bigint>>> {
  const visible = new Map<string, Set<bigint>>();
  if (parent) {
    for await (const { task, position } of scanRowsWithPosition(io, table, {
      ...options,
      snapshotId: parent['snapshot-id'],
      columns: [],
    })) {
      const path = task.file.path;
      let positions = visible.get(path);
      if (!positions) {
        positions = new Set();
        visible.set(path, positions);
      }
      positions.add(position);
    }
  }
  return visible;
}

/**
 * Only rows new to this snapshot can introduce a violation, even if retained
 * rows already violate it.
 */
export async function validateLocalConstraints(
  io: FileIO,
  candidate: TableMetadata,
  snapshot: Snapshot,
  parent: Snapshot | undefined,
  content: SnapshotContent,
  encryption: EncryptionWriteOptions | undefined,
  signal: AbortSignal | undefined,
  functions?: ConstraintFunctionResolver,
  orc?: OrcKeyOptions,
): Promise<ConstraintStatuses> {
  const definitions = candidate.constraints ?? [];
  const statuses: ConstraintStatuses = {};
  const report = (
    status: keyof ConstraintStatuses,
    definition: Constraint,
  ): void => {
    (statuses[status] ??= []).push(definition['constraint-id']);
  };
  const enforced = definitions.filter((definition) => definition.enforced);
  for (const definition of definitions) {
    if (!definition.enforced) {
      report('unvalidated', definition);
    }
  }
  if (onlyRetainsConstraintStatus(content)) {
    for (const definition of enforced) {
      report(
        previousStatus(parent, definition['constraint-id'])
          ? 'valid'
          : 'unvalidated',
        definition,
      );
    }
    return statuses;
  }
  const schema = schemaFor(candidate);
  const sequence = lineageFields(schema.fields)[1].name;
  const validations = enforced.map((definition) => ({
    definition,
    check: checkConstraint(schema, definition, functions),
  }));
  const columns = constraintColumns(
    schema,
    validations.map(({ check }) => check),
  );
  let allChanged = true;
  const hasUnchangedRows =
    content.preservesUnchangedRows === true ||
    Boolean(content.columnUpdates?.size);
  const readOptions: ScanOptions = {
    encryption,
    ...(orc && { orc: { ...orc, missingKey: 'error' } }),
    ...(signal && { signal }),
  };
  const previouslyVisible = content.validateNewlyVisibleRows
    ? await visiblePositions(io, candidate, parent, readOptions)
    : undefined;
  const rows = scanRowsWithPosition(io, candidate, {
    ...readOptions,
    snapshotId: snapshot['snapshot-id'],
    columns,
    lineage: hasUnchangedRows,
  });
  for await (const { task, position, row } of rows) {
    const incoming =
      task.fileSequenceNumber === snapshot['sequence-number'] ||
      content.columnUpdates?.has(task.file.path) === true;
    const changed =
      (previouslyVisible && !incoming &&
        !previouslyVisible.get(task.file.path)?.has(position)) ||
      (incoming &&
        (!hasUnchangedRows || row[sequence] === snapshot['sequence-number']));
    allChanged &&= changed;
    for (const { check, definition } of validations) {
      if (check.violates(row, changed)) {
        throw new IcebergError(
          'INVALID_OPERATION',
          `Constraint ${definition.name} would be violated`,
        );
      }
    }
  }
  for (const { definition, check } of validations) {
    const inherited = previousStatus(parent, definition['constraint-id']);
    const status = constraintStatus(
      check.invalid, definition, allChanged, inherited,
    );
    report(status, definition);
  }
  return statuses;
}
