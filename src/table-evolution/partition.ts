import {
  requiresJavaCompatibleTruncate,
} from '../metadata/partitioning/layout.js';
import { INT_MAX, nextMetadataId } from '../metadata/schema/values.js';
import { nextV4PartitionFieldId } from '../metadata/schema/v4-field-ids.js';
import {
  initialLastAssignedPartitionFieldId,
  legacyPartitionFieldIdStart,
} from '../partition/field-ids.js';
import { IcebergError } from '../errors.js';
import {
  partitionSpecKey, partitionTransformKey, schemaFor, specsFor,
  transformSourceIds,
} from '../metadata/index.js';
import type {
  PartitionFieldInput, PartitionSpec, TableMetadata,
} from '../metadata/index.js';
import type { PartitionFieldUpdate }
  from '../metadata/partitioning/partition-by.js';
import { resolvePartitionDefinition }
  from '../metadata/partitioning/partition-by.js';
import { defaultPartitionSpec, validateSpec } from '../partition/spec.js';
import type { TransformResolver } from '../partition/runtime-transform.js';

function usesSource(
  a: PartitionFieldInput,
  b: PartitionFieldInput,
): boolean {
  const left = transformSourceIds(a);
  const right = transformSourceIds(b);
  return (
    partitionTransformKey(a.transform) ===
      partitionTransformKey(b.transform) &&
    left.length === right.length &&
    left.every((id, i) => id === right[i])
  );
}

function inferRenamedPartitionIds(
  input: readonly PartitionFieldInput[],
  current: PartitionSpec,
  requested: (number | undefined)[],
): void {
  // Exact aliases and explicit IDs take precedence over an inferred rename.
  const reserved = new Set(requested);
  for (const [index, field] of input.entries()) {
    if (requested[index] !== undefined) {
      continue;
    }
    const candidates = current.fields.filter(
      (before) =>
        !reserved.has(before['field-id']) && usesSource(before, field),
    );
    const [candidate] = candidates;
    if (
      !candidate ||
      candidates.length !== 1 ||
      input.some(
        (other, i) =>
          i !== index &&
          requested[i] === undefined &&
          usesSource(other, field),
      )
    ) {
      continue;
    }
    requested[index] = candidate['field-id'];
    reserved.add(candidate['field-id']);
  }
}

function lastAssignedPartitionFieldId(
  table: TableMetadata,
  historical: readonly PartitionSpec['fields'][number][],
): number {
  return table['last-partition-id'] ?? historical.reduce(
    (last, field) => Math.max(last, field['field-id']),
    initialLastAssignedPartitionFieldId,
  );
}

function validateVersionOnePartitionChange(
  version: TableMetadata['format-version'],
  current: PartitionSpec,
  input: readonly PartitionFieldInput[],
): void {
  if (
    version !== 1 ||
    !current.fields.some((field, i) => {
      const requestedField = input[i];
      return (
        !requestedField ||
        field['source-id'] !== requestedField['source-id'] ||
        (requestedField.transform !== 'void' &&
          !usesSource(field, requestedField))
      );
    })
  ) {
    return;
  }
  throw new IcebergError(
    'UNSUPPORTED_FEATURE',
    'Iceberg v1 can only append partition fields or replace a ' +
      'transform with void',
  );
}

export function planPartitionSpecChange(
  table: TableMetadata,
  fields: readonly PartitionFieldUpdate[],
  resolve?: TransformResolver,
) {
  const current = defaultPartitionSpec(table);
  const specs = specsFor(table);
  const version = table['format-version'];
  const schema = schemaFor(table);
  const input = fields.map((field) => 'column' in field
    ? resolvePartitionDefinition(schema, field)
    : field);
  const historical = specs.flatMap((spec) => spec.fields);
  const last = lastAssignedPartitionFieldId(table, historical);
  validateVersionOnePartitionChange(version, current, input);

  const key = partitionSpecKey(input);
  const existing = specs.find((spec) => partitionSpecKey(spec.fields) === key);
  const preferred = [...current.fields, ...historical];
  const requestedFieldIds = input.map((field, i) => {
    const requestedFieldId = field['field-id'];
    if (requestedFieldId !== undefined) {
      if (
        !Number.isInteger(requestedFieldId) ||
        requestedFieldId < legacyPartitionFieldIdStart ||
        requestedFieldId > INT_MAX ||
        (version === 1 &&
          requestedFieldId !== legacyPartitionFieldIdStart + i)
      ) {
        throw new IcebergError(
          'INVALID_ARGUMENT',
          `Invalid partition field ${field.name} (ID ${requestedFieldId})`,
        );
      }
      if (
        requestedFieldId <= last &&
        !historical.some(
          (previous) =>
            previous['field-id'] === requestedFieldId &&
            (usesSource(previous, field) ||
              (version === 1 &&
                field.transform === 'void' &&
                previous['source-id'] === field['source-id'])),
        )
      ) {
        throw new IcebergError(
          'INVALID_ARGUMENT',
          `Partition field ID ${requestedFieldId} was already assigned`,
        );
      }
    }
    if (version === 1) {
      return legacyPartitionFieldIdStart + i;
    }
    const equivalent = existing
      ? existing.fields[i]
      : preferred.find((previous) =>
        previous.name === field.name && usesSource(previous, field),
      );
    const reusedId = equivalent?.['field-id'];
    if (
      requestedFieldId !== undefined && reusedId !== undefined &&
      requestedFieldId !== reusedId
    ) {
      throw new IcebergError(
        'INVALID_ARGUMENT',
        `Partition field ${field.name} already uses ID ${reusedId}, ` +
          `received ${requestedFieldId}`,
      );
    }
    return reusedId ?? requestedFieldId;
  });

  if (existing) {
    validateSpec(
      schema, existing, version, false, resolve,
      requiresJavaCompatibleTruncate(table),
    );
    return { spec: existing, added: false, last, highest: last };
  }
  if (version >= 2) {
    inferRenamedPartitionIds(input, current, requestedFieldIds);
  }
  let highest = Math.max(initialLastAssignedPartitionFieldId, last);
  for (const id of requestedFieldIds) {
    if (id !== undefined) {
      highest = Math.max(highest, id);
    }
  }
  function nextId(): number {
    const candidateFieldId = highest + 1;
    highest = version === 4
      ? nextV4PartitionFieldId(candidateFieldId)
      : candidateFieldId;
    return highest;
  }
  const spec: PartitionSpec = {
    'spec-id': nextMetadataId(specs, 'spec-id'),
    fields: input.map((field, i) => ({
      ...field,
      transform: partitionTransformKey(field.transform),
      'field-id': requestedFieldIds[i] ?? nextId(),
    })),
  };
  validateSpec(
    schema, spec, version, false, resolve,
    requiresJavaCompatibleTruncate(table),
  );
  return { spec, added: true, last, highest };
}
