import type { Row } from '../../rows/index.js';
import { equalKey } from '../../deletes/equality-key-index.js';
import { mapEntries, mapValue } from '../../values/map.js';
import type { EncryptionOptions } from '../../encryption/index.js';
import { withReadSignal, type FileIO } from '../../io/files/file-io.js';
import { FileContent, type ContentFileDescriptor }
  from '../../manifests/index.js';
import { ManifestContent } from '../../manifests/wire.js';
import {
  array, asLong, lineageFields, object, schemaFor,
} from '../../metadata/index.js';
import type {
  IcebergType, Schema, Snapshot, TableMetadata,
} from '../../metadata/index.js';
import { snapshotHasAssignedRowIds } from '../../metadata/snapshot/lineage.js';
import type { OrcKeyOptions } from '../../orc/read/encryption.js';
import { readRows } from '../../io/read/data-file.js';
import type { ReadProjection } from '../../io/read/projection.js';
import { IcebergError } from '../../errors.js';
import { scanPlannedRowsWithPosition } from '../../scan/index.js';
import type { ScanOptions } from '../../scan/planning/options.js';
import { planSnapshotFiles } from '../../scan/planning/snapshot-plan.js';
import { decodeVariant } from '../../variant/decode.js';
import type { VariantValue } from '../../variant/index.js';
import { isVariantScalar } from '../../variant/scalar.js';
import { variantBytes } from '../../variant/value.js';
import type { SnapshotContent } from '../snapshot/prepare.js';
import type { LiveFile, RowDeltaOptions } from './types.js';

interface PreservedLineage {
  sequence: bigint;
  timestamp: bigint | null;
}

export async function validateRewrittenLineage(
  io: FileIO,
  table: TableMetadata,
  originals: readonly LiveFile[],
  outputs: readonly ContentFileDescriptor[],
  options: RowDeltaOptions,
): Promise<void> {
  const fields = lineageFields([], table['format-version']);
  const [rowId, sequence, timestamp] = fields;
  const schema = {
    type: 'struct',
    'schema-id': 0,
    fields,
  } satisfies ReturnType<typeof schemaFor>;
  const projection = options.orc?.keyProvider
    ? { orc: { keyProvider: options.orc.keyProvider } }
    : undefined;
  const preserved = new Map<bigint, PreservedLineage>();
  let unassigned = 0n;
  for (const original of originals) {
    const first = original.file.firstRowId;
    if (first == null) {
      unassigned += original.file.recordCount;
      continue;
    }
    if (!snapshotHasAssignedRowIds(table, original.snapshotId)) {
      for (
        let position = 0n;
        position < original.file.recordCount;
        position++
      ) {
        preserved.set(first + position, {
          sequence: original.sequence,
          timestamp: original.snapshotTimestamp ?? null,
        });
      }
      continue;
    }
    let pos = 0n;
    for await (const row of readRows(
      io,
      original.file,
      schema,
      projection,
      options.encryption,
    )) {
      options.signal?.throwIfAborted();
      const id = asLong(row[rowId.name] ?? first + pos, 'rewritten row ID');
      const updated = asLong(
        row[sequence.name] ?? original.sequence,
        'rewritten row sequence',
      );
      if (preserved.has(id)) {
        throw new IcebergError(
          'CORRUPT_DATA',
          `Duplicate row ID in rewrite input: ${id}`,
        );
      }
      const updatedTimestamp = timestamp
        ? row[timestamp.name] ?? original.snapshotTimestamp ?? null
        : null;
      preserved.set(id, {
        sequence: updated,
        timestamp: updatedTimestamp === null ? null
          : asLong(updatedTimestamp, 'rewritten row timestamp'),
      });
      pos++;
    }
    if (pos !== original.file.recordCount) {
      throw new IcebergError(
        'CORRUPT_DATA',
        `Unexpected input row count for ${original.file.path}`,
      );
    }
  }
  await validateReplacementLineage(
    io, outputs, schema, fields, projection, options, preserved, unassigned,
  );
}

async function validateReplacementLineage(
  io: FileIO,
  outputs: readonly ContentFileDescriptor[],
  schema: Schema,
  [rowId, sequence, timestamp]: ReturnType<typeof lineageFields>,
  projection: ReadProjection | undefined,
  options: RowDeltaOptions,
  preserved: Map<bigint, PreservedLineage>,
  unassigned: bigint,
): Promise<void> {
  for (const file of outputs) {
    let count = 0n;
    for await (const row of readRows(
      io,
      file,
      schema,
      projection,
      options.encryption,
    )) {
      options.signal?.throwIfAborted();
      const id = row[rowId.name];
      if (id == null) {
        if (row[sequence.name] != null ||
          (timestamp && row[timestamp.name] != null) || unassigned === 0n) {
          throw new IcebergError(
            'INVALID_ARGUMENT',
            'A data file rewrite must preserve assigned row lineage',
          );
        }
        unassigned--;
      } else {
        const rowId = asLong(id, 'replacement row ID');
        const stored = preserved.get(rowId);
        if (stored === undefined || row[sequence.name] !== stored.sequence ||
          (timestamp && (row[timestamp.name] ?? null) !== stored.timestamp)) {
          throw new IcebergError(
            'INVALID_ARGUMENT',
            `A data file rewrite must preserve the lineage of row ${rowId}`,
          );
        }
        preserved.delete(rowId);
      }
      count++;
    }
    if (count !== file.recordCount) {
      throw new IcebergError(
        'CORRUPT_DATA',
        `Unexpected output row count for ${file.path}`,
      );
    }
  }
}

function variantKey(value: VariantValue): unknown {
  if (value === null || typeof value !== 'object') {
    return ['primitive', value];
  }
  if (isVariantScalar(value)) {
    return ['scalar', value];
  }
  if (value instanceof Uint8Array) {
    return ['binary', value];
  }
  if (Array.isArray(value)) {
    const items: readonly VariantValue[] = value;
    return ['array', items.map(variantKey)];
  }
  return ['object', Object.fromEntries(Object.entries(value)
    .map(([name, item]: [string, VariantValue]) => [name, variantKey(item)]))];
}

function rewriteValue(type: IcebergType, value: unknown): unknown {
  if (value == null) {
    return null;
  }
  if (typeof type === 'string') {
    return type === 'variant'
      ? variantKey(decodeVariant(variantBytes(value))) : value;
  }
  switch (type.type) {
    case 'struct': {
      const fields = object(value, 'rewritten struct');
      return type.fields.map((field) =>
        rewriteValue(field.type, fields[field.name]));
    }
    case 'list':
      return array(value, 'rewritten list').map((item) =>
        rewriteValue(type.element, item));
    case 'map': {
      const entries = mapEntries(value);
      if (!entries) {
        throw new IcebergError('CORRUPT_DATA', 'Invalid rewritten map');
      }
      return mapValue(Array.from(entries, ([key, item]) =>
        [rewriteValue(type.key, key), rewriteValue(type.value, item)]));
    }
  }
}

export async function validateRewriteRows(
  io: FileIO,
  base: TableMetadata,
  candidate: TableMetadata,
  parent: Snapshot | undefined,
  snapshot: Snapshot,
  content: SnapshotContent,
  encryption: EncryptionOptions | undefined,
  signal: AbortSignal | undefined,
  orc: OrcKeyOptions | undefined,
): Promise<void> {
  const schema = schemaFor(base);
  const [id, sequence, timestamp] = lineageFields(
    schema.fields, base['format-version'],
  );
  const first = base['format-version'] >= 3
    ? asLong(snapshot['first-row-id'], 'rewrite first row ID') : undefined;
  const allFiles = content.verifyRewriteRows === 'all-files';
  const removed = new Set(content.removed.filter(
    (file) => file.content === FileContent.Data,
  ).map((file) => file.path));
  const added = new Set(content.groups.flatMap(({ content, files }) =>
    content === ManifestContent.Data ? files.map((file) => file.path) : [],
  ));
  const options: ScanOptions = {
    lineage: first !== undefined,
    encryption,
    ...(signal && { signal }),
    ...(orc && { orc: { ...orc, missingKey: 'error' } }),
  };
  const source = withReadSignal(io, signal);
  async function* rows(
    table: TableMetadata, selected: Snapshot, paths: ReadonlySet<string>,
  ) {
    if (allFiles || paths.size) {
      const plan = await planSnapshotFiles(
        source, table, selected, schema, options,
      );
      const tasks = allFiles ? plan : plan.filter(({ file }) =>
        paths.has(file.path));
      yield* scanPlannedRowsWithPosition(
        source, table, schema, options, tasks, undefined, [selected],
      );
    }
  }
  function key(row: Row, replacement: boolean): string {
    const values = schema.fields.map(({ name, type }) =>
      rewriteValue(type, row[name]),
    );
    if (first === undefined) {
      return equalKey(values);
    }
    const rowId = row[id.name];
    const unassigned = rowId == null ||
      (replacement && typeof rowId === 'bigint' && rowId >= first);
    return equalKey([
      unassigned ? null : rowId,
      unassigned ? null : row[sequence.name],
      ...(timestamp ? [unassigned ? null : row[timestamp.name]] : []),
      ...values,
    ]);
  }
  const originalRows = new Map<string, number>();
  if (parent) {
    for await (const { row } of rows(base, parent, removed)) {
      const value = key(row, false);
      originalRows.set(value, (originalRows.get(value) ?? 0) + 1);
    }
  }
  for await (const { row } of rows(candidate, snapshot, added)) {
    const value = key(row, true);
    const count = originalRows.get(value);
    if (count === undefined) {
      throw new IcebergError(
        'INVALID_ARGUMENT', 'A file rewrite must preserve every visible row',
      );
    }
    if (count === 1) {
      originalRows.delete(value);
    } else {
      originalRows.set(value, count - 1);
    }
  }
  if (originalRows.size) {
    throw new IcebergError(
      'INVALID_ARGUMENT', 'A file rewrite must preserve every visible row',
    );
  }
}
