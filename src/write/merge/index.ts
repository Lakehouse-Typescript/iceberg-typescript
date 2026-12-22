import type { Row } from '../../rows/index.js';
import { mainBranch } from '../../metadata/schema/values.js';
import { ManifestContent } from '../../manifests/wire.js';
import { WRITE_FORMAT } from '../../table/properties.js';
import { preparePositionDeletes } from '../delete/index.js';
import {
  equalKey,
  scalarReader,
  type ScalarKey,
} from '../../deletes/equality-key-index.js';
import { IcebergError } from '../../errors.js';
import {
  nestedValue,
  type ColumnReference,
} from '../../metadata/schema/fields.js';
import type { WritableFileIO } from '../../io/files/file-io.js';
import type { ContentFileDescriptor } from '../../manifests/index.js';
import {
  lineageFields,
  schemaFor,
  type Schema,
  type TableMetadata,
} from '../../metadata/index.js';
import {
  candidateFilter,
  mergeKeys,
  mergeSource,
  type MergeKey,
  type MergeSourceIndex,
} from './source.js';
import { planMergeRows, type MergePositions } from './stream.js';
import type { OrcKeyOptions } from '../../orc/read/encryption.js';
import { orcTablePolicy } from '../../orc/table-encryption.js';
import type { Predicate } from '../../predicate/index.js';
import { copyOnWrite } from '../rows/rewrite.js';
import type { ScanOptions } from '../../scan/planning/options.js';
import { snapshotRef } from '../../table/snapshot-refs.js';
import {
  appendSummary,
  assertWritableMetadata,
  cleanupFiles,
  fileChangeSummary,
  writeDataFiles,
} from '../index.js';
import type {
  AppendOptions,
  ContentGroup,
  PreparedChange,
  Rows,
} from '../index.js';

export type { Row } from '../../rows/index.js';
export type { MergeSourceIndex, SourceRow } from './source.js';
export type MergeAction =
  { action: 'update'; values: Readonly<Row> } | { action: 'delete' };
export type MergeResult = MergeAction | undefined;

export interface MergeOptions extends Omit<
  AppendOptions,
  'stageOnly' | 'wapId'
> {
  /** Defaults to identifiers or the v4 primary key unless `onMatch` is set. */
  keys?: readonly ColumnReference[];
  /** Whether null keys compare equal. Defaults to true. */
  nullKeysMatch?: boolean | readonly boolean[];
  /** Treat signed zeros as equal for merge keys. Defaults to false. */
  equalSignedZeros?: boolean;
  /** Returns false when a source row's key cannot match any target key. */
  sourceMatchable?: (source: Readonly<Row>) => boolean;
  /** Optional storage for large merge sources, closed after preparation. */
  createSourceIndex?: () => Promise<MergeSourceIndex>;
  /** Optional SQL join condition applied after the key candidate lookup. */
  onMatch?: (target: Readonly<Row>, source: Readonly<Row>) => boolean;
  /** Safe target-side conjuncts from `onMatch` that can prune files. */
  targetFilter?: Predicate;
  whenMatched?:
    | ((
        target: Readonly<Row>,
        source: Readonly<Row>,
      ) => MergeResult | Promise<MergeResult>)
    | null;
  whenNotMatched?:
    | ((
        source: Readonly<Row>,
      ) => Readonly<Row> | undefined | Promise<Readonly<Row> | undefined>)
    | null;
  whenNotMatchedBySource?:
    ((target: Readonly<Row>) => MergeResult | Promise<MergeResult>) | undefined;
  orc?: OrcKeyOptions;
}

interface MergeKeyReaders {
  keyForSource: (values: unknown[]) => ScalarKey;
  keyForTarget: (row: Row) => ScalarKey;
}

function mergeLineage(table: TableMetadata, schema: Schema) {
  const lineage = table['format-version'] >= 3;
  const [, sequence, timestamp] = lineageFields(
    schema.fields,
    table['format-version'],
  );
  return {
    lineage,
    sequence: lineage ? sequence.name : undefined,
    timestamp: timestamp?.name,
  };
}

function mergeKeyReaders(
  keys: readonly MergeKey[],
  equalSignedZeros: boolean,
): MergeKeyReaders {
  const normalize = (value: unknown, index: number): unknown => {
    const type = keys[index]?.type;
    return equalSignedZeros &&
      (type === 'float' || type === 'double') &&
      Object.is(value, -0)
      ? 0
      : value;
  };
  const single = keys.length === 1 ? keys[0] : undefined;
  if (single) {
    const sourceValue = (values: unknown[]): unknown =>
      equalSignedZeros ? normalize(values[0], 0) : values[0];
    const targetValue = (row: Row): unknown => {
      const value = nestedValue(row, single.path);
      return equalSignedZeros ? normalize(value, 0) : value;
    };
    return {
      keyForSource: scalarReader(single.type, sourceValue),
      keyForTarget: scalarReader(single.type, targetValue),
    };
  }
  const keyForValues = (values: unknown[]) =>
    equalSignedZeros ? equalKey(values.map(normalize)) : equalKey(values);
  return {
    keyForSource: keyForValues,
    keyForTarget: (row) =>
      keyForValues(keys.map((key) => nestedValue(row, key.path))),
  };
}

export async function prepareMerge(
  io: WritableFileIO,
  table: TableMetadata,
  tableLocation: string,
  rows: Rows,
  options: MergeOptions,
): Promise<PreparedChange | undefined> {
  assertWritableMetadata(table, options.encryption);
  const ref = options.branch ?? mainBranch;
  if (ref !== mainBranch && snapshotRef(table, ref)?.type !== 'branch') {
    throw new IcebergError('INVALID_ARGUMENT', `Unknown branch ${ref}`);
  }
  const rewrite = copyOnWrite(table, 'merge');
  const schema = schemaFor(table);
  const keys = mergeKeys(
    table,
    schema,
    options.keys ?? (options.onMatch ? [] : undefined),
  );
  if (!keys.length && !options.onMatch) {
    throw new IcebergError(
      'INVALID_ARGUMENT',
      'Merge requires keys or an ON match condition',
    );
  }
  const nullKeysMatch =
    typeof options.nullKeysMatch === 'boolean' ||
    options.nullKeysMatch === undefined
      ? (options.nullKeysMatch ?? true)
      : options.nullKeysMatch;
  if (Array.isArray(nullKeysMatch) && nullKeysMatch.length !== keys.length) {
    throw new IcebergError(
      'INVALID_ARGUMENT',
      'nullKeysMatch must have one entry for each merge key',
    );
  }
  const { keyForSource, keyForTarget } = mergeKeyReaders(
    keys,
    options.equalSignedZeros === true,
  );
  const source = await mergeSource(
    rows,
    keys,
    keyForSource,
    nullKeysMatch,
    options.signal,
    options.sourceMatchable,
    options.createSourceIndex,
  );
  try {
    if (!source.size && !options.whenNotMatchedBySource) {
      return;
    }

    const fields = new Set(schema.fields.map((field) => field.name));
    const { lineage, sequence, timestamp } = mergeLineage(table, schema);
    const read: ScanOptions = {
      ref,
      lineage,
      encryption: options.encryption,
      ...(options.orc && { orc: { ...options.orc, missingKey: 'error' } }),
      ...(options.signal && { signal: options.signal }),
    };
    const where = await mergeTargetFilter(keys, source, options);
    const { output, removed, positions, defaultUpdate, keyOnly } =
      await planMergeRows({
        io,
        table,
        schema,
        options,
        keys,
        keyForTarget,
        source,
        fields,
        rewrite,
        sequence,
        timestamp,
        read,
        where,
      });
    const format = mergeOutputFormat(table, options);
    const staged = await writeDataFiles(
      io,
      table,
      tableLocation,
      output,
      format ? { ...options, format } : options,
      {
        preserveLineage: lineage,
        reuseScannedRows: (defaultUpdate || keyOnly) && !options.whenNotMatched,
      },
    );
    return await finishMerge(
      {
        io,
        table,
        tableLocation,
        options,
        ref,
        lineage,
        rewrite,
        where,
        removed,
        positions,
      },
      staged,
    );
  } finally {
    await source.close();
  }
}

async function mergeTargetFilter(
  keys: Parameters<typeof candidateFilter>[0],
  source: MergeSourceIndex,
  options: MergeOptions,
): Promise<Predicate | undefined> {
  if (options.whenNotMatchedBySource) {
    return undefined;
  }
  const candidate = keys.length
    ? await candidateFilter(
        keys,
        source,
        options.signal,
        options.equalSignedZeros,
      )
    : undefined;
  if (candidate && options.targetFilter) {
    return { op: 'and', predicates: [candidate, options.targetFilter] };
  }
  return candidate ?? options.targetFilter;
}

function mergeOutputFormat(
  table: TableMetadata,
  options: MergeOptions,
): MergeOptions['format'] {
  if (options.format != null) {
    return options.format;
  }
  if (options.orcEncryption || orcTablePolicy(table)) {
    return undefined;
  }
  return table.properties?.[WRITE_FORMAT]?.toLowerCase() === 'orc'
    ? 'orc'
    : 'parquet';
}

interface MergeFinish {
  io: WritableFileIO;
  table: TableMetadata;
  tableLocation: string;
  options: MergeOptions;
  ref: string;
  lineage: boolean;
  rewrite: boolean;
  where: Predicate | undefined;
  removed: ContentFileDescriptor[];
  positions: MergePositions;
}

async function finishMerge(
  {
    io,
    table,
    tableLocation,
    options,
    ref,
    lineage,
    rewrite,
    where,
    removed,
    positions,
  }: MergeFinish,
  { files, spec }: Awaited<ReturnType<typeof writeDataFiles>>,
): Promise<PreparedChange | undefined> {
  if (!files.length && !removed.length && !positions.size) {
    return;
  }
  const groups: ContentGroup[] = files.length
    ? [{ content: ManifestContent.Data, spec, files }]
    : [];
  const created = files.map((file) => file.path);
  if (!positions.size) {
    const summary = removed.length
      ? fileChangeSummary(files, removed, files.length ? 'overwrite' : 'delete')
      : appendSummary(files);
    return {
      groups,
      removed,
      created,
      summary,
      conflictScope: { filter: where ?? true },
      ...(lineage && rewrite && { preservesUnchangedRows: true }),
    };
  }
  try {
    const deletes = await preparePositionDeletes(
      io,
      table,
      tableLocation,
      positions,
      {
        branch: ref,
        signal: options.signal,
        transformResolver: options.transformResolver,
        ...(options.encryption && { encryption: options.encryption }),
        ...(options.orc && { orc: options.orc }),
        ...(!lineage && { format: 'parquet' }),
      },
    );
    const operation = files.length ? 'overwrite' : 'delete';
    const added = [...files, ...deletes.groups.flatMap((group) => group.files)];
    const addedSize = added.reduce(
      (size, file) => size + (file.contentSize ?? file.fileSize),
      0n,
    );
    return {
      groups: [...groups, ...deletes.groups],
      removed: deletes.removed,
      created: [...created, ...deletes.created],
      conflictScope: { ...deletes.conflictScope, filter: where ?? true },
      summary: {
        ...fileChangeSummary(files, deletes.removed, operation),
        ...deletes.summary,
        operation,
        'added-files-size': String(addedSize),
      },
    };
  } catch (error) {
    await cleanupFiles(io, created);
    throw error;
  }
}
