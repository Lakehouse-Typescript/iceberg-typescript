import type { ReadRowField, Row } from '../../rows/index.js';
import { mayHaveAddedOrExistingFiles } from '../../manifests/model.js';
import { ManifestContent } from '../../manifests/wire.js';
import type { RowDeleteOptions } from './index.js';
import { IcebergError } from '../../errors.js';
import { allowsPrimitivePromotion } from '../../table-evolution/index.js';
import { fieldPath } from '../../metadata/schema/fields.js';
import { withReadSignal, type FileIO } from '../../io/files/file-io.js';
import {
  EntryStatus,
  hasPartitionSources,
  loadManifest,
  partitionTypes,
  retainedSchemaForPartitionSpec,
} from '../../manifests/index.js';
import type { HistoricalPartitionLayout } from '../../manifests/index.js';
import {
  object, schemaFor, selectSnapshot, singleTransformSource, transformSourceIds,
} from '../../metadata/index.js';
import type {
  Field, FormatVersion, PartitionSpec, Schema, TableMetadata,
} from '../../metadata/index.js';
import { loadSnapshotManifests } from '../../manifests/snapshot-manifests.js';
import {
  isKnownTransform, partitionParameter, primitiveValue,
} from '../../values/index.js';
import {
  maxIntTruncateWidthWithoutOverflow, overflowedJavaIntTruncate,
} from '../../values/partition.js';

function partitionPathValue(
  row: Row,
  path: readonly Field[],
  read: ReadRowField,
): unknown {
  let value: unknown = row;
  for (const field of path) {
    const record = object(value, 'partition source row');
    value = read(record, field.name);
    if (value == null) {
      return value;
    }
  }
  return value;
}

function partitionSource(
  row: Row,
  path: readonly Field[],
  read: ReadRowField,
  aliases: ReadonlyMap<number, Field[][]> | undefined,
): unknown {
  const source = path.at(-1);
  const candidates = source && aliases?.get(source.id);
  for (const candidate of candidates ?? [path]) {
    const value = partitionPathValue(row, candidate, read);
    if (value !== undefined) {
      return value;
    }
  }
  throw new IcebergError(
    'INVALID_METADATA',
    `Missing partition source ${path.map((part) => part.name).join('.')}`,
  );
}

export function equalityPartitionSource(
  spec: PartitionSpec,
  read: ReadRowField,
  aliases: ReadonlyMap<number, Field[][]> | undefined,
) {
  const widths = new Map<number, number[]>();
  for (const field of spec.fields) {
    const transform = partitionParameter(field.transform);
    if (
      transform?.kind === 'truncate' &&
      transform.width > maxIntTruncateWidthWithoutOverflow
    ) {
      const id = singleTransformSource(field);
      const sourceWidths = widths.get(id) ?? [];
      sourceWidths.push(transform.width);
      widths.set(id, sourceWidths);
    }
  }
  return (row: Row, path: readonly Field[]): unknown => {
    const value = partitionSource(row, path, read, aliases);
    const source = path.at(-1);
    if (source?.type === 'int' && value != null) {
      const widthsForSource = widths.get(source.id);
      if (widthsForSource) {
        const int = primitiveValue('int', value);
        if (widthsForSource.some(
          (width) => overflowedJavaIntTruncate(int, width) !== undefined,
        )) {
          throw new IcebergError(
            'INVALID_ARGUMENT',
            `Ambiguous partition for equality delete on ${source.name}. ` +
              'Use deleteWhere to target rows by their values.',
          );
        }
      }
    }
    return value;
  };
}

function representsPartitionSources(
  candidate: Schema,
  previous: Schema,
  sources: ReadonlySet<number>,
  version: FormatVersion,
): boolean {
  for (const source of sources) {
    const from = fieldPath(previous.fields, source)?.at(-1)?.type;
    const to = fieldPath(candidate.fields, source)?.at(-1)?.type;
    if (
      typeof from !== 'string' ||
      typeof to !== 'string' ||
      !allowsPrimitivePromotion(from, to, version)
    ) {
      return false;
    }
  }
  return true;
}

// A historical name can now refer to a different source, including a parent.
function compatibleSourcePath(
  fields: readonly Field[],
  path: readonly Field[],
): boolean {
  let siblings = fields;
  for (const part of path) {
    const field = siblings.find(({ name }) => name === part.name);
    if (!field) {
      return true;
    }
    if (field.id !== part.id) {
      return false;
    }
    siblings = typeof field.type !== 'string' && field.type.type === 'struct'
      ? field.type.fields
      : [];
  }
  return true;
}

export async function historicalEqualityPartition(
  io: FileIO,
  table: TableMetadata,
  spec: PartitionSpec,
  ref: string,
  options: RowDeleteOptions,
): Promise<{
  layout: HistoricalPartitionLayout & { schema: Schema };
  aliases: ReadonlyMap<number, Field[][]>;
}> {
  const unknown = spec.fields.find(
    (field) => !isKnownTransform(field.transform),
  );
  const version = table['format-version'];
  const resolve = version >= 3 ? options.transformResolver : undefined;
  if (unknown && !resolve) {
    throw new IcebergError(
      'UNSUPPORTED_FEATURE',
      'Cannot write equality deletes under unknown partition transform ' +
        `${unknown.transform}`,
    );
  }
  const id = spec['spec-id'];
  const sources = new Set(
    spec.fields
      .filter((field) => field.transform !== 'void')
      .flatMap(transformSourceIds),
  );
  const schemas = new Map<number, Schema>();
  let selected = retainedSchemaForPartitionSpec(table, spec);
  if (selected) {
    schemas.set(selected['schema-id'], selected);
  }
  const snapshot = selectSnapshot(table, { ref });
  const read = withReadSignal(io, options.signal);
  for (const manifest of snapshot
    ? await loadSnapshotManifests(read, snapshot, table, options.encryption)
    : []) {
    if (
      manifest.partitionSpecId !== id ||
      manifest.content !== ManifestContent.Data ||
      !mayHaveAddedOrExistingFiles(manifest)
    ) {
      continue;
    }
    const loaded = await loadManifest(read, manifest, spec, table);
    if (!loaded.entries.some((entry) => entry.status !== EntryStatus.Deleted)) {
      continue;
    }
    const embedded = loaded.historicalLayout?.schema;
    if (
      !embedded ||
      !hasPartitionSources(embedded, spec) ||
      schemas.has(embedded['schema-id'])
    ) {
      continue;
    }
    schemas.set(embedded['schema-id'], embedded);
    if (!selected) {
      selected = embedded;
    } else if (
      !representsPartitionSources(selected, embedded, sources, version)
    ) {
      if (!representsPartitionSources(embedded, selected, sources, version)) {
        throw new IcebergError(
          'INVALID_METADATA',
          `Incompatible historical partition schemas for spec ${id}`,
        );
      }
      selected = embedded;
    }
  }
  if (!selected) {
    throw new IcebergError(
      'INVALID_METADATA',
      `No schema contains the sources for partition spec ${id}`,
    );
  }
  const current = schemaFor(table);
  const candidates = [
    current, selected, ...(table.schemas ?? []), ...schemas.values(),
  ];
  const aliases = new Map<number, Field[][]>();
  for (const source of sources) {
    const paths: Field[][] = [];
    for (const schema of candidates) {
      const path = fieldPath(schema.fields, source);
      if (
        path &&
        compatibleSourcePath(current.fields, path) &&
        !paths.some(
          (other) =>
            path.length === other.length &&
            path.every((field, i) => field.name === other[i]?.name),
        )
      ) {
        paths.push(path);
      }
    }
    aliases.set(source, paths);
  }
  return {
    layout: {
      schema: selected,
      types: partitionTypes(selected, spec, resolve),
    },
    aliases,
  };
}
