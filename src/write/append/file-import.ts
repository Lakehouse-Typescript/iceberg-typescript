import type { LocalImports } from '../../table/local/imports.js';
import { mayHaveAddedOrExistingFiles } from '../../manifests/model.js';
import { ManifestContent } from '../../manifests/wire.js';
import { withReadSignal, type FileIO } from '../../io/files/file-io.js';
import { checkUnassignedFileLineage }
  from '../../io/checks/data-file-lineage.js';
import type {
  PartitionSpec,
  Primitive,
  Snapshot,
  TableMetadata,
} from '../../metadata/index.js';
import type {
  ContentFileDescriptor, ManifestEntry, ManifestReadDescriptor,
} from '../../manifests/index.js';
import { partitionSpecsById, schemaFor } from '../../metadata/index.js';
import {
  defaultNameMappingProperty,
  parseNameMapping,
} from '../../metadata/name-mapping.js';
import { IcebergError } from '../../errors.js';
import { requireManifestPartitionSpec } from
  '../../manifests/partition-spec.js';
import type { ContentGroup } from '../index.js';
import { assertExternalDataFilesAllowed } from '../../orc/table-encryption.js';
import { stagedWriteSummary, appendSummary } from '../index.js';
import { loadSnapshotManifests } from '../../manifests/snapshot-manifests.js';
import {
  readManifestBytes,
  manifestPartitionTypes,
  manifestEntries,
  loadManifest,
  EntryStatus,
  retainedSchemaForPartitionSpec,
} from '../../manifests/index.js';
import { decodeInternalAvro } from '../../avro/container/index.js';
import type {
  AppendFilesOptions,
  ResolvedDataFile,
  ManifestAppendLayouts,
} from './types.js';
import { specFor, descriptor } from './descriptors.js';
import { resolveFileLocation, dataFileLocation } from './locations.js';
import { mergeRetiredPartitionType } from './manifest-layout.js';
import { requiresJavaCompatibleTruncate, validatePartitionWrite }
  from '../../metadata/partitioning/layout.js';
import { verifyImportedDataFile } from './inspect.js';

export { collectDataFiles } from './descriptors.js';

async function validateImportedFiles(
  io: FileIO,
  table: TableMetadata,
  groups: Iterable<ContentGroup, unknown, unknown>,
  options: AppendFilesOptions,
  prewrittenManifests: boolean,
): Promise<void> {
  const source = withReadSignal(io, options.signal);
  const trusted = options.trustFileMetadata === true ||
    (prewrittenManifests && table['format-version'] < 4);
  for (const { spec, files } of groups) {
    for (const file of files) {
      options.signal?.throwIfAborted();
      await verifyImportedDataFile(source, table, file, spec, options, trusted);
    }
  }
}

async function validateAppendedLineage(
  io: FileIO,
  table: TableMetadata,
  files: readonly ContentFileDescriptor[],
  options: AppendFilesOptions,
): Promise<void> {
  const mapping = table.properties?.[defaultNameMappingProperty];
  const projection = {
    ...(mapping !== undefined && { nameMapping: parseNameMapping(mapping) }),
    ...(options.orc?.keyProvider && {
      orc: { keyProvider: options.orc.keyProvider },
    }),
  };
  const source = withReadSignal(io, options.signal);
  for (const file of files) {
    await checkUnassignedFileLineage(
      source, file, options.encryption, projection, options.signal,
      table['format-version'],
    );
  }
}

export async function prepareFileAppend(
  io: FileIO,
  table: TableMetadata,
  parent: Snapshot | undefined,
  files: readonly ResolvedDataFile[],
  options: AppendFilesOptions,
  { layouts, preserveLineage = false, imports }: {
    layouts?: ManifestAppendLayouts;
    preserveLineage?: boolean;
    imports?: LocalImports | undefined;
  } = {},
): Promise<{
  groups: ContentGroup[];
  additions: ContentFileDescriptor[];
  prior: ManifestReadDescriptor[];
  summary: Record<string, string>;
}> {
  if (files.length) {
    assertExternalDataFilesAllowed(table);
  }
  const bySpec = new Map<number, ContentGroup>();
  const byPath = new Map<string, ContentFileDescriptor>();
  const staging = stagedWriteSummary(options);
  for (const input of files) {
    const { specId } = input;
    let group = bySpec.get(specId);
    if (!group) {
      const spec = specFor(table, specId);
      const version = table['format-version'];
      const javaCompatible = requiresJavaCompatibleTruncate(table);
      const schema = javaCompatible
        ? retainedSchemaForPartitionSpec(table, spec) ?? schemaFor(table)
        : schemaFor(table);
      const storedTypes = javaCompatible
        ? layouts?.files.get(input) : undefined;
      validatePartitionWrite(
        schema, spec, version, storedTypes, javaCompatible,
      );
      group = {
        content: ManifestContent.Data, spec, files: [],
      };
      bySpec.set(specId, group);
    }
    const { path, key } = await resolveFileLocation(
      io,
      dataFileLocation(input.path),
    );
    const resolve =
      table['format-version'] >= 3 ? options.transformResolver : undefined;
    const file = descriptor(
      table,
      input,
      group.spec,
      path,
      layouts?.files.get(input),
      resolve,
    );
    if (byPath.has(key)) {
      throw new IcebergError(
        'INVALID_ARGUMENT',
        `Duplicate appended data file ${file.path}`,
      );
    }
    await imports?.captureFile(file);
    byPath.set(key, file);
    group.files.push(file);
  }
  const prior = parent
    ? await loadSnapshotManifests(io, parent, table, options.encryption)
    : [];
  await assertNoLiveFiles(io, table, prior, byPath, layouts?.retired);
  const additions = [...byPath.values()];
  if (io.size) {
    for (const file of additions) {
      if ((await io.size(file.path)) !== file.fileSize) {
        throw new IcebergError(
          'CORRUPT_DATA',
          `Unexpected length for data file ${file.path}`,
        );
      }
    }
  }
  const version = table['format-version'];
  if (version >= 2) {
    const importOptions = preserveLineage
      ? { ...options, allowMissingWriteDefaults: true }
      : options;
    await validateImportedFiles(
      io, table, bySpec.values(), importOptions, layouts !== undefined,
    );
  }
  if (version >= 3 && !preserveLineage) {
    await validateAppendedLineage(io, table, additions, options);
  }
  return {
    groups: [...bySpec.values()],
    additions,
    prior,
    summary: { ...appendSummary(additions), ...staging },
  };
}

async function assertNoLiveFiles(
  io: FileIO,
  table: TableMetadata,
  prior: readonly ManifestReadDescriptor[],
  byPath: ReadonlyMap<string, ContentFileDescriptor>,
  retired: Map<number, Primitive> | undefined,
): Promise<void> {
  const specs = partitionSpecsById(table);
  for (const manifest of prior) {
    if (!mayHaveAddedOrExistingFiles(manifest)) {
      continue;
    }
    const spec = requireManifestPartitionSpec(
      specs, manifest.partitionSpecId,
    );
    const entries = await readExistingEntries(
      io, manifest, spec,
      manifest.content === ManifestContent.Data ? retired : undefined,
    );
    for (const entry of entries) {
      if (entry.status === EntryStatus.Deleted) {
        continue;
      }
      const location = dataFileLocation(entry.file.path);
      if (!byPath.has(location.key)) {
        continue;
      }
      if (byPath.has((await resolveFileLocation(io, location)).key)) {
        throw new IcebergError(
          'INVALID_OPERATION',
          `Data file ${entry.file.path} is already live in the target snapshot`,
        );
      }
    }
  }
}

async function readExistingEntries(
  io: FileIO,
  manifest: ManifestReadDescriptor,
  spec: PartitionSpec,
  retired: Map<number, Primitive> | undefined,
): Promise<Iterable<ManifestEntry, unknown, unknown>> {
  const historical =
    retired?.size &&
    spec.fields.filter(
      (field) => field.transform !== 'void' && retired.has(field['field-id']),
    );
  if (
    retired &&
    historical &&
    historical.length &&
    !manifest.decoded &&
    !manifest.preview
  ) {
    const bytes = await readManifestBytes(io, manifest);
    const container = decodeInternalAvro(bytes);
    const types = manifestPartitionTypes(container.schema, spec);
    for (const field of historical) {
      const type = types.get(field.name);
      if (type !== undefined) {
        mergeRetiredPartitionType(
          retired,
          field['field-id'],
          field.transform === 'day' && type === 'int' ? 'date' : type,
          manifest.path,
        );
      }
    }
    return manifestEntries(container, manifest, spec);
  }
  return (await loadManifest(io, manifest, spec)).entries;
}
