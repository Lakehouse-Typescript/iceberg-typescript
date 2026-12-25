import type { LocalImports } from '../../table/local/imports.js';
import { mayHaveAddedOrExistingFiles } from '../../manifests/model.js';
import { ManifestContent } from '../../manifests/wire.js';
import { withReadSignal, type FileIO } from '../../io/files/file-io.js';
import { readLimit } from '../../io/read/limits.js';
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

function importChecks(io: FileIO, options: AppendFilesOptions) {
  const limit = readLimit(options.fileConcurrency, 8, 'fileConcurrency');
  const cancel = new AbortController();
  const signal = options.signal
    ? AbortSignal.any([options.signal, cancel.signal]) : cancel.signal;
  const source = withReadSignal(io, signal);

  async function run(
    files: readonly ContentFileDescriptor[],
    check: (file: ContentFileDescriptor) => Promise<void>,
  ): Promise<void> {
    // Workers share a cursor. Manifest positions stay in input order.
    const pending = files.values();
    async function worker(): Promise<void> {
      try {
        while (!signal.aborted) {
          const next = pending.next();
          if (next.done) {
            return;
          }
          await check(next.value);
        }
      } catch (error) {
        // Stop siblings and drain their reads before returning the first error.
        cancel.abort(error);
      }
    }
    const length = Math.min(limit, files.length);
    await Promise.all(Array.from({ length }, worker));
    signal.throwIfAborted();
  }

  return { run, source, settings: { ...options, signal } };
}

async function validateImportedFiles(
  checks: ReturnType<typeof importChecks>,
  table: TableMetadata,
  groups: Iterable<ContentGroup, unknown, unknown>,
  additions: readonly ContentFileDescriptor[],
  prewrittenManifests: boolean,
  preserveLineage: boolean,
): Promise<void> {
  const { run, source, settings } = checks;
  const size = source.size;
  if (size) {
    await run(additions, async (file) => {
      if ((await size(file.path)) !== file.fileSize) {
        throw new IcebergError(
          'CORRUPT_DATA',
          `Unexpected length for data file ${file.path}`,
        );
      }
    });
  }
  const version = table['format-version'];
  if (version >= 2) {
    const options = preserveLineage
      ? { ...settings, allowMissingWriteDefaults: true }
      : settings;
    const trusted = options.trustFileMetadata === true ||
      (prewrittenManifests && version < 4);
    for (const { spec, files } of groups) {
      await run(files, (file) =>
        verifyImportedDataFile(source, table, file, spec, options, trusted),
      );
    }
  }
  if (version >= 3 && !preserveLineage) {
    const mapping = table.properties?.[defaultNameMappingProperty];
    const projection = {
      ...(mapping !== undefined && { nameMapping: parseNameMapping(mapping) }),
      ...(settings.orc?.keyProvider && {
        orc: { keyProvider: settings.orc.keyProvider },
      }),
    };
    await run(additions, (file) => checkUnassignedFileLineage(
      source, file, settings.encryption, projection, settings.signal, version,
    ));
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
  const checks = importChecks(io, options);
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
  await validateImportedFiles(
    checks, table, bySpec.values(), additions, layouts !== undefined,
    preserveLineage,
  );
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
