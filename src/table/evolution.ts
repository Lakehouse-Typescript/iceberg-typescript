import { recoverLegacySpecs } from '../manifests/legacy-specs.js';
import { isDeepStrictEqual } from 'node:util';
import {
  type UpgradeFormatVersion,
  mainBranch,
  nextMetadataId,
  nextMetadataTimestamp,
} from '../metadata/schema/values.js';
import { ENCRYPTION_KEY_ID } from './properties.js';
import { IcebergError } from '../errors.js';
import type { PartitionSpecUpdateOptions } from '../catalog/api.js';
import type { CatalogOperationOptions } from '../catalog/types.js';
import {
  commitRetryPolicy,
  noCommitRetry,
  retryCommitConflicts,
} from '../commit/retry.js';
import type { ValidateConstraintsOptions }
  from '../write/constraint-validation.js';
import { planConstraintEdits } from '../metadata/schema/constraints.js';
import type { ConstraintEdit } from '../metadata/schema/constraints.js';
import type { StatsOnlyFieldInput } from '../metadata/metrics/fields.js';
import type { EncryptionWriteOptions } from '../encryption/index.js';
import { defaultPartitionSpec } from '../partition/spec.js';
import { metadataState } from './iceberg-table.js';
import type { FileIO } from '../io/files/file-io.js';
import { withReadSignal } from '../io/files/file-io.js';
import { writeMetadataArtifact } from '../io/local/file-io.js';
import { localFileLocation } from '../metadata/location.js';
import { CommitConflictError } from './local/metadata.js';
import {
  validateSortOrderWrite, validateV4LayoutChange, v4ManifestLayoutProperty,
} from '../metadata/partitioning/layout.js';
import { schemaFor, sortOrderKey, specsFor } from '../metadata/index.js';
import { schemaDefinition } from '../metadata/schema/wire-schema.js';
import { cloneSchema } from '../metadata/schema/schema.js';
import type {
  PartitionFieldUpdate, SchemaInput, SortOrder, TableMetadata,
} from '../metadata/index.js';
import type { SchemaEdit } from '../schema-update/index.js';
import { widenRetainedFloatDefaults } from '../schema-update/defaults.js';
import { WriteControl } from '../write/control.js';
import {
  metastoreDirectory,
  metastoreLocation,
} from '../catalog/sql/locations/base.js';
import type { SnapshotWriteOptions, WriteOptions } from '../write/control.js';
import { rowOrdering } from '../write/sort.js';
import type { LocalTable } from './local-table.js';
import { LocalTableStorage } from './storage.js';
import { tablePath, cleanupFailedCommit } from './setup.js';

async function retainsPreviewManifests(
  io: FileIO,
  table: TableMetadata,
): Promise<boolean> {
  const { loadSnapshotManifests } =
    await import('../manifests/snapshot-manifests.js');
  for (const snapshot of table.snapshots ?? []) {
    // The Java preview layout has plaintext manifest lists.
    if (snapshot['manifest-list'] && snapshot['key-id'] === undefined) {
      const manifests = await loadSnapshotManifests(io, snapshot, table);
      if (manifests.some((manifest) => manifest.preview)) {
        return true;
      }
    }
  }
  return false;
}

export abstract class LocalTableEvolution extends LocalTableStorage {
  async updateProperties(
    updates: Record<string, string>,
    removals: readonly string[] = [],
    options: CatalogOperationOptions = {},
  ): Promise<LocalTable> {
    const control = options.signal && new WriteControl(options);
    control?.signal?.throwIfAborted();
    const self = this.localTableHandle();
    const entries = Object.entries(updates);
    const removed = [...removals];
    for (const [key, value] of entries) {
      if (key === 'format-version') {
        throw new IcebergError(
          'INVALID_ARGUMENT',
          'Use upgrade to change the table format version',
        );
      }
      if (typeof value !== 'string') {
        throw new IcebergError(
          'INVALID_ARGUMENT',
          `Invalid value for property ${key}`,
        );
      }
    }
    return self.updateMetadata(async (base) => {
      const properties = new Map(Object.entries(base.properties ?? {}));
      for (const [key, value] of entries) {
        properties.set(key, value);
      }
      for (const key of removed) {
        properties.delete(key);
      }
      const layout = properties.get(v4ManifestLayoutProperty);
      const checkPreview = base['format-version'] === 4 &&
        (layout === undefined || layout === 'draft') &&
        layout !== base.properties?.[v4ManifestLayoutProperty];
      validateV4LayoutChange(
        base, layout,
        checkPreview
          ? await retainsPreviewManifests(
            withReadSignal(self.io, control?.signal), base,
          )
          : undefined,
      );
      if (
        properties.get(ENCRYPTION_KEY_ID) !==
        base.properties?.[ENCRYPTION_KEY_ID]
      ) {
        throw new IcebergError(
          'INVALID_OPERATION',
          'The table encryption key ID is immutable',
        );
      }
      return { ...base, properties: Object.fromEntries(properties) };
    }, control);
  }

  async updateSortOrder(
    fields: SortOrder['fields'],
    settings: Pick<SnapshotWriteOptions, 'transformResolver'> = {},
  ): Promise<LocalTable> {
    const self = this.localTableHandle();
    const input = structuredClone(fields);
    const resolve = settings.transformResolver;
    return self.updateMetadata((base) => {
      const prior = base['sort-orders'] ?? [{ 'order-id': 0, fields: [] }];
      const key = sortOrderKey(input);
      const existing = prior.find(
        (order) => sortOrderKey(order.fields) === key,
      );
      const order: SortOrder = existing ?? {
        'order-id': input.length
          ? nextMetadataId(prior, 'order-id')
          : 0,
        fields: input,
      };
      rowOrdering(
        schemaFor(base),
        order,
        base['format-version'] >= 3 ? resolve : undefined,
      );
      if (existing && order['order-id'] === base['default-sort-order-id']) {
        return undefined;
      }
      validateSortOrderWrite(schemaFor(base), order, base['format-version']);
      return {
        ...base,
        'sort-orders': existing ? prior : [...prior, order],
        'default-sort-order-id': order['order-id'],
      };
    });
  }

  async updateSchema(
    input: SchemaInput | SchemaEdit,
    options: WriteOptions = {},
  ): Promise<LocalTable> {
    const control = new WriteControl(options);
    control.signal?.throwIfAborted();
    const self = this.localTableHandle();
    const base = await self.writeBase(control.signal);
    const before = schemaFor(base);
    const prior = base.schemas ?? [before];
    const proposed =
      typeof input === 'function'
        ? (await import('../schema-update/index.js'))
          .proposeSchemaEdit(base, input)
        : {
          schema: cloneSchema(input),
          allowIncompatibleChanges: false,
        };
    control.signal?.throwIfAborted();
    if (!proposed) {
      return self;
    }
    const { schema: proposal, allowIncompatibleChanges } = proposed;
    widenRetainedFloatDefaults(before, proposal);
    const { validateSchemaChange } =
      await import('../table-evolution/index.js');
    const highest = validateSchemaChange(
      base, proposal, allowIncompatibleChanges,
    );
    const definition = schemaDefinition(proposal);
    if (isDeepStrictEqual(schemaDefinition(before), definition)) {
      return self;
    }
    const existing = prior.find((schema) =>
      schema.fields.length === proposal.fields.length &&
      isDeepStrictEqual(schemaDefinition(schema), definition),
    );
    const schema = existing ?? {
      ...proposal,
      'schema-id': nextMetadataId(prior, 'schema-id'),
    };
    const { planColumnPropertyChanges } =
      await import('../metadata/schema/column-properties.js');
    const changes = planColumnPropertyChanges(
      before,
      schema,
      base.properties,
    );
    const metadata = self.nextMetadata(base);
    if (changes) {
      metadata.properties = changes.properties;
    }
    metadata.schemas = existing ? prior : [...prior, schema];
    metadata['current-schema-id'] = schema['schema-id'];
    metadata['last-column-id'] = highest;
    if (base['format-version'] === 1) {
      metadata.schema = schema;
    }
    return self.save(metadata, undefined, control);
  }

  async updateConstraints(
    edits: readonly ConstraintEdit[],
  ): Promise<LocalTable> {
    const self = this.localTableHandle();
    const base = self[metadataState];
    const timestamp = nextMetadataTimestamp(base['last-updated-ms']);
    const updated = planConstraintEdits(base, edits, timestamp);
    return updated ? self.save(self.nextMetadata(updated, timestamp)) : self;
  }

  async validateConstraints(
    options: ValidateConstraintsOptions = {},
  ): Promise<LocalTable> {
    const self = this.localTableHandle();
    const settings = {
      ...options,
      ...(options.names && { names: options.names.slice() }),
    };
    const control = new WriteControl(settings);
    const waitForRetry =
      settings.retries === undefined
        ? noCommitRetry
        : commitRetryPolicy(self[metadataState], settings);
    const start = self;
    const { prepareConstraintValidation } =
      await import('../write/constraint-validation.js');
    return retryCommitConflicts(
      start,
      waitForRetry,
      (table) =>
        control.preparing(() =>
          prepareConstraintValidation(
            control.fileIO(table.io),
            table[metadataState],
            settings,
          ),
        ),
      (table, content) =>
        content
          ? table.commitContent(content, {
              branch: settings.branch ?? mainBranch,
              encryption: settings.encryption,
              control,
            })
          : Promise.resolve(table),
      control,
    );
  }

  async addStatsFields(
    fields: readonly StatsOnlyFieldInput[],
  ): Promise<LocalTable> {
    const self = this.localTableHandle();
    const base = self[metadataState];
    const { appendStatsOnlyFields } =
      await import('../metadata/metrics/fields.js');
    const updated = appendStatsOnlyFields(base, fields);
    return updated === base ? self : self.save(self.nextMetadata(updated));
  }

  /**
   * Changes the base for future files while keeping the current catalog or
   * directory as the commit anchor.
   */
  async updateLocation(
    location: string | URL,
    options: WriteOptions & { encryption?: EncryptionWriteOptions } = {},
  ): Promise<LocalTable> {
    const self = this.localTableHandle();
    if (
      typeof location === 'string' &&
      (!location.trim() || location.includes('\0'))
    ) {
      throw new IcebergError('INVALID_ARGUMENT', 'Invalid table location');
    }
    const control = new WriteControl(options);
    control.signal?.throwIfAborted();
    const next = self.store
      ? metastoreLocation(
          metastoreDirectory(location, self.store.io !== undefined),
        )
      : localFileLocation(tablePath(location));
    const base = self[metadataState];
    if (next === base.location) {
      return self;
    }
    if (
      !base.snapshots?.some(
        (snapshot) => snapshot['root-manifest'] !== undefined,
      )
    ) {
      return self.save(
        self.nextMetadata({ ...base, location: next }),
        undefined,
        control,
      );
    }
    const io = control.fileIO(self.io);
    const root = self.metadataArtifactLocation({ ...base, location: next });
    const { relocateV4Snapshots } = await import('./relocate-snapshots.js');
    const { table, artifacts } = await control.preparing(() =>
      relocateV4Snapshots(io, base, root, options.encryption),
    );
    const persisted: string[] = [];
    try {
      return await self.save(
        self.nextMetadata({ ...table, location: next }),
        () =>
          control.preparing(async () => {
            for (const { path, bytes, dependencies } of artifacts) {
              await writeMetadataArtifact(io, path, bytes);
              persisted.push(path);
              self.stagedTransaction?.files.addDependencies(path, dependencies);
            }
          }),
        control,
      );
    } catch (error) {
      await cleanupFailedCommit(self.io, persisted, error, control);
      throw error;
    }
  }

  async updatePartitionSpec(
    fields: readonly PartitionFieldUpdate[],
    settings: PartitionSpecUpdateOptions = {},
  ): Promise<LocalTable> {
    const control = new WriteControl(settings);
    control.signal?.throwIfAborted();
    const self = this.localTableHandle();
    const base = await self.writeBase(control.signal);
    const currentSpecId = defaultPartitionSpec(base)['spec-id'];
    if (settings.expectedSpecId !== undefined &&
        settings.expectedSpecId !== currentSpecId) {
      throw new CommitConflictError('The current partition spec changed');
    }
    const { planPartitionSpecChange } =
      await import('../table-evolution/index.js');
    const { spec, added, highest } = planPartitionSpecChange(
      base,
      fields,
      settings.transformResolver,
    );
    if (spec['spec-id'] === currentSpecId) {
      const latest = await self.refresh({ signal: control.signal });
      control.signal?.throwIfAborted();
      if (
        self.stagedTransaction
          ? latest !== self
          : latest.metadataLocation !== self.metadataLocation
      ) {
        throw new CommitConflictError();
      }
      return self;
    }
    const metadata = self.nextMetadata(base);
    if (added) {
      metadata['partition-specs'] = [...specsFor(base), spec];
    }
    metadata['default-spec-id'] = spec['spec-id'];
    metadata['last-partition-id'] = highest;
    if (base['format-version'] === 1) {
      metadata['partition-spec'] = spec.fields;
    }
    return self.save(metadata, undefined, control);
  }

  async upgrade(formatVersion: UpgradeFormatVersion): Promise<LocalTable> {
    const self = this.localTableHandle();
    const base = self[metadataState];
    if (formatVersion === base['format-version']) {
      return self;
    }
    const recovered = await recoverLegacySpecs(self.io, base, {
      verifyDefault: true,
    });
    const { upgradeTableMetadata } =
      await import('../table-evolution/index.js');
    const metadata = upgradeTableMetadata(recovered, formatVersion);
    return self.save(self.nextMetadata(metadata));
  }
}
