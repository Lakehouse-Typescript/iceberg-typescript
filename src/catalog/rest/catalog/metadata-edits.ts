import type { TableLayoutUpdate } from '../commit-types.js';
import type { UpgradeFormatVersion } from '../../../metadata/schema/values.js';
import { catalogError } from '../../errors.js';
import type { PartitionSpecUpdateOptions } from '../../api.js';
import type { TableIdentifier } from '../../types.js';
import {
  commitRetryPolicy,
  metadataCommitRetryPolicy,
} from '../../../commit/retry.js';
import { commitStatusPolicy } from '../../../commit/status.js';
import { partitionSpecKey, schemaFor } from '../../../metadata/index.js';
import type { PartitionFieldUpdate, SchemaInput, SortField }
  from '../../../metadata/index.js';
import { legacyAbsoluteMetadataPath } from '../../../metadata/location.js';
import {
  validateLegacyWriteSchemas,
} from '../../../metadata/schema/field-values.js';
import {
  tableStatisticsEntries,
} from '../../../metadata/metrics/statistics.js';
import type { SchemaEdit } from '../../../schema-update/index.js';
import { confirmRestCommit } from '../errors.js';
import type {
  CommitRequirement,
  RestLocationUpdateOptions,
  RestLoadOptions,
  RestTableLoadOptions,
  RestTableResponse,
} from '../types.js';
import type { SnapshotWriteOptions } from '../../../write/control.js';
import { WriteControl } from '../../../write/control.js';
import { defaultPartitionSpec } from '../../../partition/spec.js';
import { CatalogTransactions } from './transactions.js';

type RestTableEditOptions =
  RestLoadOptions & Pick<RestTableLoadOptions, 'expectedUuid'>;

export abstract class CatalogMetadataEdits extends CatalogTransactions {
  async updateSchema(
    id: TableIdentifier,
    schema: SchemaInput | SchemaEdit,
    options: RestTableEditOptions = {},
  ): Promise<RestTableResponse> {
    const input =
      typeof schema === 'function' ? schema : structuredClone(schema);
    return (await this.transactions()).metadata(
      id,
      (tx) => tx.updateSchema(input),
      undefined,
      new WriteControl(options),
      options,
    );
  }

  async updateProperties(
    id: TableIdentifier,
    updates: Record<string, string>,
    removals: readonly string[] = [],
    options: RestTableEditOptions = {},
  ): Promise<RestTableResponse> {
    const input = { ...updates };
    const removed = [...removals];
    const control = new WriteControl(options);
    return (await this.transactions()).metadata(
      id,
      (tx) => tx.updateProperties(input, removed),
      (metadata) => commitRetryPolicy(metadata, { signal: control.signal }),
      control,
      { ...options, needsSpecs: false },
    );
  }

  async updateLocation(
    id: TableIdentifier,
    location: string,
    options: RestLocationUpdateOptions = {},
  ): Promise<RestTableResponse> {
    const next = legacyAbsoluteMetadataPath(location);
    if (
      !/^[a-z][a-z\d+.-]*:\//i.test(next) ||
      next.includes('\0') ||
      // Reject raw control characters in remote locations.
      // oxlint-disable-next-line eslint/no-control-regex
      (/[\x01-\x20?#]/.test(next) && !/^file:\/(?!\/)/i.test(next))
    ) {
      throw catalogError(
        'INVALID_ARGUMENT',
        'A REST table location must be an absolute URI',
      );
    }
    const identifier = { namespace: [...id.namespace], name: id.name };
    const { signal } = options;
    const base = await this.loadTableMetadata(identifier, { signal });
    const { metadata } = base;
    if (metadata.location === next) {
      return base;
    }
    if (metadata['format-version'] === 1) {
      validateLegacyWriteSchemas(metadata);
    }
    const populatedV4 =
      metadata['format-version'] === 4 &&
      Boolean(
        metadata.snapshots?.length ||
        tableStatisticsEntries(metadata).length ||
        metadata['partition-statistics']?.length ||
        metadata['metadata-log']?.length,
      );
    if (populatedV4) {
      if (options.relativePaths !== 'rebase') {
        throw catalogError(
          'UNSUPPORTED_FEATURE',
          'REST location updates cannot preserve existing relative v4 paths',
        );
      }
      if (!this.metadataLocationGuard || !base.metadataLocation) {
        throw catalogError(
          'UNSUPPORTED_FEATURE',
          'A populated v4 location rebase requires an atomic metadata ' +
            'location guard',
        );
      }
    }
    const uuid = metadata['table-uuid'];
    if (!uuid) {
      throw catalogError(
        'INVALID_METADATA',
        'REST location updates require a table UUID',
      );
    }
    return confirmRestCommit(
      () =>
        this.commitTable(
          {
            identifier,
            requirements: [{ type: 'assert-table-uuid', uuid }],
            updates: [{ action: 'set-location', location: next }],
            ...(populatedV4 &&
              base.metadataLocation && {
                expectedMetadataLocation: base.metadataLocation,
              }),
          },
          { authConfig: base.config, signal },
        ),
      {
        policy: commitStatusPolicy(metadata),
        signal,
        refresh: (signal) => this.loadTableMetadata(identifier, { signal }),
        matches: (result) =>
          result.metadata['table-uuid'] === uuid &&
          result.metadata.location === next,
        message: 'REST catalog response omitted the expected table location',
      },
    );
  }

  async updateSortOrder(
    id: TableIdentifier,
    fields: readonly SortField[],
    settings: Pick<SnapshotWriteOptions, 'transformResolver' | 'signal'> = {},
  ): Promise<RestTableResponse> {
    const input = structuredClone(fields);
    const { transformResolver } = settings;
    const control = new WriteControl(settings);
    return (await this.transactions()).metadata(
      id,
      (tx) => tx.updateSortOrder(input, { transformResolver }),
      (metadata) => metadataCommitRetryPolicy(metadata, control.signal),
      control,
    );
  }

  async upgrade(
    id: TableIdentifier,
    formatVersion: UpgradeFormatVersion,
    options: RestLoadOptions = {},
  ): Promise<RestTableResponse> {
    return (await this.transactions()).metadata(
      id, (tx) => tx.upgrade(formatVersion), undefined,
      new WriteControl(options),
    );
  }

  async updatePartitionSpec(
    id: TableIdentifier,
    fields: readonly PartitionFieldUpdate[],
    settings: PartitionSpecUpdateOptions & RestTableEditOptions = {},
  ): Promise<RestTableResponse> {
    const { namespace, name } = id;
    const identifier = { namespace: [...namespace], name };
    const input = structuredClone(fields);
    const base = await this.loadTableForWrite(identifier, {
      signal: settings.signal,
      ...(settings.expectedUuid !== undefined && {
        expectedUuid: settings.expectedUuid,
      }),
    });
    const { metadata } = base;
    const before = defaultPartitionSpec(metadata)['spec-id'];
    if (settings.expectedSpecId !== undefined &&
        settings.expectedSpecId !== before) {
      throw catalogError(
        'COMMIT_CONFLICT', 'The current partition spec changed',
      );
    }
    const { planPartitionSpecChange } =
      await import('../../../table-evolution/index.js');
    const { spec, added, last } = planPartitionSpecChange(
      metadata,
      input,
      settings.transformResolver,
    );
    settings.signal?.throwIfAborted();
    if (spec['spec-id'] === before) {
      return base;
    }
    if (metadata['format-version'] === 1) {
      validateLegacyWriteSchemas(metadata);
    }

    const uuid = metadata['table-uuid'];
    if (!uuid) {
      throw catalogError(
        'INVALID_METADATA',
        'REST partition spec changes require a table UUID',
      );
    }
    const requirements: CommitRequirement[] = [
      { type: 'assert-table-uuid', uuid },
      {
        type: 'assert-current-schema-id',
        'current-schema-id': schemaFor(metadata)['schema-id'],
      },
      { type: 'assert-default-spec-id', 'default-spec-id': before },
    ];
    const updates: TableLayoutUpdate[] = [];
    if (added) {
      requirements.push({
        type: 'assert-last-assigned-partition-id',
        'last-assigned-partition-id': last,
      });
      updates.push({ action: 'add-spec', spec });
    }
    updates.push({
      action: 'set-default-spec',
      'spec-id': added ? -1 : spec['spec-id'],
    });

    const key = partitionSpecKey(spec.fields);
    const matches = (result: RestTableResponse): boolean => {
      if (result.metadata['table-uuid'] !== uuid) {
        return false;
      }
      const actual = defaultPartitionSpec(result.metadata);
      return (
        (added || actual['spec-id'] === spec['spec-id']) &&
        partitionSpecKey(actual.fields) === key &&
        actual.fields.every(
          (field, i) => field['field-id'] === spec.fields[i]?.['field-id'],
        )
      );
    };
    return confirmRestCommit(
      () =>
        this.commitTable(
          { identifier, requirements, updates },
          { authConfig: base.config, signal: settings.signal },
        ),
      {
        policy: commitStatusPolicy(metadata),
        signal: settings.signal,
        refresh: (signal) => this.loadTableMetadata(identifier, { signal }),
        matches,
        message: 'REST catalog response omitted the expected partition spec',
      },
    );
  }
}
