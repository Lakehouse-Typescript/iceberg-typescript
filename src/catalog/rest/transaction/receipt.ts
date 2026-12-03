import { mainBranch } from '../../../metadata/schema/values.js';
import { isDeepStrictEqual } from 'node:util';
import { catalogError } from '../../errors.js';
import {
  partitionSpecKey,
  schemaFor,
  specsFor,
} from '../../../metadata/index.js';
import type { TableMetadata } from '../../../metadata/index.js';
import { schemaDefinition } from '../../../metadata/schema/wire-schema.js';
import {
  validateLegacyWriteSchemas,
} from '../../../metadata/schema/field-values.js';
import { orcTablePolicy } from '../../../orc/table-encryption.js';
import { hasSnapshot } from './stage-snapshot.js';
import type {
  CommitRequirement, RestTableResponse, TableUpdate,
} from '../types.js';
import { snapshotRef } from '../../../table/snapshot-refs.js';
import { defaultPartitionSpec } from '../../../write/index.js';
import type { RestDraftMetadata, RestDraftOptions } from './metadata.js';
import {
  sortOrderKey, v4ManifestLayoutProperty,
} from '../../../metadata/partitioning/layout.js';

interface DraftGuards {
  creating: boolean;
  replacing: boolean;
  guardTable: boolean;
  metadataLocationGuard: boolean;
}

function requireMetadataLocation(
  table: RestTableResponse,
  draft: RestDraftMetadata,
  { replacing, guardTable, metadataLocationGuard }: DraftGuards,
): string | undefined {
  const guardLocation =
    metadataLocationGuard &&
    (replacing ||
      ((guardTable || draft.receipts.length > 0) &&
        (draft.state['format-version'] === 4 ||
          orcTablePolicy(table.metadata) !== undefined ||
          orcTablePolicy(draft.state) !== undefined)));
  if (!guardLocation) {
    return;
  }
  const location = table.metadataLocation;
  if (!location) {
    throw catalogError(
      'INVALID_RESPONSE',
      'Missing committed metadata location',
    );
  }
  return location;
}

export function finishDraft(
  table: RestTableResponse,
  draft: RestDraftMetadata,
  uuid: string,
  options: DraftGuards,
): {
  requirements: CommitRequirement[];
  updates: TableUpdate[];
  expectedMetadataLocation?: string;
} {
  if (draft.state['format-version'] === 1 && draft.updates.length) {
    validateLegacyWriteSchemas(draft.state);
  }
  if (options.creating) {
    return {
      requirements: [{ type: 'assert-create' }],
      updates: draft.updates,
    };
  }
  const { metadata: base } = table;
  const { replacing } = options;
  const guardTable = options.guardTable ||
    (draft.state['format-version'] === 4 &&
      draft.changedProperties.has(v4ManifestLayoutProperty));
  const requirements: CommitRequirement[] = [
    { type: 'assert-table-uuid', uuid },
  ];
  if (
    guardTable ||
    draft.changedSchemas.size ||
    draft.changedSpecs.size ||
    draft.changedSortOrders.size ||
    draft.receipts.length
  ) {
    requirements.push(
      {
        type: 'assert-current-schema-id',
        'current-schema-id': schemaFor(base)['schema-id'],
      },
      {
        type: 'assert-default-spec-id',
        'default-spec-id': defaultPartitionSpec(base)['spec-id'],
      },
      {
        type: 'assert-default-sort-order-id',
        'default-sort-order-id': base['default-sort-order-id'] ?? 0,
      },
    );
  }
  if (draft.updates.some((update) => update.action === 'add-schema')) {
    requirements.push({
      type: 'assert-last-assigned-field-id',
      'last-assigned-field-id': base['last-column-id'],
    });
  }
  if (draft.lastAssignedPartitionId !== undefined) {
    requirements.push({
      type: 'assert-last-assigned-partition-id',
      'last-assigned-partition-id': draft.lastAssignedPartitionId,
    });
  }
  const refs =
    guardTable || replacing
      ? new Set([
          mainBranch,
          ...Object.keys(base.refs ?? {}),
          ...draft.readBranches,
        ])
      : draft.readBranches;
  for (const ref of refs) {
    requirements.push({
      type: 'assert-ref-snapshot-id',
      ref,
      'snapshot-id': snapshotRef(base, ref)?.['snapshot-id'] ?? null,
    });
  }
  const expectedMetadataLocation = requireMetadataLocation(
    table, draft, { ...options, guardTable },
  );
  return {
    requirements,
    updates: draft.updates,
    ...(expectedMetadataLocation !== undefined && {
      expectedMetadataLocation,
    }),
  };
}

function matchesSchemas(
  metadata: TableMetadata,
  draft: RestDraftMetadata,
): boolean {
  if (
    draft.changedSchemas.size &&
    schemaFor(metadata)['schema-id'] !== schemaFor(draft.state)['schema-id']
  ) {
    return false;
  }
  for (const [id, expected] of draft.changedSchemas) {
    const actual = (metadata.schemas ?? [schemaFor(metadata)]).find(
      (schema) => schema['schema-id'] === id,
    );
    if (
      !actual ||
      !isDeepStrictEqual(schemaDefinition(actual), schemaDefinition(expected))
    ) {
      return false;
    }
  }
  return true;
}

function matchesSpecs(
  metadata: TableMetadata,
  draft: RestDraftMetadata,
): boolean {
  if (
    draft.changedSpecs.size &&
    defaultPartitionSpec(metadata)['spec-id'] !==
      defaultPartitionSpec(draft.state)['spec-id']
  ) {
    return false;
  }
  for (const [id, expected] of draft.changedSpecs) {
    const actual = specsFor(metadata).find((spec) => spec['spec-id'] === id);
    if (
      !actual ||
      partitionSpecKey(actual.fields) !== partitionSpecKey(expected.fields) ||
      !actual.fields.every(
        (field, i) => field['field-id'] === expected.fields[i]?.['field-id'],
      )
    ) {
      return false;
    }
  }
  return true;
}

function matchesSortOrders(
  metadata: TableMetadata,
  draft: RestDraftMetadata,
): boolean {
  if (
    draft.changedSortOrders.size &&
    (metadata['default-sort-order-id'] ?? 0) !==
      (draft.state['default-sort-order-id'] ?? 0)
  ) {
    return false;
  }
  for (const [id, expected] of draft.changedSortOrders) {
    const actual = (
      metadata['sort-orders'] ?? [{ 'order-id': 0, fields: [] }]
    ).find((order) => order['order-id'] === id);
    if (
      !actual ||
      sortOrderKey(actual.fields) !== sortOrderKey(expected.fields)
    ) {
      return false;
    }
  }
  return true;
}

export function matchesDraft(
  response: RestTableResponse,
  base: RestTableResponse,
  draft: RestDraftMetadata,
  uuid: string,
  stagedTable: boolean,
): boolean {
  const { metadata } = response;
  if (metadata['table-uuid'] !== uuid) {
    return false;
  }
  const formatVersion = draft.state['format-version'];
  if (
    stagedTable &&
    (!response.metadataLocation || metadata.location !== draft.state.location)
  ) {
    return false;
  }
  if (
    (stagedTable ||
      formatVersion !== base.metadata['format-version']) &&
    metadata['format-version'] !== formatVersion
  ) {
    return false;
  }
  if (
    !matchesSchemas(metadata, draft) ||
    !matchesSpecs(metadata, draft) ||
    !matchesSortOrders(metadata, draft)
  ) {
    return false;
  }
  for (const key of draft.changedProperties) {
    if (metadata.properties?.[key] !== draft.state.properties?.[key]) {
      return false;
    }
  }
  for (const ref of draft.writtenBranches) {
    if (
      snapshotRef(metadata, ref)?.['snapshot-id'] !==
      snapshotRef(draft.state, ref)?.['snapshot-id']
    ) {
      return false;
    }
  }
  return true;
}

export function matchesSnapshotReceipt(
  response: RestTableResponse,
  draft: RestDraftMetadata,
  uuid: string,
  options: RestDraftOptions,
): boolean {
  return (
    response.metadata['table-uuid'] === uuid &&
    (!options.mode || (!!response.metadataLocation &&
      response.metadata.location === draft.state.location)) &&
    matchesSnapshots(
      response, draft, uuid, options.metadataLocationGuard === true,
    )
  );
}

export function matchesSnapshots(
  response: RestTableResponse,
  draft: RestDraftMetadata,
  uuid: string,
  metadataLocationGuard: boolean,
): boolean {
  const { metadata } = response;
  return draft.receipts.every(({ snapshot, keys }) => {
    const actual = metadata.snapshots?.find(
      (item) => item['snapshot-id'] === snapshot['snapshot-id'],
    );
    return (
      actual !== undefined &&
      actual['schema-id'] === snapshot['schema-id'] &&
      actual['parent-snapshot-id'] === snapshot['parent-snapshot-id'] &&
      (actual['sequence-number'] ?? 0n) ===
        (snapshot['sequence-number'] ?? 0n) &&
      actual['first-row-id'] === snapshot['first-row-id'] &&
      actual['added-rows'] === snapshot['added-rows'] &&
      hasSnapshot(
        response,
        uuid,
        snapshot,
        keys,
        metadataLocationGuard &&
          snapshot['root-manifest'] !== undefined,
      )
    );
  });
}

export function referencesStagedFiles(
  { metadata }: RestTableResponse,
  draft: RestDraftMetadata,
  uuid: string,
): boolean {
  return (
    metadata['table-uuid'] === uuid &&
    draft.receipts.some(({ snapshot }) =>
      metadata.snapshots?.some(
        (item) => item['snapshot-id'] === snapshot['snapshot-id'],
      ),
    )
  );
}
