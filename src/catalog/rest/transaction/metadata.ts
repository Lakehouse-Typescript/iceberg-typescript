import { needsCatalogSpecRepair }
  from '../../../manifests/legacy-specs.js';
import {
  type UpgradeFormatVersion,
  mainBranch,
  nextMetadataId,
} from '../../../metadata/schema/values.js';
import { ENCRYPTION_KEY_ID } from '../../../table/properties.js';
import { isDeepStrictEqual } from 'node:util';
import {
  planColumnPropertyChanges,
} from '../../../metadata/schema/column-properties.js';
import type { ConstraintFunctionResolver }
  from '../../../write/constraint-validation.js';
import { catalogCommitConflictError, catalogError } from '../../errors.js';
import {
  planPartitionSpecChange, upgradeTableMetadata, validateSchemaChange,
} from '../../../table-evolution/index.js';
import { schemaFor, sortOrderKey, specsFor }
  from '../../../metadata/index.js';
import type {
  PartitionFieldUpdate, PartitionSpec, Schema, SchemaInput, SortField,
  SortOrder, TableMetadata,
} from '../../../metadata/index.js';
import {
  validateSortOrderWrite, validateV4LayoutChange, v4ManifestLayoutProperty,
} from '../../../metadata/partitioning/layout.js';
import { schemaDefinition } from '../../../metadata/schema/wire-schema.js';
import { cloneSchema } from '../../../metadata/schema/schema.js';
import { widenRetainedFloatDefaults } from '../../../schema-update/defaults.js';
import type { TableUpdate } from '../types.js';
import { snapshotUpdates, type stageSnapshot } from './stage-snapshot.js';
import { proposeSchemaEdit, type SchemaEdit }
  from '../../../schema-update/index.js';
import { snapshotRef } from '../../../table/snapshot-refs.js';
import type { SnapshotWriteOptions } from '../../../write/control.js';
import type { SnapshotRefChanges } from '../../../table/snapshot-refs.js';
import { rowOrdering } from '../../../write/sort.js';
import { defaultPartitionSpec } from '../../../write/index.js';
import {
  initialLastAssignedPartitionFieldId,
} from '../../../partition/field-ids.js';
import { recordDraftSnapshot } from './record-snapshot.js';

export interface RestDraftOptions {
  mode?: { kind: 'create' } | { kind: 'replace'; state: TableMetadata };
  metadataLocationGuard?: boolean;
  constraintFunctions?: ConstraintFunctionResolver | undefined;
}

export function verifyReplaySchema(
  before: TableMetadata,
  current: TableMetadata,
): void {
  if (!isDeepStrictEqual(
    schemaDefinition(schemaFor(before)), schemaDefinition(schemaFor(current)),
  )) {
    throw catalogCommitConflictError('The transaction schema changed');
  }
}

export async function replayTableOperations<Draft>(
  before: TableMetadata,
  current: TableMetadata,
  operations: readonly ((target: Draft) => void | Promise<void>)[],
  draft: Draft,
): Promise<void> {
  if (before['table-uuid'] !== current['table-uuid'] ||
    before.location !== current.location) {
    throw catalogError(
      'COMMIT_BASE_REPLACED', 'The table changed during the REST transaction',
    );
  }
  for (const operation of operations) {
    await operation(draft);
  }
}

export class RestDraftMetadata {
  readonly updates: TableUpdate[] = [];
  readonly receipts: Awaited<ReturnType<typeof stageSnapshot>>[] = [];
  readonly readBranches = new Set<string>();
  readonly writtenBranches = new Set<string>();
  readonly changedProperties = new Set<string>();
  readonly changedSchemas = new Map<number, Schema>();
  readonly changedSpecs = new Map<number, PartitionSpec>();
  readonly changedSortOrders = new Map<number, SortOrder>();
  lastAssignedPartitionId?: number;
  state: TableMetadata;
  private readonly requiresSpecRepair: boolean;

  constructor(
    base: TableMetadata,
    private readonly uuid: string,
    mode: RestDraftOptions['mode'],
  ) {
    this.state = structuredClone(base);
    this.requiresSpecRepair = needsCatalogSpecRepair(base);
    if (mode?.kind === 'create') {
      this.initializeTable();
    } else if (mode?.kind === 'replace') {
      this.initializeReplacement(mode.state);
    }
  }

  private initializeTable(): void {
    const state = this.state;
    const schema = schemaFor(state);
    const spec = defaultPartitionSpec(state);
    const sortId = state['default-sort-order-id'] ?? 0;
    const order = state['sort-orders']?.find(
      (item) => item['order-id'] === sortId,
    ) ?? { 'order-id': 0, fields: [] };
    if (order['order-id'] !== sortId) {
      throw catalogError(
        'INVALID_METADATA',
        'The staged table is missing its default sort order',
      );
    }
    this.updates.push(
      { action: 'assign-uuid', uuid: this.uuid },
      {
        action: 'upgrade-format-version',
        'format-version': state['format-version'],
      },
      { action: 'add-schema', schema },
      { action: 'set-current-schema', 'schema-id': -1 },
      { action: 'add-spec', spec },
      { action: 'set-default-spec', 'spec-id': -1 },
      { action: 'add-sort-order', 'sort-order': order },
      { action: 'set-default-sort-order', 'sort-order-id': -1 },
      { action: 'set-location', location: state.location },
    );
    const properties = state.properties ?? {};
    if (Object.keys(properties).length) {
      this.updates.push({ action: 'set-properties', updates: properties });
    }
    for (const property of Object.keys(properties)) {
      this.changedProperties.add(property);
    }
    this.changedSchemas.set(schema['schema-id'], schema);
    this.changedSpecs.set(spec['spec-id'], spec);
    this.changedSortOrders.set(sortId, order);
  }

  private initializeReplacement(state: TableMetadata): void {
    this.assertUpgradeSpecs(state['format-version']);
    const base = this.state;
    const schema = schemaFor(state);
    const spec = defaultPartitionSpec(state);
    const specs = specsFor(base);
    const sortId = state['default-sort-order-id'] ?? 0;
    const order = state['sort-orders']?.find(
      (item) => item['order-id'] === sortId,
    );
    if (!order) {
      throw catalogError(
        'INVALID_METADATA',
        'The replacement table is missing its default sort order',
      );
    }
    if (state['format-version'] !== base['format-version']) {
      this.updates.push({
        action: 'upgrade-format-version',
        'format-version': state['format-version'],
      });
    }
    if (snapshotRef(base, mainBranch)) {
      this.updates.push({
        action: 'remove-snapshot-ref', 'ref-name': mainBranch,
      });
    }
    this.writtenBranches.add(mainBranch);

    const schemaId = schema['schema-id'];
    const addSchema = !(base.schemas ?? [schemaFor(base)]).some(
      (item) => item['schema-id'] === schemaId,
    );
    if (addSchema) {
      this.updates.push({ action: 'add-schema', schema });
    }
    this.updates.push({
      action: 'set-current-schema',
      'schema-id': addSchema ? -1 : schemaId,
    });
    this.changedSchemas.set(schemaId, schema);

    const specId = spec['spec-id'];
    const addSpec = !specs.some((item) => item['spec-id'] === specId);
    if (addSpec) {
      this.lastAssignedPartitionId =
        base['last-partition-id'] ??
        specs.reduce(
          (last, item) => item.fields.reduce(
            (max, field) => Math.max(max, field['field-id']), last,
          ),
          initialLastAssignedPartitionFieldId,
        );
      this.updates.push({ action: 'add-spec', spec });
    }
    this.updates.push({
      action: 'set-default-spec',
      'spec-id': addSpec ? -1 : specId,
    });
    this.changedSpecs.set(specId, spec);

    const addOrder = !(
      base['sort-orders'] ?? [{ 'order-id': 0, fields: [] }]
    ).some((item) => item['order-id'] === sortId);
    if (addOrder) {
      this.updates.push({ action: 'add-sort-order', 'sort-order': order });
    }
    this.updates.push({
      action: 'set-default-sort-order',
      'sort-order-id': addOrder ? -1 : sortId,
    });
    this.changedSortOrders.set(sortId, order);
    if (state.location !== base.location) {
      this.updates.push({ action: 'set-location', location: state.location });
    }
    const properties = state.properties ?? {};
    const updates = Object.fromEntries(
      Object.entries(properties).filter(
        ([key, value]) => base.properties?.[key] !== value,
      ),
    );
    this.updateProperties(
      updates,
      Object.keys(base.properties ?? {}).filter(
        (key) => !Object.hasOwn(properties, key),
      ),
    );
    this.state = state;
  }

  updateSchema(
    input: SchemaInput | SchemaEdit,
    allowIncompatibleChanges = false,
  ) {
    const before = schemaFor(this.state);
    const prior = this.state.schemas ?? [before];
    const proposed =
      typeof input === 'function'
        ? proposeSchemaEdit(this.state, input)
        : {
          schema: cloneSchema(input),
          allowIncompatibleChanges: false,
        };
    if (!proposed) {
      return;
    }
    const candidate = proposed.schema;
    widenRetainedFloatDefaults(before, candidate);
    const highest = validateSchemaChange(
      this.state,
      candidate,
      allowIncompatibleChanges || proposed.allowIncompatibleChanges,
    );
    const definition = schemaDefinition(candidate);
    const existing = prior.find((schema) =>
      schema.fields.length === candidate.fields.length &&
      isDeepStrictEqual(schemaDefinition(schema), definition),
    );
    if (existing?.['schema-id'] === before['schema-id']) {
      return;
    }

    const schema = existing ?? {
      ...candidate,
      'schema-id': nextMetadataId(prior, 'schema-id'),
    };
    const properties = planColumnPropertyChanges(
      before,
      schema,
      this.state.properties,
    );
    const id = schema['schema-id'];
    if (!existing) {
      this.updates.push({ action: 'add-schema', schema });
    }
    this.updates.push({
      action: 'set-current-schema',
      'schema-id': existing ? id : -1,
    });
    this.changedSchemas.set(id, schema);
    this.state = {
      ...this.state,
      schemas: existing ? prior : [...prior, schema],
      'current-schema-id': id,
      'last-column-id': highest,
      ...(this.state['format-version'] === 1 && { schema }),
    };
    return properties;
  }

  updateProperties(
    updates: Record<string, string>,
    removals: readonly string[] = [],
  ): void {
    const properties = new Map(Object.entries(this.state.properties ?? {}));
    const changed = new Map<string, string>();
    const removed = new Set<string>();
    for (const [key, value] of Object.entries(updates)) {
      if (key === 'format-version') {
        throw catalogError(
          'INVALID_ARGUMENT',
          'Use a format upgrade to change the table format version',
        );
      }
      if (typeof value !== 'string') {
        throw catalogError(
          'INVALID_ARGUMENT',
          `Invalid value for property ${key}`,
        );
      }
      if (properties.get(key) !== value) {
        changed.set(key, value);
      }
      properties.set(key, value);
    }
    for (const key of removals) {
      changed.delete(key);
      if (Object.hasOwn(this.state.properties ?? {}, key)) {
        removed.add(key);
      }
      properties.delete(key);
    }
    validateV4LayoutChange(
      this.state, properties.get(v4ManifestLayoutProperty),
    );
    if (
      properties.get(ENCRYPTION_KEY_ID) !==
      this.state.properties?.[ENCRYPTION_KEY_ID]
    ) {
      throw catalogError(
        'INVALID_OPERATION',
        'The table encryption key ID is immutable',
      );
    }
    if (changed.size) {
      this.updates.push({
        action: 'set-properties',
        updates: Object.fromEntries(changed),
      });
    }
    if (removed.size) {
      this.updates.push({
        action: 'remove-properties',
        removals: [...removed],
      });
    }
    for (const property of [...changed.keys(), ...removed]) {
      this.changedProperties.add(property);
    }
    this.state = { ...this.state, properties: Object.fromEntries(properties) };
  }

  updatePartitionSpec(
    fields: readonly PartitionFieldUpdate[],
    settings: Pick<SnapshotWriteOptions, 'transformResolver'> = {},
  ): void {
    const base = this.state;
    const { spec, added, last, highest } = planPartitionSpecChange(
      base,
      structuredClone(fields),
      settings.transformResolver,
    );
    const id = spec['spec-id'];
    if (id === defaultPartitionSpec(base)['spec-id']) {
      return;
    }
    if (added) {
      this.lastAssignedPartitionId ??= last;
      this.updates.push({ action: 'add-spec', spec });
    }
    this.updates.push({
      action: 'set-default-spec',
      'spec-id': added ? -1 : id,
    });
    this.changedSpecs.set(id, spec);
    this.state = {
      ...base,
      'default-spec-id': id,
      'last-partition-id': highest,
      ...(added && { 'partition-specs': [...specsFor(base), spec] }),
      ...(base['format-version'] === 1 && { 'partition-spec': spec.fields }),
    };
  }

  updateSortOrder(
    fields: readonly SortField[],
    settings: Pick<SnapshotWriteOptions, 'transformResolver'> = {},
  ): void {
    const base = this.state;
    const prior = base['sort-orders'] ?? [{ 'order-id': 0, fields: [] }];
    const key = sortOrderKey(fields);
    const existing = prior.find((order) => sortOrderKey(order.fields) === key);
    const order = existing ?? {
      'order-id': fields.length
        ? nextMetadataId(prior, 'order-id')
        : 0,
      fields: structuredClone([...fields]),
    };
    rowOrdering(
      schemaFor(base),
      order,
      base['format-version'] >= 3 ? settings.transformResolver : undefined,
    );
    const id = order['order-id'];
    if (existing && id === (base['default-sort-order-id'] ?? 0)) {
      return;
    }
    validateSortOrderWrite(schemaFor(base), order, base['format-version']);
    if (!existing) {
      this.updates.push({ action: 'add-sort-order', 'sort-order': order });
    }
    this.updates.push({
      action: 'set-default-sort-order',
      'sort-order-id': existing ? id : -1,
    });
    this.changedSortOrders.set(id, order);
    this.state = {
      ...base,
      'default-sort-order-id': id,
      'sort-orders': existing ? prior : [...prior, order],
    };
  }

  private assertUpgradeSpecs(formatVersion: number): void {
    if (
      formatVersion > this.state['format-version'] && this.requiresSpecRepair
    ) {
      throw catalogError(
        'UNSUPPORTED_FEATURE',
        'REST upgrade requires the catalog to publish the legacy spec map',
      );
    }
  }

  upgrade(formatVersion: UpgradeFormatVersion): void {
    this.assertUpgradeSpecs(formatVersion);
    const metadata = upgradeTableMetadata(this.state, formatVersion);
    if (metadata === this.state) {
      return;
    }
    this.updates.push({
      action: 'upgrade-format-version',
      'format-version': formatVersion,
    });
    this.state = metadata;
  }

  applyRefChanges(change: SnapshotRefChanges): void {
    for (const [name] of change.expectedHeads) {
      this.readBranches.add(name);
    }
    for (const [name, ref] of change.updates) {
      if (ref) {
        this.updates.push({
          ...ref,
          action: 'set-snapshot-ref',
          'ref-name': name,
        });
        if (this.state['format-version'] > 1) {
          this.state.refs = { ...this.state.refs, [name]: ref };
        }
        if (name === mainBranch) {
          this.state['current-snapshot-id'] = ref['snapshot-id'];
        }
      } else {
        this.updates.push({ action: 'remove-snapshot-ref', 'ref-name': name });
        if (this.state.refs) {
          const refs = { ...this.state.refs };
          delete refs[name];
          this.state.refs = refs;
        }
        if (name === mainBranch) {
          this.state['current-snapshot-id'] =
            this.state['format-version'] >= 3 ? null : -1n;
        }
      }
      this.writtenBranches.add(name);
    }
  }

  recordSnapshot(
    base: TableMetadata,
    branch: string,
    receipt: Awaited<ReturnType<typeof stageSnapshot>>,
    stageOnly?: boolean,
  ): void {
    const state = recordDraftSnapshot(base, branch, receipt, stageOnly);
    if (!stageOnly) {
      this.writtenBranches.add(branch);
    }
    this.readBranches.add(branch);
    this.updates.push(...snapshotUpdates(base, branch, receipt, stageOnly));
    this.receipts.push(receipt);
    this.state = state;
  }
}
