import type {
  PartitionFieldUpdate,
  Schema,
  SchemaInput,
  SortField,
  TableMetadata,
  UpgradeFormatVersion,
} from '../../../metadata/index.js';
import { cloneSchema } from '../../../metadata/schema/schema.js';
import type { SnapshotWriteOptions } from '../../../write/control.js';
import {
  proposeSchemaEdit,
  type SchemaEdit,
} from '../../../schema-update/index.js';
import type { RestDraftMetadata } from './metadata.js';
import type { RestTransactionDraft } from './draft.js';

type DraftOperation<Location extends string | undefined> = (
  draft: RestTransactionDraft<Location>
) => void | Promise<void>;

export class RestDraftSchemaOperations<Location extends string | undefined> {
  constructor(
    private readonly metadata: RestDraftMetadata,
    private readonly assertReady: () => void,
    private readonly recordOperation: (
      operation: DraftOperation<Location>
    ) => void,
    private readonly replaySchemaProposal: (
      draft: RestTransactionDraft<Location>,
      before: TableMetadata,
      proposal: Schema,
      allowIncompatibleChanges: boolean,
    ) => void,
    private readonly recordOperations: boolean,
  ) {}

  updateSchema(input: SchemaInput | SchemaEdit): void {
    this.assertReady();
    const before = this.metadata.state;
    const proposed = typeof input === 'function'
      ? proposeSchemaEdit(before, input)
      : {
        schema: cloneSchema(input),
        allowIncompatibleChanges: false,
      };
    if (!proposed) {
      return;
    }
    this.applySchemaProposal(
      proposed.schema, proposed.allowIncompatibleChanges,
    );
  }

  applySchemaProposal(
    proposal: Schema,
    allowIncompatibleChanges: boolean,
  ): void {
    this.assertReady();
    const before = this.metadata.state;
    const properties = this.metadata.updateSchema(
      proposal, allowIncompatibleChanges,
    );
    if (properties) {
      this.metadata.updateProperties(properties.updates, properties.removals);
    }
    if (this.recordOperations && this.metadata.state !== before) {
      this.recordOperation((draft) =>
        this.replaySchemaProposal(
          draft, before, proposal, allowIncompatibleChanges,
        ));
    }
  }

  updateProperties(
    updates: Record<string, string>,
    removals?: readonly string[],
  ): void {
    this.assertReady();
    this.metadata.updateProperties(updates, removals);
    if (this.recordOperations) {
      const set = { ...updates };
      const remove = removals?.slice();
      this.recordOperation((draft) => draft.updateProperties(set, remove));
    }
  }

  updatePartitionSpec(
    fields: readonly PartitionFieldUpdate[],
    settings?: Pick<SnapshotWriteOptions, 'transformResolver'>,
  ): void {
    this.assertReady();
    this.metadata.updatePartitionSpec(fields, settings);
    if (this.recordOperations) {
      const input = structuredClone(fields);
      const options = settings && { ...settings };
      this.recordOperation((draft) =>
        draft.updatePartitionSpec(input, options));
    }
  }

  updateSortOrder(
    fields: readonly SortField[],
    settings?: Pick<SnapshotWriteOptions, 'transformResolver'>,
  ): void {
    this.assertReady();
    this.metadata.updateSortOrder(fields, settings);
    if (this.recordOperations) {
      const input = structuredClone(fields);
      const options = settings && { ...settings };
      this.recordOperation((draft) => draft.updateSortOrder(input, options));
    }
  }

  upgrade(formatVersion: UpgradeFormatVersion): void {
    this.assertReady();
    this.metadata.upgrade(formatVersion);
    if (this.recordOperations) {
      this.recordOperation((draft) => draft.upgrade(formatVersion));
    }
  }
}
