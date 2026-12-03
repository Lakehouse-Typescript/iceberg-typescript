import type { TransactionFiles } from '../../../commit/transaction-files.js';
import type { RestTableResponse } from '../types.js';
import type { RestDraftOptions, RestDraftMetadata } from './metadata.js';
import {
  finishDraft,
  matchesDraft,
  matchesSnapshotReceipt,
  matchesSnapshots,
  referencesStagedFiles,
} from './receipt.js';

export class RestDraftLifecycle {
  constructor(
    private readonly base: RestTableResponse,
    private readonly metadata: RestDraftMetadata,
    private readonly uuid: string,
    private readonly options: RestDraftOptions,
    private readonly files: TransactionFiles | undefined,
    private readonly assertReady: () => void,
    private readonly close: () => void,
  ) {}

  finish(guardTable: boolean) {
    this.assertReady();
    this.close();
    return finishDraft(this.base, this.metadata, this.uuid, {
      guardTable,
      replacing: this.options.mode?.kind === 'replace',
      metadataLocationGuard: this.options.metadataLocationGuard === true,
      creating: this.options.mode?.kind === 'create',
    });
  }

  get hasSnapshotReceipt(): boolean {
    return this.metadata.receipts.length > 0;
  }

  referencesStagedFiles(response: RestTableResponse): boolean {
    return referencesStagedFiles(response, this.metadata, this.uuid);
  }

  matchesReceipt(response: RestTableResponse): boolean {
    if (!this.hasSnapshotReceipt) {
      return this.matches(response);
    }
    return matchesSnapshotReceipt(
      response, this.metadata, this.uuid, this.options,
    );
  }

  matches(response: RestTableResponse): boolean {
    return matchesDraft(
      response, this.base, this.metadata, this.uuid, !!this.options.mode,
    ) && matchesSnapshots(
      response, this.metadata, this.uuid,
      this.options.metadataLocationGuard === true,
    );
  }

  async cleanup(retain: boolean): Promise<void> {
    this.close();
    await this.files?.cleanup(retain ? this.metadata.state : undefined);
  }
}
