import type { WaitForCommitRetry } from '../commit/retry.js';
import type { WritableFileIO } from '../io/files/file-io.js';
import type { TableMetadata } from '../metadata/index.js';
import type { WriteControl } from '../write/control.js';
import type { metadataState } from './iceberg-table.js';
import type { LocalTableCommit, LocalTransactionState }
  from './local/transaction.js';
import type { MetadataIdentity } from './local/metadata.js';
import type { LocalTable } from './local-table.js';
import type { LocalTableMaintenance } from './maintenance.js';
import type { LocalTableRefs } from './refs.js';
import type { LocalTableRowChanges } from './row-changes.js';
import type { LocalTableStatistics } from './statistics.js';
import type { LocalTableWrites } from './writes.js';
import type { LocalTableCommitStore } from './setup.js';

export const localTableInternalBrand = Symbol('LocalTableInternal');

export function assertLocalTableInternal(
  value: unknown,
): asserts value is LocalTableInternal {
  if (
    typeof value !== 'object' || value === null ||
    Reflect.get(value, localTableInternalBrand) !== true
  ) {
    throw new TypeError('Expected an initialized local table handle');
  }
}

type LocalTableStorageAccess = {
  readonly io: WritableFileIO;
  readonly stagedTransaction: LocalTransactionState | undefined;
  readonly store: LocalTableCommitStore | undefined;
  readonly syncFiles: boolean;
  readonly [metadataState]: TableMetadata;
  localTableHandle(): LocalTableInternal;
  createLocalTable(
    directory: string,
    version: number,
    state: TableMetadata,
    location: string,
    transaction?: LocalTransactionState,
    store?: LocalTableCommitStore,
    identity?: MetadataIdentity,
    syncFiles?: boolean,
  ): LocalTableInternal;
  writeBase(signal?: AbortSignal): Promise<TableMetadata>;
  retryWriteCommit<T>(
    waitForRetry: WaitForCommitRetry,
    prepare: (table: LocalTableInternal, attempt: number) => Promise<T>,
    commit: (table: LocalTableInternal, prepared: T) =>
      Promise<LocalTableInternal>,
    control?: WriteControl,
    initial?: TableMetadata,
  ): Promise<LocalTableInternal>;
  metadataArtifactLocation(state: TableMetadata): string;
  writeLocation(state: TableMetadata): string;
  save(
    base: TableMetadata,
    persistSnapshot?: () => Promise<void>,
    control?: WriteControl,
  ): Promise<LocalTableInternal>;
  publish(
    commit: LocalTableCommit,
    persistSnapshot?: () => Promise<void>,
    control?: WriteControl,
  ): Promise<LocalTableInternal>;
  nextMetadata(base: TableMetadata, time?: number): TableMetadata;
  retryMetadataCommit<T>(
    prepare: (table: LocalTableInternal) => T | Promise<T>,
    commit: (table: LocalTableInternal, prepared: T) =>
      Promise<LocalTableInternal>,
    control?: WriteControl,
  ): Promise<LocalTableInternal>;
  updateMetadata(
    plan: (base: TableMetadata) =>
      TableMetadata | undefined | Promise<TableMetadata | undefined>,
    control?: WriteControl,
  ): Promise<LocalTableInternal>;
  rememberCommittedManifestList(
    snapshotId: bigint,
    manifests: import('../manifests/index.js').ManifestFile[],
    bytes: number,
  ): void;
};

type LocalTableCapabilityAccess =
  & Pick<LocalTableWrites, 'writeRows' | 'commitContent'>
  & Pick<LocalTableRowChanges, 'applyRowChange'>
  & Pick<LocalTableStatistics, 'registerLocalStatistics'>
  & Pick<LocalTableRefs, 'updateRefs' | 'commitRefs'>
  & Pick<LocalTableMaintenance, 'prepareExpiration'>;

export type LocalTableInternal =
  & LocalTable
  & LocalTableStorageAccess
  & LocalTableCapabilityAccess
  & { refresh(): Promise<LocalTableInternal> }
  & { readonly [localTableInternalBrand]: true };
