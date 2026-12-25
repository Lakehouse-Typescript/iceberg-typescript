import { LocalImports } from './imports.js';
import type {
  SnapshotFileCleanup,
} from '../../maintenance/expiration/files.js';
import type { metadataCodec } from './metadata.js';
import type { TableMetadata } from '../../metadata/index.js';
import type { LocalTable } from '../local-table.js';
import type { TransactionFiles } from '../../commit/transaction-files.js';

export interface LocalTransaction {
  readonly table: LocalTable;
}

export interface LocalTableCommit {
  state: TableMetadata;
  contents: string;
  codec: ReturnType<typeof metadataCodec>;
  version: number;
  imports?: LocalImports;
}

export interface LocalTransactionDraft extends LocalTransaction {
  prepare(): LocalTableCommit | undefined;
  planExpiry(
    state: TableMetadata,
    peers?: readonly { state: TableMetadata; location: string }[],
  ): Promise<string[]>;
}

export class LocalTransactionState {
  readonly imports = new LocalImports();
  readonly snapshotCleanups: SnapshotFileCleanup[] = [];

  constructor(
    public current: LocalTable,
    readonly files: TransactionFiles,
  ) {}
}
