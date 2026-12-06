import { catalogError } from '../../errors.js';
import type { TableMetadata } from '../../../metadata/index.js';
import {
  createStorageLocationPathCache,
} from '../locations/location.js';
import type { StorageLocationPathCache } from '../locations/location.js';
import type { TransactionPointerUpdate } from './transaction.js';

export async function validateTransactionTablePaths(
  updates: readonly TransactionPointerUpdate[],
  validate: (
    metadata: TableMetadata,
    key: TransactionPointerUpdate['key'],
    options: {
      allowEncryptedSnapshots: true;
      pathCache: StorageLocationPathCache;
      previousMetadata?: TableMetadata;
    },
  ) => Promise<unknown>,
): Promise<void> {
  const pathCache = createStorageLocationPathCache();
  for (const update of updates) {
    const metadata = update.change?.after ?? update.metadata;
    if (!metadata) {
      throw catalogError(
        'INTERNAL_ERROR', 'Missing table metadata for transaction commit',
      );
    }
    await validate(metadata, update.key, {
      allowEncryptedSnapshots: true,
      pathCache,
      ...(update.change && { previousMetadata: update.change.before }),
    });
  }
}
