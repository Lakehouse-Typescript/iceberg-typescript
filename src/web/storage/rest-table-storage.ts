import { IcebergError } from '../../errors.js';
import type { RestTableStorage } from '../../catalog/rest/table-storage.js';

export function createRestTableStorage(): RestTableStorage {
  return () => {
    throw new IcebergError(
      'ACCESS_DENIED',
      'Provide a FileIO adapter for REST storage in browsers and Workers',
    );
  };
}
