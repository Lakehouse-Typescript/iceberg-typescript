import { randomUUID } from 'node:crypto';
import { catalogError } from '../../errors.js';
import type { TableIdentifier } from '../../types.js';
import {
  metastoreLocation,
  metastoreObjectLocation,
} from './location.js';

export async function createTableLocation(options: {
  id: TableIdentifier;
  custom?: string | URL | undefined;
  stageCreate?: boolean;
  warehouse: string;
  customStorage: boolean;
  resolveNamespaceLocation: () => string | Promise<string>;
}): Promise<{ namespaceLocation: string; root: string }> {
  const namespaceLocation = await options.resolveNamespaceLocation();
  if (options.stageCreate && options.custom !== undefined) {
    throw catalogError(
      'INVALID_ARGUMENT',
      'Staged table creation uses the catalog-managed table location',
    );
  }
  let root: string;
  if (options.stageCreate) {
    root = metastoreLocation(
      namespaceLocation, `__stage_${randomUUID()}`,
    );
  } else if (options.custom === undefined) {
    root = metastoreLocation(namespaceLocation, options.id.name);
  } else {
    root = metastoreObjectLocation(
      options.warehouse,
      options.id,
      options.customStorage,
      options.custom,
    );
  }
  return { namespaceLocation, root };
}
