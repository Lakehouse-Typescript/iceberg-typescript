import type { Namespace, TableIdentifier } from '../types.js';
import { IcebergError } from '../../errors.js';
import { functionRelation } from './function.js';

type Backend = 'SQLite' | 'PostgreSQL';

export type CatalogObjectKey = [
  catalog: string, namespace: string, name: string,
];

export type CatalogObjectKind = 'table' | 'view' | 'function';

export function objectRelation(kind: CatalogObjectKind): string {
  return kind === 'function' ? functionRelation : 'iceberg_tables';
}

export function metastoreIdentifiers(backend: Backend) {
  function component(value: string): string {
    if (
      typeof value !== 'string' ||
      !value ||
      value === '.' ||
      value === '..' ||
      /[/\\\0]/.test(value)
    ) {
      throw new IcebergError(
        'INVALID_ARGUMENT',
        `Invalid ${backend} catalog identifier component`,
      );
    }
    return value;
  }

  function namespaceName(namespace: Namespace): string {
    return namespace
      .map((part) => {
        if (component(part).includes('.')) {
          throw new IcebergError(
            'INVALID_ARGUMENT',
            `${backend} catalog namespace components cannot contain dots`,
          );
        }
        return part;
      })
      .join('.');
  }

  function objectKey(catalog: string, id: TableIdentifier): CatalogObjectKey {
    return [catalog, namespaceName(id.namespace), component(id.name)];
  }

  return { component, namespaceName, objectKey };
}

export function metastoreNamespaceProperties(
  input: Readonly<Record<string, string>>,
  label: string,
): [string, string][] {
  const entries = Object.entries(input);
  for (const [key, value] of entries) {
    if (key === 'exists' || typeof value !== 'string') {
      throw new IcebergError('INVALID_ARGUMENT', `Invalid ${label} ${key}`);
    }
  }
  return entries;
}
