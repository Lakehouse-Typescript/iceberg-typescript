import type {
  CatalogView, ReadableCatalogTable, RegisterableCatalog,
  RegisterableViewCatalog,
  RenamableViewCatalog, TableReaderCatalog, TransactionalCatalog,
  UnregisterableCatalog, ViewCatalog,
} from './api.js';

export function isRegisterableCatalog<TTable extends ReadableCatalogTable>(
  catalog: TableReaderCatalog<TTable>,
): catalog is TableReaderCatalog<TTable> & RegisterableCatalog<TTable> {
  return 'registerTable' in catalog &&
    typeof catalog.registerTable === 'function' &&
    (!('supportsTableRegistration' in catalog) ||
      catalog.supportsTableRegistration !== false);
}

export function isUnregisterableCatalog(
  catalog: object,
): catalog is UnregisterableCatalog {
  return 'unregisterTable' in catalog &&
    typeof catalog.unregisterTable === 'function' &&
    (!('supportsTableUnregistration' in catalog) ||
      catalog.supportsTableUnregistration !== false);
}

export function isRegisterableViewCatalog<TView extends CatalogView>(
  catalog: ViewCatalog<TView>,
): catalog is ViewCatalog<TView> & RegisterableViewCatalog<TView> {
  return 'registerView' in catalog &&
    typeof catalog.registerView === 'function';
}

export function isRenamableViewCatalog(
  catalog: object,
): catalog is RenamableViewCatalog {
  return 'renameView' in catalog && typeof catalog.renameView === 'function';
}

export function isTransactionalCatalog<TTable extends ReadableCatalogTable>(
  catalog: TableReaderCatalog<TTable>,
): catalog is TableReaderCatalog<TTable> & TransactionalCatalog {
  return 'transaction' in catalog &&
    typeof catalog.transaction === 'function' &&
    (!('supportsMultiTableCommit' in catalog) ||
      catalog.supportsMultiTableCommit !== false);
}
