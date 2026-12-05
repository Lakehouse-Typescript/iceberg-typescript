import type { CatalogTable, TableWrites } from '../../api.js';
import type { TableIdentifier } from '../../types.js';
import type { RestTable } from '../table.js';
import type { RestTableResponse } from '../types.js';

type WriteKey = keyof TableWrites<CatalogTable>;
type CatalogWrites = {
  [Key in WriteKey]: (
    identifier: TableIdentifier,
    ...args: Parameters<TableWrites<CatalogTable>[Key]>
  ) => Promise<RestTableResponse>;
};

export function bindRestTableWrites(
  catalog: CatalogWrites,
  id: TableIdentifier,
  tableHandle: (response: RestTableResponse) => RestTable,
): TableWrites<RestTable> {
  const bind = <Arguments extends unknown[]>(
    operation: (...args: Arguments) => Promise<RestTableResponse>,
  ) => async (...args: Arguments): Promise<RestTable> =>
    tableHandle(await operation(...args));
  return {
    append: bind(catalog.append.bind(catalog, id)),
    appendFiles: bind(catalog.appendFiles.bind(catalog, id)),
    appendManifests: bind(catalog.appendManifests.bind(catalog, id)),
    replacePartitions: bind(catalog.replacePartitions.bind(catalog, id)),
    overwriteFiles: bind(catalog.overwriteFiles.bind(catalog, id)),
    deleteWhere: bind(catalog.deleteWhere.bind(catalog, id)),
    updateWhere: bind(catalog.updateWhere.bind(catalog, id)),
    deletePositions: bind(catalog.deletePositions.bind(catalog, id)),
    deleteEqual: bind(catalog.deleteEqual.bind(catalog, id)),
    rowDelta: bind(catalog.rowDelta.bind(catalog, id)),
    rewriteFiles: bind(catalog.rewriteFiles.bind(catalog, id)),
    mergeInto: bind(catalog.mergeInto.bind(catalog, id)),
    removeFiles: bind(catalog.removeFiles.bind(catalog, id)),
    removeDanglingDeletes: bind(
      catalog.removeDanglingDeletes.bind(catalog, id),
    ),
  };
}
