import type { CatalogRowUpdates } from './row-updates.js';
import type { TableWrites } from '../../api.js';
import { catalogError } from '../../errors.js';
import type { CatalogOperationOptions, TableIdentifier } from '../../types.js';
import type { RestTable, RestTableWrites } from '../table.js';
import type { RestTableResponse, RestTableWriteOptions } from '../types.js';
import type { CatalogMetadataEdits } from './metadata-edits.js';

type WriteArguments<Args extends unknown[]> =
  Args extends [...infer Input, (infer Options)?]
    ? [...Input, RestTableWriteOptions<Options>?]
    : never;

type CatalogWrites = {
  [Key in keyof TableWrites]: (
    identifier: TableIdentifier,
    ...args: WriteArguments<Parameters<TableWrites[Key]>>
  ) => Promise<RestTableResponse>;
} & Pick<CatalogRowUpdates, 'deleteWhereWithCount'> & Pick<
  CatalogMetadataEdits,
  'updateSchema' | 'updateProperties' | 'updatePartitionSpec'
>;

export function bindRestTableWrites(
  catalog: CatalogWrites,
  id: TableIdentifier,
  uuid: string | undefined,
  tableHandle: (response: RestTableResponse) => RestTable,
): RestTableWrites {
  const bind = <Arguments extends unknown[]>(
    operation: (...args: Arguments) => Promise<RestTableResponse>,
  ) => async (...args: Arguments): Promise<RestTable> =>
    tableHandle(await operation(...args));
  const writeOptions = <Options extends CatalogOperationOptions>(
    options: Options | undefined,
  ) => {
    if (!uuid) {
      throw catalogError(
        'INVALID_METADATA', 'REST table writes require a UUID',
      );
    }
    return { ...options, expectedUuid: uuid };
  };
  return {
    updateSchema: bind((schema, options) =>
      catalog.updateSchema(id, schema, writeOptions(options))),
    updateProperties: bind((updates, removals, options) =>
      catalog.updateProperties(id, updates, removals, writeOptions(options))),
    updatePartitionSpec: bind((fields, options) =>
      catalog.updatePartitionSpec(id, fields, writeOptions(options))),
    append: bind((rows, options) =>
      catalog.append(id, rows, writeOptions(options))),
    appendFiles: bind((files, options) =>
      catalog.appendFiles(id, files, writeOptions(options))),
    appendManifests: bind((manifests, options) =>
      catalog.appendManifests(id, manifests, writeOptions(options))),
    replacePartitions: bind((rows, options) =>
      catalog.replacePartitions(id, rows, writeOptions(options))),
    overwriteFiles: bind((where, files, options) =>
      catalog.overwriteFiles(id, where, files, writeOptions(options))),
    deleteWhere: bind((where, options) =>
      catalog.deleteWhere(id, where, writeOptions(options))),
    updateWhere: bind((where, update, options) =>
      catalog.updateWhere(id, where, update, writeOptions(options))),
    async deleteWhereWithCount(where, options) {
      const { response, rowsAffected } = await catalog.deleteWhereWithCount(
        id, where, writeOptions(options),
      );
      return { table: tableHandle(response), rowsAffected };
    },
    deletePositions: bind((input, options) =>
      catalog.deletePositions(id, input, writeOptions(options))),
    deleteEqual: bind((columns, rows, options) =>
      catalog.deleteEqual(id, columns, rows, writeOptions(options))),
    rowDelta: bind((files, options) =>
      catalog.rowDelta(id, files, writeOptions(options))),
    rewriteFiles: bind((files, options) =>
      catalog.rewriteFiles(id, files, writeOptions(options))),
    mergeInto: bind((rows, options) =>
      catalog.mergeInto(id, rows, writeOptions(options))),
    removeFiles: bind((paths, options) =>
      catalog.removeFiles(id, paths, writeOptions(options))),
    removeDanglingDeletes: bind((options) =>
      catalog.removeDanglingDeletes(id, writeOptions(options))),
  };
}
