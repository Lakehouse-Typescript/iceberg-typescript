import { catalogError } from '../../../errors.js';
import type { Schema } from '../../../../metadata/types.js';
import type { TableIdentifier } from '../../../types.js';
import type { MetastoreCreateTableOptions } from '../../../sql/types.js';
import type {
  IcebergRestStorageAccess,
  RestActionState,
  RestServerContext,
} from '../../types.js';
import { tableJsonResponse } from './response.js';

export async function createStagedTable(
  context: RestServerContext,
  request: Request,
  actionState: RestActionState,
  identifier: TableIdentifier,
  created: { schema: Schema; options: MetastoreCreateTableOptions },
  credentialAccess?: IcebergRestStorageAccess,
): Promise<Response> {
  if (
    !context.catalog.reserveTableLocation ||
    !context.catalog.releaseTableLocationReservation
  ) {
    throw catalogError(
      'UNSUPPORTED_FEATURE',
      'This catalog cannot reserve staged table locations',
    );
  }
  if (
    context.options.loadStorageCredentials &&
    !context.catalog.loadStagedTableMetadata
  ) {
    throw catalogError(
      'UNSUPPORTED_FEATURE',
      'This catalog cannot refresh credentials for staged tables',
    );
  }
  if (await context.catalog.tableOrViewExists(identifier)) {
    throw catalogError(
      'CATALOG_ALREADY_EXISTS', 'A table or view already exists',
    );
  }
  if (created.options.location !== undefined) {
    throw catalogError(
      'INVALID_ARGUMENT',
      'Staged table creation uses the catalog-managed table location',
    );
  }
  const metadata = await context.catalog.prepareTableMetadata(
    identifier,
    created.schema,
    { ...created.options, stageCreate: true },
  );
  await context.catalog.reserveTableLocation(identifier, metadata);
  try {
    return await tableJsonResponse(
      context, request, actionState, identifier, metadata, undefined,
      credentialAccess,
    );
  } catch (error) {
    try {
      await context.catalog.releaseTableLocationReservation(
        identifier,
        metadata.location,
      );
    } catch {
      // The reservation lease releases the location if cleanup fails.
    }
    throw error;
  }
}
