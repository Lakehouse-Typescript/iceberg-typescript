import type { LongLike, Schema } from '../../../metadata/index.js';
import type { bindReadRestrictions } from '../restrictions.js';
import type { RestTableResponse } from '../types.js';
import {
  dataPlanningPredicate,
  scanMetadataColumns,
  type ScanMetadataColumns,
} from '../../../scan/metadata/columns.js';
import { scanLimit } from '../../../scan/planning/options.js';
import type { RestScanOptions } from './types.js';

export function selectScanOutput(
  table: RestTableResponse,
  schema: Schema,
  settings: RestScanOptions,
): { limit: LongLike | undefined; selected: ScanMetadataColumns | undefined } {
  const limit = scanLimit(settings.limit);
  const requested =
    limit === 0
      ? {
          ...(settings.columns && { columns: settings.columns }),
          ...(settings.caseSensitive !== undefined && {
            caseSensitive: settings.caseSensitive,
          }),
        }
      : settings;
  const selected = scanMetadataColumns(table.metadata, schema, requested);
  return { limit, selected };
}

export function scanPlanningOptions<Options extends RestScanOptions>(
  settings: Options,
  schema: Schema,
  selected: ScanMetadataColumns | undefined,
  restrictions: ReturnType<typeof bindReadRestrictions>,
): Options {
  const planning = { ...settings };
  const metadataFilter = selected?.hasPredicate;
  const metadataProjection = selected?.hasProjection;
  if (metadataFilter) {
    const where = dataPlanningPredicate(
      schema, settings.where, settings.caseSensitive,
    );
    if (where) {
      planning.where = where;
    } else {
      delete planning.where;
    }
    delete planning.limit;
  }
  if (metadataProjection) {
    delete planning.columns;
  }
  if (restrictions) {
    // A predicate on a masked value cannot prune files by their original
    // values.
    delete planning.where;
    delete planning.columns;
    delete planning.limit;
    delete planning.statsFields;
  }
  return planning;
}
