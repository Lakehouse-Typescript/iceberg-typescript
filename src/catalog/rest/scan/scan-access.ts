import type { TableIdentifier } from '../../types.js';
import type { RestMetricsReporter } from '../metrics.js';
import type { RestTableAccess, TableRoute } from '../table-access.js';
import type { RequestScope, RestTransport } from '../transport/transport.js';
import type { RestLoadOptions } from '../types.js';

export const missingAppendBoundary =
  'The REST incremental range has no start boundary for this server';

export interface RestScanAccess {
  tables: RestTableAccess;
  metrics: RestMetricsReporter;
  transport: RestTransport;
  properties: Readonly<Record<string, string>>;
  endpoints: readonly string[];
  tableRoute(id: TableIdentifier): TableRoute;
  loadScope(options: RestLoadOptions): RequestScope;
}
