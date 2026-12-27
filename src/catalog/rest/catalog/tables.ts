import { copyScanOptions } from '../../../scan/copy-options.js';
import { assertNoReadRestrictions } from './restriction-shape.js';
import type { RestBatchScanOptions, RestCountRowsOptions }
  from '../scan/types.js';
import { catalogCommitConflictError, catalogError } from '../../errors.js';
import { RestCatalogError } from '../errors.js';
import { catalogScanOutput, tableScanOutput }
  from '../../../scan/output/table.js';
import type { ColumnOutput, LazyColumnOutput }
  from '../../../scan/output/table.js';
import { isDeepStrictEqual } from 'node:util';
import { metadataLocationString } from '../../../metadata/location.js';
import type { TableIdentifier } from '../../types.js';
import type { ChangelogEntry } from '../../../scan/changes/changelog.js';
import type {
  MetadataScanOptions,
  MetadataTableRows,
  MetadataTableType,
} from '../../../metadata-tables/index.js';
import {
  assertTableUuid,
  string,
  stringifyIcebergJson,
} from '../../../metadata/index.js';
import type {
  OrphanFileCleanupOptions,
  OrphanFileCleanupResult,
} from '../../../maintenance/files/orphans.js';
import type {
  RestMetricsReport,
  RestMetricsReportOptions,
} from '../metrics.js';
import type {
  RestIncrementalAppendOptions,
  RestScanOptions,
  RestScanPlan,
  RestScanTaskGroup,
  RestScanTaskGroupPlan,
} from '../scan/index.js';
import type {
  RestStorageSignRequest,
  RestStorageSignResult,
} from '../signing.js';
import { RestTable, RestTableReader } from '../table.js';
import type { RestTableWrites } from '../table.js';
import {
  assertClientPlanning,
  planningMode,
  requireTablePlanningMode,
} from '../scan/planning-mode.js';
import type { RestTableScan } from '../scan/table-scan.js';
import { restPathSegment } from '../transport/transport.js';
import type {
  RestChangelogScanOptions,
  RestLoadCredentialsOptions,
  RestLoadOptions,
  RestRegisterTableOptions,
  RestTableLoadOptions,
  RestTableResponse,
  StorageCredential,
} from '../types.js';
import { scanNeedsCancellation } from '../../../scan/planning/options.js';
import type { ColumnBatch } from '../../../scan/output/index.js';
import type { Row, RowBatchStream, RowStream } from '../../../rows/index.js';
import type { TableScan } from '../../../scan/builder.js';
import {
  cancellableReadIterator,
  deferredRead,
} from '../../../io/files/file-io.js';
import type { IcebergTable } from '../../../table/iceberg-table.js';
import type { CatalogConnection } from './connection.js';
import { CatalogTableOperations } from './table-operations.js';

function tableLoadFailure(
  error: unknown, expectedUuid: string | undefined,
): never {
  if (expectedUuid && error instanceof RestCatalogError &&
    error.status === 404 && error.type === 'NoSuchTableException') {
    throw catalogError(
      'COMMIT_BASE_REPLACED',
      'The loaded table no longer exists at this identifier',
      { cause: error },
    );
  }
  throw error;
}

export abstract class CatalogTables extends CatalogTableOperations {
  #scans?: Promise<RestTableScan>;

  protected abstract bindTableWrites(
    id: TableIdentifier,
    uuid: string | undefined,
    tableHandle: (response: RestTableResponse) => RestTable,
  ): RestTableWrites;

  private scans(): Promise<RestTableScan> {
    return (this.#scans ??= import('../scan/table-scan.js').then(
      ({ RestTableScan }) =>
        new RestTableScan({
          tables: this.tables,
          metrics: this.metrics,
          transport: this.transport,
          properties: this.properties,
          endpoints: this.endpoints,
          tableRoute: (id) => this.tableRoute(id),
          loadScope: (settings) => this.loadScope(settings),
        }),
    ));
  }

  registerTable(
    id: TableIdentifier, metadataLocation: string | URL,
    options: RestRegisterTableOptions = {},
  ): Promise<RestTable> {
    return this.registerTableResponse(id, metadataLocation, options)
      .then((response) => this.tableHandle(id, response));
  }

  async registerTableResponse(
    id: TableIdentifier, metadataLocation: string | URL,
    options: RestRegisterTableOptions = {},
  ): Promise<RestTableResponse> {
    this.requireEndpoint('POST', '/namespaces/{namespace}/register', true,
      'table registration');
    restPathSegment(id.name);
    const location = metadataLocationString(metadataLocation);
    return this.tables.parse(
      id,
      await this.transport.request(
        'POST',
        this.namespace(id.namespace) + '/register',
        {},
        {
          name: id.name,
          'metadata-location': location,
          overwrite: options.overwrite,
        },
        {
          delegateStorage: true,
          errorOperation: 'create',
          signal: options.signal,
          commit: true,
        },
      ),
    );
  }

  async loadTable(
    identifier: TableIdentifier, options: RestTableLoadOptions = {},
  ): Promise<RestTable> {
    const id = structuredClone(identifier);
    const referencedBy = options.referencedBy
      ? structuredClone(options.referencedBy)
      : undefined;
    const snapshots = options.snapshots;
    const table = await this.loadTableMetadata(id, {
      ...options,
      ...(referencedBy && { referencedBy }),
    });
    return this.tableHandle(id, table, {
      ...(referencedBy && { referencedBy }),
      ...(snapshots && { snapshots }),
    });
  }

  protected tableHandle(
    identifier: TableIdentifier,
    table: RestTableResponse,
    { referencedBy, snapshots }: RestTableLoadOptions = {},
  ): RestTable {
    if (!table.metadataLocation) {
      throw catalogError(
        'INVALID_RESPONSE',
        'Missing committed metadata location',
      );
    }
    const id = structuredClone(identifier);
    const uuid = table.metadata['table-uuid'];
    const catalog = this;
    const writes = this.bindTableWrites(id, uuid, (response) =>
      this.tableHandle(id, response, {
        ...(referencedBy && { referencedBy }),
        ...(snapshots !== undefined && { snapshots }),
      })
    );
    return new RestTable(
      async (settings, output) => {
        if (
          settings.referencedBy &&
          !isDeepStrictEqual(settings.referencedBy, referencedBy)
        ) {
          throw catalogError(
            'INVALID_ARGUMENT',
            'A loaded table uses its original referencing views',
          );
        }
        return (await this.scans()).snapshot(
          id,
          { ...settings, ...(referencedBy && { referencedBy }) },
          output,
          table,
        );
      },
      table.metadata,
      table.metadataLocation,
      (signal) =>
        this.loadTable(id, {
          ...(uuid && { expectedUuid: uuid }),
          ...(referencedBy && { referencedBy }),
          ...(snapshots && { snapshots }),
          signal,
        }),
      writes,
      (type, options) => cancellableReadIterator(
        options.signal,
        async function* (signal) {
          signal.throwIfAborted();
          const scope = catalog.loadScope({
            ...(referencedBy && { referencedBy }), signal,
          });
          const opened = await catalog.openLoadedTable(
            catalog.table(id), table, scope,
          );
          yield* opened.scanMetadata(type, { ...options, signal });
        },
      ),
    );
  }

  async loadTableMetadata(
    id: TableIdentifier,
    options: RestTableLoadOptions = {},
  ): Promise<RestTableResponse> {
    const table = await this.tables.load(
      this.table(id),
      id,
      this.loadScope(options),
      options.snapshots,
    ).catch((error: unknown) => tableLoadFailure(error, options.expectedUuid));
    assertTableUuid(table.metadata, options.expectedUuid);
    return table;
  }

  async loadTableMetadataIfChanged(
    id: TableIdentifier,
    etag: string,
    options: RestTableLoadOptions = {},
  ): Promise<RestTableResponse | undefined> {
    if (!string(etag, 'ETag').trim()) {
      throw catalogError('INVALID_RESPONSE', 'Missing table ETag');
    }
    const scope = this.loadScope(options);
    const table = await this.tables.loadIfChanged(
      this.table(id),
      id,
      etag,
      scope,
      options.snapshots,
    ).catch((error: unknown) => tableLoadFailure(error, options.expectedUuid));
    if (table) {
      assertTableUuid(table.metadata, options.expectedUuid);
    }
    return table;
  }

  async loadTableCredentials(
    id: TableIdentifier,
    options: RestLoadCredentialsOptions = {},
  ): Promise<StorageCredential[]> {
    const { token, authConfig, planId } = options;
    return this.tables.credentials(
      this.table(id),
      { ...this.loadScope(options), token, authConfig },
      planId,
    );
  }

  /** @internal */
  async signStorageRequest(
    id: TableIdentifier,
    request: RestStorageSignRequest,
    options: RestLoadOptions = {},
  ): Promise<RestStorageSignResult> {
    const tablePath = this.table(id);
    const scope = this.loadScope(options);
    return this.tables.sign(
      tablePath,
      await this.tables.load(tablePath, id, scope),
      request,
      scope.signal,
    );
  }

  async openTable(
    id: TableIdentifier,
    options: RestLoadOptions = {},
  ): Promise<IcebergTable> {
    const tablePath = this.table(id);
    const scope = this.loadScope(options);
    const response = await this.tables.load(tablePath, id, scope);
    return this.openLoadedTable(tablePath, response, scope);
  }

  private async openLoadedTable(
    tablePath: string,
    response: RestTableResponse,
    scope: ReturnType<CatalogConnection['loadScope']>,
  ): Promise<IcebergTable> {
    assertNoReadRestrictions(response);
    assertClientPlanning(response);
    if (!response.metadataLocation) {
      throw catalogError(
        'INVALID_RESPONSE',
        'Missing committed metadata location',
      );
    }
    const io = await this.tables.fileIO(tablePath, response, scope);
    const { IcebergTable } = await import('../../../table/iceberg-table.js');
    return IcebergTable.fromMetadataJson(
      stringifyIcebergJson(response.metadata),
      response.metadataLocation,
      io,
    );
  }

  async removeOrphanFiles(
    id: TableIdentifier,
    options: OrphanFileCleanupOptions & RestLoadOptions = {},
  ): Promise<OrphanFileCleanupResult> {
    const path = this.table(id);
    const settings = { ...options };
    const scope = this.loadScope(settings);
    const table = await this.tables.load(path, id, scope);
    assertNoReadRestrictions(table);
    assertClientPlanning(table);
    if (!table.metadataLocation) {
      throw catalogError(
        'INVALID_RESPONSE',
        'Missing committed metadata location',
      );
    }
    const io = await this.tables.fileIO(path, table, scope);
    const { removeOrphanFiles } =
      await import('../../../maintenance/files/orphans.js');
    return removeOrphanFiles(
      io,
      table.metadata,
      table.metadataLocation,
      settings,
      async () => {
        const current = await this.tables.load(path, id, scope);
        if (
          current.metadataLocation !== table.metadataLocation ||
          current.metadata['table-uuid'] !== table.metadata['table-uuid'] ||
          current.readRestrictions !== undefined ||
          planningMode(current) === 'server'
        ) {
          throw catalogCommitConflictError(
            'Table metadata or authorization changed during orphan file ' +
              'cleanup',
          );
        }
      },
      undefined,
      (location) => this.tables.checkFileLocation(location),
    );
  }

  scanMetadata<K extends MetadataTableType>(
    id: TableIdentifier,
    type: K,
    options: MetadataScanOptions & RestLoadOptions = {},
  ): AsyncGenerator<MetadataTableRows[K], void, unknown> {
    const catalog = this;
    return cancellableReadIterator(options.signal, async function* (signal) {
      const scoped = { ...options, signal };
      const table = await catalog.openTable(id, scoped);
      yield* table.scanMetadata(type, scoped);
    });
  }

  async reportMetrics(
    id: TableIdentifier,
    report: RestMetricsReport,
    options: RestMetricsReportOptions = {},
  ): Promise<void> {
    return this.metrics.send(this.table(id), report, options);
  }

  async flushMetrics(): Promise<void> {
    return this.metrics.flush();
  }

  /** @internal */
  async planTableFiles(id: TableIdentifier, options: RestScanOptions) {
    const path = this.table(id);
    const scope = this.loadScope(options);
    const table = await this.tables.load(path, id, scope);
    const mode = requireTablePlanningMode(table, options.planning) ??
      options.planning;
    if (mode === 'server') {
      if (!table.metadataLocation) {
        throw catalogError(
          'INVALID_RESPONSE', 'Missing committed metadata location',
        );
      }
      const { tasks } = await (await this.scans()).planTableScan(
        id, options, table,
      );
      return { metadataLocation: table.metadataLocation, tasks };
    }
    const opened = await this.openLoadedTable(path, table, scope);
    return {
      metadataLocation: opened.metadataLocation,
      tasks: await opened.planFiles(options),
    };
  }

  async planTableScan(
    id: TableIdentifier,
    options: RestScanOptions = {},
  ): Promise<RestScanPlan> {
    return (await this.scans()).planTableScan(id, options);
  }

  async planTableTaskGroups(
    id: TableIdentifier,
    options: RestScanOptions = {},
  ): Promise<RestScanTaskGroupPlan> {
    return (await this.scans()).planTableTaskGroups(id, options);
  }

  scanPlannedTaskGroup(
    id: TableIdentifier,
    group: RestScanTaskGroup,
    options?: RestBatchScanOptions,
  ): TableScan<Row, RestBatchScanOptions> {
    const reader = new RestTableReader(async (settings, output) =>
      (await this.scans()).scanPlannedTaskGroup(id, group, settings, output),
    );
    return reader.scan(options);
  }

  async planTableAppendScan(
    id: TableIdentifier,
    options: RestIncrementalAppendOptions = {},
  ): Promise<RestScanPlan> {
    return (await this.scans()).planTableAppendScan(id, options);
  }

  private tableReader(id: TableIdentifier): RestTableReader {
    return new RestTableReader(async (settings, output) =>
      (await this.scans()).snapshot(id, settings, output),
    );
  }

  scan(
    id: TableIdentifier,
    options?: RestBatchScanOptions,
  ): TableScan<Row, RestBatchScanOptions> {
    return this.tableReader(id).scan(options);
  }

  scanRowBatches(
    id: TableIdentifier,
    options?: RestBatchScanOptions,
  ): RowBatchStream {
    return this.tableReader(id).scanRowBatches(options);
  }

  scanColumns(
    id: TableIdentifier,
    options?: RestBatchScanOptions,
  ): AsyncGenerator<ColumnBatch, void, unknown> {
    return this.tableReader(id).scanColumns(options);
  }

  /** @internal */
  [catalogScanOutput]<T>(
    id: TableIdentifier,
    options: RestBatchScanOptions,
    output: ColumnOutput<T> | LazyColumnOutput<T>,
  ): AsyncGenerator<T, void, unknown> {
    return this.tableReader(id)[tableScanOutput](options, output);
  }

  countRows(
    id: TableIdentifier,
    options?: RestCountRowsOptions,
  ): Promise<bigint> {
    return this.tableReader(id).countRows(options);
  }

  scanAppends(
    id: TableIdentifier,
    options: RestIncrementalAppendOptions = {},
  ): RowStream {
    return deferredRead(
      copyScanOptions(options),
      async (settings) => {
        const { streamScanRows } = await import('../../../scan/index.js');
        const scans = await this.scans();
        return streamScanRows(
          settings,
          (output) => scans.appends(
            id,
            settings,
            output,
          ),
        );
      },
      scanNeedsCancellation(options),
    );
  }

  scanChanges(
    id: TableIdentifier,
    options: RestChangelogScanOptions = {},
  ): AsyncGenerator<ChangelogEntry, void, unknown> {
    return deferredRead(copyScanOptions(options), async (settings) =>
      (await this.scans()).scanChanges(id, settings),
    );
  }

}
