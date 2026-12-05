import { readFile, stat } from 'node:fs/promises';
import { isAbsolute, resolve } from 'node:path';
import { env } from 'node:process';
import { pathToFileURL } from 'node:url';
import type { TableIdentifier } from '../catalog/types.js';
import type {
  Catalog as CatalogApi,
  SupportsNamespaces,
  ViewCatalog,
} from '../catalog/api.js';
import {
  isArray,
  isRecord,
  object,
  parseIcebergJson,
  string,
} from '../metadata/index.js';
import { hasLocationScheme } from '../metadata/location.js';
import { isMissingFile, localPath } from '../io/local/path.js';
import { isWritableFileIO } from '../io/files/file-io.js';
import type { FileIO } from '../io/files/file-io.js';
import { RestCatalog } from '../catalog/rest/catalog.js';
import type { RestCatalogOptions } from '../catalog/rest/types.js';
import type { RestTable } from '../catalog/rest/table.js';
import { IcebergTable } from '../table/iceberg-table.js';
import { LocalTable } from '../table/local-table.js';
import { invalid } from './arguments.js';
import type { Arguments } from './arguments.js';

type LoadedTable = IcebergTable | RestTable;
type Catalog =
  & CatalogApi<LocalTable | RestTable>
  & SupportsNamespaces
  & ViewCatalog;

export function isRestCatalog(
  catalog: Catalog | undefined,
): catalog is RestCatalog {
  return (
    catalog !== undefined &&
    'planTableScan' in catalog &&
    typeof catalog.planTableScan === 'function'
  );
}

export function nameParts(value: string): string[] {
  const input = value.startsWith('[')
    ? parseIcebergJson(value)
    : value.split('.');
  if (!isArray(input) || !input.length) {
    invalid('Use dot-separated names or a JSON array of name parts');
  }
  return input.map((value) => {
    const part = string(value, 'catalog name part');
    return part || invalid('Catalog name parts must not be empty');
  });
}

export function identifier(value: string): TableIdentifier {
  const parts = nameParts(value);
  const name = parts.pop();
  if (!name) {
    invalid('Pass a table identifier');
  }
  return { namespace: parts, name };
}

export function location(value: string): string {
  return hasLocationScheme(value) ? value : resolve(value);
}

async function loadModule(path: string): Promise<Record<string, unknown>> {
  return object(
    await import(pathToFileURL(resolve(path)).href),
    'CLI module',
  );
}

function settingsString(
  settings: Record<string, unknown>,
  key: string,
): string | undefined {
  const value = settings[key];
  return value === undefined ? undefined : string(value, key);
}

async function profile(args: Arguments): Promise<Record<string, unknown>> {
  const path = args.text('config') ?? env.ICEBERG_CONFIG;
  if (!path) {
    if (args.text('catalog') !== undefined) {
      invalid('--catalog requires a config with named catalogs');
    }
    return {};
  }
  const config = object(
    parseIcebergJson(await readFile(path, 'utf8')),
    'CLI config',
  );
  if (config.catalogs === undefined) {
    if (args.text('catalog') !== undefined) {
      invalid('--catalog requires a config with named catalogs');
    }
    return config;
  }
  const name =
    args.text('catalog') ?? settingsString(config, 'defaultCatalog');
  const entries = object(config.catalogs, 'configured catalogs');
  if (!name || !Object.hasOwn(entries, name)) {
    invalid('Select a configured catalog with --catalog');
  }
  return object(entries[name], 'catalog profile');
}

function isFileAdapter(value: unknown): value is FileIO {
  return isRecord(value) && typeof value.read === 'function';
}

function isCatalogAdapter(value: unknown): value is Catalog {
  return (
    isRecord(value) &&
    typeof value.loadTable === 'function' &&
    typeof value.listNamespaces === 'function' &&
    typeof value.listTables === 'function' &&
    typeof value.tableExists === 'function' &&
    typeof value.createTable === 'function' &&
    typeof value.registerTable === 'function' &&
    typeof value.renameTable === 'function' &&
    typeof value.dropTable === 'function' &&
    typeof value.transaction === 'function'
  );
}

async function fileAdapter(
  path: string | undefined,
): Promise<FileIO | undefined> {
  if (!path) {
    return;
  }
  const module = await loadModule(path);
  const fileIO = module.default;
  if (!isFileAdapter(fileIO)) {
    invalid('The file I/O module must default-export an object with read()');
  }
  return fileIO;
}

export function invoke(
  target: object,
  operation: string,
  args: readonly unknown[],
): unknown {
  const method: unknown = Reflect.get(target, operation);
  if (typeof method !== 'function') {
    invalid(`${operation} is unavailable for this table or catalog`);
  }
  return Reflect.apply(method, target, args);
}

export class Connection {
  private constructor(
    readonly catalog: Catalog | undefined,
    private readonly fileIO: FileIO | undefined,
    private readonly tableLocation: string | undefined,
    readonly signal: AbortSignal,
    private readonly release?: () => void | Promise<void>,
  ) {}

  static async open(
    args: Arguments,
    signal: AbortSignal,
  ): Promise<Connection> {
    const settings = await profile(args);
    const text = (name: string, key = name) =>
      args.text(name) ?? settingsString(settings, key);
    const rest = text('rest', 'uri');
    const sqlite = text('sqlite', 'database');
    const warehouse = text('warehouse');
    const modulePath = text('catalog-module', 'catalogModule');
    if ([rest, sqlite, modulePath].filter(Boolean).length > 1) {
      invalid('Choose one of --rest, --sqlite, or --catalog-module');
    }
    const tableLocation = text('table-location', 'tableLocation');
    const fileIO = await fileAdapter(text('file-io-module', 'fileIOModule'));
    if (modulePath) {
      const module = await loadModule(modulePath);
      if (typeof module.connect !== 'function') {
        invalid('The catalog module must export connect()');
      }
      const adapter = object(
        await invoke(module, 'connect', [{ settings, signal, fileIO }]),
        'catalog adapter',
      );
      const { catalog } = adapter;
      if (!isCatalogAdapter(catalog)) {
        invalid('The catalog adapter must return a catalog with loadTable()');
      }
      const close = adapter.close;
      return new Connection(
        catalog,
        fileIO,
        tableLocation,
        signal,
        typeof close === 'function'
          ? async () => {
              await invoke(adapter, 'close', []);
            }
          : undefined,
      );
    }
    if (rest) {
      const tokenEnv =
        settingsString(settings, 'tokenEnv') ?? 'ICEBERG_REST_TOKEN';
      const token = env[tokenEnv];
      const options: RestCatalogOptions = {
        ...(token !== undefined && { token }),
        ...(warehouse !== undefined && { warehouse }),
        ...(settings.properties !== undefined && {
          properties: Object.fromEntries(
            Object.entries(
              object(settings.properties, 'REST properties'),
            ).map(([key, value]) => [key, string(value, 'REST property')]),
          ),
        }),
        ...(fileIO && { fileIO: () => fileIO }),
        allowLocalFileIO:
          args.flag('allow-local-io') || settings.allowLocalIO === true,
        ...(tableLocation !== undefined && {
          resolveTableLocation: () => location(tableLocation),
        }),
      };
      const catalog = await RestCatalog.connect(rest, {
        ...options,
        ...(signal && { signal }),
      });
      return new Connection(catalog, fileIO, tableLocation, signal, () =>
        catalog.flushMetrics(),
      );
    }
    if (sqlite) {
      if (!warehouse) {
        invalid(
          'SQLite needs a warehouse. Pass --warehouse or set it in the profile',
        );
      }
      const name = text('catalog-name', 'catalogName');
      if (fileIO && !isWritableFileIO(fileIO)) {
        invalid(
          'SQLite needs a file I/O adapter with read, write, and delete',
        );
      }
      const { SQLiteCatalog } =
        await import('../catalog/sql/sqlite/catalog/index.js');
      const catalog = await SQLiteCatalog.open(sqlite, {
        warehouse,
        ...(fileIO && { fileIO }),
        ...(name !== undefined && { name }),
      });
      return new Connection(catalog, fileIO, tableLocation, signal, () =>
        catalog.close(),
      );
    }
    return new Connection(undefined, fileIO, tableLocation, signal);
  }

  close(): Promise<void> | void {
    return this.release?.();
  }

  requireCatalog(): Catalog {
    return this.catalog ?? invalid('This command needs a catalog connection');
  }

  private metadataInput(target: string): boolean {
    return (
      /\.json(?:\.gz)?(?:[?#]|$)/i.test(target) ||
      (!isAbsolute(target) &&
        hasLocationScheme(target) &&
        !/^file:/i.test(target))
    );
  }

  async table(target: string): Promise<LoadedTable> {
    if (isRestCatalog(this.catalog)) {
      return this.catalog.loadTable(identifier(target), {
        signal: this.signal,
      });
    }
    if (this.catalog) {
      return this.catalog.loadTable(identifier(target));
    }
    if (this.metadataInput(target)) {
      const input = location(target);
      if (isAbsolute(input) || /^file:/i.test(input)) {
        const info = await stat(localPath(input)).catch((error: unknown) => {
          if (!isMissingFile(error)) {
            throw error;
          }
        });
        if (info?.isDirectory()) {
          return LocalTable.open(target);
        }
      }
      const tableLocation = this.tableLocation;
      return IcebergTable.fromMetadata(
        input,
        this.fileIO,
        tableLocation === undefined
          ? undefined
          : { tableLocation: location(tableLocation) },
      );
    }
    return LocalTable.open(target);
  }

  async openTable(target: string): Promise<IcebergTable> {
    if (isRestCatalog(this.catalog)) {
      return this.catalog.openTable(identifier(target), {
        signal: this.signal,
      });
    }
    const table = await this.table(target);
    if ('planFiles' in table && typeof table.planFiles === 'function') {
      return table;
    }
    return invalid('This operation needs access to table manifests');
  }

  async apply(
    target: string,
    operation: string,
    ...args: unknown[]
  ): Promise<unknown> {
    if (isRestCatalog(this.catalog)) {
      return invoke(this.catalog, operation, [identifier(target), ...args]);
    }
    const table = await this.table(target);
    return invoke(table, operation, args);
  }
}
