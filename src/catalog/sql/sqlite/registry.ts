import { fileURLToPath } from 'node:url';
import type { DatabaseSync } from 'node:sqlite';
import { catalogError } from '../../errors.js';
import { isRecord } from '../../../metadata/values.js';
import {
  assertWarehouseRootIsAvailable,
  createProjectRecord,
  createWarehouseRecord,
  normalizeCatalogId,
  normalizeCatalogName,
  normalizeNameKey,
  normalizeWarehouseLocation,
} from '../registry.js';
import type {
  CreateIcebergCatalogProject,
  CreateIcebergCatalogWarehouse,
  IcebergCatalogProject,
  IcebergCatalogRegistry,
  IcebergCatalogWarehouse,
  IcebergCatalogWarehouseStatus,
} from '../registry.js';
import { migrateWarehouseRootKeys } from './warehouse-root-key-migration.js';

const projectsTable = 'iceberg_catalog_projects';
const warehousesTable = 'iceberg_catalog_warehouses';
const defaultBusyTimeoutMs = 0;

export interface SQLiteCatalogRegistryOptions {
  busyTimeoutMs?: number;
}

export class SQLiteCatalogRegistry implements IcebergCatalogRegistry {
  private constructor(private readonly db: DatabaseSync) {}

  static async open(
    database: string | URL,
    options: SQLiteCatalogRegistryOptions = {},
  ): Promise<SQLiteCatalogRegistry> {
    const busyTimeoutMs = options.busyTimeoutMs ?? defaultBusyTimeoutMs;
    if (
      !Number.isSafeInteger(busyTimeoutMs) ||
      busyTimeoutMs < 0 ||
      busyTimeoutMs > 0x7fffffff
    ) {
      throw catalogError(
        'INVALID_ARGUMENT', 'Invalid SQLite registry busy timeout',
      );
    }
    const { DatabaseSync } = await import('node:sqlite');
    const filename = database instanceof URL
      ? fileURLToPath(database)
      : database;
    const db = new DatabaseSync(filename);
    try {
      db.exec('PRAGMA busy_timeout = ' + busyTimeoutMs);
      db.exec('PRAGMA foreign_keys = ON');
      db.exec('BEGIN IMMEDIATE');
      try {
        initializeSchema(db);
        db.exec('COMMIT');
      } catch (error) {
        try {
          db.exec('ROLLBACK');
        } catch {
          // SQLite can roll back failed statements itself.
        }
        throw error;
      }
      return new SQLiteCatalogRegistry(db);
    } catch (error) {
      db.close();
      throw error;
    }
  }

  async createProject(
    input: CreateIcebergCatalogProject,
  ): Promise<IcebergCatalogProject> {
    const project = createProjectRecord(input);
    try {
      this.withTransaction(() => {
        this.db.prepare(
          `INSERT INTO ${projectsTable} ` +
            '(project_id, name, name_key, created_at_ms) ' +
            'VALUES (?, ?, ?, ?)',
        ).run(
          project.id,
          project.name,
          normalizeNameKey(project.name),
          project.createdAt,
        );
      });
    } catch (error) {
      if (isSQLiteUniqueConflict(error)) {
        throw catalogError(
          'CATALOG_ALREADY_EXISTS', 'Project ID or name already exists',
          { cause: error },
        );
      }
      throw error;
    }
    return project;
  }

  async listProjects(): Promise<IcebergCatalogProject[]> {
    const rows: unknown[] = this.db.prepare(
      `SELECT project_id, name, created_at_ms FROM ${projectsTable} ` +
        'ORDER BY name_key, project_id',
    ).all();
    return rows.map(readProjectRow);
  }

  async renameProject(
    id: string,
    name: string,
  ): Promise<IcebergCatalogProject> {
    const projectId = normalizeCatalogId(id, 'project ID');
    const projectName = normalizeCatalogName(name, 'project name');
    try {
      const row: unknown = this.db.prepare(
        `UPDATE ${projectsTable} SET name = ?, name_key = ? ` +
          'WHERE project_id = ? RETURNING project_id, name, created_at_ms',
      ).get(
        projectName,
        normalizeNameKey(projectName),
        projectId,
      );
      if (row === undefined) {
        throw catalogError('CATALOG_NOT_FOUND', 'Project not found');
      }
      return readProjectRow(row);
    } catch (error) {
      if (isSQLiteUniqueConflict(error)) {
        throw catalogError(
          'CATALOG_ALREADY_EXISTS', 'Project name already exists',
          { cause: error },
        );
      }
      throw error;
    }
  }

  async getProject(id: string): Promise<IcebergCatalogProject | undefined> {
    const projectId = normalizeCatalogId(id, 'project ID');
    const row: unknown = this.db.prepare(
      `SELECT project_id, name, created_at_ms FROM ${projectsTable} ` +
        'WHERE project_id = ?',
    ).get(projectId);
    return row === undefined ? undefined : readProjectRow(row);
  }

  async getProjectByName(
    name: string,
  ): Promise<IcebergCatalogProject | undefined> {
    const projectName = normalizeCatalogName(name, 'project name');
    const row: unknown = this.db.prepare(
      `SELECT project_id, name, created_at_ms FROM ${projectsTable} ` +
        'WHERE name_key = ?',
    ).get(normalizeNameKey(projectName));
    return row === undefined ? undefined : readProjectRow(row);
  }

  async createWarehouse(
    input: CreateIcebergCatalogWarehouse,
  ): Promise<IcebergCatalogWarehouse> {
    const warehouse = createWarehouseRecord(input);
    try {
      this.withTransaction(() => {
        const project: unknown = this.db.prepare(
          `SELECT 1 AS found FROM ${projectsTable} WHERE project_id = ?`,
        ).get(warehouse.projectId);
        if (project === undefined) {
          throw catalogError('CATALOG_NOT_FOUND', 'Project not found');
        }
        const roots: unknown[] = this.db.prepare(
          `SELECT storage_root_key FROM ${warehousesTable}`,
        ).all();
        assertWarehouseRootIsAvailable(
          warehouse.storageRootKey,
          roots.map(readWarehouseRootKey),
        );
        this.db.prepare(
          `INSERT INTO ${warehousesTable} (` +
            'warehouse_id, project_id, name, name_key, catalog_name, ' +
            'storage_location, storage_root_key, credential_ref, ' +
            'created_at_ms' +
            ') VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)',
        ).run(
          warehouse.id,
          warehouse.projectId,
          warehouse.name,
          normalizeNameKey(warehouse.name),
          warehouse.catalogName,
          warehouse.storageLocation,
          warehouse.storageRootKey,
          warehouse.credentialRef ?? null,
          warehouse.createdAt,
        );
      });
    } catch (error) {
      if (isSQLiteUniqueConflict(error)) {
        throw catalogError(
          'CATALOG_ALREADY_EXISTS',
          'Warehouse ID or name already exists',
          { cause: error },
        );
      }
      throw error;
    }
    return {
      id: warehouse.id,
      projectId: warehouse.projectId,
      name: warehouse.name,
      status: warehouse.status,
      storageLocation: warehouse.storageLocation,
      ...(warehouse.credentialRef !== undefined && {
        credentialRef: warehouse.credentialRef,
      }),
      catalogName: warehouse.catalogName,
      createdAt: warehouse.createdAt,
    };
  }

  async listWarehouses(projectId: string): Promise<IcebergCatalogWarehouse[]> {
    const normalizedProjectId = normalizeCatalogId(projectId, 'project ID');
    if (!this.db.prepare(
      `SELECT 1 AS found FROM ${projectsTable} WHERE project_id = ?`,
    ).get(normalizedProjectId)) {
      throw catalogError('CATALOG_NOT_FOUND', 'Project not found');
    }
    const rows: unknown[] = this.db.prepare(
      'SELECT warehouse_id, project_id, name, catalog_name, ' +
        'storage_location, credential_ref, created_at_ms, status ' +
        `FROM ${warehousesTable} WHERE project_id = ? ` +
        'ORDER BY name_key, warehouse_id',
    ).all(normalizedProjectId);
    return rows.map(readWarehouseRow);
  }

  async getWarehouse(id: string): Promise<IcebergCatalogWarehouse | undefined> {
    const warehouseId = normalizeCatalogId(id, 'warehouse ID');
    const row: unknown = this.db.prepare(
      'SELECT warehouse_id, project_id, name, catalog_name, ' +
        'storage_location, credential_ref, created_at_ms, status ' +
        `FROM ${warehousesTable} WHERE warehouse_id = ?`,
    ).get(warehouseId);
    return row === undefined ? undefined : readWarehouseRow(row);
  }

  async renameWarehouse(
    id: string,
    name: string,
  ): Promise<IcebergCatalogWarehouse> {
    const warehouseId = normalizeCatalogId(id, 'warehouse ID');
    const warehouseName = normalizeCatalogName(name, 'warehouse name');
    try {
      const row: unknown = this.db.prepare(
        `UPDATE ${warehousesTable} SET name = ?, name_key = ? ` +
          'WHERE warehouse_id = ? RETURNING warehouse_id, project_id, name, ' +
          'catalog_name, storage_location, credential_ref, created_at_ms, ' +
          'status',
      ).get(
        warehouseName,
        normalizeNameKey(warehouseName),
        warehouseId,
      );
      if (row === undefined) {
        throw catalogError('CATALOG_NOT_FOUND', 'Warehouse not found');
      }
      return readWarehouseRow(row);
    } catch (error) {
      if (isSQLiteUniqueConflict(error)) {
        throw catalogError(
          'CATALOG_ALREADY_EXISTS', 'Warehouse name already exists',
          { cause: error },
        );
      }
      throw error;
    }
  }

  async setWarehouseStatus(
    id: string,
    status: IcebergCatalogWarehouseStatus,
  ): Promise<IcebergCatalogWarehouse> {
    const warehouseId = normalizeCatalogId(id, 'warehouse ID');
    if (status !== 'active' && status !== 'inactive') {
      throw catalogError('INVALID_ARGUMENT', 'Invalid warehouse status');
    }
    const row: unknown = this.db.prepare(
      `UPDATE ${warehousesTable} SET status = ? ` +
        'WHERE warehouse_id = ? RETURNING warehouse_id, project_id, name, ' +
        'catalog_name, storage_location, credential_ref, created_at_ms, status',
    ).get(status, warehouseId);
    if (row === undefined) {
      throw catalogError('CATALOG_NOT_FOUND', 'Warehouse not found');
    }
    return readWarehouseRow(row);
  }

  async resolveWarehouse(
    reference?: string,
  ): Promise<IcebergCatalogWarehouse | undefined> {
    if (reference === undefined) {
      return;
    }
    if (typeof reference !== 'string' || !reference.trim()) {
      throw catalogError('INVALID_ARGUMENT', 'Invalid warehouse reference');
    }
    if (isCatalogId(reference)) {
      const warehouse = await this.getWarehouse(reference);
      return warehouse?.status === 'active' ? warehouse : undefined;
    }
    if (reference.includes('/')) {
      const [projectReference, ...nameParts] = reference.split('/');
      const name = nameParts.join('/');
      if (!projectReference || !name || name.includes('/')) {
        throw catalogError(
          'INVALID_ARGUMENT', 'Invalid warehouse reference',
        );
      }
      const project = isCatalogId(projectReference)
        ? await this.getProject(projectReference)
        : await this.getProjectByName(projectReference);
      if (!project) {
        return;
      }
      return this.getWarehouseByProjectAndName(project.id, name);
    }
    if (reference.includes('://') || reference.startsWith('/') ||
        /^file:/iu.test(reference)) {
      return this.findWarehouseByLocation(reference);
    }
    const name = normalizeCatalogName(reference, 'warehouse name');
    const rows: unknown[] = this.db.prepare(
      'SELECT warehouse_id, project_id, name, catalog_name, ' +
        'storage_location, credential_ref, created_at_ms, status ' +
        `FROM ${warehousesTable} WHERE name_key = ? ` +
        "AND status = 'active' " +
        'ORDER BY warehouse_id LIMIT 2',
    ).all(normalizeNameKey(name));
    if (rows.length > 1) {
      throw catalogError(
        'INVALID_ARGUMENT',
        'Warehouse name is ambiguous; use project/warehouse',
      );
    }
    const row = rows[0];
    return row === undefined ? undefined : readWarehouseRow(row);
  }

  close(): void {
    this.db.close();
  }

  private async getWarehouseByProjectAndName(
    projectId: string,
    name: string,
  ): Promise<IcebergCatalogWarehouse | undefined> {
    const warehouseName = normalizeCatalogName(name, 'warehouse name');
    const row: unknown = this.db.prepare(
      'SELECT warehouse_id, project_id, name, catalog_name, ' +
        'storage_location, credential_ref, created_at_ms, status ' +
        `FROM ${warehousesTable} WHERE project_id = ? AND name_key = ? ` +
        "AND status = 'active'",
    ).get(projectId, normalizeNameKey(warehouseName));
    return row === undefined ? undefined : readWarehouseRow(row);
  }

  private async findWarehouseByLocation(
    location: string,
  ): Promise<IcebergCatalogWarehouse | undefined> {
    const rootKey = normalizeWarehouseLocation(location).rootKey;
    const rows: unknown[] = this.db.prepare(
      'SELECT warehouse_id, project_id, name, catalog_name, ' +
        'storage_location, credential_ref, created_at_ms, storage_root_key, ' +
        'status ' +
        `FROM ${warehousesTable} ORDER BY warehouse_id`,
    ).all();
    const matches = rows.filter((candidate) => {
      const candidateRootKey = readWarehouseRootKey(candidate);
      return isRecord(candidate) && candidateRootKey === rootKey &&
        candidate['status'] === 'active';
    });
    const row = matches[0];
    return row === undefined ? undefined : readWarehouseRow(row);
  }

  private withTransaction(work: () => void): void {
    this.db.exec('BEGIN IMMEDIATE');
    try {
      work();
      this.db.exec('COMMIT');
    } catch (error) {
      try {
        this.db.exec('ROLLBACK');
      } catch {
        // SQLite can roll back failed statements itself.
      }
      throw error;
    }
  }
}

function initializeSchema(db: DatabaseSync): void {
  db.exec(
    `CREATE TABLE IF NOT EXISTS ${projectsTable} (` +
      'project_id TEXT PRIMARY KEY, name TEXT NOT NULL, ' +
      'name_key TEXT NOT NULL UNIQUE, created_at_ms INTEGER NOT NULL);' +
      `CREATE TABLE IF NOT EXISTS ${warehousesTable} (` +
      'warehouse_id TEXT PRIMARY KEY, project_id TEXT NOT NULL, ' +
      'name TEXT NOT NULL, name_key TEXT NOT NULL, ' +
      'catalog_name TEXT NOT NULL UNIQUE, storage_location TEXT NOT NULL, ' +
      'storage_root_key TEXT NOT NULL, ' +
      'credential_ref TEXT, created_at_ms INTEGER NOT NULL, ' +
      "status TEXT NOT NULL DEFAULT 'active', " +
      `UNIQUE (project_id, name_key), FOREIGN KEY (project_id) REFERENCES ` +
      `${projectsTable} (project_id));` +
      `CREATE INDEX IF NOT EXISTS ${warehousesTable}_project ` +
      `ON ${warehousesTable} (project_id, name_key);`,
  );
  if (!hasWarehouseStatusColumn(db)) {
    db.exec(
      `ALTER TABLE ${warehousesTable} ADD COLUMN ` +
        "status TEXT NOT NULL DEFAULT 'active'",
    );
  }
  migrateWarehouseRootKeys(db, warehousesTable);
}

function readProjectRow(value: unknown): IcebergCatalogProject {
  if (!isRecord(value)) {
    throw catalogError('INTERNAL_ERROR', 'Invalid stored project');
  }
  const projectId = value['project_id'];
  const name = value['name'];
  const storedCreatedAt = value['created_at_ms'];
  const createdAt = typeof storedCreatedAt === 'number' ||
      typeof storedCreatedAt === 'bigint'
    ? Number(storedCreatedAt)
    : Number.NaN;
  if (
    typeof projectId !== 'string' || typeof name !== 'string' ||
    !Number.isSafeInteger(createdAt)
  ) {
    throw catalogError('INTERNAL_ERROR', 'Invalid stored project');
  }
  return { id: projectId, name, createdAt };
}

function readWarehouseRow(value: unknown): IcebergCatalogWarehouse {
  if (!isRecord(value)) {
    throw catalogError('INTERNAL_ERROR', 'Invalid stored warehouse');
  }
  const id = value['warehouse_id'];
  const projectId = value['project_id'];
  const name = value['name'];
  const catalogName = value['catalog_name'];
  const storageLocation = value['storage_location'];
  const credentialRef = value['credential_ref'];
  const status = value['status'];
  const storedCreatedAt = value['created_at_ms'];
  const createdAt = typeof storedCreatedAt === 'number' ||
      typeof storedCreatedAt === 'bigint'
    ? Number(storedCreatedAt)
    : Number.NaN;
  if (
    typeof id !== 'string' || typeof projectId !== 'string' ||
    typeof name !== 'string' || typeof catalogName !== 'string' ||
    typeof storageLocation !== 'string' ||
    (credentialRef !== null && typeof credentialRef !== 'string') ||
    (status !== 'active' && status !== 'inactive') ||
    !Number.isSafeInteger(createdAt)
  ) {
    throw catalogError('INTERNAL_ERROR', 'Invalid stored warehouse');
  }
  return {
    id,
    projectId,
    name,
    status,
    catalogName,
    storageLocation,
    ...(credentialRef !== null && { credentialRef }),
    createdAt,
  };
}

function hasWarehouseStatusColumn(db: DatabaseSync): boolean {
  const columns: unknown[] =
    db.prepare(`PRAGMA table_info(${warehousesTable})`).all();
  return columns.some((column) =>
    isRecord(column) && column['name'] === 'status'
  );
}

function readWarehouseRootKey(row: unknown): string {
  if (!isRecord(row) || typeof row['storage_root_key'] !== 'string') {
    throw catalogError(
      'INTERNAL_ERROR', 'Invalid stored warehouse location',
    );
  }
  return row['storage_root_key'];
}

function isCatalogId(value: string): boolean {
  try {
    normalizeCatalogId(value, 'catalog ID');
    return true;
  } catch {
    return false;
  }
}

function isSQLiteUniqueConflict(error: unknown): boolean {
  if (!error || typeof error !== 'object' || !('code' in error)) {
    return false;
  }
  const code = error.code;
  return typeof code === 'string' &&
    (code.includes('CONSTRAINT_UNIQUE') ||
      code.includes('CONSTRAINT_PRIMARYKEY'));
}
