import { catalogError } from '../../../errors.js';
import {
  assertWarehouseRootIsAvailable,
  createProjectRecord,
  createWarehouseRecord,
  normalizeCatalogId,
  normalizeCatalogName,
  normalizeNameKey,
  normalizeWarehouseLocation,
  parseWarehouseRootKey,
} from '../../catalog/registry.js';
import type {
  CreateIcebergCatalogProject,
  CreateIcebergCatalogWarehouse,
  IcebergCatalogProject,
  IcebergCatalogRegistry,
  IcebergCatalogWarehouse,
  IcebergCatalogWarehouseStatus,
} from '../../catalog/registry.js';
import { transaction } from '../database.js';
import type { PostgreSQLPool, PostgreSQLQueries } from '../database.js';

const projectsTable = 'iceberg_catalog_projects';
const warehousesTable = 'iceberg_catalog_warehouses';

export class PostgreSQLCatalogRegistry implements IcebergCatalogRegistry {
  private constructor(private readonly pool: PostgreSQLPool) {}

  static async open(pool: PostgreSQLPool): Promise<PostgreSQLCatalogRegistry> {
    await transaction(pool, async (client) => {
      await client.query(
        "SELECT pg_advisory_xact_lock(hashtext('Iceberg catalog registry'), " +
          'hashtext(current_schema()))',
      );
      await initializeSchema(client);
    });
    return new PostgreSQLCatalogRegistry(pool);
  }

  async createProject(
    input: CreateIcebergCatalogProject,
  ): Promise<IcebergCatalogProject> {
    const project = createProjectRecord(input);
    try {
      await this.pool.query(
        `INSERT INTO ${projectsTable} ` +
          '(project_id, name, name_key, created_at_ms) ' +
          'VALUES ($1, $2, $3, $4)',
        [
          project.id,
          project.name,
          normalizeNameKey(project.name),
          project.createdAt,
        ],
      );
    } catch (error) {
      if (isPostgreSQLUniqueConflict(error)) {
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
    const { rows } = await this.pool.query(
      `SELECT project_id, name, created_at_ms FROM ${projectsTable} ` +
        'ORDER BY name_key, project_id',
    );
    return rows.map(readProjectRow);
  }

  async renameProject(
    id: string,
    name: string,
  ): Promise<IcebergCatalogProject> {
    const projectId = normalizeCatalogId(id, 'project ID');
    const projectName = normalizeCatalogName(name, 'project name');
    try {
      const { rows } = await this.pool.query(
        `UPDATE ${projectsTable} SET name = $1, name_key = $2 ` +
          'WHERE project_id = $3 RETURNING project_id, name, created_at_ms',
        [projectName, normalizeNameKey(projectName), projectId],
      );
      if (!rows[0]) {
        throw catalogError('CATALOG_NOT_FOUND', 'Project not found');
      }
      return readProjectRow(rows[0]);
    } catch (error) {
      if (isPostgreSQLUniqueConflict(error)) {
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
    const { rows } = await this.pool.query(
      `SELECT project_id, name, created_at_ms FROM ${projectsTable} ` +
        'WHERE project_id = $1',
      [projectId],
    );
    return rows[0] ? readProjectRow(rows[0]) : undefined;
  }

  async getProjectByName(
    name: string,
  ): Promise<IcebergCatalogProject | undefined> {
    const projectName = normalizeCatalogName(name, 'project name');
    const { rows } = await this.pool.query(
      `SELECT project_id, name, created_at_ms FROM ${projectsTable} ` +
        'WHERE name_key = $1',
      [normalizeNameKey(projectName)],
    );
    return rows[0] ? readProjectRow(rows[0]) : undefined;
  }

  async createWarehouse(
    input: CreateIcebergCatalogWarehouse,
  ): Promise<IcebergCatalogWarehouse> {
    const warehouse = createWarehouseRecord(input);
    try {
      await transaction(this.pool, async (client) => {
        await client.query(
          "SELECT pg_advisory_xact_lock(hashtext('Iceberg warehouse roots'), " +
            'hashtext(current_schema()))',
        );
        const { rows: projectRows } = await client.query(
          `SELECT 1 AS found FROM ${projectsTable} WHERE project_id = $1`,
          [warehouse.projectId],
        );
        if (!projectRows[0]) {
          throw catalogError('CATALOG_NOT_FOUND', 'Project not found');
        }
        const { rows } = await client.query(
          `SELECT storage_root_key FROM ${warehousesTable}`,
        );
        const rootKeys = rows.map((row) => {
          if (typeof row.storage_root_key !== 'string') {
            throw catalogError(
              'INTERNAL_ERROR', 'Invalid stored warehouse location',
            );
          }
          parseWarehouseRootKey(row.storage_root_key);
          return row.storage_root_key;
        });
        assertWarehouseRootIsAvailable(warehouse.storageRootKey, rootKeys);
        await client.query(
          `INSERT INTO ${warehousesTable} (` +
            'warehouse_id, project_id, name, name_key, catalog_name, ' +
            'storage_location, storage_root_key, credential_ref, ' +
            'created_at_ms' +
            ') VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9)',
          [
            warehouse.id,
            warehouse.projectId,
            warehouse.name,
            normalizeNameKey(warehouse.name),
            warehouse.catalogName,
            warehouse.storageLocation,
            warehouse.storageRootKey,
            warehouse.credentialRef ?? null,
            warehouse.createdAt,
          ],
        );
      });
    } catch (error) {
      if (isPostgreSQLUniqueConflict(error)) {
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
    const { rows: projectRows } = await this.pool.query(
      `SELECT 1 AS found FROM ${projectsTable} WHERE project_id = $1`,
      [normalizedProjectId],
    );
    if (!projectRows[0]) {
      throw catalogError('CATALOG_NOT_FOUND', 'Project not found');
    }
    const { rows } = await this.pool.query(
      'SELECT warehouse_id, project_id, name, catalog_name, ' +
        'storage_location, credential_ref, created_at_ms, status ' +
        `FROM ${warehousesTable} WHERE project_id = $1 ` +
        'ORDER BY name_key, warehouse_id',
      [normalizedProjectId],
    );
    return rows.map(readWarehouseRow);
  }

  async getWarehouse(id: string): Promise<IcebergCatalogWarehouse | undefined> {
    const warehouseId = normalizeCatalogId(id, 'warehouse ID');
    const { rows } = await this.pool.query(
      'SELECT warehouse_id, project_id, name, catalog_name, ' +
        'storage_location, credential_ref, created_at_ms, status ' +
        `FROM ${warehousesTable} WHERE warehouse_id = $1`,
      [warehouseId],
    );
    return rows[0] ? readWarehouseRow(rows[0]) : undefined;
  }

  async renameWarehouse(
    id: string,
    name: string,
  ): Promise<IcebergCatalogWarehouse> {
    const warehouseId = normalizeCatalogId(id, 'warehouse ID');
    const warehouseName = normalizeCatalogName(name, 'warehouse name');
    try {
      const { rows } = await this.pool.query(
        `UPDATE ${warehousesTable} SET name = $1, name_key = $2 ` +
          'WHERE warehouse_id = $3 RETURNING warehouse_id, project_id, name, ' +
          'catalog_name, storage_location, credential_ref, created_at_ms, ' +
          'status',
        [warehouseName, normalizeNameKey(warehouseName), warehouseId],
      );
      if (!rows[0]) {
        throw catalogError('CATALOG_NOT_FOUND', 'Warehouse not found');
      }
      return readWarehouseRow(rows[0]);
    } catch (error) {
      if (isPostgreSQLUniqueConflict(error)) {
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
    const { rows } = await this.pool.query(
      `UPDATE ${warehousesTable} SET status = $1 ` +
        'WHERE warehouse_id = $2 RETURNING warehouse_id, project_id, name, ' +
        'catalog_name, storage_location, credential_ref, created_at_ms, status',
      [status, warehouseId],
    );
    if (!rows[0]) {
      throw catalogError('CATALOG_NOT_FOUND', 'Warehouse not found');
    }
    return readWarehouseRow(rows[0]);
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
    const { rows } = await this.pool.query(
      'SELECT warehouse_id, project_id, name, catalog_name, ' +
        'storage_location, credential_ref, created_at_ms, status ' +
        `FROM ${warehousesTable} WHERE name_key = $1 ` +
        "AND status = 'active' " +
        'ORDER BY warehouse_id LIMIT 2',
      [normalizeNameKey(name)],
    );
    if (rows.length > 1) {
      throw catalogError(
        'INVALID_ARGUMENT',
        'Warehouse name is ambiguous; use project/warehouse',
      );
    }
    return rows[0] ? readWarehouseRow(rows[0]) : undefined;
  }

  private async getWarehouseByProjectAndName(
    projectId: string,
    name: string,
  ): Promise<IcebergCatalogWarehouse | undefined> {
    const warehouseName = normalizeCatalogName(name, 'warehouse name');
    const { rows } = await this.pool.query(
      'SELECT warehouse_id, project_id, name, catalog_name, ' +
        'storage_location, credential_ref, created_at_ms, status ' +
        `FROM ${warehousesTable} WHERE project_id = $1 AND name_key = $2 ` +
        "AND status = 'active'",
      [projectId, normalizeNameKey(warehouseName)],
    );
    return rows[0] ? readWarehouseRow(rows[0]) : undefined;
  }

  private async findWarehouseByLocation(
    location: string,
  ): Promise<IcebergCatalogWarehouse | undefined> {
    const rootKey = normalizeWarehouseLocation(location).rootKey;
    const { rows } = await this.pool.query(
      'SELECT warehouse_id, project_id, name, catalog_name, ' +
        'storage_location, credential_ref, created_at_ms, status ' +
        `FROM ${warehousesTable} WHERE storage_root_key = $1 ` +
        "AND status = 'active'",
      [rootKey],
    );
    return rows[0] ? readWarehouseRow(rows[0]) : undefined;
  }
}

async function initializeSchema(client: PostgreSQLQueries): Promise<void> {
  await client.query(
    `CREATE TABLE IF NOT EXISTS ${projectsTable} (` +
      'project_id TEXT PRIMARY KEY, name TEXT NOT NULL, ' +
      'name_key TEXT NOT NULL UNIQUE, created_at_ms BIGINT NOT NULL)',
  );
  await client.query(
    `CREATE TABLE IF NOT EXISTS ${warehousesTable} (` +
      'warehouse_id TEXT PRIMARY KEY, project_id TEXT NOT NULL, ' +
      'name TEXT NOT NULL, name_key TEXT NOT NULL, ' +
      'catalog_name TEXT NOT NULL UNIQUE, storage_location TEXT NOT NULL, ' +
      'storage_root_key TEXT NOT NULL, ' +
      'credential_ref TEXT, created_at_ms BIGINT NOT NULL, ' +
      "status TEXT NOT NULL DEFAULT 'active', " +
      `UNIQUE (project_id, name_key), FOREIGN KEY (project_id) REFERENCES ` +
      `${projectsTable} (project_id))`,
  );
  await client.query(
    `ALTER TABLE ${warehousesTable} ADD COLUMN IF NOT EXISTS ` +
      "status TEXT NOT NULL DEFAULT 'active'",
  );
  await client.query(
    `CREATE INDEX IF NOT EXISTS ${warehousesTable}_project ` +
      `ON ${warehousesTable} (project_id, name_key)`,
  );
  const { rows } = await client.query(
    `SELECT warehouse_id, storage_location FROM ${warehousesTable}`,
  );
  for (const row of rows) {
    if (
      typeof row.warehouse_id !== 'string' ||
      typeof row.storage_location !== 'string'
    ) {
      throw catalogError('INTERNAL_ERROR', 'Invalid stored warehouse');
    }
    const rootKey = normalizeWarehouseLocation(row.storage_location).rootKey;
    await client.query(
      `UPDATE ${warehousesTable} SET storage_root_key = $1 ` +
        'WHERE warehouse_id = $2 AND storage_root_key <> $1',
      [rootKey, row.warehouse_id],
    );
  }
}

function readProjectRow(row: Record<string, unknown>): IcebergCatalogProject {
  const id = row.project_id;
  const name = row.name;
  const createdAt = Number(row.created_at_ms);
  if (
    typeof id !== 'string' || typeof name !== 'string' ||
    !Number.isSafeInteger(createdAt)
  ) {
    throw catalogError('INTERNAL_ERROR', 'Invalid stored project');
  }
  return { id, name, createdAt };
}

function readWarehouseRow(
  row: Record<string, unknown>,
): IcebergCatalogWarehouse {
  const id = row.warehouse_id;
  const projectId = row.project_id;
  const name = row.name;
  const catalogName = row.catalog_name;
  const storageLocation = row.storage_location;
  const credentialRef = row.credential_ref;
  const status = row.status;
  const createdAt = Number(row.created_at_ms);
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

function isCatalogId(value: string): boolean {
  try {
    normalizeCatalogId(value, 'catalog ID');
    return true;
  } catch {
    return false;
  }
}

function isPostgreSQLUniqueConflict(error: unknown): boolean {
  if (!error || typeof error !== 'object' || !('code' in error)) {
    return false;
  }
  return error.code === '23505';
}
