import { catalogIdentifierVarcharLength } from '../../constants.js';
import { transaction } from '../database.js';
import type { PostgreSQLPool, PostgreSQLQueries } from '../database.js';

export async function initializePostgreSQLMaintenanceChangeTracking(
  pool: PostgreSQLPool,
): Promise<void> {
  await transaction(pool, async (client) => {
    await client.query(
      "SELECT pg_advisory_xact_lock(hashtext('Iceberg catalog maintenance " +
        "changes'), hashtext(current_schema()))",
    );
    await createMaintenanceChangeTables(client);
    await createMaintenanceChangeFunctions(client);
    await installMaintenanceChangeTriggers(client);
  });
}

async function createMaintenanceChangeTables(
  client: PostgreSQLQueries,
): Promise<void> {
  await client.query(
    'CREATE TABLE IF NOT EXISTS iceberg_catalog_maintenance_changes (' +
      'change_id BIGSERIAL NOT NULL PRIMARY KEY, ' +
      `catalog_name VARCHAR(${catalogIdentifierVarcharLength}) NOT NULL, ` +
      'change_type VARCHAR(16) NOT NULL, ' +
      `table_namespace VARCHAR(${catalogIdentifierVarcharLength}), ` +
      `table_name VARCHAR(${catalogIdentifierVarcharLength}), ` +
      'scope_json TEXT)',
  );
  await client.query(
    'CREATE INDEX IF NOT EXISTS iceberg_catalog_maintenance_changes_page ' +
      'ON iceberg_catalog_maintenance_changes (catalog_name, change_id)',
  );
  await client.query(
    'CREATE UNIQUE INDEX IF NOT EXISTS ' +
      'iceberg_catalog_maintenance_changes_table ON ' +
      'iceberg_catalog_maintenance_changes ' +
      '(catalog_name, table_namespace, table_name) ' +
      "WHERE change_type = 'table'",
  );
  await client.query(
    'CREATE UNIQUE INDEX IF NOT EXISTS ' +
      'iceberg_catalog_maintenance_changes_deleted ON ' +
      'iceberg_catalog_maintenance_changes ' +
      '(catalog_name, table_namespace, table_name) ' +
      "WHERE change_type = 'table-deleted'",
  );
  await client.query(
    'CREATE UNIQUE INDEX IF NOT EXISTS ' +
      'iceberg_catalog_maintenance_changes_policy ON ' +
      'iceberg_catalog_maintenance_changes (catalog_name, scope_json) ' +
      "WHERE change_type = 'policy'",
  );
}

async function createMaintenanceChangeFunctions(
  client: PostgreSQLQueries,
): Promise<void> {
  await client.query(
    'CREATE OR REPLACE FUNCTION ' +
      'iceberg_catalog_record_table_maintenance_change() ' +
      'RETURNS trigger LANGUAGE plpgsql AS $iceberg_catalog$ BEGIN ' +
      "IF TG_OP = 'DELETE' THEN " +
      "IF coalesce(to_jsonb(OLD)->>'iceberg_type', 'TABLE') <> 'TABLE' " +
      'THEN RETURN OLD; END IF; ' +
      'INSERT INTO iceberg_catalog_maintenance_changes (' +
      'catalog_name, change_type, table_namespace, table_name) ' +
      "VALUES (OLD.catalog_name, 'table-deleted', OLD.table_namespace, " +
      'OLD.table_name) ON CONFLICT (catalog_name, table_namespace, ' +
      "table_name) WHERE change_type = 'table-deleted' DO UPDATE SET " +
      'change_id = EXCLUDED.change_id; RETURN OLD; END IF; ' +
      "IF coalesce(to_jsonb(NEW)->>'iceberg_type', 'TABLE') <> 'TABLE' " +
      'THEN RETURN NEW; END IF; ' +
      "IF TG_OP = 'UPDATE' AND " +
      'NEW.metadata_location IS NOT DISTINCT FROM OLD.metadata_location ' +
      'AND NEW.table_namespace IS NOT DISTINCT FROM OLD.table_namespace ' +
      'AND NEW.table_name IS NOT DISTINCT FROM OLD.table_name ' +
      'THEN RETURN NEW; END IF; ' +
      "IF TG_OP = 'UPDATE' AND (" +
      'NEW.table_namespace IS DISTINCT FROM OLD.table_namespace OR ' +
      'NEW.table_name IS DISTINCT FROM OLD.table_name) THEN ' +
      'INSERT INTO iceberg_catalog_maintenance_changes (' +
      'catalog_name, change_type, table_namespace, table_name) ' +
      "VALUES (OLD.catalog_name, 'table-deleted', OLD.table_namespace, " +
      'OLD.table_name) ON CONFLICT (catalog_name, table_namespace, ' +
      "table_name) WHERE change_type = 'table-deleted' DO UPDATE SET " +
      'change_id = EXCLUDED.change_id; END IF; ' +
      'INSERT INTO iceberg_catalog_maintenance_changes (' +
      'catalog_name, change_type, table_namespace, table_name) ' +
      "VALUES (NEW.catalog_name, 'table', NEW.table_namespace, " +
      'NEW.table_name) ON CONFLICT (catalog_name, table_namespace, ' +
      "table_name) WHERE change_type = 'table' DO UPDATE SET " +
      'change_id = EXCLUDED.change_id; RETURN NEW; END; $iceberg_catalog$',
  );
  await client.query(
    'CREATE OR REPLACE FUNCTION ' +
      'iceberg_catalog_record_policy_maintenance_change() ' +
      'RETURNS trigger LANGUAGE plpgsql AS $iceberg_catalog$ BEGIN ' +
      "IF TG_OP = 'DELETE' THEN " +
      'INSERT INTO iceberg_catalog_maintenance_changes (' +
      'catalog_name, change_type, scope_json) ' +
      "VALUES (OLD.catalog_name, 'policy', OLD.scope_json) " +
      'ON CONFLICT (catalog_name, scope_json) ' +
      "WHERE change_type = 'policy' DO UPDATE SET " +
      'change_id = EXCLUDED.change_id; ' +
      'RETURN OLD; END IF; ' +
      'INSERT INTO iceberg_catalog_maintenance_changes (' +
      'catalog_name, change_type, scope_json) ' +
      "VALUES (NEW.catalog_name, 'policy', NEW.scope_json) " +
      'ON CONFLICT (catalog_name, scope_json) ' +
      "WHERE change_type = 'policy' DO UPDATE SET " +
      'change_id = EXCLUDED.change_id; ' +
      'RETURN NEW; END; $iceberg_catalog$',
  );
}

async function installMaintenanceChangeTriggers(
  client: PostgreSQLQueries,
): Promise<void> {
  const { rows } = await client.query(
    'SELECT tgname FROM pg_trigger WHERE NOT tgisinternal AND ' +
      '((tgrelid = $1::regclass AND tgname = ANY($2::text[])) OR ' +
      '(tgrelid = $3::regclass AND tgname = $4))',
    [
      'iceberg_tables',
      [
        'iceberg_catalog_maintenance_table_change',
        'iceberg_catalog_maintenance_table_delete',
      ],
      'iceberg_catalog_maintenance_policies',
      'iceberg_catalog_maintenance_policy_change',
    ],
  );
  const installed = new Set(rows.map((row) => row.tgname));
  if (!installed.has('iceberg_catalog_maintenance_table_change')) {
    await client.query(
      'CREATE TRIGGER iceberg_catalog_maintenance_table_change ' +
        'AFTER INSERT OR UPDATE OF metadata_location, table_namespace, ' +
        'table_name ON iceberg_tables FOR EACH ROW EXECUTE FUNCTION ' +
        'iceberg_catalog_record_table_maintenance_change()',
    );
  }
  if (!installed.has('iceberg_catalog_maintenance_table_delete')) {
    await client.query(
      'CREATE TRIGGER iceberg_catalog_maintenance_table_delete ' +
        'AFTER DELETE ON iceberg_tables FOR EACH ROW EXECUTE FUNCTION ' +
        'iceberg_catalog_record_table_maintenance_change()',
    );
  }
  if (!installed.has('iceberg_catalog_maintenance_policy_change')) {
    await client.query(
      'CREATE TRIGGER iceberg_catalog_maintenance_policy_change ' +
        'AFTER INSERT OR UPDATE OR DELETE ON ' +
        'iceberg_catalog_maintenance_policies FOR EACH ROW EXECUTE ' +
        'FUNCTION iceberg_catalog_record_policy_maintenance_change()',
    );
  }
}
