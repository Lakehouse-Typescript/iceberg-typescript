import {
  catalogIdentifierVarcharLength,
  catalogMetadataLocationVarcharLength,
} from '../../constants.js';
import { transaction } from '../database.js';
import type { PostgreSQLPool } from '../database.js';

export async function initializePostgreSQLCatalogChangeEvents(
  pool: PostgreSQLPool,
): Promise<void> {
  await transaction(pool, async (client) => {
    await client.query(
      "SELECT pg_advisory_xact_lock(hashtext('Iceberg catalog change " +
        "events'), hashtext(current_schema()))",
    );
    await client.query(
      'CREATE TABLE IF NOT EXISTS iceberg_catalog_change_events (' +
        'event_id BIGSERIAL PRIMARY KEY, ' +
        `catalog_name VARCHAR(${catalogIdentifierVarcharLength}) NOT NULL, ` +
        'occurred_at_ms BIGINT NOT NULL, event_type VARCHAR(32) NOT NULL, ' +
        `table_namespace VARCHAR(${catalogIdentifierVarcharLength}) ` +
        'NOT NULL, ' +
        `table_name VARCHAR(${catalogIdentifierVarcharLength}) NOT NULL, ` +
        'previous_table_namespace ' +
          `VARCHAR(${catalogIdentifierVarcharLength}), ` +
        `previous_table_name VARCHAR(${catalogIdentifierVarcharLength}), ` +
        `metadata_location VARCHAR(${catalogMetadataLocationVarcharLength}), ` +
        'previous_metadata_location ' +
          `VARCHAR(${catalogMetadataLocationVarcharLength}), ` +
        'principal_id TEXT, request_id TEXT, request_method TEXT, ' +
        'request_path TEXT)',
    );
    await client.query(
      'ALTER TABLE iceberg_catalog_change_events ' +
        'ADD COLUMN IF NOT EXISTS principal_id TEXT, ' +
        'ADD COLUMN IF NOT EXISTS request_id TEXT, ' +
        'ADD COLUMN IF NOT EXISTS request_method TEXT, ' +
        'ADD COLUMN IF NOT EXISTS request_path TEXT',
    );
    await client.query(
      'CREATE INDEX IF NOT EXISTS iceberg_catalog_change_events_page ' +
        'ON iceberg_catalog_change_events (catalog_name, event_id)',
    );
    await client.query(catalogChangeEventFunction);
    const { rows } = await client.query(
      'SELECT tgname FROM pg_trigger WHERE tgrelid = ' +
        '$1::regclass AND NOT tgisinternal AND tgname = $2',
      ['iceberg_tables', 'iceberg_catalog_change_events_trg'],
    );
    if (!rows.length) {
      await client.query(
        'CREATE CONSTRAINT TRIGGER iceberg_catalog_change_events_trg ' +
          'AFTER INSERT OR UPDATE OR DELETE ON iceberg_tables ' +
          'DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION ' +
          'iceberg_catalog_record_change_event()',
      );
    }
  });
}

const catalogChangeEventFunction =
  'CREATE OR REPLACE FUNCTION iceberg_catalog_record_change_event() ' +
  'RETURNS trigger LANGUAGE plpgsql AS $iceberg_catalog$ ' +
  'DECLARE current_row jsonb; previous_row jsonb; entity_type text; ' +
  'event_type text; previous_namespace text; previous_name text; ' +
  'previous_metadata text; event_principal_id text; event_request_id text; ' +
  'event_request_method text; event_request_path text; BEGIN ' +
  "event_principal_id := nullif(current_setting(" +
  "'iceberg.catalog_change_principal_id', true), ''); " +
  "event_request_id := nullif(current_setting(" +
  "'iceberg.catalog_change_request_id', true), ''); " +
  "event_request_method := nullif(current_setting(" +
  "'iceberg.catalog_change_request_method', true), ''); " +
  "event_request_path := nullif(current_setting(" +
  "'iceberg.catalog_change_request_path', true), ''); " +
  "IF TG_OP = 'DELETE' THEN previous_row := to_jsonb(OLD); " +
  "IF coalesce(previous_row->>'iceberg_type', 'TABLE') NOT IN " +
  "('TABLE', 'VIEW') THEN RETURN OLD; END IF; " +
  "entity_type := CASE WHEN previous_row->>'iceberg_type' = 'VIEW' " +
  "THEN 'view' ELSE 'table' END; " +
  "event_type := entity_type || '.deleted'; " +
  'PERFORM pg_advisory_xact_lock(' +
  "hashtext('Iceberg catalog change events'), 0); " +
  'INSERT INTO iceberg_catalog_change_events (' +
  'catalog_name, occurred_at_ms, event_type, table_namespace, table_name, ' +
  'metadata_location, principal_id, request_id, request_method, ' +
  'request_path) VALUES (previous_row->>\'catalog_name\', ' +
  'floor(extract(epoch FROM clock_timestamp()) * 1000)::bigint, event_type, ' +
  'previous_row->>\'table_namespace\', previous_row->>\'table_name\', ' +
  'previous_row->>\'metadata_location\', event_principal_id, ' +
  'event_request_id, event_request_method, event_request_path); ' +
  'RETURN OLD; END IF; ' +
  'current_row := to_jsonb(NEW); ' +
  "IF coalesce(current_row->>'iceberg_type', 'TABLE') NOT IN " +
  "('TABLE', 'VIEW') THEN RETURN NEW; END IF; " +
  "entity_type := CASE WHEN current_row->>'iceberg_type' = 'VIEW' " +
  "THEN 'view' ELSE 'table' END; " +
  "IF TG_OP = 'UPDATE' THEN previous_row := to_jsonb(OLD); " +
  "IF previous_row->>'table_namespace' IS NOT DISTINCT FROM " +
  "current_row->>'table_namespace' AND " +
  "previous_row->>'table_name' IS NOT DISTINCT FROM " +
  "current_row->>'table_name' AND " +
  "previous_row->>'metadata_location' IS NOT DISTINCT FROM " +
  "current_row->>'metadata_location' THEN RETURN NEW; END IF; " +
  "IF previous_row->>'table_namespace' IS DISTINCT FROM " +
  "current_row->>'table_namespace' OR " +
  "previous_row->>'table_name' IS DISTINCT FROM " +
  "current_row->>'table_name' THEN event_type := entity_type || '.renamed'; " +
  "previous_namespace := previous_row->>'table_namespace'; " +
  "previous_name := previous_row->>'table_name'; " +
  "ELSE event_type := entity_type || '.metadata-committed'; END IF; " +
  "IF previous_row->>'metadata_location' IS DISTINCT FROM " +
  "current_row->>'metadata_location' THEN " +
  "previous_metadata := previous_row->>'metadata_location'; " +
  'END IF; ' +
  'PERFORM pg_advisory_xact_lock(' +
  "hashtext('Iceberg catalog change events'), 0); " +
  'INSERT INTO iceberg_catalog_change_events (' +
  'catalog_name, occurred_at_ms, event_type, table_namespace, table_name, ' +
  'previous_table_namespace, previous_table_name, metadata_location, ' +
  'previous_metadata_location, principal_id, request_id, request_method, ' +
  'request_path) VALUES (current_row->>\'catalog_name\', ' +
  'floor(extract(epoch FROM clock_timestamp()) * 1000)::bigint, event_type, ' +
  'current_row->>\'table_namespace\', current_row->>\'table_name\', ' +
  'previous_namespace, previous_name, current_row->>\'metadata_location\', ' +
  'previous_metadata, event_principal_id, event_request_id, ' +
  'event_request_method, event_request_path); RETURN NEW; END IF; ' +
  "event_type := entity_type || '.created'; " +
  'PERFORM pg_advisory_xact_lock(' +
  "hashtext('Iceberg catalog change events'), 0); " +
  'INSERT INTO iceberg_catalog_change_events (' +
  'catalog_name, occurred_at_ms, event_type, table_namespace, table_name, ' +
  'metadata_location, principal_id, request_id, request_method, ' +
  'request_path) VALUES (current_row->>\'catalog_name\', ' +
  'floor(extract(epoch FROM clock_timestamp()) * 1000)::bigint, event_type, ' +
  'current_row->>\'table_namespace\', current_row->>\'table_name\', ' +
  'current_row->>\'metadata_location\', event_principal_id, ' +
  'event_request_id, event_request_method, event_request_path); ' +
  'RETURN NEW; END; ' +
  '$iceberg_catalog$';
