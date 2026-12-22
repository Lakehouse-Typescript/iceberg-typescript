import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { randomUUID } from 'node:crypto';
import { Pool } from 'pg';
import { RestCatalog } from '../../dist/index.js';
import { createIcebergRestHandler } from '../../dist/entrypoints/server.js';
import {
  PostgreSQLCatalog,
  SQLiteCatalog,
} from '../../dist/entrypoints/sql.js';

function isNotFound(error) {
  return error?.icebergCode === 'CATALOG_NOT_FOUND';
}

function tableWork(work) {
  return (transaction) => {
    if (typeof transaction.updateProperties === 'function') {
      return work({
        updateProperties: transaction.updateProperties.bind(transaction),
        updateSchema: transaction.updateSchema.bind(transaction),
      });
    }
    let table = transaction.table;
    const updateProperties = async (...args) => {
      table = await table.updateProperties(...args);
      return table;
    };
    const updateSchema = async (...args) => {
      table = await table.updateSchema(...args);
      return table;
    };
    return work({ updateProperties, updateSchema });
  };
}

function storeAdapter(catalog) {
  return {
    namespaceExists: (namespace) => catalog.namespaceExists(namespace),
    listNamespaces: async (parent) => catalog.listNamespaces(parent),
    createNamespace: async (namespace, properties) =>
      catalog.createNamespace(namespace, properties),
    loadNamespace: async (namespace) => catalog.loadNamespace(namespace),
    updateNamespaceProperties: async (namespace, change) =>
      catalog.updateNamespaceProperties(namespace, change),
    async dropNamespace(namespace) {
      try {
        return (await catalog.dropNamespace(namespace)) !== false;
      } catch (error) {
        if (isNotFound(error)) {
          return false;
        }
        throw error;
      }
    },
    createTable: (identifier, schema, options = {}) =>
      catalog.createTable(identifier, schema, options),
    listTables: (namespace) => catalog.listTables(namespace),
    tableExists: (identifier) => catalog.tableOrViewExists(identifier),
    loadTable: (identifier) => catalog.loadTable(identifier),
    dropTable: (identifier) => catalog.dropTable(identifier),
    renameTable: async (from, to) => catalog.renameTable(from, to),
    updateSchema: async (identifier, edit) =>
      (await catalog.loadTable(identifier)).updateSchema(edit),
    updateProperties: async (identifier, updates, removals) =>
      (await catalog.loadTable(identifier)).updateProperties(updates, removals),
    updatePartitionSpec: async (identifier, fields) =>
      (await catalog.loadTable(identifier)).updatePartitionSpec(fields),
    updateSortOrder: async (identifier, fields) =>
      (await catalog.loadTable(identifier)).updateSortOrder(fields),
    createTransaction: (identifier, schema, work) =>
      catalog.createTransaction(identifier, schema, tableWork(work)),
    replaceTransaction: (identifier, schema, work) =>
      catalog.replaceTransaction(identifier, schema, tableWork(work)),
    createOrReplaceTransaction: (identifier, schema, work) =>
      catalog.createOrReplaceTransaction(identifier, schema, tableWork(work)),
    registerTable: (identifier, location) =>
      catalog.registerTable(identifier, location),
    unregisterTable: (identifier) => catalog.unregisterTable(identifier),
  };
}

export async function createSQLiteCatalog(options = {}) {
  const root = await mkdtemp(join(tmpdir(), 'iceberg-conformance-sqlite-'));
  const catalog = await SQLiteCatalog.open(join(root, 'catalog.db'), {
    warehouse: join(root, 'warehouse'),
    ...options,
  });
  return {
    ...storeAdapter(catalog),
    createTable: (identifier, schema, options = {}) =>
      catalog.createTable(identifier, schema, options),
    async close() {
      catalog.close();
      await rm(root, { recursive: true, force: true });
    },
  };
}

export async function createPostgreSQLCatalog(connectionString, options = {}) {
  const root = await mkdtemp(join(tmpdir(), 'iceberg-conformance-postgres-'));
  const warehouse = join(root, 'warehouse');
  const admin = new Pool({ connectionString });
  const schema = 'conformance_' + randomUUID().replaceAll('-', '');
  await admin.query('CREATE SCHEMA ' + schema);
  const pool = new Pool({
    connectionString,
    options: '-c search_path=' + schema,
  });
  try {
    const catalog = await PostgreSQLCatalog.open(pool, {
      warehouse, ...options,
    });
    return {
      ...storeAdapter(catalog),
      createTable: (identifier, schema, options = {}) =>
        catalog.createTable(identifier, schema, options),
      async close() {
        try {
          await pool.end();
          await admin.query('DROP SCHEMA ' + schema + ' CASCADE');
        } finally {
          await admin.end();
          await rm(root, { recursive: true, force: true });
        }
      },
    };
  } catch (error) {
    await pool.end();
    await admin.query('DROP SCHEMA ' + schema + ' CASCADE');
    await admin.end();
    await rm(root, { recursive: true, force: true });
    throw error;
  }
}

export async function createRestClientCatalog(options = {}) {
  const root = await mkdtemp(join(tmpdir(), 'iceberg-conformance-rest-'));
  const store = await SQLiteCatalog.open(join(root, 'catalog.db'), {
    warehouse: join(root, 'warehouse'),
    ...options,
  });
  const handler = createIcebergRestHandler(store, {
    authorize: () => true,
  });
  const baseUrl = 'http://catalog.invalid';
  const catalog = await RestCatalog.connect(baseUrl, {
    warehouse: store.warehouse,
    allowLocalFileIO: true,
    allowCrossNamespaceRegistration:
      options.allowCrossNamespaceRegistration,
    fetch: (input, init) => handler(new Request(input, init)),
  });

  return {
    rawCatalog: catalog,
    request: (path, init) => handler(new Request(new URL(path, baseUrl), init)),
    namespaceExists: (namespace) => catalog.namespaceExists(namespace),
    listNamespaces: (parent) => catalog.listNamespaces(parent),
    createNamespace: (namespace, properties) =>
      catalog.createNamespace(namespace, properties),
    loadNamespace: (namespace) => catalog.loadNamespace(namespace),
    updateNamespaceProperties: (namespace, change) =>
      catalog.updateNamespaceProperties(namespace, change),
    async dropNamespace(namespace) {
      try {
        await catalog.dropNamespace(namespace);
        return true;
      } catch (error) {
        if (isNotFound(error)) {
          return false;
        }
        throw error;
      }
    },
    createTable: (identifier, schema, options = {}) =>
      catalog.createTable(identifier, schema, options),
    listTables: (namespace) => catalog.listTables(namespace),
    tableExists: (identifier) => catalog.tableExists(identifier),
    loadTable: (identifier) => catalog.loadTable(identifier),
    dropTable: (identifier) => catalog.dropTable(identifier),
    renameTable: (from, to) => catalog.renameTable(from, to),
    updateSchema: (identifier, edit) => catalog.updateSchema(identifier, edit),
    updateProperties: (identifier, updates, removals) =>
      catalog.updateProperties(identifier, updates, removals),
    updatePartitionSpec: (identifier, fields) =>
      catalog.updatePartitionSpec(identifier, fields),
    updateSortOrder: (identifier, fields) =>
      catalog.updateSortOrder(identifier, fields),
    createTransaction: (identifier, schema, work) =>
      catalog.createTransaction(identifier, { schema }, tableWork(work)),
    replaceTransaction: (identifier, schema, work) =>
      catalog.replaceTransaction(identifier, { schema }, tableWork(work)),
    createOrReplaceTransaction: (identifier, schema, work) =>
      catalog.createOrReplaceTransaction(
        identifier, { schema }, tableWork(work),
      ),
    registerTable: (identifier, location) =>
      catalog.registerTable(identifier, location),
    unregisterTable: (identifier) => catalog.unregisterTable(identifier),
    async close() {
      store.close();
      await rm(root, { recursive: true, force: true });
    },
  };
}
