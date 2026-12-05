import assert from 'node:assert/strict';
import { mkdtemp, rm, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { test } from 'node:test';
import {
  Connection,
  identifier,
  invoke,
  location,
  nameParts,
} from '../../dist/cli/connection.js';
import { LocalTable } from '../../dist/entrypoints/table.js';

const schema = {
  type: 'struct',
  'schema-id': 0,
  fields: [{ id: 1, name: 'id', type: 'long', required: true }],
};

function args(values = {}, flags = {}) {
  return {
    text: (name) => values[name],
    flag: (name) => flags[name] ?? false,
  };
}

async function directory(t) {
  const path = await mkdtemp(join(tmpdir(), 'iceberg-cli-connection-'));
  t.after(() => rm(path, { force: true, recursive: true }));
  return path;
}

test('parses catalog names and invokes methods on their target', () => {
  assert.deepEqual(nameParts('db.table'), ['db', 'table']);
  assert.deepEqual(nameParts('["db", "table"]'), ['db', 'table']);
  assert.deepEqual(identifier('db.table'), {
    namespace: ['db'],
    name: 'table',
  });
  assert.deepEqual(identifier('table'), { namespace: [], name: 'table' });
  assert.throws(() => nameParts('[]'), /dot-separated names/);
  assert.throws(() => nameParts('db..table'), /must not be empty/);
  assert.equal(location('s3://bucket/table'), 's3://bucket/table');
  assert.equal(
    location('relative/table'),
    join(process.cwd(), 'relative/table'),
  );

  const target = {
    value: 7,
    read(extra) {
      return this.value + extra;
    },
  };
  assert.equal(invoke(target, 'read', [5]), 12);
  assert.throws(() => invoke(target, 'missing', []), /unavailable/);
});

test('opens a local connection and validates catalog configuration', async (t) => {
  const previousConfig = process.env.ICEBERG_CONFIG;
  delete process.env.ICEBERG_CONFIG;
  t.after(() => {
    if (previousConfig === undefined) {
      delete process.env.ICEBERG_CONFIG;
    } else {
      process.env.ICEBERG_CONFIG = previousConfig;
    }
  });

  const local = await Connection.open(args(), new AbortController().signal);
  assert.throws(() => local.requireCatalog(), /needs a catalog connection/);
  assert.equal(await local.close(), undefined);
  await assert.rejects(
    Connection.open(args({ catalog: 'local' }), new AbortController().signal),
    /requires a config with named catalogs/,
  );
  await assert.rejects(
    Connection.open(
      args({ rest: 'https://catalog.invalid', sqlite: 'catalog.db' }),
      new AbortController().signal,
    ),
    /Choose one of --rest, --sqlite, or --catalog-module/,
  );
  await assert.rejects(
    Connection.open(
      args({ sqlite: 'catalog.db' }), new AbortController().signal,
    ),
    /SQLite needs a warehouse/,
  );

  const root = await directory(t);
  const readOnlyFileIO = join(root, 'read-only-file-io.mjs');
  await writeFile(readOnlyFileIO, 'export default { read: async () => [] };');
  await assert.rejects(
    Connection.open(args({
      sqlite: 'catalog.db',
      warehouse: root,
      'file-io-module': readOnlyFileIO,
    }), new AbortController().signal),
    /needs a file I\/O adapter with read, write, and delete/,
  );

  const emptyConfig = join(root, 'empty.json');
  await writeFile(emptyConfig, '{}');
  const fromConfig = await Connection.open(
    args({ config: emptyConfig }), new AbortController().signal,
  );
  assert.throws(
    () => fromConfig.requireCatalog(),
    /needs a catalog connection/,
  );

  const unnamedConfig = join(root, 'unnamed.json');
  await writeFile(unnamedConfig, JSON.stringify({ catalogs: { local: {} } }));
  await assert.rejects(
    Connection.open(
      args({ config: unnamedConfig }), new AbortController().signal,
    ),
    /Select a configured catalog with --catalog/,
  );
});

test('loads catalog modules, passes adapters, and releases module resources',
  async (t) => {
    const root = await directory(t);
    const adapterPath = join(root, 'catalog.mjs');
    const fileIOPath = join(root, 'file-io.mjs');
    const configPath = join(root, 'profiles.json');
    await writeFile(fileIOPath, `
      export default {
        read: async () => new Uint8Array(),
        write: async () => {},
        delete: async () => {},
      };
    `);
    await writeFile(adapterPath, `
      export function connect({ settings, signal, fileIO }) {
        globalThis[Symbol.for('iceberg.cli.connection')] = {
          settings, signal, fileIO,
        };
        return {
          catalog: {
            loadTable(identifier) {
              return {
                identifier,
                lookup(value) { return [identifier, value]; },
              };
            },
            listNamespaces: async function* () {},
            listTables: async () => [],
            tableExists: async () => false,
            createTable: async () => {},
            registerTable: async () => {},
            renameTable: async () => {},
            dropTable: async () => false,
            transaction() {},
          },
          close() {
            globalThis[Symbol.for('iceberg.cli.connection.closed')] = true;
          },
        };
      }
    `);
    await writeFile(configPath, JSON.stringify({
      defaultCatalog: 'local',
      catalogs: {
        local: { catalogModule: adapterPath, warehouse: root },
      },
    }));

    const signal = new AbortController().signal;
    const connection = await Connection.open(args({
      config: configPath,
      'file-io-module': fileIOPath,
    }), signal);
    const options = globalThis[Symbol.for('iceberg.cli.connection')];
    assert.equal(options.settings.catalogModule, adapterPath);
    assert.equal(options.settings.warehouse, root);
    assert.equal(options.signal, signal);
    assert.equal(typeof options.fileIO.read, 'function');

    const result = await connection.apply('db.table', 'lookup', 'value');
    assert.deepEqual(result, [{ namespace: ['db'], name: 'table' }, 'value']);
    await assert.rejects(
      connection.openTable('db.table'),
      /needs access to table manifests/,
    );
    await connection.close();
    assert.equal(
      globalThis[Symbol.for('iceberg.cli.connection.closed')],
      true,
    );

    const missingConnect = join(root, 'missing-connect.mjs');
    await writeFile(missingConnect, 'export const value = 1;');
    await assert.rejects(
      Connection.open(args({
        config: configPath,
        'catalog-module': missingConnect,
      }), signal),
      /must export connect\(\)/,
    );
    const invalidCatalog = join(root, 'invalid-catalog.mjs');
    await writeFile(invalidCatalog, 'export function connect() { return {}; }');
    await assert.rejects(
      Connection.open(args({
        config: configPath,
        'catalog-module': invalidCatalog,
      }), signal),
      /must return a catalog with loadTable/,
    );
    const invalidFileIO = join(root, 'invalid-file-io.mjs');
    await writeFile(invalidFileIO, 'export default {};');
    await assert.rejects(
      Connection.open(args({
        config: configPath,
        'file-io-module': invalidFileIO,
      }), signal),
      /must default-export an object with read\(\)/,
    );
  },
);

test('passes REST connection options and credentials to the transport', async (t) => {
  const root = await directory(t);
  const configPath = join(root, 'rest-profile.json');
  const fileIOPath = join(root, 'file-io.mjs');
  await writeFile(fileIOPath, `
    export default { read: async () => new Uint8Array() };
  `);
  await writeFile(configPath, JSON.stringify({
    uri: 'https://catalog.invalid',
    tokenEnv: 'ICEBERG_TEST_CLI_TOKEN',
    warehouse: 's3://warehouse/main',
    tableLocation: 's3://warehouse/table',
    allowLocalIO: true,
    properties: { 'custom-property': 'value' },
  }));

  const previousToken = process.env.ICEBERG_TEST_CLI_TOKEN;
  const previousFetch = globalThis.fetch;
  process.env.ICEBERG_TEST_CLI_TOKEN = 'catalog-token';
  const requests = [];
  globalThis.fetch = async (input, init) => {
    requests.push({ url: new URL(input), headers: new Headers(init.headers) });
    return new Response('{}', {
      headers: { 'content-type': 'application/json' },
    });
  };
  t.after(() => {
    if (previousToken === undefined) {
      delete process.env.ICEBERG_TEST_CLI_TOKEN;
    } else {
      process.env.ICEBERG_TEST_CLI_TOKEN = previousToken;
    }
    globalThis.fetch = previousFetch;
  });

  const connection = await Connection.open(args({
    config: configPath,
    'file-io-module': fileIOPath,
  }), new AbortController().signal);

  assert.equal(requests.length, 1);
  assert.equal(requests[0].url.pathname, '/v1/config');
  assert.equal(requests[0].url.searchParams.get('warehouse'),
    's3://warehouse/main');
  assert.equal(
    requests[0].headers.get('authorization'), 'Bearer catalog-token',
  );
  await connection.close();
});

test('opens local table directories and metadata files', async (t) => {
  const root = await directory(t);
  const directoryPath = join(root, 'table.json');
  const table = await LocalTable.create(directoryPath, schema);
  const configPath = join(root, 'empty-config.json');
  await writeFile(configPath, '{}');
  const connection = await Connection.open(
    args({ config: configPath }), new AbortController().signal,
  );

  const fromDirectory = await connection.openTable(directoryPath);
  assert.equal(fromDirectory.metadata.location, table.metadata.location);
  const fromMetadataFile = await connection.openTable(table.metadataLocation);
  assert.equal(fromMetadataFile.metadata.location, table.metadata.location);
});
