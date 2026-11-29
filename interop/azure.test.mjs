import assert from 'node:assert/strict';
import { execFile } from 'node:child_process';
import { createHash, createHmac, randomBytes } from 'node:crypto';
import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { test } from 'node:test';
import { fileURLToPath, pathToFileURL } from 'node:url';
import { promisify } from 'node:util';
import {
  IcebergTable,
  RestCatalog,
  createMetadata,
  stringifyIcebergJson,
} from '../dist/index.js';
import { createAzureFileIO } from '../dist/entrypoints/azure.js';
import { availablePort, startFixture } from './fixture-process.mjs';

const catalogJar = process.env.ICEBERG_REST_FIXTURE_JAR;
const emulator = process.env.ICEBERG_AZURITE_BLOB;
const java = process.env.JAVA_HOME
  ? join(process.env.JAVA_HOME, 'bin/java')
  : 'java';
const run = promisify(execFile);
const verifyAzureFiles = fileURLToPath(
  new URL('./azure-fixture/VerifyAzureFiles.java', import.meta.url),
);
const account = 'icebergfixture';
const host = account + '.dfs.core.windows.net';
const root = 'abfss://warehouse@' + host;
const schema = {
  type: 'struct',
  'schema-id': 0,
  fields: [{ id: 1, name: 'id', type: 'long', required: true }],
};

function fixtureSas(key, permissions, resourceTypes, expiresAt) {
  const version = '2024-11-04';
  const expiry = new Date(expiresAt).toISOString().replace(/\.\d+Z$/, 'Z');
  const stringToSign = [
    account,
    permissions,
    'b',
    resourceTypes,
    '',
    expiry,
    '',
    '',
    version,
    '',
    '',
  ].join('\n');
  const sig = createHmac('sha256', key).update(stringToSign).digest('base64');
  return new URLSearchParams({
    sv: version,
    ss: 'b',
    srt: resourceTypes,
    sp: permissions,
    se: expiry,
    sig,
  }).toString();
}

test(
  'plans v1, v2 and v3 Azure data files with Java and scans them using its vended SAS',
  { skip: !catalogJar || !emulator },
  async (t) => {
    const dir = await mkdtemp(join(tmpdir(), 'iceberg-azure-reference-'));
    const processes = [];
    t.after(async () => {
      await Promise.all(processes.map((stop) => stop()));
      await rm(dir, { recursive: true, force: true });
    });
    const storagePort = await availablePort();
    const endpoint = 'http://127.0.0.1:' + storagePort + '/' + account;
    const key = randomBytes(32);
    const expiry = Date.now() + 3600_000;
    const bootstrap = fixtureSas(key, 'wlc', 'sc', expiry);
    const sas = fixtureSas(key, 'rwdc', 'o', expiry);
    await startFixture(
      processes,
      process.execPath,
      [
        emulator,
        '--silent',
        '--location',
        dir,
        '--blobHost',
        '127.0.0.1',
        '--blobPort',
        String(storagePort),
        '--disableTelemetry',
      ],
      endpoint + '?comp=list&' + bootstrap,
      {
        ...process.env,
        AZURITE_ACCOUNTS: account + ':' + key.toString('base64'),
      },
    );
    const created = await fetch(
      endpoint + '/warehouse?restype=container&' + bootstrap,
      { method: 'PUT' },
    );
    assert.equal(created.status, 201, await created.text());

    const endpoints = { [host]: endpoint };
    const io = createAzureFileIO({ endpoints, credentials: { sasToken: sas } });
    const location = root + '/immutable/café%2F.avro';
    await io.write(location, Uint8Array.of(1, 2, 3, 4));
    await assert.rejects(io.write(location, Uint8Array.of(9)), (error) =>
      [409, 412].includes(error.status),
    );
    assert.deepEqual(await io.readRange(location, 1n, 2), Buffer.from([2, 3]));
    assert.equal(await io.size(location), 4n);
    await io.delete(location);
    await io.delete(location);

    const stagedIO = createAzureFileIO({
      endpoints,
      credentials: { sasToken: sas },
      blockUpload: { blockSizeBytes: 256 * 1024 },
    });
    const stagedLocation = root + '/external/blocks';
    const staged = await stagedIO.createWriter(stagedLocation);
    const block = Buffer.alloc(256 * 1024, 8);
    await staged.append(block);
    await staged.append(Uint8Array.of(13, 21));
    await assert.rejects(
      io.size(stagedLocation),
      (error) => error.status === 404,
    );
    await staged.finish();
    assert.equal(await io.size(stagedLocation), BigInt(block.length + 2));
    assert.deepEqual(
      await io.readRange(stagedLocation, BigInt(block.length - 1), 3),
      Buffer.of(8, 13, 21),
    );
    const competing = await stagedIO.createWriter(stagedLocation);
    await competing.append(Buffer.alloc(block.length, 3));
    await assert.rejects(competing.finish(), (error) =>
      [409, 412].includes(error.status),
    );
    await competing.abort();
    assert.deepEqual(
      await io.readRange(stagedLocation, BigInt(block.length - 1), 3),
      Buffer.of(8, 13, 21),
    );
    await staged.abort();
    await assert.rejects(
      io.size(stagedLocation),
      (error) => error.status === 404,
    );

    const metadataFile = root + '/external/metadata/v1.metadata.json';
    await io.write(
      metadataFile,
      Buffer.from(
        stringifyIcebergJson(
          createMetadata(root + '/external', schema, { formatVersion: 3 }),
        ),
      ),
    );
    const reopened = await IcebergTable.fromMetadata(metadataFile, io);
    assert.equal(reopened.metadata['format-version'], 3);

    const catalogPort = await availablePort();
    const catalogEndpoint = 'http://127.0.0.1:' + catalogPort;
    await startFixture(
      processes,
      java,
      ['-Dorg.slf4j.simpleLogger.defaultLogLevel=warn', '-jar', catalogJar],
      catalogEndpoint + '/v1/config',
      {
        ...process.env,
        CATALOG_REST_PORT: String(catalogPort),
        CATALOG_WAREHOUSE: pathToFileURL(join(dir, 'warehouse')).href,
        CATALOG_URI: 'jdbc:sqlite:' + join(dir, 'catalog.db'),
        CATALOG_INCLUDE__CREDENTIALS: 'true',
        CATALOG_ADLS_SAS__TOKEN_ICEBERGFIXTURE: sas,
        CATALOG_ADLS_SAS__TOKEN__EXPIRES__AT__MS_ICEBERGFIXTURE: String(expiry),
      },
    );
    const catalog = await RestCatalog.connect(catalogEndpoint, {
      // The fixture keeps table metadata in its local warehouse.
      allowLocalFileIO: true,
      azure: { endpoints },
    });
    const namespace = ['azure_interop'];
    await catalog.createNamespace(namespace);
    const fileChecksums = [];
    for (const version of [1, 2, 3]) {
      const name = 'events_v' + version;
      const id = { namespace, name };
      const target = root + '/table-data/' + name;
      await catalog.createTable(id, {
        schema,
        properties: {
          'format-version': String(version),
          'write.data.path': target,
        },
      });
      assert.equal(
        (await catalog.loadTableMetadata(id))
          .config['adls.sas-token.' + account],
        sas,
      );
      await catalog.append(id, [{ id: 1n }], { format: 'avro' });
      await catalog.append(id, [{ id: 9_007_199_254_740_993n }], {
        format: 'parquet',
      });
      const plan = await catalog.planTableScan(id);
      assert.equal(plan.tasks.length, 2);
      assert.ok(
        plan.tasks.every((task) => task.file.path.startsWith(target + '/')),
      );
      assert.ok(
        plan.storageCredentials.some(
          (item) =>
            item.prefix === 'adls' &&
            item.config['adls.sas-token.' + account] === sas,
        ),
      );
      for (const task of plan.tasks) {
        const bytes = await io.read(task.file.path);
        fileChecksums.push(
          task.file.path,
          createHash('sha256').update(bytes).digest('hex'),
        );
      }
      const expected = [1n, 9_007_199_254_740_993n];
      for (const planning of ['client', 'server']) {
        const rows = await Array.fromAsync(
          catalog.scan(id, { columns: ['id'], planning }),
        );
        assert.deepEqual(rows.map((row) => row.id).sort(), expected);
      }
    }
    await run(
      java,
      [
        '-Dorg.slf4j.simpleLogger.defaultLogLevel=warn',
        '-cp',
        catalogJar,
        verifyAzureFiles,
        host,
        endpoint,
        ...fileChecksums,
      ],
      {
        env: { ...process.env, AZURE_FIXTURE_SAS: sas },
        timeout: 30_000,
      },
    );
  },
);
