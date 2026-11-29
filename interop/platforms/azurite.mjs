// Runs the Azure scenarios (azure.test.mjs, Z1-Z5) against Azurite. It starts
// Azurite with a throwaway account key, creates a container, and, when the
// Java harness classpath exists, starts the Iceberg Java REST emulator with
// its warehouse in Azurite so Z3 has a catalog that vends SAS tokens.
//
//   ICEBERG_AZURITE_BLOB=<azurite>/dist/src/blob/main.js \
//     node interop/platforms/azurite.mjs
//
// Set ICEBERG_DUCKDB_BIN and ICEBERG_CLICKHOUSE_BIN to include Z4 and Z5.
import { spawn } from 'node:child_process';
import { createHmac, randomBytes } from 'node:crypto';
import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { fileURLToPath } from 'node:url';
import { availablePort, startFixture } from '../fixture-process.mjs';
import {
  compileEmulator,
  emulatorUnavailable,
  startEmulator,
} from './emulator/emulator.mjs';

const azurite = process.env.ICEBERG_AZURITE_BLOB;
const account = 'icebergplatform';
const container = 'warehouse';

/** An account SAS signed with the emulator's account key. */
function accountSas(key, permissions, resourceTypes, expiresAt) {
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

async function main() {
  const directory = await mkdtemp(join(tmpdir(), 'iceberg-azurite-'));
  const processes = [];
  try {
    const port = await availablePort();
    const endpoint = `http://127.0.0.1:${port}/${account}`;
    const key = randomBytes(32);
    const sas = accountSas(key, 'rwdlac', 'sco', Date.now() + 3 * 3600_000);
    await startFixture(
      processes,
      process.execPath,
      [
        azurite,
        '--silent',
        '--location',
        join(directory, 'azurite'),
        '--blobHost',
        '127.0.0.1',
        '--blobPort',
        String(port),
        '--disableTelemetry',
      ],
      `${endpoint}?comp=list&${sas}`,
      {
        ...process.env,
        AZURITE_ACCOUNTS: `${account}:${key.toString('base64')}`,
      },
    );
    const created = await fetch(
      `${endpoint}/${container}?restype=container&${sas}`,
      { method: 'PUT' },
    );
    if (created.status !== 201) {
      throw new Error('Could not create the Azurite container');
    }
    const env = {
      ...process.env,
      ICEBERG_AZURE_TEST_ACCOUNT: account,
      ICEBERG_AZURE_TEST_CONTAINER: container,
      ICEBERG_AZURE_TEST_SAS: sas,
      ICEBERG_AZURE_TEST_BLOB_ENDPOINT: endpoint,
      ICEBERG_AZURE_TEST_CONNECTION_STRING:
        `DefaultEndpointsProtocol=http;AccountName=${account};` +
        `AccountKey=${key.toString('base64')};BlobEndpoint=${endpoint};`,
    };
    if (emulatorUnavailable) {
      console.warn(emulatorUnavailable + '; Z3 will be skipped');
    } else {
      const classpath = await compileEmulator(join(directory, 'classes'));
      const catalog = await startEmulator(classpath, {
        azure: { account, container, endpoint, sas },
      });
      processes.push(async () => {
        catalog.child.kill();
      });
      const namespace = await fetch(catalog.uri + '/v1/namespaces', {
        method: 'POST',
        headers: { 'content-type': 'application/json' },
        body: JSON.stringify({ namespace: ['it'], properties: {} }),
      });
      if (!namespace.ok) {
        throw new Error('Could not create the emulated catalog namespace');
      }
      env.ICEBERG_AZURE_TEST_CATALOG_URL = catalog.uri;
      env.ICEBERG_AZURE_TEST_CATALOG_NAMESPACE = 'it';
    }
    const suite = fileURLToPath(new URL('./azure.test.mjs', import.meta.url));
    const child = spawn(
      process.execPath,
      ['--test', '--test-reporter=spec', suite],
      { env, stdio: 'inherit' },
    );
    return await new Promise((resolve) => child.on('close', resolve));
  } finally {
    await Promise.all(processes.map((stop) => stop()));
    await rm(directory, { recursive: true, force: true });
  }
}

if (!azurite) {
  console.error("Set ICEBERG_AZURITE_BLOB to Azurite's dist/src/blob/main.js");
  process.exitCode = 2;
} else {
  process.exitCode = await main();
}
