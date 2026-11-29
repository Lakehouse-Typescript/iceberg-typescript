// Shared helpers for the cross-platform scenarios in this directory. Every
// scenario is opt-in: it skips unless its environment variables are set. See
// docs/platform-scenarios.md for the variables and minimum engine versions.
import assert from 'node:assert/strict';
import { execFile } from 'node:child_process';
import { randomUUID } from 'node:crypto';
import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { basename, join } from 'node:path';
import { setTimeout as delay } from 'node:timers/promises';
import { fileURLToPath } from 'node:url';
import { promisify } from 'node:util';

const run = promisify(execFile);
const maxBuffer = 256 * 1024 * 1024;
const pollTimeoutMs = 10 * 60 * 1000;

export const exactLong = 9_007_199_254_740_993n;
export const delegation = {
  'X-Iceberg-Access-Delegation': 'vended-credentials',
};
export const duckdbBin = process.env.ICEBERG_DUCKDB_BIN;
export const clickhouseBin = process.env.ICEBERG_CLICKHOUSE_BIN;

function camel(key) {
  return key
    .toLowerCase()
    .replace(/_([a-z0-9])/g, (_, letter) => letter.toUpperCase());
}

/**
 * Reads `<prefix>_<gate>` and, once it is set, every required key. Returns
 * undefined when the gate is unset so the suite can skip.
 */
export function sandbox(prefix, gate, required = [], optional = []) {
  const opened = process.env[prefix + '_' + gate];
  if (!opened) {
    return undefined;
  }
  const settings = { [camel(gate)]: opened };
  for (const key of required) {
    const name = prefix + '_' + key;
    const value = process.env[name];
    if (!value) {
      throw new Error(`${name} is required when ${prefix}_${gate} is set`);
    }
    settings[camel(key)] = value;
  }
  for (const key of optional) {
    const value = process.env[prefix + '_' + key];
    if (value) {
      settings[camel(key)] = value;
    }
  }
  return settings;
}

export function uniqueName(label = 'iceberg_ts') {
  return label + '_' + randomUUID().replaceAll('-', '').slice(0, 20);
}

export async function temporaryDirectory(t, label) {
  const directory = await mkdtemp(join(tmpdir(), label + '-'));
  t.after(() => rm(directory, { recursive: true, force: true }));
  return directory;
}

export function compareValues(left, right) {
  if (left < right) {
    return -1;
  }
  return left > right ? 1 : 0;
}

/** Collects one column of a scan, sorted. */
export async function column(rows, name = 'id') {
  const collected = [];
  for await (const row of rows) {
    collected.push(row[name]);
  }
  return collected.sort(compareValues);
}

/** Collects whole rows of a scan, sorted by `id`. */
export async function rowsById(rows) {
  const collected = await Array.fromAsync(rows);
  return collected.sort((left, right) => compareValues(left.id, right.id));
}

/** Engines return 64-bit integers as text; compare them as bigints. */
export function longs(rows, name = 'id') {
  return rows.map((row) => BigInt(row[name])).sort(compareValues);
}

/** Resolves `_file` and `_pos` for the rows a scan returns. */
export async function positions(rows) {
  const found = [];
  for await (const row of rows) {
    found.push({ path: row._file, position: row._pos });
  }
  return found;
}

export function localPath(location) {
  return location.startsWith('file:') ? fileURLToPath(location) : location;
}

export function sqlString(value) {
  return "'" + String(value).replaceAll("'", "''") + "'";
}

/** Expects temporary storage credentials whose keys start with a prefix. */
export function assertVendedPrefix(table, prefix) {
  const configs = [
    table.config,
    ...table.storageCredentials.map((credential) => credential.config),
  ];
  assert.ok(
    configs.some((config) =>
      Object.entries(config).some(
        ([key, value]) => key.startsWith(prefix) && value.length > 0,
      ),
    ),
    'Expected temporary storage credentials starting with ' + prefix,
  );
}

function redact(text, secrets) {
  let result = String(text ?? '');
  for (const secret of secrets) {
    if (secret) {
      result = result.replaceAll(secret, '<redacted>');
    }
  }
  return result;
}

/** Runs a CLI with the script on stdin so secrets stay out of argv. */
async function runScript(command, args, script, secrets, options = {}) {
  const pending = run(command, args, {
    maxBuffer,
    timeout: 600_000,
    ...options,
  });
  pending.child.stdin.end(script);
  try {
    return (await pending).stdout;
  } catch (error) {
    const detail = redact(error.stderr || error.message, secrets);
    throw new Error(basename(command) + ' failed: ' + detail.slice(0, 4000));
  }
}

/**
 * Runs setup statements silently, then returns the final query's rows. The
 * iceberg extension is always loaded.
 */
export async function duckdb(query, setup = [], secrets = []) {
  assert.ok(duckdbBin, 'ICEBERG_DUCKDB_BIN is not set');
  const script = [
    '.bail on',
    '.output /dev/null',
    'INSTALL iceberg;',
    'LOAD iceberg;',
    ...setup.map((statement) => statement + ';'),
    '.output',
    '.mode json',
    query + ';',
    '',
  ].join('\n');
  // DuckDB 2 switches to a JSON "agent mode" when it detects a coding agent.
  const env = { ...process.env };
  delete env.AI_AGENT;
  delete env.CLAUDECODE;
  const output = await runScript(duckdbBin, [], script, secrets, { env });
  const text = output.trim();
  return text ? JSON.parse(text) : [];
}

/**
 * Runs statements in `clickhouse local`. The final query's rows come back as
 * JSONEachRow unless `format` is null, for example with INTO OUTFILE.
 */
export async function clickhouse(query, options = {}) {
  assert.ok(clickhouseBin, 'ICEBERG_CLICKHOUSE_BIN is not set');
  const { setup = [], secrets = [], format = 'JSONEachRow' } = options;
  const local = basename(clickhouseBin).includes('local') ? [] : ['local'];
  const last = format ? query + ' FORMAT ' + format : query;
  const script = [...setup, last].map((part) => part + ';\n').join('');
  const directory = await mkdtemp(join(tmpdir(), 'iceberg-clickhouse-'));
  const args = [...local, '--path', directory, '--multiquery'];
  let text;
  try {
    // Local data lives below the working directory. Catalog metadata is
    // isolated so later calls always attach with a fresh session.
    text = await runScript(clickhouseBin, args, script, secrets, { cwd: '/' });
  } finally {
    await rm(directory, { recursive: true, force: true });
  }
  return text
    .split('\n')
    .filter((line) => line.trim())
    .map((line) => JSON.parse(line));
}

async function readJson(response, label, secrets) {
  const text = await response.text();
  if (!response.ok) {
    throw new Error(
      `${label} returned ${response.status}: ` +
        redact(text, secrets).slice(0, 2000),
    );
  }
  return text ? JSON.parse(text) : {};
}

let awsSigning;

function loadAwsSigning() {
  awsSigning ??= Promise.all([
    import('@smithy/signature-v4'),
    import('@smithy/hash-node'),
    import('@smithy/protocol-http'),
    import('@aws-sdk/credential-provider-node'),
  ]).then(([signature, hash, http, provider]) => ({
    SignatureV4: signature.SignatureV4,
    Hash: hash.Hash,
    HttpRequest: http.HttpRequest,
    credentials: provider.defaultProvider(),
  }));
  return awsSigning;
}

/** Calls an AWS JSON 1.1 API with SigV4 and the default credential chain. */
export async function awsJson(region, service, target, action, body) {
  const { SignatureV4, Hash, HttpRequest, credentials } =
    await loadAwsSigning();
  const hostname = `${service}.${region}.amazonaws.com`;
  const payload = JSON.stringify(body);
  const request = new HttpRequest({
    protocol: 'https:',
    hostname,
    method: 'POST',
    path: '/',
    body: payload,
    headers: {
      host: hostname,
      'content-type': 'application/x-amz-json-1.1',
      'x-amz-target': target + '.' + action,
    },
  });
  const signer = new SignatureV4({
    service,
    region,
    credentials,
    sha256: Hash.bind(null, 'sha256'),
  });
  const headers = new Headers((await signer.sign(request)).headers);
  headers.delete('host');
  const response = await fetch(`https://${hostname}/`, {
    method: 'POST',
    headers,
    body: payload,
  });
  return readJson(response, `${service} ${action}`, []);
}

/** Runs an Athena query against the Glue catalog and returns its rows. */
export async function athena(settings, query, { rows = true } = {}) {
  const call = (action, body) =>
    awsJson(settings.region, 'athena', 'AmazonAthena', action, body);
  const started = await call('StartQueryExecution', {
    QueryString: query,
    ClientRequestToken: randomUUID(),
    WorkGroup: settings.athenaWorkgroup ?? 'primary',
    QueryExecutionContext: {
      Catalog: 'AwsDataCatalog',
      Database: settings.namespace,
    },
    ...(settings.athenaOutput && {
      ResultConfiguration: { OutputLocation: settings.athenaOutput },
    }),
  });
  const id = started.QueryExecutionId;
  const deadline = Date.now() + pollTimeoutMs;
  for (;;) {
    const { QueryExecution: queryExecution } = await call('GetQueryExecution', {
      QueryExecutionId: id,
    });
    const { State: state, StateChangeReason: stateChangeReason } =
      queryExecution.Status;
    if (state === 'SUCCEEDED') {
      break;
    }
    if (state === 'FAILED' || state === 'CANCELLED') {
      throw new Error(`Athena query ${state}: ${stateChangeReason ?? ''}`);
    }
    if (Date.now() > deadline) {
      throw new Error('Athena query timed out');
    }
    await delay(1000);
  }
  if (!rows) {
    return [];
  }
  const result = [];
  let names;
  let token;
  do {
    const page = await call('GetQueryResults', {
      QueryExecutionId: id,
      ...(token && { NextToken: token }),
    });
    names ??= page.ResultSet.ResultSetMetadata.ColumnInfo.map(
      (info) => info.Name,
    );
    for (const row of page.ResultSet.Rows) {
      const cells = row.Data.map((cell) => cell.VarCharValue ?? null);
      result.push(
        Object.fromEntries(names.map((name, index) => [name, cells[index]])),
      );
    }
    token = page.NextToken;
  } while (token);
  // Athena repeats the column names as the first row of a SELECT result.
  if (result[0] && names.every((name) => result[0][name] === name)) {
    result.shift();
  }
  return result;
}

/** Runs a BigQuery standard SQL query and returns rows keyed by column. */
export async function bigQuery(settings, query) {
  const base =
    'https://bigquery.googleapis.com/bigquery/v2/projects/' +
    encodeURIComponent(settings.project);
  const headers = {
    authorization: 'Bearer ' + settings.token,
    'content-type': 'application/json',
  };
  const secrets = [settings.token];
  let page = await readJson(
    await fetch(base + '/queries', {
      method: 'POST',
      headers,
      body: JSON.stringify({
        query,
        useLegacySql: false,
        timeoutMs: 60_000,
        ...(settings.bigqueryLocation && {
          location: settings.bigqueryLocation,
        }),
      }),
    }),
    'BigQuery query',
    secrets,
  );
  const { jobId, location } = page.jobReference;
  const deadline = Date.now() + pollTimeoutMs;
  const rows = [];
  for (;;) {
    if (page.jobComplete) {
      const names = (page.schema?.fields ?? []).map((field) => field.name);
      for (const row of page.rows ?? []) {
        rows.push(
          Object.fromEntries(
            names.map((name, index) => [name, row.f[index].v]),
          ),
        );
      }
      if (!page.pageToken) {
        return rows;
      }
    } else if (Date.now() > deadline) {
      throw new Error('BigQuery query timed out');
    }
    const search = new URLSearchParams({ timeoutMs: '60000' });
    if (location) {
      search.set('location', location);
    }
    if (page.jobComplete) {
      search.set('pageToken', page.pageToken);
    }
    page = await readJson(
      await fetch(`${base}/queries/${encodeURIComponent(jobId)}?${search}`, {
        headers,
      }),
      'BigQuery results',
      secrets,
    );
  }
}

/** Runs a statement on a Databricks SQL warehouse and returns its rows. */
export async function databricksSql(settings, statement) {
  const headers = {
    authorization: 'Bearer ' + settings.token,
    'content-type': 'application/json',
  };
  const secrets = [settings.token];
  const endpoint = new URL('/api/2.0/sql/statements', settings.url);
  let body = await readJson(
    await fetch(endpoint, {
      method: 'POST',
      headers,
      body: JSON.stringify({
        statement,
        warehouse_id: settings.sqlWarehouse,
        wait_timeout: '50s',
        on_wait_timeout: 'CONTINUE',
        disposition: 'INLINE',
        format: 'JSON_ARRAY',
      }),
    }),
    'Databricks SQL',
    secrets,
  );
  const status = new URL(
    '/api/2.0/sql/statements/' + encodeURIComponent(body.statement_id),
    settings.url,
  );
  const deadline = Date.now() + pollTimeoutMs;
  while (['PENDING', 'RUNNING'].includes(body.status.state)) {
    if (Date.now() > deadline) {
      throw new Error('Databricks SQL statement timed out');
    }
    await delay(2000);
    body = await readJson(
      await fetch(status, { headers }),
      'Databricks SQL',
      secrets,
    );
  }
  if (body.status.state !== 'SUCCEEDED') {
    throw new Error(
      `Databricks SQL ${body.status.state}: ` +
        (body.status.error?.message ?? ''),
    );
  }
  const names = (body.manifest?.schema?.columns ?? []).map((c) => c.name);
  const rows = [];
  let chunk = body.result;
  while (chunk) {
    for (const values of chunk.data_array ?? []) {
      rows.push(
        Object.fromEntries(names.map((name, index) => [name, values[index]])),
      );
    }
    chunk = chunk.next_chunk_internal_link
      ? await readJson(
          await fetch(new URL(chunk.next_chunk_internal_link, settings.url), {
            headers,
          }),
          'Databricks SQL',
          secrets,
        )
      : undefined;
  }
  return rows;
}
