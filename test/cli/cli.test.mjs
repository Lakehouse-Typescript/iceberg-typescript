import assert from 'node:assert/strict';
import { execFile, spawn } from 'node:child_process';
import { on, once } from 'node:events';
import { mkdtemp, readFile, rm, stat, writeFile } from 'node:fs/promises';
import { createServer } from 'node:http';
import { tmpdir } from 'node:os';
import { dirname, join } from 'node:path';
import { test } from 'node:test';
import { fileURLToPath, pathToFileURL } from 'node:url';
import { promisify } from 'node:util';
import { tableFromIPC } from 'apache-arrow';
import { stringifyIcebergJson } from '../../dist/index.js';
import { decodeV4Manifest, encodeV4Manifest }
  from '../../dist/manifests/v4/codec.js';
import { LocalTable } from '../../dist/entrypoints/table.js';

const execute = promisify(execFile);
const executable = fileURLToPath(
  new URL('../../dist/cli.js', import.meta.url),
);

const schema = {
  type: 'struct',
  'schema-id': 0,
  fields: [
    { id: 1, name: 'id', type: 'long', required: true },
    { id: 2, name: 'value', type: 'string', required: false },
  ],
};

async function fixture(t) {
  const directory = await mkdtemp(join(tmpdir(), 'iceberg-cli-'));
  t.after(() => rm(directory, { force: true, recursive: true }));
  const definition = join(directory, 'schema.json');
  await writeFile(definition, JSON.stringify(schema));
  return { directory, definition, table: join(directory, 'table') };
}

function cliArgs(entry, ...args) {
  const flags = process.versions.deno
    ? ['run', '-A', '--no-lock', '--node-modules-dir=manual']
    : [];
  return [...flags, entry, ...args];
}

async function cli(...args) {
  const { stdout } = await execute(
    process.execPath, cliArgs(executable, ...args),
  );
  return stdout;
}

async function json(...args) {
  return JSON.parse(await cli(...args, '--json'));
}

async function cliInput(input, ...args) {
  const child = spawn(process.execPath, cliArgs(executable, ...args));
  const chunks = [];
  const errors = [];
  child.stdout.on('data', (chunk) => chunks.push(chunk));
  child.stderr.on('data', (chunk) => errors.push(chunk));
  child.stdin.end(input);
  const code = await new Promise((resolve, reject) => {
    child.once('close', resolve);
    child.once('error', reject);
  });
  assert.equal(code, 0, Buffer.concat(errors).toString());
  return Buffer.concat(chunks);
}

test('CLI row verification detects a damaged data file', async (t) => {
  const { table } = await fixture(t);
  const empty = await LocalTable.create(table, schema);
  const written = await empty.append([{ id: 1n }], { format: 'parquet' });
  const [{ file }] = await written.planFiles();
  const bytes = Buffer.alloc(Number(file.fileSize));
  await writeFile(fileURLToPath(file.path), bytes);

  const result = await json('validate', table);
  assert.equal(result.valid, true);
  assert.equal(result.validation, 'planning');
  assert.equal(result.dataFiles, 1);
  await assert.rejects(json('validate', table, '--verify-rows'), {
    code: 1,
    stderr: /\[CORRUPT_DATA\].*Parquet/,
  });
});

test('CLI row verification checks v4 leaves pruned by root counts', async (t) => {
  const { table } = await fixture(t);
  const empty = await LocalTable.create(table, schema, { formatVersion: 4 });
  const written = await empty.append([{ id: 1n }]);
  const path = new URL(written.metadata.snapshots.at(-1)['root-manifest']);
  const root = await decodeV4Manifest(await readFile(path));
  const [leaf] = root.files;

  const expected = { code: 1, stderr: /Leaf manifest status counts/ };
  const info = leaf.manifestInfo;
  await writeFile(path, encodeV4Manifest([{
    ...leaf,
    manifestInfo: { ...info, addedRowsCount: info.addedRowsCount + 1n },
  }], root));
  await assert.rejects(json('validate', table), expected);

  await writeFile(path, encodeV4Manifest([{
    ...leaf,
    manifestInfo: {
      ...info,
      addedFilesCount: 0,
      addedRowsCount: 0n,
      deletedFilesCount: info.addedFilesCount,
      deletedRowsCount: info.addedRowsCount,
    },
  }], root));
  assert.equal((await json('validate', table)).dataFiles, 0);
  await assert.rejects(json('validate', table, '--verify-rows'), expected);
});

test('CLI publishes and inspects a native v4 table and its historical rows', async (t) => {
  const { table, definition, directory } = await fixture(t);
  const created = await json(
    'create',
    table,
    '--input',
    definition,
    '--format-version',
    '4',
  );
  assert.equal(created.formatVersion, 4);
  await cliInput(
    '{"id":9007199254740993,"value":"old"}\n{"id":2,"value":"keep"}\n',
    'append',
    table,
    '--input=-',
    '--input-format',
    'ndjson',
  );
  const original = await json('info', table);
  const snapshot = original.snapshot['snapshot-id'];
  const where = '{"op":"eq","column":"id","value":9007199254740993}';
  const patch = join(directory, 'patch.json');
  await writeFile(patch, '{"value":"new"}');
  await json(
    'update-where',
    table,
    '--where',
    where,
    '--input',
    patch,
    '--column-files',
  );
  assert.deepEqual(await json('scan', table, '--where', where), [
    { id: '9007199254740993', value: 'new' },
  ]);
  assert.deepEqual(
    await json('scan', table, '--snapshot', snapshot, '--where', where),
    [{ id: '9007199254740993', value: 'old' }],
  );
  const files = await json('files', table);
  assert.equal(files[0].file.columnFiles.length, 1);
  const diff = await json(
    'diff',
    table,
    snapshot,
    (await json('info', table)).snapshot['snapshot-id'],
  );
  assert.equal(diff.modifiedDataFiles.length, 1);
  const verified = await json('validate', table, '--verify-rows');
  assert.equal(verified.rows, '2');
  assert.equal(verified.dataFiles, files.length);
  const options = join(directory, 'limited.json');
  await writeFile(options, '{"limit":1}');
  await assert.rejects(
    json('validate', table, '--verify-rows', '--options', options),
    /verify-rows cannot be combined with the limit option/,
  );
  for (const command of ['scan', 'count', 'arrow', 'files']) {
    await assert.rejects(
      cli(command, table, '--planning', 'server'),
      /planning mode requires a REST catalog/,
    );
  }
  await assert.rejects(
    cli('info', table, '--catalog', 'missing'),
    /requires a config with named catalogs/,
  );
  assert.equal(await json('count', table, '--where', where), '1');
  const arrow = await cliInput('', 'arrow', table, '--limit', '1');
  assert.equal(tableFromIPC(arrow).numRows, 1);
  await json(
    'set-ref', table, 'before', snapshot, '--type', 'tag',
    '--max-ref-age-ms', '86400000',
  );
  assert.equal(
    (await json('metadata', table)).refs.before['max-ref-age-ms'], '86400000',
  );
  await assert.rejects(
    json('set-ref', table, 'before', snapshot, '--type', 'tag',
      '--min-snapshots-to-keep', '2'),
    /only to branches/,
  );
  const refs = await json('refs', table);
  assert.equal(
    refs.find(({ name }) => name === 'before').snapshot_id,
    snapshot,
  );
  assert.equal((await json('clean-orphan-files', table)).deleted.length, 0);
  assert.equal((await json('scan', original.metadataLocation)).length, 2);
  await assert.rejects(cli('count', table, '--limit', '1'), /does not apply/);
});

test('CLI loads SQLite profiles and manages catalog registrations', async (t) => {
  const { directory, definition } = await fixture(t);
  const config = join(directory, 'profiles.json');
  await writeFile(
    config,
    JSON.stringify({
      defaultCatalog: 'local',
      catalogs: {
        local: {
          database: join(directory, 'catalog.db'),
          warehouse: directory,
        },
      },
    }),
  );
  const run = (...args) => json(...args, '--config', config);
  await run('create-namespace', 'db');
  await run('create', 'db.table', '--input', definition);
  assert.deepEqual(await run('list-tables', 'db'), [
    { namespace: ['db'], name: 'table' },
  ]);
  const settings = join(directory, 'create-options.json');
  const custom = join(directory, 'custom');
  await writeFile(settings, JSON.stringify({ location: custom }));
  const created = await run(
    'create', 'db.second', '--input', definition, '--options', settings,
  );
  assert.equal(dirname(fileURLToPath(created.metadataLocation)),
    join(custom, 'metadata'));
  const batch = join(directory, 'batch.json');
  await writeFile(batch, JSON.stringify(
    ['db.table', 'db.second'].map((table) => ({
      table, steps: [{ operation: 'append', args: [[{ id: 10 }]] }],
    })),
  ));
  assert.equal((await run('transaction', '--input', batch)).length, 2);
  assert.equal(await run('count', 'db.table'), '1');
  assert.equal(await run('count', 'db.second'), '1');
  await run('rename-table', 'db.table', 'db.next');
  assert.equal(await run('table-exists', 'db.next'), true);
  await assert.rejects(run('drop-table', 'db.next'), /Pass --yes/);
  await run('drop-table', 'db.next', '--yes');
  assert.equal(await run('table-exists', 'db.next'), false);
});

test('CLI manages SQL function overloads by signature', async (t) => {
  const { directory } = await fixture(t);
  const run = (...args) => json(
    ...args, '--sqlite', join(directory, 'catalog.db'),
    '--warehouse', directory,
  );
  const definitions = join(directory, 'definitions.json');
  const implementation = join(directory, 'implementation.json');
  const body = (sql) => ({
    representations: [{ type: 'sql', dialect: 'spark', sql }],
  });
  await writeFile(definitions, JSON.stringify(['int', 'long'].map((type) => ({
    parameters: [{ name: 'x', type }], returnType: type, ...body('x + 1'),
  }))));
  await writeFile(implementation, JSON.stringify(body('x + 2')));
  await run('create-function', 'db.score', '--input', definitions);
  const { metadata } = await run(
    'replace-function', 'db.score', 'int', '--input', implementation,
  );
  assert.deepEqual(metadata.definitions.map((definition) => [
    definition['definition-id'], definition['current-version-id'],
  ]), [['int', 2], ['long', 1]]);
  await assert.rejects(
    run('rollback-function', 'db.score', 'int', '1e0'),
    /positive 32-bit integer/,
  );
  await run('rollback-function', 'db.score', 'int', '1');
  const loaded = await run('function-info', 'db.score');
  assert.deepEqual(loaded.metadata.definitions.map((definition) =>
    definition['current-version-id']), [1, 1]);
});

test('CLI scans a REST table and inspects catalog namespaces', async (t) => {
  const { table, directory } = await fixture(t);
  const empty = await LocalTable.create(table, schema, { formatVersion: 4 });
  const populated = await empty.append([{ id: 17n, value: 'remote' }]);
  const updated = await populated.append([{ id: 18n }]);
  let tableLoads = 0;
  let simulateConcurrentCommit = false;
  let serverPlanning = false;
  let plannedSnapshot;
  const [task] = await populated.planFiles();
  const server = createServer(async (request, response) => {
    let body;
    const path = new URL(request.url, 'http://localhost').pathname;
    if (path === '/v1/config') {
      body = serverPlanning ? {
        endpoints: [
          'GET /v1/{prefix}/namespaces/{namespace}/tables/{table}',
          'POST /v1/{prefix}/namespaces/{namespace}/tables/{table}/plan',
        ],
      } : {};
    } else if (path === '/v1/namespaces') {
      body = { namespaces: [['db']] };
    } else if (path === '/v1/namespaces/db/tables/table') {
      const current = simulateConcurrentCommit && tableLoads++ > 0
        ? updated
        : populated;
      body = {
        metadata: current.metadata,
        'metadata-location': current.metadataLocation,
        ...(serverPlanning && { config: {
          'scan-planning-mode': 'server',
          'scan-planning-v4-column-files': 'true',
        } }),
      };
    } else if (path === '/v1/namespaces/db/tables/table/plan') {
      const chunks = [];
      for await (const chunk of request) {
        chunks.push(chunk);
      }
      plannedSnapshot = Buffer.concat(chunks).toString();
      body = {
        status: 'completed',
        'file-scan-tasks': [{
          'data-sequence-number': task.dataSequenceNumber,
          'data-file': {
            content: 'data',
            'file-path': task.file.path,
            'file-format': task.file.format,
            'file-size-in-bytes': task.file.fileSize,
            'record-count': task.file.recordCount,
            'spec-id': task.specId,
            partition: [],
            'first-row-id': task.file.firstRowId,
            'column-files': [],
          },
        }],
      };
    } else {
      response.statusCode = 404;
      body = { error: { code: 404, type: 'NotFound', message: 'Missing' } };
    }
    response.setHeader('content-type', 'application/json');
    response.end(stringifyIcebergJson(body));
  });
  await new Promise((resolve) => server.listen(0, '127.0.0.1', resolve));
  t.after(() => server.close());
  const uri = `http://127.0.0.1:${server.address().port}`;
  const run = (...args) => json(...args, '--rest', uri, '--allow-local-io');
  assert.deepEqual(await run('list-namespaces'), [['db']]);
  assert.deepEqual(await run('scan', 'db.table'), [
    { id: '17', value: 'remote' },
  ]);
  assert.equal((await run('files', 'db.table')).length, 1);
  for (const command of ['plan-expiration', 'expire-snapshots']) {
    const plan = await run(command, 'db.table');
    assert.deepEqual(plan, {
      snapshotIds: [], refNames: [],
      cleanupLevel: 'none', cleanExpiredMetadata: false,
    });
  }
  const plan = await run(
    'expire-snapshots', 'db.table', '--clean-expired-metadata',
  );
  assert.match(plan.applyRequires, /metadata location guard/);
  assert.equal(plan.cleanExpiredMetadata, true);
  const options = join(directory, 'cleanup.json');
  await writeFile(options, '{"cleanupLevel":"all"}');
  for (const flags of [[], ['--apply']]) {
    await assert.rejects(
      run('expire-snapshots', 'db.table', '--options', options, ...flags),
      /Physical snapshot cleanup requires a local or SQL catalog table/,
    );
  }
  simulateConcurrentCommit = true;
  assert.deepEqual(await run('validate', 'db.table'), {
    valid: true,
    validation: 'planning',
    metadataLocation: populated.metadataLocation,
    dataFiles: 1,
  });
  assert.equal(tableLoads, 1);
  tableLoads = 0;
  assert.deepEqual(await run('validate', 'db.table', '--verify-rows'), {
    valid: true,
    validation: 'rows',
    metadataLocation: populated.metadataLocation,
    dataFiles: 1,
    rows: '1',
  });
  tableLoads = 0;
  serverPlanning = true;
  assert.deepEqual(await run('validate', 'db.table'), {
    valid: true,
    validation: 'planning',
    metadataLocation: populated.metadataLocation,
    dataFiles: 1,
  });
  assert.equal(tableLoads, 1);
  assert.match(plannedSnapshot,
    new RegExp(`"snapshot-id":${populated.metadata['current-snapshot-id']}`));
});

test('CLI stages multiple steps and rolls back failed transactions', async (t) => {
  const { table, definition, directory } = await fixture(t);
  const plan = join(directory, 'steps.json');
  await json('create', table, '--input', definition);
  await writeFile(
    plan,
    JSON.stringify([
      { operation: 'append', args: [[{ id: 1 }]] },
      { operation: 'append', args: [[{ id: 2 }]] },
      { operation: 'updateProperties', args: [{ owner: 'events' }] },
    ]),
  );
  await json('transaction', table, '--input', plan);
  const before = await json('info', table);
  assert.equal(before.properties.owner, 'events');
  assert.equal(await json('count', table), '2');
  await writeFile(
    plan,
    JSON.stringify([
      { operation: 'append', args: [[{ id: 3 }]] },
      { operation: 'append', args: [[{ value: 'missing id' }]] },
    ]),
  );
  await assert.rejects(
    json('transaction', table, '--input', plan),
    /missing/i,
  );
  assert.equal(
    (await json('info', table)).metadataLocation,
    before.metadataLocation,
  );
  assert.equal(await json('count', table), '2');
});

test('CLI uses the current schema for branches and the historical schema for snapshots and tags', async (t) => {
  const { table, definition } = await fixture(t);
  const empty = await LocalTable.create(table, schema);
  const populated = await empty.append([{ id: 1n }]);
  const snapshot = populated.metadata['current-snapshot-id'].toString();
  const time = populated.metadata.snapshots[0]['timestamp-ms'].toString();
  await json('set-ref', table, 'branch', snapshot, '--type', 'branch');
  await json('set-ref', table, 'tag', snapshot, '--type', 'tag');
  await writeFile(definition, JSON.stringify({
    ...schema,
    fields: [...schema.fields, {
      id: 3, name: 'added', type: 'string', required: false,
    }],
  }));
  await json('update-schema', table, '--input', definition);

  const names = (fields) => fields.map(({ name }) => name);
  const current = ['id', 'value', 'added'];
  assert.deepEqual(names((await json('schema', table)).fields), current);
  assert.deepEqual(names(await json('columns', table)), current);
  const info = await json('info', table);
  assert.deepEqual(names(info.schema.fields), current);
  assert.equal(info.snapshot['snapshot-id'], snapshot);
  for (const ref of ['main', 'branch']) {
    const result = await json('schema', table, '--ref', ref);
    assert.deepEqual(names(result.fields), current);
  }
  for (const selection of [
    ['--snapshot', snapshot], ['--as-of', time], ['--ref', 'tag'],
  ]) {
    const result = await json('schema', table, ...selection);
    assert.deepEqual(names(result.fields), ['id', 'value']);
  }
});

test('CLI lossless JSON and NDJSON scan output can be appended', async (t) => {
  const { table, definition, directory } = await fixture(t);
  const empty = await LocalTable.create(table, schema);
  const row = { id: -(1n << 63n), value: '9007199254740993' };
  await empty.append([row]);
  const scanned = await json('scan', table);
  assert.deepEqual(scanned, [{ ...row, id: row.id.toString() }]);

  for (const format of ['json', 'ndjson']) {
    const copy = join(directory, format);
    await json('create', copy, '--input', definition);
    const output = await cli('scan', table, '--output', format, '--lossless');
    await cliInput(
      output, 'append', copy, '--input=-', '--input-format', format,
    );
    assert.deepEqual(await json('scan', copy), scanned);
  }
  await assert.rejects(cli('scan', table, '--lossless'), /Use --lossless with/);
});

test('CLI round-trips signed-zero map keys in NDJSON', async (t) => {
  const { table, directory } = await fixture(t);
  const withMap = {
    ...schema,
    fields: [schema.fields[0], {
      id: 2,
      name: 'items',
      type: {
        type: 'map', 'key-id': 3, key: 'double',
        'value-id': 4, value: 'int', 'value-required': true,
      },
      required: false,
    }],
  };
  const input = await LocalTable.create(table, withMap, { formatVersion: 3 });
  const copy = join(directory, 'map-copy');
  await LocalTable.create(copy, withMap, { formatVersion: 3 });
  await cliInput(
    '{"id":1,"items":{"$map":[[-0.0,7],[0.0,9]]}}\n',
    'append', input.directory, '--input=-', '--input-format', 'ndjson',
  );
  const output = await cli('scan', table, '--output', 'ndjson', '--lossless');
  assert.deepEqual(JSON.parse(output).items, { $map: [[-0, 7], [0, 9]] });
  await cliInput(
    output, 'append', copy, '--input=-', '--input-format', 'ndjson',
  );
  const copied = await LocalTable.open(copy);
  assert.deepEqual(await Array.fromAsync(copied.scan()), [
    { id: 1n, items: [[-0, 7], [0, 9]] },
  ]);
});

test('CLI snapshot expiration previews cleanup and preserves tagged data', async (t) => {
  const { table, directory } = await fixture(t);
  const empty = await LocalTable.create(table, schema);
  const first = await empty.append([{ id: 1n }]);
  const snapshot = first.metadata['current-snapshot-id'];
  const tagged = await first.setRef('release', snapshot, 'tag');
  const second = await tagged.replacePartitions([{ id: 2n }]);
  const [obsolete] = await second.planFiles();
  const obsoletePath = fileURLToPath(obsolete.file.path);
  const latest = await second.replacePartitions([{ id: 3n }]);
  const options = join(directory, 'expiration.json');
  await writeFile(options, '{"cleanupLevel":"all"}');
  const args = [
    'expire-snapshots', table, '--older-than', String(Date.now() + 60_000),
    '--options', options,
  ];
  const plan = await json(...args);
  assert.equal(plan.cleanupLevel, 'all');
  assert.equal(plan.cleanExpiredMetadata, false);
  assert.deepEqual(plan.snapshotIds, [
    String(second.metadata['current-snapshot-id']),
  ]);
  assert.equal((await LocalTable.open(table)).metadataLocation,
    latest.metadataLocation);
  await stat(obsoletePath);
  await json(...args, '--apply');
  await assert.rejects(stat(obsoletePath), { code: 'ENOENT' });
  assert.deepEqual(await json('scan', table, '--ref', 'release'), [
    { id: '1', value: null },
  ]);
  await assert.rejects(
    json('scan', table, '--snapshot',
      String(second.metadata['current-snapshot-id'])),
    /Unknown snapshot/,
  );
});

test('CLI preserves tag-shaped row and struct fields', async (t) => {
  const { table } = await fixture(t);
  await LocalTable.create(table, {
    ...schema,
    fields: [{
      id: 1, name: '$long', required: true,
      type: {
        type: 'struct',
        fields: [{ id: 2, name: '$long', type: 'long', required: true }],
      },
    }],
  });
  const row = { $long: { $long: { $long: '9007199254740993' } } };
  await cliInput(JSON.stringify([row]), 'append', table, '--input=-');
  await cliInput(JSON.stringify([{ operation: 'append', args: [[row]] }]),
    'transaction', table, '--input=-');
  assert.deepEqual(await json('scan', table, '--lossless'), [row, row]);

  const where = '{"op":"not-null","column":"$long.$long"}';
  const patch = { $long: { $long: { $long: '9007199254740994' } } };
  await cliInput(JSON.stringify(patch),
    'update-where', table, '--where', where, '--input=-');
  assert.deepEqual(await json('scan', table, '--lossless'), [patch, patch]);
});

test('CLI rejects unknown and malformed where predicates', async (t) => {
  const { table } = await fixture(t);
  const empty = await LocalTable.create(table, schema);
  await empty.append([{ id: 1n }]);
  const unknown = { op: 'bogus', column: 'id', value: 1 };
  const expected = { code: 1, stdout: '', stderr: /INVALID_ARGUMENT/ };
  for (const where of [
    unknown,
    { op: 'not', predicate: unknown },
    { op: 'eq', column: 'id' },
  ]) {
    await assert.rejects(
      json('scan', table, '--where', JSON.stringify(where)), expected,
    );
  }
  await assert.rejects(
    json('delete-where', table, '--where', JSON.stringify(unknown)), expected,
  );
  assert.equal(await json('count', table), '1');
});

test('CLI rejects options that narrow snapshot validation', async (t) => {
  const { directory, table } = await fixture(t);
  const empty = await LocalTable.create(table, schema);
  await empty.append([{ id: 1n }]);
  const options = join(directory, 'filtered.json');
  await writeFile(options, JSON.stringify({
    where: { op: 'eq', column: 'id', value: 2 },
  }));
  for (const flags of [[], ['--verify-rows']]) {
    await assert.rejects(
      json('validate', table, '--options', options, ...flags),
      {
        code: 1, stdout: '', stderr: /cannot be combined with the where option/,
      },
    );
  }
  assert.equal((await json('validate', table)).dataFiles, 1);
});

test('CLI reports command options without a command as usage errors', async () => {
  await assert.rejects(cli('--where', '{}'), {
    code: 1,
    stderr: /Pass a command before using --where/,
  });
  assert.match(await cli(), /^Usage:/);
  assert.match(await cli('--help'), /^Usage:/);
});

test('CLI opens table directories ending in .json and defers JSON output', async (t) => {
  const { table, definition } = await fixture(t);
  const path = table + '.json';
  await json('create', path, '--input', definition);
  assert.deepEqual(await json('scan', path), []);
  await assert.rejects(cli('scan', path, '--snapshot', '999', '--json'), {
    code: 1,
    stdout: '',
    stderr: /Unknown snapshot/,
  });
});

test('CLI aborts while waiting for REST configuration or a catalog page', {
  skip: process.platform === 'win32',
}, async (t) => {
  const { definition } = await fixture(t);
  const pathname = (request) => new URL(request.url, 'http://localhost')
    .pathname;
  for (const [stallPath, command] of [
    ['/v1/config', ['list-namespaces']],
    ['/v1/namespaces', ['list-namespaces']],
    ['/v1/namespaces/db/views', ['list-views', 'db']],
    ['/v1/namespaces/db/functions', ['list-functions', 'db']],
    ['/v1/namespaces/db', ['namespace-info', 'db']],
    ['/v1/namespaces/db/tables/events', ['table-exists', 'db.events']],
    ['/v1/namespaces/db/tables/events', [
      'update-schema', 'db.events', '--input', definition,
    ]],
    ['/v1/namespaces/db/tables/events', ['set-ref', 'db.events', 'tag', '1']],
  ]) {
    const server = createServer((request, response) => {
      if (pathname(request) !== stallPath) {
        response.setHeader('content-type', 'application/json');
        response.end('{}');
      }
    });
    await new Promise((resolve) => server.listen(0, '127.0.0.1', resolve));
    const timeout = { signal: AbortSignal.timeout(15_000) };
    const uri = `http://127.0.0.1:${server.address().port}`;
    const child = spawn(process.execPath,
      cliArgs(executable, '--rest', uri, ...command), { stdio: 'ignore' });
    try {
      for await (const [request] of on(server, 'request', timeout)) {
        if (pathname(request) === stallPath) {
          break;
        }
      }
      const exited = once(child, 'exit', timeout);
      // Sending by PID preserves the child's exit status under Deno.
      process.kill(child.pid, 'SIGINT');
      assert.deepEqual(await exited, [130, null]);
    } finally {
      child.kill('SIGKILL');
      server.closeAllConnections();
      server.close();
    }
  }
});

test('CLI reports an unknown outcome when an in-flight REST mutation is interrupted', {
  skip: process.platform === 'win32',
}, async (t) => {
  const { definition, table } = await fixture(t);
  const base = await LocalTable.create(table, schema);
  const changes = structuredClone(schema);
  changes.fields.push({ id: 3, name: 'extra', type: 'int', required: false });
  await writeFile(definition, JSON.stringify(changes));
  for (const [method, command] of [
    ['DELETE', ['drop-table', 'db.events', '--yes']],
    ['POST', ['create', 'db.events', '--input', definition]],
    ['POST', ['create-namespace', 'db']],
    ['POST', ['update-schema', 'db.events', '--input', definition]],
  ]) {
    let dispatched = false;
    const server = createServer((request, response) => {
      if (request.url === '/v1/config') {
        response.end('{}');
      } else if (request.method === 'GET' && !dispatched) {
        response.end(stringifyIcebergJson({
          metadata: base.metadata,
          'metadata-location': base.metadataLocation,
        }));
      } else {
        dispatched = true;
      }
    });
    await new Promise((resolve) => server.listen(0, '127.0.0.1', resolve));
    const uri = `http://127.0.0.1:${server.address().port}`;
    const child = spawn(process.execPath,
      cliArgs(executable, '--rest', uri, ...command),
      { stdio: ['ignore', 'ignore', 'pipe'] });
    let stderr = '';
    child.stderr.setEncoding('utf8');
    child.stderr.on('data', (chunk) => { stderr += chunk; });
    const timeout = { signal: AbortSignal.timeout(10_000) };
    try {
      for await (const [request] of on(server, 'request', timeout)) {
        if (request.method === method) {
          break;
        }
      }
      const closed = once(child, 'close', timeout);
      process.kill(child.pid, 'SIGINT');
      assert.deepEqual(await closed, [130, null]);
      assert.match(stderr, /\[COMMIT_STATE_UNKNOWN\]/);
      assert.match(stderr, /Verify the catalog state before retrying/);
    } finally {
      child.kill('SIGKILL');
      server.closeAllConnections();
      server.close();
    }
  }
});

test('CLI aborts an append while stdin is still open', {
  skip: process.platform === 'win32',
}, async (t) => {
  const { directory, table } = await fixture(t);
  await LocalTable.create(table, schema);
  const entry = join(directory, 'observe-stdin.mjs');
  await writeFile(entry, `
    import process from 'node:process';
    process.stdin.on('newListener', function ready(event) {
      if (event === 'data' || event === 'readable') {
        process.stdin.off('newListener', ready);
        process.stderr.write('reading stdin\\n');
      }
    });
    await import(${JSON.stringify(pathToFileURL(executable).href)});
  `);
  for (const [format, signal, code] of [
    ['json', 'SIGINT', 130],
    ['ndjson', 'SIGINT', 130],
    ['ndjson', 'SIGTERM', 143],
  ]) {
    const args = cliArgs(entry,
      'append', table, '--input=-', '--input-format', format);
    const child = spawn(process.execPath, args, {
      stdio: ['pipe', 'ignore', 'pipe'],
    });
    try {
      const [message] = await once(child.stderr, 'data', {
        signal: AbortSignal.timeout(15_000),
      });
      assert.match(String(message), /^reading stdin$/m);
      const exited = once(child, 'exit', {
        signal: AbortSignal.timeout(15_000),
      });
      process.kill(child.pid, signal);
      assert.deepEqual(await exited, [code, null]);
    } finally {
      child.kill('SIGKILL');
    }
  }
  assert.equal(await json('count', table), '0');
});
