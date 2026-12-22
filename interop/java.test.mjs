import { scanArrow, scanArrowIPC } from 'iceberg-typescript/arrow';
import assert from 'node:assert/strict';
import { execFile as execute } from 'node:child_process';
import { createDecipheriv, randomBytes } from 'node:crypto';
import fs, { mkdtemp, readFile, readdir, rm, writeFile }
  from 'node:fs/promises';
import { availableParallelism, tmpdir } from 'node:os';
import { delimiter, join } from 'node:path';
import { fileURLToPath, pathToFileURL } from 'node:url';
import { after, before, test as nodeTest } from 'node:test';
import { createJavaInteropBuild } from './java-build.mjs';
import { fileTask } from '../test/scans/scan-task-fixture.mjs';
import { setTimeout as delay } from 'node:timers/promises';
import { promisify } from 'node:util';
import { Worker } from 'node:worker_threads';
import { crc32 } from 'node:zlib';
import { tableFromIPC } from 'apache-arrow';
import {
  parquetMetadata,
  readOffsetIndex,
} from '../test/parquet/parquet-fixtures.mjs';
import { readCompactStruct } from '../dist/parquet/thrift.js';
import { parquetSchema } from '../dist/parquet/schema.js';
import { SQLiteCatalog } from '../dist/entrypoints/sql.js';
import { partitionValueString } from '../dist/values/partition.js';
import {
  EntryStatus,
  FileContent,
  encodeManifest,
  readManifest,
  readManifestList,
} from 'iceberg-typescript/manifests';
import {
  IcebergTable,
  RestCatalog,
  parseIcebergJson,
  stringifyIcebergJson,
} from 'iceberg-typescript';
import { LocalTable } from 'iceberg-typescript/table';
import { applyTransform } from 'iceberg-typescript/expressions';
import { decodeAvro, encodeRows } from 'iceberg-typescript/avro';
import {
  decodeOrc,
  decodeOrcFile,
  encodeEncryptedOrc,
} from 'iceberg-typescript/orc';
import { encodeOrc } from '../dist/orc/write/index.js';
import { decodeParquet, encodeParquet } from 'iceberg-typescript/parquet';
import {
  decodeVariant,
  encodeVariant,
  variantScalar,
} from 'iceberg-typescript/variant';
import { localFileIO } from 'iceberg-typescript/storage';
import { planSnapshotExpiration } from 'iceberg-typescript/maintenance';
import { selectSnapshot } from 'iceberg-typescript/metadata';
import { splitScanTasks } from 'iceberg-typescript/scan';
import {
  encryptionWriter,
  sealFile,
  unwrapSnapshotKey,
} from '../dist/encryption/index.js';
import { openRangeFile } from '../dist/io/files/file-io.js';
import { readParquetBloom } from '../dist/parquet/read/encoding/bloom.js';
import { openModularParquet } from '../dist/parquet/encryption.js';
import { Proto } from '../dist/orc/wire.js';
import { parseRestPredicate } from '../dist/catalog/rest/expressions.js';
import { scanRequest } from '../dist/catalog/rest/scan/index.js';
import { scanRestRows } from '../dist/scan/index.js';
import { positionSchema } from '../dist/scan/deletes.js';
import { loadSnapshotManifests } from
  '../dist/manifests/snapshot-manifests.js';
import {
  encodeVariantObject,
  variantDictionary,
  variantObjectMembers,
} from '../dist/variant/index.js';
import {
  fixtureEncryption,
  fixtureMasterKeyId,
} from '../test/encryption/encryption-fixture.mjs';

const execFile = promisify(execute);
const javaCommand = process.env.JAVA_HOME
  ? join(process.env.JAVA_HOME, 'bin/java')
  : 'java';
const root = fileURLToPath(new URL('.', import.meta.url));
let classpath;
let javaBuild;
let javaMajor;

const shard = process.env.ICEBERG_JAVA_TEST_SHARD ?? '1/1';
const match = /^([1-9]\d*)\/([1-9]\d*)$/u.exec(shard);
const [part, parts] = match?.slice(1).map(Number) ?? [];
if (!Number.isSafeInteger(part) || !Number.isSafeInteger(parts) ||
  part > parts) {
  throw new Error('Expected ICEBERG_JAVA_TEST_SHARD in the form 1/4');
}
let testIndex = 0;
function test(...args) {
  if (testIndex++ % parts === part - 1) {
    return nodeTest(...args);
  }
}

before(async () => {
  const { stderr } = await execFile(javaCommand, ['-version']);
  const major = /version "(\d+)/u.exec(stderr)?.[1];
  if (major !== '17' && major !== '21') {
    throw new Error(
      'Iceberg Java tests require JDK 17 or 21. ' +
      `Set JAVA_HOME to a supported JDK (found ${major ?? 'unknown'}).`,
    );
  }
  javaMajor = major;
  javaBuild = await createJavaInteropBuild(root);
  try {
    await execFile(
      'mvn',
      [
        '-q',
        '-f',
        javaBuild.pomFile,
        'compile',
        'dependency:build-classpath',
        '-Dmdep.outputFile=' + javaBuild.classpathFile,
      ],
      { cwd: javaBuild.directory },
    );
  } catch (error) {
    throw new Error(error.stdout + '\n' + error.stderr);
  }
  const dependencies = await readFile(
    javaBuild.classpathFile,
    'utf8',
  );
  classpath =
    javaBuild.classesDirectory + delimiter + dependencies.trim();
});

after(async () => {
  if (javaBuild) {
    await rm(javaBuild.directory, { force: true, recursive: true });
  }
});

async function java(...args) {
  try {
    const { stdout } = await execFile(
      javaCommand,
      ['-cp', classpath, 'Interop', ...args],
      { cwd: root },
    );
    return stdout.trimEnd().split('\n');
  } catch (error) {
    throw new Error(error.stdout + '\n' + error.stderr);
  }
}

const schema = {
  type: 'struct',
  'schema-id': 0,
  fields: [
    { id: 1, name: 'id', type: 'long', required: true },
    { id: 2, name: 'message', type: 'string', required: false },
  ],
};
const partitionSpec = {
  'spec-id': 0,
  fields: [
    {
      'source-id': 1,
      'field-id': 1000,
      name: 'id_bucket',
      transform: 'bucket[4]',
    },
  ],
};
const javascriptRows = [
  { id: -9_223_372_036_854_775_808n, message: 'typescript avro' },
  { id: 9_223_372_036_854_775_807n, message: 'typescript parquet' },
];
const javaRows = [
  { id: -9_223_372_036_854_775_807n, message: 'java avro' },
  { id: 9_007_199_254_740_993n, message: 'java parquet' },
];
const compare = (a, b) => {
  if (a.id === b.id) {
    return 0;
  }
  if (a.id < b.id) {
    return -1;
  }
  return 1;
};

test('Java reads a local table under a path with literal characters', async (
  t,
) => {
  const parent = await mkdtemp(join(tmpdir(), 'iceberg-literal-path-'));
  t.after(() => rm(parent, { force: true, recursive: true }));
  const path = join(parent, 'my tables', '🧊 #1 ?a=b %20');
  const table = await LocalTable.create(path, schema, { formatVersion: 2 });
  const appended = await table.append([{ id: 1n }], { format: 'avro' });
  assert.equal(appended.metadata.location, 'file:' + path);
  assert.deepEqual(await java('read-local-literal-path', path), ['1']);

  for (const location of [pathToFileURL(path), appended.metadata.location]) {
    const reopened = await LocalTable.open(location);
    assert.deepEqual(await Array.fromAsync(reopened.scan()), [
      { id: 1n, message: null },
    ]);
  }
});

test('Java reads a catalog table with a percent name and explicit location',
  async (t) => {
    const root = await mkdtemp(join(tmpdir(), 'iceberg-java-catalog-path-'));
    t.after(() => rm(root, { force: true, recursive: true }));
    const warehouse = join(root, 'warehouse');
    const catalog = await SQLiteCatalog.open(join(root, 'catalog.db'), {
      warehouse,
    });
    t.after(() => catalog.close());
    await catalog.createNamespace(['events']);
    const table = await catalog.createTable(
      { namespace: ['events'], name: '%41' }, schema,
      { location: join(warehouse, 'events', 'safe_table') },
    );
    const appended = await table.append([{ id: 42n }], { format: 'avro' });
    assert.deepEqual(
      await java('read-metadata-location', root, appended.metadataLocation),
      ['42'],
    );
  },
);

test('Java partition formatting at floating-point boundaries', async (t) => {
  const root = await mkdtemp(join(tmpdir(), 'iceberg-java-float-paths-'));
  t.after(() => rm(root, { force: true, recursive: true }));
  const view = new DataView(new ArrayBuffer(8));
  const cases = [];
  for (let exponent = 0; exponent <= 255; exponent++) {
    for (const fraction of [0, 1, 0x7fffff]) {
      for (const sign of [0, 0x80000000]) {
        const bits = (sign + exponent * 0x800000 + fraction) >>> 0;
        view.setUint32(0, bits);
        cases.push({
          bits: 'f' + bits.toString(16).padStart(8, '0'),
          type: 'float', value: view.getFloat32(0),
        });
      }
    }
  }
  for (let exponent = 0; exponent <= 2047; exponent++) {
    for (const fraction of [0n, 1n, (1n << 52n) - 1n]) {
      for (const sign of [0n, 1n << 63n]) {
        const bits = sign + (BigInt(exponent) << 52n) + fraction;
        view.setBigUint64(0, bits);
        cases.push({
          bits: 'd' + bits.toString(16).padStart(16, '0'),
          type: 'double', value: view.getFloat64(0),
        });
      }
    }
  }
  const input = join(root, 'values.txt');
  await writeFile(input, cases.map(({ bits }) => bits).join('\n'));
  const expected = await java('format-partition-values', input);
  assert.equal(expected.length, cases.length);
  for (const [index, { bits, type, value }] of cases.entries()) {
    const actual = partitionValueString(type, 'identity', value);
    // Java 17 uses an older decimal formatting algorithm.
    if (javaMajor === '21') {
      assert.equal(actual, expected[index], bits);
    }
    const parsed = Number(actual);
    const javaParsed = Number(expected[index]);
    assert.equal(type === 'float' ? Math.fround(parsed) : parsed, value, bits);
    assert.equal(
      type === 'float' ? Math.fround(javaParsed) : javaParsed, value, bits,
    );
  }
});

test('Java and TypeScript exchange floating-point partitions', async (t) => {
  const root = await mkdtemp(join(tmpdir(), 'iceberg-java-float-tables-'));
  t.after(() => rm(root, { force: true, recursive: true }));
  for (const type of ['float', 'double']) {
    const values = type === 'float'
      ? [2 ** -96, -(2 ** 87), Math.fround(1.2), -0, 0, NaN, Infinity, null]
      : [2 ** -1017, -(2 ** -958), 1.2, -0, 0, NaN, -Infinity, null];
    const numericSchema = {
      ...schema,
      fields: [schema.fields[0], { ...schema.fields[1], type }],
    };
    const rows = values.map((message, index) => ({
      id: BigInt(index + 1), message,
    }));
    const javaRows = values.map((message, index) => ({
      id: BigInt(index + 100), message,
    }));
    const dir = join(root, type);
    let table = await LocalTable.create(dir, numericSchema, {
      formatVersion: 3,
      partitionSpec: {
        'spec-id': 0,
        fields: [{ 'source-id': 2, 'field-id': 1000,
          name: 'message', transform: 'identity' }],
      },
    });
    table = await table.append(rows, { format: 'avro' });
    const [, , ...observed] = await java('inspect', dir);
    assert.deepEqual(observed.map((line) => {
      const [id, text] = line.split('\t');
      const value = text === 'null' ? null : Number(text);
      return { id: BigInt(id), message: type === 'float' && value !== null
        ? Math.fround(value) : value };
    }), rows);
    const prefix = type === 'float' ? 'F' : 'D';
    await java('append-partition-paths', dir, 'avro', ...values.map((value) =>
      value === null ? 'N' : prefix + (Object.is(value, -0) ? '-0.0' : value),
    ));
    table = await table.refresh();
    assert.deepEqual((await Array.fromAsync(table.scan())).sort(compare),
      [...rows, ...javaRows]);
    if (javaMajor === '21') {
      for (const line of await java('check-data-locations', dir)) {
        const [actual, expected] = line.split('\t')
          .map(value => value.replace(/^file:\/+/, 'file:/'));
        assert.equal(actual, expected);
      }
    }
  }
});

test('Java and TypeScript exchange partition paths with Unicode and URI characters', async (t) => {
  const root = await mkdtemp(join(tmpdir(), 'iceberg-java-partition-paths-'));
  t.after(() => rm(root, { force: true, recursive: true }));
  const values = ['Ålesund', '🍵雪', 'a/b', 'a%2Fb', 'a b', 'a+b',
    'x#y?z', 'x=y', null, 'null'];
  const rows = values.map((message, index) => ({
    id: BigInt(index + 1), message,
  }));
  const javaRows = values.map((message, index) => ({
    id: BigInt(index + 100), message,
  }));
  for (const version of [1, 2, 3]) {
    for (const format of ['avro', 'parquet', 'orc']) {
      const dir = join(root, `${version}-${format}`);
      let table = await LocalTable.create(dir, schema, {
        formatVersion: version,
      });
      table = await table.updatePartitionSpec([{
        'source-id': 2, name: 'message', transform: 'identity',
      }]);
      table = await table.append(rows, { format });
      const scanned = await Array.fromAsync(table.scan());
      assert.deepEqual(scanned.sort(compare), rows);
      const [actualVersion, , ...actual] = await java('inspect', dir);
      assert.equal(Number(actualVersion), version);
      assert.deepEqual(actual, rows.map(row => `${row.id}\t${row.message}`));
      await java(
        'append-partition-paths', dir, format,
        ...values.map(value => value === null ? 'N' : `S${value}`),
      );
      table = await table.refresh();
      const refreshed = await Array.fromAsync(table.scan());
      assert.deepEqual(refreshed.sort(compare), [...rows, ...javaRows]);
    }
  }
});

test('Java reads required columns in imported v2 files', async (t) => {
  const root = await mkdtemp(join(tmpdir(), 'iceberg-v2-required-import-'));
  t.after(() => rm(root, { recursive: true, force: true }));
  const nullable = { ...schema, fields: [
    { ...schema.fields[0], required: false }, schema.fields[1],
  ] };
  const omitted = { ...schema, fields: [schema.fields[1]] };
  for (const [format, encode] of [
    ['AVRO', encodeRows],
    ['PARQUET', encodeParquet],
    ['ORC', (schema, rows) => encodeOrc(schema, rows).bytes],
  ]) {
    const directory = join(root, format);
    let table = await LocalTable.create(directory, schema, {
      formatVersion: 2,
    });
    async function file(id, stored, row, partition = {}) {
      const path = pathToFileURL(join(directory, String(id)));
      const bytes = encode(stored, [row]);
      await writeFile(path, bytes);
      return {
        path: path.href, format, partition,
        recordCount: 1n, fileSize: BigInt(bytes.length),
      };
    }
    table = await table.appendFiles([await file(7n, nullable, { id: 7n })]);
    table = await table.updatePartitionSpec([{
      'source-id': 1, 'field-id': 1000, name: 'id', transform: 'identity',
    }]);
    await table.appendFiles([
      await file(8n, omitted, { message: 'legacy' }, { id: 8n }),
    ], { trustFileMetadata: true });
    assert.deepEqual(
      (await java('read-local-literal-path', directory)).sort(),
      ['7', '8'],
    );
  }
});

test(
  'Java reads across input buffers in a single sorted TypeScript Avro or Parquet file',
  async (t) => {
    const dir = await mkdtemp(join(tmpdir(), 'iceberg-rolling-java-'));
    t.after(() => rm(dir, { force: true, recursive: true }));
    const values = [0n, 99_999n, 100_000n, 199_999n, 200_000n];
    function* rows() {
      for (let id = 0n; id <= 200_000n; id++) {
        yield { id };
      }
    }
    for (const format of ['avro', 'parquet']) {
      const path = join(dir, format);
      const sortOrder = {
        'order-id': 1,
        fields: [
          {
            'source-id': 1,
            transform: 'identity',
            direction: 'asc',
            'null-order': 'nulls-last',
          },
        ],
      };
      const empty = await LocalTable.create(path, schema, {
        formatVersion: 2,
        sortOrder,
      });
      const options = { format, sortedInput: true, maxRowsPerFile: 200_001 };
      const table =
        format === 'parquet'
          ? await empty.transaction(async (tx) => {
              await tx.table.append(rows(), options);
            })
          : await empty.append(rows(), options);
      const files = await table.planFiles();
      assert.equal(files.length, 1);
      assert.equal(files[0].file.recordCount, 200_001n);
      assert.equal(files[0].file.sortOrderId, 1);
      const filter = stringifyIcebergJson({ type: 'in', term: 'id', values });
      const [, ...ids] = await java('scan-transform', path, filter);
      assert.deepEqual(ids.map(BigInt), values);
    }
  },
);

test(
  'Java reads Parquet after string sizes change between write buffers',
  async (t) => {
    const dir = await mkdtemp(join(tmpdir(), 'iceberg-parquet-buffer-java-'));
    t.after(() => rm(dir, { recursive: true, force: true }));
    const target = 131_072n;
    const empty = await LocalTable.create(dir, schema, {
      formatVersion: 2,
      properties: {
        'write.parquet.compression-codec': 'snappy',
        'write.parquet.row-group-size-bytes': String(target),
      },
    });
    const rows = Array.from({ length: 200_005 }, (_, i) => ({
      id: BigInt(i),
      message: (() => {
        if (i % 7 === 0) {
          return null;
        }
        if (i < 100_000) {
          return `event-${i % 101}`;
        }
        return `${i}-${((i * 2654435761) >>> 0).toString(16)}-雪`;
      })(),
    }));
    const table = await empty.append(rows);
    const files = await table.planFiles();
    assert.equal(files.length, 1);
    const [{ file }] = files;
    assert.equal(file.recordCount, BigInt(rows.length));
    const { row_groups: groups } = parquetMetadata(
      await localFileIO.read(file.path),
    );
    assert.ok(groups.length > 2);
    assert.ok(
      groups.every(
        (group) =>
          group.num_rows === 1n || group.total_compressed_size <= target,
      ),
    );
    const offsets = groups.map(
      ({ columns: [{ meta_data: column }] }) =>
        column.dictionary_page_offset ?? column.data_page_offset,
    );
    assert.deepEqual(offsets, file.splitOffsets);
    const ids = [
      0, 42, 99_998, 99_999, 100_000, 100_001, 101_123, 199_999, 200_004,
    ];
    const [, , ...javaRows] = await java('inspect', dir, ...ids.map(String));
    assert.deepEqual(
      javaRows,
      ids.map((id) => `${id}\t${rows[id].message}`),
    );
  },
);

test(
  'Java reads a single encrypted TypeScript file across several input buffers in Avro and Parquet',
  async (t) => {
    const root = await mkdtemp(join(tmpdir(), 'iceberg-encrypted-roll-java-'));
    t.after(() => rm(root, { force: true, recursive: true }));
    const values = [0, 99_999, 100_000, 199_999, 200_000];
    const message = 'encrypted payload '.repeat(3).trimEnd();
    function* input() {
      for (let id = 0n; id <= 200_000n; id++) {
        yield { id, message };
      }
    }
    for (const format of ['avro', 'parquet']) {
      const path = join(root, format);
      const empty = await LocalTable.create(path, schema, {
        formatVersion: 3,
        properties: {
          'encryption.key-id': fixtureMasterKeyId,
          'write.avro.compression-codec': 'uncompressed',
        },
      });
      const written = await empty.append(input(), {
        format,
        encryption: fixtureEncryption,
      });
      const tasks = await written.planFiles({ encryption: fixtureEncryption });
      assert.equal(tasks.length, 1);
      assert.equal(tasks[0].file.recordCount, 200_001n);
      const [, , ...rows] = await java(
        'inspect-encrypted',
        path,
        ...values.map(String),
      );
      assert.deepEqual(
        rows,
        values.map((id) => `${id}\t${message}`),
      );
    }
  },
);

function unwrapOrcFixtureKey({ name, algorithm, encryptedKey }) {
  const algorithms = {
    message_key: 'aes-128-ctr',
    details_key: 'aes-256-ctr',
    sequence_key: 'aes-256-ctr',
  };
  assert.equal(algorithm, algorithms[name]);
  return createDecipheriv(
    algorithm,
    Buffer.alloc(encryptedKey.length),
    encryptedKey.subarray(0, 16),
  ).update(encryptedKey);
}

test(
  'Java reads native encrypted TypeScript ORC rows and statistics with and without keys',
  async (t) => {
    const dir = await mkdtemp(
      join(tmpdir(), 'iceberg-native-orc-encryption-java-'),
    );
    t.after(() => rm(dir, { recursive: true, force: true }));
    const path = join(dir, 'encrypted.orc');
    const rows = [
      { id: 1n, message: 'classified' },
      { id: 2n, message: null },
      { id: 3n, message: 'sensitive' },
    ];
    const { bytes, splitOffsets } = await encodeEncryptedOrc(
      schema,
      rows,
      {
        provider: 1,
        keys: [
          {
            fieldId: 2,
            name: 'message_key',
            version: 0,
            algorithm: 'aes-128-ctr',
          },
        ],
        generateKey({ name, algorithm }) {
          const encryptedKey = randomBytes(16);
          return {
            encryptedKey,
            key: unwrapOrcFixtureKey({ name, algorithm, encryptedKey }),
          };
        },
      },
      { 'write.orc.stripe-size-bytes': '48' },
    );
    assert.ok(splitOffsets.length > 1);
    await writeFile(path, bytes);
    assert.deepEqual(await java('read-native-encrypted-orc', path, 'true'), [
      'stats\t2',
      'bounds\t1\t3\t6',
      '1\tclassified',
      '2\tnull',
      '3\tsensitive',
    ]);
    assert.deepEqual(await java('read-native-encrypted-orc', path, 'false'), [
      'stats\t0',
      'bounds\t1\t3\t6',
      '1\tnull',
      '2\tnull',
      '3\tnull',
    ]);
  },
);

function javaOrcRows(lines) {
  return lines.map((line) => {
    const [id, message, code] = line.split('\t');
    return { id: BigInt(id), message, details: { code: BigInt(code) } };
  });
}

async function orcFixtureMetrics(path) {
  const sizes = new Map();
  const stripeKeys = new Set();
  const stripes = [];
  for (const line of await java('orc-fixture-metrics', path)) {
    const [kind, id, value] = line.split('\t');
    if (kind === 'size') {
      sizes.set(Number(id), BigInt(value));
    } else if (kind === 'key') {
      stripeKeys.add(id);
    } else if (kind === 'stripe') {
      stripes.push([BigInt(id), BigInt(value)]);
    } else {
      assert.fail(`Unexpected ORC fixture metric ${line}`);
    }
  }
  return { sizes, stripeKeys, stripes };
}

test(
  'exchanges transformed scan filters with the Java expression parser and evaluator',
  async (t) => {
    const dir = await mkdtemp(
      join(tmpdir(), 'iceberg-transform-residual-java-'),
    );
    t.after(() => rm(dir, { force: true, recursive: true }));
    let table = await LocalTable.create(dir, schema, { formatVersion: 2 });
    table = await table.append(
      [
        { id: 34n, message: '雪山' },
        { id: 35n, message: 'zzz' },
        { id: 36n, message: null },
        { id: 37n, message: 'apple' },
      ],
      { format: 'avro' },
    );
    const [wire, ...javaIds] = await java('scan-transform', dir);
    const residual = parseIcebergJson(wire);
    assert.equal(residual.left.term.transform, 'bucket[97]');
    assert.equal(residual.right.term.transform, 'truncate[2]');
    assert.deepEqual(javaIds.sort(), ['34', '36', '37']);
    const tasks = (await table.planFiles()).map(({ file, specId }) => ({
      'data-file': {
        'file-path': file.path,
        'file-format': file.format.toLowerCase(),
        'record-count': file.recordCount,
        'file-size-in-bytes': file.fileSize,
        'spec-id': specId,
        partition: [],
        content: 'data',
      },
      'residual-filter': residual,
    }));
    let requestedFilter;
    const identifier = { namespace: ['test'], name: 'transform_filter' };
    const path = '/v1/namespaces/test/tables/transform_filter';
    const response = (body) => new Response(stringifyIcebergJson(body));
    const catalog = await RestCatalog.connect('http://catalog.invalid', {
      fileIO: () => localFileIO,
      async fetch(url, request) {
        if (url.pathname === '/v1/config') {
          return response({
            endpoints: [
              'POST /v1/{prefix}/namespaces/{namespace}/tables/{table}/plan',
            ],
          });
        }
        if (url.pathname === path) {
          return response({
            metadata: table.metadata,
            'metadata-location': table.metadataLocation,
          });
        }
        assert.equal(url.pathname, path + '/plan');
        requestedFilter = parseIcebergJson(request.body).filter;
        return response({ status: 'completed', 'file-scan-tasks': tasks });
      },
    });
    const rows = await Array.fromAsync(
      catalog.scan(identifier, { columns: ['id'], planning: 'server' }),
    );
    assert.deepEqual(rows.map((row) => String(row.id)).sort(), javaIds);
    await catalog.planTableScan(identifier, {
      where: {
        op: 'or',
        predicates: [
          { op: 'eq', column: 'id', transform: 'bucket[97]', value: 25 },
          { op: 'lt', column: 'message', transform: 'truncate[2]', value: 'm' },
        ],
      },
    });
    assert.deepEqual(requestedFilter, {
      ...residual,
      right: {
        type: 'and',
        left: { type: 'not-null', term: residual.right.term },
        right: residual.right,
      },
    });
    const [, ...roundTripIds] = await java(
      'scan-transform',
      dir,
      stringifyIcebergJson(requestedFilter),
    );
    assert.deepEqual(roundTripIds.sort(), ['34', '37']);
  },
);

test('Java tests null and NaN in negated floating-point REST filters', async (
  t,
) => {
  const dir = await mkdtemp(join(tmpdir(), 'iceberg-rest-float-filter-'));
  t.after(() => rm(dir, { force: true, recursive: true }));
  const definition = {
    ...schema,
    fields: [
      ...schema.fields,
      { id: 3, name: 'score', type: 'double', required: false },
    ],
  };
  let table = await LocalTable.create(dir, definition, { formatVersion: 2 });
  const rows = [null, NaN, 0, 1, 2].map((score, id) => ({
    id: BigInt(id),
    score,
  }));
  table = await table.append(rows, { format: 'avro', maxRowsPerFile: 1 });
  const where = {
    op: 'not',
    predicate: { op: 'gte', column: 'score', value: 1 },
  };
  const snapshot = selectSnapshot(table.metadata);
  const request = scanRequest(
    definition,
    { 'snapshot-id': snapshot['snapshot-id'] },
    { where },
    false,
  );
  const [, ...javaIds] = await java(
    'scan-transform',
    dir,
    stringifyIcebergJson(request.filter),
  );
  assert.deepEqual(javaIds.sort(), ['0', '1', '2']);
});

for (const version of [1, 2, 3]) {
  test(`Java reads and appends to a TypeScript v${version} table`, async (
    t) => {
    const dir = await mkdtemp(join(tmpdir(), 'iceberg-ts-to-java-'));
    t.after(() => rm(dir, { force: true, recursive: true }));
    let table = await LocalTable.create(dir, schema, {
      formatVersion: version,
      partitionSpec,
    });
    table = await table.append([javascriptRows[0]], { format: 'avro' });
    table = await table.append([javascriptRows[1]]);
    const [v, snapshot, ...rows] = await java('inspect', dir);
    assert.equal(Number(v), version);
    assert.equal(BigInt(snapshot), table.metadata['current-snapshot-id']);
    assert.deepEqual(
      rows,
      javascriptRows.map((row) => `${row.id}\t${row.message}`),
    );
    await java('append', dir);
    const mixed = await table.refresh();
    const actual = (await Array.fromAsync(mixed.scan())).sort(compare);
    assert.deepEqual(actual, [
      javascriptRows[0],
      { id: 321n, message: 'mixed' },
      javascriptRows[1],
    ]);
  });

  test(`TypeScript reads and appends to a Java v${version} table`, async (
    t) => {
    const dir = await mkdtemp(join(tmpdir(), 'iceberg-java-to-ts-'));
    t.after(() => rm(dir, { force: true, recursive: true }));
    await java('write', dir, String(version));
    let table = await LocalTable.open(dir);
    assert.equal(table.metadata['format-version'], version);
    assert.deepEqual(
      (await Array.fromAsync(table.scan())).sort(compare),
      javaRows,
    );
    const [batch, extraBatch] = await Array.fromAsync(
      table.scanColumns({ columns: ['id', 'message'], batchSize: 2 }),
    );
    assert.equal(extraBatch, undefined);
    assert.equal(batch.rowCount, 2);
    assert.deepEqual(
      batch.columns.id
        .map((id, index) => ({ id, message: batch.columns.message[index] }))
        .sort(compare),
      javaRows,
    );
    const tasks = await table.planFiles();
    for (const task of tasks) {
      const input =
        task.file.format === 'AVRO' ? javaRows[0].id : javaRows[1].id;
      assert.equal(
        task.file.partition.id_bucket,
        applyTransform('bucket[4]', 'long', input),
      );
    }
    if (version === 3) {
      const lineage = (
        await Array.fromAsync(table.scan({ lineage: true }))
      ).sort(compare);
      assert.deepEqual(
        lineage.map((row) => [row._row_id, row._last_updated_sequence_number]),
        [
          [1n, 2n],
          [0n, 1n],
        ],
      );
    }
    table = await table
      .append([{ id: 321n, message: 'mixed' }])
      .catch((error) => {
        throw new Error(
          JSON.stringify(table.metadata['partition-specs']) +
            '\n' +
            error.message,
          { cause: error },
        );
      });
    const [, snapshot, ...rows] = await java('inspect', dir);
    assert.equal(BigInt(snapshot), table.metadata['current-snapshot-id']);
    assert.deepEqual(rows, [
      `${javaRows[0].id}\tjava avro`,
      '321\tmixed',
      `${javaRows[1].id}\tjava parquet`,
    ]);
  });
}

test('streams Java-written Avro blocks and preserves v3 row lineage', async (
  t) => {
  const dir = await mkdtemp(join(tmpdir(), 'iceberg-java-avro-blocks-'));
  t.after(() => rm(dir, { force: true, recursive: true }));
  await LocalTable.create(dir, schema, {
    formatVersion: 3,
    properties: {
      'write.avro.compression-codec': 'uncompressed',
    },
  });
  await java('append-avro-blocks', dir);
  const table = await LocalTable.open(dir);
  const [{ file }] = await table.planFiles();
  let bytesRead = 0;
  const io = {
    ...localFileIO,
    read(path) {
      assert.notEqual(path, file.path, 'used a whole-file read');
      return localFileIO.read(path);
    },
    readRange(path, offset, length) {
      if (path === file.path) {
        bytesRead += length;
      }
      return localFileIO.readRange(path, offset, length);
    },
  };
  const opened = await IcebergTable.fromMetadata(table.metadataLocation, io);
  const options = { columns: ['id'], lineage: true };
  const scan = opened.scan(options);
  const rowAt = (index) => ({
    id: BigInt(index),
    _row_id: BigInt(index),
    _last_updated_sequence_number: 1n,
  });
  assert.deepEqual(await scan.next(), { done: false, value: rowAt(0) });
  await scan.return();
  assert.ok(
    bytesRead > 0 && bytesRead < Number(file.fileSize) / 2,
    `The first row read ${bytesRead} of ${file.fileSize} bytes`,
  );
  assert.deepEqual(
    await Array.fromAsync(opened.scan(options)),
    Array.from({ length: 6_000 }, (_, i) => rowAt(i)),
  );
});

test(
  'Java reads compacted data after TypeScript retires manifests with an unfamiliar partition transform',
  async (t) => {
    const dir = await mkdtemp(
      join(tmpdir(), 'iceberg-java-historical-manifest-'),
    );
    t.after(() => rm(dir, { force: true, recursive: true }));
    let table = await LocalTable.create(dir, schema, {
      formatVersion: 3,
      partitionSpec: {
        'spec-id': 0,
        fields: [
          {
            'source-id': 2,
            'field-id': 1000,
            name: 'key',
            transform: 'identity',
          },
        ],
      },
    });
    table = await table.append([{ id: 1n, message: 'first partition' }], {
      format: 'avro',
    });
    await java('append', dir);
    table = await table.refresh();
    const metadata = structuredClone(table.metadata);
    metadata['partition-specs'][0].fields[0].transform = 'external_string';
    await writeFile(
      new URL(table.metadataLocation),
      stringifyIcebergJson(metadata),
    );
    table = await LocalTable.open(dir);
    const [, , ...before] = await java('inspect', dir);
    assert.deepEqual(before, ['1\tfirst partition', '321\tmixed']);
    table = await table.rewriteManifests();
    assert.deepEqual((await java('inspect', dir)).slice(2), before);
    table = await table.updatePartitionSpec([]);
    table = await table.compact({ selection: { rewriteAll: true } });
    assert.deepEqual((await java('inspect', dir)).slice(2), before);
    assert.equal((await table.planFiles()).length, 1);
  },
);

test('partition transforms match Apache Iceberg Java', async () => {
  const expected = await java('transforms');
  const actual = [
    applyTransform('bucket[97]', 'long', 34n),
    applyTransform('bucket[97]', 'timestamptz_ns', -1n),
    applyTransform('truncate[2]', 'string', '🍵雪三'),
    applyTransform('month', 'timestamp', -1n),
    applyTransform('hour', 'timestamp', -9_223_372_036_854_775_808n),
    applyTransform('hour', 'timestamp', 9_223_372_036_854_775_807n),
  ].map(String);
  assert.deepEqual(actual, expected);
});

test('scans Java v2 wide integer truncation and migrates to safe writes',
  async (t) => {
    const dir = await mkdtemp(join(tmpdir(), 'iceberg-java-wide-truncate-'));
    t.after(() => rm(dir, { force: true, recursive: true }));
    await java('write-wide-truncate', dir);
    const javaTable = await LocalTable.open(dir);
    const compatibleTable = await javaTable.updateProperties({
      'write.partition.truncate-mode': 'java-compatible',
    });
    const row = { id: 1_000_000_000 };
    const where = { op: 'eq', column: 'id', value: row.id };
    assert.deepEqual(await Array.fromAsync(compatibleTable.scan({ where })), [
      row,
    ]);
    assert.equal(await compatibleTable.countRows({ where }), 1n);
    await assert.rejects(
      compatibleTable.append([row], { format: 'avro' }),
      /for Java compatibility/,
    );
    await assert.rejects(
      compatibleTable.deleteEqual(['id'], [row], { partitionSpec: 'current' }),
      { icebergCode: 'INVALID_ARGUMENT', message: /for Java compatibility/ },
    );
    const files = (await readdir(join(dir, 'data'), { recursive: true }))
      .sort();
    for (const id of [row.id, 1, -2_147_483_648]) {
      await assert.rejects(
        compatibleTable.replacePartitions([{ id }], { format: 'avro' }),
        { icebergCode: 'INVALID_ARGUMENT', message: /for Java compatibility/ },
      );
    }
    const reopened = await LocalTable.open(dir);
    assert.equal(
      reopened.metadata['current-snapshot-id'],
      compatibleTable.metadata['current-snapshot-id'],
    );
    assert.deepEqual(
      (await readdir(join(dir, 'data'), { recursive: true })).sort()
        .filter((path) => path.endsWith('.avro')),
      files.filter((path) => path.endsWith('.avro')),
    );
    const migrated = await reopened.updatePartitionSpec([{
      'source-id': 1, name: 'id_safe', transform: 'truncate[1073741824]',
    }]);
    const safe = await migrated.replacePartitions([{ id: 1_600_000_000 }]);
    assert.equal(await safe.countRows(), 2n);
    assert.equal(await (await safe.deleteWhere(where)).countRows(), 1n);
  },
);

test('distinguishes Java overflow from values in a negative partition',
  async (t) => {
    const dir = await mkdtemp(join(tmpdir(), 'iceberg-java-wide-truncate-'));
    t.after(() => rm(dir, { force: true, recursive: true }));
    await java('write-wide-truncate', dir, '1400000000');
    const table = await LocalTable.open(dir);
    // Java stores the positive row under the same tuple as this negative row.
    const negative = { id: -1 };
    await assert.rejects(
      table.replacePartitions([negative]),
      { icebergCode: 'INVALID_ARGUMENT', message: /Ambiguous partition/ },
    );
    await assert.rejects(
      table.replacePartitions([{ id: 1 }]),
      { icebergCode: 'INVALID_ARGUMENT', message: /Ambiguous partition/ },
    );
    const withoutOverflow = await table.deleteWhere(
      { op: 'eq', column: 'id', value: 1_400_000_000 },
    );
    const migrated = await withoutOverflow.updatePartitionSpec([{
      'source-id': 1, name: 'id_safe', transform: 'truncate[1073741824]',
    }]);
    const initial = await migrated.append([negative]);
    const replaced = await initial.replacePartitions([{ id: -2 }]);
    assert.deepEqual(await Array.fromAsync(replaced.scan()), [{ id: -2 }]);
  },
);

test('reads Java v1 wide truncation and rewrites under a safe spec', async (t) => {
  const dir = await mkdtemp(join(tmpdir(), 'iceberg-java-wide-truncate-v1-'));
  t.after(() => rm(dir, { force: true, recursive: true }));
  const row = { id: 1_400_000_000 };
  const next = { id: 1_600_000_000 };
  const where = { op: 'eq', column: 'id', value: row.id };
  await java('write-wide-truncate', dir, String(row.id), '1');
  let table = await LocalTable.open(dir);
  assert.deepEqual(await Array.fromAsync(table.scan({ where })), [row]);
  assert.equal(await table.countRows({ where }), 1n);
  table = await table.updateProperties({
    'write.partition.truncate-mode': 'java-compatible',
  });
  await assert.rejects(table.append([row]), /for Java compatibility/);
  await assert.rejects(
    table.replacePartitions([next]), /for Java compatibility/,
  );

  const [wide] = table.metadata['partition-spec'];
  const migrated = await table.updatePartitionSpec([
    { ...wide, transform: 'void' },
    { 'source-id': 1, name: 'id_safe', transform: 'truncate[1073741824]' },
  ]);
  const appended = await migrated.append([next]);
  const compacted = await appended.compact({ selection: { rewriteAll: true } });
  assert.deepEqual(await Array.fromAsync(compacted.scan({ where })), [row]);
  const ids = [String(row.id), String(next.id)];
  assert.deepEqual(await java('filter-int-rows', dir, ...ids), ids);
});

test('Java verifies the declared v2 UUID sort order', async (t) => {
  const dir = await mkdtemp(join(tmpdir(), 'iceberg-java-uuid-sort-'));
  t.after(() => rm(dir, { force: true, recursive: true }));
  const definition = {
    type: 'struct',
    'schema-id': 0,
    fields: [{ id: 1, name: 'key', type: 'uuid', required: true }],
  };
  const sortOrder = {
    'order-id': 1,
    fields: [{
      'source-id': 1, transform: 'identity', direction: 'asc',
      'null-order': 'nulls-first',
    }],
  };
  const keys = [
    '80000000-0000-4000-0000-000000000000',
    '00000000-0000-4000-8000-000000000000',
    '00000000-0000-4000-0000-000000000000',
    '7fffffff-0000-4000-0000-000000000000',
  ];
  const table = await LocalTable.create(dir, definition, {
    formatVersion: 2, sortOrder,
  });
  await table.append(keys.toReversed().map((key) => ({ key })));
  assert.deepEqual(await java('check-uuid-sort-order', dir), keys);
});

test('Java and TypeScript agree at the largest safe v2 truncate width',
  async (t) => {
    const root = await mkdtemp(join(tmpdir(), 'iceberg-v2-truncate-limits-'));
    t.after(() => rm(root, { recursive: true, force: true }));
    for (const [type, minimum, maximum, one] of [
      ['int', -2_147_483_648, 2_147_483_647, 1],
      ['long', -(2n ** 63n), 2n ** 63n - 1n, 1n],
    ]) {
      const dir = join(root, type);
      const definition = {
        ...schema,
        fields: [{ id: 1, name: 'id', type, required: true }],
      };
      const table = await LocalTable.create(dir, definition, {
        formatVersion: 2,
        partitionSpec: {
          'spec-id': 0,
          fields: [{
            'source-id': 1, 'field-id': 1000, name: 'id_trunc',
            transform: 'truncate[1073741824]',
          }],
        },
      });
      const values = [minimum, minimum + one, maximum - one, maximum];
      const written = await table.append(values.map((id) => ({ id })));
      for (const [op, value, id] of [
        ['lt', minimum + one, minimum], ['gt', maximum - one, maximum],
      ]) {
        assert.deepEqual(await Array.fromAsync(written.scan({
          where: { op, column: 'id', value },
        })), [{ id }]);
        const predicate = stringifyIcebergJson({ type: op, term: 'id', value });
        const [, ...matches] = await java('scan-transform', dir, predicate);
        assert.deepEqual(matches, [String(id)]);
      }
    }
  },
);

for (const version of [1, 4]) {
  test(`keeps Java v${version} truncate range scans correct`, async (t) => {
    const dir = await mkdtemp(join(tmpdir(), 'iceberg-java-truncate-'));
    t.after(() => rm(dir, { recursive: true, force: true }));
    const properties = version === 4
      ? {
        'write.v4.manifest-layout': 'java-1.12-preview',
        'write.partition.truncate-mode': 'java-compatible',
      }
      : { 'write.partition.truncate-mode': 'java-compatible' };
    const minimum = -2_147_483_648;
    const definition = {
      ...schema,
      fields: [{ id: 1, name: 'id', type: 'int', required: true }],
    };
    const spec = (width) => ({
      'spec-id': 0,
      fields: [{
        'source-id': 1, 'field-id': 1000, name: 'id_trunc',
        transform: `truncate[${width}]`,
      }],
    });
    const options = { formatVersion: version, properties };
    await assert.rejects(
      LocalTable.create(dir, definition, {
        ...options, partitionSpec: spec(10),
      }),
      /requires a power-of-two int truncate width/,
    );
    const table = await LocalTable.create(
      dir, definition, { ...options, partitionSpec: spec(8) },
    );
    await table.append([{ id: minimum }, { id: 1 }]);
    for (const [type, value, expected] of [
      ['lt', 0, minimum],
      ['gt', minimum, 1],
    ]) {
      const predicate = JSON.stringify({ type, term: 'id', value });
      const [, ...rows] = await java('scan-transform', dir, predicate);
      assert.deepEqual(rows, [String(expected)]);
    }
  });
}

for (const version of [2, 3]) {
  test(`protects Java v${version} reads from int truncate overflow`,
    async (t) => {
      const dir = await mkdtemp(join(tmpdir(), 'iceberg-int-truncate-'));
      t.after(() => rm(dir, { force: true, recursive: true }));
      for (const [width, id] of [
        [1_500_000_000, 1_400_000_000], [10, -2_147_483_648],
      ]) {
        const legacy = join(dir, String(width));
        await java(
          'write-wide-truncate', legacy, String(id), String(version),
          String(width),
        );
        let table = await LocalTable.open(legacy);
        table = await table.updateProperties({
          'write.partition.truncate-mode': 'java-compatible',
        });
        const spec = table.metadata['partition-specs'][0];
        const error = /requires a power-of-two int truncate width/;
        assert.deepEqual(await Array.fromAsync(table.scan()), [{ id }]);
        await assert.rejects(table.append([{ id: 1 }]), error);
        const [task] = await table.planFiles();
        await assert.rejects(table.appendFiles([{
          ...task.file, specId: task.specId,
        }]), error);
        await assert.rejects(
          LocalTable.create(join(legacy, 'new'), table.schema, {
            formatVersion: version,
            partitionSpec: spec,
            properties: { 'write.partition.truncate-mode': 'java-compatible' },
          }),
          error,
        );
        const safe = await table.updatePartitionSpec([{
          'source-id': 1, name: 'id_trunc_safe', transform: 'truncate[8]',
        }]);
        const compacted = await safe.compact({
          selection: { rewriteAll: true },
        });
        if (id < 0) {
          await compacted.append([{ id: 1 }]);
          const predicate = JSON.stringify({
            type: 'gt', term: 'id', value: id,
          });
          const [, ...higher] = await java('scan-transform', legacy, predicate);
          assert.deepEqual(higher, ['1']);
        }
        assert.deepEqual(await java('filter-int-rows', legacy, String(id)), [
          String(id),
        ]);
        const predicate = JSON.stringify({ type: 'lt', term: 'id', value: 0 });
        const [, ...matches] = await java('scan-transform', legacy, predicate);
        assert.deepEqual(matches, id < 0 ? [String(id)] : []);
      }
    },
  );

  test(`guards Java v${version} long truncate ranges`, async (t) => {
    const dir = await mkdtemp(join(tmpdir(), 'iceberg-long-truncate-'));
    t.after(() => rm(dir, { force: true, recursive: true }));
    const minimum = -(2n ** 63n);
    await java(
      'write-wide-truncate', dir, String(minimum), String(version),
      '10', 'long',
    );
    let table = await LocalTable.open(dir);
    table = await table.updateProperties({
      'write.partition.truncate-mode': 'java-compatible',
    });
    const [spec] = table.metadata['partition-specs'];
    const error = /requires a power-of-two long truncate width/;
    const [file] = await table.planFiles();
    assert.deepEqual(await Array.fromAsync(table.scan()), [{ id: minimum }]);
    await assert.rejects(table.append([{ id: 1n }]), error);
    await assert.rejects(table.appendFiles([{
      ...file.file, specId: file.specId,
    }]), error);
    await assert.rejects(
      LocalTable.create(join(dir, 'new'), table.schema, {
        formatVersion: version,
        partitionSpec: spec,
        properties: { 'write.partition.truncate-mode': 'java-compatible' },
      }),
      error,
    );
    const evolved = await table.updatePartitionSpec([{
      'source-id': 1, name: 'id_trunc_safe', transform: 'truncate[8]',
    }]);
    const compacted = await evolved.compact({
      selection: { rewriteAll: true },
    });
    await compacted.append([{ id: 1n }]);
    for (const [type, value, expected] of [
      ['lt', 0n, minimum], ['gt', minimum, 1n],
    ]) {
      const predicate = stringifyIcebergJson({ type, term: 'id', value });
      const [, ...matches] = await java('scan-transform', dir, predicate);
      assert.deepEqual(matches, [String(expected)]);
    }
  });
}

test('rejects widening under a legacy Java truncate partition', async (t) => {
  const dir = await mkdtemp(join(tmpdir(), 'iceberg-legacy-truncate-'));
  t.after(() => rm(dir, { force: true, recursive: true }));
  const id = -(2 ** 31);
  await java('write-wide-truncate', dir, String(id), '2', '10');
  let table = await (await LocalTable.open(dir)).upgrade(3);
  const promote = {
    ...table.schema,
    fields: table.schema.fields.map((field) => ({ ...field, type: 'long' })),
  };
  const error = /truncate\[10\] changes partition values in spec 0/;
  await assert.rejects(table.updateSchema(promote), error);
  table = await table.updatePartitionSpec([]);
  await assert.rejects(table.updateSchema(promote), error);
  assert.deepEqual(await Array.fromAsync(table.scan()), [{ id }]);
});

for (const version of [1, 2, 3]) {
  test(
    `writes unsorted files under a Java v${version} wide integer sort order`,
    async (t) => {
      const dir = await mkdtemp(join(tmpdir(), 'iceberg-wide-sort-order-'));
      t.after(() => rm(dir, { force: true, recursive: true }));
      await java('create-wide-sort-order', dir, String(version));
      const table = await LocalTable.open(dir);
      const metadata = table.metadata;
      const order = metadata['sort-orders'].find((order) =>
        order['order-id'] === metadata['default-sort-order-id']);
      const options = { formatVersion: version, sortOrder: order };
      await assert.rejects(
        LocalTable.create(join(dir, 'new'), table.schema, options),
        /sort order requires an int truncate width/,
      );
      const records = [{ id: 1 }, { id: 0 }];
      const bytes = encodeRows(table.schema, records);
      const path = join(dir, 'prewritten.avro');
      await writeFile(path, bytes);
      await assert.rejects(table.appendFiles([{
        path, format: 'AVRO', fileSize: bytes.length,
        recordCount: records.length,
        sortOrderId: order['order-id'],
      }]), /sort order requires an int truncate width/);
      const written = await table.append(records, { format: 'avro' });
      assert.deepEqual(await Array.fromAsync(written.scan()), records);
      assert.deepEqual(await java('read-file-sort-orders', dir), ['0']);
      const updated = await written.updateSortOrder([
        { ...order.fields[0], transform: 'identity' },
      ]);
      await assert.rejects(updated.updateSortOrder(order.fields),
        /sort order requires an int truncate width/);
      const sorted = await updated.append(records, { format: 'avro' });
      const nextId = sorted.metadata['default-sort-order-id'];
      assert.deepEqual((await java('read-file-sort-orders', dir)).sort(),
        ['0', String(nextId)]);
    },
  );
}

for (const formatVersion of [1, 2, 3]) {
  test(
    `filters v${formatVersion} UUIDs across Avro, Parquet, and ORC`,
    async (t) => {
      const dir = await mkdtemp(join(tmpdir(), 'iceberg-java-uuid-'));
      t.after(() => rm(dir, { force: true, recursive: true }));
      const values = [
        '00000000-0000-4000-8000-000000000001',
        'ffffffff-ffff-4fff-8000-000000000001',
      ];
      const definition = {
        type: 'struct',
        'schema-id': 0,
        fields: [{ id: 1, name: 'key', type: 'uuid', required: true }],
      };
      const rows = values.map((key) => ({ key }));
      const partitionSpec = {
        'spec-id': 0,
        fields: [{
          'source-id': 1, 'field-id': 1000, name: 'key', transform: 'identity',
        }],
      };
      for (const format of ['avro', 'parquet', 'orc']) {
        for (const partitioned of [false, true]) {
          const local = join(dir, `${format}-${partitioned}`);
          const table = await LocalTable.create(local, definition, {
            formatVersion,
            ...(partitioned && { partitionSpec }),
          });
          await table.append(rows, { format });
          assert.deepEqual(await java('filter-uuid-keys', local), values);
        }

        const upstream = join(dir, `java-${format}`);
        await java(
          'write-uuid-table', upstream, format, 'true', String(formatVersion),
        );
        const opened = await LocalTable.open(upstream);
        assert.equal(await opened.countRows(), 2n);
        for (const row of rows) {
          const where = { op: 'eq', column: 'key', value: row.key };
          assert.deepEqual(
            await Array.fromAsync(opened.scan({ where })), [row],
          );
          assert.equal(await opened.countRows({ where }), 1n);
        }
        const before = await Array.fromAsync(opened.scan({ lineage: true }));
        const rewritten = await opened.rewriteManifests({ content: 'all' });
        const after = await Array.fromAsync(rewritten.scan({ lineage: true }));
        assert.deepEqual(
          new Map(after.map((row) => [row.key, row])),
          new Map(before.map((row) => [row.key, row])),
        );
        const [manifest] = await loadSnapshotManifests(
          localFileIO, selectSnapshot(rewritten.metadata), rewritten.metadata,
        );
        assert.equal(manifest.partitions, null);
        assert.deepEqual(await java('filter-uuid-keys', upstream), values);
      }

      const legacy = join(dir, 'legacy-parquet');
      await java(
        'write-uuid-table', legacy, 'parquet', 'false', String(formatVersion),
      );
      const opened = await LocalTable.open(legacy);
      const rewritten = await opened.rewriteManifests({ content: 'all' });
      const [task] = await rewritten.planFiles();
      assert.equal(task.file.lowerBounds?.has(1) ?? false, false);
      assert.equal(task.file.upperBounds?.has(1) ?? false, false);
      const before = await java('filter-uuid-keys', legacy);
      assert.deepEqual(before.filter(Boolean), []);
      await rewritten.compact({ paths: [task.file.path] });
      assert.deepEqual(await java('filter-uuid-keys', legacy), values);
    },
  );
}

for (const version of [1, 2, 3]) {
  test(`matches Java v${version
    } incremental append scans across overwrites and deletes`, async (t) => {
    const dir = await mkdtemp(join(tmpdir(), 'iceberg-java-incremental-'));
    t.after(() => rm(dir, { force: true, recursive: true }));
    await java('write', dir, String(version));
    let table = await LocalTable.open(dir);
    const from = table.metadata['current-snapshot-id'];
    table = await table.append([{ id: 10n }, { id: 11n }], { format: 'avro' });
    table = await table.deleteWhere({ op: 'eq', column: 'id', value: 10n });
    table = await table.replacePartitions([{ id: 12n }]);
    table = await table.compact({ selection: { rewriteAll: true } });
    table = await table.append([{ id: 20n }, { id: 1n }]);
    const to = table.metadata['current-snapshot-id'];
    const where = { op: 'gte', column: 'id', value: 10n };
    const options = { fromSnapshotExclusive: from, toSnapshot: to, where };
    const tasks = await table.planAppendFiles(options);
    const rows = await Array.fromAsync(
      table.scanAppends({ ...options, columns: ['id'] }),
    );
    assert.deepEqual(rows.map((row) => row.id).sort(), [10n, 11n, 20n]);
    const actual = [
      ...tasks.map((task) => 'file\t' + task.file.path),
      ...rows.map((row) => 'row\t' + row.id),
    ];
    assert.deepEqual(
      actual.sort(),
      (await java('scan-appends', dir, String(from), String(to), '10')).sort(),
    );
  });
}

test('exchanges dynamic partition overwrites with Apache Iceberg Java', async (
  t) => {
  const dir = await mkdtemp(join(tmpdir(), 'iceberg-partition-replacement-'));
  t.after(() => rm(dir, { force: true, recursive: true }));
  let table = await LocalTable.create(dir, schema, {
    formatVersion: 3,
    partitionSpec: {
      'spec-id': 0,
      fields: [
        {
          'source-id': 2,
          'field-id': 1000,
          name: 'part',
          transform: 'identity',
        },
      ],
    },
  });
  table = await table.append(
    [
      { id: 1n, message: 'left' },
      { id: 2n, message: 'right' },
    ],
    {
      partitionWriter: { mode: 'clustered' },
    },
  );
  table = await table.replacePartitions([{ id: 3n, message: 'left' }], {
    format: 'avro',
  });
  const [, , ...before] = await java('inspect', dir);
  assert.deepEqual(before, ['2\tright', '3\tleft']);
  await java('replace-partition', dir, '4', 'right');
  const after = await table.refresh();
  assert.equal(after.metadata.snapshots.at(-1).summary.operation, 'overwrite');
  assert.deepEqual((await Array.fromAsync(after.scan())).sort(compare), [
    { id: 3n, message: 'left' },
    { id: 4n, message: 'right' },
  ]);
});

test(
  'Java reads an atomic TypeScript keyed merge across table versions and write modes',
  async (t) => {
    const root = await mkdtemp(join(tmpdir(), 'iceberg-keyed-merge-java-'));
    t.after(() => rm(root, { recursive: true, force: true }));
    for (const [formatVersion, mode] of [
      [1, 'copy-on-write'],
      [2, 'merge-on-read'],
      [3, 'copy-on-write'],
      [3, 'merge-on-read'],
    ]) {
      const dir = join(root, `${formatVersion}-${mode}`);
      let table = await LocalTable.create(dir, schema, {
        formatVersion,
        properties: { 'write.merge.mode': mode },
      });
      table = await table.append([
        { id: 1n, message: 'before' },
        { id: 2n, message: 'remove' },
        { id: 3n, message: 'keep' },
      ]);
      table = await table.mergeInto(
        [
          { id: 1n, message: 'after' },
          { id: 2n, remove: true },
          { id: 4n, message: 'insert' },
        ],
        {
          keys: ['id'],
          whenMatched: (_target, source) =>
            source.remove
              ? { action: 'delete' }
              : { action: 'update', values: { message: source.message } },
        },
      );
      assert.equal(table.metadata.snapshots.length, 2);
      assert.deepEqual((await java('inspect', dir)).slice(2).sort(), [
        '1\tafter',
        '3\tkeep',
        '4\tinsert',
      ]);

      table = await table.mergeInto(
        [
          { id: 3n, message: 'changed by key' },
          { id: 5n, message: 'another insert' },
        ],
        { keys: ['id'] },
      );
      assert.equal(table.metadata.snapshots.length, 3);
      assert.deepEqual((await java('inspect', dir)).slice(2).sort(), [
        '1\tafter',
        '3\tchanged by key',
        '4\tinsert',
        '5\tanother insert',
      ]);
    }
  },
);

test(
  'matches Java snapshot, history, and file metadata table projections',
  async (t) => {
    const dir = await mkdtemp(join(tmpdir(), 'iceberg-metadata-tables-java-'));
    t.after(() => rm(dir, { recursive: true, force: true }));
    let table = await LocalTable.create(dir, schema, {
      formatVersion: 3,
      partitionSpec,
    });
    table = await table.append([
      { id: 1n, message: 'first' },
      { id: 2n, message: 'second' },
    ]);
    table = await table.append([{ id: 3n, message: 'third' }]);
    const [task] = await table.planFiles();
    table = await table.deletePositions([
      { path: task.file.path, position: 0n },
    ]);
    for (const [type, columns] of [
      ['snapshots', ['snapshot_id', 'parent_id', 'operation']],
      ['history', ['snapshot_id', 'parent_id', 'is_current_ancestor']],
      ['files', ['file_path', 'content', 'spec_id', 'record_count']],
    ]) {
      const rows = await Array.fromAsync(table.scanMetadata(type));
      const expected = rows
        .map((row) => columns.map((field) => String(row[field])).join('\t'))
        .sort();
      assert.deepEqual(
        (await java('inspect-metadata-table', dir, type, ...columns)).sort(),
        expected,
      );
    }
  },
);

test(
  'Java v1 manifests survive import, inline history, and upgrade',
  async (t) => {
    const dir = await mkdtemp(join(tmpdir(), 'iceberg-java-inline-v1-'));
    t.after(() => rm(dir, { force: true, recursive: true }));
    const schema7 = { ...schema, 'schema-id': 7 };
    let table = await LocalTable.create(dir, schema7, { formatVersion: 1 });
    const legacy = structuredClone(table.metadata);
    delete legacy.schemas;
    delete legacy['current-schema-id'];
    await writeFile(
      new URL(table.metadataLocation),
      stringifyIcebergJson(legacy),
    );
    const external = pathToFileURL(join(dir, 'incoming-manifest.avro')).href;
    await java('write-unassigned-v1-manifest', dir, external);
    table = await (await LocalTable.open(dir)).appendManifests([external]);
    const first = selectSnapshot(table.metadata);
    const [manifest] = await loadSnapshotManifests(localFileIO, first);
    assert.notEqual(manifest.path, external);
    assert.deepEqual((await java('inspect', dir)).slice(2), ['41\texternal']);
    await java('append', dir);
    table = await table.refresh();
    const metadata = structuredClone(table.metadata);
    delete metadata['current-schema-id'];
    delete metadata['default-spec-id'];
    delete metadata['default-sort-order-id'];
    const head = selectSnapshot(metadata);
    head.manifests = (await loadSnapshotManifests(localFileIO, head))
      .map((item) => item.path);
    delete head['manifest-list'];
    await writeFile(
      new URL(table.metadataLocation),
      stringifyIcebergJson(metadata),
    );
    table = await LocalTable.open(dir);
    table = await table.updateProperties({ owner: 'ts' });
    assert.deepEqual(
      (await java('inspect', dir)).slice(2).sort(),
      ['321\tmixed', '41\texternal'],
    );
    table = await table.upgrade(2);
    table = await table.append([{ id: 50n, message: 'new' }]);
    const list = readManifestList(await readFile(
      new URL(selectSnapshot(table.metadata)['manifest-list']),
    ));
    assert.equal(
      list.find((item) => item.path === manifest.path).snapshotId,
      first['snapshot-id'],
    );
    assert.deepEqual(
      await Array.fromAsync(table.scan({ snapshotId: first['snapshot-id'] })),
      [{ id: 41n, message: 'external' }],
    );
    assert.deepEqual(
      (await java('inspect', dir)).slice(2).sort(),
      ['321\tmixed', '41\texternal', '50\tnew'],
    );
  },
);

test('Java reopens an upgraded v1 table with recovered listed specs', async (t) => {
  const dir = await mkdtemp(join(tmpdir(), 'iceberg-java-listed-v1-'));
  t.after(() => rm(dir, { force: true, recursive: true }));
  let table = await LocalTable.create(dir, schema, {
    formatVersion: 1,
    properties: { 'commit.manifest-merge.enabled': 'false' },
  });
  table = await table.append([{ id: 1n, message: 'old' }]);
  table = await table.updatePartitionSpec(partitionSpec.fields);
  table = await table.append([{ id: 2n, message: 'new' }]);
  const metadata = structuredClone(table.metadata);
  delete metadata['partition-specs'];
  delete metadata['default-spec-id'];
  delete metadata['last-partition-id'];
  await writeFile(
    new URL(table.metadataLocation), stringifyIcebergJson(metadata),
  );
  await (await LocalTable.open(dir)).upgrade(2);
  assert.deepEqual(
    (await java('inspect', dir)).slice(2).sort(),
    ['1\told', '2\tnew'],
  );
});

for (const operation of ['append', 'upgrade']) {
  test(`Java reopens a v1 legacy ${operation} with a newly assigned spec ID`,
    async (t) => {
      const dir = await mkdtemp(join(tmpdir(), 'iceberg-java-unused-v1-spec-'));
      t.after(() => rm(dir, { force: true, recursive: true }));
      let table = await LocalTable.create(dir, schema, { formatVersion: 1 });
      table = await table.append([{ id: 1n, message: 'old' }]);
      const snapshotId = table.metadata['current-snapshot-id'];
      table = await table.updatePartitionSpec(partitionSpec.fields);
      const metadata = structuredClone(table.metadata);
      delete metadata['partition-specs'];
      delete metadata['default-spec-id'];
      delete metadata['last-partition-id'];
      await writeFile(
        new URL(table.metadataLocation), stringifyIcebergJson(metadata),
      );

      const legacy = await LocalTable.open(dir);
      const repaired = operation === 'append'
        ? await legacy.append([{ id: 2n, message: 'new' }])
        : await legacy.upgrade(2);
      assert.equal(repaired.metadata['default-spec-id'], 1);
      assert.deepEqual(repaired.metadata['partition-specs'].map(
        (spec) => spec['spec-id'],
      ), [0, 1]);
      const historical = await repaired.planFiles({ snapshotId });
      assert.deepEqual(historical.map((task) => task.specId), [0]);
      const expected = operation === 'append'
        ? ['1\told', '2\tnew'] : ['1\told'];
      assert.deepEqual((await java('inspect', dir)).slice(2).sort(), expected);
    },
  );
}

test('Java reopens writes to legacy v1 tables with listed specs', async (t) => {
  const dir = await mkdtemp(join(tmpdir(), 'iceberg-java-v1-listed-write-'));
  t.after(() => rm(dir, { force: true, recursive: true }));
  let table = await LocalTable.create(dir, schema, { formatVersion: 1 });
  table = await table.append([{ id: 1n, message: 'old' }]);
  const historical = table.metadata['current-snapshot-id'];
  table = await table.updatePartitionSpec(partitionSpec.fields);
  table = await table.append([{ id: 2n, message: 'current' }]);
  const metadata = structuredClone(table.metadata);
  delete metadata['partition-specs'];
  delete metadata['default-spec-id'];
  delete metadata['last-partition-id'];
  await writeFile(
    new URL(table.metadataLocation), stringifyIcebergJson(metadata),
  );
  const legacy = await LocalTable.open(dir);
  table = await legacy.transaction(async (tx) => {
    await tx.table.append([{ id: 3n, message: 'appended' }]);
    await tx.table.updatePartitionSpec([
      ...partitionSpec.fields,
      { 'source-id': 2, name: 'message_trunc', transform: 'truncate[4]' },
    ]);
  });
  assert.equal(table.metadata['default-spec-id'], 2);
  assert.deepEqual(
    await Array.fromAsync(table.scan({ snapshotId: historical })),
    [{ id: 1n, message: 'old' }],
  );
  assert.deepEqual(
    (await java('inspect', dir)).slice(2).sort(),
    ['1\told', '2\tcurrent', '3\tappended'],
  );
});

async function avroImport(directory, name, storedSchema, rows) {
  const path = pathToFileURL(join(directory, name + '.avro'));
  const bytes = encodeRows(storedSchema, rows);
  await writeFile(path, bytes);
  return {
    path: path.href,
    format: 'AVRO',
    recordCount: rows.length,
    fileSize: bytes.length,
  };
}

test('Java agrees on v2 same-commit deletes after a v1 upgrade', async (t) => {
  const dir = await mkdtemp(join(tmpdir(), 'iceberg-java-v2-sequences-'));
  t.after(() => rm(dir, { recursive: true, force: true }));
  let table = await LocalTable.create(dir, schema, { formatVersion: 1 });
  table = await table.append(
    [{ id: 1n, message: 'before upgrade' }], { format: 'avro' },
  );
  table = await table.upgrade(2);
  const data = await avroImport(dir, 'new', schema, [
    { id: 1n, message: 'survivor' },
    { id: 2n, message: 'position delete target' },
  ]);
  const equality = await avroImport(dir, 'equality', {
    ...schema,
    fields: [schema.fields[0]],
  }, [{ id: 1n }]);
  const position = await avroImport(dir, 'position', positionSchema, [
    { file_path: data.path, pos: 1n },
  ]);
  const result = await table.rowDelta({
    addDataFiles: [data],
    addDeleteFiles: [
      { ...equality, content: FileContent.EqualityDeletes, equalityIds: [1] },
      { ...position, content: FileContent.PositionDeletes },
    ],
  });
  const actual = (await result.planFiles())
    .map((task) => [
      task.dataSequenceNumber,
      task.deletes.map((deletion) => deletion.file.content),
    ])
    .sort(([left], [right]) => Number(left - right));
  assert.deepEqual(actual, [
    [0n, [FileContent.EqualityDeletes]],
    [1n, [FileContent.PositionDeletes]],
  ]);
  assert.deepEqual(await Array.fromAsync(result.scan()), [
    { id: 1n, message: 'survivor' },
  ]);
  assert.deepEqual((await java('inspect', dir)).slice(2), ['1\tsurvivor']);
});

test('imports v2 deletes in a retired spec after Java expires schemas', async (
  t) => {
  const dir = await mkdtemp(join(tmpdir(), 'iceberg-java-v2-delete-import-'));
  t.after(() => rm(dir, { recursive: true, force: true }));
  const source = { id: 3, name: 'p', type: 'int', required: true };
  const initial = { ...schema, fields: [...schema.fields, source] };
  const partition = { p: 3_000_000_000n };
  let table = await LocalTable.create(dir, initial, {
    formatVersion: 2,
    properties: { 'commit.manifest-merge.enabled': 'false' },
    partitionSpec: {
      'spec-id': 0,
      fields: [{
        'source-id': 3, 'field-id': 1000, name: 'p', transform: 'identity',
      }],
    },
  });
  table = await table.append([{ id: 1n, message: 'old', p: 7 }]);
  table = await table.updateSchema({
    ...initial,
    fields: [...schema.fields, { ...source, type: 'long' }],
  });
  table = await table.append([
    { id: 2n, message: 'position delete target', ...partition },
    { id: 3n, message: 'equality delete target', ...partition },
    { id: 4n, message: 'survivor', ...partition },
  ]);
  const target = (await table.planFiles()).find(
    ({ file }) => file.partition.p === partition.p,
  );
  table = await table.updatePartitionSpec([]);
  table = await table.updateSchema(schema);
  table = await table.append([{ id: 5n, message: 'latest' }]);
  await java('expire', dir, String(Date.now() + 1000), 'clean-metadata');
  const expired = await table.refresh();
  assert.deepEqual(expired.metadata.schemas, [expired.schema]);
  const position = await avroImport(dir, 'position', positionSchema, [
    { file_path: target.file.path, pos: 0n },
  ]);
  const equality = await avroImport(dir, 'equality', {
    ...schema,
    fields: [schema.fields[0]],
  }, [{ id: 3n }]);
  const result = await expired.rowDelta({
    addDeleteFiles: [
      {
        ...position,
        content: FileContent.PositionDeletes,
        specId: target.specId,
        partition,
      },
      {
        ...equality,
        content: FileContent.EqualityDeletes,
        equalityIds: [1],
        specId: target.specId,
        partition,
      },
    ],
  });
  assert.deepEqual(
    (await Array.fromAsync(result.scan())).sort(compare).map((row) => row.id),
    [1n, 4n, 5n],
  );
  assert.deepEqual((await java('inspect', dir)).slice(2).sort(), [
    '1\told', '4\tsurvivor', '5\tlatest',
  ]);
});

test('Java appends after TypeScript repairs ambiguous v1 sort metadata',
  async (t) => {
    const root = await mkdtemp(join(tmpdir(), 'iceberg-java-v1-sort-'));
    t.after(() => rm(root, { recursive: true, force: true }));
    const field = {
      'source-id': 1, transform: 'identity',
      direction: 'asc', 'null-order': 'nulls-first',
    };
    for (const version of [1, 2]) {
      const dir = join(root, String(version));
      let table = await LocalTable.create(dir, schema, {
        formatVersion: 1, sortOrder: { 'order-id': 1, fields: [field] },
      });
      table = await table.append([{ id: 1n, message: 'first' }]);
      table = await table.updateSortOrder([{ ...field, direction: 'desc' }]);
      const metadata = structuredClone(table.metadata);
      delete metadata['default-sort-order-id'];
      await writeFile(
        new URL(table.metadataLocation),
        stringifyIcebergJson(metadata),
      );
      const opened = await LocalTable.open(dir);
      const updated = version === 1
        ? await opened.updateProperties({ owner: 'ts' })
        : await opened.upgrade(2);
      assert.equal(updated.metadata['default-sort-order-id'], 0);
      assert.deepEqual(updated.metadata['sort-orders'], [
        ...metadata['sort-orders'], { 'order-id': 0, fields: [] },
      ]);
      const [before, , ...rows] = await java('inspect', dir);
      assert.equal(before, String(version));
      assert.deepEqual(rows, ['1\tfirst']);
      await java('append', dir);
      const appended = await updated.refresh();
      const after = (await Array.fromAsync(appended.scan())).sort(compare);
      assert.deepEqual(after, [
        { id: 1n, message: 'first' }, { id: 321n, message: 'mixed' },
      ]);
    }
  },
);

test('imports a Java v1 manifest with a fixed-width void partition',
  async (t) => {
    const dir = await mkdtemp(join(tmpdir(), 'iceberg-java-v1-void-'));
    t.after(() => rm(dir, { recursive: true, force: true }));
    const definition = {
      ...schema,
      fields: [...schema.fields, {
        id: 3, name: 'code', type: 'fixed[4]', required: false,
      }],
    };
    const field = {
      'source-id': 3, 'field-id': 1000, name: 'part', transform: 'identity',
    };
    let table = await LocalTable.create(dir, definition, {
      formatVersion: 1,
      partitionSpec: { 'spec-id': 0, fields: [field] },
    });
    table = await table.append([{ id: 1n, message: 'first', code: null }]);
    table = await table.updatePartitionSpec([{ ...field, transform: 'void' }]);
    const external = pathToFileURL(join(dir, 'incoming.avro')).href;
    await java('write-unassigned-v1-manifest', dir, external);
    table = await table.appendManifests([external]);
    const where = { op: 'eq', column: 'id', value: 41n };
    const [task] = await table.planFiles({ where });
    assert.deepEqual(task.file.partition, { part: null });
    assert.deepEqual(await Array.fromAsync(table.scan({ where })), [
      { id: 41n, message: 'external', code: null },
    ]);
    assert.deepEqual((await java('inspect', dir)).slice(2), [
      '1\tfirst', '41\texternal',
    ]);
  },
);

test(
  'Java reopens a v1 table after a rejected historical partition name collision',
  async (t) => {
    const dir = await mkdtemp(join(tmpdir(), 'iceberg-java-partition-name-'));
    t.after(() => rm(dir, { force: true, recursive: true }));
    const field = { ...partitionSpec.fields[0], name: 'old_bucket' };
    let table = await LocalTable.create(dir, schema, {
      formatVersion: 1, partitionSpec: { 'spec-id': 0, fields: [field] },
    });
    table = await table.append([{ id: 1n, message: 'historical' }]);
    table = await table.updatePartitionSpec([{ ...field, name: 'bucket' }]);
    await assert.rejects(
      table.updateSchema({
        ...schema,
        fields: [...schema.fields, {
          id: 3, name: 'old_bucket', type: 'string', required: false,
        }],
      }),
      /Partition field old_bucket in spec 0 conflicts/,
    );
    await assert.rejects(
      table.updateSchema({
        ...schema,
        fields: [schema.fields[0], { ...schema.fields[1], name: 'bucket' }],
      }),
      /Partition field bucket in spec 1 conflicts/,
    );
    await java('append', dir);
    table = await table.refresh();
    assert.equal(await table.countRows(), 2n);
    const [version, , ...rows] = await java('inspect', dir);
    assert.equal(version, '1');
    assert.deepEqual(rows, ['1\thistorical', '321\tmixed']);
  },
);

test(
  'Java reads an adopted v2 manifest and rewritten v3 delete manifests with stable lineage',
  async (t) => {
    const dir = await mkdtemp(join(tmpdir(), 'iceberg-java-adopted-manifest-'));
    t.after(() => rm(dir, { force: true, recursive: true }));
    let table = await LocalTable.create(dir, schema, { formatVersion: 3 });
    const filePath = pathToFileURL(join(dir, 'prewritten.avro')).href;
    const path = pathToFileURL(join(dir, 'incoming-manifest.avro')).href;
    await writeFile(
      new URL(filePath),
      encodeRows(schema, [
        { id: 1n, message: 'one' },
        { id: 2n, message: 'two' },
      ]),
    );
    const file = { ...(await table.describeDataFile(filePath)), content: 0 };
    await writeFile(
      new URL(path),
      encodeManifest(
        { version: 2, schema, spec: { 'spec-id': 0, fields: [] }, content: 0 },
        [
          {
            status: EntryStatus.Added,
            snapshotId: null,
            dataSequenceNumber: null,
            fileSequenceNumber: null,
            file,
          },
        ],
      ),
    );
    table = await table.appendManifests([path]);
    assert.deepEqual(await java('inspect-lineage', dir), [
      '1\t0\t1',
      '2\t1\t1',
    ]);
    table = await table.append([{ id: 3n, message: 'three' }]);
    table = await table.deletePositions([{ path: filePath, position: 0n }]);
    const added = (
      await table.planFiles({ where: { op: 'eq', column: 'id', value: 3n } })
    )[0].file;
    table = await table.deletePositions([{ path: added.path, position: 0n }]);
    const before = await java('inspect-lineage', dir);
    assert.deepEqual(before, ['2\t1\t1']);
    const rewritten = await table.rewriteManifests({ content: 'deletes' });
    assert.equal(
      selectSnapshot(rewritten.metadata).summary['manifests-created'],
      '1',
    );
    assert.deepEqual(await java('inspect-lineage', dir), before);
  },
);

test(
  'matches Java file-level changelogs for appends, overwrites, and whole-file removes',
  async (t) => {
    const dir = await mkdtemp(join(tmpdir(), 'iceberg-java-changelog-'));
    t.after(() => rm(dir, { force: true, recursive: true }));
    let table = await LocalTable.create(dir, schema, { formatVersion: 1 });
    table = await table.append([
      { id: 1n, message: 'old' },
      { id: 2n, message: 'carried' },
    ]);
    const from = selectSnapshot(table.metadata)['snapshot-id'];
    table = await table.updateWhere(
      { op: 'eq', column: 'id', value: 1n },
      { message: 'new' },
    );
    table = await table.compact({ selection: { rewriteAll: true } });
    table = await table.append([{ id: 3n, message: 'appended' }], {
      format: 'avro',
    });
    const file = (
      await table.planFiles({ where: { op: 'eq', column: 'id', value: 3n } })
    )[0].file.path;
    table = await table.removeFiles([file]);
    const to = selectSnapshot(table.metadata)['snapshot-id'];
    const actual = await Array.fromAsync(
      table.scanChanges({
        fromSnapshotExclusive: from,
        toSnapshot: to,
        mode: 'file',
      }),
    );
    assert.deepEqual(
      actual
        .map(({ type, snapshotId, ordinal, row }) =>
          [type, snapshotId, ordinal, row.id, row.message].join('\t'),
        )
        .sort(),
      (await java('scan-changes', dir, String(from), String(to))).sort(),
    );
  },
);

for (const version of [1, 2, 3]) {
  test(`exchanges v${version} manifest rewrites with Apache Iceberg Java`,
    async (t) => {
    const dir = await mkdtemp(join(tmpdir(), 'iceberg-java-manifest-rewrite-'));
    t.after(() => rm(dir, { force: true, recursive: true }));
    await java('write', dir, String(version));
    let table = await LocalTable.open(dir);
    table = await table.append(
      [
        { id: 10n, message: 'kept' },
        { id: 11n, message: 'deleted' },
      ],
      { format: 'avro' },
    );
    table = await table.deleteWhere({ op: 'eq', column: 'id', value: 11n });
    const normalize = (tasks) =>
      tasks.map(fileTask)
        .sort((a, b) => a.file.path.localeCompare(b.file.path));
    const before = normalize(await table.planFiles());
    const inspect = async () =>
      version === 3
        ? java('inspect-lineage', dir)
        : (await java('inspect', dir)).slice(2);
    const expected = await inspect();
    table = await table.rewriteManifests();
    assert.equal(
      selectSnapshot(table.metadata).summary['manifests-created'],
      '1',
    );
    assert.deepEqual(await inspect(), expected);
    assert.deepEqual(normalize(await table.planFiles()), before);
    await java('rewrite-manifests', dir);
    table = await table.refresh();
    assert.equal(selectSnapshot(table.metadata).summary.operation, 'replace');
    assert.deepEqual(normalize(await table.planFiles()), before);
    assert.deepEqual(await inspect(), expected);
  });
}

test(
  'matches Java automatic append merging and manifest compression in Iceberg v1–v3',
  async (t) => {
    const root = await mkdtemp(join(tmpdir(), 'iceberg-java-auto-merge-'));
    t.after(() => rm(root, { force: true, recursive: true }));
    for (const [formatVersion, compression, avroCodec] of [
      [1, 'uncompressed', 'null'],
      [2, 'snappy', 'snappy'],
      [3, 'zstd', 'zstandard'],
      [3, 'gzip', 'deflate'],
    ]) {
      const native = join(root, `typescript-${formatVersion}-${compression}`);
      const reference = join(root, `java-${formatVersion}-${compression}`);
      const properties = {
        'commit.manifest.min-count-to-merge': '2',
        'write.manifest.compression-codec': compression,
        ...(formatVersion === 3 && {
          'commit.manifest.target-size-bytes': '9223372036854775807',
        }),
      };
      let table = await LocalTable.create(native, schema, {
        formatVersion,
        properties,
      });
      await LocalTable.create(reference, schema, { formatVersion, properties });
      await java('append-merging', reference);
      const oracle = await LocalTable.open(reference);
      for (const id of [1, 2, 3]) {
        table = await table.append([{ id: BigInt(id), message: 'row ' + id }], {
          format: 'avro',
        });
      }
      const inspect = async (table) => {
        const result = [];
        for (const snapshot of table.metadata.snapshots) {
          const list = await loadSnapshotManifests(
            localFileIO,
            snapshot,
            table.metadata,
          );
          assert.equal(list.length, 1);
          const [manifest] = list;
          const spec = table.metadata['partition-specs'].find(
            (item) => item['spec-id'] === manifest.partitionSpecId,
          );
          const bytes = await localFileIO.read(manifest.path);
          assert.equal(
            decodeAvro(bytes).metadata['avro.codec'].toString(),
            avroCodec,
          );
          const entries = [...readManifest(bytes, manifest, spec)];
          const countOnly = IcebergTable.fromMetadataJson(
            stringifyIcebergJson(table.metadata),
            table.metadataLocation,
            {
              read(path, signal) {
                assert.equal(path, snapshot['manifest-list']);
                return localFileIO.read(path, signal);
              },
            },
          );
          assert.equal(
            await countOnly.countRows({ snapshotId: snapshot['snapshot-id'] }),
            entries.reduce(
              (count, entry) => count + entry.file.recordCount,
              0n,
            ),
          );
          result.push({
            counts: [
              manifest.addedFilesCount,
              manifest.existingFilesCount,
              manifest.deletedFilesCount,
            ],
            firstRowId: snapshot['first-row-id'],
            addedRows: snapshot['added-rows'],
            entries: entries.map((entry) => [
              entry.status,
              entry.dataSequenceNumber,
              entry.fileSequenceNumber,
              entry.file.firstRowId,
            ]),
          });
        }
        return result;
      };
      assert.deepEqual(await inspect(table), await inspect(oracle));
      const read = async (dir) =>
        formatVersion === 3
          ? java('inspect-lineage', dir)
          : (await java('inspect', dir)).slice(2);
      assert.deepEqual(await read(native), await read(reference));
    }
  },
);

test(
  'Java reads unchanged lineage after TypeScript compacts to Avro and Parquet',
  async (t) => {
    const dir = await mkdtemp(join(tmpdir(), 'iceberg-java-compaction-'));
    t.after(() => rm(dir, { force: true, recursive: true }));
    let table = await LocalTable.create(dir, schema, { formatVersion: 3 });
    table = await table.append(
      [
        { id: 1n, message: 'drop' },
        { id: 2n, message: 'avro' },
      ],
      { format: 'avro' },
    );
    table = await table.append([{ id: 3n, message: 'parquet' }]);
    table = await table.deleteWhere({ op: 'eq', column: 'id', value: 1n });
    const before = await java('inspect-lineage', dir);
    assert.deepEqual(before, ['2\t1\t1', '3\t2\t2']);
    for (const format of ['avro', 'parquet']) {
      table = await table.compact({ selection: { rewriteAll: true }, format });
      assert.deepEqual(await java('inspect-lineage', dir), before);
    }
  },
);

test('Java reads targeted Parquet compaction in Iceberg v1–v3', async (t) => {
  const root = await mkdtemp(
    join(tmpdir(), 'iceberg-java-targeted-compaction-'),
  );
  t.after(() => rm(root, { force: true, recursive: true }));
  for (const formatVersion of [1, 2, 3]) {
    const dir = join(root, String(formatVersion));
    let table = await LocalTable.create(dir, schema, { formatVersion });
    for (let id = 1n; id <= 6n; id++) {
      table = await table.append([{ id, message: 'value' }]);
    }
    if (formatVersion > 1) {
      const [{ file }] = await table.planFiles();
      table = await table.deletePositions([{ path: file.path, position: 0n }]);
    }
    const read = async () =>
      formatVersion === 3
        ? java('inspect-lineage', dir)
        : (await java('inspect', dir)).slice(2);
    const before = (await read()).sort();
    const preview = await table.planCompaction();
    assert.equal(preview.inputFiles, 6);
    assert.equal(preview.groups.length, 1);
    table = await table.compact({ expectedSnapshotId: preview.snapshotId });
    assert.equal((await table.planFiles()).length, 1);
    assert.deepEqual((await read()).sort(), before);
  }
});

test(
  'Java and TypeScript agree on capped and ordered compaction groups in v1 and v2',
  async (t) => {
    const root = await mkdtemp(
      join(tmpdir(), 'iceberg-java-capped-compaction-'),
    );
    t.after(() => rm(root, { force: true, recursive: true }));
    for (const formatVersion of [1, 2]) {
      const dir = join(root, String(formatVersion));
      let table = await LocalTable.create(dir, schema, { formatVersion });
      for (let id = 1n; id <= 6n; id++) {
        table = await table.append([{ id, message: 'value' }]);
      }
      const options = {
        selection: {
          rewriteAll: true,
          maxFileGroupInputFiles: 2,
          maxFilesToRewrite: 3,
          rewriteJobOrder: 'files-asc',
        },
      };
      const plan = await table.planCompaction(options);
      const javaGroups = (
        await java('plan-compaction-groups', dir, '2', '3', 'files-asc')
      ).map(Number);
      assert.deepEqual(javaGroups, [1, 2]);
      assert.deepEqual(
        plan.groups.map((group) => group.paths.length),
        javaGroups,
      );
      const rows = (await java('inspect', dir)).slice(2);
      const compacted = await table.compact({
        ...options,
        expectedSnapshotId: plan.snapshotId,
      });
      assert.equal((await compacted.planFiles()).length, 5);
      assert.deepEqual((await java('inspect', dir)).slice(2), rows);
    }
  },
);

test(
  'Java reads compacted v2 position deletes without rewriting the data files',
  async (t) => {
    const dir = await mkdtemp(
      join(tmpdir(), 'iceberg-java-rewrite-position-deletes-'),
    );
    t.after(() => rm(dir, { force: true, recursive: true }));
    let table = await LocalTable.create(dir, schema, { formatVersion: 2 });
    table = await table.append(
      [1n, 2n, 3n, 4n, 5n].map((id) => ({ id, message: 'value' })),
    );
    const [input] = await table.planFiles();
    table = await table.deletePositions([
      { path: input.file.path, position: 1n },
    ]);
    table = await table.deletePositions([
      { path: input.file.path, position: 3n },
    ]);
    const before = (await java('inspect', dir)).slice(2).sort();
    assert.deepEqual(
      before.map((row) => row.split('\t')[0]),
      ['1', '3', '5'],
    );
    const deleted = (await table.planFiles())[0].deletes;
    const sequence = deleted.reduce(
      (max, task) =>
        task.dataSequenceNumber > max ? task.dataSequenceNumber : max,
      0n,
    );
    table = await table.rewritePositionDeleteFiles({
      paths: deleted.map((task) => task.file.path),
    });
    const [rewritten] = await table.planFiles();
    assert.equal(rewritten.file.path, input.file.path);
    assert.equal(rewritten.deletes.length, 1);
    assert.equal(rewritten.deletes[0].dataSequenceNumber, sequence);
    assert.deepEqual((await java('inspect', dir)).slice(2).sort(), before);
  },
);

test('Java and TypeScript promote each other’s audit branch snapshots', async (
  t) => {
  const dir = await mkdtemp(join(tmpdir(), 'iceberg-java-fast-forward-'));
  t.after(() => rm(dir, { force: true, recursive: true }));
  let table = await LocalTable.create(dir, schema, { formatVersion: 3 });
  table = await table.append([{ id: 1n, message: 'main' }], { format: 'avro' });
  await java('audit-append', dir, 'java-audit', '2');
  table = await table.refresh();
  const validated = table.metadata.refs['java-audit']['snapshot-id'];
  table = await table.fastForwardBranch('main', 'java-audit', {
    expectedSnapshotId: validated,
  });
  assert.deepEqual((await java('inspect', dir)).slice(1), [
    String(validated),
    '1\tmain',
    '2\tjava audit',
  ]);
  table = await table.setRef('ts-audit', validated);
  table = await table.append([{ id: 3n, message: 'typescript audit' }], {
    branch: 'ts-audit',
  });
  const auditHead = table.metadata.refs['ts-audit']['snapshot-id'];
  const snapshots = table.metadata.snapshots;
  await java('fast-forward', dir, 'main', 'ts-audit');
  table = await table.refresh();
  assert.equal(table.metadata['current-snapshot-id'], auditHead);
  assert.deepEqual(table.metadata.snapshots, snapshots);
  assert.deepEqual(
    (await Array.fromAsync(table.scan({ lineage: true }))).sort(compare),
    [
      {
        id: 1n,
        message: 'main',
        _row_id: 0n,
        _last_updated_sequence_number: 1n,
      },
      {
        id: 2n,
        message: 'java audit',
        _row_id: 1n,
        _last_updated_sequence_number: 2n,
      },
      {
        id: 3n,
        message: 'typescript audit',
        _row_id: 2n,
        _last_updated_sequence_number: 3n,
      },
    ],
  );
});

test(
  'exchanges staged v3 appends and partition overwrites with Java cherry-pick',
  async (t) => {
    const dir = await mkdtemp(join(tmpdir(), 'iceberg-java-cherry-pick-'));
    t.after(() => rm(dir, { force: true, recursive: true }));
    const partition = {
      'spec-id': 0,
      fields: [
        {
          'source-id': 2,
          'field-id': 1000,
          name: 'region',
          transform: 'identity',
        },
      ],
    };
    let table = await LocalTable.create(dir, schema, {
      formatVersion: 3,
      partitionSpec: partition,
    });
    table = await table.append([{ id: 1n, message: 'east' }]);
    await java('stage-overwrite', dir, '2', 'east', 'java-overwrite');
    table = await table.refresh();
    const source = table.metadata.snapshots.at(-1)['snapshot-id'];
    assert.deepEqual((await java('inspect', dir)).slice(2), ['1\teast']);
    table = await table.append([{ id: 3n, message: 'west' }]);
    table = await table.cherryPick(source);
    assert.equal(
      table.metadata.snapshots.at(-1).summary['published-wap-id'],
      'java-overwrite',
    );
    assert.deepEqual((await java('inspect', dir)).slice(2), [
      '2\teast',
      '3\twest',
    ]);

    table = await table.append([{ id: 4n, message: 'west' }], {
      stageOnly: true,
      wapId: 'ts-append',
    });
    const staged = table.metadata.snapshots.at(-1)['snapshot-id'];
    table = await table.append([{ id: 5n, message: 'east' }]);
    await java('cherry-pick', dir, String(staged));
    table = await table.refresh();
    assert.equal(
      table.metadata.snapshots.at(-1).summary['source-snapshot-id'],
      String(staged),
    );
    assert.equal(
      table.metadata.snapshots.at(-1).summary['published-wap-id'],
      'ts-append',
    );
    const rows = (await Array.fromAsync(table.scan({ lineage: true }))).sort(
      compare,
    );
    assert.deepEqual(
      rows.map(
        (row) =>
          String(row.id) +
          '\t' +
          row._row_id +
          '\t' +
          row._last_updated_sequence_number,
      ),
      await java('inspect-lineage', dir),
    );
    assert.deepEqual(
      rows.map((row) => row.id),
      [2n, 3n, 4n, 5n],
    );
  },
);

test(
  'exchanges atomic schema and row transactions with Apache Iceberg Java',
  async (t) => {
    const dir = await mkdtemp(join(tmpdir(), 'iceberg-java-transaction-'));
    t.after(() => rm(dir, { force: true, recursive: true }));
    let table = await LocalTable.create(dir, schema, { formatVersion: 3 });
    table = await table.append([{ id: 1n, message: 'original' }]);
    table = await table.transaction(async (tx) => {
      await tx.table.updateSchema({
        ...schema,
        fields: [
          ...schema.fields,
          { id: 3, name: 'region', type: 'string', required: false },
        ],
      });
      await tx.table.append([
        { id: 2n, message: 'typescript', region: 'north' },
      ]);
      await tx.table.deleteWhere({ op: 'eq', column: 'id', value: 1n });
      await tx.table.updateProperties({ owner: 'typescript' });
    });
    assert.deepEqual(await java('inspect-transaction', dir), [
      'typescript',
      '2\ttypescript\tnorth',
    ]);
    const version = table.metadataVersion;
    await java('transaction', dir);
    table = await table.refresh();
    assert.equal(table.metadataVersion, version + 1);
    assert.equal(table.metadata.properties.owner, 'java');
    assert.deepEqual((await Array.fromAsync(table.scan())).sort(compare), [
      { id: 2n, message: 'typescript', region: 'north', audit: null },
      { id: 3n, message: 'java', region: 'south', audit: 'java transaction' },
    ]);
  },
);

test(
  'registers Java-written external Avro, Parquet, and ORC files as Iceberg data',
  async (t) => {
    const dir = await mkdtemp(join(tmpdir(), 'iceberg-java-external-files-'));
    t.after(() => rm(dir, { force: true, recursive: true }));
    const spec = {
      'spec-id': 0,
      fields: [
        {
          'source-id': 2,
          'field-id': 1000,
          name: 'region',
          transform: 'identity',
        },
      ],
    };
    let table = await LocalTable.create(dir, schema, {
      formatVersion: 3,
      partitionSpec: spec,
    });
    const paths = await java('write-external-files', dir);
    assert.equal(
      (await table.refresh()).metadataVersion,
      table.metadataVersion,
    );
    assert.deepEqual(await Array.fromAsync(table.scan()), []);
    const descriptors = [];
    for (const info of paths) {
      const [format, location, size, lower, splits] = info.split('\t');
      const file = await table.describeDataFile(location, { format });
      assert.deepEqual(file.partition, { region: 'external' });
      assert.equal(file.recordCount, 1n);
      assert.equal(file.valueCounts.get(1), 1n);
      if (size !== 'null') {
        assert.equal(file.columnSizes.get(1), BigInt(size));
      }
      if (lower !== 'null') {
        assert.equal(
          Buffer.from(file.lowerBounds.get(1)).toString('hex'),
          lower,
        );
      }
      if (format !== 'AVRO') {
        assert.deepEqual(file.splitOffsets, JSON.parse(splits).map(BigInt));
      }
      descriptors.push(file);
    }
    table = await table.appendFiles(descriptors);
    assert.deepEqual((await java('inspect', dir)).slice(2), [
      '1\texternal',
      '2\texternal',
      '3\texternal',
    ]);
    assert.deepEqual(
      (await table.planFiles()).map((task) => task.file.format).sort(),
      ['AVRO', 'ORC', 'PARQUET'],
    );
  },
);

test(
  'reads Java Avro, Parquet and ORC partition statistics and publishes files Java reads',
  async (t) => {
    const root = await mkdtemp(
      join(tmpdir(), 'iceberg-java-partition-statistics-'),
    );
    t.after(() => rm(root, { force: true, recursive: true }));
    for (const format of ['avro', 'parquet', 'orc']) {
      const dir = join(root, format);
      await java('write', dir, '3');
      const initial = await LocalTable.open(dir);
      await initial.append([{ id: 0n, message: 'typescript' }]);
      await java('write-partition-statistics', dir, format);
      let table = await LocalTable.open(dir);
      assert.ok(
        table.metadata['partition-statistics'][0]['statistics-path'].endsWith(
          '.' + format,
        ),
      );
      const javaStats = await table.readPartitionStatistics();
      assert.deepEqual(
        javaStats.map((stats) => stats.partition.id_bucket),
        [0, 2],
      );
      assert.deepEqual(
        javaStats.map((stats) => [
          stats.data_record_count,
          stats.total_record_count,
          stats.dv_count,
        ]),
        [
          [1n, null, 0],
          [2n, null, 0],
        ],
      );
      const statsScan = {
        columns: ['partition.id_bucket'],
        where: { op: 'gt', column: 'data_record_count', value: 1n },
      };
      assert.deepEqual(
        await Array.fromAsync(table.scanPartitionStatistics(statsScan)),
        [{ partition: { id_bucket: 2 } }],
      );
      const foreign = structuredClone(table.metadata);
      foreign['partition-specs'][0].fields[0].transform = 'external_bucket';
      const reads = [];
      const inspected = IcebergTable.fromMetadataJson(
        stringifyIcebergJson(foreign),
        table.metadataLocation,
        {
          ...localFileIO,
          async read(path) {
            reads.push(path);
            return localFileIO.read(path);
          },
          async readRange(path, offset, length) {
            reads.push(path);
            return localFileIO.readRange(path, offset, length);
          },
        },
      );
      assert.deepEqual(await inspected.readPartitionStatistics(), javaStats);
      assert.deepEqual(
        await Array.fromAsync(inspected.scanPartitionStatistics(statsScan)),
        [{ partition: { id_bucket: 2 } }],
      );
      assert.ok(
        reads.length > 0 && reads.every((path) => path.endsWith('.' + format)),
        'the stored schema should be read without manifests',
      );
      if (format === 'orc') {
        await java('encrypt-orc-partition-statistics', dir);
        table = await table.refresh();
        const [{ 'statistics-path': location }] =
          table.metadata['partition-statistics'];
        const orc = {
          async keyProvider(key) {
            assert.equal(key.location, location);
            return unwrapOrcFixtureKey(key);
          },
        };
        await assert.rejects(
          table.readPartitionStatistics(),
          /requires an encryption key/,
        );
        assert.deepEqual(
          await table.readPartitionStatistics({ orc }),
          javaStats,
        );
        assert.deepEqual(
          await Array.fromAsync(
            table.scanPartitionStatistics({ ...statsScan, orc }),
          ),
          [{ partition: { id_bucket: 2 } }],
        );
        const buffered = await IcebergTable.fromMetadata(
          table.metadataLocation,
          {
            read: localFileIO.read,
          },
        );
        assert.deepEqual(
          await buffered.readPartitionStatistics({ orc }),
          javaStats,
        );
      }
      table = await table.writePartitionStatistics({
        format: format === 'avro' ? 'avro' : 'parquet',
      });
      assert.equal(table.metadata['partition-statistics'].length, 1);
      assert.deepEqual(await java('inspect-partition-statistics', dir), [
        '0\t0\t1\t1\t1\t0',
        '0\t2\t2\t2\t2\t0',
      ]);
    }
  },
);

test(
  'matches exact Java DataSketches Theta payloads and publishes readable Puffin statistics',
  async (t) => {
    const dir = await mkdtemp(join(tmpdir(), 'iceberg-java-theta-'));
    t.after(() => rm(dir, { force: true, recursive: true }));
    let table = await LocalTable.create(dir, schema, { formatVersion: 3 });
    const text = 'multi-block string 雪 and more';
    table = await table.append([
      { id: 5n, message: text },
      { id: 8n, message: '' },
      { id: 5n },
      { id: 13n, message: text },
    ]);
    await java('write-theta-statistics', dir, 'id', 'message');
    table = await table.refresh();
    const javaFile = await table.readTableStatistics();
    const sketches = await table.computeDistinctValueStatistics([1, 2]);
    assert.deepEqual(
      sketches.map((blob) => blob.properties.ndv),
      ['3', '1'],
    );
    for (const [i, sketch] of sketches.entries()) {
      assert.equal(javaFile.blobs[i]['compression-codec'], 'zstd');
      assert.deepEqual(sketch.data, await javaFile.readBlob(i));
    }
    table = await table.writeTableStatistics(
      sketches.map((blob, index) =>
        index === 0 ? { ...blob, 'compression-codec': 'zstd' } : blob,
      ),
    );
    assert.equal(table.metadata.statistics.length, 1);
    assert.deepEqual(await java('inspect-theta-statistics', dir), [
      'apache-datasketches-theta-v1\t3\t3',
      'apache-datasketches-theta-v1\t1\t1',
    ]);
  },
);

test('Java decrypts v3 Puffin statistics and reads the sketches', async (t) => {
  const dir = await mkdtemp(
    join(tmpdir(), 'iceberg-java-encrypted-statistics-'),
  );
  t.after(() => rm(dir, { force: true, recursive: true }));
  const encryption = fixtureEncryption;
  let table = await LocalTable.create(dir, schema, {
    formatVersion: 3,
    properties: { 'encryption.key-id': fixtureMasterKeyId },
  });
  table = await table.append(
    [1n, 2n, 2n, 3n].map((id) => ({ id, message: 'value' })),
    { encryption },
  );
  table = await table.writeDistinctValueStatistics([1], {
    encryption,
    encrypt: true,
  });
  const [descriptor] = table.metadata.statistics;
  const encoded = Buffer.from(descriptor['key-metadata'], 'base64');
  const key = await unwrapSnapshotKey(
    table.metadata,
    encoded.subarray(4).toString(),
    encryption,
    'Puffin statistics',
  );
  assert.deepEqual(
    await java(
      'inspect-theta-statistics',
      dir,
      Buffer.from(key).toString('base64'),
    ),
    ['apache-datasketches-theta-v1\t3\t3'],
  );
});

test('matches the bytes and estimate of a sampled Java Alpha sketch', async (
  t) => {
  const dir = await mkdtemp(join(tmpdir(), 'iceberg-java-alpha-'));
  t.after(() => rm(dir, { force: true, recursive: true }));
  let table = await LocalTable.create(dir, schema, { formatVersion: 2 });
  const records = Array.from({ length: 30_000 }, (_, i) => ({
    id: 9_007_199_254_740_993n + BigInt(i % 20_000),
  }));
  table = await table.append(records, { format: 'avro' });
  await java('write-theta-statistics', dir);
  table = await table.refresh();
  const javaFile = await table.readTableStatistics();
  const [sketch] = await table.computeDistinctValueStatistics([1]);
  assert.equal(sketch.data[0], 3);
  assert.deepEqual(sketch.data, await javaFile.readBlob(0));
  assert.equal(sketch.properties.ndv, javaFile.blobs[0].properties.ndv);
  assert.ok(Math.abs(Number(sketch.properties.ndv) - 20_000) < 1_000);
  await table.writeDistinctValueStatistics([1]);
  const estimate = sketch.properties.ndv;
  assert.deepEqual(await java('inspect-theta-statistics', dir), [
    `apache-datasketches-theta-v1\t${estimate}\t${estimate}`,
  ]);
});

for (const formatVersion of [1, 2, 3]) {
  test(`Java reads v${formatVersion} predicate deletes on Java-written data`,
    async (t) => {
    const dir = await mkdtemp(join(tmpdir(), 'iceberg-predicate-delete-java-'));
    t.after(() => rm(dir, { force: true, recursive: true }));
    await java('write', dir, String(formatVersion));
    let table = await LocalTable.open(dir);
    const before = table.metadata['current-snapshot-id'];
    table = await table.deleteWhere({
      op: 'eq',
      column: 'message',
      value: 'java parquet',
    });
    const [, , ...visible] = await java('inspect', dir);
    assert.deepEqual(visible, ['-9223372036854775807\tjava avro']);
    assert.deepEqual(
      (await Array.fromAsync(table.scan({ snapshotId: before }))).sort(compare),
      javaRows,
    );
  });

  test(`Java reads v${formatVersion} atomic row updates on Java-written data`,
    async (t) => {
    const dir = await mkdtemp(join(tmpdir(), 'iceberg-update-java-'));
    t.after(() => rm(dir, { force: true, recursive: true }));
    await java('write', dir, String(formatVersion));
    let table = await LocalTable.open(dir);
    table = await table.updateWhere(
      { op: 'eq', column: 'message', value: 'java parquet' },
      { id: 5n, message: 'updated' },
      { format: 'parquet' },
    );
    const [, current, ...visible] = await java('inspect', dir);
    assert.equal(BigInt(current), table.metadata['current-snapshot-id']);
    assert.deepEqual(visible, [
      '-9223372036854775807\tjava avro',
      '5\tupdated',
    ]);
    if (formatVersion === 3) {
      assert.deepEqual(await java('inspect-lineage', dir), [
        '-9223372036854775807\t1\t2',
        '5\t0\t3',
      ]);
    }
  });
}

test(
  'matches Java file planning on a bucketed table written without column metrics',
  async (t) => {
    const dir = await mkdtemp(join(tmpdir(), 'iceberg-java-planning-'));
    t.after(() => rm(dir, { force: true, recursive: true }));
    await java('write-planning', dir);
    const local = await LocalTable.open(dir);
    const snapshot = selectSnapshot(local.metadata);
    const manifests = await loadSnapshotManifests(localFileIO, snapshot);
    const opened = new Set();
    const table = await IcebergTable.fromMetadata(local.metadataLocation, {
      read(path) {
        opened.add(path);
        return localFileIO.read(path);
      },
    });
    const where = { op: 'eq', column: 'id', value: 1n };
    const expected = (await java('plan-id', dir, '1')).sort();
    assert.equal(expected.length, 2);
    assert.deepEqual(
      (await table.planFiles({ where })).map((task) => task.file.path).sort(),
      expected,
    );
    assert.equal(
      manifests.filter((manifest) => opened.has(manifest.path)).length,
      2,
    );
    assert.equal(manifests.length, 3);
    assert.deepEqual(await Array.fromAsync(table.scan({ where })), [
      { id: 1n, message: 'match' },
    ]);
  },
);

test(
  'matches Java nested-field scan planning and projection on Java-written files',
  async (t) => {
    const dir = await mkdtemp(join(tmpdir(), 'iceberg-java-nested-'));
    t.after(() => rm(dir, { force: true, recursive: true }));
    await java('write-nested', dir);
    const table = await LocalTable.open(dir);
    const where = { op: 'eq', column: 'info.code', value: 'match' };
    const tasks = await table.planFiles({ where });
    const selected = tasks.map((task) => 'file\t' + task.file.path);
    assert.equal(selected.length, 2);
    const parquet = tasks.find(({ file }) => file.format === 'PARQUET').file;
    const [group] = parquetMetadata(
      await localFileIO.read(parquet.path),
    ).row_groups;
    const chunk = (name) =>
      group.columns.find(
        ({ meta_data: columnMetadata }) =>
          columnMetadata.path_in_schema.at(-1) === name,
      ).meta_data;
    const blob = chunk('blob');
    const score = chunk('score');
    const reads = [];
    const opened = await IcebergTable.fromMetadata(table.metadataLocation, {
      ...localFileIO,
      readRange(path, offset, length) {
        if (path === parquet.path) {
          reads.push([offset, offset + BigInt(length)]);
        }
        return localFileIO.readRange(path, offset, length);
      },
    });
    const rows = await Array.fromAsync(
      opened.scan({ where, columns: ['id', ['info', 'score']] }),
    );
    assert.deepEqual(rows.sort(compare), [
      { id: 1n, info: { score: 0 } },
      { id: 2n, info: { score: 10 } },
    ]);
    assert.ok(blob.total_compressed_size > 8192n);
    assert.ok(
      reads.some(
        ([start, end]) =>
          start <= score.data_page_offset && end > score.data_page_offset,
      ),
    );
    assert.ok(
      reads.reduce((bytes, [start, end]) => bytes + end - start, 0n) <
        blob.total_compressed_size,
    );
    const lines = [
      ...selected,
      ...rows.map((row) => `row\t${row.id}\t${row.info.score}`),
    ];
    const reference = await java('scan-nested', dir, 'match');
    assert.deepEqual(lines.sort(), reference.sort());
    const files = new Set(
      (await table.planFiles()).map((task) => task.file.path),
    );
    const countOnly = await IcebergTable.fromMetadata(table.metadataLocation, {
      read(path, signal) {
        assert.ok(!files.has(path));
        return localFileIO.read(path, signal);
      },
    });
    assert.equal(
      await countOnly.countRows({ where }),
      BigInt(reference.filter((line) => line.startsWith('row\t')).length),
    );
    const isNull = { op: 'is-null', column: ['info', 'code'] };
    const nulls = await Array.fromAsync(
      table.scan({
        where: isNull,
        columns: ['id', 'info.score'],
      }),
    );
    assert.deepEqual(nulls, [{ id: 4n, info: null }]);
    assert.equal(await countOnly.countRows({ where: isNull }), 1n);

    const expected = [
      [1n, 'match', 0, 0],
      [2n, 'match', 10, 1],
      [3n, 'skip', 0, 2],
      [4n, null, null, null],
    ];
    for (let replay = 0; replay < 3; replay++) {
      const batches = await Array.fromAsync(scanArrow(table, { batchSize: 3 }));
      assert.deepEqual(
        batches.map((batch) => batch.numRows),
        [3, 1],
      );
      const rows = batches.flatMap((batch) => {
        const info = batch.getChild('info');
        return Array.from(batch.getChild('id'), (id, i) => {
          if (!info.isValid(i)) {
            return [id, null, null, null];
          }
          const blob = info.getChild('blob').get(i);
          const first = Buffer.from(blob).readInt32BE();
          blob.fill(0xff);
          return [
            id,
            info.getChild('code').get(i),
            info.getChild('score').get(i),
            first,
          ];
        });
      });
      assert.deepEqual(
        rows.sort(([a], [b]) => Number(a - b)),
        expected,
      );
    }
  },
);

test('matches Java nested Parquet counts and truncated bounds', async (t) => {
  const dir = await mkdtemp(join(tmpdir(), 'iceberg-java-metrics-'));
  t.after(() => rm(dir, { force: true, recursive: true }));
  await java('write-metrics', dir);
  let table = await LocalTable.open(dir);
  const rows = await Array.fromAsync(table.scan());
  const [{ file: javaFile }] = await table.planFiles();
  table = await table.append(rows, { format: 'parquet' });
  const [{ file: written }] = (await table.planFiles()).filter(
    (task) => task.file.path !== javaFile.path,
  );
  const normalized = (map) =>
    new Map(
      [...(map ?? [])].map(([id, value]) => [
        id,
        value instanceof Uint8Array
          ? Buffer.from(value).toString('hex')
          : value,
      ]),
    );
  for (const name of [
    'valueCounts',
    'nullCounts',
    'nanCounts',
    'lowerBounds',
    'upperBounds',
  ]) {
    assert.deepEqual(
      normalized(written[name]),
      normalized(javaFile[name]),
      name,
    );
  }
  assert.deepEqual(
    [...written.columnSizes.keys()].sort(),
    [...javaFile.columnSizes.keys()].sort(),
  );
  const [, ...javaIds] = await java(
    'scan-transform',
    dir,
    stringifyIcebergJson({ type: 'gt-eq', term: 'id', value: 1n }),
  );
  assert.equal(javaIds.length, 4);
  const guarded = await IcebergTable.fromMetadata(table.metadataLocation, {
    read(path, signal) {
      assert.ok(
        path !== javaFile.path && path !== written.path,
        'Manifest metrics should avoid opening matching data files',
      );
      return localFileIO.read(path, signal);
    },
  });
  assert.equal(
    await guarded.countRows({ where: { op: 'gte', column: 'id', value: 1n } }),
    BigInt(javaIds.length),
  );
  for (const code of [rows.find((row) => row.info)?.info.code, 'zebra']) {
    const expected = (await java('scan-nested', dir, code))
      .filter((line) => line.startsWith('file\t'))
      .sort();
    const selected = await table.planFiles({
      where: { op: 'eq', column: 'info.code', value: code },
    });
    assert.deepEqual(
      selected.map((task) => 'file\t' + task.file.path).sort(),
      expected,
    );
  }
});

test(
  'reads packed Arrow lists and structs from Java Parquet and Avro across batches',
  async (t) => {
    for (const pageVersion of ['v1', 'v2']) {
      const dir = await mkdtemp(join(tmpdir(), 'iceberg-java-packed-nested-'));
      t.after(() => rm(dir, { recursive: true, force: true }));
      await java('write-packed-nested', dir, pageVersion);
      const table = await LocalTable.open(dir);
      const expected = Array.from({ length: 519 }, (_, id) => ({
        id,
        profile:
          id % 5 ? { tag: id % 3 ? '雪-' + (id % 7) : '', rank: -id } : null,
        labels: (() => {
          if (id % 7) {
            if (id % 11) {
              return [null, id % 3 ? '🍵-' + (id % 13) : '', null];
            }
            return [];
          }
          return null;
        })(),
        keys: id % 3 ? ['', 'é-' + (id % 17)] : [],
      }));
      for (const batchSize of [31, 113, 8192]) {
        const batches = await Array.fromAsync(
          scanArrow(table, { batchSize, fileConcurrency: 3 }),
        );
        const actual = batches.flatMap((batch) => {
          const profile = batch.getChild('profile');
          const labels = batch.getChild('labels');
          const keys = batch.getChild('keys');
          return Array.from(batch.getChild('id'), (id, row) => ({
            id,
            profile: profile.isValid(row)
              ? {
                  tag: profile.getChild('tag').get(row),
                  rank: profile.getChild('rank').get(row),
                }
              : null,
            labels: labels.isValid(row) ? Array.from(labels.get(row)) : null,
            keys: Array.from(keys.get(row)),
          }));
        });
        assert.deepEqual(
          actual.sort((left, right) => left.id - right.id),
          expected,
        );
        const first = batches[0];
        first.getChild('profile').getChild('rank').data[0].values.fill(123);
        first.getChild('labels').data[0].valueOffsets.fill(0);
        first.getChild('keys').data[0].children[0].values.fill(0);
      }
      assert.deepEqual(
        (await Array.fromAsync(table.scan())).sort(
          (left, right) => left.id - right.id,
        ),
        expected,
      );
    }
  },
);

test(
  'reads Java shredded Parquet Variants and writes them back losslessly',
  async (t) => {
    const dir = await mkdtemp(join(tmpdir(), 'iceberg-java-variants-'));
    t.after(() => rm(dir, { force: true, recursive: true }));
    await java('write-variants', dir);
    let table = await LocalTable.open(dir);
    const values = (await Array.fromAsync(table.scan())).sort(compare);
    assert.equal(values.length, 6);
    assert.equal(values[0].payload, null);
    assert.deepEqual([...values[1].payload.value], [0]);
    const mixed = values[2].payload;
    assert.ok(mixed.value.length > 40);
    const before = await java('inspect-variants', dir);
    assert.match(
      before[2],
      /DECIMAL16\(-123456789012345678901234567890123456\.78\)/,
    );
    assert.match(before[2], /TIMESTAMPTZ_NANOS\(-9007199254740993\)/);
    assert.match(
      before[2],
      /events=\[STRING\(opened\), NULL\(null\), BOOLEAN_TRUE\(true\)\]/,
    );
    assert.match(before[2], /a\.b=INT32\(-31\)/);
    assert.match(before[2], /__proto__=STRING\(literal field\)/);
    table = await table.append(
      values.map((row) => ({ ...row, id: row.id + 10n })),
    );
    table = await table.append(
      values.map((row) => ({ ...row, id: row.id + 20n })),
      { format: 'avro' },
    );
    assert.deepEqual(await java('inspect-variants', dir), [
      ...before,
      ...before.map((row, i) => `${i + 10}${row.slice(row.indexOf('\t'))}`),
      ...before.map((row, i) => `${i + 20}${row.slice(row.indexOf('\t'))}`),
    ]);
    const rows = (await Array.fromAsync(table.scan())).sort(compare);
    for (const [index, original] of values.entries()) {
      const parquet = rows[index + 6].payload;
      const avro = rows[index + 12].payload;
      if (original.payload === null) {
        assert.equal(parquet, null);
        assert.equal(avro, null);
      } else {
        assert.deepEqual([...parquet.metadata], [...original.payload.metadata]);
        assert.deepEqual([...parquet.value], [...original.payload.value]);
        assert.deepEqual([...avro.metadata], [...original.payload.metadata]);
        assert.deepEqual([...avro.value], [...original.payload.value]);
      }
    }

    const fields = variantObjectMembers(
      mixed.value,
      variantDictionary(mixed.metadata),
    );
    const event = Uint8Array.of(25, ...Buffer.from('opened'));
    const events = Uint8Array.of(3, 1, 0, event.length, ...event);
    fields.set('events', { id: fields.get('events').id, bytes: events });
    const sample = {
      id: 29n,
      payload: { metadata: mixed.metadata, value: encodeVariantObject(fields) },
    };
    table = await table.updateProperties({
      'write.parquet.shred-variants': 'true',
      'write.parquet.variant-inference-buffer-size': '1',
    });
    table = await table.append([
      sample,
      ...values.map((row) => ({ ...row, id: row.id + 30n })),
    ]);
    const latest = (await table.planFiles()).find(
      (task) =>
        task.dataSequenceNumber === table.metadata['last-sequence-number'],
    );
    const tree = parquetSchema(
      parquetMetadata(await localFileIO.read(latest.file.path)),
    );
    const typed = tree.children[1].children.find(
      (field) => field.element.name === 'typed_value',
    );
    assert.deepEqual(
      typed.children.map((field) => field.element.name),
      ['__proto__', 'a.b', 'amount', 'count', 'events', 'occurred', 'other'],
    );
    const eventList = typed.children.find(
      (field) => field.element.name === 'events',
    ).children[1];
    assert.equal(eventList.element.logical_type.type, 'LIST');
    const narrow = (value) => ({
      metadata: Uint8Array.of(1, 0, 0),
      value: Uint8Array.from(value),
    });
    table = await table.append([{ id: 36n, payload: narrow([12, 247]) }]);
    table = await table.append([{ id: 37n, payload: narrow([16, 0, 255]) }]);
    assert.deepEqual((await java('inspect-variants', dir)).slice(rows.length), [
      '29' +
        before[2]
          .slice(before[2].indexOf('\t'))
          .replace(
            'STRING(opened), NULL(null), BOOLEAN_TRUE(true)',
            'STRING(opened)',
          ),
      ...before.map((row, i) => `${i + 30}${row.slice(row.indexOf('\t'))}`),
      '36\tINT8(-9)',
      '37\tINT16(-256)',
    ]);

    const encryptedDir = join(dir, 'encrypted');
    let encrypted = await LocalTable.create(
      encryptedDir,
      {
        type: 'struct',
        'schema-id': 0,
        fields: [
          schema.fields[0],
          { id: 2, name: 'payload', type: 'variant', required: false },
        ],
      },
      {
        formatVersion: 3,
        properties: {
          'write.parquet.shred-variants': 'true',
          'encryption.key-id': fixtureMasterKeyId,
        },
      },
    );
    encrypted = await encrypted.append(
      [{ id: 38n, payload: narrow([12, 247]) }],
      { encryption: fixtureEncryption },
    );
    await encrypted.append([{ id: 39n, payload: narrow([16, 0, 255]) }], {
      encryption: fixtureEncryption,
    });
    assert.deepEqual(await java('inspect-encrypted-variants', encryptedDir), [
      '38\tINT8(-9)',
      '39\tINT16(-256)',
    ]);
  },
);

test('Java reads Parquet Variant values built from JavaScript objects', async (
  t) => {
  const dir = await mkdtemp(join(tmpdir(), 'iceberg-java-variant-input-'));
  t.after(() => rm(dir, { force: true, recursive: true }));
  let table = await LocalTable.create(
    dir,
    {
      ...schema,
      fields: [
        schema.fields[0],
        { id: 2, name: 'payload', type: 'variant', required: false },
      ],
    },
    { formatVersion: 3 },
  );
  const count = 9_007_199_254_740_993n;
  const value = {
    events: [{ count }, null, true],
    ['__proto__']: 'literal',
    ratio: -0,
  };
  const rows = [
    { id: 1n, payload: null },
    { id: 2n, payload: encodeVariant(null) },
    { id: 3n, payload: encodeVariant(value) },
  ];
  table = await table.append(rows);
  table = await table.updateProperties({
    'write.parquet.shred-variants': 'true',
  });
  await table.append(rows.map((row) => ({ ...row, id: row.id + 3n })));
  const expected =
    '{__proto__=STRING(literal), ' +
    'events=[{count=INT64(9007199254740993)}, NULL(null), ' +
    'BOOLEAN_TRUE(true)], ratio=DOUBLE(-0.0)}';
  assert.deepEqual(await java('inspect-variants', dir), [
    '1\tSQL_NULL',
    '2\tNULL(null)',
    '3\t' + expected,
    '4\tSQL_NULL',
    '5\tNULL(null)',
    '6\t' + expected,
  ]);
});

test(
  'Java reads the first and later batches of a TypeScript shredded Parquet file',
  async (t) => {
    const dir = await mkdtemp(join(tmpdir(), 'iceberg-java-variant-rolling-'));
    t.after(() => rm(dir, { force: true, recursive: true }));
    const table = await LocalTable.create(
      dir,
      {
        ...schema,
        fields: [
          schema.fields[0],
          { id: 2, name: 'payload', type: 'variant', required: false },
        ],
      },
      {
        formatVersion: 3,
        properties: {
          'write.parquet.shred-variants': 'true',
          'write.parquet.variant-inference-buffer-size': '1',
        },
      },
    );
    function* rows() {
      yield {
        id: 0n,
        payload: encodeVariant({ count: 9_007_199_254_740_993n }),
      };
      for (let id = 1n; id < 100_000n; id++) {
        yield { id, payload: null };
      }
      yield {
        id: 100_000n,
        payload: encodeVariant({ count: 'late', extra: true }),
      };
    }
    const written = await table.append(rows());
    assert.equal((await written.planFiles()).length, 1);
    const filter = stringifyIcebergJson({
      type: 'in',
      term: 'id',
      values: [0n, 100_000n],
    });
    assert.deepEqual(await java('inspect-variants', dir, filter), [
      '0\t{count=INT64(9007199254740993)}',
      '100000\t{count=STRING(late), extra=BOOLEAN_TRUE(true)}',
    ]);
  },
);

test(
  'decodes Java-written Parquet Variants and re-encodes exact scalars for Java',
  async (t) => {
    const dir = await mkdtemp(join(tmpdir(), 'iceberg-java-variant-decode-'));
    t.after(() => rm(dir, { force: true, recursive: true }));
    await java('write-variants', dir);
    const table = await LocalTable.open(dir);
    const rows = (await Array.fromAsync(table.scan())).sort(compare);
    assert.equal(rows[0].payload, null);
    assert.equal(decodeVariant(rows[1].payload), null);
    const value = decodeVariant(rows[2].payload);
    assert.deepEqual(value, {
      ['__proto__']: 'literal field',
      'a.b': -31n,
      amount: {
        type: 'decimal',
        unscaled: -12345678901234567890123456789012345678n,
        scale: 2,
      },
      count: 9_223_372_036_854_775_807n,
      events: ['opened', null, true],
      occurred: { type: 'timestamptz_ns', value: -9_007_199_254_740_993n },
      other: 'unshredded',
    });
    const before = await java('inspect-variants', dir);
    await table.append([
      { id: 12n, payload: encodeVariant(value) },
      {
        id: 13n,
        payload: encodeVariant(
          variantScalar({ type: 'decimal', unscaled: 1n, scale: 20 }),
        ),
      },
    ]);
    assert.deepEqual((await java('inspect-variants', dir)).slice(-2), [
      '12' +
        before[2]
          .slice(before[2].indexOf('\t'))
          .replace('INT32(-31)', 'INT64(-31)'),
      '13\tDECIMAL4(1E-20)',
    ]);
  },
);

test(
  'exchanges exact Variant manifest bounds with Java and uses them to prune files',
  async (t) => {
    const dir = await mkdtemp(join(tmpdir(), 'iceberg-java-variant-bounds-'));
    t.after(() => rm(dir, { recursive: true, force: true }));
    await java('write-variant-bounds', dir);
    let table = await LocalTable.open(dir);
    const javaBound =
      'PARQUET\t{$=INT64(9007199254740993)}\t{$=INT64(9007199254740995)}';
    assert.deepEqual(await java('inspect-variant-bounds', dir), [javaBound]);
    const lower = 9_007_199_254_740_993n;
    const value = (number) => {
      const bytes = Buffer.alloc(9);
      bytes[0] = 24;
      bytes.writeBigInt64LE(number, 1);
      return { metadata: Uint8Array.of(1, 0, 0), value: bytes };
    };
    table = await table.append(
      [
        { id: 4n, payload: value(5n) },
        { id: 5n, payload: value(8n) },
      ],
      { format: 'avro' },
    );
    assert.deepEqual(await java('inspect-variant-bounds', dir), [
      'AVRO\t{$=INT64(5)}\t{$=INT64(8)}',
      javaBound,
    ]);
    const where = {
      op: 'gte',
      left: {
        type: 'extract',
        source: { type: 'reference', id: 2 },
        path: [],
        'data-type': 'long',
      },
      right: { type: 'literal', value: lower + 1n },
    };
    assert.deepEqual(
      (await table.planFiles({ where })).map((task) => task.file.format),
      ['PARQUET'],
    );
    assert.deepEqual(
      await Array.fromAsync(table.scan({ where, columns: ['id'] })),
      [{ id: 2n }, { id: 3n }],
    );
  },
);

test(
  'TypeScript and Java advance the same totals from a shared branch parent',
  async (t) => {
    const root = await mkdtemp(join(tmpdir(), 'iceberg-snapshot-totals-java-'));
    t.after(() => rm(root, { recursive: true, force: true }));
    let table = await LocalTable.create(root, schema, { formatVersion: 3 });
    table = await table.append(
      [
        { id: 1n, message: 'one' },
        { id: 2n, message: 'two' },
      ],
      { format: 'avro' },
    );
    const parent = table.metadata['current-snapshot-id'];
    table = await table.setRef('ts-writes', parent);
    table = await table.setRef('java-writes', parent);
    table = await table.append([
      { id: 3n, message: 'main' },
      { id: 4n, message: 'main' },
    ]);
    table = await table.append([{ id: 321n, message: 'mixed' }], {
      branch: 'ts-writes',
      format: 'avro',
    });
    await java('append-to-branch', root, 'java-writes');
    table = await table.refresh();
    const counts = {};
    for (const ref of ['ts-writes', 'java-writes']) {
      const snapshot = selectSnapshot(table.metadata, { ref });
      assert.equal(snapshot['parent-snapshot-id'], parent);
      const tasks = await table.planFiles({ ref });
      const bytes = tasks.reduce(
        (total, { file }) => total + file.fileSize,
        0n,
      );
      assert.equal(snapshot.summary['total-files-size'], String(bytes));
      counts[ref] = Object.fromEntries(
        Object.entries(snapshot.summary).filter(
          ([key]) => key.startsWith('total-') && key !== 'total-files-size',
        ),
      );
    }
    assert.deepEqual(counts['ts-writes'], counts['java-writes']);
    assert.deepEqual(counts['ts-writes'], {
      'total-records': '3',
      'total-data-files': '2',
      'total-delete-files': '0',
      'total-position-deletes': '0',
      'total-equality-deletes': '0',
    });
    assert.equal(selectSnapshot(table.metadata).summary['total-records'], '4');
  },
);

test(
  'Java verifies checksums and reads all-null Parquet V2 pages written by TypeScript',
  async (t) => {
    const root = await mkdtemp(
      join(tmpdir(), 'iceberg-parquet-null-page-java-'),
    );
    t.after(() => rm(root, { recursive: true, force: true }));
    const rows = Array.from({ length: 128 }, (_, index) => ({
      id: BigInt(index),
      message: index % 4 === 3 ? String(index) : null,
    }));
    let table = await LocalTable.create(root, schema, {
      formatVersion: 3,
      properties: {
        'write.parquet.page-version': 'v2',
        'write.parquet.page-row-limit': '3',
        'write.parquet.compression-codec': 'uncompressed',
        'parquet.enable.dictionary': 'false',
      },
    });
    table = await table.append(rows);
    const [{ file }] = await table.planFiles();
    await java('verify-parquet-page-checksums', fileURLToPath(file.path));
    const [version, snapshot, ...actual] = await java('inspect', root);
    assert.equal(version, '3');
    assert.equal(snapshot, String(table.metadata['current-snapshot-id']));
    assert.deepEqual(
      actual,
      rows.map(({ id, message }) => `${id}\t${message}`),
    );
  },
);

test(
  'Java reads row-capped TypeScript Parquet v1 and v2 pages in Iceberg v1–v3',
  async (t) => {
    const root = await mkdtemp(
      join(tmpdir(), 'iceberg-native-page-index-java-'),
    );
    t.after(() => rm(root, { recursive: true, force: true }));
    const indexed = {
      ...schema,
      fields: [
        schema.fields[0],
        {
          id: 2,
          name: 'details',
          required: false,
          type: {
            type: 'struct',
            fields: [{ id: 3, name: 'score', type: 'int', required: false }],
          },
        },
        { id: 4, name: 'label', type: 'string', required: false },
        { id: 5, name: 'flag', type: 'boolean', required: false },
        {
          id: 6,
          name: 'samples',
          required: false,
          type: {
            type: 'list',
            'element-id': 7,
            'element-required': false,
            element: 'int',
          },
        },
      ],
    };
    const rows = Array.from({ length: 256 }, (_, index) => ({
      id: BigInt(index),
      details: index >= 16 && index < 32 ? null : { score: index },
      label: index % 2 === 0 ? 'even' : 'odd',
      flag: index % 7 === 1 ? null : index % 2 === 1,
      samples: index % 5 === 0 ? [] : [index, null, -index],
    }));
    for (const pageVersion of ['v1', 'v2']) {
      for (const [formatVersion, encryption] of [
        [1],
        [2],
        [3],
        [3, fixtureEncryption],
      ]) {
        const dir = join(
          root,
          pageVersion + '-' + formatVersion + (encryption ? '-encrypted' : ''),
        );
        let table = await LocalTable.create(dir, indexed, {
          formatVersion,
          properties: {
            'write.parquet.page-version': pageVersion,
            'write.parquet.page-row-limit': '16',
            'write.parquet.page-size-bytes': '17000',
            'write.parquet.row-group-size-bytes': '4000000',
            'write.parquet.compression-codec': 'zstd',
            'write.metadata.metrics.default': 'counts',
            'parquet.enable.bytestreamsplit#id': 'true',
            'parquet.enable.bytestreamsplit#details.score': 'true',
            'parquet.enable.bytestreamsplit#samples.element': 'true',
            'write.parquet.dict-encoding-enabled.column.samples.element':
              'false',
            'write.parquet.compression-codec.column.id': 'snappy',
            'write.parquet.compression-codec.column.details.score': 'gzip',
            'write.parquet.compression-level.column.details.score': '9',
            'write.parquet.compression-codec.column.samples.element':
              'uncompressed',
            'write.parquet.encoding.column.details.score':
              'delta-binary-packed',
            'write.parquet.encoding.column.label':
              pageVersion === 'v1'
                ? 'delta-length-byte-array'
                : 'delta-byte-array',
            ...(encryption && { 'encryption.key-id': fixtureMasterKeyId }),
          },
        });
        table = await table.append(rows, { encryption });
        const [{ file }] = await table.planFiles({ encryption });
        const footer = encryption
          ? (
              await openModularParquet(
                await openRangeFile(localFileIO, file.path, file.fileSize),
                file.keyMetadata,
                file.path,
              )
            ).metadata
          : parquetMetadata(await localFileIO.read(file.path));
        assert.deepEqual(
          footer.row_groups[0].columns
            .flatMap(({ meta_data: column }) =>
              column?.encodings.includes('BYTE_STREAM_SPLIT')
                ? [column.path_in_schema.join('.')]
                : [],
            )
            .sort(),
          ['id', 'samples.list.element'],
        );
        assert.deepEqual(
          footer.row_groups[0].columns
            .slice(1, 3)
            .map(
              ({ meta_data: column }) => column.encoding_stats.at(-1).encoding,
            ),
          [
            'DELTA_BINARY_PACKED',
            pageVersion === 'v1'
              ? 'DELTA_LENGTH_BYTE_ARRAY'
              : 'DELTA_BYTE_ARRAY',
          ],
        );
        assert.deepEqual(
          footer.row_groups[0].columns.map(
            ({ meta_data: column }) => column.codec,
          ),
          ['SNAPPY', 'GZIP', 'ZSTD', 'ZSTD', 'UNCOMPRESSED'],
        );
        const [index, ...matched] = await java('read-native-page-index', dir);
        assert.equal(index, 'index\t16\t1');
        assert.deepEqual(matched, [
          'row\t147\t147\todd\ttrue\t[147, null, -147]',
        ]);
        assert.deepEqual(
          await Array.fromAsync(
            table.scan({
              encryption,
              where: { op: 'eq', column: 'details.score', value: 147 },
              columns: ['id', 'label', 'flag', 'samples'],
            }),
          ),
          [{ id: 147n, label: 'odd', flag: true, samples: [147, null, -147] }],
        );
      }
    }
  },
);

test(
  'authenticates Java encrypted page indexes and preserves v3 lineage and deletes',
  async (t) => {
    const root = await mkdtemp(
      join(tmpdir(), 'iceberg-java-sealed-page-index-'),
    );
    t.after(() => rm(root, { recursive: true, force: true }));
    for (const [cipher, version] of [
      ['AES_GCM_V1', 'v1'],
      ['AES_GCM_CTR_V1', 'v2'],
    ]) {
      const dir = join(root, cipher);
      await java('write-encrypted-page-index', dir, version, cipher);
      const encryption = {
        ...fixtureEncryption,
        allowParquetCtr: version === 'v2',
      };
      let table = await LocalTable.open(dir);
      const [{ file }] = await table.planFiles({ encryption });
      const range = await openRangeFile(localFileIO, file.path, file.fileSize);
      const { metadata } = await openModularParquet(
        range,
        file.keyMetadata,
        file.path,
        encryption.allowParquetCtr,
      );
      assert.equal(metadata.row_groups.length, 1);
      const [, score, payload] = metadata.row_groups[0].columns;
      assert.ok(
        score.column_index_length > 32 && payload.offset_index_length > 32,
      );
      let damaged;
      let damageData = false;
      let requested;
      const io = {
        ...localFileIO,
        async readRange(path, offset, length) {
          const bytes = await localFileIO.readRange(path, offset, length);
          if (path !== file.path) {
            return bytes;
          }
          requested += BigInt(length);
          const dataStart = payload.meta_data.data_page_offset;
          const dataEnd =
            (payload.meta_data.dictionary_page_offset ?? dataStart) +
            payload.meta_data.total_compressed_size;
          const end = offset + BigInt(length);
          const corrupt =
            damageData && offset < dataEnd && end > dataStart
              ? (end < dataEnd ? end : dataEnd) - 1n
              : damaged;
          if (corrupt === undefined || corrupt < offset || corrupt >= end) {
            return bytes;
          }
          const changed = Buffer.from(bytes);
          changed[Number(corrupt - offset)] ^= 1;
          return changed;
        },
      };
      const query = async (where) => {
        requested = 0n;
        const opened = await IcebergTable.fromMetadata(
          table.metadataLocation,
          io,
        );
        const rows = await Array.fromAsync(
          opened.scan({
            encryption,
            lineage: true,
            where,
            columns: ['payload'],
          }),
        );
        return rows.map((row) => [
          row._row_id,
          row._last_updated_sequence_number,
          Buffer.from(row.payload).readInt32BE(),
        ]);
      };
      const point = { op: 'eq', column: 'score', value: 147 };
      const multiple = {
        op: 'or',
        predicates: [point, { ...point, value: 233 }],
      };
      assert.deepEqual(await query(point), [[147n, 1n, 147]], cipher);
      assert.ok(requested < 150_000n, cipher + ' read ' + requested);
      assert.deepEqual(
        await query(multiple),
        [
          [147n, 1n, 147],
          [233n, 1n, 233],
        ],
        cipher,
      );
      assert.ok(requested < 260_000n, cipher + ' read ' + requested);
      assert.deepEqual(
        (await query({ op: 'is-null', column: 'score' })).map((row) => row[0]),
        Array.from({ length: 16 }, (_, i) => BigInt(i + 16)),
        cipher,
      );
      assert.ok(requested < 160_000n, cipher + ' read ' + requested);

      damaged =
        score.column_index_offset + BigInt(score.column_index_length) - 1n;
      assert.deepEqual(await query(point), [[147n, 1n, 147]], cipher);
      assert.ok(requested > 1_000_000n, cipher + ' fallback read ' + requested);
      damaged =
        payload.offset_index_offset + BigInt(payload.offset_index_length) - 1n;
      assert.deepEqual(
        await query(multiple),
        [
          [147n, 1n, 147],
          [233n, 1n, 233],
        ],
        cipher,
      );
      assert.ok(requested > 1_000_000n, cipher + ' fallback read ' + requested);
      damaged = undefined;
      if (cipher === 'AES_GCM_V1') {
        damageData = true;
        await assert.rejects(
          query(point),
          /authentication failed|checksum mismatch/i,
        );
        damageData = false;
      }
      table = await table.deletePositions(
        [{ path: file.path, position: 147n }],
        {
          encryption,
        },
      );
      assert.deepEqual(await query(multiple), [[233n, 1n, 233]], cipher);
      assert.ok(requested < 260_000n, cipher + ' read ' + requested);
    }
  },
);

test('matches Parquet Java for aligned and unaligned scan ranges', async (
  t) => {
  const directory = await mkdtemp(
    join(tmpdir(), 'iceberg-java-parquet-ranges-'),
  );
  t.after(() => rm(directory, { recursive: true, force: true }));
  let table = await LocalTable.create(directory, schema, {
    formatVersion: 3,
    properties: {
      'write.parquet.row-group-size-bytes': '8000',
      'write.parquet.compression-codec': 'uncompressed',
      'parquet.enable.dictionary': 'false',
    },
  });
  const input = Array.from({ length: 48 }, (_, i) => ({
    id: BigInt(i),
    message: i + 'x'.repeat(700),
  }));
  table = await table.append(input);
  const tasks = await table.planFiles();
  const [task] = tasks;
  const path = task.file.path.startsWith('file:')
    ? fileURLToPath(task.file.path)
    : task.file.path;
  const { row_groups: groups } = parquetMetadata(
    await localFileIO.read(task.file.path),
  );
  assert.ok(groups.length > 3);
  const midpoint =
    task.file.splitOffsets[2] + groups[2].total_compressed_size / 2n;
  const slices = [
    splitScanTasks(tasks, 8500n)[1],
    { ...task, range: { start: midpoint - 1n, length: 1n } },
    { ...task, range: { start: midpoint, length: 1n } },
    {
      ...task,
      range: { start: midpoint, length: task.file.fileSize - midpoint },
    },
  ];
  for (const slice of slices) {
    const { start, length } = slice.range;
    const expected = (
      await java('read-parquet-range', path, String(start), String(length))
    )
      .filter(Boolean)
      .map(BigInt);
    const actual = await Array.fromAsync(
      table.scan({ columns: ['id'], lineage: true, rowGroupConcurrency: 3 }, [
        slice,
      ]),
    );
    assert.deepEqual(
      actual.map((row) => row.id),
      expected,
    );
    assert.deepEqual(
      actual.map((row) => row._row_id),
      expected,
    );
  }
});

test(
  'matches Java task grouping for Parquet ranges and deletion vectors',
  async (t) => {
    const directory = await mkdtemp(
      join(tmpdir(), 'iceberg-java-task-groups-'),
    );
    t.after(() => rm(directory, { recursive: true, force: true }));
    let table = await LocalTable.create(directory, schema, {
      formatVersion: 3,
      properties: {
        'write.parquet.row-group-size-bytes': '2100',
        'write.parquet.compression-codec': 'uncompressed',
        'parquet.enable.dictionary': 'false',
        'commit.manifest-merge.enabled': 'false',
      },
    });
    const rows = Array.from({ length: 72 }, (_, index) => ({
      id: BigInt(index),
      message: index + 'x'.repeat(400 + (index % 7) * 100),
    }));
    table = await table.append(rows, { maxRowsPerFile: 6 });
    const original = await table.planFiles();
    assert.ok(
      original.length > 8 &&
        original.every(({ file }) => file.splitOffsets.length > 1),
    );
    table = await table.deletePositions(
      original
        .slice(0, 3)
        .map(({ file }) => ({ path: file.path, position: 1n })),
    );
    const options = { targetSize: 8100n, lookback: 2, openFileCost: 1300n };
    const groups = await table.planTasks(options);
    assert.deepEqual(
      await Array.fromAsync(table.iterateTaskGroups(options)),
      groups,
    );
    assert.ok(groups.length > 2);
    assert.ok(groups.some((group) => group.length > 1));
    const packed = groups.flatMap((group) => [
      'group',
      ...group.map(({ file, range }) =>
        [file.path, range.start, range.length].join('\t'),
      ),
    ]);
    assert.deepEqual(
      packed,
      await java(
        'plan-task-groups',
        directory,
        String(options.targetSize),
        String(options.lookback),
        String(options.openFileCost),
      ),
    );
    const result = [];
    const scan = {
      columns: ['id'],
      lineage: true,
      where: { op: 'gte', column: 'id', value: 3n },
    };
    for (const group of groups) {
      result.push(...(await Array.fromAsync(table.scan(scan, group))));
    }
    const byId = (a, b) => {
      if (a.id < b.id) {
        return -1;
      }
      if (a.id > b.id) {
        return 1;
      }
      return 0;
    };
    assert.deepEqual(
      result.sort(byId),
      (await Array.fromAsync(table.scan(scan))).sort(byId),
    );
  },
);

test(
  'prunes Java page indexes across both page versions and preserves row IDs after deletes',
  async (t) => {
    const root = await mkdtemp(join(tmpdir(), 'iceberg-java-page-index-'));
    t.after(() => rm(root, { recursive: true, force: true }));
    for (const version of ['v1', 'v2']) {
      const dir = join(root, version);
      await java('write-page-index', dir, version);
      let table = await LocalTable.open(dir);
      const [{ file }] = await table.planFiles();
      const bytes = await localFileIO.read(file.path);
      const footer = parquetMetadata(bytes);
      assert.equal(footer.row_groups.length, 1);
      const [, score, payload] = footer.row_groups[0].columns;
      assert.ok(score.column_index_length > 0);
      const payloadIndex = new DataView(
        bytes.buffer,
        bytes.byteOffset + Number(payload.offset_index_offset),
        payload.offset_index_length,
      );
      const { page_locations: pages } = readOffsetIndex({
        view: payloadIndex,
        offset: 0,
      });
      assert.ok(pages.length > 50);
      const pageType = version === 'v1' ? 'DATA_PAGE' : 'DATA_PAGE_V2';
      assert.ok(
        payload.meta_data.encoding_stats.some(
          (page) => page.page_type === pageType,
        ),
      );
      const reads = [];
      let unavailable = false;
      const io = {
        ...localFileIO,
        readRange(path, offset, length) {
          if (path === file.path) {
            reads.push([offset, offset + BigInt(length)]);
            if (unavailable && offset === score.column_index_offset) {
              throw new Error('Unreadable optional column index');
            }
          }
          return localFileIO.readRange(path, offset, length);
        },
      };
      const open = () => IcebergTable.fromMetadata(table.metadataLocation, io);
      const eq = (value) => ({ op: 'eq', column: 'score', value });
      const scan = async (where) => {
        reads.length = 0;
        const rows = await Array.fromAsync(
          (await open()).scan({
            where,
            columns: ['id', 'payload'],
            lineage: true,
          }),
        );
        return rows.map((row) => [
          row.id,
          row._row_id,
          row._last_updated_sequence_number,
          Buffer.from(row.payload).readInt32BE(),
        ]);
      };
      const pagesRead = () =>
        pages.filter((page) =>
          reads.some(
            ([start, end]) =>
              start <= page.offset &&
              end >= page.offset + BigInt(page.compressed_page_size),
          ),
        ).length;
      assert.deepEqual(await scan(eq(147)), [[147n, 147n, 1n, 147]], version);
      assert.equal(pagesRead(), 4, version);
      const where = { op: 'or', predicates: [eq(147), eq(233)] };
      assert.deepEqual(
        await scan(where),
        [
          [147n, 147n, 1n, 147],
          [233n, 233n, 1n, 233],
        ],
        version,
      );
      assert.equal(pagesRead(), 8, version);
      assert.deepEqual(
        (await scan({ op: 'is-null', column: 'score' })).map((row) => row[0]),
        Array.from({ length: 16 }, (_, i) => BigInt(i + 16)),
        version,
      );
      assert.equal(pagesRead(), 4, version);

      unavailable = true;
      assert.deepEqual(await scan(eq(147)), [[147n, 147n, 1n, 147]], version);
      assert.equal(pagesRead(), pages.length, version);
      unavailable = false;
      table = await table.deletePositions([
        { path: file.path, position: 147n },
      ]);
      assert.deepEqual(await scan(where), [[233n, 233n, 1n, 233]], version);
      assert.equal(pagesRead(), 8, version);
    }
  },
);

test(
  'prunes Java shredded Variant pages while preserving matches in the binary fallback',
  async (t) => {
    const root = await mkdtemp(join(tmpdir(), 'iceberg-java-variant-pages-'));
    t.after(() => rm(root, { recursive: true, force: true }));
    for (const version of ['v1', 'v2']) {
      const dir = join(root, version);
      await java('write-variant-page-index', dir, version);
      let table = await LocalTable.open(dir);
      const [{ file }] = await table.planFiles();
      const { row_groups: groups } = parquetMetadata(
        await localFileIO.read(file.path),
      );
      assert.equal(groups.length, 1);
      const leaf = (name) =>
        groups[0].columns.find(
          ({ meta_data: columnMetadata }) =>
            columnMetadata.path_in_schema.join('.') ===
            `details.typed_value.score.${name}`,
        );
      const fallback = leaf('value');
      const typed = leaf('typed_value');
      assert.ok(
        fallback.column_index_length > 0 && typed.column_index_length > 0,
      );
      assert.ok(
        typed.meta_data.encoding_stats.some(
          (page) =>
            page.page_type ===
            (version === 'v1' ? 'DATA_PAGE' : 'DATA_PAGE_V2'),
        ),
      );
      let bytes = 0n;
      let unavailable = false;
      const io = {
        ...localFileIO,
        readRange(path, offset, length) {
          if (path === file.path) {
            bytes += BigInt(length);
            if (unavailable && offset === fallback.column_index_offset) {
              throw new Error('Unreadable fallback column index');
            }
          }
          return localFileIO.readRange(path, offset, length);
        },
      };
      const where = {
        op: 'eq',
        left: {
          type: 'extract',
          source: { type: 'reference', id: 2 },
          path: ['score'],
          'data-type': 'long',
        },
        right: { type: 'literal', value: 147n },
      };
      const scan = async () => {
        bytes = 0n;
        const opened = await IcebergTable.fromMetadata(
          table.metadataLocation,
          io,
        );
        const rows = await Array.fromAsync(
          opened.scan({ where, columns: ['id', 'payload'], lineage: true }),
        );
        return rows.map((row) => [
          row.id,
          row._row_id,
          row._last_updated_sequence_number,
          Buffer.from(row.payload).readInt32BE(),
        ]);
      };
      const matches = [
        [147n, 147n, 1n, 147],
        [233n, 233n, 1n, 233],
      ];
      assert.deepEqual(await scan(), matches, version);
      assert.ok(
        bytes * 4n < file.fileSize,
        `${version}: read ${bytes} bytes of ${file.fileSize}`,
      );
      unavailable = true;
      assert.deepEqual(await scan(), matches, version);
      assert.ok(bytes > (file.fileSize * 3n) / 4n, version);
      unavailable = false;
      table = await table.deletePositions([
        { path: file.path, position: 147n },
      ]);
      assert.deepEqual(await scan(), matches.slice(1), version);
      assert.ok(bytes * 4n < file.fileSize, version);
    }
  },
);

test(
  'prunes Java shredded Variant groups across Parquet v1 and v2 data pages',
  async (t) => {
    const root = await mkdtemp(join(tmpdir(), 'iceberg-java-variant-pruning-'));
    t.after(() => rm(root, { recursive: true, force: true }));
    for (const version of ['v1', 'v2']) {
      const dir = join(root, version);
      await java('write-variant-row-groups', dir, version);
      const table = await LocalTable.open(dir);
      const [{ file }] = await table.planFiles();
      assert.equal(file.lowerBounds?.has(2) ?? false, false);
      const metadata = parquetMetadata(await localFileIO.read(file.path));
      const typed = metadata.row_groups.map(
        (group) =>
          group.columns.find(
            ({ meta_data: columnMetadata }) =>
              columnMetadata.path_in_schema.join('.') === 'payload.typed_value',
          ).meta_data,
      );
      assert.ok(typed.length > 5);
      const expectedType = version === 'v1' ? 'DATA_PAGE' : 'DATA_PAGE_V2';
      assert.ok(
        typed.every((column) =>
          column.encoding_stats.some((page) => page.page_type === expectedType),
        ),
      );
      const expected = typed.findIndex(
        (column) =>
          column.statistics.min_value <= 47n &&
          column.statistics.max_value >= 47n,
      );
      assert.ok(expected > 0 && expected < typed.length - 1);
      const reads = [];
      const io = {
        ...localFileIO,
        readRange(path, offset, length) {
          if (path === file.path) {
            reads.push([offset, offset + BigInt(length)]);
          }
          return localFileIO.readRange(path, offset, length);
        },
      };
      const opened = await IcebergTable.fromMetadata(
        table.metadataLocation,
        io,
      );
      const where = {
        op: 'eq',
        left: {
          type: 'extract',
          source: { type: 'reference', id: 2 },
          path: [],
          'data-type': 'long',
        },
        right: { type: 'literal', value: 47n },
      };
      assert.deepEqual(
        await Array.fromAsync(
          opened.scan({ columns: ['id'], where, lineage: true }),
        ),
        [{ id: 47n, _row_id: 47n, _last_updated_sequence_number: 1n }],
      );
      const groups = typed.flatMap((column, index) => {
        const start = column.dictionary_page_offset ?? column.data_page_offset;
        return reads.some(
          ([from, to]) =>
            from <= start && to >= start + column.total_compressed_size,
        )
          ? [index]
          : [];
      });
      assert.deepEqual(groups, [expected], version);

      reads.length = 0;
      const idFilter = { op: 'gte', column: 'id', value: 0n };
      const [, ...javaIds] = await java(
        'scan-transform',
        dir,
        stringifyIcebergJson({ type: 'gt-eq', term: 'id', value: 0n }),
      );
      assert.equal(javaIds.length, 96);
      assert.equal(
        await opened.countRows({ where: idFilter, rowGroupConcurrency: 3 }),
        BigInt(javaIds.length),
        version,
      );
      const firstId = metadata.row_groups[0].columns.find(
        ({ meta_data: columnMetadata }) =>
          columnMetadata.path_in_schema[0] === 'id',
      ).meta_data;
      const firstOffset =
        firstId.dictionary_page_offset ?? firstId.data_page_offset;
      assert.ok(
        reads.every(
          ([from, to]) =>
            to <= firstOffset ||
            from >= firstOffset + firstId.total_compressed_size,
        ),
        'A count of all matching Java rows should skip the first ID chunk',
      );
    }
  },
);

test(
  'projects a filtered member of a Java Variant inside an optional struct',
  async (t) => {
    const dir = await mkdtemp(
      join(tmpdir(), 'iceberg-java-variant-projection-'),
    );
    t.after(() => rm(dir, { recursive: true, force: true }));
    await java('write-variant-projection', dir);
    const table = await LocalTable.open(dir);
    const [{ file }] = await table.planFiles();
    const footer = parquetMetadata(await localFileIO.read(file.path));
    const columns = (name) =>
      footer.row_groups.map(
        (group) =>
          group.columns.find(
            ({ meta_data: columnMetadata }) =>
              columnMetadata.path_in_schema.join('.') ===
              `event.payload.typed_value.${name}.typed_value`,
          ).meta_data,
      );
    const score = columns('score');
    const debug = columns('debug');
    const expected = score.findIndex(
      (column) =>
        column.statistics.min_value <= 47n &&
        column.statistics.max_value >= 47n,
    );
    assert.ok(expected > 0 && debug[expected].total_compressed_size > 8192n);
    const reads = [];
    const io = {
      ...localFileIO,
      readRange(path, offset, length) {
        if (path === file.path) {
          reads.push([offset, offset + BigInt(length)]);
        }
        return localFileIO.readRange(path, offset, length);
      },
    };
    const opened = await IcebergTable.fromMetadata(table.metadataLocation, io);
    const child = {
      type: 'extract',
      source: { type: 'reference', name: ['event', 'payload'] },
      path: ['score'],
      'data-type': 'long',
    };
    const where = {
      op: 'or',
      predicates: [
        { op: 'eq', left: child, right: { type: 'literal', value: 47n } },
        { op: 'is-null', child },
      ],
    };
    assert.deepEqual(
      await Array.fromAsync(
        opened.scan({ columns: ['id'], where, lineage: true }),
      ),
      [
        { id: 47n, _row_id: 47n, _last_updated_sequence_number: 1n },
        { id: 48n, _row_id: 48n, _last_updated_sequence_number: 1n },
        { id: 70n, _row_id: 70n, _last_updated_sequence_number: 1n },
      ],
    );
    const rangeRead = (column) => {
      const start = column.dictionary_page_offset ?? column.data_page_offset;
      return reads.some(
        ([from, to]) =>
          from <= start && to >= start + column.total_compressed_size,
      );
    };
    assert.ok(rangeRead(score[expected]));
    assert.equal(rangeRead(debug[expected]), false);
  },
);

test(
  'exchanges v3 geometry and geography WKB in Avro and Parquet with Java',
  async (t) => {
    const dir = await mkdtemp(join(tmpdir(), 'iceberg-java-geo-'));
    t.after(() => rm(dir, { force: true, recursive: true }));
    await java('write-geospatial', dir);
    let table = await LocalTable.open(dir);
    const planar = '00000000013ff00000000000004000000000000000';
    const geodesic =
      '01b90b0000000000000000084000000000000010400000000000001440000000' +
      '0000001840';
    const rows = [
      `0\t${planar}\t${geodesic}`,
      '1\tNULL\tNULL',
      `2\t${planar}\t${geodesic}`,
      '3\tNULL\tNULL',
    ];
    const hex = (value) =>
      value === null ? 'NULL' : Buffer.from(value).toString('hex');
    const describe = (row) =>
      `${row.id}\t${hex(row.planar)}\t${hex(row.geodesic)}`;
    const javaWritten = (await Array.fromAsync(table.scan())).sort(compare);
    assert.deepEqual(javaWritten.map(describe), rows);
    table = await table.append(
      javaWritten.slice(0, 2).map((row) => ({ ...row, id: row.id + 4n })),
    );
    table = await table.append(
      javaWritten.slice(2).map((row) => ({ ...row, id: row.id + 4n })),
      { format: 'avro' },
    );
    const tasks = await table.planFiles();
    const tasksForAppend = tasks.filter(
      (task) =>
        task.file.format === 'PARQUET' && task.dataSequenceNumber === 3n,
    );
    assert.equal(tasksForAppend.length, 1);
    const footer = parquetMetadata(
      await localFileIO.read(tasksForAppend[0].file.path),
    );
    assert.deepEqual(
      footer.schema
        .filter((field) => field.type === 'BYTE_ARRAY')
        .map((field) => field.logical_type),
      [
        { type: 'GEOMETRY', crs: 'EPSG:3857' },
        { type: 'GEOGRAPHY', crs: 'EPSG:4326', algorithm: 'KARNEY' },
      ],
    );
    assert.ok(footer.row_groups[0].columns[0].meta_data.statistics);
    for (const column of footer.row_groups[0].columns.slice(1)) {
      assert.equal(column.meta_data.statistics, undefined);
    }
    assert.deepEqual(await java('inspect-geospatial', dir), [
      ...rows,
      ...rows.map(
        (row, index) => `${index + 4}${row.slice(row.indexOf('\t'))}`,
      ),
    ]);
    assert.deepEqual(await java('inspect-geospatial-bounds', dir), [
      '3\t1.0\t2.0\t3.0\t4.0\t5.0\t6.0',
      '4\t1.0\t2.0\t3.0\t4.0\t5.0\t6.0',
    ]);
  },
);

test(
  'opens and writes a Java V3 table with geometry and geography identifiers',
  async (t) => {
    const dir = await mkdtemp(join(tmpdir(), 'iceberg-java-geo-identifiers-'));
    t.after(() => rm(dir, { force: true, recursive: true }));
    await java('create-geospatial-identifiers', dir);
    const table = await LocalTable.open(dir);
    assert.deepEqual(
      [...table.schema['identifier-field-ids']].sort((a, b) => a - b),
      [2, 3],
    );
    const point = '00000000013ff00000000000004000000000000000';
    const wkb = Buffer.from(point, 'hex');
    await table.append([{ id: 1n, planar: wkb, geodesic: wkb }]);
    assert.deepEqual(await java('inspect-geospatial', dir), [
      `1\t${point}\t${point}`,
    ]);
  },
);

test(
  'reads Java encrypted Avro tables and Puffin deletion vectors across snapshots',
  async (t) => {
    const dir = await mkdtemp(join(tmpdir(), 'iceberg-java-encryption-'));
    t.after(() => rm(dir, { force: true, recursive: true }));
    await java('write-encrypted', dir);
    const local = await LocalTable.open(dir);
    const [initial, latest] = local.metadata.snapshots;
    assert.ok(
      initial['key-id'] &&
        latest['key-id'] &&
        initial['key-id'] !== latest['key-id'],
    );
    assert.equal(local.metadata['encryption-keys'].length, 3);
    const reads = new Set();
    const ranges = new Set();
    const table = await IcebergTable.fromMetadata(local.metadataLocation, {
      read(path) {
        reads.add(path);
        return localFileIO.read(path);
      },
      readRange(path, offset, length) {
        ranges.add(path);
        return localFileIO.readRange(path, offset, length);
      },
    });
    const encryption = fixtureEncryption;
    await assert.rejects(table.planFiles(), /encryption\.unwrapKey/);
    const [task] = await table.planFiles({ encryption });
    const [dv] = task.deletes;
    assert.equal(dv.file.format, 'PUFFIN');
    assert.ok(task.file.fileSize > 1_048_576n);
    assert.equal(await table.countRows({ encryption }), 1n);
    assert.equal(
      await table.countRows({ encryption, snapshotId: initial['snapshot-id'] }),
      2n,
    );
    assert.ok(!reads.has(task.file.path) && !ranges.has(task.file.path));
    assert.deepEqual(
      await Array.fromAsync(table.scan({ encryption, columns: ['id'] })),
      [{ id: 2n }],
    );
    assert.deepEqual((await java('inspect-encrypted', dir)).slice(2), [
      '2\tkept',
    ]);
    assert.deepEqual(
      await Array.fromAsync(
        table.scan({
          encryption,
          snapshotId: initial['snapshot-id'],
          columns: ['id'],
        }),
      ),
      [{ id: 1n }, { id: 2n }],
    );
    assert.ok(ranges.has(dv.file.path));
    assert.ok(!reads.has(dv.file.path));
    for (const path of [
      latest['manifest-list'],
      task.file.path,
      dv.file.path,
    ]) {
      assert.equal(
        Buffer.from(await localFileIO.readRange(path, 0n, 4)).toString(),
        'AGS1',
      );
    }
    const tampered = await IcebergTable.fromMetadata(local.metadataLocation, {
      async read(path) {
        const bytes = await localFileIO.read(path);
        if (path === task.file.path) {
          bytes[bytes.length - 17] ^= 1;
        }
        return bytes;
      },
    });
    await assert.rejects(
      Array.fromAsync(tampered.scan({ encryption, columns: ['id'] })),
      /AES-GCM authentication failed/,
    );
  },
);

test(
  'Java reads TypeScript encrypted appends, equality deletes, and replaced Puffin vectors',
  async (t) => {
    const dir = await mkdtemp(join(tmpdir(), 'iceberg-ts-encryption-'));
    t.after(() => rm(dir, { force: true, recursive: true }));
    const encryption = fixtureEncryption;
    let table = await LocalTable.create(dir, schema, {
      formatVersion: 3,
      properties: {
        'encryption.key-id': fixtureMasterKeyId,
        'encryption.data-key-length': '24',
        'write.format.default': 'avro',
      },
    });
    const original = [1n, 2n, 3n].map((id) => ({ id, message: `row-${id}` }));
    await assert.rejects(table.append(original), /encryption\.wrapKey/);
    await assert.rejects(
      table.updateProperties({}, ['encryption.key-id']),
      /immutable/,
    );
    table = await table.append(original, { encryption });
    const initial = table.metadata['current-snapshot-id'];
    const [task] = await table.planFiles({ encryption });
    table = await table.deletePositions(
      [{ path: task.file.path, position: 0 }],
      {
        encryption,
      },
    );
    table = await table.deletePositions(
      [{ path: task.file.path, position: 1 }],
      {
        encryption,
      },
    );
    table = await table.deleteEqual(['id'], [{ id: 3n }], { encryption });
    await Promise.all([
      table.append([{ id: 3n, message: 'later' }], { encryption }),
      table.append([{ id: 4n, message: 'other' }], { encryption }),
    ]);
    table = await table.refresh();
    const keys = table.metadata['encryption-keys'];
    assert.equal(
      keys.filter((key) => key['encrypted-by-id'] === fixtureMasterKeyId)
        .length,
      1,
    );
    assert.equal(keys.length, 7);
    const [, , ...javaRows] = await java('inspect-encrypted', dir);
    assert.deepEqual(javaRows, ['3\tlater', '4\tother']);
    assert.deepEqual(
      (await Array.fromAsync(table.scan({ encryption }))).sort(compare),
      [
        { id: 3n, message: 'later' },
        { id: 4n, message: 'other' },
      ],
    );
    assert.deepEqual(
      await Array.fromAsync(table.scan({ encryption, snapshotId: initial })),
      original,
    );
  },
);

for (const [version, ctr] of [
  ['v1', false],
  ['v2', false],
  ['v1', true],
  ['v2', true],
]) {
  test(`projects Java ${ctr ? 'AES_GCM_CTR_V1' : 'AES_GCM_V1'} Parquet ${version
    } pages and protects the footer`, async (t) => {
    const dir = await mkdtemp(
      join(tmpdir(), 'iceberg-java-parquet-encryption-'),
    );
    t.after(() => rm(dir, { force: true, recursive: true }));
    await java(
      ctr ? 'write-ctr-parquet' : 'write-encrypted-parquet',
      dir,
      version,
    );
    const local = await LocalTable.open(dir);
    const encryption = { ...fixtureEncryption, allowParquetCtr: ctr };
    const [task] = await local.planFiles({ encryption });
    const location = task.file.path;
    assert.equal(
      Buffer.from(await localFileIO.readRange(location, 0n, 4)).toString(),
      'PARE',
    );
    assert.ok(task.file.splitOffsets.length > 1);
    let bytesRead = 0;
    const table = await IcebergTable.fromMetadata(local.metadataLocation, {
      size: localFileIO.size,
      read(path) {
        assert.notEqual(path, location);
        return localFileIO.read(path);
      },
      readRange(path, offset, size) {
        if (path === location) {
          bytesRead += size;
        }
        return localFileIO.readRange(path, offset, size);
      },
    });
    const rows = Array.from({ length: 360 }, (_, index) => ({
      id: BigInt(index),
      message: index % 7 === 0 ? null : `group-${index % 4}`,
      numbers: (() => {
        if (index % 3 === 0) {
          return null;
        }
        if (index % 3 === 1) {
          return [];
        }
        return [BigInt(index), null, 2n];
      })(),
    }));
    const columns = ['id', 'message', 'numbers'];
    if (ctr) {
      await assert.rejects(
        Array.fromAsync(table.scan({ encryption: fixtureEncryption, columns })),
        /AES_GCM_CTR_V1 requires encryption.allowParquetCtr/,
      );
    }
    assert.deepEqual(
      await Array.fromAsync(table.scan({ encryption, columns })),
      rows,
    );
    assert.ok(BigInt(bytesRead) < task.file.fileSize / 4n);

    const wholeFile = await IcebergTable.fromMetadata(local.metadataLocation, {
      read: localFileIO.read,
    });
    assert.deepEqual(
      await Array.fromAsync(wholeFile.scan({ encryption, columns })),
      rows,
    );
    const tampered = await IcebergTable.fromMetadata(local.metadataLocation, {
      async read(path) {
        const bytes = await localFileIO.read(path);
        if (path === location) {
          bytes[bytes.length - 9] ^= 1;
        }
        return bytes;
      },
    });
    await assert.rejects(
      Array.fromAsync(tampered.scan({ encryption, columns: ['id'] })),
      /AES-GCM authentication failed/,
    );
    if (ctr) {
      const tamperPage = async (body) => {
        const corrupted = await IcebergTable.fromMetadata(
          local.metadataLocation,
          {
            async read(path) {
              const bytes = await localFileIO.read(path);
              if (path === location) {
                const start = Number(task.file.splitOffsets[0]);
                const endOfHeader =
                  start +
                  4 +
                  Buffer.from(
                    bytes.buffer,
                    bytes.byteOffset,
                    bytes.byteLength,
                  ).readUInt32LE(start);
                bytes[body ? endOfHeader + 4 : start + 4] ^= 1;
              }
              return bytes;
            },
          },
        );
        return Array.fromAsync(corrupted.scan({ encryption, columns: ['id'] }));
      };
      await assert.rejects(tamperPage(false), /AES-GCM authentication failed/);
      await assert.rejects(tamperPage(true), /Parquet page checksum mismatch/);
    }
  });
}

test(
  'Java reads both floating-point zero signs from the same TypeScript Parquet row group',
  async (t) => {
    const dir = await mkdtemp(
      join(tmpdir(), 'iceberg-java-parquet-signed-zero-'),
    );
    t.after(() => rm(dir, { recursive: true, force: true }));
    const definition = {
      ...schema,
      fields: [
        ...schema.fields,
        { id: 3, name: 'reading', type: 'float', required: true },
        {
          id: 4,
          name: 'details',
          required: true,
          type: {
            type: 'struct',
            fields: [{ id: 5, name: 'score', type: 'double', required: true }],
          },
        },
      ],
    };
    const rows = Array.from({ length: 40 }, (_, i) => {
      const zero = i % 2 === 0 ? 0 : -0;
      return {
        id: BigInt(i),
        message: 'same',
        reading: zero,
        details: { score: zero },
      };
    });
    const table = await (
      await LocalTable.create(dir, definition, { formatVersion: 2 })
    ).append(rows);
    const [{ file }] = await table.planFiles();
    assert.equal(
      parquetMetadata(await localFileIO.read(file.path)).row_groups.length,
      1,
    );
    const batches = await Array.fromAsync(
      table.scanColumns({
        columns: ['id', 'reading', ['details', 'score']],
        batchSize: 7,
      }),
    );
    assert.deepEqual(
      batches.flatMap(({ columns }) => columns.reading),
      rows.map((row) => row.reading),
    );
    assert.deepEqual(
      batches.flatMap(({ columns }) => columns.details),
      rows.map((row) => row.details),
    );
    const javaRows = await java('inspect-signed-zero', dir);
    assert.deepEqual(
      javaRows,
      rows.map(
        ({ id, reading }) =>
          `${id}\t${Object.is(reading, -0) ? '80000000\t8000000000000000'
            : '0\t0'}`,
      ),
    );
    const where = {
      op: 'in',
      column: 'reading',
      values: [-0, ...Array.from({ length: 16 }, (_, i) => i + 1)],
    };
    const selected = (
      await Array.fromAsync(
        table.scanColumns({ where, columns: ['id'], batchSize: 7 }),
      )
    ).flatMap(({ columns }) => columns.id);
    const negative = rows.filter(({ reading }) => Object.is(reading, -0));
    assert.deepEqual(selected, negative.map(({ id }) => id));
    const [, ...javaIds] = await java(
      'scan-transform', dir,
      stringifyIcebergJson({ type: 'eq', term: 'reading', value: -0 }),
    );
    assert.deepEqual(javaIds, selected.map(String));
  },
);

test('Java reads TypeScript encrypted Parquet with multiple row groups', async (
  t) => {
  const dir = await mkdtemp(join(tmpdir(), 'iceberg-ts-parquet-encryption-'));
  t.after(() => rm(dir, { force: true, recursive: true }));
  const encryption = fixtureEncryption;
  const withComplexTypes = {
    ...schema,
    fields: [
      ...schema.fields,
      { id: 3, name: 'payload', type: 'variant', required: false },
      { id: 4, name: 'point', type: 'geometry', required: false },
    ],
  };
  let table = await LocalTable.create(dir, withComplexTypes, {
    formatVersion: 3,
    properties: {
      'encryption.key-id': fixtureMasterKeyId,
      'encryption.data-key-length': '24',
      'write.parquet.row-group-size-bytes': '1024',
      'write.parquet.page-size-bytes': '128',
    },
  });
  const variantNull = {
    metadata: Uint8Array.of(1, 0, 0),
    value: Uint8Array.of(0),
  };
  const firstPoint = Uint8Array.from(
    Buffer.from('00000000013ff00000000000004000000000000000', 'hex'),
  );
  const secondPoint = Uint8Array.from(
    Buffer.from('000000000140140000000000004018000000000000', 'hex'),
  );
  const rows = Array.from({ length: 1105 }, (_, index) => ({
    id: BigInt(index),
    message: index % 5 ? 'cat-' + (index % 3) : null,
    payload: index % 2 ? null : variantNull,
    point: (() => {
      if (index % 3) {
        if (index < 1000) {
          return firstPoint;
        }
        return secondPoint;
      }
      return null;
    })(),
  }));
  table = await table.append(rows, { encryption });
  const [task] = await table.planFiles({ encryption });
  assert.equal(task.file.format, 'PARQUET');
  assert.ok(task.file.splitOffsets.length > 1);
  assert.equal(
    Buffer.from(await localFileIO.readRange(task.file.path, 0n, 4)).toString(),
    'PARE',
  );
  const ranges = await openRangeFile(
    localFileIO,
    task.file.path,
    task.file.fileSize,
  );
  const { metadata } = await openModularParquet(
    ranges,
    task.file.keyMetadata,
    task.file.path,
  );
  assert.equal(task.file.splitOffsets.length, metadata.row_groups.length);
  let start = 0;
  for (const group of metadata.row_groups) {
    const box = group.columns.at(-1).meta_data.geospatial_statistics.bbox;
    const end = start + Number(group.num_rows);
    const points = rows.slice(start, end).map((value) => value.point);
    const lower = points.includes(firstPoint) ? [1, 2] : [5, 6];
    const upper = points.includes(secondPoint) ? [5, 6] : [1, 2];
    assert.deepEqual(
      [box.xmin, box.ymin, box.xmax, box.ymax],
      [...lower, ...upper],
    );
    start = end;
  }
  assert.equal(start, rows.length);
  assert.deepEqual(await Array.fromAsync(table.scan({ encryption })), rows);
  const [, , ...actual] = await java('inspect-encrypted', dir);
  assert.deepEqual(
    actual,
    rows.map(({ id, message }) => `${id}\t${message}`),
  );
  const tampered = await IcebergTable.fromMetadata(table.metadataLocation, {
    async read(path) {
      const bytes = await localFileIO.read(path);
      if (path === task.file.path) {
        const offset = Number(task.file.splitOffsets[0]);
        const headerSize = Buffer.from(
          bytes.buffer,
          bytes.byteOffset,
          bytes.byteLength,
        ).readUInt32LE(offset);
        bytes[offset + headerSize + 3] ^= 1;
      }
      return bytes;
    },
  });
  await assert.rejects(
    Array.fromAsync(tampered.scan({ encryption, columns: ['id'] })),
    /AES-GCM authentication failed/,
  );
});

test(
  'Java and TypeScript use the same partition and object-storage file layout',
  async (t) => {
    const dir = await mkdtemp(join(tmpdir(), 'iceberg-data-layout-java-'));
    t.after(() => rm(dir, { force: true, recursive: true }));
    const tableLocation = join(dir, 'table');
    const spec = {
      'spec-id': 0,
      fields: [
        {
          'source-id': 2,
          'field-id': 1000,
          name: 'region',
          transform: 'identity',
        },
      ],
    };
    const rows = [
      { id: 1n, message: 'a/b +% 雪' },
      { id: 2n, message: null },
      { id: 3n, message: 'a%2Fb' },
    ];
    let table = await LocalTable.create(tableLocation, schema, {
      formatVersion: 2,
      partitionSpec: spec,
    });
    table = await table.append(rows.slice(0, 2));
    await java(
      'append-with-location-provider',
      tableLocation,
      '3',
      rows[2].message,
    );
    table = await table.refresh();
    const verify = async () => {
      const locations = await java('check-data-locations', tableLocation);
      assert.equal(locations.length, rows.length);
      for (const line of locations) {
        const [actual, expected] = line
          .split('\t')
          .map((value) => value.replace(/^file:\/+/, 'file:/'));
        assert.equal(actual, expected);
      }
      const [, , ...result] = await java('inspect', tableLocation);
      assert.deepEqual(
        result,
        rows.map(({ id, message }) => `${id}\t${message}`),
      );
      assert.deepEqual(
        (await Array.fromAsync(table.scan())).sort(compare),
        rows,
      );
    };
    await verify();

    table = await table.updateProperties({
      'write.data.path': pathToFileURL(join(dir, 'external')).href,
      'write.object-storage.enabled': 'true',
    });
    table = await table.compact({
      selection: { rewriteAll: true },
      format: 'avro',
    });
    await verify();
    table = await table.updateProperties(
      { 'write.object-storage.partitioned-paths': 'false' },
      ['write.data.path'],
    );
    table = await table.compact({ selection: { rewriteAll: true } });
    await verify();

    const binaryLocation = join(dir, 'binary');
    const binarySchema = {
      ...schema,
      fields: [
        schema.fields[0],
        { id: 2, name: 'key', type: 'binary', required: true },
      ],
    };
    let binaryTable = await LocalTable.create(binaryLocation, binarySchema, {
      formatVersion: 3,
      partitionSpec: {
        'spec-id': 0,
        fields: [
          {
            'source-id': 2,
            'field-id': 1000,
            name: 'key_part',
            transform: 'identity',
          },
        ],
      },
    });
    const key = Buffer.alloc(128 * 1024).subarray(4096, 4098);
    binaryTable = await binaryTable.append(
      (async function* () {
        for (const id of [1n, 2n, 3n]) {
          key.set([Number(id), 0xab]);
          yield { id, key };
        }
        key.fill(0xff);
      })(),
    );
    const [, ...binaryIds] = await java(
      'scan-transform',
      binaryLocation,
      stringifyIcebergJson({ type: 'eq', term: 'key', value: '02AB' }),
    );
    assert.deepEqual(binaryIds, ['2']);
    assert.equal(
      await binaryTable.countRows({
        where: { op: 'eq', column: 'key', value: Uint8Array.of(2, 0xab) },
      }),
      1n,
    );
  },
);

test('Java reads data and delete files rolled by byte size', async (t) => {
  const dir = await mkdtemp(join(tmpdir(), 'iceberg-roll-java-'));
  t.after(() => rm(dir, { force: true, recursive: true }));
  let table = await LocalTable.create(dir, schema, {
    formatVersion: 2,
    properties: {
      'write.target-file-size-bytes': '4096',
      'write.delete.target-file-size-bytes': '1600',
      'write.parquet.compression-codec': 'uncompressed',
      'write.delete.avro.compression-codec': 'uncompressed',
      'write.delete.parquet.compression-codec': 'uncompressed',
    },
  });
  const data = Array.from({ length: 24 }, (_, i) => ({
    id: BigInt(i),
    message: String(i).padStart(2, '0') + 'x'.repeat(600),
  }));
  const small = Array.from({ length: 24 }, (_, i) => ({
    id: BigInt(i + 100),
    message: 'small',
  }));
  table = await table.append(data, { format: 'parquet' });
  assert.ok((await table.planFiles()).length > 1);
  table = await table.append(small, { format: 'avro' });
  const smallFile = (await table.planFiles()).find(
    ({ file }) => file.format === 'AVRO',
  ).file;
  table = await table.deletePositions(
    small.slice(1).map((_, i) => ({ path: smallFile.path, position: i + 1 })),
    { format: 'avro' },
  );
  assert.ok(
    (await table.planFiles()).find(({ file }) => file.path === smallFile.path)
      .deletes.length > 1,
  );
  table = await table.deleteEqual(
    ['message'],
    data.slice(0, 18).map(({ message }) => ({ message })),
    { format: 'parquet' },
  );
  assert.ok(
    Number(
      table.metadata.snapshots.at(-1).summary['added-equality-delete-files'],
    ) > 1,
  );
  const [, , ...actual] = await java('inspect', dir);
  const expected = [...data.slice(18), small[0]];
  assert.deepEqual(
    actual.sort(),
    expected.map(({ id, message }) => `${id}\t${message}`).sort(),
  );
  assert.deepEqual(
    (await Array.fromAsync(table.scan())).sort(compare),
    expected,
  );
});

test(
  'Java applies v2 position and equality deletes written as row-capped Parquet v1 pages',
  async (t) => {
    const dir = await mkdtemp(join(tmpdir(), 'iceberg-delete-page-cap-java-'));
    t.after(() => rm(dir, { force: true, recursive: true }));
    let table = await LocalTable.create(dir, schema, {
      formatVersion: 2,
      properties: {
        'write.parquet.page-row-limit': '4',
        'write.delete.parquet.page-row-limit': '2',
        'write.parquet.page-version': 'v2',
        'write.delete.parquet.page-version': 'v1',
      },
    });
    const rows = Array.from({ length: 12 }, (_, id) => ({
      id: BigInt(id),
      message: 'row ' + id,
    }));
    table = await table.append(rows, { format: 'parquet' });
    const [{ file: dataFile }] = await table.planFiles();
    table = await table.deletePositions(
      rows
        .slice(0, 5)
        .map((row) => ({ path: dataFile.path, position: row.id })),
      { format: 'parquet' },
    );
    table = await table.deleteEqual(
      ['id'],
      rows.slice(5, 10).map(({ id }) => ({ id })),
      { format: 'parquet' },
    );

    const [{ deletes }] = await table.planFiles();
    assert.equal(deletes.length, 2);
    for (const [file, starts, pageType] of [
      [dataFile, [0n, 4n, 8n], 'DATA_PAGE_V2'],
      ...deletes.map(({ file }) => [file, [0n, 2n, 4n], 'DATA_PAGE']),
    ]) {
      const path = file.path.startsWith('file:')
        ? fileURLToPath(file.path)
        : file.path;
      await java('verify-parquet-page-checksums', path);
      const bytes = await localFileIO.read(file.path);
      const { row_groups: groups } = parquetMetadata(bytes);
      assert.equal(groups.length, 1);
      for (const column of groups[0].columns) {
        const view = new DataView(
          bytes.buffer,
          bytes.byteOffset + Number(column.offset_index_offset),
          column.offset_index_length,
        );
        assert.deepEqual(
          readOffsetIndex({ view, offset: 0 }).page_locations.map(
            (page) => page.first_row_index,
          ),
          starts,
        );
        assert.equal(
          column.meta_data.encoding_stats.at(-1).page_type,
          pageType,
        );
      }
    }
    const [, , ...actual] = await java('inspect', dir);
    assert.deepEqual(actual, ['10\trow 10', '11\trow 11']);
    assert.equal(await table.countRows(), BigInt(actual.length));
    assert.deepEqual(await Array.fromAsync(table.scan()), rows.slice(10));
  },
);

test(
  'Java reads v2 position delete row payloads from Avro, Parquet, and ORC',
  async (t) => {
    const rows = [1n, 2n, 3n].map((id) => ({
      id,
      message: 'row ' + id,
    }));
    for (const format of ['avro', 'parquet', 'orc']) {
      const dir = await mkdtemp(
        join(tmpdir(), 'iceberg-delete-payload-java-'),
      );
      t.after(() => rm(dir, { force: true, recursive: true }));
      let table = await LocalTable.create(dir, schema, { formatVersion: 2 });
      table = await table.append(rows, { format: 'parquet' });
      const [{ file }] = await table.planFiles();
      table = await table.deletePositions(
        [{ path: file.path, position: 1n, row: rows[1] }],
        { format, payloadColumns: ['message'] },
      );

      assert.deepEqual(
        (await java('inspect', dir)).slice(2),
        ['1\trow 1', '3\trow 3'],
      );
      assert.deepEqual(
        await Array.fromAsync(table.scan()),
        [rows[0], rows[2]],
      );
    }
  },
);

test(
  'Java reads shared v2 position deletes before and after migration to deletion vectors',
  async (t) => {
    const dir = await mkdtemp(join(tmpdir(), 'iceberg-shared-position-java-'));
    t.after(() => rm(dir, { force: true, recursive: true }));
    let table = await LocalTable.create(dir, schema, { formatVersion: 2 });
    const rows = [1n, 2n, 3n, 4n, 5n, 6n].map((id) => ({
      id,
      message: 'shared',
    }));
    table = await table.append(rows, { maxRowsPerFile: 3 });
    const [first, second] = await table.planFiles();
    table = await table.deletePositions([
      { path: second.file.path, position: 0 },
      { path: first.file.path, position: 0 },
    ]);
    const [a, b] = await table.planFiles();
    assert.equal(a.deletes[0].file.path, b.deletes[0].file.path);
    assert.equal(a.deletes[0].file.referencedDataFile, null);
    const [, , ...before] = await java('inspect', dir);
    assert.deepEqual(before, [
      '2\tshared',
      '3\tshared',
      '5\tshared',
      '6\tshared',
    ]);
    assert.equal(await table.countRows(), BigInt(before.length));
    table = await table.upgrade(3);
    table = await table.deletePositions([
      { path: first.file.path, position: 1 },
    ]);
    const [, , ...partial] = await java('inspect', dir);
    assert.deepEqual(partial, ['3\tshared', '5\tshared', '6\tshared']);
    assert.equal(await table.countRows(), BigInt(partial.length));
    table = await table.deletePositions([
      { path: second.file.path, position: 1 },
    ]);
    assert.equal(
      table.metadata.snapshots.at(-1).summary['removed-position-delete-files'],
      '1',
    );
    const [, , ...after] = await java('inspect', dir);
    assert.deepEqual(after, ['3\tshared', '6\tshared']);
    assert.equal(await table.countRows(), BigInt(after.length));
  },
);

test(
  'Java reads deletion vectors across bucket partitions',
  async (t) => {
    const dir = await mkdtemp(join(tmpdir(), 'iceberg-java-bucket-vectors-'));
    t.after(() => rm(dir, { force: true, recursive: true }));
    let table = await LocalTable.create(dir, schema, {
      formatVersion: 3,
      partitionSpec,
    });
    const rows = [];
    const counts = new Map([[0, 0], [1, 0]]);
    for (let id = 1n; counts.get(0) < 2 || counts.get(1) < 2; id++) {
      const bucket = applyTransform('bucket[4]', 'long', id);
      if (bucket < 2 && counts.get(bucket) < 2) {
        rows.push({ id, message: `bucket ${bucket}` });
        counts.set(bucket, counts.get(bucket) + 1);
      }
    }
    table = await table.append(rows, { maxRowsPerFile: 1 });
    const data = await table.planFiles();
    assert.equal(data.length, rows.length);
    const targets = new Map();
    for (const task of data) {
      const bucket = task.file.partition.id_bucket;
      if (!targets.has(bucket)) {
        targets.set(bucket, task);
      }
    }
    const removed = [...targets.values()];
    assert.equal(removed.length, 2);
    table = await table.deletePositions(
      removed.map(({ file }) => ({ path: file.path, position: 0n })),
    );
    const vectors = (await table.planFiles())
      .filter(({ deletes }) => deletes.length)
      .map(({ deletes }) => deletes[0].file);
    assert.equal(vectors.length, 2);
    assert.equal(vectors[0].path, vectors[1].path);
    assert.notEqual(vectors[0].contentOffset, vectors[1].contentOffset);
    assert.deepEqual(
      new Set(vectors.map(({ partition }) => partition.id_bucket)),
      new Set([0, 1]),
    );
    const expected = (await Array.fromAsync(table.scan()))
      .map(({ id, message }) => `${id}\t${message}`)
      .sort();
    assert.deepEqual(
      (await java('inspect', dir)).slice(2).sort(),
      expected,
    );
    assert.equal(await table.countRows(), BigInt(expected.length));
  },
);

test(
  'Java reads v3 vectors after a batch migration of legacy Parquet position deletes',
  async (t) => {
    const dir = await mkdtemp(join(tmpdir(), 'iceberg-java-delete-migration-'));
    t.after(() => rm(dir, { force: true, recursive: true }));
    let table = await LocalTable.create(dir, schema, { formatVersion: 2 });
    table = await table.append(
      [1n, 2n, 3n, 4n].map((id) => ({ id, message: 'legacy' })),
      { maxRowsPerFile: 2 },
    );
    const paths = (await table.planFiles()).map(({ file }) => file.path);
    table = await table.deletePositions(
      paths.map((path) => ({ path, position: 0n })),
    );
    const before = (await java('inspect', dir)).slice(2);
    assert.deepEqual(before, ['2\tlegacy', '4\tlegacy']);
    table = await table.upgrade(3);
    const migrated = await table.rewritePositionDeleteFiles();
    const tasks = await migrated.planFiles();
    assert.deepEqual(tasks.map(({ file }) => file.path).sort(), paths.sort());
    assert.ok(
      tasks.every(
        (task) =>
          task.deletes.length === 1 && task.deletes[0].file.format === 'PUFFIN',
      ),
    );
    const vectors = tasks.map((task) => task.deletes[0].file);
    assert.equal(vectors[0].path, vectors[1].path);
    assert.notEqual(vectors[0].contentOffset, vectors[1].contentOffset);
    assert.deepEqual((await java('inspect', dir)).slice(2), before);

    const removed = await migrated.rowDelta({
      removeDataFiles: [tasks[0].file.path],
    });
    assert.deepEqual(
      await java(
        'inspect-metadata-table', dir, 'delete_files',
        'file_path', 'content_offset',
      ),
      [`${vectors[1].path}\t${vectors[1].contentOffset}`],
    );
    assert.equal(
      selectSnapshot(removed.metadata).summary['removed-dvs'], '1',
    );
    const [survivor] = await Array.fromAsync(removed.scan());
    assert.deepEqual((await java('inspect', dir)).slice(2), [
      `${survivor.id}\t${survivor.message}`,
    ]);
    assert.deepEqual((await Array.fromAsync(migrated.scan())).map(
      ({ id, message }) => `${id}\t${message}`,
    ).sort(), before);
  },
);

test(
  'Java reads changed and carried-forward lineage after v3 copy-on-write',
  async (t) => {
    const dir = await mkdtemp(join(tmpdir(), 'iceberg-java-row-rewrite-'));
    t.after(() => rm(dir, { force: true, recursive: true }));
    let table = await LocalTable.create(dir, schema, { formatVersion: 3 });
    table = await table.append(
      [1n, 2n, 3n, 4n].map((id) => ({ id, message: 'original' })),
    );
    const [{ file }] = await table.planFiles();
    table = await table.deletePositions([{ path: file.path, position: 0 }]);
    table = await table.deleteWhere({ op: 'eq', column: 'id', value: 2n });
    assert.equal(
      table.metadata.snapshots.at(-1).summary['removed-delete-files'],
      '1',
    );
    table = await table.updateWhere(
      { op: 'eq', column: 'id', value: 3n },
      { message: 'updated' },
      { format: 'avro' },
    );
    const [, , ...visible] = await java('inspect', dir);
    assert.deepEqual(visible, ['3\tupdated', '4\toriginal']);
    const sequence = table.metadata['last-sequence-number'];
    assert.deepEqual(await java('inspect-lineage', dir), [
      `3\t2\t${sequence}`,
      '4\t3\t1',
    ]);
  },
);

test(
  'exchanges Java 1.12 preview v4 Parquet manifests and deletion vectors',
  async (t) => {
    const dir = await mkdtemp(join(tmpdir(), 'iceberg-java-preview-v4-'));
    t.after(() => rm(dir, { force: true, recursive: true }));
    await java('write', dir, '4');
    const initial = await LocalTable.open(dir);
    const snapshotId = initial.metadata['current-snapshot-id'];
    assert.ok(initial.metadata.snapshots.at(-1)['manifest-list']);
    const tasks = await initial.planFiles();
    assert.equal(tasks.length, javaRows.length);
    const file = tasks.find((task) => task.file.format === 'PARQUET').file;
    assert.equal(file.valueCounts.get(1), 1n);
    assert.equal(
      Buffer.from(file.lowerBounds.get(1)).readBigInt64LE(),
      javaRows[1].id,
    );
    assert.equal(
      Buffer.from(file.upperBounds.get(1)).readBigInt64LE(),
      javaRows[1].id,
    );
    assert.equal(file.firstRowId, 0n);
    assert.deepEqual(
      (await Array.fromAsync(initial.scan())).sort(compare),
      javaRows,
    );

    await java('delete', dir);
    const current = await initial.refresh();
    const vector = (await current.planFiles()).find(
      (task) => task.file.path === file.path,
    ).deletes[0].file;
    assert.equal(vector.format, 'PUFFIN');
    assert.equal(vector.referencedDataFile, file.path);
    assert.equal(vector.recordCount, 1n);
    assert.deepEqual(await Array.fromAsync(current.scan()), [javaRows[0]]);
    assert.deepEqual(
      (await Array.fromAsync(current.scan({ snapshotId }))).sort(compare),
      javaRows,
    );
    const partitions = await Array.fromAsync(
      current.scanMetadata('partitions'),
    );
    assert.equal(
      partitions.reduce(
        (rows, partition) => rows + partition.total_record_count,
        0n,
      ),
      1n,
    );

    let writer = await current.updateProperties({
      'write.v4.manifest-layout': 'java-1.12-preview',
    });
    const row = { id: 450n, message: 'TypeScript preview' };
    writer = await writer.append([row]);
    assert.ok(writer.metadata.snapshots.at(-1)['manifest-list']);
    const [version, head, ...rows] = await java('inspect', dir);
    assert.equal(version, '4');
    assert.equal(BigInt(head), writer.metadata['current-snapshot-id']);
    assert.deepEqual(
      rows,
      [javaRows[0], row].map((item) => `${item.id}\t${item.message}`),
    );

    const [target] = await writer.planFiles({
      where: { op: 'eq', column: 'id', value: row.id },
    });
    writer = await writer.deletePositions([
      { path: target.file.path, position: 0n },
    ]);
    assert.deepEqual((await java('inspect', dir)).slice(2), [
      `${javaRows[0].id}\t${javaRows[0].message}`,
    ]);
    await java('append', dir);
    const refreshed = await writer.refresh();
    assert.deepEqual((await Array.fromAsync(refreshed.scan())).sort(compare), [
      javaRows[0],
      { id: 321n, message: 'mixed' },
    ]);
  },
);

test('Java reads TypeScript ORC table files and Iceberg v2 row deletes', async (
  t) => {
  const dir = await mkdtemp(join(tmpdir(), 'iceberg-orc-typescript-java-'));
  t.after(() => rm(dir, { force: true, recursive: true }));
  const id = 9007199254740993n;
  const rows = [
    { id, message: 'Köln' },
    { id: id + 1n, message: 'position' },
    { id: id + 2n, message: 'equality' },
    { id: id + 3n, message: null },
  ];
  let table = await LocalTable.create(dir, schema, {
    formatVersion: 2,
    properties: {
      'write.format.default': 'orc',
      'write.orc.compression-codec': 'zstd',
      'write.orc.stripe-size-bytes': '96',
    },
  });
  table = await table.append(rows);
  const [task] = await table.planFiles();
  assert.equal(task.file.format, 'ORC');
  assert.ok(task.file.splitOffsets.length > 1);
  table = await table.deletePositions([{ path: task.file.path, position: 1 }]);
  table = await table.deleteEqual(['id'], [{ id: id + 2n }]);
  const [remaining] = await table.planFiles();
  assert.deepEqual(
    remaining.deletes.map(({ file }) => file.format),
    ['ORC', 'ORC'],
  );
  const [version, snapshot, ...actual] = await java('inspect', dir);
  assert.equal(version, '2');
  assert.equal(BigInt(snapshot), table.metadata['current-snapshot-id']);
  assert.deepEqual(actual, [`${id}\tKöln`, `${id + 3n}\tnull`]);

  const replacement = join(dir, 'replacement.avro');
  const visible = [rows[0], rows[3]];
  const bytes = encodeRows(schema, visible);
  await writeFile(replacement, bytes);
  const rewritten = await table.rewriteFiles({
    removeDataFiles: [task.file.path],
    removeDeleteFiles: remaining.deletes.map(({ file }) => file.path),
    addDataFiles: [{
      path: replacement, format: 'AVRO',
      recordCount: visible.length, fileSize: bytes.length,
    }],
  }, { validateFromSnapshot: table.metadata['current-snapshot-id'] });
  const [, replacementId, ...after] = await java('inspect', dir);
  assert.equal(
    BigInt(replacementId), rewritten.metadata['current-snapshot-id'],
  );
  assert.deepEqual(after, actual);
});

test('Java reads TypeScript LZ4-compressed ORC files', async (t) => {
  const dir = await mkdtemp(join(tmpdir(), 'iceberg-orc-lz4-java-'));
  t.after(() => rm(dir, { force: true, recursive: true }));
  let table = await LocalTable.create(dir, schema, {
    formatVersion: 2,
    properties: { 'write.orc.compression-codec': 'lz4' },
  });
  const message = 'Köln'.repeat(400);
  const rows = [{ id: 1n, message }, { id: 2n, message: null }];
  table = await table.append(rows, { format: 'orc' });
  const [task] = await table.planFiles();
  const bytes = await localFileIO.read(task.file.path);
  assert.equal(new Proto(bytes.subarray(-1 - bytes.at(-1), -1)).number(2), 4);
  const [, , ...actual] = await java('inspect', dir);
  assert.deepEqual(actual, [`1\t${message}`, '2\tnull']);
});

test('Java reads negative-scale decimals from TypeScript ORC files', async (
  t,
) => {
  const directory = await mkdtemp(join(tmpdir(), 'iceberg-orc-decimal-scale-'));
  t.after(() => rm(directory, { force: true, recursive: true }));
  const file = join(directory, 'negative-scale.orc');
  const decimalSchema = {
    type: 'struct',
    'schema-id': 0,
    fields: [
      { id: 1, name: 'amount', type: 'decimal(10,-2)', required: false },
    ],
  };
  const rows = [
    { amount: '-1E+2' },
    { amount: '123400' },
    { amount: null },
  ];
  await writeFile(file, encodeOrc(decimalSchema, rows).bytes);
  assert.deepEqual(await java('inspect-orc-decimals', file), [
    '-100',
    '123400',
    'null',
  ]);
});

test(
  'Java reads ORC local timestamps around the epoch with UTC instants',
  async (t) => {
    const dir = await mkdtemp(join(tmpdir(), 'iceberg-orc-local-times-java-'));
    t.after(() => rm(dir, { force: true, recursive: true }));
    const dates = {
      type: 'struct',
      'schema-id': 0,
      fields: [
        { id: 1, name: 'local', type: 'timestamp', required: true },
        { id: 2, name: 'instant', type: 'timestamptz', required: true },
        {
          id: 3,
          name: 'nested',
          type: {
            type: 'list',
            'element-id': 4,
            element: 'timestamp',
            'element-required': true,
          },
          required: true,
        },
      ],
    };
    const initial = await LocalTable.create(dir, dates, { formatVersion: 2 });
    const rows = [
      { local: -1n, instant: -1_500_001n, nested: [-60_000_001n, 59_999_999n] },
      { local: 2_000_000n, instant: 0n, nested: [] },
    ];
    const table = await initial.append(rows, { format: 'orc' });
    assert.deepEqual(await Array.fromAsync(table.scan()), rows);
    assert.deepEqual(await java('inspect-orc-timestamps', dir), [
      '1969-12-31T23:59:59.999999\t1969-12-31T23:59:58.499999Z\t' +
        '[1969-12-31T23:58:59.999999, 1970-01-01T00:00:59.999999]',
      '1970-01-01T00:00:02\t1970-01-01T00:00Z\t[]',
    ]);
  },
);

for (const version of [2, 3]) {
  test(`Java and TypeScript agree on v${version} position deletes`, async (
    t) => {
    const dir = await mkdtemp(join(tmpdir(), 'iceberg-position-delete-'));
    t.after(() => rm(dir, { force: true, recursive: true }));
    const definition = {
      ...schema,
      fields: [
        ...schema.fields,
        { id: 3, name: 'score', type: 'int', required: true },
      ],
    };
    const rows = [10n, 20n, 30n, 40n].map((id, index) => ({
      id,
      message: ['removed', 'position', '雪', null][index],
      score: index - 2,
    }));
    let table = await LocalTable.create(dir, definition, {
      formatVersion: version,
    });
    table = await table.append(rows);
    await java('delete', dir);
    table = await table.refresh();
    assert.deepEqual(await Array.fromAsync(table.scan()), rows.slice(1));
    assert.deepEqual(
      await Array.fromAsync(
        table.scanColumns({ columns: ['id'], batchSize: 2 }),
      ),
      [
        { rowCount: 2, columns: { id: [20n, 30n] } },
        { rowCount: 1, columns: { id: [40n] } },
      ],
    );
    const batches = await Array.fromAsync(
      scanArrow(table, { columns: ['score', 'message'], batchSize: 2 }),
    );
    assert.deepEqual(
      batches.map((batch) => batch.numRows),
      [2, 1],
    );
    assert.deepEqual(
      batches.flatMap((batch) => Array.from(batch.getChild('score'))),
      [-1, 0, 1],
    );
    assert.deepEqual(
      batches.flatMap((batch) => Array.from(batch.getChild('message'))),
      ['position', '雪', null],
    );
    const [task] = await table.planFiles();
    table = await table.deletePositions([
      { path: task.file.path, position: 2 },
    ]);
    if (version === 2) {
      assert.equal(
        (await table.planFiles())[0].deletes[0].file.format,
        'PARQUET',
      );
    }
    assert.deepEqual(await Array.fromAsync(table.scan()), [rows[1], rows[3]]);
    table = await table.deletePositions([
      { path: task.file.path, position: 3 },
    ]);
    const [, snapshot, ...actual] = await java('inspect', dir);
    assert.equal(BigInt(snapshot), table.metadata['current-snapshot-id']);
    assert.deepEqual(actual, ['20\tposition']);
    assert.deepEqual(await Array.fromAsync(table.scan()), [rows[1]]);
    if (version === 3) {
      const [remaining] = await table.planFiles();
      assert.equal(remaining.deletes.length, 1);
      assert.equal(remaining.deletes[0].file.recordCount, 3n);
    }
  });

  test(`Java reads TypeScript v${version} equality deletes with future appends`,
    async (t) => {
    const dir = await mkdtemp(join(tmpdir(), 'iceberg-equality-delete-'));
    t.after(() => rm(dir, { force: true, recursive: true }));
    let table = await LocalTable.create(dir, schema, {
      formatVersion: version,
    });
    table = await table.append([
      { id: 1n, message: null },
      { id: 2n, message: 'keep' },
    ]);
    table = await table.deleteEqual(['message'], [{ message: null }]);
    table = await table.append([{ id: 3n, message: null }], { format: 'avro' });
    const [, , ...actual] = await java('inspect', dir);
    assert.deepEqual(actual, ['2\tkeep', '3\tnull']);
    assert.deepEqual((await Array.fromAsync(table.scan())).sort(compare), [
      { id: 2n, message: 'keep' },
      { id: 3n, message: null },
    ]);
  });

  test(`Java reads v${version} partition-scoped nested equality deletes`,
    async (t) => {
    const dir = await mkdtemp(join(tmpdir(), 'iceberg-scoped-equality-java-'));
    t.after(() => rm(dir, { force: true, recursive: true }));
    await java('write-nested', dir, String(version));
    let table = await LocalTable.open(dir);
    const snapshotId = table.metadata['current-snapshot-id'];
    table = await table.deleteEqual(
      [['info', 'score']],
      [{ info: { code: 'match', score: 0 } }, { info: null }],
      { partitionSpec: 'current', format: version === 3 ? 'parquet' : 'avro' },
    );
    table = await table.append([{ id: 5n, info: { code: 'match', score: 0 } }]);
    const ids = await java('inspect-nested-equality', dir);
    assert.deepEqual(ids.sort(), ['2', '3', '5']);
    assert.deepEqual(
      (await Array.fromAsync(table.scan({ columns: ['id'] })))
        .map((row) => row.id)
        .sort(),
      [2n, 3n, 5n],
    );
    assert.deepEqual(
      (await Array.fromAsync(table.scan({ columns: ['id'], snapshotId })))
        .map((row) => row.id)
        .sort(),
      [1n, 2n, 3n, 4n],
    );

    table = await table.deleteEqual(
      ['id', ['info', 'score']],
      [{ id: 2n, info: { code: 'match', score: 10 } }],
      { partitionSpec: 'current', format: version === 3 ? 'parquet' : 'avro' },
    );
    const columns = await Array.fromAsync(
      table.scanColumns({ columns: ['id'] }),
    );
    assert.deepEqual(columns.flatMap((batch) => batch.columns.id).sort(), [
      3n,
      5n,
    ]);
    assert.deepEqual((await java('inspect-nested-equality', dir)).sort(), [
      '3',
      '5',
    ]);
  });
}

test(
  'Java resolves reordered TypeScript field IDs, defaults, and exact decimals across schema evolution',
  async (t) => {
    const dir = await mkdtemp(join(tmpdir(), 'iceberg-java-evolution-'));
    t.after(() => rm(dir, { force: true, recursive: true }));
    let table = await LocalTable.create(dir, schema, { formatVersion: 2 });
    table = await table.append([{ id: 1n, message: 'old' }]);
    table = await table.upgrade(3);
    table = await table.updateSchema({
      ...schema,
      fields: [
        schema.fields[0],
        { ...schema.fields[1], name: 'label' },
        {
          id: 3,
          name: 'amount',
          type: 'decimal(38,2)',
          required: true,
          'initial-default': '5.20',
          'write-default': '999999999999999999999999999999999999.99',
        },
        {
          id: 4,
          name: 'generation',
          type: 'long',
          required: false,
          'initial-default': null,
          'write-default': 9223372036854775807n,
        },
        {
          id: 5,
          name: 'weight',
          type: 'double',
          required: true,
          'initial-default': 1,
          'write-default': -0,
        },
      ],
    });
    table = await table.updateSchema((edit) => edit.moveAfter('id', 'label'));
    assert.deepEqual(
      table.schema.fields.slice(0, 2).map(({ id, name }) => [id, name]),
      [[2, 'label'], [1, 'id']],
    );
    table = await table.updateSchema((edit) =>
      edit.addColumn('optional_null', 'long'),
    );
    table = await table.updatePartitionSpec(partitionSpec.fields);
    table = await table.append([{ id: 2n, label: 'parquet' }]);
    table = await table.append([{ id: 3n, label: 'avro' }], { format: 'avro' });
    assert.deepEqual(await java('inspect-evolved', dir), [
      '1\told\t5.20\tnull\t1.0\tnull',
      '2\tparquet\t999999999999999999999999999999999999.99\t' +
        '9223372036854775807\t-0.0\tnull',
      '3\tavro\t999999999999999999999999999999999999.99\t' +
        '9223372036854775807\t-0.0\tnull',
    ]);
    for (const [type, op] of [
      ['gt', 'gt'],
      ['lt-eq', 'lte'],
    ]) {
      const value = 0.5;
      const [, ...ids] = await java(
        'scan-transform',
        dir,
        stringifyIcebergJson({ type, term: 'weight', value }),
      );
      assert.deepEqual(ids.sort(), op === 'gt' ? ['1'] : ['2', '3']);
      const where = { op, column: 'weight', value };
      const actual = await Array.fromAsync(
        table.scanColumns({ columns: ['id'], where }),
      );
      assert.deepEqual(
        actual.flatMap((batch) => batch.columns.id.map(String)).sort(),
        ids,
      );
      assert.equal(await table.countRows({ where }), BigInt(ids.length));
    }
  },
);

test('Java reads v3 unknown columns promoted to structs with required children',
  async (t) => {
    const dir = await mkdtemp(join(tmpdir(), 'iceberg-java-promote-unknown-'));
    t.after(() => rm(dir, { force: true, recursive: true }));
    const original = {
      ...schema,
      fields: [
        schema.fields[0],
        { id: 2, name: 'detail', type: 'unknown', required: false },
      ],
    };
    let table = await LocalTable.create(dir, original, { formatVersion: 3 });
    const formats = ['avro', 'parquet', 'orc'];
    for (const [index, format] of formats.entries()) {
      table = await table.append([{ id: BigInt(index + 1) }], { format });
    }
    const columns = {
      type: 'struct',
      fields: [{ id: 3, name: 'quantity', type: 'int', required: true }],
    };
    table = await table.updateSchema({
      ...original,
      fields: [original.fields[0], { ...original.fields[1], type: columns }],
    });
    await assert.rejects(table.updateSchema((edit) =>
      edit.addColumn('missing_default', 'int', {
        parent: 'detail', required: true,
      })),
    /needs an initial default/);
    const expected = formats.map((_, index) => ({
      id: BigInt(index + 1), detail: null,
    }));
    for (const [index, format] of formats.entries()) {
      const row = { id: BigInt(index + 4), detail: { quantity: index + 1 } };
      table = await table.append([row], { format });
      expected.push(row);
    }
    assert.deepEqual(
      (await Array.fromAsync(table.scan())).sort(compare),
      expected,
    );
    assert.deepEqual(
      (await java('inspect-promoted-struct', dir)).sort(),
      expected.map(({ id, detail }) => `${id}\t${detail?.quantity ?? null}`),
    );
  });

test('snapshot retention plans match Java for a tagged history', async (t) => {
  const dir = await mkdtemp(join(tmpdir(), 'iceberg-java-retention-'));
  t.after(() => rm(dir, { force: true, recursive: true }));
  let table = await LocalTable.create(dir, schema, { formatVersion: 3 });
  table = await table.append([{ id: 1n, message: 'tagged' }]);
  table = await table.setRef(
    'release',
    table.metadata['current-snapshot-id'],
    'tag',
  );
  table = await table.append([{ id: 2n, message: 'expire' }]);
  table = await table.append([{ id: 3n, message: 'latest' }]);
  const cutoff = table.metadata['last-updated-ms'] + 100;
  const expected = new Set(
    planSnapshotExpiration(table.metadata, { olderThan: cutoff }).snapshotIds,
  );
  const preserved = table.metadata.snapshots
    .map((snapshot) => snapshot['snapshot-id'])
    .filter((id) => !expected.has(id));
  assert.deepEqual(
    (await java('expire', dir, String(cutoff))).map(BigInt),
    preserved,
  );
  const refreshed = await table.refresh();
  assert.deepEqual(
    refreshed.metadata['snapshot-log'].map((entry) => entry['snapshot-id']),
    [preserved.at(-1)],
  );
  assert.deepEqual(await Array.fromAsync(refreshed.scan({ ref: 'release' })), [
    { id: 1n, message: 'tagged' },
  ]);
});

test(
  'removes unused historical definitions with Java-compatible snapshot expiration in v1–v3',
  async (t) => {
    const root = await mkdtemp(
      join(tmpdir(), 'iceberg-java-expired-metadata-'),
    );
    t.after(() => rm(root, { force: true, recursive: true }));
    const firstSpec = [
      { 'source-id': 1, name: 'bucket', transform: 'bucket[4]' },
    ];
    const laterSpec = [
      ...firstSpec,
      { 'source-id': 1, name: 'identifier', transform: 'identity' },
    ];
    async function write(dir, version) {
      let table = await LocalTable.create(dir, schema, {
        formatVersion: version,
      });
      const expanded = {
        ...schema,
        fields: [
          ...schema.fields,
          { id: 3, name: 'label', type: 'string', required: false },
        ],
      };
      table = await table.updateSchema(expanded);
      table = await table.updatePartitionSpec(firstSpec);
      table = await table.append([{ id: 1n, message: 'first' }]);
      table = await table.updateSchema({
        ...expanded,
        fields: [
          ...expanded.fields,
          { id: 4, name: 'note', type: 'string', required: false },
        ],
      });
      table = await table.updatePartitionSpec(laterSpec);
      return table.append([{ id: 2n, message: 'second' }]);
    }

    for (const version of [1, 2, 3]) {
      const javaDir = join(root, 'java-' + version);
      const tsDir = join(root, 'ts-' + version);
      const reference = await write(javaDir, version);
      const source = await write(tsDir, version);
      const cutoff = Date.now() + 1000;
      assert.equal(source.metadata.schemas.length, 3);
      assert.equal(source.metadata['partition-specs'].length, 3);
      const expiredList = source.metadata.snapshots[0]['manifest-list'];
      await java('expire', javaDir, String(cutoff), 'clean-metadata');
      const expected = (await reference.refresh()).metadata;
      const cleaned = await source.expireSnapshots({
        olderThan: cutoff,
        cleanExpiredMetadata: true,
      });
      const actual = cleaned.metadata;
      assert.deepEqual(actual.schemas, expected.schemas);
      assert.deepEqual(actual['partition-specs'], expected['partition-specs']);
      assert.deepEqual(
        actual.schemas.map((schema) => schema['schema-id']),
        [actual['current-schema-id']],
      );
      assert.deepEqual(
        actual['partition-specs'].map((spec) => spec['spec-id']),
        [1, 2],
      );
      assert.equal(actual['last-column-id'], source.metadata['last-column-id']);
      assert.equal(
        actual['last-partition-id'],
        source.metadata['last-partition-id'],
      );
      assert.equal(actual.snapshots.length, 1);
      assert.ok((await localFileIO.size(expiredList)) > 0n);
      assert.deepEqual((await java('inspect', tsDir)).slice(2).sort(), [
        '1\tfirst',
        '2\tsecond',
      ]);
      assert.equal(
        await cleaned.expireSnapshots({
          olderThan: cutoff,
          cleanExpiredMetadata: true,
        }),
        cleaned,
      );
    }
  },
);

test(
  'reclaims expired snapshot files at the same cleanup levels as Java',
  async (t) => {
    const root = await mkdtemp(join(tmpdir(), 'iceberg-java-expired-files-'));
    t.after(() => rm(root, { force: true, recursive: true }));
    async function prepare(dir, version) {
      let table = await LocalTable.create(dir, schema, {
        formatVersion: version,
      });
      table = await table.append([{ id: 1n, message: 'old' }], {
        format: 'avro',
      });
      const [old] = await table.planFiles();
      const oldManifests = await loadSnapshotManifests(
        localFileIO,
        table.metadata.snapshots[0],
      );
      table = await table.writeTableStatistics([
        { type: 'fixture', fields: [1], data: Buffer.from('statistics') },
      ]);
      const stats = table.metadata.statistics[0]['statistics-path'];
      table = await table.replacePartitions([{ id: 2n, message: 'kept' }], {
        format: 'avro',
      });
      const expiredLists = table.metadata.snapshots.map(
        (snapshot) => snapshot['manifest-list'],
      );
      table = await table.append([{ id: 3n, message: 'latest' }], {
        format: 'avro',
      });
      return {
        table,
        dataPath: old.file.path,
        expiredMetadata: [
          ...expiredLists,
          ...oldManifests.map((manifest) => manifest.path),
          stats,
        ],
      };
    }
    for (const [version, level] of [
      [1, 'metadata-only'],
      [2, 'all'],
      [3, 'all'],
    ]) {
      const javaDir = join(root, 'java-' + version);
      const tsDir = join(root, 'ts-' + version);
      const reference = await prepare(javaDir, version);
      const source = await prepare(tsDir, version);
      const cutoff = Date.now() + 1000;
      await java('expire', javaDir, String(cutoff), level);
      const result = await source.table.expireSnapshots({
        olderThan: cutoff,
        cleanupLevel: level,
      });
      for (const { dataPath, expiredMetadata } of [reference, source]) {
        for (const file of expiredMetadata) {
          await assert.rejects(localFileIO.read(file), { code: 'ENOENT' });
        }
        if (level === 'all') {
          await assert.rejects(localFileIO.read(dataPath), { code: 'ENOENT' });
        } else {
          assert.ok((await localFileIO.size(dataPath)) > 0n);
        }
      }
      assert.equal(result.metadata.snapshots.length, 1);
      assert.deepEqual((await java('inspect', tsDir)).slice(2).sort(), [
        '2\tkept',
        '3\tlatest',
      ]);
      assert.deepEqual(
        (await Array.fromAsync((await reference.table.refresh()).scan()))
          .map((row) => row.id)
          .sort(),
        [2n, 3n],
      );
    }
  },
);

test(
  'retries a v2 metadata codec change when a Java append publishes first',
  async (t) => {
    const root = await mkdtemp(join(tmpdir(), 'iceberg-java-codec-race-'));
    t.after(() => rm(root, { force: true, recursive: true }));
    const link = fs.link;
    const key = 'write.metadata.compression-codec';
    let pendingAppend;
    t.mock.method(fs, 'link', async (source, destination) => {
      if (
        pendingAppend !== undefined &&
        destination.startsWith(join(pendingAppend, 'metadata', 'v2.')) &&
        destination.endsWith('.json')
      ) {
        const directory = pendingAppend;
        pendingAppend = undefined;
        await java('append', directory);
      }
      await link(source, destination);
    });
    for (const [previous, next] of [['none', 'gzip'], ['gzip', 'none']]) {
      const directory = join(root, previous);
      const table = await LocalTable.create(directory, schema, {
        formatVersion: 2,
        properties: { [key]: previous, 'commit.retry.num-retries': '1' },
      });
      const oldSuffix =
        previous === 'gzip' ? '.gz.metadata.json' : '.metadata.json';
      const newSuffix =
        next === 'gzip' ? '.gz.metadata.json' : '.metadata.json';
      pendingAppend = directory;
      const updated = await table.updateProperties({ [key]: next });
      assert.equal(pendingAppend, undefined);
      assert.equal(updated.metadataVersion, 3);
      assert.ok(updated.metadataLocation.endsWith('/v3' + oldSuffix));
      const files = await readdir(join(directory, 'metadata'));
      assert.deepEqual(
        files.filter((name) => name.startsWith('v2.')), ['v2' + oldSuffix],
      );
      const appended = await updated.append([
        { id: 1n, message: 'new codec' },
      ]);
      assert.ok(appended.metadataLocation.endsWith('/v4' + newSuffix));
      assert.equal(await (await LocalTable.open(directory)).countRows(), 2n);
      assert.deepEqual((await java('inspect', directory)).slice(2), [
        '1\tnew codec',
        '321\tmixed',
      ]);
    }
  },
);

test(
  'exchanges gzip and plain metadata with Java across Iceberg v1, v2, and v3',
  async (t) => {
    const root = await mkdtemp(join(tmpdir(), 'iceberg-java-gzip-metadata-'));
    t.after(() => rm(root, { force: true, recursive: true }));
    const key = 'write.metadata.compression-codec';
    for (const version of [1, 2, 3]) {
      const dir = join(root, String(version));
      let table = await LocalTable.create(dir, schema, {
        formatVersion: version,
        properties: { [key]: 'gzip' },
      });
      table = await table.append([{ id: 1n, message: 'TypeScript gzip' }], {
        format: 'avro',
      });
      assert.match(table.metadataLocation, /\/v2\.gz\.metadata\.json$/);
      assert.deepEqual((await java('inspect', dir)).slice(2), [
        '1\tTypeScript gzip',
      ]);
      await java('append', dir);
      table = await table.refresh();
      assert.match(table.metadataLocation, /\/v3\.gz\.metadata\.json$/);
      assert.equal(
        (await localFileIO.read(table.metadataLocation))
          .subarray(0, 2)
          .toString('hex'),
        '1f8b',
      );
      assert.deepEqual(
        (await Array.fromAsync(table.scan()))
          .sort(compare)
          .map((row) => row.id),
        [1n, 321n],
      );
      table = await table.updateProperties({ [key]: 'none' });
      assert.match(table.metadataLocation, /\/v4\.gz\.metadata\.json$/);
      table = await table.updateProperties({ marker: 'plain metadata' });
      assert.match(table.metadataLocation, /\/v5\.metadata\.json$/);
      assert.deepEqual((await java('inspect', dir)).slice(2), [
        '1\tTypeScript gzip',
        '321\tmixed',
      ]);
    }
  },
);

test(
  'matches Java tracked metadata retention across gzip and plain commits',
  async (t) => {
    const dir = await mkdtemp(
      join(tmpdir(), 'iceberg-java-metadata-retention-'),
    );
    t.after(() => rm(dir, { force: true, recursive: true }));
    const versionFiles = async () =>
      (await readdir(join(dir, 'metadata')))
        .filter((file) => /^v\d+\..*metadata\.json$/.test(file))
        .sort();
    let table = await LocalTable.create(dir, schema, {
      formatVersion: 3,
      properties: {
        'write.metadata.compression-codec': 'gzip',
        'write.metadata.previous-versions-max': '1',
        'write.metadata.delete-after-commit.enabled': 'true',
      },
    });
    table = await table.append([{ id: 1n, message: 'before cleanup' }]);
    const earlier = table.metadata['current-snapshot-id'];
    table = await table.append([{ id: 2n, message: 'TypeScript' }]);
    assert.deepEqual(await versionFiles(), [
      'v2.gz.metadata.json',
      'v3.gz.metadata.json',
    ]);
    assert.deepEqual((await java('inspect', dir)).slice(2), [
      '1\tbefore cleanup',
      '2\tTypeScript',
    ]);
    await java('append', dir);
    table = await table.refresh();
    assert.deepEqual(await versionFiles(), [
      'v3.gz.metadata.json',
      'v4.gz.metadata.json',
    ]);
    table = await table.updateProperties({
      'write.metadata.compression-codec': 'none',
      'write.metadata.previous-versions-max': '0',
    });
    assert.deepEqual(await versionFiles(), [
      'v4.gz.metadata.json',
      'v5.gz.metadata.json',
    ]);
    assert.deepEqual((await java('inspect', dir)).slice(2), [
      '1\tbefore cleanup',
      '2\tTypeScript',
      '321\tmixed',
    ]);
    assert.deepEqual(
      await Array.fromAsync(table.scan({ snapshotId: earlier })),
      [{ id: 1n, message: 'before cleanup' }],
    );
  },
);

test(
  'Java reads configured Avro and Parquet compression and compressed delete files',
  async (t) => {
    const dir = await mkdtemp(join(tmpdir(), 'iceberg-compression-java-'));
    t.after(() => rm(dir, { force: true, recursive: true }));
    let table = await LocalTable.create(dir, schema, { formatVersion: 2 });
    const codecs = [
      ['avro', 'gzip'],
      ['avro', 'uncompressed'],
      ['avro', 'snappy'],
      ['avro', 'zstd'],
      ['parquet', 'gzip'],
      ['parquet', 'uncompressed'],
      ['parquet', 'snappy'],
      ['parquet', 'zstd'],
      ['parquet', 'lz4_raw'],
    ];
    const expected = [];
    for (const [format, codec] of codecs) {
      const item = {
        id: BigInt(expected.length + 1),
        message: `${format} ${codec}`,
      };
      table = await table.updateProperties({
        [`write.${format}.compression-codec`]: codec,
      });
      table = await table.append([item], { format });
      expected.push(`${item.id}\t${item.message}`);
    }
    table = await table.append(
      [100n, 101n, 102n].map((id) => ({ id, message: 'deleted' })),
      { format: 'avro' },
    );
    const first = (await table.planFiles()).find(
      (task) => task.dataSequenceNumber === BigInt(expected.length + 1),
    );
    table = await table.updateProperties({
      'write.delete.avro.compression-codec': 'snappy',
      'write.delete.parquet.compression-codec': 'zstd',
    });
    table = await table.deletePositions([
      { path: first.file.path, position: 0n },
    ]);
    table = await table.deleteEqual(['id'], [{ id: 101n }], { format: 'avro' });
    table = await table.deleteEqual(['id'], [{ id: 102n }], {
      format: 'parquet',
    });
    const [version, snapshot, ...rows] = await java('inspect', dir);
    assert.equal(version, '2');
    assert.equal(BigInt(snapshot), table.metadata['current-snapshot-id']);
    assert.deepEqual(rows, expected);
  },
);

test(
  'exchanges expanded dates and precise timestamp defaults with Apache Iceberg Java',
  async (t) => {
    const root = await mkdtemp(
      join(tmpdir(), 'iceberg-java-temporal-defaults-'),
    );
    t.after(() => rm(root, { force: true, recursive: true }));
    const javaDir = join(root, 'java');
    await java('write-temporal-defaults', javaDir);
    const javaTable = await LocalTable.open(javaDir);
    assert.deepEqual(
      javaTable.schema.fields.slice(1).map((field) => field['write-default']),
      [
        '+5881580-07-11',
        '+294247-01-10T04:00:54.775807',
        '1969-12-31T23:59:59.999999999+00:00',
      ],
    );
    const defaults = (value) => ({
      'initial-default': value,
      'write-default': value,
    });
    const typeScript = {
      ...javaTable.schema,
      fields: javaTable.schema.fields.map((field) =>
        field.name === 'nano'
          ? { ...field, ...defaults('1970-01-01T05:29:59.999999999+05:30') }
          : field,
      ),
    };
    let table = await LocalTable.create(join(root, 'typescript'), typeScript, {
      formatVersion: 3,
    });
    table = await table.append([{ id: 1n }], { format: 'avro' });
    assert.deepEqual(await Array.fromAsync(table.scan()), [
      {
        id: 1n,
        date: 2_147_483_647,
        micro: 9_223_372_036_854_775_807n,
        nano: -1n,
      },
    ]);
    assert.deepEqual(await java('inspect-temporal-defaults', table.directory), [
      'date\t2147483647\t2147483647',
      'micro\t9223372036854775807\t9223372036854775807',
      'nano\t-1\t-1',
    ]);
  },
);

test('checks Java 1.12.0 compatibility with v3 multi-source layouts',
  async (t) => {
    const root = await mkdtemp(join(tmpdir(), 'iceberg-java-multi-source-'));
    t.after(() => rm(root, { recursive: true, force: true }));
    const fixture = parseIcebergJson(await readFile(new URL(
      '../test/fixtures/v3-multi-source-layout.json', import.meta.url,
    ), 'utf8'));
    const [withSources] = fixture.schemas;
    for (const kind of ['partition', 'sort']) {
      const table = await LocalTable.create(
        join(root, kind), withSources, { formatVersion: 3 },
      );
      const metadata = kind === 'partition' ? {
        ...table.metadata,
        'partition-specs': fixture['partition-specs'],
        'last-partition-id': fixture['last-partition-id'],
      } : {
        ...table.metadata,
        'sort-orders': [
          ...table.metadata['sort-orders'], ...fixture['sort-orders'],
        ],
        'default-sort-order-id': fixture['default-sort-order-id'],
      };
      await writeFile(new URL(table.metadataLocation),
        stringifyIcebergJson(metadata));
      const reopened = await LocalTable.open(table.directory);
      const key = kind === 'partition' ? 'partition-specs' : 'sort-orders';
      assert.deepEqual(reopened.metadata[key], metadata[key]);
      await assert.rejects(java('inspect', table.directory), /source-id/);
    }
  },
);

test('checks Java 1.12.0 compatibility with v3 complex defaults',
  async (t) => {
    const root = await mkdtemp(join(tmpdir(), 'iceberg-java-defaults-'));
    t.after(() => rm(root, { recursive: true, force: true }));
    const columns = [
      {
        id: 3, name: 'items', required: false,
        type: {
          type: 'list', 'element-id': 4, 'element-required': true,
          element: 'int',
        },
        literal: [1, 2], expected: [1, 2],
      },
      {
        id: 5, name: 'labels', required: false,
        type: {
          type: 'map', 'key-id': 6, key: 'string', 'value-id': 7,
          'value-required': true, value: 'int',
        },
        literal: { keys: ['one'], values: [1] },
        expected: new Map([['one', 1]]),
      },
      {
        id: 8, name: 'point', required: false,
        type: {
          type: 'struct',
          fields: [{
            id: 9, name: 'x', type: 'int', required: false,
            'initial-default': 7, 'write-default': 7,
          }],
        },
        literal: {}, expected: { x: 7 },
      },
    ];
    const row = { id: 1n, message: 'fixture' };
    const compatible = [];
    for (const { literal, expected, ...field } of columns) {
      const defaulted = {
        ...field, 'initial-default': literal, 'write-default': literal,
      };
      const table = await LocalTable.create(join(root, field.name), {
        ...schema, fields: [...schema.fields, defaulted],
      }, { formatVersion: 3 });
      const appended = await table.append([row], { format: 'avro' });
      assert.deepEqual(await Array.fromAsync(appended.scan()), [
        { ...row, [field.name]: expected },
      ]);
      await assert.rejects(
        java('inspect', table.directory),
        /Cannot create expression literal from/,
      );
      compatible.push({
        ...field, 'initial-default': null, 'write-default': null,
      });
    }

    const table = await LocalTable.create(join(root, 'java-compatible'), {
      ...schema, fields: [...schema.fields, ...compatible],
    }, { formatVersion: 3 });
    await table.append([row], { format: 'avro' });
    assert.deepEqual((await java('inspect', table.directory)).slice(2), [
      '1\tfixture',
    ]);
  },
);

test('preserves signed-zero map keys in Java v3 tables', async (t) => {
  const dir = await mkdtemp(join(tmpdir(), 'iceberg-java-map-defaults-'));
  t.after(() => rm(dir, { recursive: true, force: true }));
  const items = {
    id: 3,
    name: 'items',
    type: {
      type: 'map', 'key-id': 4, key: 'double',
      'value-id': 5, value: 'int', 'value-required': true,
    },
    required: false,
  };
  const withMap = { ...schema, fields: [...schema.fields, items] };
  let table = await LocalTable.create(dir, withMap, { formatVersion: 3 });
  const pairs = [[-0, 7], [0, 9]];
  for (const [i, format] of ['avro', 'parquet', 'orc'].entries()) {
    table = await table.append([{ id: BigInt(i + 1), items: pairs }], {
      format,
    });
  }
  const rows = await java('inspect-signed-zero-map', dir);
  assert.deepEqual(rows.slice(0, 2), ['1\t7\t9', '2\t7\t9']);
  // ORC 1.9.9 treats a batch of signed zeros as a repeating value.
  assert.deepEqual(rows.slice(2), ['3\t9\tnull']);
  table = await table.updateSchema((edit) => {
    edit.updateColumnDefault('items', { keys: [-0, 0], values: [7, 9] });
  });
  await assert.rejects(java('inspect-signed-zero-map', table.directory),
    /Cannot create expression literal.*ImmutableMap/);
});

test(
  'promotes Java-written dates in Avro, Parquet, and ORC and rewrites timestamps readable by Java',
  async (t) => {
    const root = await mkdtemp(join(tmpdir(), 'iceberg-java-date-promotion-'));
    t.after(() => rm(root, { force: true, recursive: true }));
    for (const [type, units] of [
      ['timestamp', 86_400_000_000n],
      ['timestamp_ns', 86_400_000_000_000n],
    ]) {
      const dir = join(root, type);
      await java('write-promotion-dates', dir);
      let table = await LocalTable.open(dir);
      assert.deepEqual(
        (await table.planFiles()).map((task) => task.file.format).sort(),
        ['AVRO', 'ORC', 'PARQUET'],
      );
      const schema = table.schema;
      table = await table.updateSchema({
        ...schema,
        fields: schema.fields.map((field) =>
          field.id === 2 ? { ...field, type } : field,
        ),
      });
      assert.deepEqual((await Array.fromAsync(table.scan())).sort(compare), [
        { id: 1n, event_date: -units },
        { id: 2n, event_date: 0n },
        { id: 3n, event_date: units },
      ]);
      table = await table.compact({
        selection: { rewriteAll: true },
        format: 'parquet',
      });
      assert.deepEqual(await java('inspect-promotion-timestamps', dir), [
        '1\t1969-12-31T00:00',
        '2\t1970-01-01T00:00',
        '3\t1970-01-02T00:00',
      ]);
    }
  },
);

test(
  'retains established aliases in Java-written ORC files without field IDs',
  async (t) => {
    const dir = await mkdtemp(join(tmpdir(), 'iceberg-java-legacy-orc-'));
    t.after(() => rm(dir, { recursive: true, force: true }));
    await java('write-legacy-orc', dir);
    const id = schema.fields[0];
    const original = { ...schema, fields: [id] };
    let table = await LocalTable.create(join(dir, 'table'), original, {
      formatVersion: 3,
      properties: {
        'schema.name-mapping.default': '[{"names":["id"],"field-id":1}]',
      },
    });
    table = await table.appendFiles([
      await table.describeDataFile(join(dir, 'previous.orc')),
    ]);
    assert.deepEqual(await Array.fromAsync(table.scan()), [{ id: 10n }]);
    table = await table.updateSchema({
      ...original,
      fields: [
        { ...id, name: 'reading' },
        { ...id, id: 2, required: false },
      ],
    });
    const next = await table.describeDataFile(join(dir, 'renamed.orc'));
    table = await table.appendFiles([next]);
    const rows = await Array.fromAsync(table.scan());
    assert.deepEqual(
      rows.sort((a, b) => Number(a.reading - b.reading)),
      [
        { reading: 10n, id: null },
        { reading: 20n, id: null },
      ],
    );
    assert.deepEqual(
      await Array.fromAsync(
        table.scan({ where: { op: 'eq', column: 'reading', value: 10n } }),
      ),
      [{ reading: 10n, id: null }],
    );
  },
);

test(
  'TypeScript projects Apache Iceberg ORC tables with nested fields and multiple codecs',
  async (t) => {
    const root = await mkdtemp(join(tmpdir(), 'iceberg-java-orc-'));
    t.after(() => rm(root, { force: true, recursive: true }));
    for (const codec of ['none', 'zlib', 'snappy', 'lzo', 'lz4', 'zstd']) {
      const dir = join(root, codec);
      await java('write-orc', dir, codec);
      const table = await LocalTable.open(dir);
      assert.equal((await table.planFiles())[0].file.format, 'ORC');
      const records = await Array.fromAsync(table.scan());
      assert.equal(records.length, 640);
      for (const [i, record] of records.entries()) {
        assert.deepEqual(
          record,
          {
            id: i % 127 === 0 ? 9_007_199_254_740_993n + BigInt(i) : -BigInt(i),
            message: i % 7 === 0 ? null : '日本語-' + (i % 5),
            amount: '-9999999999999999999999999999999999.1234',
            active: i % 3 === 0 ? null : i % 2 === 0,
            numbers: (() => {
              if (i % 3 === 0) {
                return null;
              }
              if (i % 3 === 1) {
                return [];
              }
              return [7n, null, -8n];
            })(),
            attributes: (() => {
              if (i % 3 === 0) {
                return null;
              }
              if (i % 3 === 1) {
                return new Map();
              }
              return new Map([
                [9223372036854775807n, 'value'],
                [-9223372036854775808n, null],
              ]);
            })(),
            ts:
              i % 2 === 0
                ? BigInt(Date.parse('2024-11-18T10:00:00Z')) * 1000n + 123456n
                : -1250000n,
            date: Date.parse('1500-03-01T00:00:00Z') / 86_400_000,
            uuid: 'f79c3e09-677c-4bbd-a479-3f349cb785e7',
          },
          `${codec} row ${i}`,
        );
      }
      if (codec === 'none') {
        const task = (await table.planFiles())[0];
        let bytesRead = 0;
        const ranged = await IcebergTable.fromMetadata(table.metadataLocation, {
          read(path) {
            assert.notEqual(
              path,
              task.file.path,
              'scan fetched the entire ORC object',
            );
            return localFileIO.read(path);
          },
          size: localFileIO.size,
          readRange(path, offset, length) {
            if (path === task.file.path) {
              bytesRead += length;
            }
            return localFileIO.readRange(path, offset, length);
          },
        });
        assert.deepEqual(
          await Array.fromAsync(ranged.scan({ columns: ['id'] })),
          records.map(({ id }) => ({ id })),
        );
        assert.ok(
          BigInt(bytesRead) < task.file.fileSize,
          `read ${bytesRead} bytes for a ${task.file.fileSize}-byte ORC file`,
        );
      }
      if (codec === 'zlib') {
        const originalSchema = table.schema;
        await java('delete-orc', dir);
        const updated = await table.refresh();
        const renamed = await updated.updateSchema({
          ...originalSchema,
          fields: originalSchema.fields.map((field) =>
            field.name === 'message' ? { ...field, name: 'label' } : field,
          ),
        });
        const tasks = await renamed.planFiles();
        assert.equal(tasks[0].deletes[0].file.format, 'ORC');
        const result = await Array.fromAsync(
          renamed.scan({
            columns: ['label'],
            where: { op: 'eq', column: 'id', value: -2n },
          }),
        );
        assert.deepEqual(result, [{ label: '日本語-2' }]);
        assert.equal(
          (await Array.fromAsync(renamed.scan({ columns: ['id'] }))).length,
          639,
        );
      }
    }
  },
);

function traceOrcRanges(file, stripes) {
  const reads = [];
  const io = {
    ...localFileIO,
    read(path) {
      assert.notEqual(path, file.path, 'scan fetched the entire ORC object');
      return localFileIO.read(path);
    },
    readRange(path, offset, length) {
      if (path === file.path) {
        reads.push([offset, BigInt(length)]);
      }
      return localFileIO.readRange(path, offset, length);
    },
  };
  return {
    io,
    touched() {
      const matched = stripes.flatMap(([start, length], ordinal) =>
        reads.some(
          ([offset, size]) => offset < start + length && start < offset + size,
        )
          ? [ordinal]
          : [],
      );
      reads.length = 0;
      return matched;
    },
  };
}

test(
  'scans Java Parquet text and nullable integers as Arrow across pages and files',
  async (t) => {
    const dir = await mkdtemp(join(tmpdir(), 'iceberg-java-arrow-text-'));
    t.after(() => rm(dir, { recursive: true, force: true }));
    const messages = [
      null,
      '',
      'café',
      '🍵雪',
      'A\0B',
      '\ufeffdéjà',
      'e\u0301',
      'plain text',
    ];
    const scores = [-2147483648, -7, null, 42, 2147483647];
    const compareIds = (a, b) => {
      if (a[0] === b[0]) {
        return 0;
      }
      if (a[0] < b[0]) {
        return -1;
      }
      return 1;
    };
    const rows = (batch) => {
      const ids = batch.getChild('id');
      const text = batch.getChild('message');
      const score = batch.getChild('score');
      const { values, valueOffsets } = text.data[0];
      const bytes = Buffer.from(
        values.buffer,
        values.byteOffset,
        values.byteLength,
      );
      // Verify the wire bytes as the Arrow JS string accessor consumes a
      // leading BOM.
      return [...ids].map((id, row) => [
        id,
        text.isValid(row)
          ? bytes.toString('utf8', valueOffsets[row], valueOffsets[row + 1])
          : null,
        score.get(row),
      ]);
    };

    const cases = [
      ['v1', true, 'default'],
      ['v2', true, 'mixed'],
      ['v2', false, 'ascii'],
      ['v2', false, 'small-ascii'],
    ];
    for (const [version, dictionary, mode] of cases) {
      const small = mode === 'small-ascii';
      const ascii = small || mode === 'ascii';
      const rowsPerFile = small ? 767 : 1237;
      const path = join(dir, `${version}-${mode}`);
      await java(
        'write-shared-arrow-text',
        path,
        version,
        String(dictionary),
        mode,
      );
      const expected = Array.from({ length: 3 * rowsPerFile }, (_, id) => {
        let message = messages[id % messages.length];
        if (mode === 'mixed' && id % rowsPerFile >= 611 && message !== null) {
          message = `${id}-${'雪'.repeat(64)}`;
        }
        if (ascii && message !== null) {
          message = `shared-prefix/${id}`;
          if (small && id % rowsPerFile >= 650) {
            message += '雪';
          }
        }
        return [BigInt(id), message, scores[id % scores.length]];
      });
      const table = await LocalTable.open(path);
      const tasks = await table.planFiles();
      assert.equal(tasks.length, 3);
      const expectedPage = version === 'v1' ? 'DATA_PAGE' : 'DATA_PAGE_V2';
      for (const { file } of tasks) {
        const bytes = await localFileIO.read(file.path);
        const [group] = parquetMetadata(bytes).row_groups;
        if (small) {
          assert.equal(group.num_rows, BigInt(rowsPerFile));
        }
        if (ascii) {
          const ordinal = group.columns[3].meta_data;
          assert.ok(
            ordinal.encoding_stats.some(
              (stat) =>
                stat.page_type === expectedPage &&
                stat.encoding === 'DELTA_BINARY_PACKED',
            ),
          );
          const buffer = new DataView(
            bytes.buffer,
            bytes.byteOffset,
            bytes.byteLength,
          );
          const header = readCompactStruct({
            view: buffer,
            offset: Number(ordinal.data_page_offset),
          });
          assert.equal(header.field_8.field_4, 5);
          assert.ok(header.field_8.field_1 >= 256);
        }
        for (const { meta_data: column } of group.columns.slice(1, 3)) {
          const pages = column.encoding_stats.filter(
            (stat) => stat.page_type === expectedPage,
          );
          assert.ok(pages.reduce((total, stat) => total + stat.count, 0) > 1);
          assert.equal(
            pages.some((stat) => stat.encoding.endsWith('_DICTIONARY')),
            dictionary,
            `${version} ${column.path_in_schema}`,
          );
          if (mode === 'mixed' && column.path_in_schema[0] === 'message') {
            assert.ok(
              pages.some((stat) => !stat.encoding.endsWith('_DICTIONARY')),
            );
          }
          if (ascii && column.path_in_schema[0] === 'message') {
            assert.ok(
              pages.some((stat) => stat.encoding === 'DELTA_BYTE_ARRAY'),
            );
          }
        }
      }
      const options = {
        batchSize: 113,
        fileConcurrency: 3,
        columns: ['id', 'message', 'score'],
        arrowStringEncoding: 'utf8',
      };
      const sizes = Array.from(
        { length: Math.ceil(expected.length / options.batchSize) },
        (_, index) =>
          Math.min(
            options.batchSize,
            expected.length - index * options.batchSize,
          ),
      );
      for (let replay = 0; replay < 3; replay++) {
        const batches = await Array.fromAsync(scanArrow(table, options));
        assert.deepEqual(
          batches.map((batch) => batch.numRows),
          sizes,
        );
        assert.deepEqual(batches.flatMap(rows).sort(compareIds), expected);
        const data = batches[0].getChild('message').data[0];
        data.values.fill(0);
        data.valueOffsets.fill(0);
        data.nullBitmap.fill(0);
        const score = batches[0].getChild('score').data[0];
        score.values.fill(0);
        score.nullBitmap.fill(0);
      }
      const ipc = await tableFromIPC(scanArrowIPC(table, options));
      assert.deepEqual(ipc.batches.flatMap(rows).sort(compareIds), expected);
      const records = await Array.fromAsync(
        table.scan({ columns: options.columns }),
      );
      assert.deepEqual(
        records.map((row) => [row.id, row.message, row.score]).sort(compareIds),
        expected,
      );
      const ordinalFor = (id) => {
        if (id === 0n) {
          return -2147483648;
        }
        if (id === 1n) {
          return 2147483647;
        }
        return Number(id);
      };
      const ordinals = expected
        .map(([id]) => ordinalFor(id))
        .sort((a, b) => a - b);
      for (let replay = 0; replay < 3; replay++) {
        const batches = await Array.fromAsync(
          scanArrow(table, { ...options, columns: ['ordinal'] }),
        );
        assert.deepEqual(
          batches.map((batch) => batch.numRows),
          sizes,
        );
        assert.deepEqual(
          batches
            .flatMap((batch) => Array.from(batch.getChild('ordinal')))
            .sort((a, b) => a - b),
          ordinals,
        );
        batches[0].getChild('ordinal').data[0].values.fill(0);
      }
      const integers = await Array.fromAsync(
        scanArrow(table, { ...options, columns: ['ordinal', 'score'] }),
      );
      assert.deepEqual(
        integers.map((batch) => batch.numRows),
        sizes,
      );
      const compareOrdinals = (a, b) => a[0] - b[0];
      const projected = integers.flatMap((batch) =>
        Array.from(batch.getChild('ordinal'), (ordinal, index) => [
          ordinal,
          batch.getChild('score').get(index),
        ]),
      );
      assert.deepEqual(
        projected.sort(compareOrdinals),
        expected
          .map(([id, , score]) => [ordinalFor(id), score])
          .sort(compareOrdinals),
      );

      const eq = (value) => ({ op: 'eq', column: 'score', value });
      for (const values of [
        [-2147483648, 2147483647],
        [-7, 123],
        [-8, 123],
      ]) {
        const where = { op: 'or', predicates: values.map(eq) };
        const ids = await Array.fromAsync(
          table.scan({ where, columns: ['id'] }),
          (row) => String(row.id),
        );
        const reference = await java(
          'scan-shared-arrow-scores',
          path,
          ...values.map(String),
        );
        assert.deepEqual(ids.sort(), reference.filter(Boolean).sort());
      }
    }
  },
);

test(
  'reads large Java Parquet row groups through the worker decoder',
  { skip: availableParallelism() < 2 },
  async (t) => {
    const dir = await mkdtemp(join(tmpdir(), 'iceberg-java-parquet-worker-'));
    t.after(() => rm(dir, { recursive: true, force: true }));
    await java('write-shared-arrow-text', dir, 'v2', 'true', 'large');
    const opened = await LocalTable.open(dir);
    const table = await IcebergTable.fromMetadata(opened.metadataLocation, {
      ...localFileIO,
    });
    const postMessage = Worker.prototype.postMessage;
    let dispatched = 0;
    Worker.prototype.postMessage = function (message, transferList) {
      if (message?.ranges) {
        dispatched++;
      }
      return postMessage.call(this, message, transferList);
    };
    t.after(() => {
      Worker.prototype.postMessage = postMessage;
    });

    let batches;
    for (let attempt = 0; attempt < 12; attempt++) {
      batches = await Array.fromAsync(
        scanArrow(table, {
          columns: ['ordinal', 'message', 'score'],
          batchSize: 7_019,
        }),
      );
      if (dispatched) {
        break;
      }
      await delay(10);
    }
    assert.ok(dispatched, 'Expected to decode Java Parquet pages in a worker');
    const compare = (a, b) => a[0] - b[0];
    const rows = batches.flatMap((batch) =>
      Array.from(batch.getChild('ordinal'), (id, index) => [
        id,
        batch.getChild('message').get(index),
        batch.getChild('score').get(index),
      ]),
    );
    const scores = [-2147483648, -7, null, 42, 2147483647];
    const expected = Array.from({ length: 3 * 21_257 }, (_, id) => [
      (() => {
        if (id === 0) {
          return -2147483648;
        }
        if (id === 1) {
          return 2147483647;
        }
        return id;
      })(),
      id % 8 ? '雪-' + (id % 131) : null,
      scores[id % scores.length],
    ]);
    assert.deepEqual(rows.sort(compare), expected.sort(compare));
  },
);

test(
  'matches Java integer membership scans across Parquet pages and position deletes',
  async (t) => {
    const dir = await mkdtemp(
      join(tmpdir(), 'iceberg-java-integer-membership-'),
    );
    t.after(() => rm(dir, { recursive: true, force: true }));
    const definition = {
      type: 'struct',
      'schema-id': 0,
      fields: [
        { id: 1, name: 'id', type: 'int', required: true },
        { id: 2, name: 'score', type: 'int', required: true },
      ],
    };
    const first = -2147483648;
    const second = 2147483647;
    const rows = Array.from({ length: 9667 }, (_, id) => ({
      id,
      score: (() => {
        if (id % 109 === 0) {
          return first;
        }
        if (id % 157 === 0) {
          return second;
        }
        return id % 97;
      })(),
    }));
    let table = await LocalTable.create(dir, definition, {
      formatVersion: 2,
      properties: {
        'write.parquet.page-version': 'v2',
        'write.parquet.page-row-limit': '1024',
        'write.parquet.row-group-size-bytes': '131072',
      },
    });
    table = await table.append(rows);
    const [{ file }] = await table.planFiles();
    table = await table.deletePositions(
      [0n, 109n, 8192n].map((position) => ({ path: file.path, position })),
    );
    const [, ...ids] = await java(
      'scan-transform',
      dir,
      stringifyIcebergJson({
        type: 'or',
        left: { type: 'eq', term: 'score', value: first },
        right: { type: 'eq', term: 'score', value: second },
      }),
    );
    const expected = ids.map(Number);
    assert.ok(expected.length > 100);
    assert.ok(!expected.includes(0) && !expected.includes(109));
    const eq = (value) => ({ op: 'eq', column: 'score', value });
    for (const where of [
      { op: 'or', predicates: [eq(first), eq(second)] },
      { op: 'in', column: 'score', values: [second, first] },
    ]) {
      for (const batchSize of [83, 4099]) {
        const actual = [];
        for await (const batch of scanArrow(table, {
          where,
          columns: ['id'],
          batchSize,
        })) {
          actual.push(...batch.getChild('id'));
        }
        assert.deepEqual(actual, expected);
      }
      assert.equal(await table.countRows({ where }), BigInt(expected.length));
    }
  },
);

test(
  'exchanges Parquet files with disabled leaf statistics and dictionaries with Java',
  async (t) => {
    const dir = await mkdtemp(join(tmpdir(), 'iceberg-parquet-leaf-settings-'));
    t.after(() => rm(dir, { recursive: true, force: true }));
    const reference = join(dir, 'java');
    await java('write-parquet-column-settings', reference);
    const original = await LocalTable.open(reference);
    const expected = Array.from({ length: 256 }, (_, i) => ({
      id: BigInt(i),
      details: {
        left: 'left value repeated ' + (i % 2),
        right: 'right value repeated ' + (i % 2),
      },
    }));
    assert.deepEqual(await Array.fromAsync(original.scan()), expected);
    const [{ file: javaFile }] = await original.planFiles();
    function assertMetrics(file) {
      assert.ok(file.columnSizes.get(3) > 0n);
      assert.equal(file.valueCounts.has(3), false);
      assert.equal(file.nullCounts.has(3), false);
      assert.equal(file.lowerBounds.has(3), false);
      assert.equal(file.valueCounts.get(4), 256n);
    }
    assertMetrics(javaFile);
    for (const encrypted of [false, true]) {
      const path = join(dir, encrypted ? 'encrypted' : 'plain');
      const encryption = encrypted ? fixtureEncryption : undefined;
      let table = await LocalTable.create(path, original.schema, {
        formatVersion: 3,
        properties: {
          ...original.metadata.properties,
          ...(encrypted && { 'encryption.key-id': fixtureMasterKeyId }),
        },
      });
      table = await table.append(expected, { format: 'parquet', encryption });
      const [{ file }] = await table.planFiles({ encryption });
      assertMetrics(file);
      assert.deepEqual(
        await java('read-parquet-column-settings', path),
        expected.map((row) =>
          [row.id, row.details.left, row.details.right].join('\t'),
        ),
      );
    }
  },
);

test(
  'prunes Java Parquet dictionaries in v1 and v2 pages and reads fallback pages',
  async (t) => {
    const dir = await mkdtemp(
      join(tmpdir(), 'iceberg-java-parquet-dictionaries-'),
    );
    t.after(() => rm(dir, { recursive: true, force: true }));
    const isDictionary = (stat) => stat.encoding.endsWith('_DICTIONARY');
    for (const mode of ['v1', 'v2', 'mixed']) {
      const path = join(dir, mode);
      await java('write-parquet-column-settings', path, mode, 'pad');
      const table = await LocalTable.open(path);
      const mixed = mode === 'mixed';
      const value = mixed
        ? 'tail-767-' + 'x'.repeat(64)
        : 'right value repeated 0.5';
      const where = { op: 'eq', column: ['details', 'right'], value };
      const [{ file }] = await table.planFiles({ where });
      assert.ok(file, 'the manifest bounds allow the file to be read');
      const metadata = parquetMetadata(await localFileIO.read(file.path));
      const column = metadata.row_groups[0].columns[2].meta_data;
      assert.equal(column.bloom_filter_offset, undefined);
      assert.ok(column.dictionary_page_offset < column.data_page_offset);
      assert.ok(
        column.dictionary_page_offset + column.total_compressed_size <=
          file.fileSize - 4096n,
        'the footer read does not cover the dictionary or its data pages',
      );
      const dataPages = column.encoding_stats.filter((stat) =>
        stat.page_type.startsWith('DATA_PAGE'),
      );
      assert.ok(dataPages.some(isDictionary));
      assert.equal(
        dataPages.some((stat) => !isDictionary(stat)),
        mixed,
        JSON.stringify(dataPages),
      );
      const ranges = [];
      const traced = await IcebergTable.fromMetadata(table.metadataLocation, {
        ...localFileIO,
        readRange(location, offset, length) {
          if (location === file.path) {
            ranges.push([offset, offset + BigInt(length)]);
          }
          return localFileIO.readRange(location, offset, length);
        },
      });
      assert.deepEqual(
        await Array.fromAsync(traced.scan({ where, columns: ['id'] })),
        mixed ? [{ id: 767n }] : [],
      );
      if (mixed) {
        const end =
          column.dictionary_page_offset + column.total_compressed_size;
        assert.ok(
          ranges.some(
            ([from, to]) =>
              from < end &&
              to > column.data_page_offset &&
              to !== file.fileSize,
          ),
        );
      } else {
        assert.ok(
          ranges.some(
            ([from, to]) =>
              from === column.dictionary_page_offset &&
              to === column.data_page_offset,
          ),
        );
        assert.ok(
          ranges.every(
            ([from, to]) =>
              to === file.fileSize ||
              from > column.data_page_offset ||
              to <= column.data_page_offset,
          ),
        );
        ranges.length = 0;
        const present = 'right value repeated 1';
        assert.deepEqual(
          await Array.fromAsync(
            traced.scan({
              where: { ...where, value: present },
              columns: [['details', 'right']],
            }),
          ),
          Array.from({ length: 128 }, () => ({ details: { right: present } })),
        );
        assert.deepEqual(
          ranges.filter(
            ([from, to]) =>
              from < column.data_page_offset &&
              to > column.dictionary_page_offset,
          ),
          [[column.dictionary_page_offset, column.data_page_offset]],
        );
      }
    }
  },
);

test(
  'verifies Java Parquet data and dictionary checksums on full and indexed reads',
  async (t) => {
    const dir = await mkdtemp(
      join(tmpdir(), 'iceberg-java-parquet-checksums-'),
    );
    t.after(() => rm(dir, { recursive: true, force: true }));
    const mismatch = /Parquet page checksum mismatch/;
    for (const version of ['v1', 'v2']) {
      const root = join(dir, version);
      await java(
        'write-parquet-column-settings',
        root,
        version,
        'pad',
        'checksums',
      );
      const table = await LocalTable.open(root);
      const [{ file }] = await table.planFiles();
      const path = join(root, 'data', 'settings.parquet');
      const bytes = await readFile(path);
      const [group] = parquetMetadata(bytes).row_groups;
      const [, , right, padding] = group.columns;
      assert.equal(padding.meta_data.codec, 'UNCOMPRESSED');
      const view = new DataView(
        bytes.buffer,
        bytes.byteOffset,
        bytes.byteLength,
      );
      const { page_locations: pages } = readOffsetIndex({
        view,
        offset: Number(padding.offset_index_offset),
      });
      assert.ok(pages.length > 4);
      const page = pages[2];
      const damagedByte = (offset, type) => {
        const reader = { view, offset: Number(offset) };
        const header = readCompactStruct(reader);
        assert.equal(header.field_1, type);
        const end = reader.offset + header.field_3;
        assert.equal(
          header.field_4,
          crc32(bytes.subarray(reader.offset, end)) | 0,
        );
        assert.ok(end > reader.offset && end < bytes.length - 4096);
        return end - 1;
      };
      const dataByte = damagedByte(page.offset, version === 'v1' ? 0 : 3);
      const dictionaryByte = damagedByte(
        right.meta_data.dictionary_page_offset,
        2,
      );
      await java('verify-parquet-page-checksums', path);
      const where = { op: 'eq', column: 'id', value: page.first_row_index };
      const options = { where, columns: ['id', 'padding'] };
      const expected = await Array.fromAsync(table.scan(options));
      assert.equal(expected.length, 1);
      const ranges = [];
      let damaged = false;
      const opened = await IcebergTable.fromMetadata(table.metadataLocation, {
        ...localFileIO,
        async readRange(location, offset, length) {
          if (location !== file.path) {
            return localFileIO.readRange(location, offset, length);
          }
          const start = Number(offset);
          const end = start + length;
          ranges.push([start, end]);
          const result = Buffer.from(bytes.subarray(start, end));
          if (
            !damaged &&
            start === Number(page.offset) &&
            length === page.compressed_page_size
          ) {
            result[dataByte - start] ^= 1;
            damaged = true;
          }
          return result;
        },
      });
      assert.deepEqual(await Array.fromAsync(opened.scan(options)), expected);
      assert.ok(damaged, 'the indexed read received damaged bytes');
      assert.ok(
        ranges.some(
          ([start, end]) => start < Number(page.offset) && end > dataByte,
        ),
        'the reader retried the full chunk',
      );

      for (const position of [dataByte, dictionaryByte]) {
        const changed = Buffer.from(bytes);
        changed[position] ^= 1;
        await writeFile(path, changed);
        await assert.rejects(
          java('verify-parquet-page-checksums', path),
          /CRC checksum verification failed/,
        );
        await assert.rejects(decodeParquet(changed, table.schema), mismatch);
        await assert.rejects(table.scan().next(), mismatch);
        if (position === dataByte) {
          await assert.rejects(table.scan(options).next(), mismatch);
        }
        const ids = await Array.fromAsync(table.scan({ columns: ['id'] }));
        assert.deepEqual(
          ids,
          Array.from({ length: 256 }, (_, index) => ({ id: BigInt(index) })),
        );
      }
    }
  },
);

test(
  'writes per-leaf Parquet Bloom filters that Java verifies in plaintext and encrypted files',
  async (t) => {
    const dir = await mkdtemp(
      join(tmpdir(), 'iceberg-typescript-parquet-blooms-'),
    );
    t.after(() => rm(dir, { force: true, recursive: true }));
    const indexed = {
      ...schema,
      fields: [
        schema.fields[0],
        { id: 2, name: 'payload', type: 'string', required: true },
        {
          id: 3,
          name: 'details',
          required: false,
          type: {
            type: 'struct',
            fields: [
              { id: 4, name: 'code', type: 'int', required: true },
              { id: 5, name: 'tag', type: 'string', required: true },
            ],
          },
        },
        {
          id: 6,
          name: 'numbers',
          required: false,
          type: {
            type: 'list',
            'element-id': 7,
            'element-required': false,
            element: 'long',
          },
        },
        {
          id: 8,
          name: 'amounts',
          required: true,
          type: {
            type: 'map',
            'key-id': 9,
            key: 'string',
            'value-id': 10,
            value: 'decimal(18,2)',
            'value-required': true,
          },
        },
        { id: 11, name: 'price', type: 'decimal(20,4)', required: true },
        { id: 12, name: 'tiny', type: 'decimal(8,2)', required: true },
        { id: 13, name: 'day', type: 'date', required: true },
        { id: 14, name: 'time', type: 'time', required: true },
        { id: 15, name: 'instant', type: 'timestamptz_ns', required: true },
        { id: 16, name: 'score', type: 'double', required: true },
        { id: 17, name: 'uuid', type: 'uuid', required: true },
      ],
    };
    const configured = [
      'id',
      'details.code',
      'numbers.element',
      'amounts.value',
      'price',
      'tiny',
      'day',
      'time',
      'instant',
      'score',
      'uuid',
    ];
    const paths = configured
      .map((path) => {
        if (path === 'numbers.element') {
          return 'numbers.list.element';
        }
        if (path === 'amounts.value') {
          return 'amounts.key_value.value';
        }
        return path;
      })
      .sort();
    const properties = {
      ...Object.fromEntries(
        configured.map((path) => [
          'write.parquet.bloom-filter-enabled.column.' + path,
          'true',
        ]),
      ),
      'write.parquet.bloom-filter-enabled.column.details.tag': 'false',
      'write.parquet.bloom-filter-enabled.column.missing': 'true',
      'write.parquet.bloom-filter-fpp.column.missing': 'ignored',
      'write.parquet.bloom-filter-ndv.column.id': '64',
      'write.parquet.bloom-filter-fpp.column.id': '0.001',
      'write.parquet.bloom-filter-max-bytes': '4100',
      'write.parquet.row-group-size-bytes': '50000',
      'write.parquet.compression-codec': 'uncompressed',
    };
    const uuid = 'f79c3e09-677c-4bbd-a479-3f349cb785e7';
    const rows = Array.from({ length: 512 }, (_, i) => ({
      id: BigInt(i * 2),
      payload: (String(i).padStart(3, '0') + '雪山').repeat(180),
      details: i % 17 === 0 ? null : { code: -i, tag: 'tag' + (i % 3) },
      numbers: i % 7 === 0 ? null : [2n, BigInt(i), null],
      amounts: new Map([['一', '-' + i + '.12']]),
      price: '-922337203685477.' + String(i).padStart(4, '0'),
      tiny: '-' + i + '.04',
      day: 17000 + (i % 3),
      time: 999n,
      instant: BigInt(i - 256) * 1000n + 257n,
      score: i % 2 ? -0 : 0,
      uuid,
    }));
    for (const encrypted of [false, true]) {
      const location = join(dir, encrypted ? 'encrypted' : 'plain');
      const encryption = encrypted ? fixtureEncryption : undefined;
      let table = await LocalTable.create(location, indexed, {
        formatVersion: 3,
        properties: {
          ...properties,
          'write.parquet.bloom-filter-adaptive-enabled': String(!encrypted),
          ...(encrypted && { 'encryption.key-id': fixtureMasterKeyId }),
        },
      });
      table = await table.append(rows, { encryption, format: 'parquet' });
      const [{ file }] = await table.planFiles({ encryption });
      const ranges = await openRangeFile(localFileIO, file.path, file.fileSize);
      const modular = encrypted
        ? await openModularParquet(ranges, file.keyMetadata, file.path)
        : undefined;
      const metadata =
        modular?.metadata ?? parquetMetadata(await localFileIO.read(file.path));
      assert.ok(metadata.row_groups.length > 2);
      const listed = (await java('verify-parquet-blooms', location)).map(
        (line) => line.split('\t'),
      );
      const listedByGroup = Map.groupBy(listed, ([ordinal]) => Number(ordinal));
      assert.equal(listedByGroup.size, metadata.row_groups.length);
      for (const filters of listedByGroup.values()) {
        assert.deepEqual(filters.map(([, path]) => path).sort(), paths);
        // Explicit NDV takes precedence over adaptive sizing, which differs
        // only for unestimated columns.
        assert.equal(Number(filters.find(([, path]) => path === 'id')[2]), 128);
        assert.equal(
          Number(filters.find(([, path]) => path === 'uuid')[2]),
          encrypted ? 4096 : 32,
        );
      }

      const absent = 3n;
      const payloads = metadata.row_groups.map((group) => {
        const payload = group.columns.find(
          (chunk) => chunk.meta_data.path_in_schema[0] === 'payload',
        ).meta_data;
        const start =
          payload.dictionary_page_offset ?? payload.data_page_offset;
        return [start, start + payload.total_compressed_size];
      });
      let payloadReads = 0;
      const io = {
        ...localFileIO,
        read(path) {
          assert.notEqual(path, file.path);
          return localFileIO.read(path);
        },
        readRange(path, offset, length) {
          if (
            path === file.path &&
            payloads.some(
              ([start, end]) => offset < end && start < offset + BigInt(length),
            )
          ) {
            payloadReads++;
          }
          return localFileIO.readRange(path, offset, length);
        },
      };
      const ranged = await IcebergTable.fromMetadata(
        table.metadataLocation,
        io,
      );
      const opts = (id) => ({
        encryption,
        lineage: true,
        where: { op: 'eq', column: 'id', value: id },
      });
      assert.deepEqual(await Array.fromAsync(ranged.scan(opts(absent))), []);
      assert.equal(payloadReads, 0);
      const match = await Array.fromAsync(ranged.scan(opts(4n)));
      const full = await Array.fromAsync(
        ranged.scan({ encryption, lineage: true }),
      );
      assert.deepEqual(
        match,
        full.filter((row) => row.id === 4n),
      );
      assert.equal(match[0]._row_id, file.firstRowId + 2n);
      assert.equal(Object.is(match[0].score, 0), true);
      assert.equal(Object.is(full[1].score, -0), true);
    }
  },
);

test(
  'prunes Java Parquet Bloom indexes in plaintext and authenticated encrypted modules',
  async (t) => {
    const dir = await mkdtemp(join(tmpdir(), 'iceberg-parquet-bloom-'));
    t.after(() => rm(dir, { force: true, recursive: true }));
    for (const cipher of ['PLAIN', 'AES_GCM_V1', 'AES_GCM_CTR_V1']) {
      const location = join(dir, cipher);
      await java('write-bloom-parquet', location, cipher);
      const encryption =
        cipher === 'PLAIN'
          ? undefined
          : {
              ...fixtureEncryption,
              allowParquetCtr: cipher === 'AES_GCM_CTR_V1',
            };
      let table = await LocalTable.open(location);
      const [{ file }] = await table.planFiles({ encryption });
      const ranges = await openRangeFile(localFileIO, file.path, file.fileSize);
      const modular =
        encryption &&
        (await openModularParquet(
          ranges,
          file.keyMetadata,
          file.path,
          encryption.allowParquetCtr,
        ));
      const bytes = await localFileIO.read(file.path);
      const metadata = modular?.metadata ?? parquetMetadata(bytes);
      assert.ok(metadata.row_groups.length > 1);
      let position = 0n;
      const ordinal = metadata.row_groups.findIndex((group) => {
        position += group.num_rows;
        return position > 2255n;
      });
      assert.ok(ordinal > 0);
      const group = metadata.row_groups[ordinal];
      const chunk = group.columns[0];
      const column = chunk.meta_data;
      assert.ok(column.bloom_filter_offset > 4n);
      const olderColumn = { ...column, bloom_filter_length: undefined };
      if (modular) {
        const columns = group.columns.map((other, i) =>
          i === 0 ? { ...chunk, meta_data: olderColumn } : other,
        );
        const modern = await modular.bloom(group, ordinal, 0);
        assert.ok(modern?.length);
        assert.deepEqual(
          await modular.bloom({ ...group, columns }, ordinal, 0),
          modern,
        );
      } else {
        const footerStart =
          bytes.length - Buffer.from(bytes).readUInt32LE(bytes.length - 8) - 8;
        const modern = await readParquetBloom(ranges, column, footerStart);
        assert.ok(modern?.length);
        assert.deepEqual(
          await readParquetBloom(ranges, olderColumn, footerStart),
          modern,
        );
      }

      table = await table.deletePositions(
        [{ path: file.path, position: 2256n }],
        { encryption },
      );
      const [task] = await table.planFiles({ encryption });
      const baseline = await Array.fromAsync(
        table.scan({ encryption, lineage: true }),
      );
      assert.equal(baseline.length, 5119);
      let readBytes = 0n;
      let bloomReads = 0;
      let predicateReads = 0;
      let tamper = false;
      let unreadablePages = false;
      const indexOffsets = new Set(
        metadata.row_groups.map(
          (group) => group.columns[0].column_index_offset,
        ),
      );
      const io = {
        ...localFileIO,
        read(path) {
          assert.notEqual(
            path,
            file.path,
            'should range-read the Parquet data file',
          );
          return localFileIO.read(path);
        },
        async readRange(path, offset, length) {
          if (
            unreadablePages &&
            path === file.path &&
            indexOffsets.has(offset)
          ) {
            throw new Error('Unreadable page index');
          }
          const data = await localFileIO.readRange(path, offset, length);
          if (path === file.path) {
            readBytes += BigInt(length);
            const predicateEnd =
              (column.dictionary_page_offset ?? column.data_page_offset) +
              column.total_compressed_size;
            if (
              offset < predicateEnd &&
              offset + BigInt(length) > column.data_page_offset
            ) {
              predicateReads++;
            }
            if (
              offset === column.bloom_filter_offset &&
              length === column.bloom_filter_length
            ) {
              bloomReads++;
              if (tamper) {
                const damaged = Buffer.from(data);
                if (encryption) {
                  damaged[damaged.length - 1] ^= 1;
                } else {
                  damaged[0] = 0;
                }
                return damaged;
              }
            }
          }
          return data;
        },
      };
      const ranged = await IcebergTable.fromMetadata(
        table.metadataLocation,
        io,
      );
      const match = async (where) => {
        readBytes = 0n;
        bloomReads = 0;
        predicateReads = 0;
        return Array.fromAsync(
          ranged.scan({ where, encryption, lineage: true }),
        );
      };
      const matchId = (value, op = 'eq') => ({ op, column: 'id', value });
      assert.deepEqual(await match(matchId(4511n)), []);
      assert.equal(bloomReads, 1);
      assert.ok(readBytes < 100_000n, `read ${readBytes} bytes for ${cipher}`);
      const want = baseline.filter((row) => row.id === 4510n);
      assert.equal(want[0]._row_id, file.firstRowId + 2255n);
      assert.deepEqual(
        await match({ op: 'in', column: 'id', values: [4510n, 4511n, 4512n] }),
        want,
      );
      assert.ok(bloomReads > 0);
      assert.deepEqual(
        await match({ op: 'not', predicate: matchId(4511n, 'neq') }),
        [],
      );
      assert.ok(readBytes < 100_000n);
      const residual = parseRestPredicate(table.schema, {
        type: 'eq',
        left: 4511n,
        right: { type: 'reference', id: 1 },
      });
      readBytes = 0n;
      assert.deepEqual(
        await Array.fromAsync(
          scanRestRows(
            io,
            table.metadata,
            table.schema,
            { encryption, lineage: true },
            () => [{ ...task, residual }],
          ),
        ),
        [],
      );
      assert.ok(readBytes < 100_000n);

      for (const [column, absent, present, include] of [
        ['details.code', 4511, 4510, (row) => row.details?.code === 4510],
        [
          'details.tag',
          '猫の長いラベルを使う行グループ-3x',
          '猫の長いラベルを使う行グループ-3',
          (row) => row.details?.tag === '猫の長いラベルを使う行グループ-3',
        ],
        [
          'amount',
          '2255.1000',
          '2255.0000',
          (row) => row.amount === '2255.0000',
        ],
        [
          'instant',
          2255_005_000n,
          2255_001_234n,
          (row) => row.instant === 2255_001_234n,
        ],
        ['score', 2255.75, -0, (row) => Object.is(row.score, -0)],
      ]) {
        assert.deepEqual(await match({ op: 'eq', column, value: absent }), []);
        const expected = baseline.filter(include);
        assert.ok(expected.length);
        assert.deepEqual(
          await match({ op: 'eq', column, value: present }),
          expected,
          `${cipher} ${column}`,
        );
      }

      tamper = true;
      assert.deepEqual(await match(matchId(4511n)), []);
      assert.equal(bloomReads, 1);
      assert.ok(readBytes < 200_000n, 'page bounds still reduce reads');
      unreadablePages = true;
      assert.deepEqual(await match(matchId(4511n)), []);
      assert.equal(bloomReads, 1);
      assert.ok(
        predicateReads > 0,
        'damaged indexes must be verified against the predicate column',
      );
      assert.deepEqual(
        await match({ op: 'not', predicate: matchId(4511n, 'neq') }),
        [],
      );
      assert.equal(bloomReads, 1);
      assert.ok(readBytes > 200_000n);
      assert.deepEqual(await match(matchId(4510n)), want);
    }
  },
);

test(
  'seeks Java ORC row groups in nested and encrypted columns with physical row positions intact',
  async (t) => {
    const dir = await mkdtemp(join(tmpdir(), 'iceberg-orc-row-index-'));
    t.after(() => rm(dir, { force: true, recursive: true }));
    const indexed = {
      ...schema,
      fields: [
        schema.fields[0],
        { id: 2, name: 'payload', type: 'string', required: true },
        {
          id: 3,
          name: 'details',
          required: false,
          type: {
            type: 'struct',
            fields: [
              { id: 4, name: 'code', type: 'long', required: true },
              { id: 5, name: 'flag', type: 'boolean', required: true },
              { id: 6, name: 'tag', type: 'string', required: true },
            ],
          },
        },
        {
          id: 7,
          name: 'items',
          required: true,
          type: {
            type: 'list',
            'element-id': 8,
            'element-required': true,
            element: 'int',
          },
        },
        {
          id: 9,
          name: 'lookup',
          required: true,
          type: {
            type: 'map',
            'key-id': 10,
            key: 'string',
            'value-id': 11,
            'value-required': true,
            value: 'double',
          },
        },
        { id: 12, name: 'price', required: true, type: 'decimal(20,4)' },
        { id: 13, name: 'instant', required: true, type: 'timestamptz' },
      ],
    };
    for (const [codec, encrypted] of [
      ['NONE', false],
      ['ZLIB', true],
      ['ZSTD', false],
    ]) {
      const location = join(dir, codec + '.orc');
      const [details] = await java(
        'write-indexed-orc',
        location,
        codec,
        String(encrypted),
      );
      const [indexStart, indexLength, candidates] = details
        .split('\t')
        .map(BigInt);
      assert.equal(candidates, 1003n);
      const readOptions = encrypted
        ? { orc: { keyProvider: unwrapOrcFixtureKey } }
        : {};
      let table = await LocalTable.create(join(dir, codec), indexed, {
        formatVersion: 3,
      });
      const descriptor = await table.describeDataFile(location, readOptions);
      table = await table.appendFiles([descriptor], readOptions);
      table = await table.deletePositions(
        [{ path: descriptor.path, position: 2300n }],
        readOptions,
      );
      const [task] = await table.planFiles();
      const { file } = task;
      assert.equal(task.deletes[0].file.format, 'PUFFIN');
      const baseline = await Array.fromAsync(
        table.scan({ ...readOptions, lineage: true }),
      );
      assert.equal(baseline.length, 4028);
      const expected = baseline.filter(
        (row) => row.id === 2301n || row.id === 2302n,
      );
      assert.deepEqual(
        expected.map(
          ({ id, details, items, lookup, price, instant, _row_id: rowId }) => ({
            id,
            details,
            items,
            lookup,
            price,
            instant,
            rowId,
          }),
        ),
        [2301, 2302].map((id) => ({
          id: BigInt(id),
          details: { code: -BigInt(id), flag: false, tag: 'tag' + (id % 5) },
          items: [id * 7],
          lookup: new Map([['k', id + 0.25]]),
          price: id + '.1234',
          instant: BigInt(id - 2301) * 1_000_000n + 101_234n,
          rowId: file.firstRowId + BigInt(id),
        })),
      );
      const where = encrypted
        ? { op: 'in', column: 'details.code', values: [-2300n, -2301n, -2302n] }
        : { op: 'in', column: 'id', values: [2300n, 2301n, 2302n] };
      const options = { ...readOptions, lineage: true, where };
      let bytesRead = 0n;
      let concealIndexes = false;
      let interruptSeek = false;
      const io = {
        ...localFileIO,
        read(path) {
          assert.notEqual(path, file.path);
          return localFileIO.read(path);
        },
        async readRange(path, offset, length) {
          const data = await localFileIO.readRange(path, offset, length);
          if (path !== file.path) {
            return data;
          }
          bytesRead += BigInt(length);
          if (
            interruptSeek &&
            offset > indexStart + indexLength &&
            length > 65_536
          ) {
            interruptSeek = false;
            throw new Error('Window read interrupted');
          }
          if (!concealIndexes) {
            return data;
          }
          const start = Number(indexStart > offset ? indexStart - offset : 0n);
          const end = Number(indexStart + indexLength - offset);
          return start < Math.min(end, length)
            ? Buffer.from(data).fill(0, start, Math.min(end, length))
            : data;
        },
      };
      const ranged = await IcebergTable.fromMetadata(
        table.metadataLocation,
        io,
      );
      assert.deepEqual(
        await Array.fromAsync(ranged.scan(options)),
        expected,
        codec,
      );
      assert.ok(
        bytesRead * 3n < file.fileSize,
        `read ${bytesRead} of ${file.fileSize} bytes for ${codec}`,
      );

      const buffered = await IcebergTable.fromMetadata(table.metadataLocation, {
        read: localFileIO.read,
      });
      assert.deepEqual(await Array.fromAsync(buffered.scan(options)), expected);
      const sparse = {
        ...options,
        where: { op: 'in', column: 'id', values: [32n, 2301n, 4024n] },
      };
      bytesRead = 0n;
      assert.deepEqual(
        await Array.fromAsync(ranged.scan(sparse)),
        baseline.filter((row) => [32n, 2301n, 4024n].includes(row.id)),
      );
      assert.ok(bytesRead * 4n < file.fileSize * 3n);

      const residual = parseRestPredicate(table.schema, {
        type: 'eq',
        left: { type: 'reference', id: 1 },
        right: 2301n,
      });
      bytesRead = 0n;
      assert.deepEqual(
        await Array.fromAsync(
          scanRestRows(
            io,
            table.metadata,
            table.schema,
            { ...readOptions, lineage: true },
            () => [{ ...task, residual }],
          ),
        ),
        expected.slice(0, 1),
      );
      assert.ok(bytesRead * 3n < file.fileSize);

      if (!encrypted) {
        interruptSeek = true;
        assert.deepEqual(await Array.fromAsync(ranged.scan(options)), expected);
        assert.equal(interruptSeek, false);

        concealIndexes = true;
        bytesRead = 0n;
        assert.deepEqual(await Array.fromAsync(ranged.scan(options)), expected);
        assert.ok(bytesRead * 4n > file.fileSize * 3n);
      }
    }
  },
);

test(
  'uses Java ORC Bloom indexes without dropping present or masked results',
  async (t) => {
    const dir = await mkdtemp(join(tmpdir(), 'iceberg-orc-bloom-'));
    t.after(() => rm(dir, { force: true, recursive: true }));
    const indexed = {
      ...schema,
      fields: [
        schema.fields[0],
        { id: 2, name: 'payload', type: 'string', required: true },
        {
          id: 3,
          name: 'details',
          required: false,
          type: {
            type: 'struct',
            fields: [
              { id: 4, name: 'code', type: 'long', required: true },
              { id: 6, name: 'tag', type: 'string', required: true },
            ],
          },
        },
        { id: 12, name: 'price', type: 'decimal(20,4)', required: true },
        { id: 13, name: 'instant', type: 'timestamptz', required: true },
        { id: 14, name: 'score', type: 'double', required: true },
        { id: 15, name: 'blob', type: 'binary', required: true },
      ],
    };
    for (const [codec, encrypted] of [
      ['NONE', false],
      ['ZLIB', true],
    ]) {
      const location = join(dir, codec + '.orc');
      await java(
        'write-indexed-orc',
        location,
        codec,
        String(encrypted),
        'true',
      );
      const readOptions = encrypted
        ? { orc: { keyProvider: unwrapOrcFixtureKey } }
        : {};
      let table = await LocalTable.create(join(dir, codec), indexed, {
        formatVersion: 3,
      });
      const descriptor = await table.describeDataFile(location, readOptions);
      table = await table.appendFiles([descriptor], readOptions);
      table = await table.deletePositions(
        [{ path: descriptor.path, position: 2302n }],
        readOptions,
      );
      const [task] = await table.planFiles();
      const { file } = task;
      const baseline = await Array.fromAsync(
        table.scan({ ...readOptions, lineage: true }),
      );
      const original = await localFileIO.read(file.path);
      const streams = new Map();
      if (!encrypted) {
        const bytes = Buffer.from(original);
        const psStart = bytes.length - 1 - bytes.at(-1);
        const postscript = new Proto(bytes.subarray(psStart, -1));
        const footer = new Proto(
          bytes.subarray(psStart - postscript.number(1), psStart),
        );
        const stripe = footer.messages(3)[0];
        const start = stripe.number(1) + stripe.number(2) + stripe.number(3);
        let offset = stripe.uint(1);
        const layout = new Proto(
          bytes.subarray(start, start + stripe.number(4)),
        );
        for (const stream of layout.messages(1)) {
          const kind = stream.number(1);
          const length = stream.number(3);
          if (kind === 7 || kind === 8) {
            streams.set(offset, { kind, length });
          }
          offset += BigInt(length);
        }
        assert.ok([...streams.values()].some((stream) => stream.kind === 7));
        assert.ok([...streams.values()].some((stream) => stream.kind === 8));
      }
      let bytesRead = 0n;
      let ignoredUtf8 = false;
      let reads = [];
      let decodeLegacy = false;
      let damageBloom = false;
      const io = {
        ...localFileIO,
        read(path) {
          assert.notEqual(path, file.path);
          return localFileIO.read(path);
        },
        readRange(path, offset, length) {
          if (path === file.path) {
            bytesRead += BigInt(length);
            const bloom = streams.get(offset);
            if (bloom?.length === length) {
              reads.push(bloom.kind);
              if (damageBloom || (decodeLegacy && bloom.kind === 8)) {
                ignoredUtf8 ||= bloom.kind === 8;
                return Buffer.alloc(length);
              }
            }
          }
          return localFileIO.readRange(path, offset, length);
        },
      };
      const ranged = await IcebergTable.fromMetadata(
        table.metadataLocation,
        io,
      );
      const run = async (where, extra = {}) => {
        bytesRead = 0n;
        reads = [];
        return Array.fromAsync(
          ranged.scan({ ...readOptions, where, lineage: true, ...extra }),
        );
      };
      const eq = (column, value) => ({ op: 'eq', column, value });
      const absent = eq('details.code', -2299n);
      assert.deepEqual(await run(absent), []);
      // Java writes protected-column Bloom streams outside the encrypted
      // variant.
      if (encrypted) {
        assert.ok(bytesRead > 200_000n);
      } else {
        assert.ok(bytesRead < 85_000n, `read ${bytesRead} bytes for ${codec}`);
      }
      const winning = baseline.filter((row) => row.id === 2301n);
      assert.deepEqual(
        await run({
          op: 'in',
          column: 'details.code',
          values: [-2299n, -2301n, -2302n],
        }),
        winning,
      );
      assert.deepEqual(
        await run({ op: 'not', predicate: { ...absent, op: 'neq' } }),
        [],
      );
      if (!encrypted) {
        assert.ok(bytesRead < 85_000n);
      }
      const residual = parseRestPredicate(table.schema, {
        type: 'eq',
        left: -2299n,
        right: { type: 'reference', id: 4 },
      });
      bytesRead = 0n;
      assert.deepEqual(
        await Array.fromAsync(
          scanRestRows(
            io,
            table.metadata,
            table.schema,
            { ...readOptions, lineage: true },
            () => [{ ...task, residual }],
          ),
        ),
        [],
      );
      if (!encrypted) {
        assert.ok(bytesRead < 85_000n);
      }
      for (const [where, match] of [
        [eq('details.tag', '猫tag1'), (row) => row.details?.tag === '猫tag1'],
        [eq('price', '2301.0000'), (row) => row.price === '2301.0000'],
        [eq('instant', 101_234n), (row) => row.instant === 101_234n],
        [eq('instant', -1_898_766n), (row) => row.instant === -1_898_766n],
        [eq('score', 0), (row) => Object.is(row.score, 0)],
        [eq('score', -0), (row) => Object.is(row.score, -0)],
        [
          eq('blob', Buffer.from('バイト4602')),
          (row) => Buffer.from(row.blob).equals(Buffer.from('バイト4602')),
        ],
      ]) {
        const expected = baseline.filter(match);
        assert.ok(expected.length, where.column);
        assert.deepEqual(await run(where), expected, where.column);
      }
      for (const where of [
        eq('details.tag', '猫tag2x'),
        eq('price', '2301.1234'),
        eq('instant', 561_234n),
        eq('score', 2301.5),
        eq('blob', Buffer.from('バイト4603')),
      ]) {
        assert.deepEqual(await run(where), []);
        if (!encrypted || where.column !== 'details.tag') {
          assert.ok(
            bytesRead < 85_000n,
            `read ${bytesRead} bytes for ${codec} ${where.column}`,
          );
        }
      }
      if (encrypted) {
        await assert.rejects(
          run(absent, { orc: { missingKey: 'masked' } }),
          /requires an encryption key/,
        );
      } else {
        assert.deepEqual(await run({ ...absent, op: 'neq' }), baseline);
        assert.deepEqual(reads, []);
        decodeLegacy = true;
        assert.deepEqual(await run(absent), []);
        assert.equal(ignoredUtf8, true);
        assert.ok(reads.includes(7));
        assert.ok(bytesRead < 85_000n);
        assert.deepEqual(await run(eq('details.code', -2301n)), winning);
        damageBloom = true;
        assert.deepEqual(await run(absent), []);
        assert.ok(bytesRead > 200_000n);
      }
    }
  },
);

test(
  'prunes Java ORC stripes for table and REST filters without shifting deletion vectors or row IDs',
  async (t) => {
    const dir = await mkdtemp(join(tmpdir(), 'iceberg-orc-stripe-bounds-'));
    t.after(() => rm(dir, { force: true, recursive: true }));
    const location = join(dir, 'striped.orc');
    await java('write-striped-orc', location);
    const { stripes } = await orcFixtureMetrics(location);
    assert.equal(stripes.length, 5);
    const striped = {
      ...schema,
      fields: [
        ...schema.fields,
        {
          id: 3,
          name: 'details',
          required: false,
          type: {
            type: 'struct',
            fields: [{ id: 4, name: 'code', required: true, type: 'long' }],
          },
        },
        { id: 5, name: 'score', required: true, type: 'double' },
        { id: 6, name: 'flag', required: true, type: 'boolean' },
        { id: 7, name: 'instant', required: true, type: 'timestamptz' },
        { id: 8, name: 'label', required: true, type: 'string' },
      ],
    };
    let table = await LocalTable.create(join(dir, 'table'), striped, {
      formatVersion: 3,
    });
    const descriptor = await table.describeDataFile(location);
    table = await table.appendFiles([descriptor]);
    table = await table.deletePositions([
      { path: descriptor.path, position: 216n },
    ]);
    const [task] = await table.planFiles();
    assert.equal(task.deletes[0].file.format, 'PUFFIN');
    const { file } = task;
    const { io, touched } = traceOrcRanges(file, stripes);
    const ranged = await IcebergTable.fromMetadata(table.metadataLocation, io);
    const unfiltered = await Array.fromAsync(table.scan({ lineage: true }));
    assert.equal(unfiltered.length, 319);
    const between = {
      op: 'and',
      predicates: [
        { op: 'gte', column: 'id', value: 215n },
        { op: 'lte', column: 'id', value: 217n },
      ],
    };
    const want = [
      {
        id: 215n,
        _row_id: file.firstRowId + 215n,
        _last_updated_sequence_number: task.dataSequenceNumber,
      },
      {
        id: 217n,
        _row_id: file.firstRowId + 217n,
        _last_updated_sequence_number: task.dataSequenceNumber,
      },
    ];
    const options = { where: between, columns: ['id'], lineage: true };
    assert.deepEqual(await Array.fromAsync(ranged.scan(options)), want);
    assert.deepEqual(touched(), [3]);
    assert.deepEqual(
      (
        await Array.fromAsync(
          ranged.scanRowBatches({ ...options, batchSize: 1 }),
        )
      ).flat(),
      want,
    );
    assert.deepEqual(touched(), [3]);
    assert.deepEqual(
      await Array.fromAsync(
        ranged.scanColumns({ where: between, columns: ['id'], batchSize: 1 }),
      ),
      want.map(({ id }) => ({ rowCount: 1, columns: { id: [id] } })),
    );
    assert.deepEqual(touched(), [3]);
    assert.equal(await ranged.countRows({ where: between }), 2n);
    assert.deepEqual(touched(), [3]);
    const buffered = await IcebergTable.fromMetadata(table.metadataLocation, {
      read: localFileIO.read,
    });
    assert.deepEqual(await Array.fromAsync(buffered.scan(options)), want);
    const cases = [
      [
        { op: 'is-null', column: 'details.code' },
        (row) => row.details === null,
        [0, 2],
      ],
      [
        { op: 'eq', column: 'score', value: 200.5 },
        (row) => row.score === 200.5,
        [2, 3],
      ],
      [
        { op: 'eq', column: 'score', value: 0 },
        (row) => Object.is(row.score, 0),
        [0, 2],
      ],
      [
        { op: 'is-nan', column: 'score' },
        (row) => Number.isNaN(row.score),
        [0, 1, 2, 3, 4],
      ],
      [{ op: 'eq', column: 'flag', value: true }, (row) => row.flag, [3]],
      [
        { op: 'eq', column: 'instant', value: 72_123_456n },
        (row) => row.instant === 72_123_456n,
        [3],
      ],
      [
        { op: 'eq', column: 'instant', value: -63_876_544n },
        (row) => row.instant === -63_876_544n,
        [1],
      ],
      [
        { op: 'starts-with', column: 'label', value: 'stripe1猫' },
        (row) => row.label.startsWith('stripe1猫'),
        [1],
      ],
    ];
    for (const [where, accepts, expectedStripes] of cases) {
      const actual = await Array.fromAsync(
        ranged.scan({ columns: ['id'], where }),
      );
      assert.deepEqual(
        actual.map((row) => row.id),
        unfiltered.filter(accepts).map((row) => row.id),
        JSON.stringify(where, (_, v) =>
          typeof v === 'bigint' ? String(v) : v,
        ),
      );
      assert.deepEqual(touched(), expectedStripes, where.column);
    }
    const idReference = { type: 'reference', id: 1 };
    for (const expression of [
      {
        type: 'and',
        left: { type: 'gt-eq', term: 'id', value: 215n },
        right: { type: 'lt-eq', term: 'id', value: 217n },
      },
      {
        type: 'and',
        left: { type: 'gt-eq', left: idReference, right: 215n },
        right: { type: 'lt-eq', left: idReference, right: 217n },
      },
    ]) {
      const residual = parseRestPredicate(table.schema, expression);
      assert.deepEqual(
        await Array.fromAsync(
          scanRestRows(
            io,
            table.metadata,
            table.schema,
            { columns: ['id'], lineage: true },
            () => [{ ...task, residual }],
          ),
        ),
        want,
      );
      assert.deepEqual(touched(), [3]);
    }
  },
);

test(
  'uses original encrypted ORC stripe bounds and falls back when footer keys are unavailable',
  async (t) => {
    const dir = await mkdtemp(
      join(tmpdir(), 'iceberg-orc-encrypted-stripe-bounds-'),
    );
    t.after(() => rm(dir, { force: true, recursive: true }));
    const left = join(dir, 'left');
    const right = join(dir, 'right');
    const reference = javaOrcRows(await java('write-encrypted-orc', left));
    await java('write-encrypted-orc', right);
    const merged = join(dir, 'merged.orc');
    await java(
      'merge-orc-fixtures',
      merged,
      join(left, 'data', 'encrypted.orc'),
      join(right, 'data', 'encrypted.orc'),
    );
    const { stripes, stripeKeys } = await orcFixtureMetrics(merged);
    assert.equal(stripes.length, 4);
    const source = await LocalTable.open(left);
    let table = await LocalTable.create(join(dir, 'table'), source.schema, {
      formatVersion: 2,
    });
    table = await table.appendFiles([
      await table.describeDataFile(merged, {
        orc: { keyProvider: unwrapOrcFixtureKey },
      }),
    ], { orc: { keyProvider: unwrapOrcFixtureKey } });
    const [{ file }] = await table.planFiles();
    const { io, touched } = traceOrcRanges(file, stripes);
    const ranged = await IcebergTable.fromMetadata(table.metadataLocation, io);
    const options = {
      columns: ['id', 'message'],
      where: { op: 'eq', column: 'details.code', value: -113n },
    };
    const row = { id: reference[113].id, message: reference[113].message };
    const want = [row, row];
    const requests = [];
    const key = (encrypt) => {
      const rowKey = stripeKeys.has(
        Buffer.from(encrypt.encryptedKey).toString('hex'),
      );
      requests.push([encrypt.name, rowKey]);
      return { rowKey, unwrapped: unwrapOrcFixtureKey(encrypt) };
    };
    assert.deepEqual(
      await Array.fromAsync(
        ranged.scan({
          ...options,
          orc: {
            async keyProvider(encrypt) {
              return key(encrypt).unwrapped;
            },
          },
        }),
      ),
      want,
    );
    assert.deepEqual(touched(), [1, 3]);
    assert.deepEqual(
      requests.filter(([, rowKey]) => !rowKey),
      [['details_key', false]],
    );
    requests.length = 0;
    assert.deepEqual(
      await Array.fromAsync(
        ranged.scan({
          ...options,
          orc: {
            async keyProvider(encrypt) {
              const { rowKey, unwrapped } = key(encrypt);
              return rowKey ? unwrapped : undefined;
            },
          },
        }),
      ),
      want,
    );
    assert.deepEqual(touched(), [0, 1, 2, 3]);
    assert.deepEqual(
      requests.filter(([, rowKey]) => !rowKey),
      [['details_key', false]],
    );
    requests.length = 0;
    await assert.rejects(
      Array.fromAsync(
        ranged.scan({ ...options, orc: { missingKey: 'masked' } }),
      ),
      /requires an encryption key for "details_key"/,
    );
    assert.deepEqual(touched(), []);
    const publicFilter = {
      columns: ['id', 'message'],
      where: { op: 'eq', column: 'id', value: 113n },
    };
    assert.deepEqual(
      await Array.fromAsync(
        ranged.scan({ ...publicFilter, orc: { missingKey: 'masked' } }),
      ),
      [
        { id: 113n, message: null },
        { id: 113n, message: null },
      ],
    );
    assert.deepEqual(touched(), [1, 3]);
  },
);

test(
  'reads public, masked, and encrypted columns from multistripe Apache ORC',
  async (t) => {
    const dir = await mkdtemp(join(tmpdir(), 'iceberg-java-encrypted-orc-'));
    t.after(() => rm(dir, { force: true, recursive: true }));
    const reference = javaOrcRows(await java('write-encrypted-orc', dir));
    assert.equal(reference.length, 192);
    const table = await LocalTable.open(dir);
    const [task] = await table.planFiles();
    const { file } = task;
    const bytes = await localFileIO.read(file.path);
    assert.ok(bytes.length > 16_384);
    const publicRows = reference.map(({ id }) => ({ id }));
    const masked = publicRows.map((row) => ({
      ...row,
      message: null,
      details: null,
    }));
    const unwrap = unwrapOrcFixtureKey;
    assert.throws(
      () => [...decodeOrc(bytes, table.schema)],
      /requires an encryption key/,
    );
    assert.throws(
      () => [
        ...decodeOrc(bytes, table.schema, {
          orc: { keyProvider: () => new Uint8Array(1) },
        }),
      ],
      /Invalid ORC local key/,
    );
    assert.deepEqual(
      [...decodeOrc(bytes, table.schema, { orc: { missingKey: 'masked' } })],
      masked,
    );
    assert.deepEqual(
      [...decodeOrc(bytes, table.schema, { orc: { keyProvider: unwrap } })],
      reference,
    );
    assert.deepEqual(
      await Array.fromAsync(table.scan({ orc: { missingKey: 'masked' } })),
      masked,
    );
    const orcMasks = { missingKey: 'masked' };
    const publicFilter = { op: 'lt', column: 'id', value: 3n };
    assert.deepEqual(
      await Array.fromAsync(table.scan({ where: publicFilter, orc: orcMasks })),
      masked.slice(0, 3),
    );
    await assert.rejects(
      Array.fromAsync(
        table.scan({ filter: (row) => row.id < 3n, orc: orcMasks }),
      ),
      /requires an encryption key/,
    );
    const nestedFilter = { op: 'eq', column: 'details.code', value: -2n };
    const detailsKey = {
      ...orcMasks,
      keyProvider: (key) =>
        key.name === 'details_key' ? unwrap(key) : undefined,
    };
    assert.deepEqual(
      await Array.fromAsync(
        table.scan({ where: nestedFilter, orc: detailsKey }),
      ),
      [{ ...reference[2], message: null }],
    );
    const rest = (residual) =>
      Array.fromAsync(
        scanRestRows(
          localFileIO,
          table.metadata,
          table.schema,
          { orc: orcMasks },
          () => [{ ...task, residual }],
        ),
      );
    assert.deepEqual(await rest(publicFilter), masked.slice(0, 3));
    await assert.rejects(
      rest(nestedFilter),
      /requires an encryption key for "details_key"/,
    );
    await assert.rejects(
      Array.fromAsync(
        table.scan({
          where: { op: 'is-null', column: 'details.code' },
          orc: { missingKey: 'masked' },
        }),
      ),
      /requires an encryption key/,
    );
    let bytesRead = 0;
    const ranged = await IcebergTable.fromMetadata(table.metadataLocation, {
      read(path) {
        assert.notEqual(path, file.path);
        return localFileIO.read(path);
      },
      readRange(path, offset, length) {
        if (path === file.path) {
          bytesRead += length;
        }
        return localFileIO.readRange(path, offset, length);
      },
    });
    const publicOnly = {
      keyProvider() {
        assert.fail('Public projection requested a key');
      },
    };
    assert.deepEqual(
      await Array.fromAsync(ranged.scan({ columns: ['id'], orc: publicOnly })),
      publicRows,
    );
    assert.ok(
      bytesRead < bytes.length / 2,
      `Public projection fetched ${bytesRead} bytes for a ${bytes.length
        }-byte file`,
    );
    const requests = [];
    const orc = {
      async keyProvider(key) {
        assert.equal(key.location, file.path);
        requests.push(key.name);
        return unwrap(key);
      },
    };
    assert.deepEqual(await Array.fromAsync(ranged.scan({ orc })), reference);
    assert.deepEqual(requests.sort(), ['details_key', 'message_key']);
    const buffered = await IcebergTable.fromMetadata(table.metadataLocation, {
      read: localFileIO.read,
    });
    assert.deepEqual(await Array.fromAsync(buffered.scan({ orc })), reference);
    assert.deepEqual(
      await Array.fromAsync(table.scanAppends({ orc })),
      reference,
    );
    assert.deepEqual(
      (await Array.fromAsync(table.scanChanges({ orc }))).map(
        (change) => change.row,
      ),
      reference,
    );
    assert.deepEqual(
      await Array.fromAsync(
        decodeOrcFile(
          {
            size: bytes.length,
            async read(offset, length) {
              return bytes.subarray(offset, offset + length);
            },
          },
          table.schema,
          {
            orc: {
              missingKey: 'masked',
              async keyProvider(key) {
                return key.name === 'details_key' ? unwrap(key) : undefined;
              },
            },
          },
        ),
      ),
      reference.map((row) => ({ ...row, message: null })),
    );
    const described = await table.describeDataFile(file.path, { orc });
    assert.equal(described.recordCount, 192n);
    const { sizes } = await orcFixtureMetrics(fileURLToPath(file.path));
    assert.deepEqual(
      described.columnSizes,
      new Map([...sizes].filter(([id]) => id !== 3)),
    );
    assert.equal(described.nullCounts?.get(2), 0n);
    let layout;
    const syncKeys = [];
    assert.deepEqual(
      [
        ...decodeOrc(bytes, table.schema, {
          orc: {
            keyProvider(key) {
              syncKeys.push(key.name);
              return unwrap(key);
            },
          },
          onFileLayout(value) {
            layout = value;
          },
        }),
      ],
      reference,
    );
    assert.deepEqual(layout.columnSizes, sizes);
    assert.deepEqual(syncKeys.sort(), ['details_key', 'message_key']);
    const publicSchema = { ...table.schema, fields: [table.schema.fields[0]] };
    assert.deepEqual(
      [
        ...decodeOrc(bytes, publicSchema, {
          orc: publicOnly,
          onFileLayout(value) {
            layout = value;
          },
        }),
      ],
      publicRows,
    );
    assert.deepEqual(layout.columnSizes, new Map([[1, sizes.get(1)]]));
    const upgraded = await table.upgrade(3);
    const fields = upgraded.schema.fields.map((field) =>
      field.name !== 'details'
        ? field
        : {
            ...field,
            type: {
              ...field.type,
              fields: [
                ...field.type.fields,
                {
                  id: 5,
                  name: 'tag',
                  type: 'string',
                  required: false,
                  'initial-default': 'original',
                },
              ],
            },
          },
    );
    const evolved = await upgraded.updateSchema({ ...upgraded.schema, fields });
    const evolvedScan = {
      columns: ['id', 'message'],
      where: { op: 'eq', column: 'details.tag', value: 'original' },
    };
    await assert.rejects(
      Array.fromAsync(evolved.scan({ ...evolvedScan, orc: orcMasks })),
      /"details_key"/,
    );
    assert.deepEqual(
      await Array.fromAsync(evolved.scan({ ...evolvedScan, orc: detailsKey })),
      publicRows.map((row) => ({ ...row, message: null })),
    );
  },
);

test(
  'reports original encrypted ORC column sizes for merged files and tolerates unavailable footer keys',
  async (t) => {
    const dir = await mkdtemp(join(tmpdir(), 'iceberg-java-orc-metrics-'));
    t.after(() => rm(dir, { force: true, recursive: true }));
    const left = join(dir, 'left');
    const right = join(dir, 'right');
    await java('write-encrypted-orc', left);
    await java('write-encrypted-orc', right);
    const merged = join(dir, 'merged.orc');
    await java(
      'merge-orc-fixtures',
      merged,
      join(left, 'data', 'encrypted.orc'),
      join(right, 'data', 'encrypted.orc'),
    );
    const { sizes, stripeKeys } = await orcFixtureMetrics(merged);
    assert.equal(stripeKeys.size, 4);
    const table = await LocalTable.open(left);
    const requested = [];
    const orc = {
      async keyProvider(key) {
        requested.push(Buffer.from(key.encryptedKey).toString('hex'));
        return unwrapOrcFixtureKey(key);
      },
    };
    const complete = await table.describeDataFile(merged, { orc });
    assert.equal(complete.recordCount, 384n);
    assert.deepEqual(
      complete.columnSizes,
      new Map([...sizes].filter(([id]) => id !== 3)),
    );
    const footerKeys = requested.filter((key) => !stripeKeys.has(key));
    assert.equal(footerKeys.length, 2);
    assert.equal(new Set(requested).size, requested.length);
    const rowKeysOnly = {
      async keyProvider(key) {
        if (stripeKeys.has(Buffer.from(key.encryptedKey).toString('hex'))) {
          return unwrapOrcFixtureKey(key);
        }
      },
    };
    const available = await table.describeDataFile(merged, {
      orc: rowKeysOnly,
    });
    assert.equal(available.recordCount, complete.recordCount);
    assert.deepEqual(available.nullCounts, complete.nullCounts);
    assert.deepEqual(available.columnSizes, new Map([[1, sizes.get(1)]]));
    const partial = await table.describeDataFile(merged, {
      orc: {
        keyProvider(key) {
          if (
            key.name === 'message_key' &&
            !stripeKeys.has(Buffer.from(key.encryptedKey).toString('hex'))
          ) {
            return;
          }
          return unwrapOrcFixtureKey(key);
        },
      },
    });
    assert.deepEqual(
      partial.columnSizes,
      new Map([
        [1, sizes.get(1)],
        [4, sizes.get(4)],
      ]),
    );
    requested.length = 0;
    const disabled = await table.describeDataFile(merged, {
      orc,
      metrics: false,
    });
    assert.equal(disabled.recordCount, complete.recordCount);
    assert.equal(disabled.columnSizes, undefined);
    assert.deepEqual(disabled.splitOffsets, complete.splitOffsets);
    assert.deepEqual(new Set(requested), stripeKeys);
    let imported = await LocalTable.create(
      join(dir, 'imported'),
      table.schema,
      {
        formatVersion: 2,
      },
    );
    imported = await imported.appendFiles([complete], { orc });
    const [{ file }] = await imported.planFiles();
    assert.deepEqual(file.columnSizes, complete.columnSizes);
  },
);

test(
  'keeps encrypted v3 lineage original while allowing masks on ordinary output columns',
  async (t) => {
    const dir = await mkdtemp(join(tmpdir(), 'iceberg-java-orc-lineage-'));
    t.after(() => rm(dir, { force: true, recursive: true }));
    await java('write-encrypted-orc-lineage', dir);
    let table = await LocalTable.open(dir);
    const [{ file }] = await table.planFiles();
    assert.equal(file.format, 'ORC');
    assert.ok(file.firstRowId > 0n);
    const masks = { missingKey: 'masked' };
    const expected = [
      { id: 8n, message: null, _row_id: 1n, _last_updated_sequence_number: 1n },
      { id: 7n, message: null, _row_id: 0n, _last_updated_sequence_number: 1n },
    ];
    assert.deepEqual(
      await Array.fromAsync(table.scan({ orc: masks, columns: ['id'] })),
      [{ id: 8n }, { id: 7n }],
    );
    await assert.rejects(
      Array.fromAsync(table.scan({ lineage: true, orc: masks })),
      /"details_key"/,
    );
    const rowIdOnly = {
      ...masks,
      keyProvider: (key) =>
        key.name === 'details_key' ? unwrapOrcFixtureKey(key) : undefined,
    };
    await assert.rejects(
      Array.fromAsync(table.scan({ lineage: true, orc: rowIdOnly })),
      /"sequence_key"/,
    );
    const orc = {
      ...masks,
      async keyProvider(key) {
        return key.name === 'message_key'
          ? undefined
          : unwrapOrcFixtureKey(key);
      },
    };
    const options = { lineage: true, orc };
    assert.deepEqual(await Array.fromAsync(table.scan(options)), expected);
    const buffered = await IcebergTable.fromMetadata(table.metadataLocation, {
      read: localFileIO.read,
    });
    assert.deepEqual(await Array.fromAsync(buffered.scan(options)), expected);
    const snapshotId = table.metadata.snapshots[0]['snapshot-id'];
    assert.deepEqual(
      await Array.fromAsync(
        table.scan({ lineage: true, snapshotId, orc: masks }),
      ),
      [
        {
          id: 7n,
          message: 'row-7',
          _row_id: 0n,
          _last_updated_sequence_number: 1n,
        },
        {
          id: 8n,
          message: 'row-8',
          _row_id: 1n,
          _last_updated_sequence_number: 1n,
        },
      ],
    );
    table = await table.deletePositions([{ path: file.path, position: 0n }]);
    assert.deepEqual(
      await Array.fromAsync(table.scan(options)),
      expected.slice(1),
    );
  },
);

test(
  'uses original encrypted ORC values for rewrites, delete migration, and statistics',
  async (t) => {
    const dir = await mkdtemp(join(tmpdir(), 'iceberg-java-orc-maintenance-'));
    t.after(() => rm(dir, { force: true, recursive: true }));
    const reference = javaOrcRows(await java('write-encrypted-orc', dir));
    let table = await LocalTable.open(dir);
    const head = table.metadata['current-snapshot-id'];
    const [{ file }] = await table.planFiles();
    const orc = {
      async keyProvider(key) {
        assert.match(key.location, /\.orc$/);
        return unwrapOrcFixtureKey(key);
      },
    };
    const masked = { orc: { missingKey: 'masked' } };
    await assert.rejects(
      table.computeDistinctValueStatistics([2], masked),
      /requires an encryption key/,
    );
    await assert.rejects(
      table.compact({ ...masked, selection: { rewriteAll: true } }),
      /requires an encryption key/,
    );
    assert.equal((await table.refresh()).metadata['current-snapshot-id'], head);
    const [sketch] = await table.computeDistinctValueStatistics([2], { orc });
    assert.equal(sketch.properties.ndv, String(reference.length));
    table = await table.writeDistinctValueStatistics([2], { orc });
    assert.deepEqual(
      await (await table.readTableStatistics()).readBlob(0),
      sketch.data,
    );

    const unchanged = reference.filter(({ id }) => id !== 7n);
    const updated = reference.map((row) =>
      row.id === 7n ? { ...row, message: 'edited' } : row,
    );
    const where = { op: 'eq', column: 'message', value: reference[7].message };
    table = await table.setRef('compact', head);
    table = await table.compact({
      selection: { rewriteAll: true },
      orc,
      branch: 'compact',
    });
    assert.deepEqual(
      await Array.fromAsync(table.scan({ ref: 'compact' })),
      reference,
    );
    assert.deepEqual(
      (await table.planFiles({ ref: 'compact' })).map(
        (task) => task.file.format,
      ),
      ['PARQUET'],
    );
    table = await table.setRef('update', head);
    table = await table.updateWhere(
      where,
      { message: 'edited' },
      { orc, branch: 'update' },
    );
    assert.deepEqual(
      await Array.fromAsync(table.scan({ ref: 'update' })),
      updated,
    );
    table = await table.setRef('delete', head);
    table = await table.deleteWhere(where, { orc, branch: 'delete' });
    assert.deepEqual(
      await Array.fromAsync(table.scan({ ref: 'delete' })),
      unchanged,
    );

    await java('write-encrypted-orc-deletes', dir, reference[7].message);
    table = await table.refresh();
    const live = reference.filter(({ id }) => id !== 3n && id !== 7n);
    assert.deepEqual(await Array.fromAsync(table.scan({ orc })), live);
    const messageOnly = {
      missingKey: 'masked',
      keyProvider: (key) =>
        key.name === 'message_key' ? unwrapOrcFixtureKey(key) : undefined,
    };
    assert.deepEqual(
      await Array.fromAsync(table.scan({ orc: messageOnly })),
      live.map((row) => ({ ...row, details: null })),
    );
    await assert.rejects(
      Array.fromAsync(
        table.scan({
          columns: ['id'],
          orc: {
            missingKey: 'masked',
            keyProvider: (key) =>
              key.location === file.path ? undefined : unwrapOrcFixtureKey(key),
          },
        }),
      ),
      /requires an encryption key for "message_key"/,
    );
    await assert.rejects(
      table.computePartitionStatistics({ exact: true, ...masked }),
      /requires an encryption key/,
    );
    const stats = await table.computePartitionStatistics({ exact: true, orc });
    assert.equal(stats[0].total_record_count, BigInt(live.length));
    table = await table.writePartitionStatistics({ exact: true, orc });
    assert.deepEqual(await table.readPartitionStatistics(), stats);

    await t.test(
      'reads and rewrites encrypted ORC position deletes with authenticated keys',
      async () => {
        const head = table.metadata['current-snapshot-id'];
        const branch = 'orc-legacy-rewrite';
        table = await table.setRef(branch, head);
        const read = { ref: branch, orc };
        const original = await Array.fromAsync(
          table.scanMetadata('position_deletes', read),
        );
        assert.deepEqual(
          original.map((row) => [row.file_path, row.pos]),
          [[file.path, 3n]],
        );
        const paths = [original[0].delete_file_path];
        await assert.rejects(
          table.rewritePositionDeleteFiles({ branch, paths }),
          /requires an encryption key/,
        );
        assert.equal(
          (await table.refresh()).metadataLocation,
          table.metadataLocation,
        );
        table = await table.rewritePositionDeleteFiles({ branch, paths, orc });
        assert.deepEqual(await Array.fromAsync(table.scan(read)), live);
        const rewritten = await Array.fromAsync(
          table.scanMetadata('position_deletes', read),
        );
        assert.deepEqual(
          rewritten.map((row) => [row.file_path, row.pos]),
          [[file.path, 3n]],
        );
        assert.notEqual(
          rewritten[0].delete_file_path,
          original[0].delete_file_path,
        );
        assert.ok(rewritten[0].delete_file_path.endsWith('.parquet'));
      },
    );

    table = await table.upgrade(3);
    await t.test(
      'migrates encrypted ORC position deletes to a v3 deletion vector',
      async () => {
        const branch = 'orc-vector-rewrite';
        table = await table.setRef(
          branch,
          table.metadata['current-snapshot-id'],
        );
        table = await table.rewritePositionDeleteFiles({ branch, orc });
        assert.deepEqual(
          await Array.fromAsync(table.scan({ ref: branch, orc })),
          live,
        );
        const [position] = await Array.fromAsync(
          table.scanMetadata('position_deletes', { ref: branch, orc }),
        );
        assert.deepEqual([position.file_path, position.pos], [file.path, 3n]);
        assert.ok(position.content_offset > 0n);
        const [task] = await table.planFiles({ ref: branch });
        assert.deepEqual(task.deletes.map(({ file }) => file.format).sort(), [
          'ORC',
          'PUFFIN',
        ]);
      },
    );
    await t.test(
      'merges encrypted ORC and preserves old deletes in both write modes',
      async () => {
        table = await table.setRef(
          'orc-merge-base',
          table.metadata['current-snapshot-id'],
        );
        table = await table.append(
          [{ id: 193n, message: 'new', details: null }],
          { branch: 'orc-merge-base' },
        );
        const mergeBase = table.metadata.refs['orc-merge-base']['snapshot-id'];
        const before = (
          await Array.fromAsync(
            table.scan({ snapshotId: mergeBase, lineage: true, orc }),
          )
        ).sort(compare);
        const patch = [{ id: 8n, message: 'merged' }];
        for (const mode of ['copy-on-write', 'merge-on-read']) {
          const branch = `orc-merge-${mode}`;
          table = await table.setRef(branch, mergeBase);
          table = await table.updateProperties({ 'write.merge.mode': mode });
          table = await table.mergeInto(patch, { keys: ['id'], branch, orc });
          const snapshot = selectSnapshot(table.metadata, { ref: branch });
          const rows = (
            await Array.fromAsync(
              table.scan({ ref: branch, lineage: true, orc }),
            )
          ).sort(compare);
          assert.deepEqual(
            rows,
            before.map((row) =>
              row.id === 8n
                ? {
                    ...row,
                    message: 'merged',
                    _last_updated_sequence_number: snapshot['sequence-number'],
                  }
                : row,
            ),
          );
          const tasks = await table.planFiles({ ref: branch });
          const original = tasks.find((task) => task.file.path === file.path);
          if (mode === 'merge-on-read') {
            assert.deepEqual(
              original.deletes.map(({ file }) => file.format).sort(),
              ['ORC', 'PUFFIN'],
            );
          } else {
            assert.equal(original, undefined);
          }
        }
      },
    );
    table = await table.setRef(
      'merge-on-read',
      table.metadata['current-snapshot-id'],
    );
    table = await table.updateProperties({
      'write.update.mode': 'merge-on-read',
      'write.delete.mode': 'merge-on-read',
    });
    table = await table.updateWhere(
      { op: 'eq', column: 'details.code', value: -8n },
      { message: 'edited' },
      {
        branch: 'merge-on-read',
        orc,
      },
    );
    table = await table.deleteWhere(
      { op: 'eq', column: 'details.code', value: -9n },
      { branch: 'merge-on-read', orc },
    );
    assert.deepEqual(
      (await Array.fromAsync(table.scan({ ref: 'merge-on-read', orc }))).sort(
        compare,
      ),
      live
        .filter(({ id }) => id !== 9n)
        .map((row) => (row.id === 8n ? { ...row, message: 'edited' } : row)),
    );
    await assert.rejects(
      table.deletePositions([{ path: file.path, position: 8n }]),
      /requires an encryption key/,
    );
    table = await table.deletePositions([{ path: file.path, position: 8n }], {
      orc,
    });
    const [{ deletes }] = await table.planFiles();
    assert.deepEqual(deletes.map(({ file }) => file.format).sort(), [
      'ORC',
      'PUFFIN',
    ]);
    const remaining = live.filter(({ id }) => id !== 8n);
    assert.deepEqual(await Array.fromAsync(table.scan({ orc })), remaining);

    let encrypted = await LocalTable.create(
      join(dir, 'destination'),
      table.schema,
      {
        formatVersion: 3,
        properties: { 'encryption.key-id': fixtureMasterKeyId },
      },
    );
    const stored = sealFile(
      await localFileIO.read(file.path),
      encryptionWriter(encrypted.metadata, fixtureEncryption),
    );
    const location = join(dir, 'external.orc');
    await writeFile(location, stored.bytes);
    const descriptor = await encrypted.describeDataFile(location, {
      keyMetadata: stored.keyMetadata,
      encryption: fixtureEncryption,
      orc,
    });
    assert.equal(descriptor.columnSizes, null);
    encrypted = await encrypted.appendFiles([descriptor], {
      encryption: fixtureEncryption,
      orc,
    });
    encrypted = await encrypted.compact({
      selection: { rewriteAll: true },
      orc,
      encryption: fixtureEncryption,
      format: 'parquet',
    });
    const compacted = await encrypted.planFiles({
      encryption: fixtureEncryption,
    });
    assert.equal(compacted.length, 1);
    assert.equal(
      (await localFileIO.read(compacted[0].file.path))
        .subarray(0, 4)
        .toString('ascii'),
      'PARE',
    );
    assert.deepEqual(
      await Array.fromAsync(encrypted.scan({ encryption: fixtureEncryption })),
      reference,
    );
  },
);

test('writes v1 predicate-delete survivors from Java ORC as ORC', async (t) => {
  const dir = await mkdtemp(join(tmpdir(), 'iceberg-java-orc-rewrite-'));
  t.after(() => rm(dir, { force: true, recursive: true }));
  await java('write-orc', dir, 'zstd', '1');
  let table = await LocalTable.open(dir);
  table = await table.updateProperties({ 'write.format.default': 'orc' });
  const before = await Array.fromAsync(table.scan());
  const snapshotId = table.metadata['current-snapshot-id'];
  const removed = before[0];
  table = await table.deleteWhere({
    op: 'eq',
    column: 'id',
    value: removed.id,
  });
  assert.deepEqual(
    (await table.planFiles()).map((task) => task.file.format),
    ['ORC'],
  );
  assert.deepEqual(await Array.fromAsync(table.scan()), before.slice(1));
  assert.deepEqual(await Array.fromAsync(table.scan({ snapshotId })), before);
  const [, , ...javaVisible] = await java('inspect', dir);
  assert.equal(javaVisible.length, 639);
  assert.ok(!javaVisible.some((line) => line.startsWith(removed.id + '\t')));
});

test('updates a v1 Java ORC table through an ORC rewrite', async (t) => {
  const dir = await mkdtemp(join(tmpdir(), 'iceberg-java-orc-update-'));
  t.after(() => rm(dir, { force: true, recursive: true }));
  await java('write-orc', dir, 'zstd', '1');
  let table = await LocalTable.open(dir);
  table = await table.updateProperties({ 'write.format.default': 'orc' });
  const before = await Array.fromAsync(table.scan());
  const snapshotId = table.metadata['current-snapshot-id'];
  const target = before[0];
  table = await table.updateWhere(
    { op: 'eq', column: 'id', value: target.id },
    { message: 'updated' },
  );
  assert.deepEqual(
    (await table.planFiles()).map((task) => task.file.format),
    ['ORC'],
  );
  assert.deepEqual(await Array.fromAsync(table.scan()), [
    { ...target, message: 'updated' },
    ...before.slice(1),
  ]);
  assert.deepEqual(await Array.fromAsync(table.scan({ snapshotId })), before);
  const [, , ...javaVisible] = await java('inspect', dir);
  assert.equal(javaVisible.length, before.length);
  assert.ok(javaVisible.includes(target.id + '\tupdated'));
});
