import assert from 'node:assert/strict';
import { execFile } from 'node:child_process';
import { mkdtemp, readdir, readFile, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join, resolve } from 'node:path';
import { after, test } from 'node:test';
import { fileURLToPath } from 'node:url';
import { isDeepStrictEqual, promisify } from 'node:util';
import {
  IcebergTable,
  createMetadata,
  parseMetadata,
  stringifyIcebergJson,
} from '../dist/index.js';
import {
  applyTransform,
  transformType,
} from '../dist/entrypoints/expressions.js';
import { localFileIO } from '../dist/entrypoints/storage.js';
import { schemaFor, selectSnapshot } from '../dist/entrypoints/metadata.js';
import {
  decimalParts,
  fixedSize,
  MAX_USER_FIELD_ID,
} from '../dist/metadata/index.js';
import { geospatialType } from '../dist/geospatial/index.js';
import { wireSchema } from '../dist/metadata/schema/schema-json.js';

const upstream = 'https://github.com/apache/iceberg-verification.git';
const revision = '583c0c1cc29e2ef92f2fd5f8a02f16946bedb3e1';
const git = promisify(execFile);
const supplied = process.env.ICEBERG_VERIFICATION_DIR;
const checkout = supplied
  ? resolve(supplied)
  : await mkdtemp(join(tmpdir(), 'iceberg-verification-'));
if (!supplied) {
  after(() => rm(checkout, { recursive: true, force: true }));
}
if (!supplied) {
  try {
    await git('git', ['init', '--quiet'], { cwd: checkout });
    await git('git', ['fetch', '--quiet', '--depth=1', upstream, revision], {
      cwd: checkout,
    });
    await git('git', ['checkout', '--quiet', '--detach', 'FETCH_HEAD'], {
      cwd: checkout,
    });
  } catch (error) {
    await rm(checkout, { recursive: true, force: true });
    throw error;
  }
}
const head = await git('git', ['rev-parse', 'HEAD'], { cwd: checkout });
assert.equal(
  head.stdout.trim(),
  revision,
  'Iceberg Verification fixture commit',
);
const changes = await git(
  'git',
  [
    'status',
    '--porcelain',
    '--untracked-files=all',
    '--',
    'reference-tables',
    'table-spec',
  ],
  { cwd: checkout },
);
assert.equal(
  changes.stdout,
  '',
  'Iceberg Verification fixtures must match the pinned checkout',
);

async function fixture(...path) {
  return JSON.parse(await readFile(join(checkout, ...path), 'utf8'));
}

const referenceRoot = 'file:///tmp/iceberg-verification/reference-tables/';
const sentinel = fileURLToPath(referenceRoot);
function fixturePath(location) {
  const path = fileURLToPath(location);
  if (!path.startsWith(sentinel)) {
    throw new Error(`Unexpected fixture location ${location}`);
  }
  return join(checkout, 'reference-tables', path.slice(sentinel.length));
}
const io = {
  read: (location) => localFileIO.read(fixturePath(location)),
  readRange: (location, offset, length) =>
    localFileIO.readRange(fixturePath(location), offset, length),
  size: (location) => localFileIO.size(fixturePath(location)),
};

function fixtureValue(type, value) {
  if (value === null) {
    return null;
  }
  if (typeof type !== 'string') {
    if (type.type === 'struct') {
      return Object.fromEntries(
        type.fields.map((field) => {
          assert.ok(
            Object.hasOwn(value, field.id),
            `Missing expected fixture field ${field.id}`,
          );
          return [field.name, fixtureValue(field.type, value[field.id])];
        }),
      );
    }
    if (type.type === 'list') {
      return value.map((item) => fixtureValue(type.element, item));
    }
    assert.equal(
      value.keys.length,
      value.values.length,
      'Expected map keys and values',
    );
    return new Map(
      value.keys.map((key, index) => [
        fixtureValue(type.key, key),
        fixtureValue(type.value, value.values[index]),
      ]),
    );
  }
  if (type === 'long') {
    return BigInt(value);
  }
  if (type === 'binary' || fixedSize(type)) {
    return new Uint8Array(Buffer.from(value, 'hex'));
  }
  if (type === 'date') {
    return Date.parse(value + 'T00:00:00Z') / 86_400_000;
  }
  if (type === 'time') {
    const [hour, minute, second] = value.split(':');
    const [whole, fraction = ''] = (second ?? '0').split('.');
    return (
      BigInt(Number(hour) * 3600 + Number(minute) * 60 + Number(whole)) *
        1_000_000n +
      BigInt(fraction.padEnd(6, '0'))
    );
  }
  if (type.startsWith('timestamp')) {
    const [, seconds, fraction = '', zone = 'Z'] =
      new RegExp(
        '^([^Z+-]+-\\d{2}-\\d{2}T\\d{2}:\\d{2}:\\d{2})(?:\\.(\\d+))?(Z|[+' +
          '-]\\d{2}:\\d{2})?$',
      ).exec(value) ?? [];
    assert.ok(seconds, `Invalid fixture timestamp ${value}`);
    const digits = type.endsWith('_ns') ? 9 : 6;
    return (
      BigInt(Date.parse(seconds + zone) / 1000) * 10n ** BigInt(digits) +
      BigInt(fraction.padEnd(digits, '0'))
    );
  }
  if (type === 'float') {
    return Math.fround(value);
  }
  return value;
}

const { tables } = await fixture('reference-tables', 'index.json');
for (const table of tables.filter(
  (table) => table['data-file-format'] === 'parquet',
)) {
  const { snapshots } = await fixture(
    'reference-tables',
    table.name,
    'expected',
    'scan.json',
  );
  for (const snapshot of snapshots) {
    const snapshotId = BigInt(snapshot['snapshot-id']);
    test(`reference ${table.name} at ${snapshotId}`, async () => {
      const opened = await IcebergTable.fromMetadata(
        new URL(table.metadata, referenceRoot).href,
        io,
      );
      assert.equal(opened.metadata['format-version'], table['format-version']);
      const selected = selectSnapshot(opened.metadata, { snapshotId });
      const schema = schemaFor(opened.metadata, selected['schema-id']);
      assert.equal(
        await opened.countRows({ snapshotId }),
        BigInt(snapshot.rows.length),
      );
      const actual = await Array.fromAsync(opened.scan({ snapshotId }));
      const batches = await Array.fromAsync(
        opened.scanColumns({
          snapshotId,
          batchSize: 3,
          fileConcurrency: 3,
          rowGroupConcurrency: 3,
        }),
      );
      const columnRows = batches.flatMap(({ columns, rowCount }) => {
        assert.ok(rowCount > 0 && rowCount <= 3);
        for (const values of Object.values(columns)) {
          assert.equal(values.length, rowCount);
        }
        return Array.from({ length: rowCount }, (_, index) =>
          Object.fromEntries(
            Object.entries(columns).map(([name, values]) => [
              name,
              values[index],
            ]),
          ),
        );
      });
      assert.deepEqual(columnRows, actual);
      const missing = [];
      for (const expectedRow of snapshot.rows) {
        const expected = fixtureValue(schema, expectedRow);
        const index = actual.findIndex((row) =>
          isDeepStrictEqual(row, expected),
        );
        if (index < 0) {
          missing.push(expected);
        } else {
          actual.splice(index, 1);
        }
      }
      assert.deepEqual(
        { missing, unexpected: actual },
        { missing: [], unexpected: [] },
      );
    });
  }
}

async function runCases(surface, check) {
  const root = join(checkout, 'table-spec', surface);
  const dirs = await readdir(root, { withFileTypes: true });
  for (const { name } of dirs
    .filter((entry) => entry.isDirectory())
    .sort((a, b) => a.name.localeCompare(b.name))) {
    const { cases } = await fixture('table-spec', surface, name, 'cases.json');
    for (const item of cases) {
      test(`${surface}/${name}/${item.id}`, () => check(item));
    }
  }
}

const metadata = createMetadata(
  'file:///verification',
  { type: 'struct', 'schema-id': 0, fields: [] },
  { formatVersion: 3 },
);
function parseFixtureSchema(input) {
  return schemaFor(
    parseMetadata(
      stringifyIcebergJson({
        ...metadata,
        schemas: [input],
        'current-schema-id': input['schema-id'],
        'last-column-id': MAX_USER_FIELD_ID,
      }),
    ),
  );
}
function decodedType(type) {
  if (typeof type !== 'string') {
    if (type.type === 'struct') {
      return {
        type: 'struct',
        fields: type.fields.map((field) => ({
          ...field,
          type: decodedType(field.type),
        })),
      };
    }
    if (type.type === 'list') {
      return { ...type, element: decodedType(type.element) };
    }
    return {
      ...type,
      key: decodedType(type.key),
      value: decodedType(type.value),
    };
  }
  const shape = geospatialType(type);
  if (shape) {
    return {
      type: shape.type.toLowerCase(),
      crs: shape.crs,
      ...(shape.algorithm && { algorithm: shape.algorithm.toLowerCase() }),
    };
  }
  const decimal = decimalParts(type);
  if (decimal) {
    return { type: 'decimal', precision: decimal[0], scale: decimal[1] };
  }
  const length = fixedSize(type);
  return length ? { type: 'fixed', length } : { type };
}

await runCases('types', ({ input, valid, decoded, canonical }) => {
  const parse = () =>
    parseFixtureSchema({
      type: 'struct',
      'schema-id': 0,
      fields: [{ id: 1000, name: 'value', required: false, type: input }],
    });
  if (!valid) {
    return assert.throws(parse);
  }
  const schema = parse();
  assert.deepEqual(decodedType(schema.fields[0].type), decoded);
  if (canonical !== undefined) {
    assert.equal(wireSchema(schema).fields[0].type, canonical);
  }
});

function schemaFields(type, parent = null) {
  if (typeof type === 'string') {
    return [];
  }
  let fields;
  if (type.type === 'struct') {
    fields = type.fields;
  } else if (type.type === 'list') {
    fields = [
      {
        id: type['element-id'],
        name: 'element',
        required: type['element-required'],
        type: type.element,
      },
    ];
  } else {
    fields = [
      { id: type['key-id'], name: 'key', required: true, type: type.key },
      {
        id: type['value-id'],
        name: 'value',
        required: type['value-required'],
        type: type.value,
      },
    ];
  }
  return fields.flatMap((field) => {
    const kind = decodedType(field.type);
    return [
      {
        id: field.id,
        name: field.name,
        parent,
        required: field.required,
        doc: field.doc ?? null,
        type: ['decimal', 'fixed'].includes(kind.type) ? kind : kind.type,
      },
      ...schemaFields(field.type, field.id),
    ];
  });
}
await runCases('schema', ({ input, valid, decoded }) => {
  if (!valid) {
    return assert.throws(() => parseFixtureSchema(input));
  }
  const schema = parseFixtureSchema(input);
  const sortedIds = (ids) => (ids ?? []).toSorted((a, b) => a - b);
  assert.deepEqual(
    {
      'schema-id': schema['schema-id'],
      'identifier-field-ids': sortedIds(schema['identifier-field-ids']),
      fields: schemaFields(schema),
    },
    {
      ...decoded,
      'identifier-field-ids': sortedIds(decoded['identifier-field-ids']),
    },
  );
});

await runCases('partition-transforms', ({ input, decoded }) => {
  const { transform, source_type: source, values } = input;
  const result = transformType(transform, source);
  assert.ok(
    decoded.result_types.includes(result),
    `Unexpected result type ${result}`,
  );
  const asSource = (value) => {
    if (value === null) {
      return null;
    }
    if (source === 'long' || source === 'binary' || fixedSize(source)) {
      return fixtureValue(source, value);
    }
    return value;
  };
  assert.deepEqual(
    values.map((value) => applyTransform(transform, source, asSource(value))),
    decoded.values.map((value) => fixtureValue(result, value)),
  );
});
