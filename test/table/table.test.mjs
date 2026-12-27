import assert from 'node:assert/strict';
import { randomBytes } from 'node:crypto';
import { mkdtemp, readdir, rm, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { test } from 'node:test';
import { fileURLToPath, pathToFileURL } from 'node:url';
import { crc32, gzipSync } from 'node:zlib';
import {
  CommitConflictError,
  LocalTable,
  parseNameMapping,
} from '../../dist/entrypoints/table.js';
import {
  EntryStatus,
  FileContent,
  encodeManifest,
  encodeManifestList,
  readManifest,
  readManifestList,
} from '../../dist/entrypoints/manifests.js';
import {
  IcebergTable,
  createMetadata,
  parseIcebergJson,
  parseMetadata,
  stringifyIcebergJson,
} from '../../dist/index.js';
import {
  applyTransform,
  bucketHash,
} from '../../dist/entrypoints/expressions.js';
import {
  decodeAvro,
  decodeRows,
  encodeRows,
} from '../../dist/entrypoints/avro.js';
import {
  decodeDeletionVector,
  encodeDeletionVector,
} from '../../dist/entrypoints/puffin.js';
import {
  decodeParquet,
  encodeParquet,
} from '../../dist/entrypoints/parquet.js';
import { localFileIO } from '../../dist/entrypoints/storage.js';
import { planSnapshotExpiration } from '../../dist/entrypoints/maintenance.js';
import { selectSnapshot } from '../../dist/entrypoints/metadata.js';
import { encodeAvro } from '../../dist/avro/index.js';
import { GeospatialMetrics } from '../../dist/geospatial/metrics.js';
import { bindPredicate } from '../../dist/predicate/index.js';
import { compareValues, encodeSingleValue } from '../../dist/metrics/index.js';
import { decodeHadoopLz4, encodeHadoopLz4, lz4Block }
  from '../../dist/compression/lz4.js';
import {
  decodeParquetDictionary,
  readParquetDictionaryPage,
} from '../../dist/parquet/dictionary.js';
import { openModularParquet } from '../../dist/parquet/encryption.js';
import { FlatParquetRows } from '../../dist/parquet/write/column/flat-rows.js';
import {
  countRowsByFile,
  positionSchema,
} from '../../dist/scan/index.js';
import { loadSnapshotManifests } from
  '../../dist/manifests/snapshot-manifests.js';
import { positionDeleteMask } from '../../dist/scan/deletes.js';
import {
  canonicalTemporalLiteral,
  parseDate,
  parseTime,
  parseTimestamp,
  partitionValueString,
} from '../../dist/values/index.js';
import {
  fixtureEncryption,
  fixtureMasterKeyId,
} from '../encryption/encryption-fixture.mjs';
import {
  parquetMetadata,
  parquetWithoutFieldIds,
} from '../parquet/parquet-fixtures.mjs';
import { parquetSchema } from '../../dist/parquet/schema.js';
import { localFileLocation } from '../../dist/metadata/location.js';

const schema = {
  type: 'struct',
  'schema-id': 0,
  'identifier-field-ids': [1],
  fields: [
    { id: 1, name: 'id', type: 'long', required: true },
    { id: 2, name: 'message', type: 'string', required: false },
  ],
};
const row = (id, message = 'value') => ({ id: BigInt(id), message });
const sorted = (rows) =>
  rows.sort((a, b) => {
    if (a.id === b.id) {
      return 0;
    }
    if (a.id < b.id) {
      return -1;
    }
    return 1;
  });

async function storedDataFiles(table) {
  const entries = await readdir(join(table.directory, 'data'), {
    withFileTypes: true,
    recursive: true,
  });
  return entries
    .filter((entry) => entry.isFile())
    .map((entry) => join(entry.parentPath, entry.name))
    .sort();
}

async function local(t, options) {
  const path = await mkdtemp(join(tmpdir(), 'iceberg-typescript-'));
  t.after(() => rm(path, { recursive: true, force: true }));
  return LocalTable.create(path, schema, options);
}

test('parses exact signed 64-bit Iceberg JSON and gzipped metadata', () => {
  const initial = createMetadata('file:///example/table', schema);
  const id = 9223372036854775807n;
  const doc = {
    ...initial,
    'current-snapshot-id': id,
    'last-sequence-number': 1n,
    snapshots: [
      {
        'snapshot-id': id,
        'timestamp-ms': 10,
        'sequence-number': 1n,
        'manifest-list': 'file:///list.avro',
      },
    ],
  };
  const json = stringifyIcebergJson(doc);
  assert.equal(parseMetadata(gzipSync(json))['current-snapshot-id'], id);
  const bytes = Buffer.from(`prefix${json}suffix`).subarray(6, -6);
  bytes.toString = () => {
    throw new Error('Unexpected Buffer override');
  };
  assert.equal(parseMetadata(bytes)['current-snapshot-id'], id);
  assert.equal(
    parseMetadata(
      new Uint8Array(bytes.buffer, bytes.byteOffset, bytes.byteLength),
    )['current-snapshot-id'],
    id,
  );
  assert.equal(parseIcebergJson('-9223372036854775808'), -9223372036854775808n);
  assert.deepEqual(
    parseIcebergJson(
      '{"text":"quoted ' +
        '\\"9223372036854775807","values":[9007199254740991,900719925' +
        '4740992,9007199254740992.0,-0],"__proto__":9223372036854775807' +
        ',"duplicate":9223372036854775807,"duplicate":null}',
    ),
    {
      text: 'quoted "9223372036854775807',
      values: [9007199254740991, 9007199254740992n, 9007199254740992, -0],
      ['__proto__']: id,
      duplicate: null,
    },
  );
  assert.deepEqual(
    parseIcebergJson('["\\u00009223372036854775807",9223372036854775807]'),
    ['\u00009223372036854775807', id],
  );
  assert.throws(() => parseIcebergJson('{9223372036854775807:1}'), SyntaxError);
  assert.throws(
    () =>
      parseIcebergJson(
        '{"valid": 9223372036854775807, 9223372036854775807 \n : 1}',
      ),
    SyntaxError,
  );
  assert.throws(
    () => parseIcebergJson('["unterminated 9223372036854775807 ]'),
    SyntaxError,
  );
  assert.deepEqual(
    parseIcebergJson(
      '[9223372036854775807 \n' +
        ',9223372036854775807e0,1.9223372036854775807,-0.0]',
    ),
    [id, Number(id), Number('1.9223372036854775807'), -0],
  );
  assert.match(
    stringifyIcebergJson(doc),
    /"current-snapshot-id":9223372036854775807/,
  );
  assert.throws(
    () =>
      parseMetadata(
        stringifyIcebergJson({
          ...doc,
          'current-snapshot-id': 9223372036854775808n,
        }),
      ),
    /64-bit/,
  );
});

test('reports an incomplete string against the original JSON', () => {
  const source = '{"snapshot-id":9223372036854775807,"note":"unfinished';
  let message;
  assert.throws(() => JSON.parse(source), (error) => {
    message = error.message;
    return error instanceof SyntaxError;
  });
  assert.throws(() => parseIcebergJson(source), {
    name: 'SyntaxError',
    message,
  });
});

test(
  'validates typed metadata fields and keeps reading legacy v1 definitions',
  () => {
    const legacy = {
      'format-version': 1,
      location: 'file:///legacy/table',
      'last-updated-ms': 1,
      'last-column-id': 2,
      schema: { type: 'struct', fields: schema.fields },
      'partition-spec': [{ 'source-id': 1, name: 'id', transform: 'identity' }],
      'current-snapshot-id': null,
      'vendor-extension': { version: 1 },
    };
    const restored = parseMetadata(stringifyIcebergJson(legacy));
    assert.equal(restored.schema['schema-id'], 0);
    assert.equal(restored['current-snapshot-id'], null);
    assert.deepEqual(restored['partition-spec'], legacy['partition-spec']);
    assert.deepEqual(restored['vendor-extension'], { version: 1 });
    const withNullPartitionId = {
      ...legacy,
      'partition-spec': [{ ...legacy['partition-spec'][0], 'field-id': null }],
    };
    assert.deepEqual(
      parseMetadata(stringifyIcebergJson(withNullPartitionId))[
        'partition-spec'
      ],
      legacy['partition-spec'],
    );

    const initial = createMetadata('file:///example/table', schema);
    for (const [invalid, message] of [
      [{ properties: { 'write.format.default': 1 } }, /write.format.default/],
      [
        {
          snapshots: [
            {
              'snapshot-id': 1,
              'timestamp-ms': 10,
              'manifest-list': 'list.avro',
              'schema-id': '0',
            },
          ],
        },
        /schema-id/,
      ],
      [
        {
          'partition-specs': [
            {
              'spec-id': 0,
              fields: [{ ...legacy['partition-spec'][0], 'field-id': '1000' }],
            },
          ],
        },
        /partition field ID/,
      ],
      [
        {
          'sort-orders': [
            {
              'order-id': 1,
              fields: [
                { 'source-id': 1, transform: 'identity', direction: 'up' },
              ],
            },
          ],
        },
        /sort direction/,
      ],
      [
        { 'metadata-log': [{ 'timestamp-ms': 1, 'metadata-file': false }] },
        /metadata log file/,
      ],
    ]) {
      assert.throws(
        () => parseMetadata(stringifyIcebergJson({ ...initial, ...invalid })),
        message,
      );
    }
  },
);

test(
  'reconstructs omitted partition field IDs for each historical v1 spec',
  () => {
    const first = {
      'source-id': 1,
      name: 'partition_id',
      transform: 'identity',
    };
    const second = {
      'source-id': 2,
      name: 'partition_message',
      transform: 'identity',
    };
    const specs = [
      { 'spec-id': 0, fields: [first, second] },
      { 'spec-id': 1, fields: [second] },
    ];
    const v1 = {
      ...createMetadata('file:///legacy/table', schema, { formatVersion: 1 }),
      'last-partition-id': 1001,
      'partition-spec': [second],
      'partition-specs': specs,
      'default-spec-id': 1,
    };
    const parse = (data) => parseMetadata(stringifyIcebergJson(data));
    assert.deepEqual(
      parse(v1)['partition-specs'].map((spec) =>
        spec.fields.map((field) => field['field-id']),
      ),
      [[1000, 1001], [1000]],
    );
    const mixed = [
      { 'spec-id': 0, fields: [{ ...first, 'field-id': 1000 }, second] },
      specs[1],
    ];
    assert.throws(
      () => parse({ ...v1, 'partition-specs': mixed }),
      /Partition spec 0 has only some field IDs/,
    );
    const v2 = createMetadata('file:///legacy/table', schema, {
      formatVersion: 2,
    });
    assert.throws(
      () => parse({ ...v2, 'partition-specs': specs }),
      /partition field ID/,
    );
  },
);

test(
  'rejects metadata counters below recorded sequence, partition, and row IDs',
  () => {
    const metadata = createMetadata('file:///example/table', schema, {
      formatVersion: 3,
      partitionSpec: {
        'spec-id': 0,
        fields: [
          {
            'source-id': 1,
            'field-id': 1005,
            name: 'id',
            transform: 'identity',
          },
        ],
      },
    });
    const snapshot = {
      'snapshot-id': 5n,
      'timestamp-ms': 1,
      'sequence-number': 7n,
      'first-row-id': 10n,
      'added-rows': 10n,
      'manifest-list': 'file:///example/table/list.avro',
    };
    const valid = {
      ...metadata,
      snapshots: [snapshot],
      'last-sequence-number': 8n,
      'next-row-id': 12n,
    };
    const parse = (state) => parseMetadata(stringifyIcebergJson(state));
    assert.equal(parse(valid)['next-row-id'], 12n);
    assert.throws(
      () => parse({ ...valid, 'last-sequence-number': 6n }),
      /last-sequence-number 6/,
    );
    assert.throws(
      () => parse({ ...valid, 'last-partition-id': 1004 }),
      /exceeds last-partition-id 1004/,
    );
    assert.throws(
      () => parse({ ...valid, 'next-row-id': 9n }),
      /next-row-id 9/,
    );
    assert.throws(
      () => parse({ ...valid, 'last-sequence-number': -1n }),
      /negative last-sequence-number/,
    );
    assert.throws(
      () => parse({ ...valid, 'next-row-id': -1n }),
      /negative next-row-id/,
    );
    assert.throws(
      () =>
        parse({ ...valid, snapshots: [{ ...snapshot, 'added-rows': -1n }] }),
      /negative added-rows/,
    );
  },
);

test(
  'rejects a last-column-id that could reuse a deleted historical field',
  () => {
    const active = { ...schema, 'schema-id': 1 };
    const historic = {
      ...schema,
      fields: [
        ...schema.fields,
        {
          id: 3,
          name: 'old',
          required: false,
          type: {
            type: 'list',
            'element-id': 4,
            element: 'int',
            'element-required': true,
          },
        },
      ],
    };
    for (const formatVersion of [1, 2, 3]) {
      const metadata = createMetadata('file:///example/table', active, {
        formatVersion,
      });
      const state = {
        ...metadata,
        schemas: [historic, active],
        'last-column-id': 3,
      };
      const parse = (value) => parseMetadata(stringifyIcebergJson(value));
      assert.throws(() => parse(state), /Field ID 4 exceeds last-column-id 3/);
      assert.equal(
        parse({ ...state, 'last-column-id': 4 })['last-column-id'],
        4,
      );
      assert.throws(
        () => parse({ ...state, 'last-column-id': -1 }),
        /negative last-column-id/,
      );
    }
  },
);

test(
  'validates default sort orders and accepts the implicit unsorted order',
  () => {
    const fields = [
      {
        'source-id': 1,
        transform: 'identity',
        direction: 'asc',
        'null-order': 'nulls-first',
      },
    ];
    const initial = createMetadata('file:///example/table', schema);
    const parse = (value) => parseMetadata(stringifyIcebergJson(value));
    assert.throws(
      () => parse({ ...initial, 'default-sort-order-id': 7 }),
      /Missing default sort order 7/,
    );
    assert.throws(
      () => parse({ ...initial, 'sort-orders': [{ 'order-id': 0, fields }] }),
      /reserved for the unsorted order/,
    );
    const sorted = { 'order-id': 1, fields };
    assert.throws(
      () => parse({ ...initial, 'sort-orders': [sorted, sorted] }),
      /Duplicate sort order ID 1/,
    );
    assert.equal(
      parse({ ...initial, 'sort-orders': [sorted] })['default-sort-order-id'],
      0,
    );
    assert.equal(
      parse({
        ...initial,
        'sort-orders': [sorted],
        'default-sort-order-id': 1,
      })['default-sort-order-id'],
      1,
    );
    const legacy = createMetadata('file:///example/table', schema, {
      formatVersion: 1,
    });
    delete legacy['default-sort-order-id'];
    const orders = [legacy['sort-orders'][0], sorted];
    const withoutDefault = parse({ ...legacy, 'sort-orders': orders });
    assert.equal(withoutDefault['default-sort-order-id'], undefined);
    assert.deepEqual(withoutDefault['sort-orders'], orders);
    assert.equal(
      parse({ ...legacy, 'sort-orders': [sorted] })['default-sort-order-id'],
      1,
    );
    delete legacy['sort-orders'];
    assert.equal(parse(legacy)['format-version'], 1);
  },
);

test(
  'rejects ambiguous partition field IDs and names within a single spec',
  () => {
    const first = {
      'source-id': 1,
      'field-id': 1000,
      name: 'a',
      transform: 'identity',
    };
    const second = {
      'source-id': 2,
      'field-id': 1001,
      name: 'b',
      transform: 'identity',
    };
    const metadata = createMetadata('file:///example/table', schema, {
      partitionSpec: { 'spec-id': 0, fields: [first, second] },
    });
    const historical = { 'spec-id': 1, fields: [first] };
    const parse = (value) => parseMetadata(stringifyIcebergJson(value));
    assert.equal(
      parse({
        ...metadata,
        'partition-specs': [...metadata['partition-specs'], historical],
      })['partition-specs'].length,
      2,
    );
    const duplicateId = {
      'spec-id': 1,
      fields: [first, { ...second, 'field-id': 1000 }],
    };
    assert.throws(
      () =>
        parse({
          ...metadata,
          'partition-specs': [...metadata['partition-specs'], duplicateId],
        }),
      /Duplicate partition field ID 1000/,
    );
    const duplicateName = {
      'spec-id': 1,
      fields: [first, { ...second, name: first.name }],
    };
    assert.throws(
      () =>
        parse({
          ...metadata,
          'partition-specs': [...metadata['partition-specs'], duplicateName],
        }),
      /duplicate partition field name a/,
    );
    const legacy = createMetadata('file:///example/table', schema, {
      formatVersion: 1,
    });
    delete legacy['partition-specs'];
    delete legacy['last-partition-id'];
    legacy['partition-spec'] = [
      { ...first, 'field-id': 1001 },
      { ...second, 'field-id': undefined },
    ];
    assert.throws(() => parse(legacy), /Duplicate partition field ID 1001/);
  },
);

test(
  'preserves nested v3 geospatial bytes and writes Parquet CRS metadata',
  async (t) => {
    const shape = Buffer.from(
      '0101000000000000000000f03f0000000000000040',
      'hex',
    );
    const geoSchema = {
      type: 'struct',
      'schema-id': 0,
      fields: [
        {
          id: 1,
          name: 'projected',
          type: 'geometry(projjson:custom-crs)',
          required: false,
        },
        {
          id: 2,
          name: 'places',
          required: false,
          type: {
            type: 'list',
            'element-id': 3,
            'element-required': false,
            element: 'geography',
          },
        },
      ],
    };
    const rows = [
      { projected: shape, places: [shape, null] },
      { projected: null, places: [] },
    ];
    const definition = '{"type":"GeographicCRS","name":"WGS 84"}';
    assert.throws(
      () => encodeParquet(geoSchema, rows),
      /Missing PROJJSON table property custom-crs/,
    );
    const file = encodeParquet(geoSchema, rows, {
      'custom-crs': definition,
      unrelated: 'value',
    });
    const footer = parquetMetadata(file);
    assert.deepEqual(footer.key_value_metadata, [
      { key: 'custom-crs', value: definition },
    ]);
    assert.deepEqual(
      footer.schema
        .filter((field) => field.type === 'BYTE_ARRAY')
        .map((field) => field.logical_type),
      [
        { type: 'GEOMETRY', crs: 'projjson:custom-crs' },
        { type: 'GEOGRAPHY', crs: 'OGC:CRS84', algorithm: 'SPHERICAL' },
      ],
    );
    const pointStats = {
      bbox: {
        xmin: 1,
        xmax: 1,
        ymin: 2,
        ymax: 2,
        zmin: undefined,
        zmax: undefined,
        mmin: undefined,
        mmax: undefined,
      },
      geospatial_types: [1],
    };
    assert.deepEqual(
      footer.row_groups[0].columns.map(
        (column) => column.meta_data.geospatial_statistics,
      ),
      [pointStats, pointStats],
    );
    const filtered = parquetMetadata(
      encodeParquet(geoSchema, rows, {
        'custom-crs': definition,
        'write.parquet.stats-enabled.column.places.element': 'false',
      }),
    );
    assert.deepEqual(
      filtered.row_groups[0].columns.map(
        (column) => column.meta_data.geospatial_statistics,
      ),
      [pointStats, undefined],
    );
    const actual = await decodeParquet(file, geoSchema);
    assert.deepEqual(Buffer.from(actual[0].projected), shape);
    assert.deepEqual(
      actual[0].places.map((place) => place && Buffer.from(place)),
      [shape, null],
    );
    assert.deepEqual(actual[1], rows[1]);

    const folder = await mkdtemp(join(tmpdir(), 'iceberg-geospatial-'));
    t.after(() => rm(folder, { recursive: true, force: true }));
    await assert.rejects(
      LocalTable.create(folder, geoSchema, { formatVersion: 2 }),
      /requires format version 3/,
    );
    const makeSchema = (type, defaults) => ({
      type: 'struct',
      'schema-id': 0,
      fields: [{ id: 1, name: 'place', type, required: false, ...defaults }],
    });
    const options = { formatVersion: 3 };
    await assert.rejects(
      LocalTable.create(
        folder,
        makeSchema('geometry', { 'write-default': shape }),
        options,
      ),
      /only supports a null write-default/,
    );
    await assert.rejects(
      LocalTable.create(
        folder,
        makeSchema('geography(EPSG:4326, invalid)'),
        options,
      ),
      /Invalid geography edge interpolation/,
    );
    let table = await LocalTable.create(
      folder,
      makeSchema('geography'),
      options,
    );
    table = await table.append([{ place: shape }]);
    table = await table.updateSchema(
      makeSchema('geography(ogc:crs84, spherical)'),
    );
    const [row] = await Array.fromAsync(table.scan());
    assert.deepEqual(Buffer.from(row.place), shape);
    await assert.rejects(
      table.updateSchema(makeSchema('geography(OGC:CRS84, karney)')),
      /Incompatible change/,
    );
  },
);

test(
  'uses the exact PROJJSON table property name during schema evolution',
  async (t) => {
    const folder = await mkdtemp(
      join(tmpdir(), 'iceberg-geospatial-property-'),
    );
    t.after(() => rm(folder, { recursive: true, force: true }));
    const schema = (crs) => ({
      type: 'struct',
      'schema-id': 0,
      fields: [
        { id: 1, name: 'place', type: `geometry(${crs})`, required: false },
      ],
    });
    const properties = {
      Projection: '{"type":"GeographicCRS","name":"WGS 84"}',
      projection: '{"type":"ProjectedCRS","name":"Web Mercator"}',
    };
    const shape = Buffer.from(
      '0101000000000000000000f03f0000000000000040',
      'hex',
    );
    let table = await LocalTable.create(folder, schema('projjson:Projection'), {
      formatVersion: 3,
      properties,
    });
    table = await table.append([{ place: shape }]);
    await assert.rejects(
      table.updateSchema(schema('projjson:projection')),
      /Incompatible change/,
    );
    table = await table.updateSchema(schema('PROJJSON:Projection'));
    table = await table.append([{ place: shape }]);
    const rows = await Array.fromAsync(table.scan());
    assert.deepEqual(
      rows.map((row) => Buffer.from(row.place)),
      [shape, shape],
    );
    for (const { file } of await table.planFiles()) {
      const { key_value_metadata: keyValues } = parquetMetadata(
        await localFileIO.read(file.path),
      );
      assert.deepEqual(keyValues, [
        { key: 'Projection', value: properties.Projection },
      ]);
    }
  },
);

test(
  'writes dimensional spatial bounds and omits boxes with a missing axis',
  async (t) => {
    const wkb = (type, header, coordinates, littleEndian = true) => {
      const bytes = Buffer.alloc(
        5 + header.length * 4 + coordinates.length * 8,
      );
      bytes[0] = littleEndian ? 1 : 0;
      const view = new DataView(
        bytes.buffer,
        bytes.byteOffset,
        bytes.byteLength,
      );
      view.setUint32(1, type, littleEndian);
      header.forEach((value, index) =>
        view.setUint32(5 + index * 4, value, littleEndian),
      );
      coordinates.forEach((value, index) =>
        view.setFloat64(5 + header.length * 4 + index * 8, value, littleEndian),
      );
      return bytes;
    };
    const collection = Buffer.concat([
      wkb(2007, [2], [], false),
      wkb(2001, [], [1, 2, 5]),
      wkb(2001, [], [-3, 4, 9], false),
    ]);
    const edge = wkb(2, [2], [170, 60, -170, 60]);
    const spatial = {
      type: 'struct',
      'schema-id': 0,
      fields: [
        { id: 1, name: 'cartesian', type: 'geometry', required: false },
        { id: 2, name: 'geodesic', type: 'geography', required: false },
      ],
    };
    const valid = [
      { cartesian: collection, geodesic: edge },
      { cartesian: wkb(2001, [], [NaN, 8, 1]), geodesic: null },
      { cartesian: wkb(2001, [], [NaN, NaN, NaN]) },
      {},
    ];
    const dir = await mkdtemp(join(tmpdir(), 'iceberg-geo-bounds-'));
    t.after(() => rm(dir, { recursive: true, force: true }));
    let table = await LocalTable.create(dir, spatial, { formatVersion: 3 });
    table = await table.append(valid, { format: 'avro' });
    table = await table.append(valid);
    table = await table.append([
      { cartesian: wkb(2001, [], [NaN, 2, 5]) },
      { cartesian: wkb(2001, [], [NaN, 4, 9], false) },
    ]);
    const tasks = await table.planFiles();
    const bound = (values, id) => {
      const bytes = Buffer.from(values.get(id));
      return Array.from({ length: bytes.length / 8 }, (_, index) =>
        bytes.readDoubleLE(index * 8),
      );
    };
    for (const task of tasks.filter((item) => item.dataSequenceNumber <= 2n)) {
      assert.deepEqual(bound(task.file.lowerBounds, 1), [-3, 2, NaN, 1]);
      assert.deepEqual(bound(task.file.upperBounds, 1), [1, 8, NaN, 9]);
      const [west, south] = bound(task.file.lowerBounds, 2);
      const [east, north] = bound(task.file.upperBounds, 2);
      assert.equal(west, 170);
      assert.equal(east, -170);
      assert.ok(south <= 60 && south > 59.999);
      assert.ok(north > 60.37 && north < 60.39);
      assert.equal(task.file.valueCounts.get(1), 4n);
      assert.equal(task.file.nullCounts.get(1), 1n);
      assert.equal(task.file.nullCounts.get(2), 3n);
    }
    const eligible = await table.planFiles({
      where: { op: 'is-null', column: 'cartesian' },
    });
    assert.deepEqual(eligible.map((task) => task.dataSequenceNumber).sort(), [
      1n,
      2n,
    ]);
    const good = tasks.find((item) => item.dataSequenceNumber === 2n);
    const [group] = parquetMetadata(
      await localFileIO.read(good.file.path),
    ).row_groups;
    assert.deepEqual(group.columns[0].meta_data.geospatial_statistics, {
      bbox: {
        xmin: -3,
        xmax: 1,
        ymin: 2,
        ymax: 8,
        zmin: undefined,
        zmax: undefined,
        mmin: 1,
        mmax: 9,
      },
      geospatial_types: [2001, 2007],
    });
    assert.deepEqual(group.columns[1].meta_data.geospatial_statistics, {
      bbox: {
        xmin: 170,
        xmax: -170,
        ymin: bound(good.file.lowerBounds, 2)[1],
        ymax: bound(good.file.upperBounds, 2)[1],
        zmin: undefined,
        zmax: undefined,
        mmin: undefined,
        mmax: undefined,
      },
      geospatial_types: [2],
    });
    const dateline = {
      op: 'bbox-intersects',
      column: 'geodesic',
      bounds: { xmin: 175, xmax: -175, ymin: 60.25, ymax: 61 },
    };
    assert.deepEqual((await table.planFiles({ where: dateline }))
      .map((task) => task.dataSequenceNumber).sort(), [1n, 2n, 3n]);
    const intersecting = await Array.fromAsync(
      table.scan({ where: dateline, columns: ['geodesic'] }),
      ({ geodesic }) => Buffer.from(geodesic),
    );
    assert.deepEqual(intersecting, [edge, edge]);
    const greenwich = {
      ...dateline,
      bounds: { xmin: -5, xmax: 5, ymin: 55, ymax: 65 },
    };
    assert.deepEqual(await Array.fromAsync(
      table.scanColumns({ where: greenwich, columns: ['geodesic'] }),
    ), []);
    const partial = tasks.find((item) => item.dataSequenceNumber === 3n);
    assert.equal(partial.file.lowerBounds?.has(1) ?? false, false);
    assert.equal(partial.file.upperBounds?.has(1) ?? false, false);
    const footer = parquetMetadata(await localFileIO.read(partial.file.path));
    assert.deepEqual(
      footer.row_groups[0].columns[0].meta_data.geospatial_statistics,
      { geospatial_types: [2001] },
    );

    const metrics = new GeospatialMetrics(false);
    metrics.add(collection);
    metrics.add(collection.subarray(0, -1));
    assert.equal(metrics.box(), undefined);
    assert.equal(metrics.parquetStatistics(), undefined);
  },
);

test(
  'compares strings in UTF-8 byte order across the surrogate boundary',
  () => {
    const strings = [
      '',
      'a',
      'a雪',
      'a雪b',
      'z',
      '\u0000',
      '\uD7FF',
      '\uE000',
      '\uFFFF',
      '😀',
      '😀a',
      '\uD800',
      '\uDC00',
      '\uFFFD',
    ];
    for (const left of strings) {
      for (const right of strings) {
        assert.equal(
          compareValues('string', left, right),
          Buffer.compare(Buffer.from(left), Buffer.from(right)),
        );
      }
    }
  },
);

test(
  'uses Java-compatible partition transforms at numeric and Unicode boundaries',
  () => {
    assert.equal(bucketHash('int', 34), 2017239379);
    assert.equal(bucketHash('long', 34n), 2017239379);
    assert.equal(bucketHash('decimal(9,2)', '14.20'), -500754589);
    assert.equal(
      bucketHash('uuid', 'f79c3e09-677c-4bbd-a479-3f349cb785e7'),
      1488055340,
    );
    assert.equal(
      applyTransform('truncate[50]', 'decimal(5,2)', '-10.65'),
      '-11.00',
    );
    assert.equal(applyTransform('truncate[2]', 'string', '🍵雪三'), '🍵雪');
    assert.equal(applyTransform('hour', 'timestamp', -1n), -1);
    assert.equal(applyTransform('day', 'timestamptz_ns', -1n), -1);
    assert.equal(applyTransform('month', 'date', '1968-02-29'), -23);
    assert.equal(applyTransform('year', 'date', '2000-02-29'), 30);
    assert.throws(
      () => applyTransform('bucket[0]', 'int', 1),
      /Invalid transform/,
    );
  },
);

test(
  'parses and formats temporal literals across the Iceberg integer ranges',
  () => {
    for (const [value, days] of [
      ['-5877641-06-23', -2_147_483_648],
      ['+5881580-07-11', 2_147_483_647],
      ['+10000-01-01', 2_932_897],
    ]) {
      assert.equal(parseDate(value), days);
      assert.equal(canonicalTemporalLiteral('date', value), value);
    }
    assert.equal(
      canonicalTemporalLiteral('date', '+010000-01-01'),
      '+10000-01-01',
    );
    assert.equal(
      canonicalTemporalLiteral('date', '-000001-03-01'),
      '-0001-03-01',
    );
    assert.equal(canonicalTemporalLiteral('date', '0000-02-29'), '0000-02-29');
    assert.throws(() => parseDate('1900-02-29'), /Invalid date/);
    assert.throws(() => parseDate('+5881580-07-12'), /signed 32-bit integer/);
    assert.throws(() => parseDate('-5877641-06-22'), /signed 32-bit integer/);
    assert.equal(parseTime('23:59:59.999999'), 86_399_999_999n);
    assert.equal(canonicalTemporalLiteral('time', '12:03'), '12:03:00');
    assert.throws(() => parseTime('12:03:00.000000001'), /precision/);
    for (const [type, value, expected] of [
      [
        'timestamp',
        '-290308-12-21T19:59:05.224192',
        -9_223_372_036_854_775_808n,
      ],
      [
        'timestamp',
        '+294247-01-10T04:00:54.775807',
        9_223_372_036_854_775_807n,
      ],
      [
        'timestamp_ns',
        '1677-09-21T00:12:43.145224192',
        -9_223_372_036_854_775_808n,
      ],
      [
        'timestamp_ns',
        '2262-04-11T23:47:16.854775807',
        9_223_372_036_854_775_807n,
      ],
    ]) {
      assert.equal(parseTimestamp(type, value), expected);
      assert.equal(canonicalTemporalLiteral(type, value), value);
    }
    assert.equal(parseTimestamp('timestamptz', new Date(-1)), -1_000n);
    assert.equal(parseTimestamp('timestamptz', -1), -1_000n);
    assert.equal(parseTimestamp('timestamptz', 1n), 1n);
    assert.equal(parseTimestamp('timestamp', -1), -1n);
    assert.equal(
      parseTimestamp('timestamptz_ns', '1969-12-31T23:30:00.000000001-00:30'),
      1n,
    );
    assert.equal(
      canonicalTemporalLiteral(
        'timestamptz_ns',
        '1970-01-01T05:29:59.999999999+05:30',
      ),
      '1969-12-31T23:59:59.999999999+00:00',
    );
    assert.throws(
      () => parseTimestamp('timestamp_ns', '2262-04-11T23:47:16.854775808'),
      /signed 64-bit integer/,
    );
    assert.throws(
      () => parseTimestamp('timestamptz', '1970-01-01T00:00:00+24:00'),
      /Invalid offset/,
    );
    for (const offset of ['+18:00', '-18:00']) {
      assert.doesNotThrow(() =>
        parseTimestamp('timestamptz', `1970-01-01T00:00:00${offset}`)
      );
    }
    for (const offset of [
      '+18:01', '-18:01', '+18:00:01', '-18:00:01', '+23:59', '-23:59',
    ]) {
      assert.throws(
        () => parseTimestamp('timestamptz', `1970-01-01T00:00:00${offset}`),
        /Invalid offset/,
      );
    }
  },
);

test(
  'writes canonical temporal defaults in local metadata and manifests and preserves their values during evolution',
  async (t) => {
    let table = await local(t, { formatVersion: 3 });
    table = await table.append([row(1)], { format: 'avro' });
    const defaults = (value) => ({
      'initial-default': value,
      'write-default': value,
    });
    const offset = '1970-01-01T05:29:59.999999+05:30';
    const nano = '1969-12-31T23:30:00.000000001-00:30';
    const fields = [
      {
        id: 3,
        name: 'instant',
        required: true,
        type: 'timestamptz',
        ...defaults(offset),
      },
      {
        id: 4,
        name: 'history',
        required: true,
        type: {
          type: 'list',
          'element-id': 5,
          element: 'timestamptz_ns',
          'element-required': false,
        },
        ...defaults([nano, null]),
      },
      {
        id: 6,
        name: 'calendar',
        required: true,
        type: {
          type: 'map',
          'key-id': 7,
          key: 'timestamptz',
          'value-id': 8,
          value: 'date',
          'value-required': true,
        },
        ...defaults({ keys: [offset], values: ['+010000-01-01'] }),
      },
    ];
    const evolved = { ...schema, fields: [...schema.fields, ...fields] };
    table = await table.updateSchema(evolved);
    const expected = {
      instant: -1n,
      history: [1n, null],
      calendar: new Map([[-1n, 2_932_897]]),
    };
    assert.deepEqual(await Array.fromAsync(table.scan()), [
      { ...row(1), ...expected },
    ]);
    const canonical = table.schema.fields
      .slice(-3)
      .map((field) => field['initial-default']);
    assert.deepEqual(canonical, [
      '1969-12-31T23:59:59.999999+00:00',
      ['1970-01-01T00:00:00.000000001+00:00', null],
      { keys: ['1969-12-31T23:59:59.999999+00:00'], values: ['+10000-01-01'] },
    ]);
    const legacy = structuredClone(table.metadata);
    legacy.schemas.at(-1).fields.splice(-3, 3, ...fields);
    const legacyTable = IcebergTable.fromMetadataJson(
      stringifyIcebergJson(legacy),
      table.metadataLocation,
    );
    assert.deepEqual(await Array.fromAsync(legacyTable.scan()), [
      { ...row(1), ...expected },
    ]);
    await assert.rejects(
      table.updateSchema({
        ...evolved,
        fields: [
          ...schema.fields,
          { ...fields[0], 'initial-default': '1970-01-01T00:00:00Z' },
          ...fields.slice(1),
        ],
      }),
      /Incompatible change/,
    );
    table = await table.updateSchema(evolved);
    for (const format of ['parquet', 'avro', 'orc']) {
      await assert.rejects(
        table.append([{ ...row(2), instant: Date.now() }], { format }),
        { icebergCode: 'INVALID_ARGUMENT', message: /Use an ISO timestamp/ },
      );
    }
    await assert.rejects(table.append([{ ...row(2), history: [Date.now()] }]), {
      icebergCode: 'INVALID_ARGUMENT',
    });
    table = await table.append([row(2)]);
    const [manifest] = await loadSnapshotManifests(
      localFileIO,
      selectSnapshot(table.metadata),
    );
    const avro = decodeAvro(await localFileIO.read(manifest.path));
    assert.deepEqual(
      parseIcebergJson(avro.metadata.schema.toString())
        .fields.slice(-3)
        .map((field) => field['write-default']),
      canonical,
    );
    assert.deepEqual(
      sorted(await Array.fromAsync((await table.refresh()).scan())),
      [
        { ...row(1), ...expected },
        { ...row(2), ...expected },
      ],
    );
  },
);

test(
  'keeps column properties on field IDs through renames, swaps, and drops',
  async (t) => {
    const root = await mkdtemp(join(tmpdir(), 'iceberg-column-properties-'));
    t.after(() => rm(root, { recursive: true, force: true }));
    const int = (id, name) => ({ id, name, type: 'int', required: false });
    const fields = [
      schema.fields[0],
      int(2, 'left'),
      int(3, 'right'),
      int(4, 'discarded'),
      {
        id: 5,
        name: 'details',
        required: false,
        type: { type: 'struct', fields: [int(6, 'code')] },
      },
      {
        id: 7,
        name: 'numbers',
        required: false,
        type: {
          type: 'list',
          'element-id': 8,
          element: 'int',
          'element-required': false,
        },
      },
      {
        id: 9,
        name: 'amounts',
        required: false,
        type: {
          type: 'map',
          'key-id': 10,
          key: 'string',
          'value-id': 11,
          value: 'long',
          'value-required': false,
        },
      },
    ];
    const metrics = 'write.metadata.metrics.column.';
    const bloom = 'write.parquet.bloom-filter-enabled.column.';
    const fpp = 'write.parquet.bloom-filter-fpp.column.';
    const ndv = 'write.parquet.bloom-filter-ndv.column.';
    const stats = 'write.parquet.stats-enabled.column.';
    const dict = 'write.parquet.dict-encoding-enabled.column.';
    const split = 'parquet.enable.bytestreamsplit#';
    const codec = 'write.parquet.compression-codec.column.';
    const level = 'write.delete.parquet.compression-level.column.';
    const encoding = 'write.parquet.encoding.column.';
    const properties = {
      owner: 'warehouse',
      [metrics + 'left']: 'full',
      [metrics + 'right']: 'none',
      [metrics + 'details.code']: 'none',
      [bloom + 'id']: 'true',
      [bloom + 'reading']: 'false',
      [bloom + 'discarded']: 'true',
      [bloom + 'future']: 'true',
      [bloom + 'details.code']: 'true',
      [bloom + 'numbers.element']: 'true',
      [bloom + 'amounts.value']: 'true',
      [fpp + 'id']: '0.001',
      [ndv + 'id']: '64',
      [stats + 'numbers.element']: 'false',
      [dict + 'amounts.value']: 'false',
      [split + 'id']: 'true',
      [split + 'discarded']: 'true',
      [split + 'details.code']: 'true',
      [codec + 'details.code']: 'gzip',
      [level + 'amounts.value']: '9',
      [encoding + 'left']: 'delta-binary-packed',
      [encoding + 'discarded']: 'delta-binary-packed',
      'write.parquet.bloom-filter-max-bytes': '512',
    };
    const evolved = {
      ...schema,
      fields: [
        { ...fields[0], name: 'reading' },
        { ...fields[1], name: 'right' },
        { ...fields[2], name: 'left' },
        int(12, 'discarded'),
        { ...fields[4], name: 'info' },
        { ...fields[5], name: 'values' },
        { ...fields[6], name: 'metrics' },
        int(13, 'id'),
      ],
    };
    const expected = {
      owner: 'warehouse',
      [metrics + 'right']: 'full',
      [metrics + 'left']: 'none',
      [metrics + 'info.code']: 'none',
      [bloom + 'reading']: 'true',
      [bloom + 'future']: 'true',
      [bloom + 'info.code']: 'true',
      [bloom + 'values.element']: 'true',
      [bloom + 'metrics.value']: 'true',
      [fpp + 'reading']: '0.001',
      [ndv + 'reading']: '64',
      [stats + 'values.element']: 'false',
      [dict + 'metrics.value']: 'false',
      [split + 'reading']: 'true',
      [split + 'info.code']: 'true',
      [codec + 'info.code']: 'gzip',
      [level + 'metrics.value']: '9',
      [encoding + 'right']: 'delta-binary-packed',
      'write.parquet.bloom-filter-max-bytes': '512',
    };
    const input = {
      reading: 2n,
      right: 3,
      left: 4,
      discarded: 5,
      info: { code: 6 },
      values: [7],
      metrics: new Map([['a', 8n]]),
      id: 9,
    };
    for (const formatVersion of [1, 2, 3]) {
      const path = join(root, String(formatVersion));
      const created = await LocalTable.create(
        path,
        { ...schema, fields },
        { formatVersion, properties },
      );
      const before = await created.append(
        [{ id: 1n, left: 10, right: 11, discarded: 12, details: { code: 13 } }],
        { format: 'avro' },
      );
      const table = await before.transaction(async (tx) => {
        await tx.table.updateSchema(evolved);
        assert.deepEqual(tx.table.metadata.properties, expected);
        await tx.table.append([input], { format: 'parquet' });
        const visible = await LocalTable.open(path);
        assert.equal(visible.metadataLocation, before.metadataLocation);
        assert.deepEqual(visible.metadata.properties, properties);
      });
      const published = await LocalTable.open(path);
      assert.equal(published.metadataLocation, table.metadataLocation);
      assert.deepEqual(published.metadata.properties, expected);
      const rows = await Array.fromAsync(published.scan());
      assert.deepEqual(
        rows.find((row) => row.reading === 1n),
        {
          reading: 1n,
          right: 10,
          left: 11,
          discarded: null,
          info: { code: 13 },
          values: null,
          metrics: null,
          id: null,
        },
      );
      assert.deepEqual(
        rows.find((row) => row.reading === 2n),
        input,
      );
      const { file } = (await published.planFiles()).find(
        (task) => task.file.format === 'PARQUET',
      );
      assert.equal(file.valueCounts.has(2), true);
      assert.equal(file.valueCounts.has(3), false);
      assert.equal(file.valueCounts.has(6), false);
      const footer = parquetMetadata(await localFileIO.read(file.path));
      assert.equal(
        footer.row_groups[0].columns.find(
          ({ meta_data: column }) =>
            column.path_in_schema.join('.') === 'info.code',
        ).meta_data.codec,
        'GZIP',
      );
      assert.ok(
        footer.row_groups[0].columns
          .find(
            ({ meta_data: column }) =>
              column.path_in_schema.join('.') === 'right',
          )
          .meta_data.encodings.includes('DELTA_BINARY_PACKED'),
      );
      assert.deepEqual(
        footer.row_groups[0].columns
          .flatMap(({ meta_data: column }) =>
            column?.encodings.includes('BYTE_STREAM_SPLIT')
              ? [column.path_in_schema.join('.')]
              : [],
          )
          .sort(),
        ['info.code', 'reading'],
      );
      const indexed = footer.row_groups[0].columns.flatMap(
        ({ meta_data: column }) =>
          column?.bloom_filter_offset === undefined
            ? []
            : [column.path_in_schema.join('.')],
      );
      assert.deepEqual(indexed.sort(), [
        'info.code',
        'metrics.key_value.value',
        'reading',
        'values.list.element',
      ]);

      await assert.rejects(
        published.updateSchema({
          ...evolved,
          fields: [
            { ...evolved.fields[0], name: 'info.code' },
            ...evolved.fields.slice(1),
          ],
        }),
        /Ambiguous column settings/,
      );
      assert.equal(
        (await published.refresh()).metadataLocation,
        published.metadataLocation,
      );
    }
  },
);

test(
  'round-trips nested Avro and Parquet values with field IDs and exact decimals',
  async () => {
    const fields = [
      { id: 1, name: 'label', type: 'string', required: true },
      { id: 2, name: 'ts', type: 'timestamptz_ns', required: false },
      { id: 3, name: 'amount', type: 'decimal(38,2)', required: true },
      { id: 4, name: 'uuid', type: 'uuid', required: true },
      {
        id: 5,
        name: 'nested',
        required: false,
        type: {
          type: 'list',
          'element-id': 6,
          'element-required': false,
          element: {
            type: 'map',
            'key-id': 7,
            key: 'long',
            'value-id': 8,
            'value-required': false,
            value: {
              type: 'struct',
              fields: [{ id: 9, name: 'i', required: true, type: 'int' }],
            },
          },
        },
      },
    ];
    const schema = { type: 'struct', 'schema-id': 0, fields };
    const data = [
      {
        label: '雪🍵',
        ts: -1n,
        amount: '-999999999999999999999999999999999999.99',
        uuid: 'f79c3e09-677c-4bbd-a479-3f349cb785e7',
        nested: [
          new Map([
            [9223372036854775807n, { i: 5 }],
            [1n, null],
          ]),
          null,
          new Map(),
        ],
      },
      {
        label: 'empty',
        ts: null,
        amount: '0.00',
        uuid: 'f79c3e09-677c-4bbd-a479-3f349cb785e6',
        nested: null,
      },
    ];
    const projection = {
      ...schema,
      fields: [...fields.slice(1), { ...fields[0], name: 'renamed' }],
    };
    const expected = data.map(({ label, ...row }) => ({
      ...row,
      renamed: label,
    }));
    assert.deepEqual(
      [...decodeRows(decodeAvro(encodeRows(schema, data)), projection)],
      expected,
    );
    assert.deepEqual(
      await decodeParquet(encodeParquet(schema, data), projection),
      expected,
    );
  },
);

test('writes and reads the configured Avro and Parquet codecs', async (t) => {
  let table = await local(t, { formatVersion: 3 });
  const codecs = [
    ['avro', 'uncompressed', 'null'],
    ['avro', 'gzip', 'deflate'],
    ['avro', 'snappy', 'snappy'],
    ['avro', 'zstd', 'zstandard'],
    ['parquet', 'uncompressed', 'UNCOMPRESSED'],
    ['parquet', 'snappy', 'SNAPPY'],
    ['parquet', 'gzip', 'GZIP'],
    ['parquet', 'brotli', 'BROTLI'],
    ['parquet', 'zstd', 'ZSTD'],
    ['parquet', 'lz4', 'LZ4'],
    ['parquet', 'lz4_raw', 'LZ4_RAW'],
  ];
  const rows = [];
  for (const [format, codec, expected] of codecs) {
    const value = row(
      rows.length + 1,
      codec.startsWith('lz4')
        ? 'large string!'.repeat(8_000)
        : codec.repeat(100),
    );
    rows.push(value);
    table = await table.updateProperties({
      [`write.${format}.compression-codec`]: codec,
    });
    table = await table.append([value], { format });
    const task = (await table.planFiles()).find(
      (task) => task.dataSequenceNumber === BigInt(rows.length),
    );
    const bytes = await localFileIO.read(task.file.path);
    if (format === 'avro') {
      assert.equal(
        decodeAvro(bytes).metadata['avro.codec'].toString(),
        expected,
      );
    } else {
      const columns = parquetMetadata(bytes).row_groups[0].columns;
      assert.deepEqual(
        columns.map((column) => column.meta_data.codec),
        [expected, expected],
      );
    }
  }
  assert.deepEqual(
    sorted(await Array.fromAsync((await table.refresh()).scan())),
    rows,
  );
});

test(
  'applies Parquet statistics and dictionary settings to individual leaves',
  async (t) => {
    const directory = await mkdtemp(
      join(tmpdir(), 'iceberg-parquet-column-options-'),
    );
    t.after(() => rm(directory, { recursive: true, force: true }));
    const text = (id, name) => ({ id, name, type: 'string', required: false });
    const configured = {
      ...schema,
      fields: [
        schema.fields[0],
        {
          id: 2,
          name: 'details',
          required: false,
          type: {
            type: 'struct',
            fields: [
              text(3, 'left'),
              text(4, 'right'),
              { id: 5, name: 'score', type: 'double', required: false },
            ],
          },
        },
        {
          id: 6,
          name: 'labels',
          required: false,
          type: {
            type: 'list',
            'element-id': 7,
            element: 'string',
            'element-required': false,
          },
        },
        {
          id: 8,
          name: 'lookup',
          required: false,
          type: {
            type: 'map',
            'key-id': 9,
            key: 'string',
            'value-id': 10,
            value: 'string',
            'value-required': false,
          },
        },
      ],
    };
    const input = Array.from({ length: 320 }, (_, index) => ({
      id: BigInt(index),
      details: {
        left: 'left'.repeat(32),
        right: 'right'.repeat(32),
        score: [-0, 0, Number.NaN, 2][index % 4],
      },
      labels: ['label'.repeat(16), null],
      lookup: new Map([['entry', 'value'.repeat(16)]]),
    }));
    for (const formatVersion of [1, 2, 3]) {
      const encryption = formatVersion === 3 ? fixtureEncryption : undefined;
      const properties = {
        'write.parquet.compression-codec': 'uncompressed',
        'write.parquet.row-group-size-bytes': '12000',
        'write.metadata.metrics.default': 'full',
        'write.parquet.stats-enabled.column.details.left': 'false',
        'write.parquet.stats-enabled.column.details.score': 'false',
        'write.parquet.stats-enabled.column.labels.element': 'false',
        'write.parquet.dict-encoding-enabled.column.details.left': 'false',
        'write.parquet.dict-encoding-enabled.column.details.right': 'true',
        'write.parquet.dict-encoding-enabled.column.labels.element': 'true',
        'write.parquet.dict-encoding-enabled.column.lookup.value': 'false',
        'write.parquet.bloom-filter-enabled.column.details.left': 'true',
        'write.parquet.bloom-filter-max-bytes': '512',
        ...(encryption && {
          'encryption.key-id': fixtureMasterKeyId,
          'parquet.enable.dictionary': 'false',
        }),
      };
      let table = await LocalTable.create(
        join(directory, 'v' + formatVersion),
        configured,
        { formatVersion, properties },
      );
      table = await table.append(input, { format: 'parquet', encryption });
      const [{ file }] = await table.planFiles({ encryption });
      const bytes = Buffer.from(await localFileIO.read(file.path));
      const footer = encryption
        ? (
            await openModularParquet(
              {
                size: bytes.length,
                async read(offset, length) {
                  return bytes.subarray(offset, offset + length);
                },
              },
              file.keyMetadata,
              file.path,
            )
          ).metadata
        : parquetMetadata(bytes);
      assert.ok(footer.row_groups.length > 1);
      for (const group of footer.row_groups) {
        const columns = new Map(
          group.columns.map(({ meta_data: column }) => [
            column.path_in_schema.join('.'),
            column,
          ]),
        );
        const left = columns.get('details.left');
        assert.equal(left.statistics, undefined);
        assert.equal(left.dictionary_page_offset, undefined);
        assert.ok(left.bloom_filter_offset > 4n);
        assert.equal(columns.get('details.score').statistics, undefined);
        assert.equal(
          columns.get('details.score').dictionary_page_offset,
          undefined,
        );
        assert.ok(columns.get('details.right').statistics);
        assert.equal(columns.get('labels.list.element').statistics, undefined);
        assert.equal(
          columns.get('lookup.key_value.value').dictionary_page_offset,
          undefined,
        );
        assert.ok(columns.get('lookup.key_value.value').statistics);
        if (encryption) {
          assert.equal(
            columns.get('lookup.key_value.key').dictionary_page_offset,
            undefined,
          );
        }
        if (group.num_rows > 2n) {
          assert.ok(columns.get('details.right').dictionary_page_offset > 4n);
          assert.ok(
            columns.get('labels.list.element').dictionary_page_offset > 4n,
          );
        }
      }
      assert.ok(file.columnSizes.get(3) > 0n);
      assert.equal(file.valueCounts.has(3), false);
      assert.equal(file.nullCounts.has(3), false);
      assert.equal(file.lowerBounds.has(3), false);
      assert.equal(file.valueCounts.get(4), 320n);
      assert.equal(file.nanCounts.get(5), 80n);
      assert.deepEqual(
        await Array.fromAsync(table.scan({ encryption })),
        input,
      );

      if (formatVersion === 2) {
        table = await table.append([input[0]], { format: 'avro' });
        const { file: avro } = (await table.planFiles()).find(
          (task) => task.file.format === 'AVRO',
        );
        assert.equal(avro.valueCounts.get(3), 1n);
        assert.ok(avro.lowerBounds.has(3));
      }
    }
  },
);

test(
  'skips dictionary-only Parquet row groups without moving physical row positions',
  async (t) => {
    const dir = await mkdtemp(join(tmpdir(), 'iceberg-parquet-dictionary-'));
    t.after(() => rm(dir, { recursive: true, force: true }));
    const rank = { id: 3, name: 'rank', type: 'int', required: false };
    const info = {
      id: 2,
      name: 'info',
      required: false,
      type: { type: 'struct', fields: [rank] },
    };
    const schema = {
      type: 'struct',
      'schema-id': 0,
      fields: [
        { id: 1, name: 'id', type: 'long', required: true },
        info,
        { id: 4, name: 'padding', type: 'binary', required: true },
      ],
    };
    const rows = Array.from({ length: 420 }, (_, index) => {
      const padding = Buffer.alloc(256);
      padding.writeUInt32LE(index);
      return {
        id: BigInt(index),
        info: {
          rank: (() => {
            if (index < 220) {
              if (index % 2) {
                return 1;
              }
              return 3;
            }
            if (index % 2) {
              return 2;
            }
            return 3;
          })(),
        },
        padding,
      };
    });
    for (const formatVersion of [2, 3]) {
      const encryption = formatVersion === 3 ? fixtureEncryption : undefined;
      let table = await LocalTable.create(
        join(dir, 'v' + formatVersion),
        schema,
        {
          formatVersion,
          properties: {
            'write.metadata.metrics.default': 'none',
            'write.parquet.compression-codec': 'uncompressed',
            'write.parquet.row-group-size-bytes': '16000',
            'write.parquet.stats-enabled.column.info.rank': 'false',
            ...(encryption && { 'encryption.key-id': fixtureMasterKeyId }),
          },
        },
      );
      table = await table.append(rows, { format: 'parquet', encryption });
      const [{ file }] = await table.planFiles({ encryption });
      const bytes = Buffer.from(await localFileIO.read(file.path));
      const footer = encryption
        ? (
            await openModularParquet(
              {
                size: bytes.length,
                async read(offset, length) {
                  return bytes.subarray(offset, offset + length);
                },
              },
              file.keyMetadata,
              file.path,
            )
          ).metadata
        : parquetMetadata(bytes);
      const first = footer.row_groups[0];
      assert.ok(first.num_rows < 220n);
      assert.ok(footer.row_groups.length > 2);
      const column = first.columns[1].meta_data;
      assert.equal(column.statistics, undefined);
      assert.equal(column.bloom_filter_offset, undefined);
      assert.deepEqual(
        column.encoding_stats.map((entry) => entry.encoding),
        ['PLAIN', 'RLE_DICTIONARY'],
      );
      assert.ok(column.dictionary_page_offset < column.data_page_offset);

      table = await table.deletePositions(
        [{ path: file.path, position: 261n }],
        {
          encryption,
        },
      );
      const promoted = {
        ...info,
        type: { ...info.type, fields: [{ ...rank, type: 'long' }] },
      };
      table = await table.updateSchema({
        ...schema,
        fields: [schema.fields[0], promoted, schema.fields[2]],
      });
      const ranges = [];
      const traced = await IcebergTable.fromMetadata(table.metadataLocation, {
        ...localFileIO,
        readRange(path, offset, length) {
          if (path === file.path) {
            ranges.push([offset, offset + BigInt(length)]);
          }
          return localFileIO.readRange(path, offset, length);
        },
      });
      const expected = rows
        .filter((row) => row.info.rank === 2 && row.id !== 261n)
        .map(({ id }) =>
          formatVersion === 3
            ? { id, _row_id: id, _last_updated_sequence_number: 1n }
            : { id },
        );
      for (const where of [
        { op: 'eq', column: ['info', 'rank'], value: 2n },
        { op: 'in', column: ['info', 'rank'], values: [2n, 5n] },
      ]) {
        ranges.length = 0;
        const observed = await Array.fromAsync(
          traced.scan({
            where,
            columns: ['id'],
            encryption,
            lineage: formatVersion === 3,
          }),
        );
        assert.deepEqual(observed, expected);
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
              from > column.data_page_offset || to <= column.data_page_offset,
          ),
        );
      }
    }
  },
);

test(
  'checks complete Parquet dictionary encodings before requesting a bounded page',
  async () => {
    const input = Array.from({ length: 64 }, (_, id) =>
      row(id, 'repeated'.repeat(8)),
    );
    const bytes = Buffer.from(
      encodeParquet(schema, input, {
        'write.parquet.compression-codec': 'uncompressed',
      }),
    );
    const footer = bytes.length - 8 - bytes.readUInt32LE(bytes.length - 8);
    const column = parquetMetadata(bytes).row_groups[0].columns[1].meta_data;
    const reads = [];
    const io = {
      size: bytes.length,
      async read(offset, length) {
        reads.push([offset, length]);
        return bytes.subarray(offset, offset + length);
      },
    };
    const page = await readParquetDictionaryPage(io, column, footer);
    assert.equal(reads.length, 1);
    const entries = decodeParquetDictionary(page, column, undefined, {});
    assert.deepEqual(
      entries.map((value) => Buffer.from(value).toString()),
      ['repeated'.repeat(8)],
    );
    assert.equal(
      decodeParquetDictionary(
        Buffer.alloc(page.byteLength),
        column,
        undefined,
        {},
      ),
      undefined,
    );
    reads.length = 0;
    const mixed = {
      ...column,
      encoding_stats: [
        ...column.encoding_stats,
        { page_type: 'DATA_PAGE_V2', encoding: 'PLAIN', count: 1 },
      ],
    };
    assert.equal(await readParquetDictionaryPage(io, mixed, footer), undefined);
    const summaryless = { ...column };
    delete summaryless.encoding_stats;
    assert.equal(
      await readParquetDictionaryPage(io, summaryless, footer),
      undefined,
    );
    const oversized = {
      ...column,
      data_page_offset: column.dictionary_page_offset + 65537n,
      total_compressed_size: 100000n,
    };
    assert.equal(
      await readParquetDictionaryPage(io, oversized, 200000),
      undefined,
    );
    assert.deepEqual(reads, []);
    const legacy = {
      ...summaryless,
      encodings: ['PLAIN_DICTIONARY', 'RLE', 'BIT_PACKED'],
    };
    assert.deepEqual(await readParquetDictionaryPage(io, legacy, footer), page);
  },
);

for (const version of [2, 3]) {
  test(`prunes Parquet row groups without shifting v${version
    } delete positions`, async (t) => {
    const encryption = version === 3 ? fixtureEncryption : undefined;
    const properties = {
      'write.parquet.row-group-size-bytes': '12000',
      'write.parquet.compression-codec': 'uncompressed',
      ...(encryption && { 'encryption.key-id': fixtureMasterKeyId }),
    };
    const input = Array.from({ length: 64 }, (_, i) =>
      row(i, String(i).padStart(4, '0') + 'a'.repeat(1020)),
    );
    const base = await local(t, { formatVersion: version, properties });
    let table = await base.append(input, { encryption });
    const [{ file }] = await table.planFiles({ encryption });
    table = await table.deletePositions([{ path: file.path, position: 50n }], {
      encryption,
    });
    const bytes = Buffer.from(await localFileIO.read(file.path));
    const metadata = encryption
      ? (
          await openModularParquet(
            {
              size: bytes.length,
              async read(offset, length) {
                return bytes.subarray(offset, offset + length);
              },
            },
            file.keyMetadata,
            file.path,
          )
        ).metadata
      : parquetMetadata(bytes);
    const ranges = [];
    const io = {
      async read(path) {
        assert.notEqual(path, file.path);
        return localFileIO.read(path);
      },
      async readRange(path, offset, length) {
        if (path === file.path) {
          ranges.push([offset, offset + BigInt(length)]);
        }
        return localFileIO.readRange(path, offset, length);
      },
    };
    const ranged = await IcebergTable.fromMetadata(table.metadataLocation, io);
    const where = {
      op: 'and',
      predicates: [
        { op: 'gte', column: 'id', value: 49n },
        { op: 'lte', column: 'id', value: 51n },
      ],
    };
    const scan = { where, lineage: version === 3, encryption };
    const expected = [input[49], input[51]].map((value) =>
      version === 3
        ? { ...value, _row_id: value.id, _last_updated_sequence_number: 1n }
        : value,
    );
    assert.deepEqual(await Array.fromAsync(ranged.scan(scan)), expected);
    const readGroups = metadata.row_groups.filter((group) => {
      const payload = group.columns[1].meta_data;
      const start = payload.dictionary_page_offset ?? payload.data_page_offset;
      const end = start + payload.total_compressed_size;
      return ranges.some(([from, to]) => from <= start && to >= end);
    });
    assert.ok(metadata.row_groups.length >= 5);
    assert.equal(readGroups.length, 1);
    assert.ok(readGroups[0].columns[0].meta_data.statistics.min_value <= 49n);
    assert.ok(readGroups[0].columns[0].meta_data.statistics.max_value >= 51n);
    const buffered = await IcebergTable.fromMetadata(table.metadataLocation, {
      read: localFileIO.read,
    });
    assert.deepEqual(await Array.fromAsync(buffered.scan(scan)), expected);
  });
}

test(
  'keeps Parquet groups that may match NaN, signed zero, or a nested initial default',
  async (t) => {
    const dir = await mkdtemp(
      join(tmpdir(), 'iceberg-parquet-uncertain-stats-'),
    );
    t.after(() => rm(dir, { recursive: true, force: true }));
    const nested = {
      id: 3,
      name: 'details',
      required: false,
      type: {
        type: 'struct',
        fields: [{ id: 4, name: 'score', type: 'double', required: false }],
      },
    };
    const definition = { ...schema, fields: [...schema.fields, nested] };
    let table = await LocalTable.create(dir, definition, {
      formatVersion: 3,
      properties: {
        'write.parquet.compression-codec': 'uncompressed',
        'write.parquet.row-group-size-bytes': '1000',
      },
    });
    const input = [null, { score: NaN }, { score: -0 }, { score: 0 }].map(
      (details, id) => ({ ...row(id, 'x'.repeat(2048)), details }),
    );
    table = await table.append(input);
    const scan = (op, value, column = 'details.score') =>
      Array.fromAsync(
        table.scan({ columns: ['id'], where: { op, column, value } }),
      );
    assert.deepEqual(await scan('gt', 10), []);
    assert.deepEqual(
      await Array.fromAsync(
        table.scan({
          columns: ['id'],
          where: { op: 'is-nan', column: 'details.score' },
        }),
      ),
      [{ id: 1n }],
    );
    assert.deepEqual(await scan('eq', -0), [{ id: 2n }]);
    assert.deepEqual(await scan('eq', 0), [{ id: 3n }]);
    assert.deepEqual(
      await Array.fromAsync(
        table.scan({
          columns: ['id'],
          where: {
            op: 'in',
            column: 'details.score',
            values: [0, 1, 2, 3, 4, 5, 6, 7],
          },
        }),
      ),
      [{ id: 3n }],
    );
    const tag = {
      id: 5,
      name: 'tag',
      type: 'string',
      required: false,
      'initial-default': 'assigned',
    };
    const evolved = {
      ...nested,
      type: { ...nested.type, fields: [...nested.type.fields, tag] },
    };
    table = await table.updateSchema({
      ...definition,
      fields: [...schema.fields, evolved],
    });
    assert.deepEqual(await scan('eq', 'assigned', 'details.tag'), [
      { id: 1n },
      { id: 2n },
      { id: 3n },
    ]);
  },
);

test(
  'expression bounds stay inclusive for two references, nulls, NaNs, and negation',
  () => {
    const fields = ['left', 'right'].map((name, index) => ({
      id: index + 1,
      name,
      type: 'double',
      required: false,
    }));
    const definition = { type: 'struct', 'schema-id': 0, fields };
    const reference = (id) => ({ type: 'reference', id });
    const candidates = [null, NaN, -1, -0, 0, 1];
    const rows = candidates.flatMap((left) =>
      candidates.map((right) => ({ left, right })),
    );
    const groups = rows.flatMap((first, i) =>
      rows.slice(i).map((second) => [first, second]),
    );
    const metrics = groups.map((group) => {
      const result = {
        recordCount: BigInt(group.length),
        nullCounts: new Map(),
        nanCounts: new Map(),
        lowerBounds: new Map(),
        upperBounds: new Map(),
      };
      for (const { id, name, type } of fields) {
        const values = group.map((row) => row[name]);
        result.nullCounts.set(
          id,
          BigInt(values.filter((value) => value === null).length),
        );
        result.nanCounts.set(id, BigInt(values.filter(Number.isNaN).length));
        const ordinary = values
          .filter((value) => value !== null && !Number.isNaN(value))
          .sort((a, b) => compareValues(type, a, b));
        if (ordinary.length) {
          result.lowerBounds.set(id, encodeSingleValue(type, ordinary[0]));
          result.upperBounds.set(id, encodeSingleValue(type, ordinary.at(-1)));
        }
      }
      return result;
    });
    for (const op of ['eq', 'neq', 'lt', 'lte', 'gt', 'gte']) {
      const atom = { op, left: reference(1), right: reference(2) };
      for (const expression of [atom, { op: 'not', predicate: atom }]) {
        const predicate = bindPredicate(definition, expression, true);
        let pruned = 0;
        for (const [i, group] of groups.entries()) {
          if (predicate.mightMatch(metrics[i])) {
            continue;
          }
          assert.ok(
            group.every((row) => predicate.evaluate(row) === false),
            { op, expression, group },
          );
          pruned++;
        }
        assert.ok(pruned > 0);
      }
    }
  },
);

test(
  'preserves both signs of Parquet zero in scalar and nested columns while retaining unrelated dictionaries',
  async (t) => {
    const dir = await mkdtemp(join(tmpdir(), 'iceberg-parquet-signed-zero-'));
    t.after(() => rm(dir, { recursive: true, force: true }));
    const definition = {
      ...schema,
      fields: [
        ...schema.fields,
        { id: 3, name: 'reading', type: 'float', required: true },
        {
          id: 4,
          name: 'details',
          required: false,
          type: {
            type: 'struct',
            fields: [
              { id: 5, name: 'score', type: 'double', required: true },
              { id: 6, name: 'label', type: 'string', required: true },
            ],
          },
        },
        {
          id: 7,
          name: 'samples',
          required: true,
          type: {
            type: 'list',
            'element-id': 8,
            element: 'float',
            'element-required': false,
          },
        },
        {
          id: 9,
          name: 'separate',
          required: true,
          type: {
            type: 'struct',
            fields: [
              { id: 10, name: 'positive', type: 'double', required: true },
              { id: 11, name: 'negative', type: 'double', required: true },
            ],
          },
        },
        {
          id: 12,
          name: 'readings',
          required: true,
          type: {
            type: 'map',
            'key-id': 13,
            key: 'string',
            'value-id': 14,
            value: 'double',
            'value-required': true,
          },
        },
        { id: 15, name: 'cohort', type: 'string', required: true },
      ],
    };
    const rows = Array.from({ length: 128 }, (_, i) => {
      const negative = i < 64 && i % 2 === 1;
      return {
        ...row(i, String(i).padStart(4, '0') + 'z'.repeat(1020)),
        reading: negative ? -0 : 0,
        details:
          i % 7 === 0 ? null : { score: negative ? -0 : 0, label: 'nested' },
        samples: [0, i < 64 ? -0 : 0, null],
        separate: { positive: 0, negative: -0 },
        readings: new Map([
          ['first', 0],
          ['second', i < 64 ? -0 : 0],
        ]),
        cohort: 'all',
      };
    });
    let table = await LocalTable.create(dir, definition, {
      formatVersion: 3,
      properties: {
        'write.parquet.compression-codec': 'uncompressed',
        'write.parquet.row-group-size-bytes': '22000',
      },
    });
    table = await table.append(rows);
    const [{ file }] = await table.planFiles();
    const groups = parquetMetadata(
      await localFileIO.read(file.path),
    ).row_groups;
    let start = 0;
    let mixed = 0;
    let dictionaries = 0;
    for (const group of groups) {
      const end = start + Number(group.num_rows);
      const expected = rows.slice(start, end);
      const encoding = (path, leaf) =>
        group.columns.find(
          ({ meta_data: data }) =>
            data.path_in_schema[0] === path &&
            (leaf === undefined || data.path_in_schema.at(-1) === leaf),
        ).meta_data.encodings;
      const hasBoth =
        expected.some((value) => Object.is(value.reading, 0)) &&
        expected.some((value) => Object.is(value.reading, -0));
      if (hasBoth) {
        mixed++;
        assert.ok(!encoding('reading').includes('RLE_DICTIONARY'));
      } else if (encoding('reading').includes('RLE_DICTIONARY')) {
        dictionaries++;
      }
      const nested = expected.flatMap((value) =>
        value.details ? [value.details.score] : [],
      );
      if (
        nested.some((value) => Object.is(value, 0)) &&
        nested.some((value) => Object.is(value, -0))
      ) {
        assert.ok(!encoding('details', 'score').includes('RLE_DICTIONARY'));
      }
      if (start < 64) {
        assert.ok(!encoding('samples').includes('RLE_DICTIONARY'));
        assert.ok(!encoding('readings', 'value').includes('RLE_DICTIONARY'));
      }
      assert.ok(encoding('cohort').includes('RLE_DICTIONARY'));
      assert.ok(encoding('separate', 'positive').includes('RLE_DICTIONARY'));
      assert.ok(encoding('separate', 'negative').includes('RLE_DICTIONARY'));
      start = end;
    }
    assert.ok(mixed > 0 && dictionaries > 0);
    assert.deepEqual(await Array.fromAsync(table.scan()), rows);
    assert.ok(
      Object.is(Buffer.from(file.lowerBounds.get(3)).readFloatLE(), -0),
    );
    assert.ok(Object.is(Buffer.from(file.upperBounds.get(3)).readFloatLE(), 0));
    for (const value of [-0, 0]) {
      const where = { op: 'eq', column: 'reading', value };
      assert.deepEqual(
        await Array.fromAsync(table.scan({ where })),
        rows.filter((row) => Object.is(row.reading, value)),
      );
    }
  },
);

test('v2 scans, counts and deletes distinguish signed zeros', async (t) => {
  const root = await mkdtemp(join(tmpdir(), 'iceberg-v2-zero-predicates-'));
  t.after(() => rm(root, { recursive: true, force: true }));
  const definition = { ...schema, fields: [...schema.fields,
    { id: 3, name: 'score', type: 'double', required: true }] };
  const partitionSpec = { 'spec-id': 0, fields: [
    { 'source-id': 3, 'field-id': 1000, name: 'score', transform: 'identity' },
  ] };
  for (const format of ['avro', 'parquet', 'orc']) {
    let table = await LocalTable.create(join(root, format), definition, {
      formatVersion: 2, partitionSpec,
    });
    const input = [{ ...row(1), score: -0 }, { ...row(2), score: 0 }];
    table = await table.append(input, { format });
    const check = async (where, ids) => {
      const options = { where, columns: ['id'] };
      const batches = await Array.fromAsync(table.scanRowBatches(options));
      const rows = batches.flat();
      assert.deepEqual(rows.map(({ id }) => id).sort(), ids);
      assert.equal(await table.countRows(options), BigInt(ids.length));
    };
    const compare = (op, value) => ({ op, value, column: 'score' });
    const includes = (...values) => ({ op: 'in', values, column: 'score' });
    await check(compare('eq', 0), [2n]);
    await check(compare('lt', 0), [1n]);
    await check(compare('gt', -0), [2n]);
    await check(includes(-0), [1n]);
    await check(includes(-0, 0), [1n, 2n]);
    await check({ op: 'not', predicate: includes(0) }, [1n]);
    table = await table.deleteWhere(compare('eq', 0), {
      mode: 'merge-on-read', format,
    });
    assert.deepEqual(await Array.fromAsync(table.scan()), [input[0]]);
  }
});

test('writes v3 maps with unknown values to Avro and explicit Parquet', async (t) => {
  const directory = await mkdtemp(join(tmpdir(), 'iceberg-unknown-map-'));
  t.after(() => rm(directory, { recursive: true, force: true }));
  const field = (id, name, type) => ({ id, name, type, required: false });
  const map = {
    type: 'map', 'key-id': 4, key: 'string',
    'value-id': 5, value: 'unknown', 'value-required': false,
  };
  for (const [name, fields, row] of [
    ['top', [field(1, 'items', map)], { items: new Map([['a', null]]) }],
    ['nested', [field(1, 'details', {
      type: 'struct', fields: [field(2, 'items', map)],
    })], { details: { items: new Map([['a', null]]) } }],
  ]) {
    const schema = { type: 'struct', 'schema-id': 0, fields };
    const options = { formatVersion: 3 };
    const table = await LocalTable.create(
      join(directory, name), schema, options,
    );
    const rows = name === 'top'
      ? [{ items: null }, { items: new Map() }, row]
      : [{ details: null }, { details: { items: new Map() } }, row];
    const invalid = { items: new Map([['a', 1]]) };
    await assert.rejects(
      table.append([name === 'top' ? invalid : { details: invalid }], {
        format: 'parquet',
      }),
      /No non-null value supported for unknown/,
    );
    const parquet = await table.append(rows, { format: 'parquet' });
    const [task] = await parquet.planFiles();
    assert.equal(task.file.format, 'PARQUET');
    const footer = parquetMetadata(await localFileIO.read(task.file.path));
    const entry = footer.schema.find(
      (field) => field.name === 'key_value',
    );
    assert.equal(entry.num_children, 1);
    assert.ok(footer.schema.some((field) => field.field_id === map['key-id']));
    assert.ok(!footer.schema.some(
      (field) => field.field_id === map['value-id'],
    ));
    assert.deepEqual(await Array.fromAsync(parquet.scan()), rows);
    const automatic = await LocalTable.create(
      join(directory, name + '-auto'), schema, options,
    );
    const written = await automatic.append([row]);
    assert.deepEqual((await written.planFiles()).map(({ file }) => file.format),
      ['AVRO']);
    assert.deepEqual(await Array.fromAsync(written.scan()), [row]);
  }
});

test(
  'validates Parquet rows with nonphysical fields and fills write defaults',
  async () => {
    const schema = {
      type: 'struct',
      'schema-id': 0,
      fields: [
        { id: 1, name: 'id', type: 'int', required: true },
        { id: 2, name: 'future', type: 'unknown', required: false },
        {
          id: 3,
          name: 'label',
          type: 'string',
          required: false,
          'write-default': 'default',
        },
      ],
    };
    const bytes = encodeParquet(schema, [
      { id: 1 },
      { id: 2, future: null, label: null },
    ]);
    assert.deepEqual(
      parquetMetadata(bytes).schema.map((field) => field.name),
      ['table', 'id', 'label'],
    );
    assert.deepEqual(await decodeParquet(bytes, schema), [
      { id: 1, future: null, label: 'default' },
      { id: 2, future: null, label: null },
    ]);
    assert.throws(
      () => encodeParquet(schema, [{ id: 1, future: 2 }]),
      /No non-null value supported for unknown/,
    );
    assert.throws(
      () => encodeParquet(schema, [{ id: 1, extra: true }]),
      /Unknown field extra/,
    );
    assert.throws(
      () => encodeParquet(schema, [{ id: null }, { extra: true }]),
      /Missing required field id/,
    );
  },
);

test('keeps sparse Parquet row positions', async () => {
  const schema = {
    type: 'struct',
    'schema-id': 0,
    fields: [{ id: 1, name: 'value', type: 'int', required: false }],
  };
  const rows = new Array(3);
  rows[0] = { value: 1 };
  rows[2] = { value: 3 };
  assert.deepEqual(await decodeParquet(encodeParquet(schema, rows), schema), [
    { value: 1 },
    { value: null },
    { value: 3 },
  ]);
});

test(
  'sizes Parquet row groups by compressed or uncompressed bytes and records their offsets',
  async (t) => {
    const target = 8192n;
    const input = Array.from({ length: 120 }, (_, i) =>
      row(i, String(i).padStart(3, '0') + 'abcd'.repeat(256)),
    );
    const base = await local(t, {
      formatVersion: 3,
      properties: {
        'write.parquet.compression-codec': 'gzip',
        'write.parquet.row-group-size-bytes': String(target),
        'write.parquet.page-size-bytes': '300',
      },
    });
    const compressed = await base.append(input);
    const [{ file }] = await compressed.planFiles();
    const groups = parquetMetadata(
      await localFileIO.read(file.path),
    ).row_groups;
    assert.ok(groups.every((group) => group.total_compressed_size <= target));
    assert.ok(groups.some((group) => group.total_byte_size > target));

    const configured = await compressed.updateProperties({
      'write.parquet.row-group-size-track-uncompressed': 'true',
    });
    const rewritten = await configured.compact({
      selection: { rewriteAll: true },
    });
    const [{ file: replacement }] = await rewritten.planFiles();
    const rewrittenGroups = parquetMetadata(
      await localFileIO.read(replacement.path),
    ).row_groups;
    assert.ok(rewrittenGroups.length > groups.length);
    assert.ok(
      rewrittenGroups.every((group) => group.total_byte_size <= target),
    );
    assert.deepEqual(
      replacement.splitOffsets,
      rewrittenGroups.map((group) => {
        const column = group.columns[0].meta_data;
        return column.dictionary_page_offset ?? column.data_page_offset;
      }),
    );
    assert.equal(
      rewrittenGroups.reduce((sum, group) => sum + group.num_rows, 0n),
      BigInt(input.length),
    );
    assert.ok(
      rewrittenGroups.some((group) =>
        group.columns[1].meta_data.encoding_stats.some(
          (page) => page.page_type === 'DATA_PAGE_V2' && page.count > 1,
        ),
      ),
    );
    assert.deepEqual(await Array.fromAsync(rewritten.scan()), input);
    assert.deepEqual(
      await Array.fromAsync(rewritten.scan({ lineage: true })),
      await Array.fromAsync(compressed.scan({ lineage: true })),
    );

    const oversized = [row(1, 'a'.repeat(9000)), row(2, 'b')];
    const physical = encodeParquet(schema, oversized, {
      'write.parquet.compression-codec': 'uncompressed',
      'write.parquet.row-group-size-bytes': String(target),
    });
    assert.deepEqual(
      parquetMetadata(physical).row_groups.map((group) => group.num_rows),
      [1n, 1n],
    );
    assert.deepEqual(await decodeParquet(physical, schema), oversized);
    const small = encodeParquet(
      schema,
      Array.from({ length: 1100 }, (_, i) => row(i)),
    );
    assert.deepEqual(
      parquetMetadata(small).row_groups.map((group) => group.num_rows),
      [1100n],
    );
  },
);

test(
  'keeps packed integer values and bounds across Parquet file and row group splits',
  async (t) => {
    const dir = await mkdtemp(join(tmpdir(), 'iceberg-packed-parquet-splits-'));
    t.after(() => rm(dir, { recursive: true, force: true }));
    const schema = {
      type: 'struct',
      'schema-id': 0,
      fields: ['id', 'descending', 'wrap', 'mixed'].map((name, index) => ({
        id: index + 1,
        name,
        type: 'int',
        required: true,
      })),
    };
    const input = Array.from({ length: 4400 }, (_, id) => ({
      id,
      descending: 32_000 - 3 * id,
      wrap: (2_147_482_000 + id) | 0,
      mixed: Math.imul(id ^ (id >>> 4), -137_946_541),
    }));
    const table = await LocalTable.create(dir, schema, {
      formatVersion: 2,
      properties: {
        'write.parquet.compression-codec': 'uncompressed',
        'write.target-file-size-bytes': '16384',
        'write.parquet.row-group-size-bytes': '8192',
        'write.parquet.page-row-limit': '129',
      },
    });
    const appended = await table.append(input);
    const files = (await appended.planFiles()).map(({ file }) => file);
    assert.ok(files.length > 1);
    const footers = await Promise.all(
      files.map(async (file) =>
        parquetMetadata(await localFileIO.read(file.path)),
      ),
    );
    assert.ok(footers.some((footer) => footer.row_groups.length > 1));
    assert.ok(
      footers.some((footer) =>
        footer.row_groups.some((group) =>
          group.columns[0].meta_data.encodings.includes('DELTA_BINARY_PACKED'),
        ),
      ),
    );
    const rows = await Array.fromAsync(appended.scan());
    assert.deepEqual(
      rows.sort((a, b) => a.id - b.id),
      input,
    );
    const where = { op: 'lt', column: 'wrap', value: 0 };
    const wrapped = await Array.fromAsync(appended.scan({ where }));
    assert.deepEqual(
      wrapped.sort((a, b) => a.id - b.id),
      input.filter((row) => row.wrap < 0),
    );
  },
);

test('keeps packed integer columns when row properties change order', async (
  t) => {
  const dir = await mkdtemp(join(tmpdir(), 'iceberg-packed-parquet-order-'));
  t.after(() => rm(dir, { recursive: true, force: true }));
  for (const names of [
    ['id', 'amount'],
    ['id', 'amount', 'region'],
  ]) {
    const schema = {
      type: 'struct',
      'schema-id': 0,
      fields: names.map((name, index) => ({
        id: index + 1,
        name,
        type: 'int',
        required: true,
      })),
    };
    const expected = Array.from({ length: 1024 }, (_, id) =>
      Object.fromEntries(
        names.map((name, index) => [
          name,
          id ? id * (index + 1) : -2_147_483_648,
        ]),
      ),
    );
    const first = names.toReversed();
    const rotated = names.slice(1).concat(names[0]);
    const input = expected.map((row, index) =>
      Object.fromEntries(
        [first, names, rotated][index % 3].map((name) => [name, row[name]]),
      ),
    );
    const batch = FlatParquetRows.forSchema(schema, input.length);
    batch.push(input[0], false);
    const run = batch.appendArray(
      input,
      1,
      input.length + 1,
      1024 * 1024,
      () => true,
    );
    assert.equal(run.next, input.length);
    for (const { field, data } of batch.physicalColumns()) {
      assert.ok(data instanceof Int32Array);
      assert.deepEqual(
        [...data],
        expected.map((row) => row[field.name]),
      );
    }

    const calls = [];
    const index = 60;
    const row = input[index];
    Object.defineProperty(row, 'amount', {
      configurable: true,
      get() {
        calls.push('amount');
        return expected[index].amount;
      },
    });
    Object.defineProperty(row, 'id', {
      configurable: true,
      get() {
        calls.push('id');
        return calls.at(-2) === 'amount' ? expected[index].id : -1;
      },
    });
    const table = await LocalTable.create(
      join(dir, String(names.length)),
      schema,
    );
    const written = await table.append(input);
    assert.deepEqual(calls, ['amount', 'id']);
    assert.deepEqual(await Array.fromAsync(written.scan()), expected);

    calls.length = 0;
    Object.defineProperty(row, 'amount', {
      configurable: true,
      get() {
        calls.push('amount');
        delete row.id;
        return expected[index].amount;
      },
    });
    await assert.rejects(written.append(input), /Missing required field id/);
    assert.deepEqual(calls, ['amount']);
    const reopened = await LocalTable.open(written.directory);
    assert.deepEqual(await Array.fromAsync(reopened.scan()), expected);
  }
});

test(
  'applies Parquet page, dictionary and row-group size overrides to equality deletes',
  async (t) => {
    const input = Array.from({ length: 32 }, (_, i) =>
      row(i, (i % 2 ? 'v' : 'w').repeat(160)),
    );
    let table = await local(t, {
      formatVersion: 2,
      properties: {
        'write.parquet.compression-codec': 'uncompressed',
        'write.parquet.page-size-bytes': '4096',
        'write.parquet.dict-size-bytes': '4096',
        'write.delete.parquet.row-group-size-bytes': '1100',
        'write.delete.parquet.page-size-bytes': '320',
        'write.delete.parquet.dict-size-bytes': '64',
      },
    });
    table = await table.append(input);
    const [{ file: original }] = await table.planFiles();
    const initialGroups = parquetMetadata(
      await localFileIO.read(original.path),
    ).row_groups;
    assert.equal(initialGroups.length, 1);
    assert.ok(
      initialGroups[0].columns[1].meta_data.dictionary_page_offset > 0n,
    );
    assert.equal(
      initialGroups[0].columns[1].meta_data.encoding_stats.find(
        (page) => page.page_type === 'DATA_PAGE_V2',
      ).count,
      1,
    );

    table = await table.deleteEqual(
      ['message'],
      input
        .filter((value) => value.id % 2n === 1n)
        .map(({ message }) => ({ message })),
      { format: 'parquet' },
    );
    const [
      {
        deletes: [{ file }],
      },
    ] = await table.planFiles();
    const deleteGroups = parquetMetadata(
      await localFileIO.read(file.path),
    ).row_groups;
    assert.ok(deleteGroups.length > 1);
    assert.equal(file.splitOffsets.length, deleteGroups.length);
    for (const group of deleteGroups) {
      assert.ok(group.total_byte_size <= 1100n);
      assert.equal(
        group.columns[0].meta_data.dictionary_page_offset,
        undefined,
      );
      const pages = group.columns[0].meta_data.encoding_stats.find(
        (page) => page.page_type === 'DATA_PAGE_V2',
      ).count;
      assert.ok(group.num_rows === 1n || pages > 1);
    }
    assert.deepEqual(
      await Array.fromAsync(table.scan()),
      input.filter((value) => value.id % 2n === 0n),
    );

    assert.throws(
      () =>
        encodeParquet(schema, input, {
          'write.parquet.row-group-size-bytes': '0',
        }),
      /row-group-size-bytes/,
    );
    assert.throws(
      () =>
        encodeParquet(schema, input, {
          'write.parquet.page-size-bytes': '2147483648',
        }),
      /page-size-bytes/,
    );
    assert.throws(
      () =>
        encodeParquet(
          schema,
          input,
          { 'write.delete.parquet.dict-size-bytes': '-1' },
          true,
        ),
      /dict-size-bytes/,
    );
  },
);

for (const format of ['avro', 'parquet']) {
  test(`rolls ${format} files by compressed size within sorted partitions`,
    async (t) => {
    const target = 8192;
    const codecProperty = `write.${format}.compression-codec`;
    const partitionSpec = {
      'spec-id': 0,
      fields: [
        {
          'source-id': 1,
          'field-id': 1000,
          name: 'bucket',
          transform: 'bucket[2]',
        },
      ],
    };
    const table = await local(t, {
      formatVersion: 3,
      partitionSpec,
      properties: {
        'write.target-file-size-bytes': String(target),
        [codecProperty]: 'uncompressed',
      },
    });
    const ordered = await table.updateSortOrder([
      {
        'source-id': 1,
        transform: 'identity',
        direction: 'desc',
        'null-order': 'nulls-last',
      },
    ]);
    const input = Array.from({ length: 40 }, (_, i) =>
      row(i, String(i).padStart(3, '0') + 'abcd'.repeat(230)),
    );
    const written = await ordered.append(input, { format });
    const tasks = await written.planFiles();
    assert.ok(tasks.length > 2);
    assert.ok(tasks.some(({ file }) => file.recordCount > 1n));
    const rowsWithLineage = await Array.fromAsync(
      written.scan({ lineage: true }),
    );
    const rowIds = new Map(
      rowsWithLineage.map((value) => [value.id, value._row_id]),
    );
    for (const { file } of tasks) {
      const bytes = await localFileIO.read(file.path);
      assert.equal(BigInt(bytes.length), file.fileSize);
      assert.ok(bytes.length <= target);
      assert.equal(file.sortOrderId, 1);
      const batch =
        format === 'avro'
          ? [...decodeRows(decodeAvro(bytes), schema)]
          : await decodeParquet(bytes, schema);
      assert.deepEqual(batch, sorted([...batch]).reverse());
      assert.ok(
        batch.every(
          (value) =>
            applyTransform('bucket[2]', 'long', value.id) ===
            file.partition.bucket,
        ),
      );
      assert.equal(file.recordCount, BigInt(batch.length));
      assert.equal(file.valueCounts.get(1), file.recordCount);
      assert.equal(
        Buffer.from(file.lowerBounds.get(1)).readBigInt64LE(),
        batch.at(-1).id,
      );
      assert.equal(
        Buffer.from(file.upperBounds.get(1)).readBigInt64LE(),
        batch[0].id,
      );
      assert.equal(rowIds.get(batch[0].id), file.firstRowId);
      assert.equal(
        rowIds.get(batch.at(-1).id),
        file.firstRowId + file.recordCount - 1n,
      );
      if (format === 'parquet') {
        assert.equal(
          file.splitOffsets.length,
          parquetMetadata(bytes).row_groups.length,
        );
        assert.ok(
          file.splitOffsets.every(
            (offset) => offset >= 4n && offset < file.fileSize,
          ),
        );
      }
    }
    assert.deepEqual(
      sorted(rowsWithLineage.map(({ id, message }) => ({ id, message }))),
      input,
    );
    const compacted = await written.compact({
      selection: { rewriteAll: true },
      format,
    });
    assert.ok(
      (await compacted.planFiles()).every(
        ({ file }) => file.fileSize <= BigInt(target),
      ),
    );
    assert.deepEqual(
      sorted(await Array.fromAsync(compacted.scan({ lineage: true }))),
      sorted(rowsWithLineage),
    );

    const compressed = await compacted.updateProperties({
      [codecProperty]: 'gzip',
    });
    const rolled = await compressed.append(input, { format });
    const latest = await rolled.planAppendFiles({
      fromSnapshotExclusive: compressed.metadata['current-snapshot-id'],
    });
    assert.equal(latest.length, 2);
    assert.ok(latest.every(({ file }) => file.fileSize <= BigInt(target)));
    const capped = await rolled.append(input.slice(0, 8), {
      format,
      maxRowsPerFile: 1,
    });
    assert.equal(
      (
        await capped.planAppendFiles({
          fromSnapshotExclusive: rolled.metadata['current-snapshot-id'],
        })
      ).length,
      8,
    );
    const oversized = await capped.updateProperties({
      [codecProperty]: 'uncompressed',
    });
    const final = await oversized.append([row(100, 'abcd'.repeat(5000))], {
      format,
    });
    const [single] = await final.planAppendFiles({
      fromSnapshotExclusive: oversized.metadata['current-snapshot-id'],
    });
    assert.equal(single.file.recordCount, 1n);
    assert.ok(single.file.fileSize > BigInt(target));

    const paths = await storedDataFiles(final);
    await assert.rejects(
      final.append(
        (async function* () {
          yield* input;
          throw new Error('input interrupted');
        })(),
        { format, maxRowsPerFile: input.length },
      ),
      /input interrupted/,
    );
    assert.deepEqual(await storedDataFiles(final), paths);
    assert.equal(
      (await final.refresh()).metadataLocation,
      final.metadataLocation,
    );
  });
}

test(
  'rolls equality and v2 position delete files against their own target',
  async (t) => {
    const target = 2048n;
    let table = await local(t, {
      formatVersion: 2,
      properties: {
        'write.target-file-size-bytes': '9223372036854775807',
        'write.delete.target-file-size-bytes': String(target),
        'write.delete.avro.compression-codec': 'uncompressed',
        'write.delete.parquet.compression-codec': 'uncompressed',
      },
    });
    const input = Array.from({ length: 64 }, (_, i) =>
      row(i, String(i).padStart(3, '0') + 'abcd'.repeat(110)),
    );
    table = await table.append(input);
    const [data, ...rest] = await table.planFiles();
    assert.equal(rest.length, 0);
    const positions = input
      .slice(0, 50)
      .reverse()
      .map(({ id }) => ({ path: data.file.path, position: id }));
    table = await table.deletePositions(positions, { format: 'avro' });
    const [afterPosition] = await table.planFiles();
    assert.ok(afterPosition.deletes.length > 1);
    const actualPositions = [];
    for (const { file } of afterPosition.deletes) {
      const bytes = await localFileIO.read(file.path);
      assert.equal(file.fileSize, BigInt(bytes.length));
      assert.ok(file.fileSize <= target);
      const batch = [...decodeAvro(bytes).records];
      assert.equal(file.recordCount, BigInt(batch.length));
      assert.ok(batch.every((row) => row.file_path === data.file.path));
      assert.deepEqual(
        batch.map(({ pos }) => pos),
        batch.map(({ pos }) => pos).sort((a, b) => Number(a - b)),
      );
      actualPositions.push(...batch.map(({ pos }) => pos));
    }
    assert.deepEqual(
      actualPositions.sort((a, b) => Number(a - b)),
      input.slice(0, 50).map(({ id }) => id),
    );
    for (const [format, start] of [
      ['avro', 50],
      ['parquet', 56],
    ]) {
      const keys = input
        .slice(start, start + 6)
        .map(({ message }) => ({ message }));
      table = await table.deleteEqual(['message'], keys, { format });
      const [task] = await table.planFiles();
      const deletes = task.deletes.filter(
        ({ snapshotId }) =>
          snapshotId === table.metadata['current-snapshot-id'],
      );
      assert.ok(deletes.length > 1);
      assert.equal(
        deletes.reduce((sum, { file }) => sum + file.recordCount, 0n),
        6n,
      );
      for (const { file } of deletes) {
        assert.deepEqual(file.equalityIds, [2]);
        assert.equal(
          file.fileSize,
          BigInt((await localFileIO.read(file.path)).length),
        );
        assert.ok(file.fileSize <= target || file.recordCount === 1n);
      }
    }
    assert.deepEqual(await Array.fromAsync(table.scan()), input.slice(62));
    table = await table.append([row(100, input[51].message)]);
    assert.deepEqual(sorted(await Array.fromAsync(table.scan())), [
      ...input.slice(62),
      row(100, input[51].message),
    ]);
  },
);

async function positionDeleteManifestFiles(table) {
  const metadata = table.metadata;
  const manifests = await loadSnapshotManifests(
    localFileIO,
    selectSnapshot(metadata),
    metadata,
  );
  const files = new Map();
  for (const manifest of manifests.filter((item) => item.content === 1)) {
    const spec = metadata['partition-specs'].find(
      (item) => item['spec-id'] === manifest.partitionSpecId,
    );
    for (const { status, file } of readManifest(
      await localFileIO.read(manifest.path),
      manifest,
      spec,
    )) {
      if (
        status !== EntryStatus.Deleted &&
        file.content === FileContent.PositionDeletes
      ) {
        files.set(file.path, file);
      }
    }
  }
  return files;
}

test(
  'selects delete formats for v2 writes and migrates positional deletes on upgrade',
  async (t) => {
    const input = Array.from({ length: 48 }, (_, i) => row(i));
    let table = await local(t, {
      formatVersion: 2,
      properties: {
        'write.format.default': 'avro',
        'write.delete.format.default': 'PARQUET',
        'write.delete.parquet.compression-codec': 'gzip',
        'write.delete.parquet.row-group-size-bytes': '180',
        'write.metadata.metrics.default': 'none',
        'write.delete.mode': 'merge-on-read',
      },
    });
    table = await table.append(input);
    const [{ file: source }] = await table.planFiles();
    assert.equal(source.format, 'AVRO');
    const positions = Array.from({ length: 32 }, (_, i) => ({
      path: source.path,
      position: 31 - i,
    }));
    table = await table.deletePositions([...positions, positions[0]]);
    const [
      {
        deletes: [{ file }],
      },
    ] = await table.planFiles();
    assert.equal(file.format, 'PARQUET');
    assert.equal(file.referencedDataFile, source.path);
    assert.equal(file.recordCount, 32n);
    const bytes = await localFileIO.read(file.path);
    const groups = parquetMetadata(bytes).row_groups;
    assert.ok(groups.length > 1);
    assert.equal(file.splitOffsets.length, groups.length);
    assert.ok(
      groups.every((group) =>
        group.columns.every((column) => column.meta_data.codec === 'GZIP'),
      ),
    );
    const stored = (await positionDeleteManifestFiles(table)).get(file.path);
    for (const [field, expected] of [
      ['lowerBounds', 0n],
      ['upperBounds', 31n],
    ]) {
      assert.equal(
        Buffer.from(stored[field].get(2147483546)).toString(),
        source.path,
      );
      assert.equal(
        Buffer.from(stored[field].get(2147483545)).readBigInt64LE(),
        expected,
      );
    }
    assert.ok(stored.columnSizes.get(2147483546) > 0n);
    assert.equal(stored.valueCounts, null);
    assert.deepEqual(
      await decodeParquet(bytes, positionSchema),
      positions.toReversed().map(({ path, position }) => ({
        file_path: path,
        pos: BigInt(position),
      })),
    );
    const summary = table.metadata.snapshots.at(-1).summary;
    assert.equal(summary['added-position-delete-files'], '1');
    assert.equal(summary['added-position-deletes'], '32');
    assert.equal(summary['added-files-size'], String(file.fileSize));

    table = await table.deleteWhere(
      { op: 'eq', column: 'id', value: 32n },
      { format: 'avro' },
    );
    const latestDeletes = async () =>
      (await table.planFiles())[0].deletes
        .filter(
          ({ snapshotId }) =>
            snapshotId === table.metadata['current-snapshot-id'],
        )
        .map(({ file }) => file.format);
    assert.deepEqual(await latestDeletes(), ['AVRO']);
    table = await table.deleteEqual(['id'], [{ id: 33n }]);
    assert.deepEqual(await latestDeletes(), ['PARQUET']);
    table = await table.updateProperties({}, ['write.delete.format.default']);
    table = await table.deleteEqual(['id'], [{ id: 34n }]);
    assert.deepEqual(await latestDeletes(), ['AVRO']);
    table = await table.updateProperties({ 'write.format.default': 'orc' });
    table = await table.deleteEqual(['id'], [{ id: 35n }]);
    assert.deepEqual(await latestDeletes(), ['ORC']);
    table = await table.updateProperties({
      'write.delete.format.default': 'orc',
    });
    table = await table.deletePositions([{ path: source.path, position: 35 }]);
    assert.deepEqual(await latestDeletes(), ['ORC']);

    table = await table.upgrade(3);
    await assert.rejects(
      table.deletePositions([{ path: source.path, position: 36 }], {
        format: 'avro',
      }),
      /Puffin/,
    );
    table = await table.deletePositions([{ path: source.path, position: 36 }]);
    assert.deepEqual(await latestDeletes(), ['PUFFIN']);
    assert.equal(
      table.metadata.snapshots.at(-1).summary['removed-position-delete-files'],
      '3',
    );
    assert.deepEqual(await Array.fromAsync(table.scan()), input.slice(37));
  },
);

test(
  'groups v2 position deletes by spec and partition with file granularity as an override',
  async (t) => {
    const field = {
      'source-id': 2,
      'field-id': 1000,
      name: 'part',
      transform: 'identity',
    };
    let table = await local(t, {
      formatVersion: 2,
      partitionSpec: { 'spec-id': 0, fields: [field] },
    });
    const append = async (id, message) => {
      table = await table.append([
        row(id, message),
        row(id + 1, message),
        row(id + 2, message),
      ]);
      const [task] = await table.planFiles({
        where: { op: 'eq', column: 'id', value: BigInt(id) },
      });
      return task;
    };
    const first = await append(1, 'a');
    const second = await append(4, 'a');
    const other = await append(7, 'b');
    table = await table.updatePartitionSpec([
      { ...field, name: 'region', 'field-id': 1001 },
    ]);
    const evolved = await append(10, 'a');
    assert.notEqual(evolved.specId, first.specId);
    const position = ({ file }, position) => ({ path: file.path, position });
    table = await table.deletePositions([
      position(second, 2),
      position(first, 2),
      position(other, 0),
      position(evolved, 0),
      position(first, 0),
      position(second, 0),
      position(first, 2),
    ]);
    const sharedSnapshot = table.metadata['current-snapshot-id'];
    const tasks = new Map(
      (await table.planFiles()).map((task) => [task.file.path, task]),
    );
    const [shared] = tasks.get(first.file.path).deletes;
    assert.equal(
      tasks.get(second.file.path).deletes[0].file.path,
      shared.file.path,
    );
    assert.equal(shared.specId, first.specId);
    assert.equal(shared.file.partition.part, 'a');
    assert.equal(shared.file.recordCount, 4n);
    assert.equal(shared.file.referencedDataFile, null);
    assert.equal(shared.file.lowerBounds, null);
    assert.equal(shared.file.upperBounds, null);
    assert.equal(shared.file.valueCounts, null);
    assert.ok(shared.file.columnSizes.get(2147483546) > 0n);
    assert.ok(shared.file.splitOffsets.length);
    const expectedPaths = [first.file.path, second.file.path].sort();
    assert.deepEqual(
      await decodeParquet(
        await localFileIO.read(shared.file.path),
        positionSchema,
      ),
      expectedPaths.flatMap((filePath) => [
        { file_path: filePath, pos: 0n },
        { file_path: filePath, pos: 2n },
      ]),
    );
    for (const original of [other, evolved]) {
      const [deletion] = tasks.get(original.file.path).deletes;
      assert.equal(deletion.specId, original.specId);
      assert.equal(deletion.file.referencedDataFile, original.file.path);
      assert.notEqual(deletion.file.path, shared.file.path);
    }
    assert.equal(
      table.metadata.snapshots.at(-1).summary['added-position-delete-files'],
      '3',
    );

    table = await table.updateProperties({
      'write.delete.granularity': 'FILE',
    });
    table = await table.deletePositions([
      position(first, 1),
      position(second, 1),
    ]);
    assert.equal(
      table.metadata.snapshots.at(-1).summary['added-position-delete-files'],
      '2',
    );
    const combined = new Map(
      (await table.planFiles()).map((task) => [task.file.path, task]),
    );
    for (const original of [first, second]) {
      const deletes = combined
        .get(original.file.path)
        .deletes.map(({ file }) => [file.path, file.referencedDataFile]);
      assert.equal(deletes[0][1], original.file.path);
      assert.deepEqual(deletes.slice(1), [[shared.file.path, null]]);
    }
    const expected = [row(8, 'b'), row(9, 'b'), row(11, 'a'), row(12, 'a')];
    assert.deepEqual(sorted(await Array.fromAsync(table.scan())), expected);
    assert.deepEqual(
      sorted(await Array.fromAsync(table.scan({ snapshotId: sharedSnapshot }))),
      [row(2, 'a'), row(5, 'a'), ...expected],
    );
    const invalid = await table.updateProperties({
      'write.delete.granularity': 'other',
    });
    const files = await storedDataFiles(invalid);
    await assert.rejects(
      invalid.deletePositions([position(evolved, 1)]),
      /Unknown delete granularity/,
    );
    assert.deepEqual(await storedDataFiles(invalid), files);
  },
);

test(
  'keeps shared position deletes through selective rewrites and retires them after migration',
  async (t) => {
    let table = await local(t, {
      formatVersion: 2,
      properties: {
        'write.delete.granularity': 'partition',
        'write.update.mode': 'merge-on-read',
      },
    });
    table = await table.append(
      [row(1), row(2), row(3), row(4), row(5), row(6)],
      {
        maxRowsPerFile: 3,
      },
    );
    const [first, second] = await table.planFiles();
    const position = ({ file }, position) => ({ path: file.path, position });
    table = await table.deletePositions([
      position(first, 0),
      position(second, 0),
    ]);
    const snapshotId = table.metadata['current-snapshot-id'];
    const [shared] = (await table.planFiles())[0].deletes;
    const activeDeletes = async (ref = 'main') => {
      const manifests = await loadSnapshotManifests(
        localFileIO,
        selectSnapshot(table.metadata, { ref }),
      );
      const files = [];
      for (const manifest of manifests.filter((value) => value.content === 1)) {
        const entries = readManifest(
          await localFileIO.read(manifest.path),
          manifest,
          { 'spec-id': 0, fields: [] },
        );
        files.push(
          ...[...entries]
            .filter((entry) => entry.status !== EntryStatus.Deleted)
            .map((entry) => entry.file),
        );
      }
      return files;
    };
    table = await table.setRef('compact', snapshotId);
    table = await table.compact({
      branch: 'compact',
      paths: [first.file.path],
    });
    assert.deepEqual(
      (await activeDeletes('compact')).map((file) => file.path),
      [shared.file.path],
    );
    assert.deepEqual(
      sorted(await Array.fromAsync(table.scan({ ref: 'compact' }))),
      [2, 3, 5, 6].map((id) => row(id)),
    );
    table = await table.removeFiles([second.file.path], { branch: 'compact' });
    assert.deepEqual(await activeDeletes('compact'), []);

    table = await table.upgrade(3);
    table = await table.setRef('migrate', snapshotId);
    table = await table.deletePositions([position(first, 1)], {
      branch: 'migrate',
    });
    assert.ok(
      (await activeDeletes('migrate')).some(
        (file) => file.path === shared.file.path,
      ),
    );
    assert.deepEqual(
      sorted(await Array.fromAsync(table.scan({ ref: 'migrate' }))),
      [3, 5, 6].map((id) => row(id)),
    );
    table = await table.updateWhere(
      { op: 'eq', column: 'id', value: 5n },
      { message: 'updated' },
      { branch: 'migrate' },
    );
    const migrated = await activeDeletes('migrate');
    assert.deepEqual(
      migrated.map((file) => [file.format, file.recordCount]),
      [
        ['PUFFIN', 2n],
        ['PUFFIN', 2n],
      ],
    );
    const current = selectSnapshot(table.metadata, { ref: 'migrate' });
    assert.equal(current.summary['removed-position-delete-files'], '1');
    assert.deepEqual(
      sorted(await Array.fromAsync(table.scan({ ref: 'migrate' }))),
      [row(3), row(5, 'updated'), row(6)],
    );
    assert.deepEqual(
      sorted(await Array.fromAsync(table.scan())),
      [2, 3, 5, 6].map((id) => row(id)),
    );
    assert.deepEqual(
      (await activeDeletes()).map((file) => file.path),
      [shared.file.path],
    );
  },
);

test(
  'retains deletion vectors for surviving data files during selective compaction',
  async (t) => {
    let table = await local(t, { formatVersion: 3 });
    table = await table.append(
      [row(1), row(2), row(3), row(4), row(5), row(6)],
      { maxRowsPerFile: 3 },
    );
    const [first, second] = await table.planFiles();
    table = await table.deletePositions([
      { path: first.file.path, position: 0n },
      { path: second.file.path, position: 0n },
    ]);
    const before = new Map(
      (await table.planFiles()).map((task) => [task.file.path, task]),
    );
    const firstVector = before.get(first.file.path).deletes[0].file;
    const secondVector = before.get(second.file.path).deletes[0].file;
    assert.equal(firstVector.path, secondVector.path);
    assert.notEqual(firstVector.contentOffset, secondVector.contentOffset);

    table = await table.compact({ paths: [first.file.path] });
    const after = new Map(
      (await table.planFiles()).map((task) => [task.file.path, task]),
    );
    assert.equal(after.has(first.file.path), false);
    assert.ok(after.has(second.file.path));
    assert.deepEqual(
      after.get(second.file.path).deletes.map(({ file }) => [
        file.path,
        file.contentOffset,
      ]),
      [[secondVector.path, secondVector.contentOffset]],
    );
    const deletes = await Array.fromAsync(table.scanMetadata('delete_files'));
    assert.equal(deletes.length, 1);
    assert.equal(deletes[0].content_offset, secondVector.contentOffset);
    assert.deepEqual(sorted(await Array.fromAsync(table.scan())), [
      row(2),
      row(3),
      row(5),
      row(6),
    ]);
  },
);

test(
  'rolls partition position deletes with scope matching each emitted file',
  async (t) => {
    const target = 1300n;
    let table = await local(t, {
      formatVersion: 2,
      properties: {
        'write.delete.granularity': 'partition',
        'write.delete.target-file-size-bytes': String(target),
        'write.delete.avro.compression-codec': 'uncompressed',
      },
    });
    table = await table.append(
      Array.from({ length: 64 }, (_, i) => row(i)),
      { maxRowsPerFile: 32 },
    );
    const [first, second] = await table.planFiles();
    const input = [second, first].flatMap(({ file }) =>
      Array.from({ length: 21 }, (_, i) => ({
        path: file.path,
        position: 20 - i,
      })),
    );
    table = await table.deletePositions(input, { format: 'avro' });
    const files = await positionDeleteManifestFiles(table);
    assert.ok(files.size > 2);
    const records = [];
    for (const file of files.values()) {
      const bytes = await localFileIO.read(file.path);
      const rows = [...decodeAvro(bytes).records];
      const paths = [...new Set(rows.map((value) => value.file_path))];
      assert.equal(
        file.referencedDataFile,
        paths.length === 1 ? paths[0] : null,
      );
      assert.equal(file.lowerBounds !== null, paths.length === 1);
      assert.equal(file.fileSize, BigInt(bytes.length));
      assert.ok(file.fileSize <= target);
      for (const path of paths) {
        const positions = rows
          .filter((value) => value.file_path === path)
          .map((value) => value.pos);
        assert.deepEqual(
          positions,
          positions.toSorted((a, b) => Number(a - b)),
        );
      }
      records.push(...rows.map((row) => `${row.file_path}:${row.pos}`));
    }
    assert.deepEqual(
      records.sort(),
      input.map(({ path, position }) => `${path}:${position}`).sort(),
    );
    assert.equal((await Array.fromAsync(table.scan())).length, 22);
  },
);

test(
  'writes partitioned rows and deletes under the configured data path',
  async (t) => {
    const root = await mkdtemp(join(tmpdir(), 'iceberg-data-location-'));
    t.after(() => rm(root, { recursive: true, force: true }));
    const directory = join(root, 'table');
    const storage = join(root, 'data storage %');
    const spec = {
      'spec-id': 0,
      fields: [
        {
          'source-id': 2,
          'field-id': 1000,
          name: 'region/name',
          transform: 'identity',
        },
      ],
    };
    let table = await LocalTable.create(directory, schema, {
      formatVersion: 2,
      partitionSpec: spec,
      properties: {
        'write.data.path': localFileLocation(storage),
      },
    });
    const message = 'a/b +% 雪';
    const folder = 'region%2Fname=a%2Fb+%2B%25+%E9%9B%AA';
    table = await table.append([
      row(1, message),
      row(2, message),
      row(3, 'x'.repeat(400)),
    ]);
    const tasks = await table.planFiles();
    const [partition] = tasks.filter(
      ({ file }) => file.partition['region/name'] === message,
    );
    assert.ok(partition.file.path.startsWith(`file:${storage}/${folder}/`));
    assert.ok(
      tasks
        .find(({ file }) => file.recordCount === 1n)
        .file.path.startsWith(`file:${storage}/`),
    );
    assert.equal(
      (await readdir(storage, { withFileTypes: true })).filter((entry) =>
        entry.isFile(),
      ).length,
      1,
    );
    table = await table.deletePositions([
      { path: partition.file.path, position: 0 },
    ]);
    table = await table.deleteEqual(['id'], [row(2, message)], {
      partitionSpec: 'current',
    });
    const [affected] = (await table.planFiles()).filter(
      ({ file }) => file.path === partition.file.path,
    );
    assert.deepEqual(
      affected.deletes.map(({ file }) => file.path.split('/').at(-2)),
      [folder, folder],
    );
    assert.deepEqual((await readdir(join(storage, folder))).length, 3);
    const expected = [row(3, 'x'.repeat(400))];
    assert.deepEqual(
      await Array.fromAsync((await LocalTable.open(directory)).scan()),
      expected,
    );

    const second = join(root, 'second');
    table = await table.updateProperties({ 'write.data.path': second });
    const compacted = await table.compact({ selection: { rewriteAll: true } });
    assert.ok(
      (await compacted.planFiles()).every(({ file }) =>
        file.path.startsWith(pathToFileURL(second).href + '/'),
      ),
    );
    assert.deepEqual(await Array.fromAsync(compacted.scan()), expected);

    let staged;
    await assert.rejects(
      compacted.transaction(async (tx) => {
        await tx.table.append([row(4, message)]);
        const task = (await tx.table.planFiles()).find(({ file }) =>
          file.path.includes(folder),
        );
        staged = task.file.path;
        assert.ok((await localFileIO.read(staged)).length);
        throw new Error('rollback staged paths');
      }),
      /rollback staged paths/,
    );
    assert.ok(staged);
    await assert.rejects(localFileIO.read(staged), { code: 'ENOENT' });
  },
);

test(
  'resolves relative table write paths and keeps standalone metadata discoverable',
  async (t) => {
    const directory = await mkdtemp(join(tmpdir(), 'iceberg-relative-write-'));
    t.after(() => rm(directory, { recursive: true, force: true }));
    const dataRoot =
      pathToFileURL(join(directory, 'custom', 'data')).href + '/';
    const metadataRoot = localFileLocation(
      join(directory, 'custom', 'metadata%20files'),
    ) + '/';
    let table = await LocalTable.create(directory, schema, {
      formatVersion: 2,
      properties: {
        'write.data.path': 'custom/data',
        'write.metadata.path': 'custom/metadata%20files',
      },
    });
    table = await table.append([row(1, 'west'), row(2, 'east')]);
    const [{ file }] = await table.planFiles();
    assert.ok(file.path.startsWith(dataRoot));
    table = await table.deletePositions([{ path: file.path, position: 0 }]);
    table = await table.writeTableStatistics([
      { type: 'fixture', fields: [1], data: Buffer.from('stats') },
    ]);
    const reopened = await LocalTable.open(directory);
    assert.equal(reopened.metadataLocation, table.metadataLocation);
    assert.ok(
      reopened.metadataLocation.startsWith(
        pathToFileURL(join(directory, 'metadata')).href + '/',
      ),
    );
    assert.deepEqual(await Array.fromAsync(reopened.scan()), [row(2, 'east')]);
    for (const snapshot of reopened.metadata.snapshots) {
      const list = snapshot['manifest-list'];
      assert.ok(list.startsWith(metadataRoot));
      for (const descriptor of readManifestList(await localFileIO.read(list))) {
        assert.ok(descriptor.path.startsWith(metadataRoot));
      }
    }
    const [task] = await reopened.planFiles();
    assert.ok(task.deletes[0].file.path.startsWith(dataRoot));
    assert.ok(
      reopened.metadata.statistics[0]['statistics-path'].startsWith(
        metadataRoot,
      ),
    );
    assert.deepEqual(
      (await reopened.removeOrphanFiles({ location: dataRoot, inventory: [] }))
        .candidates,
      [],
    );
  },
);

test(
  'hashes object-storage locations for data and shared deletion vectors',
  async (t) => {
    const table = await local(t, {
      formatVersion: 3,
      properties: {
        'write.object-storage.enabled': 'TRUE',
        'write.object-storage.partitioned-paths': 'false',
      },
      partitionSpec: {
        'spec-id': 0,
        fields: [
          {
            'source-id': 2,
            'field-id': 1000,
            name: 'region',
            transform: 'identity',
          },
        ],
      },
    });
    const appended = await table.append([
      row(1, 'a'),
      row(2, 'b'),
      row(3, 'b'),
    ]);
    const tasks = await appended.planFiles();
    const dataPath =
      /\/data\/[01]{4}\/[01]{4}\/[01]{4}\/[01]{8}-[\da-f-]+\.parquet$/;
    assert.ok(tasks.every(({ file }) => dataPath.test(file.path)));
    const removed = await appended.deletePositions(
      tasks.map(({ file }) => ({ path: file.path, position: 0 })),
    );
    const vectors = (await removed.planFiles())
      .flatMap((task) => task.deletes)
      .map(({ file }) => file);
    assert.equal(vectors.length, 2);
    assert.equal(vectors[0].path, vectors[1].path);
    assert.notEqual(vectors[0].contentOffset, vectors[1].contentOffset);
    assert.match(
      vectors[0].path,
      /\/data\/[01]{4}\/[01]{4}\/[01]{4}\/[01]{8}-[\da-f-]+\.puffin$/,
    );
    assert.deepEqual(await Array.fromAsync(removed.scan()), [row(3, 'b')]);
  },
);

test('formats typed partition directory values as Java does', () => {
  assert.equal(partitionValueString('int', 'month', -13), '1968-12');
  assert.equal(partitionValueString('int', 'hour', -1), '1969-12-31-23');
  assert.equal(
    partitionValueString('time', 'identity', 12_000_100n),
    '00:00:12.000100',
  );
  assert.equal(
    partitionValueString('timestamptz_ns', 'identity', -1n),
    '1969-12-31T23:59:59.999999999+00:00',
  );
  assert.equal(
    partitionValueString('decimal(10,7)', 'identity', '-0.0000001'),
    '-1E-7',
  );
  assert.equal(
    partitionValueString('binary', 'identity', Uint8Array.of(255)),
    '/w==',
  );
  assert.equal(
    partitionValueString('float', 'identity', -383026.125),
    '-383026.12',
  );
  assert.equal(
    partitionValueString('float', 'identity', Math.fround(0.1)),
    '0.1',
  );
});

test(
  'uses Java-style delete compression overrides and inherits data settings when unset',
  async (t) => {
    let table = await local(t, {
      formatVersion: 2,
      properties: {
        'write.delete.format.default': 'avro',
        'write.avro.compression-codec': 'zstd',
        'write.delete.avro.compression-codec': 'snappy',
        'write.parquet.compression-codec': 'gzip',
        'write.delete.parquet.compression-codec': 'zstd',
      },
    });
    table = await table.append(
      [1, 2, 3, 4, 5].map((id) => row(id)),
      { format: 'avro' },
    );
    const [task] = await table.planFiles();
    table = await table.deletePositions([
      { path: task.file.path, position: 0n },
    ]);
    table = await table.deleteEqual(['id'], [{ id: 2n }], { format: 'avro' });
    table = await table.deleteEqual(['id'], [{ id: 3n }], {
      format: 'parquet',
    });
    table = await table.updateProperties({}, [
      'write.delete.avro.compression-codec',
      'write.delete.parquet.compression-codec',
    ]);
    table = await table.deleteEqual(['id'], [{ id: 4n }], { format: 'avro' });
    const [updated] = await table.planFiles();
    const files = [
      updated.file,
      ...updated.deletes.map((deleteTask) => deleteTask.file),
    ];
    const actual = await Promise.all(
      files.map(async (file) => {
        const bytes = await localFileIO.read(file.path);
        return file.format === 'AVRO'
          ? decodeAvro(bytes).metadata['avro.codec'].toString()
          : parquetMetadata(bytes).row_groups[0].columns[0].meta_data.codec;
      }),
    );
    assert.deepEqual(actual.sort(), [
      'ZSTD',
      'snappy',
      'snappy',
      'zstandard',
      'zstandard',
    ]);
    assert.deepEqual(await Array.fromAsync(table.scan()), [row(5)]);
    table = await table.compact({ selection: { rewriteAll: true } });
    const [compacted] = await table.planFiles();
    assert.equal(
      parquetMetadata(await localFileIO.read(compacted.file.path)).row_groups[0]
        .columns[0].meta_data.codec,
      'GZIP',
    );
    table = await table.updateProperties({
      'write.parquet.compression-level': '10',
    });
    const before = await readdir(join(table.directory, 'data'));
    await assert.rejects(table.append([row(6)]), /Invalid compression level/);
    assert.deepEqual(await readdir(join(table.directory, 'data')), before);
    assert.equal(
      (await table.refresh()).metadataLocation,
      table.metadataLocation,
    );
  },
);

test(
  'inherits Parquet leaf codecs into delete files and applies delete-specific overrides',
  async (t) => {
    let table = await local(t, {
      formatVersion: 2,
      properties: {
        'write.parquet.compression-codec': 'zstd',
        'write.parquet.compression-level': '22',
        'write.parquet.compression-codec.column.id': 'gzip',
        'write.parquet.compression-codec.column.message': 'snappy',
        'write.delete.parquet.compression-codec.column.message': 'uncompressed',
        'write.delete.parquet.compression-codec.column.pos': 'lz4_raw',
        'write.parquet.encoding.column.pos': 'plain',
        'write.delete.parquet.encoding.column.pos': 'delta-binary-packed',
      },
    });
    table = await table.append([row(1), row(2), row(3)]);
    const [{ file }] = await table.planFiles();
    table = await table.deletePositions([{ path: file.path, position: 0n }], {
      format: 'parquet',
    });
    table = await table.deleteEqual(['id', 'message'], [row(2)], {
      format: 'parquet',
    });
    const codecs = async (file) =>
      Object.fromEntries(
        parquetMetadata(
          await localFileIO.read(file.path),
        ).row_groups[0].columns.map(({ meta_data: column }) => [
          column.path_in_schema.join('.'),
          column.codec,
        ]),
      );
    assert.deepEqual(await codecs(file), { id: 'GZIP', message: 'SNAPPY' });
    const [{ deletes }] = await table.planFiles();
    const deleteCodecs = await Promise.all(
      deletes.map((deletion) => codecs(deletion.file)),
    );
    assert.deepEqual(
      deleteCodecs.find((columns) => Object.hasOwn(columns, 'pos')),
      { file_path: 'ZSTD', pos: 'LZ4_RAW' },
    );
    assert.deepEqual(
      deleteCodecs.find((columns) => Object.hasOwn(columns, 'id')),
      { id: 'GZIP', message: 'UNCOMPRESSED' },
    );
    const positionFile = deletes.find(
      ({ file }) => file.content === FileContent.PositionDeletes,
    ).file;
    const positionColumn = parquetMetadata(
      await localFileIO.read(positionFile.path),
    ).row_groups[0].columns[1].meta_data;
    assert.ok(positionColumn.encodings.includes('DELTA_BINARY_PACKED'));
    assert.deepEqual(await Array.fromAsync(table.scan()), [row(3)]);
  },
);

test(
  'frames each legacy Parquet LZ4 chunk as an independently decodable Hadoop block',
  () => {
    const input = Buffer.from('compressible data '.repeat(12_000));
    const encoded = encodeHadoopLz4(input);
    let position = 0;
    let blocks = 0;
    const hadoopChunks = [];
    for (let offset = 0; offset < encoded.length;) {
      const uncompressed = encoded.readUInt32BE(offset);
      const compressed = encoded.readUInt32BE(offset + 4);
      const end = offset + 8 + compressed;
      assert.deepEqual(
        lz4Block(encoded.subarray(offset + 8, end), uncompressed),
        input.subarray(position, position + uncompressed),
      );
      position += uncompressed;
      hadoopChunks.push(encoded.subarray(offset + 4, end));
      blocks++;
      offset = end;
    }
    assert.equal(position, input.length);
    assert.ok(blocks > 1);
    const total = Buffer.alloc(4);
    total.writeUInt32BE(input.length);
    assert.deepEqual(
      decodeHadoopLz4(Buffer.concat([total, ...hadoopChunks]), input.length),
      input,
    );
  },
);

test('applies configured Avro deflate levels to the actual data blocks', async (
  t) => {
  let table = await local(t, {
    formatVersion: 3,
    properties: {
      'write.avro.compression-codec': 'gzip',
      'write.avro.compression-level': '0',
    },
  });
  const values = Array.from({ length: 100 }, (_, index) =>
    row(index + 1, 'repeated value '.repeat(200)),
  );
  table = await table.append(values, { format: 'avro' });
  table = await table.updateProperties({ 'write.avro.compression-level': '9' });
  table = await table.append(values, { format: 'avro' });
  const tasks = (await table.planFiles()).sort((a, b) =>
    Number(a.dataSequenceNumber - b.dataSequenceNumber),
  );
  assert.ok(tasks[1].file.fileSize * 10n < tasks[0].file.fileSize);
  assert.equal((await Array.fromAsync(table.scan())).length, 200);
});

test(
  'writes versioned Parquet Variants with their exact bytes at top-level and inside lists',
  async () => {
    const fields = [
      schema.fields[0],
      { id: 2, name: 'payload', type: 'variant', required: false },
      {
        id: 3,
        name: 'items',
        required: false,
        type: {
          type: 'list',
          'element-id': 4,
          'element-required': false,
          element: 'variant',
        },
      },
    ];
    const target = { ...schema, fields };
    const metadata = Uint8Array.of(1, 0, 0);
    const variantNull = { metadata, value: Uint8Array.of(0) };
    const variantLong = {
      metadata,
      value: Uint8Array.of(24, 1, 0, 0, 0, 0, 0, 32, 0),
    };
    const rows = [
      { id: 1n, payload: variantLong, items: [variantNull, null, variantLong] },
      { id: 2n, payload: null, items: [] },
      { id: 3n, payload: variantNull, items: null },
    ];
    const bytes = encodeParquet(target, rows);
    const [, payload, items] = parquetSchema(parquetMetadata(bytes)).children;
    for (const variant of [payload, items.children[0].children[0]]) {
      assert.deepEqual(variant.element.logical_type, {
        type: 'VARIANT',
        specification_version: 1,
      });
      assert.deepEqual(
        variant.children.map((child) => child.element.name),
        ['metadata', 'value'],
      );
      assert.ok(
        variant.children.every(
          (child) =>
            child.element.field_id === undefined &&
            child.element.repetition_type === 'REQUIRED',
        ),
      );
    }
    assert.deepEqual(await decodeParquet(bytes, target), rows);
  },
);

test(
  'applies field-name mapping and partition identity only to missing file columns',
  async () => {
    const options = {
      nameMapping: parseNameMapping('[{"names":["old_id"],"field-id":1}]'),
      identity: new Map([[2, 'from partition']]),
    };
    const avro = encodeAvro(
      {
        type: 'record',
        name: 'legacy',
        fields: [{ name: 'old_id', type: 'long' }],
      },
      [{ old_id: 10n }],
    );
    const parquet = parquetWithoutFieldIds({ old_id: 10n });
    assert.deepEqual(
      [...decodeRows(decodeAvro(avro), schema, options)],
      [row(10, 'from partition')],
    );
    assert.deepEqual(await decodeParquet(parquet, schema, options), [
      row(10, 'from partition'),
    ]);
    const physical = encodeParquet(schema, [row(11, null)]);
    assert.deepEqual(await decodeParquet(physical, schema, options), [
      row(11, null),
    ]);
    assert.throws(
      () =>
        parseNameMapping(
          '[{"names":["same"],"field-id":1},{"names":["same"],"field-id":2}]',
        ),
      /Duplicate/,
    );
  },
);

test(
  'concurrent writers retain all appends and leave no staged artifacts',
  async (t) => {
    const initial = await local(t);
    const writers = await Promise.all(
      Array.from({ length: 8 }, () => LocalTable.open(initial.directory)),
    );
    await Promise.all(
      writers.map((writer, i) => writer.append([row(i)], { retries: 12 })),
    );
    await assert.rejects(
      initial.append([row(99)], { retries: 0 }),
      CommitConflictError,
    );
    const table = await initial.refresh();
    assert.equal(table.metadataVersion, 9);
    assert.equal(table.metadata['last-sequence-number'], 8n);
    assert.deepEqual(
      sorted(await Array.fromAsync(table.scan())),
      Array.from({ length: 8 }, (_, i) => row(i)),
    );
    const files = await readdir(join(table.directory, 'data'));
    assert.equal(files.length, 8);
    const manifests = await readdir(join(table.directory, 'metadata'));
    assert.equal(manifests.filter((file) => file.endsWith('.avro')).length, 16);
    await writeFile(
      join(table.directory, 'metadata', 'version-hint.text'),
      '1',
    );
    assert.equal((await LocalTable.open(table.directory)).metadataVersion, 9);
  },
);

test(
  'creates, partitions, and scans tables using the highest supported user field ID',
  async (t) => {
    const dir = await mkdtemp(join(tmpdir(), 'iceberg-field-id-'));
    t.after(() => rm(dir, { recursive: true, force: true }));
    const limit = 2147483447;
    const field = { id: limit, name: 'id', type: 'int', required: true };
    const definition = {
      ...schema,
      fields: [field],
      'identifier-field-ids': [limit],
    };
    const table = await LocalTable.create(dir, definition, {
      partitionSpec: {
        'spec-id': 0,
        fields: [
          {
            'source-id': limit,
            'field-id': 1000,
            name: 'number',
            transform: 'identity',
          },
        ],
      },
    });
    await table.append([{ id: 2 }, { id: 7 }]);
    const reopened = await LocalTable.open(dir);
    assert.equal(reopened.metadata['last-column-id'], limit);
    const where = { op: 'eq', column: 'id', value: 7 };
    assert.deepEqual(await Array.fromAsync(reopened.scan({ where })), [
      { id: 7 },
    ]);
    assert.equal((await reopened.planFiles({ where })).length, 1);
    assert.throws(
      () =>
        createMetadata(reopened.metadata.location, {
          ...definition,
          fields: [{ ...field, id: limit + 1 }],
        }),
      /Invalid or duplicate field ID 2147483448/,
    );
  },
);

test(
  'applies Iceberg list and map defaults to Avro data with nullable children',
  async (t) => {
    let table = await local(t, {
      formatVersion: 3,
      properties: { 'write.format.default': 'avro' },
    });
    table = await table.append([row(1)]);
    table = await table.updateSchema({
      ...schema,
      fields: [
        ...schema.fields,
        {
          id: 3,
          name: 'items',
          required: false,
          type: {
            type: 'list',
            'element-id': 4,
            element: 'int',
            'element-required': false,
          },
          'initial-default': [1, null],
          'write-default': [null, 2],
        },
        {
          id: 5,
          name: 'counts',
          required: true,
          type: {
            type: 'map',
            'key-id': 6,
            key: 'string',
            'value-id': 7,
            value: 'int',
            'value-required': false,
          },
          'initial-default': { keys: ['old'], values: [1] },
          'write-default': { keys: ['missing', 'new'], values: [null, 2] },
        },
      ],
    });
    table = await table.append([
      row(2),
      { ...row(3), items: null, counts: new Map([['explicit', null]]) },
    ]);
    table = await LocalTable.open(table.directory);
    assert.deepEqual(sorted(await Array.fromAsync(table.scan())), [
      { ...row(1), items: [1, null], counts: new Map([['old', 1]]) },
      {
        ...row(2),
        items: [null, 2],
        counts: new Map([
          ['missing', null],
          ['new', 2],
        ]),
      },
      { ...row(3), items: null, counts: new Map([['explicit', null]]) },
    ]);
  },
);

test(
  'writes byte defaults as hex and repairs defaults from older local writers',
  async (t) => {
    let table = await local(t, { formatVersion: 3 });
    table = await table.append([row(1)]);
    const initial = Uint8Array.of(9, 0, 255, 9).subarray(1, 3);
    const written = Buffer.of(10, 11);
    const next = {
      ...schema,
      fields: [
        ...schema.fields,
        {
          id: 3,
          name: 'payload',
          type: 'binary',
          required: true,
          'initial-default': initial,
          'write-default': written,
        },
        {
          id: 4,
          name: 'token',
          type: 'fixed[2]',
          required: true,
          'initial-default': written,
          'write-default': initial,
        },
        {
          id: 5,
          name: 'chunks',
          type: {
            type: 'list',
            'element-id': 6,
            element: 'binary',
            'element-required': false,
          },
          required: false,
          'initial-default': [initial, null],
          'write-default': [written, null],
        },
      ],
    };
    const expected = [
      ['00ff', '0a0b'],
      ['0a0b', '00ff'],
      [
        ['00ff', null],
        ['0a0b', null],
      ],
    ];
    const defaults = (fields) =>
      fields
        .slice(2)
        .map((field) => [field['initial-default'], field['write-default']]);
    assert.deepEqual(
      defaults(
        createMetadata(table.metadata.location, next, { formatVersion: 3 })
          .schemas[0].fields,
      ),
      expected,
    );
    table = await table.updateSchema(next);
    assert.deepEqual(defaults(table.schema.fields), expected);
    table = await table.updateSchema(next);

    const legacy = structuredClone(table.metadata);
    const [payload, token] = legacy.schemas.at(-1).fields.slice(2);
    payload['initial-default'] = { 0: 0, 1: 255 };
    token['write-default'] = { 0: 0, 1: 255 };
    await writeFile(
      fileURLToPath(table.metadataLocation),
      stringifyIcebergJson(legacy),
    );
    table = await LocalTable.open(table.directory);
    table = await table.append([row(2)]);
    table = await LocalTable.open(table.directory);
    assert.deepEqual(defaults(table.schema.fields), expected);
    assert.deepEqual(
      sorted(await Array.fromAsync(table.scan())).map(
        ({ id, payload, token, chunks }) => [
          id,
          [...payload],
          [...token],
          [[...chunks[0]], chunks[1]],
        ],
      ),
      [
        [1n, [0, 255], [10, 11], [[0, 255], null]],
        [2n, [10, 11], [0, 255], [[10, 11], null]],
      ],
    );
  },
);

test(
  'requires defaults for required children when a new struct has a non-null default',
  async (t) => {
    for (const format of ['avro', 'parquet']) {
      let table = await local(t, {
        formatVersion: 3,
        properties: { 'write.format.default': format },
      });
      table = await table.append([row(1)]);
      const child = { id: 4, name: 'x', type: 'int', required: true };
      const structure = (fields) => ({
        ...schema,
        fields: [
          ...schema.fields,
          {
            id: 3,
            name: 'r',
            required: true,
            type: { type: 'struct', fields },
            'initial-default': {},
            'write-default': {},
          },
          {
            id: 5,
            name: 'optional',
            required: false,
            type: { type: 'struct', fields: [{ ...child, id: 6 }] },
          },
        ],
      });
      await assert.rejects(
        table.updateSchema(structure([{ ...child, 'write-default': 2 }])),
        /Required field x needs a non-null initial-default/,
      );
      await assert.rejects(
        table.updateSchema(structure([{ ...child, 'initial-default': 1 }])),
        /Required field x needs a non-null write-default/,
      );
      table = await table.updateSchema(
        structure([{ ...child, 'initial-default': 1, 'write-default': 2 }]),
      );
      table = await table.append([row(2)]);
      assert.deepEqual(sorted(await Array.fromAsync(table.scan())), [
        { ...row(1), r: { x: 1 }, optional: null },
        { ...row(2), r: { x: 2 }, optional: null },
      ]);
    }
  },
);

test(
  'retains snapshot schema, defaults, and IDs through upgrade and evolution',
  async (t) => {
    const initial = await local(t, { formatVersion: 1 });
    const a = await initial.append([row(1)], { format: 'avro' });
    const oldId = a.metadata['current-snapshot-id'];
    const v3 = await a.upgrade(3);
    const evolved = await v3.updateSchema({
      type: 'struct',
      'schema-id': 0,
      fields: [
        schema.fields[0],
        { ...schema.fields[1], name: 'label' },
        {
          id: 3,
          name: 'count',
          type: 'int',
          required: true,
          'initial-default': 42,
          'write-default': 4,
        },
      ],
    });
    const partitioned = await evolved.updatePartitionSpec([
      {
        'source-id': 1,
        'field-id': 1000,
        name: 'bucket',
        transform: 'bucket[4]',
      },
    ]);
    const end = await partitioned.append([{ id: 2n, label: 'new' }]);
    const read = sorted(await Array.fromAsync(end.scan({ lineage: true })));
    assert.deepEqual(
      read.map(({ id, label, count }) => ({ id, label, count })),
      [
        { id: 1n, label: 'value', count: 42 },
        { id: 2n, label: 'new', count: 4 },
      ],
    );
    assert.deepEqual(read.map((event) => event._row_id).sort(), [0n, 1n]);
    assert.equal(end.metadata['next-row-id'], 2n);
    assert.deepEqual(await Array.fromAsync(end.scan({ snapshotId: oldId })), [
      row(1),
    ]);
    assert.deepEqual(
      await Array.fromAsync(
        end.scan({ columns: ['label'], filter: (event) => event.id === 2n }),
      ),
      [{ label: 'new' }],
    );
    const ref = await end.setRef('release', oldId, 'tag');
    assert.deepEqual(await Array.fromAsync(ref.scan({ ref: 'release' })), [
      row(1),
    ]);
    assert.deepEqual(
      await Array.fromAsync(
        (await ref.rollback(oldId)).scan({ columns: ['count'] }),
      ),
      [{ count: 42 }],
    );
  },
);

test(
  'reuses historical partition specs and field IDs before replacing a partition',
  async (t) => {
    for (const formatVersion of [2, 3]) {
      const identity = { 'source-id': 1, name: 'id', transform: 'identity' };
      const message = {
        'source-id': 2,
        name: 'message',
        transform: 'identity',
      };
      let table = await local(t, {
        formatVersion,
        partitionSpec: {
          'spec-id': 0,
          fields: [{ ...identity, 'field-id': 1000 }],
        },
      });
      table = await table.append([row(1, 'before'), row(2)]);
      const original = table;
      assert.equal(
        await table.updatePartitionSpec([{ ...identity, 'field-id': 1000 }]),
        original,
      );
      table = await table.updatePartitionSpec([]);
      table = await table.updatePartitionSpec([message, identity]);
      assert.deepEqual(
        table.metadata['partition-specs']
          .at(-1)
          .fields.map((field) => field['field-id']),
        [1001, 1000],
      );
      table = await table.updatePartitionSpec([identity]);
      assert.equal(table.metadata['default-spec-id'], 0);
      assert.equal(table.metadata['partition-specs'].length, 3);
      assert.equal(table.metadata['last-partition-id'], 1001);
      table = await table.replacePartitions([row(1, 'after')]);
      assert.deepEqual(sorted(await Array.fromAsync(table.scan())), [
        row(1, 'after'),
        row(2),
      ]);
      assert.deepEqual(sorted(await Array.fromAsync(original.scan())), [
        row(1, 'before'),
        row(2),
      ]);
      await assert.rejects(
        table.updatePartitionSpec([{ ...message, 'field-id': 1000 }]),
        /already assigned/,
      );
    }
  },
);

test(
  'rejects v3 date promotions that would change retained partition values',
  async (t) => {
    const input = {
      ...schema,
      fields: [
        ...schema.fields,
        { id: 3, name: 'day', type: 'date', required: true },
      ],
    };
    for (const transform of ['identity', 'bucket[16]']) {
      const path = await mkdtemp(join(tmpdir(), 'iceberg-date-schema-'));
      t.after(() => rm(path, { recursive: true, force: true }));
      let table = await LocalTable.create(path, input, {
        formatVersion: 3,
        partitionSpec: {
          'spec-id': 0,
          fields: [
            {
              'source-id': 3,
              'field-id': 1000,
              name: 'partition_day',
              transform,
            },
          ],
        },
      });
      table = await table.append([{ ...row(1), day: 32 }]);
      for (const type of ['timestamp', 'timestamp_ns']) {
        const evolved = {
          ...input,
          fields: input.fields.map((field) =>
            field.id === 3 ? { ...field, type } : field,
          ),
        };
        await assert.rejects(
          table.updateSchema(evolved),
          /changes partition values in spec 0/,
        );
      }
      table = await table.updatePartitionSpec([]);
      const before = table.metadataLocation;
      const evolved = {
        ...input,
        fields: input.fields.map((field) =>
          field.id === 3 ? { ...field, type: 'timestamp' } : field,
        ),
      };
      await assert.rejects(
        table.updateSchema(evolved),
        /changes partition values in spec 0/,
      );
      assert.equal((await table.refresh()).metadataLocation, before);
      assert.deepEqual(await Array.fromAsync(table.scan()), [
        { ...row(1), day: 32 },
      ]);
    }
  },
);

test(
  'projects v3 dates as exact timestamps through stable day partitions and equality deletes',
  async (t) => {
    const input = {
      ...schema,
      fields: [
        ...schema.fields,
        { id: 3, name: 'day', type: 'date', required: true },
      ],
    };
    for (const [type, units] of [
      ['timestamp', 86_400_000_000n],
      ['timestamp_ns', 86_400_000_000_000n],
    ]) {
      const path = await mkdtemp(join(tmpdir(), 'iceberg-date-schema-'));
      t.after(() => rm(path, { recursive: true, force: true }));
      let table = await LocalTable.create(path, input, {
        formatVersion: 3,
        partitionSpec: {
          'spec-id': 0,
          fields: [
            {
              'source-id': 3,
              'field-id': 1000,
              name: 'partition_day',
              transform: 'day',
            },
          ],
        },
      });
      table = await table.append(
        [
          { ...row(1), day: -2 },
          { ...row(2), day: -1 },
        ],
        { format: 'avro' },
      );
      table = await table.append([{ ...row(3), day: 1 }]);
      const previous = table.metadata['current-snapshot-id'];
      table = await table.deleteEqual(['day'], [{ day: -2 }], {
        partitionSpec: 'current',
      });
      const promoted = {
        ...input,
        fields: input.fields.map((field) =>
          field.id === 3 ? { ...field, type } : field,
        ),
      };
      table = await table.updateSchema(promoted);
      assert.deepEqual(
        sorted(await Array.fromAsync(table.scan({ snapshotId: previous }))),
        [
          { ...row(1), day: -2 },
          { ...row(2), day: -1 },
          { ...row(3), day: 1 },
        ],
      );
      assert.deepEqual(
        await Array.fromAsync(
          table.scan({ where: { op: 'eq', column: 'day', value: -units } }),
        ),
        [{ ...row(2), day: -units }],
      );
      table = await table.append([{ ...row(4), day: units + 1n }]);
      assert.deepEqual(sorted(await Array.fromAsync(table.scan())), [
        { ...row(2), day: -units },
        { ...row(3), day: units },
        { ...row(4), day: units + 1n },
      ]);
      assert.deepEqual(
        (await table.computePartitionStatistics({ exact: true })).map(
          ({ partition, total_record_count: totalRecordCount }) => [
            partition.partition_day,
            totalRecordCount,
          ],
        ),
        [
          [-2, 0n],
          [-1, 1n],
          [1, 2n],
        ],
      );
    }
  },
);

test(
  'preserves v3 initial dates through promotion of scalar and collection defaults',
  async (t) => {
    let table = await local(t, { formatVersion: 3 });
    table = await table.append([row(1)]);
    const date = '1969-12-31';
    const timestamp = date + 'T00:00:00.000';
    const defaults = (value) => ({
      'initial-default': value,
      'write-default': value,
    });
    const promotedSchema = (type, value) => ({
      ...schema,
      fields: [
        ...schema.fields,
        { id: 3, name: 'day', type, required: true, ...defaults(value) },
        {
          id: 4,
          name: 'list',
          required: true,
          ...defaults([value, null]),
          type: {
            type: 'list',
            'element-id': 5,
            element: type,
            'element-required': false,
          },
        },
        {
          id: 6,
          name: 'map',
          required: true,
          ...defaults({ keys: [1], values: [value] }),
          type: {
            type: 'map',
            'key-id': 7,
            key: 'int',
            'value-id': 8,
            value: type,
            'value-required': true,
          },
        },
      ],
    });
    table = await table.updateSchema(promotedSchema('date', date));
    await assert.rejects(
      table.updateSchema(promotedSchema('timestamp_ns', date + 'T01:00:00')),
      /Incompatible change/,
    );
    table = await table.updateSchema(promotedSchema('timestamp_ns', timestamp));
    const expected = {
      day: -86_400_000_000_000n,
      list: [-86_400_000_000_000n, null],
      map: new Map([[1, -86_400_000_000_000n]]),
    };
    table = await table.append([row(2)]);
    assert.deepEqual(sorted(await Array.fromAsync(table.scan())), [
      { ...row(1), ...expected },
      { ...row(2), ...expected },
    ]);
  },
);

test(
  'preserves the stored float initial default through widening, including nested defaults',
  async (t) => {
    const literal = 0.1;
    const rounded = Math.fround(literal);
    const defaults = (initial, write = initial) => ({
      'initial-default': initial,
      'write-default': write,
    });
    const shape = (type, initial, zero = -0) => ({
      ...schema,
      fields: [
        ...schema.fields,
        {
          id: 3,
          name: 'amount',
          type,
          required: false,
          ...defaults(initial, literal),
        },
        {
          id: 4,
          name: 'amounts',
          required: false,
          ...defaults([initial, null], [literal, null]),
          type: {
            type: 'list',
            'element-id': 5,
            element: type,
            'element-required': false,
          },
        },
        {
          id: 6,
          name: 'amount_map',
          required: false,
          ...defaults(
            { keys: [1], values: [initial] },
            {
              keys: [1],
              values: [literal],
            },
          ),
          type: {
            type: 'map',
            'key-id': 7,
            key: 'int',
            'value-id': 8,
            value: type,
            'value-required': true,
          },
        },
        { id: 9, name: 'zero', type, required: false, ...defaults(zero) },
      ],
    });
    const rowWithDefault = (id, value) => ({
      ...row(id),
      amount: value,
      amounts: [value, null],
      amount_map: new Map([[1, value]]),
      zero: -0,
    });
    for (const format of ['avro', 'parquet']) {
      await t.test(format, async (subtest) => {
        let table = await local(subtest, {
          formatVersion: 3,
          properties: { 'write.format.default': format },
        });
        table = await table.append([row(1)]);
        table = await table.updateSchema(shape('float', literal));
        table = await table.append([row(2)]);
        const initialRows = [
          rowWithDefault(1, rounded),
          rowWithDefault(2, rounded),
        ];
        assert.deepEqual(
          sorted(await Array.fromAsync(table.scan())),
          initialRows,
        );
        await assert.rejects(
          table.updateSchema(shape('double', literal)),
          /Incompatible change/,
        );
        await assert.rejects(
          table.updateSchema(shape('float', literal, 0)),
          /Incompatible change/,
        );

        table = await table.updateSchema(
          shape('float', literal + Number.EPSILON),
        );
        assert.deepEqual(
          sorted(await Array.fromAsync(table.scan())),
          initialRows,
        );
        table = await table.updateSchema(shape('double', rounded));
        table = await table.append([row(3)]);
        assert.deepEqual(sorted(await Array.fromAsync(table.scan())), [
          ...initialRows,
          rowWithDefault(3, literal),
        ]);
      });
    }
  },
);

test(
  'rejects out-of-range promoted date values when reading Avro and Parquet',
  async (t) => {
    const input = {
      ...schema,
      fields: [
        ...schema.fields,
        { id: 3, name: 'day', type: 'date', required: true },
      ],
    };
    for (const [format, type] of [
      ['avro', 'timestamp_ns'],
      ['parquet', 'timestamp'],
    ]) {
      const path = await mkdtemp(join(tmpdir(), 'iceberg-date-overflow-'));
      t.after(() => rm(path, { recursive: true, force: true }));
      let table = await LocalTable.create(path, input, { formatVersion: 3 });
      table = await table.append([{ ...row(1), day: 2_147_483_647 }], {
        format,
      });
      table = await table.updateSchema({
        ...input,
        fields: input.fields.map((field) =>
          field.id === 3 ? { ...field, type } : field,
        ),
      });
      await assert.rejects(
        Array.fromAsync(table.scan()),
        /Invalid signed 64-bit integer for timestamp/,
      );
    }
  },
);

test(
  'replaces matching partitions across duplicate specs written by earlier versions',
  async (t) => {
    const identity = { 'source-id': 1, name: 'id', transform: 'identity' };
    let table = await local(t, {
      formatVersion: 3,
      partitionSpec: {
        'spec-id': 0,
        fields: [{ ...identity, 'field-id': 1000 }],
      },
    });
    table = await table.append([row(1, 'original'), row(2)]);
    const legacy = structuredClone(table.metadata);
    legacy['partition-specs'].push({
      'spec-id': 1,
      fields: [{ ...identity, 'field-id': 1001 }],
    });
    legacy['default-spec-id'] = 1;
    legacy['last-partition-id'] = 1001;
    await writeFile(
      fileURLToPath(table.metadataLocation),
      stringifyIcebergJson(legacy),
    );
    table = await table.refresh();
    table = await table.append([row(1, 'duplicate spec'), row(3)]);
    table = await table.updatePartitionSpec([identity]);
    assert.equal(table.metadata['default-spec-id'], 0);
    table = await table.replacePartitions([row(1, 'replacement')]);
    assert.deepEqual(sorted(await Array.fromAsync(table.scan())), [
      row(1, 'replacement'),
      row(2),
      row(3),
    ]);
  },
);

test(
  'checks position delete targets and metadata against concurrent commits',
  async (t) => {
    const initial = await local(t);
    const a = await initial.append([row(1), row(2)]);
    const [task] = await a.planFiles();
    const appended = await a.append([row(3)]);
    await appended.removeFiles([task.file.path]);
    await assert.rejects(
      a.deletePositions([{ path: task.file.path, position: 0 }]),
      CommitConflictError,
    );
    await assert.rejects(a.updatePartitionSpec([]), CommitConflictError);
    const latest = await a.refresh();
    assert.deepEqual(sorted(await Array.fromAsync(latest.scan())), [row(3)]);
    assert.equal((await readdir(join(latest.directory, 'data'))).length, 2);
  },
);

for (const formatVersion of [1, 2, 3]) {
  test(`atomically updates visible rows across partitions in v${formatVersion}`,
    async (t) => {
    const base = await local(t, {
      formatVersion,
      properties:
        formatVersion === 1
          ? {}
          : {
              'write.update.mode': 'merge-on-read',
            },
      partitionSpec: {
        'spec-id': 0,
        fields: [
          {
            'source-id': 2,
            'field-id': 1000,
            name: 'message',
            transform: 'identity',
          },
        ],
      },
    });
    const rows = [row(1, 'before'), row(2, 'before'), row(3, 'untouched')];
    let table = await base.append(rows);
    const parent = table.metadata['current-snapshot-id'];
    const task = (await table.planFiles()).find(
      (task) => task.file.partition.message === 'before',
    );
    const untouched = (await table.planFiles()).find(
      (task) => task.file.partition.message === 'untouched',
    );
    let calls = 0;
    table = await table.updateWhere(
      { op: 'eq', column: 'id', value: 1n },
      async (prior) => {
        calls++;
        assert.deepEqual(prior, row(1, 'before'));
        return { id: prior.id + 10n, message: 'after' };
      },
      { format: 'avro' },
    );
    assert.equal(calls, 1);
    assert.deepEqual(sorted(await Array.fromAsync(table.scan())), [
      row(2, 'before'),
      row(3, 'untouched'),
      row(11, 'after'),
    ]);
    assert.deepEqual(
      sorted(await Array.fromAsync(table.scan({ snapshotId: parent }))),
      rows,
    );
    const latest = table.metadata.snapshots.at(-1);
    assert.equal(table.metadata.snapshots.length, 2);
    assert.equal(latest.summary.operation, 'overwrite');
    assert.equal(latest['parent-snapshot-id'], parent);
    const files = await table.planFiles();
    assert.ok(
      files.some((candidate) => candidate.file.path === untouched.file.path),
    );
    const retained = files.find(
      (candidate) => candidate.file.path === task.file.path,
    );
    if (formatVersion === 1) {
      assert.equal(retained, undefined);
    } else {
      assert.equal(
        retained.deletes[0].file.format,
        formatVersion === 2 ? 'PARQUET' : 'PUFFIN',
      );
    }
    const missing = { op: 'eq', column: 'id', value: 100n };
    assert.strictEqual(
      await table.updateWhere(missing, () =>
        assert.fail('Unexpected update callback'),
      ),
      table,
    );

    if (formatVersion === 3) {
      const current = sorted(
        await Array.fromAsync(table.scan({ lineage: true })),
      );
      assert.deepEqual(
        current.map((event) => [
          event.id,
          event._row_id,
          event._last_updated_sequence_number,
        ]),
        [
          [2n, 1n, 1n],
          [3n, 2n, 1n],
          [11n, 0n, 2n],
        ],
      );
      table = await table.updateWhere(
        { op: 'eq', column: 'id', value: 2n },
        { message: 'after' },
      );
      const merged = (await table.planFiles()).find(
        (candidate) => candidate.file.path === task.file.path,
      );
      assert.equal(merged.deletes.length, 1);
      assert.equal(merged.deletes[0].file.recordCount, 2n);
      const after = sorted(
        await Array.fromAsync(table.scan({ lineage: true })),
      );
      assert.deepEqual(
        after.map((event) => [
          event.id,
          event._row_id,
          event._last_updated_sequence_number,
        ]),
        [
          [2n, 1n, 3n],
          [3n, 2n, 1n],
          [11n, 0n, 2n],
        ],
      );
    }
  });
}

test(
  'cleans staged row updates after a callback failure or a concurrent commit',
  async (t) => {
    const base = await local(t, { formatVersion: 3 });
    const table = await base.append([row(1), row(2)]);
    const data = join(table.directory, 'data');
    const original = (await readdir(data)).sort();
    const where = { op: 'gte', column: 'id', value: 1n };
    await assert.rejects(
      table.updateWhere(where, { unknown: 'value' }),
      /Unknown update column/,
    );
    await assert.rejects(
      table.updateWhere(
        where,
        ({ id }) => {
          if (id === 2n) {
            throw new Error('Failed to calculate patch');
          }
          return { message: 'staged' };
        },
        { maxRowsPerFile: 1 },
      ),
      /Failed to calculate patch/,
    );
    assert.deepEqual((await readdir(data)).sort(), original);

    let concurrent;
    await assert.rejects(
      table.updateWhere(where, async ({ id }) => {
        if (!concurrent) {
          concurrent = await table.append([row(3)]);
        }
        return { id: id + 10n };
      }),
      CommitConflictError,
    );
    assert.deepEqual(
      sorted(await Array.fromAsync((await table.refresh()).scan())),
      [row(1), row(2), row(3)],
    );
    assert.equal((await readdir(data)).length, original.length + 1);
  },
);

test(
  'keeps an update on its starting branch and migrates a legacy position delete',
  async (t) => {
    const initial = await local(t, {
      formatVersion: 2,
      properties: { 'write.update.mode': 'merge-on-read' },
    });
    let table = await initial.append([row(1), row(2), row(3)]);
    const path = (await table.planFiles())[0].file.path;
    table = await table.deletePositions([{ path, position: 0 }]);
    table = await table.upgrade(3);
    const main = table.metadata['current-snapshot-id'];
    table = await table.setRef('draft', main);
    const options = { branch: 'draft' };
    table = await table.updateWhere(
      { op: 'eq', column: 'id', value: 2n },
      (prior) => {
        options.branch = 'main';
        return { message: prior.message + ' updated' };
      },
      options,
    );
    assert.equal(table.metadata['current-snapshot-id'], main);
    assert.deepEqual(sorted(await Array.fromAsync(table.scan())), [
      row(2),
      row(3),
    ]);
    assert.deepEqual(
      sorted(await Array.fromAsync(table.scan({ ref: 'draft' }))),
      [row(2, 'value updated'), row(3)],
    );
    const original = (await table.planFiles({ ref: 'draft' })).find(
      (task) => task.file.path === path,
    );
    assert.deepEqual(
      original.deletes.map(({ file }) => [file.format, file.recordCount]),
      [['PUFFIN', 2n]],
    );
    assert.equal(
      table.metadata.snapshots.at(-1).summary['removed-position-delete-files'],
      '1',
    );
  },
);

test(
  'chooses v2 delete and update modes independently and retires shared deletes after rewrites',
  async (t) => {
    let table = await local(t, {
      formatVersion: 2,
      properties: { 'write.delete.mode': 'merge-on-read' },
    });
    const initial = Array.from({ length: 6 }, (_, i) => row(i + 1));
    table = await table.append(initial, { maxRowsPerFile: 3 });
    const [first, second] = await table.planFiles();
    table = await table.deleteWhere({
      op: 'in',
      column: 'id',
      values: [2n, 5n],
    });
    const [withDeleteA, withDeleteB] = await table.planFiles();
    const path = withDeleteA.deletes[0].file.path;
    assert.equal(withDeleteB.deletes[0].file.path, path);
    const sharedSnapshot = table.metadata['current-snapshot-id'];

    table = await table.updateWhere(
      { op: 'eq', column: 'id', value: 3n },
      { message: 'updated' },
    );
    const updated = await table.planFiles();
    assert.ok(updated.every((task) => task.file.path !== first.file.path));
    const retained = updated.find(
      (task) => task.file.path === second.file.path,
    );
    assert.deepEqual(
      retained.deletes.map(({ file }) => file.path),
      [path],
    );
    assert.equal(
      table.metadata.snapshots.at(-1).summary['removed-delete-files'],
      '0',
    );

    table = await table.updateProperties({
      'write.delete.mode': 'COPY-ON-WRITE',
      'write.update.mode': 'other',
    });
    const location = table.metadataLocation;
    await assert.rejects(
      table.updateWhere(
        { op: 'eq', column: 'id', value: 1n },
        { message: 'invalid' },
      ),
      /write.update.mode/,
    );
    assert.equal((await table.refresh()).metadataLocation, location);
    table = await table.deleteWhere({ op: 'gte', column: 'id', value: 4n });
    const removal = table.metadata.snapshots.at(-1).summary;
    assert.equal(removal.operation, 'delete');
    assert.equal(removal['deleted-data-files'], '1');
    assert.equal(removal['removed-delete-files'], '1');
    assert.deepEqual(await Array.fromAsync(table.scan()), [
      row(1),
      row(3, 'updated'),
    ]);
    assert.deepEqual(
      sorted(await Array.fromAsync(table.scan({ snapshotId: sharedSnapshot }))),
      [row(1), row(3), row(4), row(6)],
    );
  },
);

test(
  'counts copy-on-write matches per file without opening a fully matched Parquet file',
  async (t) => {
    let table = await local(t, { formatVersion: 2 });
    table = await table.append(
      [2, 3, 4, 5, 6, 8, 1, 7, 10].map((id) => row(id)),
      { maxRowsPerFile: 3 },
    );
    const [full, partial, retained] = (await table.planFiles()).map(
      ({ file }) => file.path,
    );
    table = await table.deletePositions([
      { path: partial, position: 1 },
      { path: retained, position: 1 },
    ]);
    const where = {
      op: 'and',
      predicates: [
        { op: 'gte', column: 'id', value: 2n },
        { op: 'lt', column: 'id', value: 8n },
      ],
    };
    const check = (path) =>
      assert.notEqual(
        path,
        full,
        'full-match file should be counted from its metrics',
      );
    const io = {
      ...localFileIO,
      read(path, ...args) {
        check(path);
        return localFileIO.read(path, ...args);
      },
      readRange(path, ...args) {
        check(path);
        return localFileIO.readRange(path, ...args);
      },
    };
    const counts = await countRowsByFile(io, table.metadata, {}, where);
    assert.deepEqual(
      new Map([...counts].map(([path, { matches }]) => [path, matches])),
      new Map([
        [full, 3n],
        [partial, 1n],
      ]),
    );

    table = await table.deleteWhere(where);
    const tasks = await table.planFiles();
    assert.equal(tasks.length, 2);
    assert.ok(tasks.some(({ file }) => file.path === retained));
    assert.ok(
      tasks.every(({ file }) => file.path !== full && file.path !== partial),
    );
    assert.deepEqual(sorted(await Array.fromAsync(table.scan())), [
      row(1),
      row(8),
      row(10),
    ]);
  },
);

test(
  'preserves encrypted v3 row lineage and carries existing deletes through copy-on-write',
  async (t) => {
    const encryption = fixtureEncryption;
    const partitionSpec = {
      'spec-id': 0,
      fields: [
        {
          'source-id': 2,
          'field-id': 1000,
          name: 'part',
          transform: 'identity',
        },
      ],
    };
    let table = await local(t, {
      formatVersion: 3,
      partitionSpec,
      properties: { 'encryption.key-id': fixtureMasterKeyId },
    });
    const initial = [
      ...Array.from({ length: 8 }, (_, i) => row(i + 1, 'same')),
      row(9, 'outside'),
    ];
    table = await table.append(initial, { maxRowsPerFile: 4, encryption });
    const [first, second, outside] = await table.planFiles({ encryption });
    table = await table.deletePositions(
      [{ path: first.file.path, position: 0 }],
      { encryption },
    );
    table = await table.deleteEqual(['id'], [row(2, 'same'), row(5, 'same')], {
      encryption,
      partitionSpec: 'current',
    });
    const snapshot = table.metadata['current-snapshot-id'];
    const before = await Array.fromAsync(
      table.scan({ encryption, lineage: true }),
    );
    const byId = new Map(before.map((value) => [value.id, value]));

    table = await table.deleteWhere(
      { op: 'eq', column: 'id', value: 3n },
      { encryption, format: 'avro' },
    );
    const afterDelete = await table.planFiles({ encryption });
    assert.ok(afterDelete.every((task) => task.file.path !== first.file.path));
    const remaining = afterDelete.find(
      (task) => task.file.path === second.file.path,
    );
    assert.deepEqual(
      remaining.deletes.map(({ file }) => [file.content, file.recordCount]),
      [[2, 2n]],
    );
    const [deleteRewrite] = afterDelete.filter(
      (task) =>
        task.file.path !== second.file.path &&
        task.file.path !== outside.file.path,
    );
    assert.equal(deleteRewrite.file.format, 'AVRO');
    assert.equal(
      table.metadata.snapshots.at(-1).summary['removed-delete-files'],
      '1',
    );
    assert.deepEqual(
      sorted(await Array.fromAsync(table.scan({ encryption, lineage: true }))),
      sorted(before.filter((value) => value.id !== 3n)),
    );

    table = await table.updateWhere(
      { op: 'eq', column: 'id', value: 6n },
      { id: 60n, message: 'moved' },
      { encryption },
    );
    const latest = table.metadata.snapshots.at(-1);
    const final = await table.planFiles({ encryption });
    assert.ok(final.some((task) => task.file.path === outside.file.path));
    assert.ok(
      final.every(
        (task) => task.file.path !== second.file.path && !task.deletes.length,
      ),
    );
    assert.equal(latest.summary['removed-delete-files'], '1');
    assert.deepEqual(
      sorted(await Array.fromAsync(table.scan({ encryption, lineage: true }))),
      [
        byId.get(4n),
        byId.get(7n),
        byId.get(8n),
        byId.get(9n),
        {
          ...byId.get(6n),
          id: 60n,
          message: 'moved',
          _last_updated_sequence_number: latest['sequence-number'],
        },
      ],
    );
    assert.deepEqual(
      await Array.fromAsync(
        table.scan({ snapshotId: snapshot, encryption, lineage: true }),
      ),
      before,
    );
  },
);

test('rejects merge-on-read mode on v1 before staging row changes', async (
  t) => {
  const base = await local(t, {
    formatVersion: 1,
    properties: {
      'write.delete.mode': 'merge-on-read',
      'write.update.mode': 'merge-on-read',
    },
  });
  const table = await base.append([row(1)]);
  const where = { op: 'eq', column: 'id', value: 1n };
  await assert.rejects(table.deleteWhere(where), /requires Iceberg v2/);
  await assert.rejects(
    table.updateWhere(where, { message: 'updated' }),
    /requires Iceberg v2/,
  );
  assert.equal(
    (await table.refresh()).metadataLocation,
    table.metadataLocation,
  );
});

for (const version of [2, 3]) {
  test(`scopes v${version
    } nested equality deletes by spec, partition and sequence`, async (t) => {
    let table = await local(t, {
      formatVersion: version,
      partitionSpec: {
        'spec-id': 0,
        fields: [
          {
            'source-id': 2,
            'field-id': 1000,
            name: 'region',
            transform: 'identity',
          },
        ],
      },
    });
    const info = {
      id: 3,
      name: 'info',
      required: false,
      type: {
        type: 'struct',
        fields: [{ id: 4, name: 'code', type: 'string', required: false }],
      },
    };
    table = await table.updateSchema({
      ...schema,
      fields: [...schema.fields, info],
    });
    table = await table.append([
      { ...row(1, 'a'), info: { code: 'target' } },
      { ...row(2, 'a'), info: { code: 'keep' } },
      { ...row(3, 'b'), info: { code: 'target' } },
      { ...row(4, null), info: { code: null } },
      { ...row(5, null), info: null },
      { ...row(6, 'b'), info: null },
    ]);
    const previous = table.metadata['current-snapshot-id'];
    const options = {
      partitionSpec: 'current',
      format: version === 3 ? 'parquet' : 'avro',
      maxRowsPerFile: 1,
    };
    const deletes = (async function* () {
      yield { message: 'a', info: { code: 'target' } };
      yield { message: null, info: null };
    })();
    table = await table.deleteEqual([['info', 'code']], deletes, options);
    const visible = async (options) =>
      sorted(
        await Array.fromAsync(table.scan({ ...options, columns: ['id'] })),
      ).map((value) => value.id);
    assert.deepEqual(await visible(), [2n, 3n, 6n]);
    assert.deepEqual(await visible({ snapshotId: previous }), [
      1n,
      2n,
      3n,
      4n,
      5n,
      6n,
    ]);
    const selected = (await table.planFiles()).filter(
      (task) => task.deletes.length,
    );
    assert.deepEqual(
      selected.map((task) => task.file.partition.region).sort(),
      ['a', null],
    );
    for (const task of selected) {
      assert.deepEqual(task.deletes[0].file.equalityIds, [4]);
      assert.equal(task.deletes[0].specId, task.specId);
      assert.equal(task.deletes[0].file.format, options.format.toUpperCase());
    }
    assert.equal(
      table.metadata.snapshots.at(-1).summary['added-equality-delete-files'],
      '2',
    );
    table = await table.append([{ ...row(7, 'a'), info: { code: 'target' } }]);
    assert.deepEqual(await visible(), [2n, 3n, 6n, 7n]);

    const priorFiles = await storedDataFiles(table);
    await assert.rejects(
      table.deleteEqual(
        ['info.code'],
        [
          { message: 'a', info: { code: 'keep' } },
          { info: { code: 'target' } },
        ],
        options,
      ),
      /Missing partition source message/,
    );
    assert.deepEqual(await storedDataFiles(table), priorFiles);
    await assert.rejects(
      table.deleteEqual(['info.code', ['info', 'code']], [], options),
      /distinct equality columns/,
    );
    await assert.rejects(
      table.deleteEqual(['info.code'], [{ message: 'a', info: {} }], options),
      /Missing equality key code/,
    );
  });
}

test(
  'targets a historical partition spec after its source column has been dropped',
  async (t) => {
    let table = await local(t, { formatVersion: 3 });
    const region = { id: 3, name: 'region', type: 'string', required: false };
    table = await table.updateSchema({
      ...schema,
      fields: [...schema.fields, region],
    });
    table = await table.updatePartitionSpec([
      { 'source-id': 3, 'field-id': 1000, name: 'old', transform: 'identity' },
    ]);
    const previousSpec = table.metadata['default-spec-id'];
    table = await table.append([{ ...row(1, 'old'), region: 'a' }]);
    table = await table.updatePartitionSpec([
      {
        'source-id': 2,
        'field-id': 1001,
        name: 'current',
        transform: 'identity',
      },
    ]);
    table = await table.updateSchema(schema);
    table = await table.append([row(1, 'a')]);
    table = await table.deleteEqual(['id'], [{ id: 1n, region: 'a' }], {
      partitionSpec: previousSpec,
    });
    assert.deepEqual(await Array.fromAsync(table.scan()), [row(1, 'a')]);
  },
);

test(
  'reads a dropped required equality field by ID after its nested name is reused',
  async (t) => {
    let table = await local(t, { formatVersion: 3 });
    const code = { id: 4, name: 'code', type: 'string', required: true };
    const note = { id: 5, name: 'note', type: 'string', required: false };
    const schemaWithInfo = (fields) => ({
      ...schema,
      fields: [
        ...schema.fields,
        {
          id: 3,
          name: 'info',
          required: false,
          type: { type: 'struct', fields },
        },
      ],
    });
    table = await table.updateSchema(schemaWithInfo([code, note]));
    table = await table.append(
      [
        { ...row(1), info: { code: 'delete', note: 'old' } },
        { ...row(2), info: { code: 'keep', note: 'old' } },
      ],
      { format: 'avro' },
    );
    table = await table.deleteEqual(
      ['info.code'],
      [{ info: { code: 'delete' } }],
    );
    table = await table.updateSchema(schemaWithInfo([note]));
    table = await table.updateSchema(
      schemaWithInfo([note, { ...code, id: 6, required: false }]),
    );
    table = await table.append([
      { ...row(3), info: { code: 'delete', note: 'new' } },
    ]);
    assert.deepEqual(
      sorted(await Array.fromAsync(table.scan({ lineage: true }))).map(
        (value) => [value.id, value.info],
      ),
      [
        [2n, { code: null, note: 'old' }],
        [3n, { code: 'delete', note: 'new' }],
      ],
    );
    assert.deepEqual(
      sorted(await Array.fromAsync(table.scan({ columns: ['id'] }))),
      [{ id: 2n }, { id: 3n }],
    );
    const cleaned = await table.expireSnapshots({
      olderThan: Date.now() + 1000,
      cleanExpiredMetadata: true,
    });
    assert.equal(cleaned.metadata.snapshots.length, 1);
    assert.equal(cleaned.metadata.schemas.length, 2);
    assert.deepEqual(
      sorted(await Array.fromAsync(cleaned.scan({ columns: ['id'] }))),
      [{ id: 2n }, { id: 3n }],
    );
  },
);

test(
  'validates Puffin vector CRC and supports run, array, bitset and 64-bit keys',
  () => {
    const sample = Array.from({ length: 5000 }, (_, i) => BigInt(i * 2));
    const high = 1n << 32n;
    const last = (1n << 63n) - 1n;
    sample.push(65535n, 65536n, high - 1n, high, 3n << 32n, last);
    const { bytes, cardinality } = encodeDeletionVector([...sample, sample[0]]);
    const vector = decodeDeletionVector(bytes);
    assert.equal(vector.cardinality, cardinality);
    assert.equal(vector.has(9999n), false);
    assert.equal(vector.has(9998n), true);
    assert.deepEqual([...vector.positions()], sample);
    for (const [start, end] of [
      [-1n, 1n],
      [9n, 15n],
      [9990n, 9992n],
      [9999n, 65535n],
      [65535n, 65537n],
      [high - 1n, high + 1n],
      [high + 1n, 3n << 32n],
      [last, last],
      [last, last + 2n],
      [16n, 8n],
    ]) {
      assert.deepEqual(
        [...vector.positions(start, end)],
        sample.filter((value) => start <= value && value < end),
      );
    }
    assert.deepEqual([...vector.positions(last)], [last]);
    const corrupt = Buffer.from(bytes);
    corrupt[10] ^= 2;
    assert.throws(() => decodeDeletionVector(corrupt), /checksum/);
    const portable = Buffer.from(
      '3b30010002000002000200630005000a00e803010000006300',
      'hex',
    );
    const content = Buffer.concat([
      Buffer.from('d1d33964010000000000000000000000', 'hex'),
      portable,
    ]);
    const frame = Buffer.alloc(content.length + 8);
    frame.writeUInt32BE(content.length);
    content.copy(frame, 4);
    frame.writeUInt32BE(crc32(content), frame.length - 4);
    const runs = decodeDeletionVector(frame);
    assert.equal(runs.cardinality, 103n);
    assert.equal(runs.has(131171n), true);
    assert.equal(runs.has(131172n), false);
    assert.equal([...runs.positions()].at(3), 131072n);
    assert.deepEqual(
      [...runs.positions(131075n, 131079n)],
      [131075n, 131076n, 131077n, 131078n],
    );
    assert.deepEqual([...runs.positions(131170n, 131174n)], [131170n, 131171n]);

    // Serialized by Java's BitmapPositionDeleteIndex with a run crossing the
    // 32-bit boundary.
    const javaBytes = Buffer.from(
      '00000046d1d339640200000000000000000000003b30000001ffff050001' +
        '00faff0500010000003b30020007000021000100050002000c0001000000' +
        '21000100faff0500010000000c0014551ab4',
      'hex',
    );
    const java = decodeDeletionVector(javaBytes);
    assert.deepEqual(encodeDeletionVector(java.positions()).bytes, javaBytes);
    const boundary = high - 6n;
    assert.equal(java.cardinality, 59n);
    assert.equal(java.has(high - 1n), true);
    assert.deepEqual(
      [...java.positions(boundary - 1n, high + 2n)],
      Array.from({ length: 8 }, (_, index) => boundary + BigInt(index)),
    );
    const positions = new Set([65536n, 1n, 2n, 0n]);
    const references = new Set([
      ...positions,
      ...sample,
      ...runs.positions(),
      ...java.positions(),
    ]);
    const select = positionDeleteMask([positions, vector, runs, java]);
    for (const [start, length] of [
      [0n, 12],
      [9994n, 8],
      [65534n, 4],
      [131169n, 8],
      [boundary - 1n, 48],
      [last, 2],
    ]) {
      const mask = Uint8Array.from({ length }, (_, index) =>
        Number(references.has(start + BigInt(index))),
      );
      assert.deepEqual(select(start, length), {
        mask,
        count: mask.reduce((count, bit) => count + bit, 0),
      });
    }
  },
);

test(
  'bounds prune files conservatively, and predicates evaluate against renamed columns',
  async (t) => {
    const initial = await local(t);
    const first = await initial.append([row(1, null), row(2, 'one')]);
    const second = await first.append([row(10, 'ten'), row(11, 'eleven')]);
    const table = await second.updateSchema({
      ...schema,
      fields: [schema.fields[0], { ...schema.fields[1], name: 'label' }],
    });
    const where = {
      op: 'and',
      predicates: [
        { op: 'gt', column: 'id', value: 3n },
        { op: 'in', column: 'label', values: ['ten', 'twelve'] },
      ],
    };
    assert.equal((await table.planFiles({ where })).length, 1);
    assert.deepEqual(
      await Array.fromAsync(table.scan({ where, columns: ['id'] })),
      [{ id: 10n }],
    );
    assert.deepEqual(
      await Array.fromAsync(
        table.scan({ where: { op: 'is-null', column: 'label' } }),
      ),
      [{ id: 1n, label: null }],
    );
    assert.equal(
      (await table.planFiles({ where: { op: 'eq', column: 'id', value: 12 } }))
        .length,
      0,
    );
  },
);

test(
  'prunes historical manifests and tuples while preserving deletes and UTF-8 bounds',
  async (t) => {
    const spec = {
      'spec-id': 0,
      fields: [
        {
          'source-id': 2,
          'field-id': 1000,
          name: 'prefix',
          transform: 'truncate[2]',
        },
      ],
    };
    const bom = '\uFEFFzone';
    let table = await local(t, {
      formatVersion: 2,
      partitionSpec: spec,
      properties: { 'commit.manifest-merge.enabled': 'false' },
    });
    const mixed = await table.append([
      row(1, 'apple'),
      row(2, 'banana'),
      row(3, bom),
    ]);
    const cherry = await mixed.append([row(4, 'cherry')]);
    table = await cherry.updateSchema({
      ...schema,
      fields: [schema.fields[0], { ...schema.fields[1], name: 'label' }],
    });
    table = await table.updatePartitionSpec([
      {
        'source-id': 2,
        'field-id': 1001,
        name: 'exact',
        transform: 'identity',
      },
    ]);
    table = await table.append([
      { id: 5n, label: bom },
      { id: 6n, label: 'date' },
    ]);
    const [deleted] = await table.planFiles({
      where: { op: 'eq', column: 'id', value: 5n },
    });
    table = await table.deletePositions([
      { path: deleted.file.path, position: 0 },
    ]);

    const snapshot = selectSnapshot(table.metadata);
    const manifests = await loadSnapshotManifests(localFileIO, snapshot);
    const mixedManifest = manifests.find(
      (manifest) =>
        manifest.snapshotId === mixed.metadata['current-snapshot-id'],
    );
    const skipped = manifests.find(
      (manifest) =>
        manifest.snapshotId === cherry.metadata['current-snapshot-id'],
    );
    const deleteManifest = manifests.find((manifest) => manifest.content === 1);
    const entries = readManifest(
      await localFileIO.read(mixedManifest.path),
      mixedManifest,
      spec,
    );
    const bytes = encodeManifest(
      { version: 2, schema, spec, content: 0 },
      Array.from(entries, (entry) => ({
        ...entry,
        file: {
          ...entry.file,
          lowerBounds: null,
          upperBounds: null,
          nullCounts: null,
        },
      })),
    );
    mixedManifest.length = BigInt(bytes.length);
    mixedManifest.partitions = null;
    const list = encodeManifestList(
      2,
      snapshot['snapshot-id'],
      snapshot['parent-snapshot-id'],
      snapshot['sequence-number'],
      manifests,
    );
    const opened = new Set();
    const scan = await IcebergTable.fromMetadata(table.metadataLocation, {
      read(path) {
        opened.add(path);
        if (path === snapshot['manifest-list']) {
          return Promise.resolve(list);
        }
        if (path === mixedManifest.path) {
          return Promise.resolve(bytes);
        }
        return localFileIO.read(path);
      },
    });
    const where = { op: 'in', column: 'label', values: ['apple', bom] };
    const tasks = await scan.planFiles({ where });
    assert.equal(tasks.length, 3);
    assert.deepEqual(
      tasks.map((task) => task.deletes.length).sort(),
      [0, 0, 1],
    );
    assert.ok(opened.has(mixedManifest.path));
    assert.ok(opened.has(deleteManifest.path));
    assert.ok(!opened.has(skipped.path));
    assert.deepEqual(sorted(await Array.fromAsync(scan.scan({ where }))), [
      { id: 1n, label: 'apple' },
      { id: 3n, label: bom },
    ]);
  },
);

test(
  'keeps legacy time partitions, unknown NaN counts and promoted partition types',
  () => {
    const fields = [
      { id: 1, name: 'when', type: 'timestamp', required: false },
      { id: 2, name: 'weight', type: 'double', required: false },
      { id: 3, name: 'id', type: 'long', required: false },
    ];
    const spec = {
      'spec-id': 0,
      fields: [
        { 'source-id': 1, 'field-id': 1000, name: 'd', transform: 'day' },
        { 'source-id': 2, 'field-id': 1001, name: 'w', transform: 'identity' },
        {
          'source-id': 3,
          'field-id': 1002,
          name: 'i',
          transform: 'truncate[3]',
        },
      ],
    };
    const project = (predicate, changed = []) =>
      bindPredicate({ ...schema, fields }, predicate).project(
        spec,
        new Set(changed),
      );
    for (const [op, value] of [
      ['eq', -1n],
      ['lt', 0n],
    ]) {
      const filter = project({ op, column: 'when', value });
      assert.ok(filter({ d: -1 }));
      assert.ok(filter({ d: 0 }));
      assert.ok(!filter({ d: 1 }));
    }
    const filter = project({ op: 'is-nan', column: 'weight' });
    const absent = {
      containsNull: true,
      containsNaN: null,
      lowerBound: null,
      upperBound: null,
    };
    assert.ok(filter([absent, absent, absent]));
    assert.ok(!filter([absent, { ...absent, containsNaN: false }, absent]));
    assert.ok(filter({ w: NaN }));
    assert.ok(!filter({ w: -0 }));

    const min = -9_223_372_036_854_775_808n;
    assert.ok(
      project({ op: 'lt', column: 'id', value: min + 1n })({
        i: applyTransform('truncate[3]', 'long', min),
      }),
    );
    assert.ok(
      project(
        { op: 'eq', column: 'id', value: -2147483648n },
        [3],
      )({ i: 2147483647 }),
    );
  },
);

test(
  'sorts and bounds streamed batches, then removes a file while preserving time travel',
  async (t) => {
    const initial = await local(t, { formatVersion: 3 });
    const sortedTable = await initial.updateSortOrder([
      {
        'source-id': 1,
        transform: 'identity',
        direction: 'asc',
        'null-order': 'nulls-last',
      },
    ]);
    const a = await sortedTable.append(
      (async function* () {
        const reused = { id: 0n, message: 'stream' };
        for (const id of [2n, 1n, 4n, 3n]) {
          reused.id = id;
          yield reused;
        }
      })(),
      { maxRowsPerFile: 2 },
    );
    const before = a.metadata['current-snapshot-id'];
    const planned = await a.planFiles();
    assert.equal(planned.length, 2);
    assert.ok(
      planned.every(
        (task) => task.file.sortOrderId === 1 && task.file.recordCount === 2n,
      ),
    );
    assert.deepEqual(
      await Array.fromAsync(a.scan()),
      [1, 2, 3, 4].map((id) => row(id, 'stream')),
    );
    const b = await a.removeFiles([planned[0].file.path]);
    assert.deepEqual(
      await Array.fromAsync(b.scan()),
      [3, 4].map((id) => row(id, 'stream')),
    );
    assert.deepEqual(
      await Array.fromAsync(b.scan({ snapshotId: before })),
      [1, 2, 3, 4].map((id) => row(id, 'stream')),
    );
    assert.equal((await readdir(join(b.directory, 'data'))).length, 2);
  },
);

test(
  'writes equivalent Avro defaults without rounding an optional long or flattening nested defaults',
  () => {
    const schema = {
      type: 'struct',
      'schema-id': 0,
      fields: [
        {
          id: 1,
          name: 'id',
          type: 'long',
          required: false,
          'write-default': 9223372036854775807n,
        },
        {
          id: 2,
          name: 'bytes',
          type: 'fixed[2]',
          required: false,
          'write-default': 'ff11',
        },
        {
          id: 3,
          name: 'nested',
          required: false,
          'write-default': {},
          type: {
            type: 'struct',
            fields: [
              {
                id: 4,
                name: 's',
                type: 'string',
                required: true,
                'write-default': 'foo',
              },
            ],
          },
        },
      ],
    };
    const avro = decodeAvro(
      encodeRows(schema, [{}, { id: null, bytes: null, nested: null }]),
    );
    assert.equal(avro.schema.fields[0].default, 9223372036854775807n);
    assert.deepEqual(
      [...decodeRows(avro, schema)],
      [
        {
          id: 9223372036854775807n,
          bytes: Buffer.from([255, 17]),
          nested: { s: 'foo' },
        },
        { id: null, bytes: null, nested: null },
      ],
    );
    assert.equal(
      bucketHash('decimal(9,2)', '1.420E+1'),
      bucketHash('decimal(9,2)', '14.20'),
    );
  },
);

for (const formatVersion of [1, 2, 3]) {
  test(`atomically replaces touched partitions in v${formatVersion}`, async (
    t) => {
    let start = await local(t, {
      formatVersion,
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
    start = await start.append([row(1, 'a'), row(2, 'a'), row(3, 'b')]);
    if (formatVersion !== 1) {
      const target = (await start.planFiles()).find(
        (task) => task.file.partition.part === 'a',
      );
      start = await start.deletePositions([
        { path: target.file.path, position: 0 },
      ]);
    }
    const before = start.metadata['current-snapshot-id'];
    const originalRows = sorted(await Array.fromAsync(start.scan()));
    const unrelated = await start.append([row(4, 'b')], { format: 'avro' });
    const replaced = await start.replacePartitions([row(5, 'a'), row(6, 'a')], {
      maxRowsPerFile: 1,
    });
    const summary = replaced.metadata.snapshots.at(-1).summary;
    assert.equal(summary.operation, 'overwrite');
    assert.equal(summary['replace-partitions'], 'true');
    assert.equal(summary['deleted-data-files'], '1');
    assert.equal(
      summary['removed-delete-files'],
      formatVersion === 1 ? '0' : '1',
    );
    assert.equal(
      replaced.metadata.snapshots.at(-1)['parent-snapshot-id'],
      unrelated.metadata['current-snapshot-id'],
    );
    assert.deepEqual(sorted(await Array.fromAsync(replaced.scan())), [
      row(3, 'b'),
      row(4, 'b'),
      row(5, 'a'),
      row(6, 'a'),
    ]);
    assert.deepEqual(
      sorted(await Array.fromAsync(replaced.scan({ snapshotId: before }))),
      originalRows,
    );
    assert.ok(
      (await replaced.planFiles()).every((task) => task.deletes.length === 0),
    );
    if (formatVersion === 3) {
      const lineage = sorted(
        await Array.fromAsync(replaced.scan({ lineage: true })),
      );
      assert.deepEqual(
        lineage.map((item) => item._row_id),
        [2n, 3n, 4n, 5n],
      );
    }
    const conflict = await replaced.append([row(7, 'a')]);
    const files = await storedDataFiles(conflict);
    const manifests = (
      await readdir(join(conflict.directory, 'metadata'))
    ).sort();
    await assert.rejects(
      replaced.replacePartitions([row(8, 'a')]),
      (error) =>
        error instanceof CommitConflictError &&
        /changed in a replaced partition/.test(error.message),
    );
    assert.deepEqual(await storedDataFiles(conflict), files);
    assert.deepEqual(
      (await readdir(join(conflict.directory, 'metadata'))).sort(),
      manifests,
    );
    const retried = await replaced.replacePartitions([row(9, 'a')], {
      conflict: 'replace-latest',
    });
    assert.deepEqual(sorted(await Array.fromAsync(retried.scan())), [
      row(3, 'b'),
      row(4, 'b'),
      row(9, 'a'),
    ]);
    assert.equal(await retried.replacePartitions([]), retried);
  });
}

test(
  'replaces an integer zero partition when the input is negative zero',
  async (t) => {
    const root = await mkdtemp(join(tmpdir(), 'iceberg-zero-partition-'));
    t.after(() => rm(root, { recursive: true, force: true }));
    const typed = {
      ...schema,
      fields: [
        ...schema.fields,
        { id: 3, name: 'key', type: 'int', required: true },
      ],
    };
    const partitionSpec = {
      'spec-id': 0,
      fields: [
        {
          'source-id': 3,
          'field-id': 1000,
          name: 'part',
          transform: 'identity',
        },
      ],
    };
    for (const formatVersion of [1, 2, 3]) {
      for (const format of ['avro', 'parquet']) {
        let table = await LocalTable.create(
          join(root, `${formatVersion}-${format}`),
          typed,
          { formatVersion, partitionSpec },
        );
        table = await table.append(
          [
            { ...row(1, 'old'), key: 0 },
            { ...row(2, 'keep'), key: 1 },
          ],
          { format },
        );
        const previous = table.metadata['current-snapshot-id'];
        table = await table.replacePartitions([{ ...row(3, 'new'), key: -0 }], {
          format,
        });
        assert.deepEqual(sorted(await Array.fromAsync(table.scan())), [
          { ...row(2, 'keep'), key: 1 },
          { ...row(3, 'new'), key: 0 },
        ]);
        assert.deepEqual(
          sorted(await Array.fromAsync(table.scan({ snapshotId: previous }))),
          [
            { ...row(1, 'old'), key: 0 },
            { ...row(2, 'keep'), key: 1 },
          ],
        );
      }
    }
  },
);

test(
  'partition replacement skips manifests outside the target tuples and reads incomplete summaries',
  async (t) => {
    const partitionSpec = {
      'spec-id': 0,
      fields: [
        {
          'source-id': 2,
          'field-id': 1000,
          name: 'part',
          transform: 'identity',
        },
      ],
    };
    let table = await local(t, {
      formatVersion: 2,
      partitionSpec,
      properties: { 'commit.manifest-merge.enabled': 'false' },
    });
    const parent = new Map();
    for (const [index, partition] of ['a', 'b', 'c', 'd'].entries()) {
      table = await table.append([row(index, partition)], { format: 'avro' });
      const [manifest] = await loadSnapshotManifests(
        localFileIO,
        selectSnapshot(table.metadata),
        table.metadata,
      );
      parent.set(partition, manifest.path);
    }
    const snapshot = selectSnapshot(table.metadata);
    const manifests = await loadSnapshotManifests(
      localFileIO,
      snapshot,
      table.metadata,
    );
    const incomplete = manifests.find(
      (manifest) => manifest.path === parent.get('c'),
    ).partitions[0];
    incomplete.lowerBound = null;
    await writeFile(
      new URL(snapshot['manifest-list']),
      encodeManifestList(
        2,
        snapshot['snapshot-id'],
        snapshot['parent-snapshot-id'],
        snapshot['sequence-number'],
        manifests,
      ),
    );
    const reads = new Set();
    const read = localFileIO.read;
    t.mock.method(localFileIO, 'read', (path, signal) => {
      reads.add(path);
      return read(path, signal);
    });
    table = await table.replacePartitions([row(4, 'b'), row(5, 'c')], {
      format: 'avro',
    });
    assert.deepEqual(
      new Set([...parent.values()].filter((path) => reads.has(path))),
      new Set([parent.get('b'), parent.get('c')]),
    );
    assert.deepEqual(sorted(await Array.fromAsync(table.scan())), [
      row(0, 'a'),
      row(3, 'd'),
      row(4, 'b'),
      row(5, 'c'),
    ]);
  },
);

test('uses partition spec IDs and branch snapshots during replacement', async (
  t) => {
  const initialParts = [
    { 'source-id': 2, 'field-id': 1000, name: 'part', transform: 'identity' },
  ];
  let table = await local(t, {
    formatVersion: 3,
    partitionSpec: { 'spec-id': 0, fields: initialParts },
  });
  table = await table.append([row(1, 'a')]);
  table = await table.updatePartitionSpec([
    { ...initialParts[0], name: 'renamed' },
  ]);
  table = await table.append([row(2, 'a')]);
  table = await table.setRef('preview', table.metadata['current-snapshot-id']);
  table = await table.replacePartitions([row(3, 'a')], { branch: 'preview' });
  assert.deepEqual(sorted(await Array.fromAsync(table.scan())), [
    row(1, 'a'),
    row(2, 'a'),
  ]);
  assert.deepEqual(
    sorted(await Array.fromAsync(table.scan({ ref: 'preview' }))),
    [row(1, 'a'), row(3, 'a')],
  );
  table = await table.updatePartitionSpec([]);
  table = await table.replacePartitions([row(4, 'c')]);
  assert.deepEqual(await Array.fromAsync(table.scan()), [row(4, 'c')]);
});

for (const formatVersion of [1, 2, 3]) {
  test(`deletes matching visible rows atomically in v${formatVersion}`, async (
    t) => {
    let table = await local(t, {
      formatVersion,
      properties:
        formatVersion === 1 ? {} : { 'write.delete.mode': 'merge-on-read' },
    });
    table = await table.append([
      row(1, 'drop'),
      row(2, null),
      row(3, 'keep'),
      row(4, 'drop'),
    ]);
    const first = (await table.planFiles())[0].file.path;
    table = await table.append([row(5, 'other')], { format: 'avro' });
    if (formatVersion > 1) {
      table = await table.deletePositions([{ path: first, position: 0 }]);
    }
    const original = sorted(await Array.fromAsync(table.scan()));
    const before = table.metadata['current-snapshot-id'];
    const where = { op: 'eq', column: 'message', value: 'drop' };
    const changed = await table.deleteWhere(where);
    assert.deepEqual(sorted(await Array.fromAsync(changed.scan())), [
      row(2, null),
      row(3, 'keep'),
      row(5, 'other'),
    ]);
    assert.deepEqual(
      sorted(await Array.fromAsync(changed.scan({ snapshotId: before }))),
      original,
    );
    assert.equal(await changed.deleteWhere(where), changed);
    const tasks = await changed.planFiles();
    const retained = tasks.find((task) => task.file.path === first);
    if (formatVersion === 1) {
      assert.equal(retained, undefined);
      assert.equal(
        changed.metadata.snapshots.at(-1).summary.operation,
        'overwrite',
      );
      const all = await changed.deleteWhere({
        op: 'gte',
        column: 'id',
        value: 2n,
      });
      assert.equal(all.metadata.snapshots.at(-1).summary.operation, 'delete');
      assert.deepEqual(await all.planFiles(), []);
    } else if (formatVersion === 2) {
      assert.deepEqual(
        retained.deletes.map(({ file }) => [file.format, file.recordCount]),
        [
          ['PARQUET', 1n],
          ['PARQUET', 1n],
        ],
      );
    } else {
      assert.deepEqual(
        retained.deletes.map(({ file }) => [file.format, file.recordCount]),
        [['PUFFIN', 2n]],
      );
      const visible = sorted(
        await Array.fromAsync(changed.scan({ lineage: true })),
      );
      assert.deepEqual(
        visible.map((row) => [row._row_id, row._last_updated_sequence_number]),
        [
          [1n, 1n],
          [2n, 1n],
          [4n, 2n],
        ],
      );
    }
  });
}

test(
  'retires fully migrated position files and removes vectors with their data files',
  async (t) => {
    let table = await local(t, {
      formatVersion: 2,
      properties: { 'write.delete.mode': 'merge-on-read' },
    });
    table = await table.append([row(1), row(2), row(3)]);
    const path = (await table.planFiles())[0].file.path;
    table = await table.deletePositions([{ path, position: 0 }]);
    table = await table.upgrade(3);
    table = await table.deleteWhere({ op: 'eq', column: 'id', value: 2n });
    const snapshot = table.metadata['current-snapshot-id'];
    const activeDeletes = async (table) => {
      const descriptors = await loadSnapshotManifests(
        localFileIO,
        selectSnapshot(table.metadata),
      );
      const files = [];
      for (const descriptor of descriptors.filter(
        (manifest) => manifest.content === 1,
      )) {
        const entries = readManifest(
          await localFileIO.read(descriptor.path),
          descriptor,
          { 'spec-id': 0, fields: [] },
        );
        for (const entry of entries) {
          if (entry.status !== EntryStatus.Deleted) {
            files.push(entry.file);
          }
        }
      }
      return files;
    };
    assert.deepEqual(
      (await activeDeletes(table)).map((file) => [
        file.format,
        file.recordCount,
      ]),
      [['PUFFIN', 2n]],
    );
    table = await table.removeFiles([path]);
    assert.deepEqual(await activeDeletes(table), []);
    assert.deepEqual(
      await Array.fromAsync(table.scan({ snapshotId: snapshot })),
      [row(3)],
    );
  },
);

test(
  'cleans up a v1 predicate rewrite after a matching concurrent append',
  async (t) => {
    const initial = await local(t, { formatVersion: 1 });
    const current = await initial.append([row(1), row(2)]);
    const concurrent = await current.append([row(1), row(3)]);
    const files = (await readdir(join(concurrent.directory, 'data'))).sort();
    await assert.rejects(
      current.deleteWhere({ op: 'eq', column: 'id', value: 1n }),
      CommitConflictError,
    );
    assert.deepEqual(
      (await readdir(join(concurrent.directory, 'data'))).sort(),
      files,
    );
    assert.deepEqual(
      sorted(await Array.fromAsync((await concurrent.refresh()).scan())),
      [row(1), row(1), row(2), row(3)],
    );
  },
);

for (const formatVersion of [1, 2, 3]) {
  test(`compacts selected files and preserves visible rows in v${formatVersion
    }`, async (t) => {
    let table = await local(t, { formatVersion });
    table = await table.append([row(1), row(2)], { format: 'avro' });
    const first = (await table.planFiles())[0].file.path;
    table = await table.append([row(3), row(4)]);
    const second = (await table.planFiles()).find(
      (task) => task.file.path !== first,
    ).file.path;
    table = await table.append([row(5), row(6)]);
    const outside = (await table.planFiles()).find(
      (task) => ![first, second].includes(task.file.path),
    ).file.path;
    if (formatVersion >= 2) {
      table = await table.deletePositions([{ path: second, position: 0 }]);
      table = await table.deleteEqual(['id'], [{ id: 1n }, { id: 5n }]);
    }
    const lineage = formatVersion === 3;
    const expected = sorted(await Array.fromAsync(table.scan({ lineage })));
    const before = table.metadata['current-snapshot-id'];
    const compacted = await table.compact({
      paths: [first, second],
      format: 'avro',
    });
    assert.equal(
      compacted.metadata.snapshots.at(-1).summary.operation,
      'replace',
    );
    assert.deepEqual(
      sorted(await Array.fromAsync(compacted.scan({ lineage }))),
      expected,
    );
    assert.deepEqual(
      sorted(
        await Array.fromAsync(compacted.scan({ snapshotId: before, lineage })),
      ),
      expected,
    );
    const tasks = await compacted.planFiles();
    assert.equal(tasks.length, 2);
    assert.equal(
      tasks.find((task) => task.file.path === outside).deletes.length,
      formatVersion > 1 ? 1 : 0,
    );
    assert.deepEqual(
      tasks.find((task) => task.file.path !== outside).deletes,
      [],
    );
    assert.equal(
      compacted.metadata.snapshots.at(-1).summary['removed-delete-files'],
      formatVersion > 1 ? '1' : '0',
    );
    const whole = await compacted.compact({
      selection: { rewriteAll: true },
      format: 'parquet',
    });
    assert.deepEqual(
      sorted(await Array.fromAsync(whole.scan({ lineage }))),
      expected,
    );
    assert.equal((await whole.planFiles()).length, 1);
    if (formatVersion > 1) {
      assert.equal(
        whole.metadata.snapshots.at(-1).summary['removed-delete-files'],
        '1',
      );
    }
    assert.equal(await whole.compact({ paths: [] }), whole);
    await assert.rejects(
      whole.compact({ paths: [first] }),
      /No live data file/,
    );
    const ahead = await whole.append([row(7)]);
    const files = (await readdir(join(ahead.directory, 'data'))).sort();
    await assert.rejects(
      whole.compact({ selection: { rewriteAll: true }, retries: 0 }),
      CommitConflictError,
    );
    assert.deepEqual(
      (await readdir(join(ahead.directory, 'data'))).sort(),
      files,
    );
  });
}

test(
  'keeps migrated partition deletes and preserves user columns sharing lineage names',
  async (t) => {
    const dir = await mkdtemp(join(tmpdir(), 'iceberg-compaction-lineage-'));
    t.after(() => rm(dir, { force: true, recursive: true }));
    const partitionSpec = {
      'spec-id': 0,
      fields: [
        {
          'source-id': 1,
          'field-id': 1000,
          name: 'part',
          transform: 'identity',
        },
      ],
    };
    const fields = [
      { id: 1, name: 'part', type: 'int', required: true },
      { id: 2, name: '_row_id', type: 'string', required: true },
    ];
    let table = await LocalTable.create(
      dir,
      { type: 'struct', 'schema-id': 0, fields },
      { formatVersion: 3, partitionSpec },
    );
    table = await table.append([
      { part: 7, _row_id: 'drop' },
      { part: 7, _row_id: 'keep' },
    ]);
    table = await table.updateSchema({
      ...table.schema,
      fields: [{ ...fields[0], type: 'long' }, fields[1]],
    });
    const [task] = await table.planFiles();
    table = await table.deletePositions([
      { path: task.file.path, position: 0n },
    ]);
    const expected = [
      {
        part: 7n,
        _row_id: 'keep',
        _row_id_: 1n,
        _last_updated_sequence_number: 1n,
      },
    ];
    assert.deepEqual(
      await Array.fromAsync(table.scan({ lineage: true })),
      expected,
    );
    table = await table.compact({ selection: { rewriteAll: true } });
    assert.deepEqual(
      await Array.fromAsync(table.scan({ lineage: true })),
      expected,
    );
  },
);

test('reads small local Arrow files in plan order', async (t) => {
  const { scanArrow } = await import('../../dist/entrypoints/arrow.js');
  const empty = await local(t, { formatVersion: 3 });
  const rows = Array.from({ length: 12 }, (_, id) => row(id));
  const table = await empty.append(rows, { maxRowsPerFile: 1 });
  const options = { columns: ['id', '_row_id'], batchSize: 1 };
  const batches = (fileConcurrency) => Array.fromAsync(
    scanArrow(table, { ...options, fileConcurrency }),
    (batch) => batch.get(0),
  );
  const serial = await batches(1);
  assert.equal(serial.length, rows.length);

  const interrupted = scanArrow(table, options);
  const first = await interrupted.next();
  assert.deepEqual(first.value.get(0), serial[0]);
  await interrupted.return();
  assert.deepEqual(await batches(), serial);
});

test('preserves v3 Arrow lineage across deletion-vector gaps', async (t) => {
  const { scanArrow } = await import('../../dist/entrypoints/arrow.js');
  let table = await local(t, { formatVersion: 3 });
  table = await table.append(Array.from({ length: 10 }, (_, id) => row(id)));
  const [{ file }] = await table.planFiles();
  table = await table.deletePositions([0n, 3n, 4n, 8n].map((position) =>
    ({ path: file.path, position }),
  ));

  async function read(limit) {
    const rows = [];
    const columns = ['id', '_row_id', '_last_updated_sequence_number'];
    const options = { columns, batchSize: 3, limit };
    for await (const batch of scanArrow(table, options)) {
      const values = columns.map((name) => batch.getChild(name).toArray());
      for (let index = 0; index < batch.numRows; index++) {
        rows.push(values.map((column) => column[index]));
      }
    }
    return rows;
  }

  const rows = [1n, 2n, 5n, 6n, 7n, 9n].map((id) => [id, id, 1n]);
  assert.deepEqual(await read(), rows);
  assert.deepEqual(await read(4), rows.slice(0, 4));

  table = await table.deleteEqual(['id'], [{ id: 5n }]);
  assert.deepEqual(await read(), rows.filter(([id]) => id !== 5n));
});

test('assembles Arrow int and lineage buffers across deletion gaps', async (t) => {
  const { scanArrow } = await import('../../dist/entrypoints/arrow.js');
  const directory = await mkdtemp(join(tmpdir(), 'iceberg-arrow-deletes-'));
  t.after(() => rm(directory, { force: true, recursive: true }));
  const shape = {
    ...schema,
    fields: [{ ...schema.fields[0], type: 'int' }],
  };
  let table = await LocalTable.create(directory, shape, { formatVersion: 3 });
  table = await table.append(Array.from({ length: 10 }, (_, id) => ({ id })));
  const [{ file }] = await table.planFiles();
  table = await table.deletePositions(
    [0n, 3n, 4n, 8n].map((position) => ({ path: file.path, position })),
  );
  const columns = ['id', '_row_id', '_last_updated_sequence_number'];
  const batches = await Array.fromAsync(scanArrow(table, {
    columns, batchSize: 3,
  }));
  assert.deepEqual(batches.map((batch) => batch.numRows), [3, 3]);
  assert.deepEqual(batches.flatMap((batch) => batch.toArray().map(
    (row) => columns.map((name) => row[name]),
  )), [
    [1, 1n, 1n], [2, 2n, 1n], [5, 5n, 1n],
    [6, 6n, 1n], [7, 7n, 1n], [9, 9n, 1n],
  ]);
});

test(
  'preserves v3 lineage through projected page pruning across upgraded and native Parquet files',
  async (t) => {
    const dir = await mkdtemp(join(tmpdir(), 'iceberg-batched-lineage-'));
    t.after(() => rm(dir, { force: true, recursive: true }));
    const shape = {
      ...schema,
      fields: [schema.fields[0], { ...schema.fields[1], name: '_row_id' }],
    };
    const values = Array.from({ length: 32 }, (_, id) => ({
      id: BigInt(id),
      _row_id: 'original-' + id,
    }));
    let table = await LocalTable.create(dir, shape, {
      formatVersion: 2,
      properties: {
        'write.parquet.page-row-limit': '4',
        'write.parquet.page-index-enabled': 'true',
      },
    });
    table = await table.append(values.slice(0, 12));
    const oldSnapshot = table.metadata['current-snapshot-id'];
    table = await table.upgrade(3);
    table = await table.append(values.slice(12));
    const nativeSnapshot = table.metadata.snapshots.at(-1);
    const tasks = await table.planFiles();
    const { file: native } = tasks.find(
      (task) => task.dataSequenceNumber === nativeSnapshot['sequence-number'],
    );
    const legacy = tasks.find((task) => task.file.path !== native.path);
    assert.ok(legacy.file.firstRowId >= native.firstRowId + native.recordCount);
    table = await table.deletePositions([{ path: native.path, position: 5n }]);
    table = await table.updateWhere(
      { op: 'eq', column: 'id', value: 24n },
      { _row_id: 'updated' },
    );
    const rewriteSequence = table.metadata.snapshots.at(-1)['sequence-number'];
    const query = {
      columns: ['id'],
      lineage: true,
      where: { op: 'in', column: 'id', values: [5n, 17n, 24n, 29n] },
    };
    const historical = await Array.fromAsync(
      table.scan({ ...query, snapshotId: oldSnapshot }),
    );
    assert.deepEqual(historical, [
      { id: 5n, _row_id_: null, _last_updated_sequence_number: null },
    ]);
    assert.deepEqual(sorted(await Array.fromAsync(table.scan(query))), [
      {
        id: 5n,
        _row_id_: legacy.file.firstRowId + 5n,
        _last_updated_sequence_number: legacy.dataSequenceNumber,
      },
      {
        id: 24n,
        _row_id_: native.firstRowId + 12n,
        _last_updated_sequence_number: rewriteSequence,
      },
      {
        id: 29n,
        _row_id_: native.firstRowId + 17n,
        _last_updated_sequence_number: nativeSnapshot['sequence-number'],
      },
    ]);
    const appends = await Array.fromAsync(
      table.scanAppends({
        ...query,
        fromSnapshotExclusive: oldSnapshot,
        toSnapshot: nativeSnapshot['snapshot-id'],
      }),
    );
    assert.deepEqual(
      sorted(appends),
      [17n, 24n, 29n].map((id) => ({
        id,
        _row_id_: native.firstRowId + id - 12n,
        _last_updated_sequence_number: nativeSnapshot['sequence-number'],
      })),
    );

    const compacted = await table.compact({ selection: { rewriteAll: true } });
    const after = sorted(
      await Array.fromAsync(compacted.scan({ lineage: true })),
    );
    const before = sorted(await Array.fromAsync(table.scan({ lineage: true })));
    assert.deepEqual(after, before);
    assert.equal(new Set(after.map((row) => row._row_id_)).size, 31);
  },
);

test(
  'compacts an upgraded branch under the current spec and sort order',
  async (t) => {
    let table = await local(t, { formatVersion: 2 });
    table = await table.append(
      [row(4), row(2), row(6), row(5), row(3), row(1)],
      {
        maxRowsPerFile: 2,
      },
    );
    const original = table.metadata['current-snapshot-id'];
    table = await table.upgrade(3);
    table = await table.updatePartitionSpec([
      { 'source-id': 2, 'field-id': 1000, name: 'part', transform: 'identity' },
    ]);
    table = await table.updateSortOrder([
      {
        'source-id': 1,
        transform: 'identity',
        direction: 'asc',
        'null-order': 'nulls-last',
      },
    ]);
    table = await table.setRef('preview', original);
    const compacted = await table.compact({
      selection: { rewriteAll: true },
      branch: 'preview',
      maxRowsPerFile: 2,
    });
    const main = sorted(
      await Array.fromAsync(compacted.scan({ lineage: true })),
    );
    const preview = sorted(
      await Array.fromAsync(compacted.scan({ ref: 'preview', lineage: true })),
    );
    assert.deepEqual(
      preview.map((row) => row.id),
      main.map((row) => row.id),
    );
    assert.ok(main.every((row) => row._row_id === null));
    assert.equal(new Set(preview.map((row) => row._row_id)).size, 6);
    assert.ok(preview.every((row) => typeof row._row_id === 'bigint'));
    assert.equal(compacted.metadata['current-snapshot-id'], original);
    assert.ok(
      (await compacted.planFiles({ ref: 'preview' })).every(
        (task) =>
          task.specId === 1 &&
          task.file.sortOrderId === 1 &&
          task.file.recordCount === 2n,
      ),
    );
  },
);

test(
  'metadata cleanup preserves the schema of a source used by retained partition specs',
  async (t) => {
    let table = await local(t, { formatVersion: 3 });
    const label = { id: 3, name: 'label', type: 'string', required: false };
    table = await table.updateSchema({
      ...schema,
      fields: [...schema.fields, label],
    });
    const historicalSchemaId = table.schema['schema-id'];
    table = await table.updatePartitionSpec([
      { 'source-id': 2, name: 'part', transform: 'identity' },
    ]);
    table = await table.append([row(1, 'retired')]);
    table = await table.updatePartitionSpec([]);
    table = await table.updateSchema({
      ...schema,
      fields: [schema.fields[0], label],
    });
    table = await table.append([{ id: 2n }]);
    const before = await table.computePartitionStatistics();
    const cleaned = await table.expireSnapshots({
      olderThan: Date.now() + 1000,
      cleanExpiredMetadata: true,
    });
    assert.equal(cleaned.metadata.snapshots.length, 1);
    assert.deepEqual(
      cleaned.metadata.schemas.map((schema) => schema['schema-id']),
      [historicalSchemaId, table.schema['schema-id']],
    );
    const counts = (statistics) =>
      statistics.map(({
        partition, spec_id: specId, total_record_count: totalRecordCount,
      }) => [
        partition,
        specId,
        totalRecordCount,
      ]);
    assert.deepEqual(
      counts(await cleaned.computePartitionStatistics()),
      counts(before),
    );
    assert.deepEqual(
      sorted(await Array.fromAsync(cleaned.scan({ columns: ['id'] }))),
      [{ id: 1n }, { id: 2n }],
    );
  },
);

test(
  'counts partition statistics from manifests or scans when requested',
  async (t) => {
    let table = await local(t, { formatVersion: 3 });
    table = await table.updatePartitionSpec([
      { 'source-id': 2, 'field-id': 1000, name: 'part', transform: 'identity' },
    ]);
    table = await table.append([
      row(1, 'a'),
      row(2, 'a'),
      row(3, 'b'),
      row(4, 'b'),
      row(5, null),
    ]);
    const replaced = (await table.planFiles()).find(
      (task) => task.file.partition.part === 'a',
    );
    table = await table.deletePositions([
      { path: replaced.file.path, position: 0 },
    ]);
    const vectorSnapshot = table.metadata['current-snapshot-id'];
    const part = (statistics, name) =>
      statistics.find(
        (item) => item.spec_id === 1 && item.partition.part === name,
      );
    const before = await table.computePartitionStatistics();
    assert.deepEqual(
      before.map((item) => [item.partition.part, item.total_record_count]),
      [
        [null, 1n],
        ['a', 1n],
        ['b', 2n],
      ],
    );
    assert.equal(part(before, 'a').dv_count, 1);
    assert.equal(part(before, 'a').position_delete_record_count, 1n);
    assert.equal(part(before, 'a').position_delete_file_count, 0);
    table = await table.writePartitionStatistics({ format: 'avro' });
    assert.deepEqual(await table.readPartitionStatistics(), before);
    table = await table.deleteEqual(['id'], [{ id: 3n }]);
    const metadataOnly = await IcebergTable.fromMetadata(
      table.metadataLocation,
      {
        read(location) {
          assert.ok(
            !location.includes('/data/'),
            'metadata-only statistics opened a data or delete file',
          );
          return localFileIO.read(location);
        },
      },
    );
    const approximate = await metadataOnly.computePartitionStatistics();
    assert.deepEqual(
      approximate
        .filter((item) => item.spec_id === 1)
        .map((item) => item.total_record_count),
      [1n, 1n, null],
    );
    assert.equal(
      approximate.find((item) => item.spec_id === 0)
        .equality_delete_record_count,
      1n,
    );
    const exact = await table.computePartitionStatistics({ exact: true });
    assert.deepEqual(
      exact
        .filter((item) => item.spec_id === 1)
        .map((item) => item.total_record_count),
      [1n, 1n, 1n],
    );
    table = await table.writePartitionStatistics({
      exact: true,
      format: 'parquet',
    });
    assert.deepEqual(await table.readPartitionStatistics(), exact);
    assert.deepEqual(
      await table.readPartitionStatistics({ snapshotId: vectorSnapshot }),
      before,
    );
    assert.equal(table.metadata['partition-statistics'].length, 2);
  },
);

test(
  'projects historical partition statistics by field ID after spec evolution',
  async (t) => {
    const fields = [
      {
        'source-id': 2,
        'field-id': 1000,
        name: 'old_part',
        transform: 'identity',
      },
    ];
    let table = await local(t, {
      formatVersion: 2,
      partitionSpec: { 'spec-id': 0, fields },
    });
    table = await table.append([row(1, 'old')]);
    const snapshotId = table.metadata['current-snapshot-id'];
    table = await table.writePartitionStatistics({ format: 'avro' });
    table = await table.upgrade(3);
    table = await table.updatePartitionSpec([
      { ...fields[0], name: 'part' },
      {
        'source-id': 1,
        'field-id': 1001,
        name: 'bucket',
        transform: 'bucket[4]',
      },
    ]);
    table = await table.append([row(2, 'new')]);
    assert.equal((await table.readPartitionStatistics()).length, 0);
    const [old] = await table.readPartitionStatistics({ snapshotId });
    assert.deepEqual(old.partition, { part: 'old', bucket: null });
    assert.equal(old.dv_count, 0);
    assert.equal(old.total_record_count, 1n);
    const current = await table.computePartitionStatistics();
    assert.deepEqual(
      current.map((item) => [item.spec_id, item.partition]),
      [
        [1, { part: 'new', bucket: applyTransform('bucket[4]', 'long', 2n) }],
        [0, { part: 'old', bucket: null }],
      ],
    );
  },
);

test(
  'round-trips v1 unpartitioned statistics and counts v2 legacy position deletes',
  async (t) => {
    const table = await local(t, { formatVersion: 1 });
    const wrote = await (
      await table.append([row(1), row(2)])
    ).writePartitionStatistics();
    const [original] = await wrote.readPartitionStatistics();
    assert.deepEqual(original.partition, {});
    assert.equal(original.total_record_count, 2n);
    assert.equal(original.dv_count, undefined);
    const v2 = await wrote.upgrade(2);
    const [task] = await v2.planFiles();
    const deleted = await v2.deletePositions([
      { path: task.file.path, position: 0 },
    ]);
    const [metadataOnly] = await deleted.computePartitionStatistics();
    const [exact] = await deleted.computePartitionStatistics({ exact: true });
    assert.equal(metadataOnly.total_record_count, null);
    assert.equal(exact.total_record_count, 1n);
    assert.equal(exact.position_delete_record_count, 1n);
  },
);

test(
  'keeps branch snapshots separate while allocating row IDs across the table',
  async (t) => {
    const initial = await local(t, { formatVersion: 3 });
    const a = await initial.append([row(1)]);
    const main = a.metadata['current-snapshot-id'];
    const branch = await a.setRef('dev', main);
    const b = await branch.append([row(2)], { branch: 'dev' });
    assert.equal(b.metadata['current-snapshot-id'], main);
    assert.equal(b.metadata['snapshot-log'].length, 1);
    assert.deepEqual(await Array.fromAsync(b.scan()), [row(1)]);
    assert.deepEqual(sorted(await Array.fromAsync(b.scan({ ref: 'dev' }))), [
      row(1),
      row(2),
    ]);
    const c = await b.append([row(3)]);
    const lineage = sorted(await Array.fromAsync(c.scan({ lineage: true })));
    assert.deepEqual(
      lineage.map((item) => [item.id, item._row_id]),
      [
        [1n, 0n],
        [3n, 2n],
      ],
    );
    assert.equal(c.metadata['next-row-id'], 3n);
  },
);

test(
  'expires snapshot metadata and old refs while retaining protected snapshots and files',
  async (t) => {
    let table = await local(t, { formatVersion: 3 });
    table = await table.append([row(1)]);
    const oldest = table.metadata['current-snapshot-id'];
    table = await table.append([row(2)]);
    const middle = table.metadata['current-snapshot-id'];
    table = await table.append([row(3)]);
    const head = table.metadata['current-snapshot-id'];
    table = await table.setRef('stable', oldest, 'tag');
    table = await table.setRef('temporary', middle, 'tag', { maxRefAgeMs: 1n });
    const cutoff = table.metadata['last-updated-ms'] + 100;
    const options = { olderThan: cutoff, now: cutoff };
    assert.deepEqual(planSnapshotExpiration(table.metadata, options), {
      snapshotIds: [middle],
      refNames: ['temporary'],
    });
    const expired = await table.expireSnapshots(options);
    assert.deepEqual(
      expired.metadata.snapshots.map((s) => s['snapshot-id']),
      [oldest, head],
    );
    assert.deepEqual(
      expired.metadata['snapshot-log'].map((entry) => entry['snapshot-id']),
      [head],
    );
    assert.equal(expired.metadata.refs.temporary, undefined);
    assert.equal(expired.metadata['next-row-id'], 3n);
    assert.deepEqual(await Array.fromAsync(expired.scan({ ref: 'stable' })), [
      row(1),
    ]);
    await assert.rejects(
      Array.fromAsync(expired.scan({ snapshotId: middle })),
      /Unknown snapshot/,
    );
    assert.deepEqual(sorted(await Array.fromAsync(expired.scan())), [
      row(1),
      row(2),
      row(3),
    ]);
    assert.equal((await readdir(join(expired.directory, 'data'))).length, 3);
    assert.equal(await expired.expireSnapshots(options), expired);
  },
);

test(
  'projected Parquet scans fetch ranges and skip bytes from unselected columns',
  async (t) => {
    let table = await local(t, { formatVersion: 3 });
    const wide = {
      ...schema,
      fields: [
        ...schema.fields,
        { id: 3, name: 'payload', type: 'binary', required: false },
      ],
    };
    table = await table.updateSchema(wide);
    const rows = Array.from({ length: 300 }, (_, i) => ({
      id: BigInt(i),
      message: String(i & 1),
      payload: randomBytes(4096),
    }));
    table = await table.append(rows);
    const [task] = await table.planFiles();
    let bytesRead = 0;
    const ranged = await IcebergTable.fromMetadata(table.metadataLocation, {
      read(path) {
        assert.notEqual(
          path,
          task.file.path,
          'scan fetched the entire Parquet object',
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
    const read = await Array.fromAsync(
      ranged.scan({
        columns: ['id'],
        where: { op: 'eq', column: 'message', value: '1' },
        lineage: true,
      }),
    );
    assert.deepEqual(
      read,
      rows
        .filter((record) => record.message === '1')
        .map(({ id }) => ({
          id,
          _row_id: id,
          _last_updated_sequence_number: 1n,
        })),
    );
    assert.ok(bytesRead > 0 && BigInt(bytesRead) < task.file.fileSize / 4n);
  },
);

test(
  'projects nested Parquet leaves and keeps predicate-only siblings out of the result',
  async (t) => {
    let table = await local(t, { formatVersion: 3 });
    const info = {
      id: 3,
      name: 'info',
      required: false,
      type: {
        type: 'struct',
        fields: [
          { id: 4, name: 'label', type: 'string', required: true },
          { id: 5, name: 'score', type: 'int', required: true },
          { id: 6, name: 'payload', type: 'binary', required: true },
        ],
      },
    };
    table = await table.updateSchema({
      ...schema,
      fields: [...schema.fields, info],
    });
    const rows = Array.from({ length: 250 }, (_, i) => ({
      id: BigInt(i),
      info:
        i % 5 === 0
          ? null
          : { label: 'item-' + i, score: i % 3, payload: randomBytes(4096) },
    }));
    table = await table.append(rows);
    const [task] = await table.planFiles();
    let bytesRead = 0;
    const ranged = await IcebergTable.fromMetadata(table.metadataLocation, {
      read(path) {
        assert.notEqual(path, task.file.path);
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
    const actual = await Array.fromAsync(
      ranged.scan({
        columns: ['id', ['info', 'label']],
        where: { op: 'eq', column: 'info.score', value: 1 },
      }),
    );
    assert.deepEqual(
      actual,
      rows
        .filter((row) => row.info?.score === 1)
        .map((row) => ({ id: row.id, info: { label: row.info.label } })),
    );
    assert.ok(bytesRead > 0 && BigInt(bytesRead) < task.file.fileSize / 4n);
    const withDefault = {
      ...info,
      type: {
        ...info.type,
        fields: [
          ...info.type.fields,
          {
            id: 7,
            name: 'generation',
            required: true,
            type: 'int',
            'initial-default': 3,
            'write-default': 3,
          },
        ],
      },
    };
    table = await table.updateSchema({
      ...schema,
      fields: [...schema.fields, withDefault],
    });
    assert.deepEqual(
      await Array.fromAsync(table.scan({ columns: ['info.generation'] })),
      rows.map((row) => ({
        info: row.info === null ? null : { generation: 3 },
      })),
    );
    assert.deepEqual(
      await Array.fromAsync(
        table.scan({
          columns: ['id'],
          where: { op: 'is-null', column: 'info.generation' },
        }),
      ),
      rows.filter((row) => row.info === null).map((row) => ({ id: row.id })),
    );
  },
);

test(
  'projects evolved Parquet names that overlap object prototype properties',
  async (t) => {
    const directory = await mkdtemp(
      join(tmpdir(), 'iceberg-parquet-property-names-'),
    );
    t.after(() => rm(directory, { recursive: true, force: true }));
    const details = {
      id: 3,
      name: 'details',
      required: true,
      type: {
        type: 'struct',
        fields: [{ id: 4, name: 'label', type: 'string', required: true }],
      },
    };
    const definition = { ...schema, fields: [...schema.fields, details] };
    let table = await LocalTable.create(directory, definition, {
      formatVersion: 3,
    });
    table = await table.append([
      { id: 1n, message: 'first', details: { label: 'one' } },
      { id: 2n, message: 'second', details: { label: 'two' } },
    ]);
    table = await table.updateSchema({
      ...definition,
      fields: [
        schema.fields[0],
        { ...schema.fields[1], name: '__proto__' },
        {
          ...details,
          type: {
            ...details.type,
            fields: [{ ...details.type.fields[0], name: 'constructor' }],
          },
        },
      ],
    });
    const rows = await Array.fromAsync(table.scan());
    assert.deepEqual(rows, [
      { id: 1n, ['__proto__']: 'first', details: { ['constructor']: 'one' } },
      { id: 2n, ['__proto__']: 'second', details: { ['constructor']: 'two' } },
    ]);
    assert.equal(Object.getPrototypeOf(rows[0]), Object.prototype);
    assert.equal(Object.getPrototypeOf(rows[0].details), Object.prototype);
    assert.ok(Object.hasOwn(rows[0], '__proto__'));
    assert.ok(Object.hasOwn(rows[0].details, 'constructor'));

    const updated = await table.updateWhere(
      { op: 'eq', column: 'id', value: 1n },
      { ['__proto__']: 'changed' },
    );
    assert.deepEqual(await Array.fromAsync(updated.scan()), [
      { ...rows[0], ['__proto__']: 'changed' },
      rows[1],
    ]);
    assert.deepEqual(await Array.fromAsync(table.scan()), rows);
  },
);

test(
  'resolves literal dots and uses nested filters for v1 rewrites and v3 updates',
  async (t) => {
    for (const formatVersion of [1, 3]) {
      let table = await local(t, { formatVersion });
      const info = {
        id: 3,
        name: 'info',
        required: false,
        type: {
          type: 'struct',
          fields: [
            { id: 4, name: 'code', type: 'string', required: true },
            { id: 5, name: 'code.label', type: 'string', required: false },
          ],
        },
      };
      const literal = {
        id: 6,
        name: 'info.code',
        type: 'string',
        required: false,
      };
      const evolved = { ...schema, fields: [...schema.fields, info, literal] };
      table = await table.updateSchema(evolved);
      table = await table.append(
        [
          {
            id: 1n,
            info: { code: 'match', 'code.label': 'first' },
            'info.code': 'literal',
          },
          {
            id: 2n,
            info: { code: 'skip', 'code.label': 'second' },
            'info.code': 'match',
          },
          { id: 3n, info: null, 'info.code': 'null parent' },
        ],
        { format: 'avro' },
      );
      const where = { op: 'eq', column: ['info', 'code'], value: 'match' };
      const values = await Array.fromAsync(
        table.scan({ columns: ['info.code', ['info', 'code.label']], where }),
      );
      assert.deepEqual(values, [
        { 'info.code': 'literal', info: { 'code.label': 'first' } },
      ]);
      const whole = await Array.fromAsync(
        table.scan({ columns: [['info', 'code'], 'info'], where }),
      );
      assert.deepEqual(whole, [
        { info: { code: 'match', 'code.label': 'first' } },
      ]);
      assert.deepEqual(
        await Array.fromAsync(
          table.scan({
            columns: ['id'],
            where: { op: 'eq', column: 'info.code', value: 'match' },
          }),
        ),
        [{ id: 2n }],
      );
      assert.equal(
        bindPredicate(evolved, {
          op: 'is-null',
          column: ['info', 'code'],
        }).mightMatch({
          recordCount: 3n,
          nullCounts: new Map([[4, 0n]]),
          valueCounts: new Map([[4, 2n]]),
        }),
        true,
      );
      table = await table.updateWhere(
        where,
        { message: 'updated' },
        { format: 'avro' },
      );
      table = await table.deleteWhere({
        op: 'is-null',
        column: ['info', 'code'],
      });
      assert.deepEqual(
        sorted(
          await Array.fromAsync(table.scan({ columns: ['id', 'message'] })),
        ),
        [
          { id: 1n, message: 'updated' },
          { id: 2n, message: null },
        ],
      );
    }
  },
);

test(
  'writes nested manifest metrics with safe truncation, defaults and per-column modes',
  async (t) => {
    let table = await local(t, { formatVersion: 3 });
    const label = 'a\u{10FFFF}tail';
    const overflow = '\u{10FFFF}\u{10FFFF}tail';
    const info = {
      id: 3,
      name: 'info',
      required: false,
      type: {
        type: 'struct',
        fields: [
          { id: 4, name: 'label', type: 'string', required: false },
          {
            id: 5,
            name: 'data',
            type: 'binary',
            required: false,
            'initial-default': '61ff65',
            'write-default': '61ff65',
          },
          { id: 6, name: 'score', type: 'double', required: false },
          { id: 7, name: 'overflow', type: 'string', required: false },
          {
            id: 8,
            name: 'items',
            required: false,
            type: {
              type: 'list',
              'element-id': 9,
              'element-required': true,
              element: 'int',
            },
          },
        ],
      },
    };
    table = await table.updateSchema({
      ...schema,
      fields: [...schema.fields, info],
    });
    table = await table.updateProperties({
      'write.metadata.metrics.default': 'truncate(2)',
      'write.metadata.metrics.column.message': 'none',
      'write.metadata.metrics.column.info.score': 'counts',
    });
    table = await table.append([
      {
        id: 1n,
        message: 'omitted from metrics',
        info: { label, score: NaN, overflow, items: [1, 2] },
      },
      { id: 2n, info: null },
    ]);
    const [{ file }] = await table.planFiles();
    const bounds = (map, id) => Buffer.from(map.get(id));
    assert.equal(bounds(file.lowerBounds, 4).toString(), 'a\u{10FFFF}');
    assert.equal(bounds(file.upperBounds, 4).toString(), 'b');
    assert.deepEqual(bounds(file.lowerBounds, 5), Buffer.of(0x61, 0xff));
    assert.deepEqual(bounds(file.upperBounds, 5), Buffer.of(0x62));
    assert.equal(file.valueCounts.get(5), 2n);
    assert.equal(file.nullCounts.get(5), 1n);
    assert.equal(file.nanCounts.get(6), 1n);
    assert.equal(file.lowerBounds.has(6), false);
    assert.equal(file.upperBounds.has(7), false);
    assert.equal(file.nullCounts.has(2), false);
    assert.equal(file.columnSizes.has(2), false);
    assert.equal(file.valueCounts.has(9), false);
    assert.ok(file.columnSizes.get(9) > 0n);
    const metadata = parquetMetadata(await localFileIO.read(file.path));
    const diskSize = metadata.row_groups
      .flatMap((group) => group.columns)
      .filter(
        (column) => column.meta_data.path_in_schema.join('.') === 'info.label',
      )
      .reduce(
        (size, column) => size + column.meta_data.total_compressed_size,
        0n,
      );
    assert.equal(file.columnSizes.get(4), diskSize);

    for (const [column, value] of [
      ['info.label', label],
      ['info.data', Buffer.of(0x61, 0xff, 0x65)],
      ['info.overflow', overflow],
    ]) {
      assert.deepEqual(
        await Array.fromAsync(
          table.scan({ where: { op: 'eq', column, value }, columns: ['id'] }),
        ),
        [{ id: 1n }],
      );
    }
    assert.deepEqual(
      await table.planFiles({
        where: { op: 'eq', column: 'info.label', value: 'not in this file' },
      }),
      [],
    );

    table = await table.updateProperties({
      'write.metadata.metrics.column.info.label': 'full',
    });
    const large = 'x'.repeat(5000);
    table = await table.append([{ id: 3n, info: { label: large } }], {
      format: 'avro',
    });
    const avro = (await table.planFiles()).find(
      (task) => task.file.format === 'AVRO',
    ).file;
    assert.equal(avro.columnSizes, null);
    assert.equal(bounds(avro.lowerBounds, 4).toString(), large);
  },
);

test(
  'uses Java metrics defaults for wide schemas and order-preserving sort fields',
  async (t) => {
    let table = await local(t);
    const info = {
      id: 3,
      name: 'info',
      required: false,
      type: {
        type: 'struct',
        fields: [
          { id: 4, name: 'sorted', type: 'string', required: false },
          { id: 5, name: 'unsorted', type: 'int', required: false },
        ],
      },
    };
    table = await table.updateSchema({
      ...schema,
      fields: [...schema.fields, info],
    });
    table = await table.updateSortOrder([
      {
        'source-id': 4,
        transform: 'identity',
        direction: 'asc',
        'null-order': 'nulls-first',
      },
    ]);
    table = await table.updateProperties({
      'write.metadata.metrics.max-inferred-column-defaults': '1',
    });
    const value = 'abcdefghijklmno🍵long';
    table = await table.append([
      {
        id: 1n,
        message: 'not inferred',
        info: { sorted: value, unsorted: 42 },
      },
    ]);
    const [{ file }] = await table.planFiles();
    assert.deepEqual([...file.valueCounts.keys()].sort(), [1, 4]);
    assert.equal(
      Buffer.from(file.lowerBounds.get(4)).toString(),
      'abcdefghijklmno🍵',
    );
    assert.equal(
      new TextDecoder().decode(file.upperBounds.get(4)),
      'abcdefghijklmno🍶',
    );
    table = await table.updateProperties({
      'write.metadata.metrics.default': 'none',
      'write.metadata.metrics.column.info.sorted': 'none',
    });
    table = await table.append([
      { id: 2n, message: 'never written to metrics', info: { sorted: value } },
    ]);
    const noMetrics = (await table.planFiles()).find(
      (task) => task.file.path !== file.path,
    ).file;
    for (const stats of [
      'columnSizes',
      'valueCounts',
      'nullCounts',
      'nanCounts',
      'lowerBounds',
      'upperBounds',
    ]) {
      assert.equal(noMetrics[stats], null);
    }
  },
);
