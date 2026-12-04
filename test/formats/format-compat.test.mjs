import assert from 'node:assert/strict';
import { mkdir, mkdtemp, readFile, rm, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { test } from 'node:test';
import { pathToFileURL } from 'node:url';
import {
  createMetadata,
  IcebergTable,
  RestCatalog,
  parseIcebergJson,
  parseMetadata,
  stringifyIcebergJson,
} from '../../dist/index.js';
import { schemaFor } from '../../dist/entrypoints/metadata.js';
import { encodeParquet } from '../../dist/entrypoints/parquet.js';
import { LocalTable } from '../../dist/entrypoints/table.js';
import { localFileIO } from '../../dist/entrypoints/storage.js';
import { parseMetadataObject } from '../../dist/metadata/table-metadata.js';

const id = { id: 1, name: 'id', type: 'int', required: true };
const schema = (...fields) => ({ type: 'struct', 'schema-id': 0, fields });
const tempTable = async (t) => {
  const dir = await mkdtemp(join(tmpdir(), 'iceberg-format-compat-'));
  t.after(() => rm(dir, { recursive: true, force: true }));
  return join(dir, 'table');
};

test('applies the same V1 layout rules to metadata and table creation',
  async (t) => {
    const path = await tempTable(t);
    const definition = schema(id);
    const catalog = await RestCatalog.connect('http://catalog.invalid', {
      async fetch(url) {
        assert.equal(url.pathname, '/v1/config');
        return Response.json({});
      },
    });
    const identifier = { namespace: ['test'], name: 'v1' };
    const field = {
      'field-id': 1000, 'source-id': 1, name: 'by_id', transform: 'identity',
    };
    const cases = [
      [{ ...field, 'field-id': 2000 }, /Invalid partition field/],
      [{ ...field, transform: 'year' }, /transform year for int/],
    ];
    for (const [partition, error] of cases) {
      const options = {
        formatVersion: 1,
        partitionSpec: { 'spec-id': 0, fields: [partition] },
      };
      assert.throws(
        () => createMetadata(pathToFileURL(path).href, definition, options),
        error,
      );
      await assert.rejects(LocalTable.create(path, definition, options), error);
      await assert.rejects(
        catalog.createTable(identifier, { ...options, schema: definition }),
        error,
      );
    }
    const wide = {
      ...field, transform: 'truncate[1073741825]',
    };
    const specOptions = {
      formatVersion: 1,
      partitionSpec: { 'spec-id': 0, fields: [wide] },
    };
    assert.doesNotThrow(() =>
      createMetadata(pathToFileURL(path).href, definition, specOptions)
    );
    await LocalTable.create(path, definition, specOptions);

    const javaOptions = {
      ...specOptions,
      properties: { 'write.partition.truncate-mode': 'java-compatible' },
    };
    assert.throws(
      () => createMetadata(pathToFileURL(path).href, definition, javaOptions),
      /Java compatibility/,
    );
    await assert.rejects(
      LocalTable.create(join(path, 'java-compatible'), definition, javaOptions),
      /Java compatibility/,
    );
  },
);

test('writes V1 metadata without sequence numbers and upgrades with zeroes',
  async (t) => {
    const path = await tempTable(t);
    const created = await LocalTable.create(path, schema(id), {
      formatVersion: 1,
    });
    const written = await created.append([{ id: 1 }], { format: 'avro' });
    const metadata = structuredClone(written.metadata);
    metadata['last-sequence-number'] = 7n;
    metadata.snapshots[0]['sequence-number'] = 7n;
    await writeFile(new URL(written.metadataLocation),
      stringifyIcebergJson(metadata));

    const opened = await LocalTable.open(path);
    const saved = await opened.updateProperties({ stage: 'checked' });
    const wire = parseIcebergJson(await readFile(
      new URL(saved.metadataLocation), 'utf8',
    ));
    assert.equal(Object.hasOwn(wire, 'last-sequence-number'), false);
    assert.equal(Object.hasOwn(wire.snapshots[0], 'sequence-number'), false);
    const upgraded = await saved.upgrade(2);
    assert.equal(upgraded.metadata['last-sequence-number'], 0n);
    assert.equal(upgraded.metadata.snapshots[0]['sequence-number'], 0n);
    assert.deepEqual(await Array.fromAsync(upgraded.scan()), [{ id: 1 }]);
  },
);

test('reads imported V1 defaults and requires V3 to publish them', async (t) => {
  const path = await tempTable(t);
  const created = await LocalTable.create(path, schema(id), {
    formatVersion: 1,
  });
  const written = await created.append([{ id: 1 }], { format: 'avro' });
  const metadata = structuredClone(written.metadata);
  delete metadata.schemas;
  delete metadata['current-schema-id'];
  metadata.schema.fields[0]['initial-default'] = 5;
  await writeFile(new URL(written.metadataLocation),
    stringifyIcebergJson(metadata));

  const opened = await LocalTable.open(path);
  assert.deepEqual(await Array.fromAsync(opened.scan()), [{ id: 1 }]);
  await assert.rejects(opened.append([{ id: 2 }]), /requires format version 3/);
  await assert.rejects(
    opened.updateProperties({ stage: 'checked' }), /requires format version 3/,
  );
  assert.equal(
    (await opened.refresh()).metadataLocation, written.metadataLocation,
  );
  const upgraded = await opened.upgrade(3);
  assert.equal(upgraded.schema.fields[0]['initial-default'], 5);
});

test('indexes a parsed schema once and still enforces last-column-id', () => {
  const base = createMetadata('file:///tmp/iceberg', schema(id));
  const fields = [id];
  let walks = 0;
  const observedSchema = {
    ...schema(),
    get fields() {
      walks++;
      return fields;
    },
  };
  const parsed = parseMetadataObject({ ...base, schemas: [observedSchema] });
  assert.equal(schemaFor(parsed), observedSchema);
  assert.equal(walks, 1);
  assert.throws(
    () => parseMetadataObject({ ...base, 'last-column-id': 0 }),
    /Field ID 1 exceeds last-column-id 0/,
  );
});

test('accepts whitespace around V3 geospatial type parameters', () => {
  const metadata = createMetadata('file:///table', schema(
    { ...id, type: 'geometry(epsg:3857)' },
    { ...id, id: 2, name: 'region', type: 'geography(epsg:4326, karney)' },
  ), { formatVersion: 3 });
  const fields = metadata.schemas[0].fields;
  fields[0].type = 'geometry ( epsg:3857 )';
  fields[1].type = 'geography ( epsg:4326 , karney )';
  const parsed = parseMetadata(stringifyIcebergJson(metadata));
  assert.deepEqual(schemaFor(parsed).fields, fields);
  const canonical = createMetadata('file:///table', schema(...fields), {
    formatVersion: 3,
  });
  assert.deepEqual(schemaFor(canonical).fields.map(({ type }) => type), [
    'geometry(epsg:3857)',
    'geography(epsg:4326, karney)',
  ]);
});

test('validates V3 defaults when opening metadata', () => {
  for (const key of ['initial-default', 'write-default']) {
    for (const [type, invalid, valid, error] of [
      ['variant', 'value', null, /only supports a null/],
      ['geometry', 'POINT (1 2)', null, /only supports a null/],
      ['geography', 'POINT (1 2)', null, /only supports a null/],
      ['int', 'value', 7, /Expected safe integer for int/],
    ]) {
      const field = { id: 2, name: 'value', type, required: false };
      const metadata = createMetadata('file:///table', schema(id, field), {
        formatVersion: 3,
      });
      const stored = metadata.schemas[0].fields[1];
      stored[key] = valid;
      const parsed = parseMetadata(stringifyIcebergJson(metadata));
      assert.equal(parsed.schemas[0].fields[1][key], valid);
      stored[key] = invalid;
      assert.throws(() => parseMetadata(stringifyIcebergJson(metadata)), {
        icebergCode: 'INVALID_METADATA',
        message: error,
      });
    }
  }
});

test(
  'checks the expected table UUID for metadata JSON and cached file reads',
  async (t) => {
    const path = await tempTable(t);
    const table = await LocalTable.create(path, schema(id), {
      formatVersion: 1,
    });
    const { metadataLocation } = table;
    const bytes = await localFileIO.read(metadataLocation);
    const uuid = table.metadata['table-uuid'];
    const expectedUuid = uuid.toUpperCase();
    const mismatch = { expectedUuid: 'e20d98b3-edf5-438b-8ed9-b9f4dd93b7af' };
    assert.equal(parseMetadata(bytes, { expectedUuid })['table-uuid'], uuid);
    assert.throws(
      () =>
        IcebergTable.fromMetadataJson(
          bytes,
          metadataLocation,
          localFileIO,
          mismatch,
        ),
      /Table UUID changed/,
    );
    await IcebergTable.fromMetadata(metadataLocation);
    await IcebergTable.fromMetadata(metadataLocation);
    assert.equal(
      (
        await IcebergTable.fromMetadata(metadataLocation, localFileIO, {
          expectedUuid,
        })
      ).metadata['table-uuid'],
      uuid,
    );
    await assert.rejects(
      IcebergTable.fromMetadata(metadataLocation, localFileIO, mismatch),
      /Table UUID changed/,
    );
    const legacy = structuredClone(table.metadata);
    delete legacy['table-uuid'];
    assert.throws(
      () => parseMetadata(stringifyIcebergJson(legacy), { expectedUuid }),
      /Table UUID changed/,
    );
  },
);

test('refreshes a legacy v1 table after upgrade initializes its UUID', async (
  t) => {
  const directory = await tempTable(t);
  const metadata = createMetadata(pathToFileURL(directory).href, schema(id), {
    formatVersion: 1,
  });
  delete metadata['table-uuid'];
  await mkdir(join(directory, 'metadata'), { recursive: true });
  await writeFile(
    join(directory, 'metadata', 'v1.metadata.json'),
    stringifyIcebergJson(metadata),
  );
  const original = await LocalTable.open(directory);
  const upgraded = await original.upgrade(2);
  assert.ok(upgraded.metadata['table-uuid']);
  assert.equal(
    (await original.refresh()).metadata['table-uuid'],
    upgraded.metadata['table-uuid'],
  );
});

test('opens and upgrades a standalone v1 schema with a nonzero ID', async (
  t,
) => {
  const directory = await tempTable(t);
  const schema7 = { ...schema(id), 'schema-id': 7 };
  const table = await LocalTable.create(directory, schema7, {
    formatVersion: 1,
  });
  const metadata = structuredClone(table.metadata);
  delete metadata.schemas;
  delete metadata['current-schema-id'];
  await writeFile(
    new URL(table.metadataLocation),
    stringifyIcebergJson(metadata),
  );
  const opened = await LocalTable.open(directory);
  assert.deepEqual(schemaFor(opened.metadata), schema7);
  assert.throws(() => schemaFor(opened.metadata, 0), /Missing schema 0/);
  const appended = await opened.append([{ id: 9 }]);
  const upgraded = await appended.upgrade(2);
  assert.equal(upgraded.metadata['current-schema-id'], 7);
  assert.deepEqual(await Array.fromAsync(upgraded.scan()), [{ id: 9 }]);
});

test('preserves retained spec IDs when evolving a legacy v1 table',
  async (t) => {
    const directory = await tempTable(t);
    let table = await LocalTable.create(directory, schema(id), {
      formatVersion: 1,
    });
    table = await table.append([{ id: 1 }]);
    const bucket = {
      'source-id': 1, name: 'id_bucket', transform: 'bucket[8]',
    };
    table = await table.updatePartitionSpec([bucket]);
    table = await table.append([{ id: 2 }]);
    const legacy = structuredClone(table.metadata);
    delete legacy['partition-specs'];
    delete legacy['default-spec-id'];
    delete legacy['last-partition-id'];
    await writeFile(
      new URL(table.metadataLocation), stringifyIcebergJson(legacy),
    );

    const opened = await LocalTable.open(directory);
    const evolved = await opened.updatePartitionSpec([
      bucket,
      { 'source-id': 1, name: 'id_identity', transform: 'identity' },
    ]);
    assert.equal(evolved.metadata['default-spec-id'], 2);
    assert.deepEqual(
      evolved.metadata['partition-specs'].map((spec) => spec['spec-id']),
      [0, 1, 2],
    );
    const reopened = await LocalTable.open(directory);
    const values = await Array.fromAsync(reopened.scan(), (row) => row.id);
    assert.deepEqual(values.sort(), [1, 2]);
  },
);

test('writes the recovered active v1 schema, partition and sort IDs', async (
  t,
) => {
  const directory = await tempTable(t);
  const schema7 = { ...schema(id), 'schema-id': 7 };
  const partitionSpec = {
    'spec-id': 2,
    fields: [{
      'source-id': 1,
      'field-id': 1000,
      name: 'id_bucket',
      transform: 'bucket[4]',
    }],
  };
  const sortOrder = {
    'order-id': 3,
    fields: [{
      'source-id': 1, transform: 'identity',
      direction: 'asc', 'null-order': 'nulls-first',
    }],
  };
  const table = await LocalTable.create(directory, schema7, {
    formatVersion: 1, partitionSpec, sortOrder,
  });
  const input = structuredClone(table.metadata);
  delete input['current-schema-id'];
  delete input['default-spec-id'];
  delete input['default-sort-order-id'];
  input.schemas.unshift(schema(id));
  input['partition-specs'].unshift({ 'spec-id': 0, fields: [] });
  const parse = (metadata) => parseMetadata(stringifyIcebergJson(metadata));
  assert.throws(
    () => parse({ ...input, schema: undefined }),
    /Missing schema/,
  );
  assert.throws(
    () => parse({ ...input, 'partition-spec': undefined }),
    /Missing default partition spec/,
  );
  const historicalSortOrders = parse({
    ...input,
    'sort-orders': [...input['sort-orders'], { 'order-id': 0, fields: [] }],
  });
  assert.equal(historicalSortOrders['default-sort-order-id'], undefined);
  assert.throws(
    () => parse({ ...input, 'current-schema-id': 8 }),
    /Missing schema 8/,
  );
  await writeFile(new URL(table.metadataLocation), stringifyIcebergJson(input));
  const opened = await LocalTable.open(directory);
  const updated = await opened.updateProperties({ owner: 'test' });
  const wire = parseIcebergJson(
    await readFile(new URL(updated.metadataLocation), 'utf8'),
  );
  assert.equal(wire['current-schema-id'], 7);
  assert.equal(wire['default-spec-id'], 2);
  assert.equal(wire['default-sort-order-id'], 3);
  assert.deepEqual(wire.schema, schema7);
  assert.deepEqual(wire['partition-spec'], partitionSpec.fields);
});

test(
  'preserves existing Java non-finite defaults through an append and schema evolution',
  async (t) => {
    const path = await tempTable(t);
    const original = await (
      await LocalTable.create(path, schema(id), { formatVersion: 3 })
    ).append([{ id: 1 }]);
    const metadata = structuredClone(original.metadata);
    const added = {
      id: 2,
      name: 'score',
      type: 'double',
      required: false,
      'initial-default': 'NaN',
      'write-default': 'Infinity',
    };
    metadata.schemas.push({ ...schema(id, added), 'schema-id': 1 });
    metadata['current-schema-id'] = 1;
    metadata['last-column-id'] = 2;
    await writeFile(
      new URL(original.metadataLocation),
      stringifyIcebergJson(metadata),
    );

    const imported = await LocalTable.open(path);
    const appended = await imported.append([{ id: 2 }]);
    const rows = await Array.fromAsync(appended.scan());
    assert.deepEqual(
      rows.toSorted((left, right) => left.id - right.id),
      [
        { id: 1, score: NaN },
        { id: 2, score: Infinity },
      ],
    );
    const updated = await appended.updateSchema(
      schema(id, { ...added, name: 'rating' }),
    );
    assert.equal(
      updated.metadata.schemas.at(-1).fields[1]['initial-default'],
      'NaN',
    );
    await assert.rejects(
      updated.updateSchema(
        schema(id, { ...added, name: 'rating', 'write-default': '-Infinity' }),
      ),
      /Invalid double default/,
    );
    assert.throws(
      () =>
        createMetadata('file:///fresh', schema(id, added), {
          formatVersion: 3,
        }),
      /Invalid double default/,
    );
  },
);

test(
  'keeps finite wide FLOAT shorthand literals outside the float32 endpoints',
  async (t) => {
    const path = await tempTable(t);
    const max = Math.fround(3.4028234663852886e38);
    const table = await (
      await LocalTable.create(
        path,
        schema(id, { id: 2, name: 'v', type: 'float', required: true }),
      )
    ).append(
      [
        { id: 1, v: max },
        { id: 2, v: Infinity },
        { id: 3, v: -max },
        { id: 4, v: -Infinity },
      ],
      { maxRowsPerFile: 1 },
    );
    const scan = (op, value) =>
      Array.fromAsync(
        table.scan({ columns: ['id'], where: { op, column: 'v', value } }),
      );
    assert.deepEqual(
      (await scan('lt', max + 1e30)).map((row) => row.id).sort(),
      [1, 3, 4],
    );
    assert.deepEqual(
      (await scan('gt', -max - 1e30)).map((row) => row.id).sort(),
      [1, 2, 3],
    );
    assert.deepEqual(await scan('eq', max + 1e30), []);
  },
);

test(
  'writes null as the empty v3 snapshot head while reading the historical sentinel',
  async (t) => {
    const path = await tempTable(t);
    let table = await LocalTable.create(path, schema(id), { formatVersion: 2 });
    assert.equal(table.metadata['current-snapshot-id'], -1n);
    table = await table.upgrade(3);
    assert.equal(table.metadata['current-snapshot-id'], null);
    const bytes = await localFileIO.read(table.metadataLocation);
    assert.equal(parseMetadata(bytes)['current-snapshot-id'], null);
    assert.equal(
      (await LocalTable.open(path)).metadata['current-snapshot-id'],
      null,
    );
    const metadata = createMetadata('file:///table', schema(id), {
      formatVersion: 3,
    });
    const legacy = stringifyIcebergJson({
      ...metadata,
      'current-snapshot-id': -1n,
    });
    assert.equal(
      IcebergTable.fromMetadataJson(
        legacy,
        'file:///table/metadata/v1.metadata.json',
      ).metadata['current-snapshot-id'],
      -1n,
    );
    assert.deepEqual(await Array.fromAsync(table.scan()), []);
    table = await table.append([{ id: 1 }]);
    assert.ok(table.metadata['current-snapshot-id'] > 0n);
  },
);

test(
  'serializes UUID defaults as lowercase and preserves the values of historical defaults',
  async (t) => {
    const path = await tempTable(t);
    const upper = 'F79C3E09-677C-4BBD-A479-3F349CB785E7';
    const lower = upper.toLowerCase();
    const uuid = {
      id: 2,
      name: 'uuid',
      type: 'uuid',
      required: true,
      'initial-default': upper,
      'write-default': upper,
    };
    let table = await LocalTable.create(path, schema(id), { formatVersion: 3 });
    table = await table.append([{ id: 1 }]);
    table = await table.updateSchema(schema(id, uuid));
    const bytes = await localFileIO.read(table.metadataLocation);
    const metadata = parseMetadata(bytes);
    const field = metadata.schemas.at(-1).fields.at(-1);
    assert.equal(field['initial-default'], lower);
    assert.equal(field['write-default'], lower);
    field['initial-default'] = upper;
    const legacy = IcebergTable.fromMetadataJson(
      stringifyIcebergJson(metadata),
      table.metadataLocation,
    );
    assert.deepEqual(await Array.fromAsync(legacy.scan()), [
      { id: 1, uuid: lower },
    ]);
    table = await table.append([{ id: 2 }]);
    const rows = await Array.fromAsync(table.scan());
    assert.deepEqual(
      rows.sort((a, b) => a.id - b.id),
      [
        { id: 1, uuid: lower },
        { id: 2, uuid: lower },
      ],
    );
  },
);

test(
  'accepts whitespace inside fixed-width schema types and writes their canonical form',
  async (t) => {
    const path = await tempTable(t);
    const fixed = { id: 2, name: 'bytes', type: 'fixed[ 2 ]', required: false };
    const input = schema(id, fixed);
    let table = await LocalTable.create(path, input);
    const metadata = parseMetadata(
      await localFileIO.read(table.metadataLocation),
    );
    const field = metadata.schemas[0].fields[1];
    assert.equal(field.type, 'fixed[2]');
    field.type = 'fixed[\t 2 \n]';
    const restored = parseMetadata(stringifyIcebergJson(metadata));
    assert.equal(restored.schemas[0].fields[1].type, field.type);
    table = await table.updateSchema(schema(id, { ...fixed, doc: 'payload' }));
    table = await table.append([{ id: 1, bytes: Uint8Array.of(0, 255) }]);
    const [row] = await Array.fromAsync(
      table.scan({
        where: {
          op: 'eq',
          left: { type: 'reference', id: 2 },
          right: { type: 'literal', value: '00ff', 'data-type': 'fixed[ 2 ]' },
        },
      }),
    );
    assert.equal(row.id, 1);
    assert.deepEqual(Buffer.from(row.bytes), Buffer.of(0, 255));
    assert.throws(
      () => encodeParquet(input, [{ id: 2, bytes: Uint8Array.of(0) }]),
      /Expected 2 bytes/,
    );
  },
);

test(
  'rejects v3-only types and defaults when building older table metadata',
  () => {
    const field = (data) => ({
      id: 2,
      name: 'value',
      required: false,
      ...data,
    });
    const nested = {
      type: 'list',
      'element-id': 3,
      'element-required': false,
      element: 'timestamptz_ns',
    };
    for (const value of [
      'variant',
      'unknown',
      'geometry',
      'geography',
      'timestamp_ns',
      nested,
    ]
      .map((type) => field({ type }))
      .concat(
        field({ type: 'int', 'initial-default': 7, 'write-default': 7 }),
      )) {
      for (const formatVersion of [1, 2]) {
        assert.throws(
          () =>
            createMetadata('file:///table', schema(id, value), {
              formatVersion,
            }),
          /requires format version 3/,
        );
      }
      assert.equal(
        createMetadata('file:///table', schema(id, value), { formatVersion: 3 })
          .schemas[0].fields[1].id,
        2,
      );
    }
  },
);

test(
  'aligns a homogeneous IN set safely and preserves membership through file pruning',
  async (t) => {
    const path = await tempTable(t);
    const long = { id: 2, name: 'long', type: 'long', required: false };
    let table = await LocalTable.create(path, schema(id, long));
    table = await table.append([
      { id: 1, long: 7n },
      { id: 2, long: null },
    ]);
    table = await table.append([{ id: 3, long: 8n }]);
    const expr = (child, type, ...values) => ({
      op: 'in',
      child: { type: 'reference', id: child },
      values: values.map((value) => ({
        type: 'literal',
        'data-type': type,
        value,
      })),
    });
    const promotedConstants = expr(2, 'int', 7, 9);
    const promotedColumn = expr(1, 'long', 1n, 4_294_967_296n);
    for (const where of [
      promotedConstants,
      promotedColumn,
      expr(1, 'double', 1.0, 1.5),
    ]) {
      assert.equal((await table.planFiles({ where })).length, 1);
      assert.deepEqual(
        await Array.fromAsync(table.scan({ where, columns: ['id'] })),
        [{ id: 1 }],
      );
    }
    const negated = { op: 'not', predicate: promotedConstants };
    const rows = await Array.fromAsync(
      table.scan({ where: negated, columns: ['id'] }),
    );
    assert.deepEqual(
      rows.sort((a, b) => a.id - b.id),
      [{ id: 2 }, { id: 3 }],
    );
    const mixed = {
      ...promotedConstants,
      values: [
        ...promotedConstants.values,
        { type: 'literal', 'data-type': 'long', value: 8n },
      ],
    };
    await assert.rejects(
      table.planFiles({ where: mixed }),
      /set requires one literal type/,
    );
    await assert.rejects(
      table.planFiles({ where: expr(2, 'double', 7.0, 8.0) }),
      /Incompatible Iceberg expression types/,
    );
  },
);
