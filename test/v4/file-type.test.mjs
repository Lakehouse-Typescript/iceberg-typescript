import { scanArrow } from 'iceberg-typescript/arrow';
import assert from 'node:assert/strict';
import { mkdtemp, readFile, rename, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { pathToFileURL } from 'node:url';
import test from 'node:test';
import { LocalTable } from 'iceberg-typescript/table';
import {
  IcebergTable,
  createMetadata,
  parseIcebergJson,
  stringifyIcebergJson,
} from 'iceberg-typescript';
import {
  decodeAvro,
  decodeRows,
  encodeRows,
} from 'iceberg-typescript/avro';

const schema = {
  type: 'struct',
  'schema-id': 0,
  fields: [
    { id: 1, name: 'id', type: 'int', required: true },
    { id: 2, name: 'attachment', type: 'file', required: false },
    {
      id: 9,
      name: 'related',
      type: {
        type: 'list',
        'element-id': 10,
        'element-required': false,
        element: 'file',
      },
      required: false,
    },
  ],
};

test(
  'v4 file fields reserve six consecutive implicit IDs and require v4',
  () => {
    const location = 's3://bucket/table';
    const metadata = createMetadata(location, schema, { formatVersion: 4 });
    assert.equal(metadata['last-column-id'], 16);
    assert.equal(metadata.schemas[0].fields[1].type, 'file');
    assert.throws(
      () => createMetadata(location, schema, { formatVersion: 3 }),
      /requires Iceberg format version 4/,
    );
    assert.throws(
      () =>
        createMetadata(
          location,
          {
            ...schema,
            fields: [
              ...schema.fields,
              { id: 7, name: 'overlap', required: false, type: 'string' },
            ],
          },
          { formatVersion: 4 },
        ),
      /duplicate field ID 7/,
    );
  },
);

for (const format of ['avro', 'orc', 'parquet']) {
  test(`preserves stored FILE URIs through ${format} overlays and compaction`,
    async (t) => {
      const warehouse = await mkdtemp(join(tmpdir(), 'iceberg-file-rewrite-'));
      t.after(() => rm(warehouse, { recursive: true, force: true }));
      const before = join(warehouse, 'before');
      const after = join(warehouse, 'after');
      const uriAt = (path, uri) => pathToFileURL(join(path, uri)).href;
      const absolute = uriAt(before, 'objects/absolute');
      let table = await LocalTable.create(before, schema, { formatVersion: 4 });
      table = await table.append([
        { id: 1, attachment: { uri: 'objects/a' } },
        {
          id: 2,
          attachment: { uri: 'objects/b' },
          related: [{ uri: 'objects/nested' }, { uri: absolute }],
        },
      ], { format });
      table = await table.updateWhere(
        { op: 'eq', column: 'id', value: 1 },
        (row) => {
          assert.equal(row.attachment.uri, uriAt(before, 'objects/a'));
          return { attachment: { uri: 'objects/updated' } };
        },
        { columnFiles: true, format },
      );
      table = await table.compact({ selection: { rewriteAll: true }, format });
      const metadata = parseIcebergJson(await readFile(
        new URL(table.metadataLocation), 'utf8',
      ));
      delete metadata.location;
      await rename(before, after);
      const moved = IcebergTable.fromMetadataJson(
        stringifyIcebergJson(metadata), undefined, undefined,
        { tableLocation: pathToFileURL(after).href },
      );
      const rows = (await Array.fromAsync(moved.scan())).sort(
        (left, right) => left.id - right.id,
      );
      assert.equal(
        rows[0].attachment.uri, uriAt(after, 'objects/updated'),
      );
      assert.equal(rows[1].attachment.uri, uriAt(after, 'objects/b'));
      assert.deepEqual(rows[1].related.map(({ uri }) => uri), [
        uriAt(after, 'objects/nested'), absolute,
      ]);
    },
  );
}

test(
  'Avro v4 file references preserve nested bytes and validate offset and size',
  () => {
    const rows = [
      {
        id: 1,
        attachment: { uri: 'objects/a', offset: 3n, size: 17n },
        related: [
          null,
          {
            inline: Uint8Array.of(0, 1, 2),
            content_type: 'application/octet-stream',
          },
        ],
      },
    ];
    const container = decodeAvro(encodeRows(schema, rows));
    const [row] = [
      ...decodeRows(container, schema, { tableLocation: 's3://bucket/table' }),
    ];
    assert.equal(row.attachment.uri, 's3://bucket/table/objects/a');
    assert.equal(row.attachment.offset, 3n);
    assert.equal(row.attachment.size, 17n);
    assert.equal(row.related[0], null);
    assert.deepEqual([...row.related[1].inline], [0, 1, 2]);
    assert.throws(
      () =>
        encodeRows(schema, [
          { id: 1, attachment: { uri: 'objects/a', offset: 3n } },
        ]),
      /file locator/,
    );
  },
);

test(
  'a v4 Avro table writes and scans file data through rows, columns, and Arrow',
  async (t) => {
    const directory = await mkdtemp(join(tmpdir(), 'iceberg-file-type-'));
    t.after(() => rm(directory, { recursive: true, force: true }));
    let table = await LocalTable.create(directory, schema, {
      formatVersion: 4,
      properties: { 'write.format.default': 'avro' },
    });
    table = await table.append([
      {
        id: 1,
        attachment: {
          uri: 'objects/a',
          size: 9n,
          content_type: 'application/json',
        },
      },
    ]);
    table = await LocalTable.open(directory);
    const [row] = await Array.fromAsync(table.scan());
    assert.equal(
      row.attachment.uri,
      pathToFileURL(join(directory, 'objects/a')).href,
    );
    const [columns] = await Array.fromAsync(
      table.scanColumns({ columns: ['attachment'] }),
    );
    assert.equal(columns.columns.attachment[0].size, 9n);
    const [batch] = await Array.fromAsync(
      scanArrow(table, { columns: ['attachment'] }),
    );
    assert.equal(batch.getChild('attachment').get(0).uri, row.attachment.uri);
    const [task] = await table.planFiles();
    assert.equal(task.file.valueCounts.get(3), 1n);
    table = await table.updateSchema((update) =>
      update.addColumn('other', 'file').addColumn('after', 'int'),
    );
    assert.equal(table.metadata['last-column-id'], 24);
    assert.deepEqual(
      table.schema.fields.slice(-2).map((field) => field.id),
      [17, 24],
    );
  },
);

test(
  'promotes a v4 unknown field to FILE when its implicit IDs are available',
  async (t) => {
    const directory = await mkdtemp(join(tmpdir(), 'iceberg-file-promotion-'));
    t.after(() => rm(directory, { recursive: true, force: true }));
    const [id, attachment, related] = schema.fields;
    const old = { ...schema, fields: [id, { ...attachment, type: 'unknown' }] };
    let table = await LocalTable.create(directory, old, { formatVersion: 4 });
    table = await table.append([{ id: 1 }]);
    table = await table.updateSchema((update) =>
      update.unionByNameWith(schema),
    );
    assert.equal(table.schema.fields[1].type, 'file');
    assert.equal(table.schema.fields[2].id, related.id);
    assert.equal(table.metadata['last-column-id'], 16);
    table = await table.append([
      { id: 2, attachment: { inline: Uint8Array.of(7) } },
    ]);
    const rows = (await Array.fromAsync(table.scan())).sort(
      (a, b) => a.id - b.id,
    );
    assert.equal(rows[0].attachment, null);
    assert.deepEqual([...rows[1].attachment.inline], [7]);
  },
);
