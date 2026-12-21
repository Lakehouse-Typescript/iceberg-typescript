import { scanArrow } from 'iceberg-typescript/arrow';
import assert from 'node:assert/strict';
import { mkdtemp, readFile, rm, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import { LocalTable } from 'iceberg-typescript/table';
import { encodeParquet } from 'iceberg-typescript/parquet';
import { encodeRows } from 'iceberg-typescript/avro';
import { localFileIO } from 'iceberg-typescript/storage';
import { openPuffin } from 'iceberg-typescript/puffin';
import { decodeV4Manifest, encodeV4Manifest }
  from '../../dist/manifests/v4/codec.js';

const field = (id, name, type, required = false) => ({
  id,
  name,
  type,
  required,
});
const struct = (fields) => ({ type: 'struct', fields });
const schema = {
  ...struct([
    field(1, 'id', 'int', true),
    field(2, 'price', 'int', true),
    field(
      3,
      'address',
      struct([field(4, 'city', 'string'), field(5, 'street', 'string')]),
    ),
  ]),
  'schema-id': 0,
};
const userRows = [
  { id: 1, price: 15, address: { city: 'City02', street: 'A' } },
  { id: 2, price: 20, address: null },
  { id: 3, price: 25, address: { city: 'City12', street: 'C' } },
];

test(
  'v4 column-file updates record the manifest data path in a replacement deletion vector',
  async (t) => {
    const location = await mkdtemp(join(tmpdir(), 'iceberg-column-vector-'));
    t.after(() => rm(location, { recursive: true, force: true }));
    let table = await LocalTable.create(location, schema, { formatVersion: 4 });
    table = await table.append(userRows);
    const [before] = await table.planFiles();
    table = await table.deletePositions([
      { path: before.file.path, position: 1n },
    ]);
    table = await table.updateWhere(
      { op: 'eq', column: 'id', value: 1 },
      { price: 100 },
      { columnFiles: true },
    );
    const [task] = await table.planFiles();
    const vector = task.file.deletionVector;
    const root = await decodeV4Manifest(
      await localFileIO.read(table.metadata.snapshots.at(-1)['root-manifest']),
    );
    const lastLeaf = root.files.at(-1);
    const leaf = await decodeV4Manifest(
      await localFileIO.read(
        new URL(lastLeaf.location, table.metadata.location + '/').href,
      ),
    );
    const puffin = await openPuffin(await localFileIO.read(vector.location));
    assert.equal(
      puffin.blobs[0].properties['referenced-data-file'],
      leaf.files[0].location,
    );
    assert.equal(vector.cardinality, 1n);
    const summary = table.metadata.snapshots.at(-1).summary;
    assert.equal(summary['added-dvs'], '1');
    assert.equal(summary['removed-dvs'], '1');
    assert.equal(summary['total-delete-files'], '1');
    assert.equal(summary['total-position-deletes'], '1');
    assert.deepEqual(
      await Array.fromAsync(table.scan({ columns: ['id', 'price'] })),
      [
        { id: 1, price: 100 },
        { id: 3, price: 25 },
      ],
    );
  },
);

test('v4 counts a vector materialized from a legacy equality delete', async (
  t,
) => {
  const location = await mkdtemp(join(tmpdir(), 'iceberg-overlay-summary-'));
  t.after(() => rm(location, { recursive: true, force: true }));
  let table = await LocalTable.create(location, schema, { formatVersion: 3 });
  table = await table.append(userRows);
  table = await table.deleteEqual(['id'], [{ id: 2 }]);
  table = await table.upgrade(4);
  table = await table.updateWhere(
    { op: 'eq', column: 'id', value: 1 }, { price: 100 }, { columnFiles: true },
  );
  const summary = table.metadata.snapshots.at(-1).summary;
  assert.equal(summary['added-dvs'], '1');
  assert.equal(summary['removed-dvs'], '0');
  assert.equal(summary['total-delete-files'], '2');
  assert.equal(summary['total-position-deletes'], '1');
  assert.equal(summary['total-equality-deletes'], '1');
  const files = await Array.fromAsync(table.scanMetadata('delete_files'));
  assert.equal(files.length, 2);
});

async function dataset(t, { short = false, priceId = 2 } = {}) {
  const location = await mkdtemp(join(tmpdir(), 'iceberg-column-files-'));
  t.after(() => rm(location, { recursive: true, force: true }));
  let table = await LocalTable.create(location, schema, { formatVersion: 4 });
  table = await table.append(userRows);
  const [task] = await table.planFiles();
  table = await table.deletePositions([{ path: task.file.path, position: 1n }]);
  const rootPath = new URL(table.metadata.snapshots.at(-1)['root-manifest']);
  const root = await decodeV4Manifest(await readFile(rootPath));
  const index = root.files.findIndex(
    (file) => file.contentType === 0 && file.tracking.status === 4,
  );
  assert.ok(index >= 0);

  async function columnFile(name, fields, rows, fieldIds) {
    const bytes = encodeRows({ ...struct(fields), 'schema-id': 0 }, rows);
    const location = `data/${name}.avro`;
    await writeFile(new URL(location, table.metadata.location + '/'), bytes);
    return {
      location,
      fileFormat: 'AVRO',
      fieldIds,
      fileSize: BigInt(bytes.length),
    };
  }
  const a = await columnFile(
    'prices',
    [
      field(1, 'ignore', 'int'),
      field(priceId, 'new_price', 'int'),
      field(
        3,
        'place',
        struct([field(4, 'town', 'string'), field(5, 'road', 'string')]),
      ),
    ],
    [
      { ignore: 99, new_price: 150, place: { town: 'Potsdam', road: 'X' } },
      { ignore: 99, new_price: null, place: null },
      { ignore: 99, new_price: 250, place: { town: 'Lyon', road: 'Z' } },
    ].slice(0, short ? 2 : 3),
    [2, 3],
  );
  const b = await columnFile(
    'street',
    [field(3, 'address', struct([field(5, 'street', 'string')]))],
    [
      { address: { street: 'B' } },
      { address: null },
      { address: { street: 'D' } },
    ],
    [5],
  );
  const files = root.files.with(index, {
    ...root.files[index],
    columnFiles: [a, b],
    contentStats: undefined,
  });
  await writeFile(rootPath, encodeV4Manifest(files, root));
  return LocalTable.open(location);
}

test(
  'v4 scans overlays by field ID in row, column and Arrow output before applying predicates and deletes',
  async (t) => {
    let table = await dataset(t);
    const expected = [
      { id: 1, price: 150, address: { city: 'Potsdam', street: 'B' } },
      { id: 3, price: 250, address: { city: 'Lyon', street: 'D' } },
    ];
    assert.deepEqual(await Array.fromAsync(table.scan()), expected);
    const where = { op: 'gte', column: 'price', value: 200 };
    assert.deepEqual(
      await Array.fromAsync(table.scan({ where, columns: ['id'] })),
      [{ id: 3 }],
    );
    assert.equal(await table.countRows({ where }), 1n);
    assert.equal(
      (
        await Array.fromAsync(table.scanColumns({ where, columns: ['price'] }))
      )[0].columns.price[0],
      250,
    );
    assert.equal(
      (await Array.fromAsync(
        scanArrow(table, { where, columns: ['price'] }),
      ))[0].getChild('price').get(0),
      250,
    );
    assert.deepEqual(
      await Array.fromAsync(
        table.scan({ columns: ['id', '_pos', '_deleted'] }),
      ),
      [
        { id: 1, _pos: 0n, _deleted: false },
        { id: 2, _pos: 1n, _deleted: true },
        { id: 3, _pos: 2n, _deleted: false },
      ],
    );
    table = await table.rewriteManifests();
    assert.deepEqual(await Array.fromAsync(table.scan()), expected);
  },
);

test(
  'v4 fails a scan when a requested column file ends before its base',
  async (t) => {
    const table = await dataset(t, { short: true });
    await assert.rejects(
      Array.fromAsync(table.scan()),
      /same physical row count/,
    );
  },
);

test('v4 scans reject a column file missing its declared physical ID', async (
  t,
) => {
  const table = await dataset(t, { priceId: 6 });
  await assert.rejects(
    Array.fromAsync(table.scan({ columns: ['price'] })),
    {
      icebergCode: 'CORRUPT_DATA', message: /prices.avro is missing field ID 2/,
    },
  );
});

test(
  'v4 joins partial list and map overlays by element position and map key',
  async (t) => {
    const directory = await mkdtemp(
      join(tmpdir(), 'iceberg-repeated-columns-'),
    );
    t.after(() => rm(directory, { recursive: true, force: true }));
    const list = (element) => ({
      type: 'list',
      'element-id': 3,
      'element-required': false,
      element,
    });
    const map = (value) => ({
      type: 'map',
      'key-id': 7,
      key: 'string',
      'value-id': 8,
      'value-required': false,
      value,
    });
    const listFields = [field(4, 'left', 'int'), field(5, 'right', 'int')];
    const mapFields = [field(9, 'left', 'int'), field(10, 'right', 'int')];
    const repeatedSchema = {
      ...struct([
        field(1, 'id', 'int', true),
        field(2, 'items', list(struct(listFields))),
        field(6, 'pairs', map(struct(mapFields))),
      ]),
      'schema-id': 0,
    };
    const properties = { 'commit.v4.root-inline-max-files': '4' };
    let table = await LocalTable.create(directory, repeatedSchema, {
      formatVersion: 4,
      properties,
    });
    table = await table.append([
      {
        id: 1,
        items: [{ left: 1, right: 10 }, null, { left: 2, right: 20 }],
        pairs: new Map([
          ['a', { left: 1, right: 10 }],
          ['b', { left: 2, right: 20 }],
        ]),
      },
      { id: 2, items: null, pairs: null },
      { id: 3, items: [], pairs: new Map() },
    ]);
    const rootPath = new URL(table.metadata.snapshots.at(-1)['root-manifest']);
    const root = await decodeV4Manifest(await readFile(rootPath));
    const location = 'data/repeated.parquet';
    const output = new URL(location, table.metadata.location + '/');
    const projected = {
      ...struct([
        field(2, 'new_items', list(struct([listFields[0]]))),
        field(6, 'new_pairs', map(struct([mapFields[0]]))),
      ]),
      'schema-id': 0,
    };
    const items = [{ left: 11 }, null, { left: 22 }];
    const pairs = new Map([
      ['b', { left: 22 }],
      ['a', { left: 11 }],
    ]);
    async function attach(newItems, newPairs, fieldIds = [4, 9]) {
      const bytes = encodeParquet(projected, [
        { new_items: newItems, new_pairs: newPairs },
        { new_items: null, new_pairs: null },
        { new_items: [], new_pairs: new Map() },
      ]);
      await writeFile(output, bytes);
      await writeFile(
        rootPath,
        encodeV4Manifest(
          root.files.map((file) => ({
            ...file,
            contentStats: undefined,
            columnFiles: [
              {
                location,
                fileFormat: 'PARQUET',
                fileSize: BigInt(bytes.length),
                fieldIds,
              },
            ],
          })),
          root,
        ),
      );
      return LocalTable.open(directory);
    }

    table = await attach(items, pairs);
    const expected = {
      id: 1,
      items: [{ left: 11, right: 10 }, null, { left: 22, right: 20 }],
      pairs: new Map([
        ['a', { left: 11, right: 10 }],
        ['b', { left: 22, right: 20 }],
      ]),
    };
    assert.deepEqual(await Array.fromAsync(table.scan()), [
      expected,
      { id: 2, items: null, pairs: null },
      { id: 3, items: [], pairs: new Map() },
    ]);
    const projection = await Array.fromAsync(
      table.scan({ columns: ['items.element.left', 'pairs.value.left'] }),
    );
    assert.deepEqual(projection[0], {
      items,
      pairs: new Map([
        ['a', { left: 11 }],
        ['b', { left: 22 }],
      ]),
    });
    assert.deepEqual([...projection[0].pairs.keys()], ['a', 'b']);

    await assert.rejects(
      Array.fromAsync((await attach(items.slice(0, 2), pairs)).scan()),
      /disagree on list lengths/,
    );
    await assert.rejects(
      Array.fromAsync(
        (await attach(items.with(1, { left: 33 }), pairs)).scan(),
      ),
      /disagree on null structure/,
    );
    await assert.rejects(
      Array.fromAsync(
        (
          await attach(
            items,
            new Map([
              ['a', { left: 11 }],
              ['c', { left: 22 }],
            ]),
          )
        ).scan(),
      ),
      /disagree on map keys/,
    );
    await assert.rejects(
      Array.fromAsync((await attach(items, pairs, [4, 7, 9])).scan()),
      /cannot replace individual map keys/,
    );
  },
);

test(
  'v4 reads leaf manifest column files and relocates the effective entries',
  async (t) => {
    const root = await mkdtemp(join(tmpdir(), 'iceberg-leaf-columns-'));
    t.after(() => rm(root, { recursive: true, force: true }));
    const location = join(root, 'original');
    let table = await LocalTable.create(location, schema, { formatVersion: 4 });
    table = await table.append(userRows);
    const snapshotId = table.metadata['current-snapshot-id'];
    const rootPath = new URL(table.metadata.snapshots.at(-1)['root-manifest']);
    const manifest = await decodeV4Manifest(await readFile(rootPath));
    const [task] = await table.planFiles();
    table = await table.deletePositions([
      { path: task.file.path, position: 0n },
    ]);
    const [nextTask] = await table.planFiles();
    const { deletionVector: vector } = nextTask.file;
    const dv = field(
      148,
      'row_mask',
      struct([
        field(155, 'artifact', 'string', true),
        field(144, 'byte_offset', 'long', true),
        field(145, 'byte_size', 'long', true),
        field(156, 'num_rows', 'long', true),
      ]),
    );
    const relative = 'metadata/row-mask.avro';
    const mask = encodeRows({ ...struct([dv]), 'schema-id': 0 }, [
      {
        row_mask: {
          artifact: vector.location,
          byte_offset: vector.offset,
          byte_size: vector.sizeInBytes,
          num_rows: vector.cardinality,
        },
      },
    ]);
    await writeFile(new URL(relative, table.metadata.location + '/'), mask);
    async function writeOverlayManifest(fieldIds) {
      await writeFile(rootPath, encodeV4Manifest(
        manifest.files.map((leaf) => ({
          ...leaf,
          columnFiles: [
            {
              location: relative,
              fileFormat: 'AVRO',
              fileSize: BigInt(mask.length),
              fieldIds,
            },
          ],
        })),
        manifest,
      ));
    }
    await writeOverlayManifest([151]);
    const invalid = await LocalTable.open(location);
    await assert.rejects(Array.fromAsync(invalid.scan({ snapshotId })), {
      icebergCode: 'CORRUPT_DATA',
      message: /row-mask.avro is missing field ID 151/,
    });

    await writeOverlayManifest([148]);
    const expected = userRows.slice(1);
    table = await LocalTable.open(location);
    assert.deepEqual(
      await Array.fromAsync(table.scan({ snapshotId })),
      expected,
    );
    const relocated = await table.updateLocation(join(root, 'relocated'));
    assert.deepEqual(
      await Array.fromAsync(relocated.scan({ snapshotId })),
      expected,
    );
    assert.deepEqual(await Array.fromAsync(relocated.scan()), expected);
  },
);
