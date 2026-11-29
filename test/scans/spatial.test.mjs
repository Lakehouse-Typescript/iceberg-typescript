import assert from 'node:assert/strict';
import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { test } from 'node:test';
import { LocalTable } from '../../dist/entrypoints/table.js';

function wkb(type, coordinates, pointCount) {
  const start = pointCount === undefined ? 5 : 9;
  const bytes = Buffer.alloc(start + coordinates.length * 8);
  bytes[0] = 1;
  bytes.writeUInt32LE(type, 1);
  if (pointCount !== undefined) {
    bytes.writeUInt32LE(pointCount, 5);
  }
  coordinates.forEach((value, i) => bytes.writeDoubleLE(value, start + i * 8));
  return bytes;
}

function polygon(rings, type = 3) {
  return Buffer.concat([wkb(type, [], rings.length), ...rings.map((ring) => {
    const points = Buffer.alloc(4 + ring.length * 16);
    points.writeUInt32LE(ring.length);
    ring.flat().forEach((value, i) => points.writeDoubleLE(value, 4 + i * 8));
    return points;
  })]);
}

async function tablePath(t) {
  const root = await mkdtemp(join(tmpdir(), 'iceberg-spatial-scan-'));
  t.after(() => rm(root, { recursive: true, force: true }));
  return root;
}

const schema = {
  type: 'struct',
  'schema-id': 0,
  fields: [
    { id: 1, name: 'id', required: true, type: 'int' },
    { id: 2, name: 'place', required: true, type: 'geometry' },
  ],
};

const mixedPoints = [
  { id: 1, place: wkb(1, [0, 0]) },
  { id: 2, place: wkb(3001, [0, 0, 3, 3]) },
];

for (const format of ['avro', 'parquet', 'orc']) {
  test(`rejects invalid spatial values before committing ${format} rows`,
    async (t) => {
      const definition = {
        ...schema,
        fields: [...schema.fields, {
          id: 3, name: 'route', required: false,
          type: {
            type: 'list', 'element-id': 4, 'element-required': true,
            element: 'geography',
          },
        }],
      };
      const table = await LocalTable.create(await tablePath(t), definition, {
        formatVersion: 3,
        properties: {
          'write.metadata.metrics.default': 'none',
          'write.parquet.stats-enabled.column.place': 'false',
          'write.parquet.stats-enabled.column.route.element': 'false',
        },
      });
      const valid = {
        id: 1, place: wkb(1, [NaN, NaN]),
        route: [wkb(1, [180, -90]), wkb(1, [-180, 90])],
      };
      const rings = [[[0, 0], [1, 0], [0, 1], [0, 0]]];
      const triangle = polygon(rings, 17);
      const surfaces = [
        triangle,
        Buffer.concat([wkb(15, [], 1), polygon(rings)]),
        Buffer.concat([wkb(16, [], 1), polygon(rings)]),
        Buffer.concat([wkb(16, [], 1), triangle]),
      ];
      const base = await table.append([
        valid,
        ...surfaces.map((place, index) => ({ id: index + 2, place })),
      ], { format });
      for (const row of [
        { ...valid, place: Buffer.of(1, 2, 3) },
        { ...valid, place: wkb(2, [0, 0], 1) },
        { ...valid, place: polygon([rings[0].slice(1)], 17) },
        { ...valid, route: [wkb(1, [181, 0])] },
        { ...valid, route: [wkb(1, [0, 91])] },
      ]) {
        await assert.rejects(base.append([row], { format }), {
          icebergCode: 'INVALID_ARGUMENT', message: /WKB/,
        });
      }
      const refreshed = await base.refresh();
      assert.equal(refreshed.metadata['current-snapshot-id'],
        base.metadata['current-snapshot-id']);
      assert.equal(await refreshed.countRows(), 5n);
    });
}

async function checkDimensionalQueries(table) {
  for (const axis of ['z', 'm']) {
    const where = {
      op: 'bbox-intersects',
      column: 'place',
      bounds: {
        xmin: -1,
        xmax: 1,
        ymin: -1,
        ymax: 1,
        [axis + 'min']: 5,
        [axis + 'max']: 6,
      },
    };
    assert.equal((await table.planFiles({ where })).length, 1);
    const rows = table.scan({ where, columns: ['id'] });
    assert.deepEqual(await Array.fromAsync(rows), [{ id: 1 }]);
    assert.equal(await table.countRows({ where }), 1n);
  }
}

test('keeps mixed-dimension files for queries with Z or M bounds', async (t) => {
  const root = await tablePath(t);
  for (const format of ['avro', 'parquet', 'orc']) {
    const table = await LocalTable.create(join(root, format), schema, {
      formatVersion: 3,
    });
    const appended = await table.append(mixedPoints, { format });
    const [{ file }] = await appended.planFiles();
    assert.ok(file.lowerBounds.has(2));
    await checkDimensionalQueries(appended);
  }
});

test('keeps mixed-dimension Parquet row groups without manifest bounds',
  async (t) => {
    const table = await LocalTable.create(await tablePath(t), schema, {
      formatVersion: 3,
      properties: { 'write.metadata.metrics.default': 'none' },
    });
    const appended = await table.append(mixedPoints);
    const [{ file }] = await appended.planFiles();
    assert.equal(file.lowerBounds?.has(2) ?? false, false);
    await checkDimensionalQueries(appended);
  },
);

test('filters WGS84 geography using each ellipsoidal edge algorithm',
  async (t) => {
    const root = await tablePath(t);
    const polarRing = (latitude) => [
      [-120, latitude], [0, latitude], [120, latitude], [-120, latitude],
    ];
    for (const algorithm of ['karney', 'vincenty', 'thomas', 'andoyer']) {
      const type = `geography(EPSG:4326, ${algorithm})`;
      const table = await LocalTable.create(join(root, algorithm), {
        ...schema,
        fields: [schema.fields[0], { ...schema.fields[1], type }],
      }, { formatVersion: 3 });
      const written = await table.append([
        { id: 1, place: wkb(1, [89, 60]) },
        { id: 2, place: wkb(2, [-60, 50, 60, 50], 2) },
        { id: 3, place: wkb(2, [60, -50, -60, -50], 2) },
        { id: 4, place: wkb(2, [170, 50, -170, 50], 2) },
        { id: 5, place: polygon([polarRing(80)]) },
        { id: 6, place: polygon([polarRing(80), polarRing(86).toReversed()]) },
        { id: 7, place: wkb(2, [0, 0, 179.9, 0.01], 2) },
      ]);
      const check = async (xmin, xmax, ymin, ymax, ids) => {
        const where = { op: 'bbox-intersects', column: 'place',
          bounds: { xmin, xmax, ymin, ymax } };
        const rows = await Array.fromAsync(written.scan({
          columns: ['id'], where,
        }));
        assert.deepEqual(rows.map(({ id }) => id).sort(), ids, algorithm);
        assert.equal(await written.countRows({ where }), BigInt(ids.length));
      };
      await check(89, 90, 60, 61, [1, 7]);
      // The WGS84 arc peaks at 67.2667 degrees, beyond the spherical peak.
      await check(-2, -1, 67.25, 67.26, [2]);
      await check(-2, -1, 67.27, 68, []);
      await check(-2, -1, -67.26, -67.25, [3]);
      await check(179, -179, 50.42, 50.43, [4, 7]);
      await check(-100, -90, 89, 90, [5]);
      await check(-100, -90, 83, 84, [5, 6]);
      await check(90, 91, 80.5, 80.7, [5, 6, 7]);
    }
  },
);

test('filters both poles and respects holes in spherical caps', async (t) => {
  const table = await LocalTable.create(await tablePath(t), {
    ...schema,
    fields: [schema.fields[0], { ...schema.fields[1], type: 'geography' }],
  }, { formatVersion: 3 });
  const north = (latitude) => [
    [-120, latitude], [0, latitude], [120, latitude], [-120, latitude],
  ];
  const rows = [
    { id: 1, place: polygon([north(80)]) },
    { id: 2, place: polygon([north(-80).toReversed()]) },
    { id: 3, place: polygon([north(80), north(86).toReversed()]) },
  ];
  const written = await table.append(rows);
  const matches = async (ymin, ymax) => Array.fromAsync(written.scan({
    columns: ['id'],
    where: { op: 'bbox-intersects', column: 'place',
      bounds: { xmin: 10, xmax: 11, ymin, ymax } },
  }));
  assert.deepEqual(await matches(89, 90), [{ id: 1 }]);
  assert.deepEqual(await matches(-90, -89), [{ id: 2 }]);
  assert.deepEqual(await matches(-1, 1), []);
  assert.deepEqual(await matches(84, 85), [{ id: 1 }, { id: 3 }]);
});

test('includes spherical arcs that touch or cross a pole', async (t) => {
  const table = await LocalTable.create(await tablePath(t), {
    ...schema,
    fields: [schema.fields[0], { ...schema.fields[1], type: 'geography' }],
  }, { formatVersion: 3 });
  const written = await table.append([
    { id: 1, place: wkb(2, [0, 90, 10, 80], 2) },
    { id: 2, place: wkb(2, [-170, 80, 10, 80], 2) },
  ]);
  const where = {
    op: 'bbox-intersects', column: 'place',
    bounds: { xmin: 90, xmax: 90, ymin: 90, ymax: 90 },
  };
  assert.equal(await written.countRows({ where }), 2n);
});
