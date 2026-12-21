import assert from 'node:assert/strict';
import { mkdtemp, readFile, rename, rm, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { pathToFileURL } from 'node:url';
import test from 'node:test';
import {
  IcebergTable,
  createMetadata,
  parseIcebergJson,
  parseMetadata,
  stringifyIcebergJson,
} from '../../dist/index.js';
import { LocalTable } from '../../dist/entrypoints/table.js';
import {
  relativizeMetadataPath,
  resolveMetadataPath,
} from '../../dist/metadata/location.js';
import { wireMetadata } from '../../dist/metadata/schema/schema-json.js';
import {
  RestDraftMetadata,
} from '../../dist/catalog/rest/transaction/metadata.js';

const schema = {
  type: 'struct',
  'schema-id': 0,
  fields: [{ id: 1, name: 'id', required: true, type: 'int' }],
};
const base = 's3://bucket/warehouse/table';

test('rejects an unknown native v4 snapshot operation', async (t) => {
  const location = await mkdtemp(join(tmpdir(), 'iceberg-v4-operation-'));
  t.after(() => rm(location, { recursive: true, force: true }));
  const table = await LocalTable.create(location, schema, { formatVersion: 4 });
  const written = await table.append([{ id: 1 }]);
  const metadata = structuredClone(written.metadata);
  metadata.snapshots[0].summary.operation = 'typo';
  assert.throws(() => parseMetadata(stringifyIcebergJson(metadata)), {
    icebergCode: 'INVALID_METADATA',
    message: /Invalid operation for snapshot .*: typo/,
  });
});

test('relative metadata paths preserve scheme-like object keys', () => {
  const absolute = `${base}/tenant:rows.parquet`;
  const stored = relativizeMetadataPath(base, absolute);
  assert.equal(stored, absolute);
  assert.equal(resolveMetadataPath(base, stored), absolute);
  assert.equal(relativizeMetadataPath(base, `${base}/data/tenant:rows.parquet`),
    'data/tenant:rows.parquet');
});

test('v4 paths preserve separators and reject relative navigation', () => {
  for (const path of ['./metadata/root.parquet', 'a/../root.parquet',
    'a/%2E%2e/root.parquet', 'a\\..\\root.parquet']) {
    assert.throws(
      () => resolveMetadataPath(base, path), /Unsupported relative metadata/,
    );
    assert.throws(
      () => relativizeMetadataPath(base, path), /Unsupported relative metadata/,
    );
    assert.equal(relativizeMetadataPath(base, `${base}/${path}`),
      `${base}/${path}`);
  }
  assert.equal(resolveMetadataPath(base + '/', '/metadata/root.parquet'),
    `${base}///metadata/root.parquet`);
  const metadata = createMetadata(base, schema, { formatVersion: 4 });
  metadata['metadata-log'] = [{
    'timestamp-ms': 1, 'metadata-file': '../metadata/v1.metadata.json',
  }];
  assert.throws(
    () => parseMetadata(stringifyIcebergJson(metadata)),
    /Unsupported relative metadata/,
  );
});

test('guards layout edits while incompatible v4 snapshots are retained', async (
  t,
) => {
  const directory = await mkdtemp(join(tmpdir(), 'iceberg-v4-layout-'));
  t.after(() => rm(directory, { recursive: true, force: true }));
  const property = 'write.v4.manifest-layout';
  const preview = 'java-1.12-preview';
  let table = await LocalTable.create(directory, schema, { formatVersion: 4 });
  table = await table.updateProperties({ [property]: preview });
  table = await table.updateProperties({ [property]: 'draft' });
  table = await table.updateProperties({ [property]: preview });
  table = await table.append([{ id: 1 }]);
  const original = table.metadataLocation;
  await assert.rejects(
    table.updateProperties({ [property]: 'draft' }),
    /retains its snapshots/,
  );
  await assert.rejects(
    table.updateProperties({}, [property]), /retains its snapshots/,
  );
  assert.equal((await LocalTable.open(directory)).metadataLocation, original);
  const draft = new RestDraftMetadata(
    table.metadata, table.metadata['table-uuid'],
  );
  assert.throws(
    () => draft.updateProperties({}, [property]), /retains its snapshots/,
  );
  assert.deepEqual(draft.updates, []);
  table = await table.append([{ id: 2 }]);
  const previewRows = await Array.fromAsync(table.scan());
  assert.deepEqual(previewRows.sort((a, b) => a.id - b.id), [
    { id: 1 }, { id: 2 },
  ]);
  const path = new URL(table.metadataLocation);
  const external = parseIcebergJson(await readFile(path, 'utf8'));
  delete external.properties[property];
  await writeFile(path, stringifyIcebergJson(external));
  const imported = await LocalTable.open(directory);
  await assert.rejects(
    imported.updateProperties({ [property]: 'draft' }), /retains its snapshots/,
  );

  let native = await LocalTable.create(join(directory, 'native'), schema, {
    formatVersion: 4,
  });
  native = await native.append([{ id: 1 }]);
  await assert.rejects(
    native.updateProperties({ [property]: preview }), /native v4 root/,
  );

  let upgraded = await LocalTable.create(join(directory, 'upgraded'), schema, {
    formatVersion: 3,
  });
  upgraded = await upgraded.append([{ id: 1 }]);
  upgraded = await upgraded.upgrade(4);
  upgraded = await upgraded.updateProperties({ [property]: preview });
  upgraded = await upgraded.updateProperties({}, [property]);
  upgraded = await upgraded.append([{ id: 2 }]);
  assert.ok(upgraded.metadata.snapshots.at(-1)['root-manifest']);
});

test('normalizes v4 metadata relative paths using a catalog location', () => {
  const state = createMetadata(base, schema, { formatVersion: 4 });
  assert.equal(state['next-row-id'], 0n);
  assert.equal(state['current-snapshot-id'], null);
  delete state.location;
  state.snapshots = [
    {
      'snapshot-id': 1n,
      'timestamp-ms': 10,
      'manifest-list': '/old/table/metadata/list.avro',
    },
    {
      'snapshot-id': 2n,
      'parent-snapshot-id': 1n,
      'timestamp-ms': 11,
      'sequence-number': 1n,
      'first-row-id': 0n,
      'added-rows': 0n,
      'root-manifest': 'metadata/root.parquet',
      'root-size-in-bytes': 1n,
      summary: { operation: 'append' },
    },
  ];
  state['last-sequence-number'] = 1n;
  state['metadata-log'] = [
    { 'timestamp-ms': 9, 'metadata-file': 'metadata/previous.json' },
  ];
  state['partition-statistics'] = [
    {
      'snapshot-id': 2n,
      'statistics-path': 's3://other/stats.avro',
      'file-size-in-bytes': 1n,
    },
  ];
  const input = stringifyIcebergJson(state);
  assert.throws(() => parseMetadata(input), /absolute table location/);
  const table = IcebergTable.fromMetadataJson(input, undefined, undefined, {
    tableLocation: base,
  });
  const parsed = table.metadata;
  assert.equal(parsed.location, base);
  assert.equal(
    parsed.snapshots[0]['manifest-list'],
    'file:/old/table/metadata/list.avro',
  );
  assert.equal(
    parsed.snapshots[1]['root-manifest'],
    base + '/metadata/root.parquet',
  );
  assert.equal(
    parsed['metadata-log'][0]['metadata-file'],
    base + '/metadata/previous.json',
  );
  assert.equal(
    parsed['partition-statistics'][0]['statistics-path'],
    's3://other/stats.avro',
  );
  assert.equal(
    wireMetadata(parsed).snapshots[1]['root-manifest'],
    'metadata/root.parquet',
  );
  state.snapshots[1]['timestamp-ms'] = 10;
  assert.throws(
    () => parseMetadata(stringifyIcebergJson(state), { tableLocation: base }),
    /timestamp must exceed/,
  );
});

test(
  'preserves absolute file paths with different URI spellings',
  () => {
    const relative = relativizeMetadataPath(
      'file:///warehouse/table',
      'file:/warehouse/table/data/name=a%2Fb.parquet',
    );
    assert.equal(relative, 'file:/warehouse/table/data/name=a%2Fb.parquet');
    assert.equal(
      resolveMetadataPath('file:///warehouse/table', relative),
      'file:/warehouse/table/data/name=a%2Fb.parquet',
    );
    assert.equal(
      relativizeMetadataPath(
        'file:/warehouse/table',
        'file:/warehouse/table/data/name=a%2Fb.parquet',
      ),
      'data/name=a%2Fb.parquet',
    );
    assert.equal(
      relativizeMetadataPath(base, 's3://bucket/warehouse/table2/data/a'),
      's3://bucket/warehouse/table2/data/a',
    );
    assert.equal(
      resolveMetadataPath(base + '/', '/data/a'),
      base + '///data/a',
    );
  },
);

test('keeps catalog-managed locations across v4 local commits', async (t) => {
  const warehouse = await mkdtemp(join(tmpdir(), 'iceberg-v4-location-'));
  t.after(() => rm(warehouse, { recursive: true, force: true }));
  const directory = join(warehouse, 'catalog-table');
  const table = await LocalTable.create(directory, schema, {
    formatVersion: 4,
  });
  const path = new URL(table.metadataLocation);
  const source = JSON.parse(await readFile(path, 'utf8'));
  delete source.location;
  await writeFile(path, JSON.stringify(source));
  assert.equal(
    (await LocalTable.open(directory)).metadata.location,
    pathToFileURL(directory).href,
  );
  assert.equal(
    (
      await IcebergTable.fromMetadata(path.href, undefined, {
        tableLocation: pathToFileURL(directory).href,
      })
    ).metadata.location,
    pathToFileURL(directory).href,
  );
  let opened = await LocalTable.open(directory);
  opened = await opened.append([{ id: 1 }]);
  opened = await opened.updateProperties({ 'write.format.default': 'avro' });
  const written = JSON.parse(await readFile(
    new URL(opened.metadataLocation), 'utf8',
  ));
  assert.equal(Object.hasOwn(written, 'location'), false);
  const relocated = join(warehouse, 'relocated');
  await rename(directory, relocated);
  const reopened = await LocalTable.open(relocated);
  assert.equal(reopened.metadata.location, pathToFileURL(relocated).href);
  assert.deepEqual(
    await Array.fromAsync(reopened.scan()),
    [{ id: 1 }],
  );
});

test(
  'relocates v4 metadata and escaped partition artifacts with the table directory',
  async (t) => {
    const warehouse = await mkdtemp(join(tmpdir(), 'iceberg-v4-relocation-'));
    t.after(() => rm(warehouse, { recursive: true, force: true }));
    const before = join(warehouse, 'original table');
    const after = join(warehouse, 'moved table');
    const partitioned = {
      ...schema,
      fields: [
        ...schema.fields,
        { id: 2, name: 'value', required: true, type: 'string' },
      ],
    };
    let table = await LocalTable.create(before, partitioned, {
      formatVersion: 4,
      partitionSpec: {
        'spec-id': 0,
        fields: [
          {
            'source-id': 2,
            'field-id': 1000,
            transform: 'identity',
            name: 'value',
          },
        ],
      },
    });
    table = await table.append([
      { id: 1, value: 'a/b' },
      { id: 2, value: 'a/b' },
    ]);
    const [task] = await table.planFiles();
    table = await table.deletePositions([
      { path: task.file.path, position: 1n },
    ]);
    const path = new URL(table.metadataLocation);
    const payload = parseMetadata(await readFile(path));
    const wire = wireMetadata(payload);
    delete wire.location;
    await writeFile(path, stringifyIcebergJson(wire));
    await rename(before, after);
    table = await LocalTable.open(after);
    assert.deepEqual(await Array.fromAsync(table.scan()), [
      { id: 1, value: 'a/b' },
    ]);
    assert.match(
      (await table.planFiles())[0].file.path,
      /moved table\/data\/value=a%2Fb/,
    );
  },
);
