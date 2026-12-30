import assert from 'node:assert/strict';
import { test } from 'node:test';
import {
  createMetadata, RestCatalog, stringifyIcebergJson,
} from 'iceberg-typescript';
import { encodeRows } from 'iceberg-typescript/avro';
import { scanTaskReader } from '../../../dist/catalog/rest/scan/index.js';
import { positionSchema } from '../../../dist/scan/index.js';

const location = 'memory://warehouse/events';
const schema = {
  type: 'struct',
  'schema-id': 0,
  fields: [
    { id: 1, name: 'id', type: 'long', required: true },
    { id: 2, name: 'p', type: 'int', required: true },
  ],
};
const spec = {
  'spec-id': 0,
  fields: [{
    'source-id': 2, 'field-id': 1000, name: 'p', transform: 'identity',
  }],
};
const metadata = {
  ...createMetadata(location, schema, {
    formatVersion: 2, partitionSpec: spec,
  }),
  'last-sequence-number': 4,
  'current-snapshot-id': 10,
  snapshots: [{
    'snapshot-id': 10,
    'sequence-number': 4,
    'timestamp-ms': 1,
    'schema-id': 0,
    'manifest-list': location + '/metadata/snap.avro',
    summary: { operation: 'overwrite' },
  }],
  refs: { main: { type: 'branch', 'snapshot-id': 10 } },
};
const data = {
  'file-path': location + '/data.avro',
  'file-format': 'avro',
  'file-size-in-bytes': 128,
  'record-count': 2,
  'spec-id': 0,
  partition: [1],
  content: 'data',
};
const equality = {
  ...data,
  'file-path': location + '/keys.avro',
  'record-count': 1,
  content: 'equality-deletes',
  'equality-ids': [1],
};
const positions = {
  ...data,
  'file-path': location + '/positions.avro',
  'record-count': 1,
  content: 'position-deletes',
};

test('server scans keep valid rows and skip irrelevant delete reads', async () => {
  const rows = [{ id: 1n, p: 1 }, { id: 2n, p: 1 }];
  const files = new Map([
    [data['file-path'], encodeRows(schema, rows)],
    [equality['file-path'], encodeRows(
      { ...schema, fields: [schema.fields[0]] }, [{ id: 1n }],
    )],
    [positions['file-path'], encodeRows(
      positionSchema, [{ file_path: data['file-path'], pos: 0n }],
    )],
  ]);
  const sized = (file) => ({
    ...file, 'file-size-in-bytes': files.get(file['file-path']).length,
  });
  const reads = [];
  let deletion;
  const catalog = await RestCatalog.connect('https://catalog.invalid', {
    fileIO: () => ({
      async read(path) {
        reads.push(path);
        return files.get(path);
      },
    }),
    async fetch(url) {
      if (url.pathname === '/v1/config') {
        return Response.json({ endpoints: [
          'POST /v1/{prefix}/namespaces/{namespace}/tables/{table}/plan',
        ] });
      }
      if (url.pathname.endsWith('/plan')) {
        return new Response(stringifyIcebergJson({
          status: 'completed',
          'delete-files': [sized(deletion)],
          'file-scan-tasks': [{
            'data-file': sized(data),
            'data-sequence-number': 3,
            'delete-file-references': [0],
          }],
        }));
      }
      return new Response(stringifyIcebergJson({
        metadata, config: { 'scan-planning-mode': 'server' },
      }));
    },
  });
  const id = { namespace: ['db'], name: 'events' };
  for (const [file, sequence, partition, applies] of [
    [equality, 3, 1, false],
    [equality, 4, 2, false],
    [positions, 2, 1, false],
    [positions, 3, 2, false],
    [equality, 4, 1, true],
    [positions, 3, 1, true],
  ]) {
    deletion = {
      ...file, 'data-sequence-number': sequence, partition: [partition],
    };
    reads.length = 0;
    const label = `${file.content}, seq ${sequence}, partition ${partition}`;
    const actual = await Array.fromAsync(catalog.scan(id));
    assert.deepEqual(actual, applies ? [rows[1]] : rows, label);
    assert.equal(reads.includes(file['file-path']), applies, label);
    assert.equal(await catalog.countRows(id), applies ? 1n : 2n, label);
  }
});

test('a shared REST delete is scoped independently for each data file', () => {
  const sequence = 9_007_199_254_740_993n;
  const read = scanTaskReader(metadata, schema);
  const result = read({
    'delete-files': [
      { ...equality, 'data-sequence-number': sequence },
      { ...positions, 'data-sequence-number': sequence },
    ],
    'file-scan-tasks': [sequence - 1n, sequence, sequence + 1n].map((seq) => ({
      'data-file': {
        ...data, 'file-path': location + '/' + seq, 'data-sequence-number': seq,
      },
      'delete-file-references': [0, 1],
    })),
  });
  assert.deepEqual(result.map((task) => task.deletes.map((d) => d.file.path)), [
    [equality['file-path'], positions['file-path']],
    [positions['file-path']],
    [],
  ]);
});

test('REST keeps global equality deletes across specs and handles absent sequences', () => {
  const read = scanTaskReader({
    ...metadata,
    'partition-specs': [
      spec, { 'spec-id': 1, fields: [] }, { ...spec, 'spec-id': 2 },
    ],
  }, schema);
  const [task] = read({
    'delete-files': [
      { ...equality, 'spec-id': 1, partition: [], 'data-sequence-number': 4 },
      { ...equality, 'spec-id': 2, 'file-path': location + '/other.avro' },
      { ...positions, 'referenced-data-file': location + '/other-data.avro' },
      { ...positions, 'file-path': location + '/shared.avro' },
    ],
    'file-scan-tasks': [{
      'data-file': data, 'delete-file-references': [0, 1, 2, 3],
    }],
  });
  assert.deepEqual(task.deletes.map((d) => d.file.path), [
    equality['file-path'], location + '/shared.avro',
  ]);
});

test('a vector supersedes position deletes but retains applicable equality keys', () => {
  const read = scanTaskReader({ ...metadata, 'format-version': 3 }, schema);
  const vector = {
    ...positions,
    'file-format': 'puffin',
    'file-path': location + '/vector.puffin',
    'referenced-data-file': data['file-path'],
    'content-offset': 4,
    'content-size-in-bytes': 40,
    'data-sequence-number': 1,
  };
  const [task] = read({
    'delete-files': [
      positions,
      { ...equality, 'data-sequence-number': 0 },
      vector,
      { ...equality, 'file-path': location + '/new.avro',
        'data-sequence-number': 1 },
    ],
    'file-scan-tasks': [{
      'data-file': { ...data, 'data-sequence-number': 0 },
      'delete-file-references': [0, 1, 2, 3],
    }],
  });
  assert.deepEqual(task.deletes.map((d) => d.file.path), [
    vector['file-path'], location + '/new.avro',
  ]);
});
