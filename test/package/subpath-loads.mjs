import assert from 'node:assert/strict';
import { readFile, writeFile } from 'node:fs/promises';
import { registerHooks } from 'node:module';
import { resolve } from 'node:path';

const scenario = process.argv[2];
const rootImport = scenario === 'root';
const tableOperation =
  /^(write|scan|arrow|ipc)-(avro|orc|parquet|preview|native)$/.exec(scenario);
const subpath = tableOperation ? 'table' : scenario;
const budgets = {
  zstd: 6,
  metadata: 32,
  manifests: 55,
  avro: 55,
  orc: 65,
  parquet: 116,
  s3: 42,
  gcs: 42,
  azure: 42,
  maintenance: 30,
  'maintenance/distributed': 4,
  table: 105,
  rest: 110,
  'unity-catalog': 180,
  'catalog-sql': 80,
};
const fixtures = {
  avro: { formatVersion: 1, format: 'avro' },
  orc: { formatVersion: 2, format: 'orc' },
  parquet: { formatVersion: 3, format: 'parquet' },
  preview: {
    formatVersion: 4,
    format: 'avro',
    properties: { 'write.v4.manifest-layout': 'java-1.12-preview' },
  },
  native: { formatVersion: 4, format: 'avro' },
};
const schema = {
  type: 'struct',
  'schema-id': 0,
  fields: [{ id: 1, name: 'id', type: 'int', required: true }],
};
const metadataLocation = (name) => readFile(`${name}.location`, 'utf8');
const location = import.meta.resolve(
  rootImport ? 'iceberg-typescript' : `iceberg-typescript/${subpath}`,
);
const dist = new URL(rootImport ? './' : '../', location).href;
const loaded = new Set();
let loadedCrypto = false;
let loadedFilesystem = false;
const hooks = registerHooks({
  resolve(specifier, context, next) {
    loadedCrypto ||= specifier === 'node:crypto';
    loadedFilesystem ||=
      specifier === 'node:fs' || specifier === 'node:fs/promises';
    return next(specifier, context);
  },
  load(url, context, next) {
    if (url.startsWith('file:')) {
      loaded.add(url);
    }
    return next(url, context);
  },
});

try {
  const feature = await import(location);
  if (rootImport) {
    const table = await feature.IcebergTable.fromMetadata(
      await metadataLocation('avro'),
    );
    const tasks = await table.planFiles({ statsFields: [] });
    assert.equal(tasks.length, 1);
    assert.equal(tasks[0].file.recordCount, 1n);
    const filtered = await table.planFiles({
      statsFields: [],
      where: { op: 'and', predicates: [
        { op: 'gte', column: 'id', value: 40 },
        { op: 'lt', column: 'id', value: 50 },
      ] },
    });
    assert.equal(filtered.length, 1);
    const unrelated = [
      'manifests/avro/write-entries.js',
      'predicate/index.js',
      'scan/planning/delete-index.js',
      'scan/estimates.js',
      'parquet/index.js',
      'parquet/read/plaintext.js',
      'orc/write/index.js',
      'maintenance/compaction/index.js',
      'write/append/index.js',
      'write/index.js',
      'scan/incremental.js',
      'metadata-tables/index.js',
    ];
    assert.deepEqual(
      unrelated.filter((name) => loaded.has(new URL(name, dist).href)),
      [],
      'Root import and manifest planning loaded an unrelated reader or writer',
    );
    assert.equal('LocalTable' in feature, false);
    assert.equal('encodeParquet' in feature, false);
    const parquet = await import('iceberg-typescript/parquet');
    const rows = [{ id: 42 }];
    const bytes = parquet.encodeParquet(schema, rows);
    const reader = new URL('parquet/read/plaintext.js', dist).href;
    assert.equal(loaded.has(reader), false);
    assert.deepEqual(await parquet.decodeParquet(bytes, schema), rows);
    assert.equal(loaded.has(reader), true);
    assert.equal(loaded.has(new URL('parquet/index.js', dist).href), false);
  } else if (tableOperation) {
    const [, operation, name] = tableOperation;
    const { format, ...settings } = fixtures[name];
    if (operation === 'write') {
      const table = await feature.LocalTable.create(
        resolve(name),
        schema,
        settings,
      );
      const written = await table.append([{ id: 42 }], { format });
      await writeFile(`${name}.location`, written.metadataLocation);
      const head = written.metadata.snapshots.at(-1);
      assert.equal(Boolean(head['root-manifest']), name === 'native');
      assert.equal(Boolean(head['manifest-list']), name !== 'native');
    } else {
      const table = await feature.IcebergTable.fromMetadata(
        await metadataLocation(name),
      );
      if (operation === 'arrow') {
        const { scanArrow } = await import('iceberg-typescript/arrow');
        const [batch] = await Array.fromAsync(scanArrow(table));
        assert.deepEqual([...batch.getChild('id').toArray()], [42]);
        const { RecordBatch } = await import('arrow-typescript');
        assert.equal(batch.constructor, RecordBatch);
        const unrelated = [
          'predicate/index.js',
          'scan/count.js',
          'scan/task-delete-loader.js',
          'scan/equality-fields.js',
          'deletes/deletion-vector.js',
          'manifests/avro/write-entries.js',
          'parquet/page-index.js',
          'parquet/read/pruning.js',
          'parquet/read/pruning/membership.js',
          'parquet/read/scan/flat-prefix.js',
          'parquet/read/scan/small-file.js',
          'parquet/read/variant-pruning.js',
          'partition/projection-history.js',
        ];
        assert.deepEqual(
          unrelated.filter((file) => loaded.has(new URL(file, dist).href)),
          [],
          'An unfiltered Arrow scan loaded an unrelated module',
        );
      } else if (operation === 'ipc') {
        const { scanArrowIPC } = await import('iceberg-typescript/arrow');
        const chunks = await Array.fromAsync(scanArrowIPC(table));
        const stream = Buffer.concat(chunks);
        assert.ok(stream.length > 8);
        assert.equal(stream.readInt32LE(0), -1);
      } else {
        assert.deepEqual(await Array.fromAsync(table.scan()), [{ id: 42 }]);
      }
    }
  } else if (subpath === 'table') {
    assert.equal(typeof feature.LocalTable.create, 'function');
    const table = await feature.IcebergTable.fromMetadata(
      await metadataLocation('avro'),
    );
    assert.equal(table.schema.fields[0].name, 'id');
  } else if (subpath === 'zstd') {
    const { zstdDecompressSync } = await import('node:zlib');
    const input = Buffer.from('exported Zstandard compressor '.repeat(20));
    assert.deepEqual(zstdDecompressSync(feature.compressZstd(input)), input);
  } else if (subpath === 'avro') {
    const compressed = {
      bzip2: [
        'T2JqAQQWYXZyby5zY2hlbWEMImxvbmciFGF2cm8uY29kZWMKYnppcDIASc',
        'X09bKVxUm3ezHtfRDOaQROQlpoOTFBWSZTWTQp2FYAAABCABAABAAgACEA',
        'grF3JFOFCQNCnYVgScX09bKVxUm3ezHtfRDOaQ==',
      ],
      xz: [
        'T2JqAQQWYXZyby5zY2hlbWEMImxvbmciFGF2cm8uY29kZWMEeHoAScX09b',
        'KVxUm3ezHtfRDOaQSIAf03elhaAAAE5ta0RgTABgIhARYAAAAAAAAAAAAR',
        'y8JMAQABAlQAAABGB5Stxfc/iQABIgInkjppH7bzfQEAAAAABFlaScX09b',
        'KVxUm3ezHtfRDOaQ==',
      ],
    };
    for (const [codec, parts] of Object.entries(compressed)) {
      const path = new URL(`compression/${codec}.js`, dist).href;
      assert.equal(loaded.has(path), false);
      const bytes = Buffer.from(parts.join(''), 'base64');
      const { records } = feature.decodeAvro(bytes);
      assert.equal(loaded.has(path), false);
      assert.deepEqual([...records], [1n, 42n]);
      assert.equal(loaded.has(path), true);
      const limited = feature.decodeAvro(bytes, {
        readLimits: { avroDecodedBlockBytes: 1 },
      });
      assert.throws(
        () => [...limited.records], { icebergCode: 'DATA_SIZE_LIMIT' },
      );
    }
  } else if (subpath === 'maintenance') {
    assert.deepEqual(feature.planSnapshotExpiration({}, { now: 0 }), {
      snapshotIds: [],
      refNames: [],
    });
  } else if (subpath === 'catalog-sql') {
    const catalog = await feature.SQLiteCatalog.open(':memory:', {
      warehouse: resolve('warehouse'),
    });
    try {
      await catalog.createNamespace(['test']);
      assert.deepEqual(await catalog.listNamespaces(), [['test']]);
    } finally {
      catalog.close();
    }
  } else if (subpath === 'rest') {
    const metadataPath = await metadataLocation('avro');
    const metadata = JSON.parse(await readFile(new URL(metadataPath), 'utf8'));
    const catalog = await feature.RestCatalog.connect(
      'https://catalog.example/',
      {
        fetch: async (input) => {
          const path = new URL(input).pathname;
          if (path === '/v1/config') {
            return Response.json({});
          }
          assert.equal(path, '/v1/namespaces/test/tables/sample');
          return Response.json({ 'metadata-location': metadataPath, metadata });
        },
      },
    );
    const loaded = await catalog.loadTable({
      namespace: ['test'],
      name: 'sample',
    });
    assert.equal(loaded.schema.fields[0].name, 'id');
    assert.equal(typeof loaded.scan, 'function');
  } else if (subpath === 'unity-catalog') {
    const catalog = await feature.UnityCatalog.connect({
      workspaceUrl: 'https://catalog.example',
      catalog: 'main',
      credentials: {
        async authHeaders() {
          return [{ key: 'Authorization', value: 'Bearer fixture' }];
        },
      },
      async fetch(url, init) {
        assert.equal(
          new Headers(init.headers).get('authorization'),
          'Bearer fixture',
        );
        return Response.json(
          new URL(url).pathname.endsWith('/namespaces')
            ? { namespaces: [['events']] }
            : {},
        );
      },
    });
    assert.deepEqual(await catalog.listNamespaces(), [['events']]);
  } else if (subpath === 'manifests') {
    const spec = { 'spec-id': 0, fields: [] };
    const file = {
      path: 'file:///tmp/example.avro',
      format: 'AVRO',
      content: feature.FileContent.Data,
      partition: {},
      recordCount: 1n,
      fileSize: 100n,
    };
    const entry = {
      status: feature.EntryStatus.Added,
      snapshotId: 1n,
      dataSequenceNumber: 1n,
      fileSequenceNumber: 1n,
      file,
    };
    const encoded = feature.encodeManifest(
      { version: 2, schema, spec, content: 0 },
      [entry],
    );
    const manifests = feature.encodeManifestList(2, 1n, undefined, 1n, [
      {
        path: 'file:///tmp/example-m0.avro',
        length: BigInt(encoded.length),
        content: 0,
        partitionSpecId: 0,
        snapshotId: 1n,
        sequenceNumber: 1n,
        minSequenceNumber: 1n,
        addedFilesCount: 1,
        addedRowsCount: 1n,
        existingFilesCount: 0,
        existingRowsCount: 0n,
        deletedFilesCount: 0,
        deletedRowsCount: 0n,
        partitions: null,
      },
    ]);
    const [manifest] = feature.readManifestList(manifests);
    const [result] = feature.readManifest(encoded, manifest, spec);
    assert.equal(result.dataSequenceNumber, 1n);
    assert.equal(result.file.path, file.path);
    assert.equal(result.file.recordCount, 1n);
  }
} finally {
  hooks.deregister();
}

const modules = [...loaded]
  .filter((url) => url.startsWith(dist))
  .map((url) => url.slice(dist.length));
if (scenario === 'table') {
  assert.equal(loadedCrypto, false);
}
if (subpath === 'maintenance') {
  assert.equal(loadedFilesystem, false, `/${subpath} loaded the filesystem`);
}
if (rootImport) {
  assert.ok(modules.includes('index.js'));
} else if (!tableOperation) {
  assert.ok(
    modules.length > 0 && modules.length <= budgets[subpath],
    `/${subpath} loaded ${modules.length} modules (budget ${budgets[subpath]})`,
  );
  assert.ok(
    !modules.some(
      (name) =>
        name === 'index.js' ||
        (subpath !== 'table' &&
          /^table\/(?:iceberg-table|local-table)\.js$/.test(name)) ||
        (subpath !== 'rest' && name === 'rest/catalog.js') ||
        (subpath !== 'catalog-sql' &&
          /^catalog\/sql\/(?:sqlite|postgres)\/catalog\.js$/.test(name)),
    ),
    `/${subpath} loaded an unrelated table or catalog stack`,
  );
  const unavailable = [
    'write/index.js',
    'scan/index.js',
    'rest/table-storage.js',
    'manifests/compat/java-preview.js',
    'manifests/v4/read-tree.js',
  ];
  if (subpath !== 'parquet') {
    unavailable.push(
      'parquet/index.js',
      'parquet/write/index.js',
      'parquet/read/decode.js',
    );
  }
  if (subpath !== 'orc') {
    unavailable.push('orc/index.js', 'orc/write/index.js');
  }
  if (subpath === 'parquet' || subpath === 'orc') {
    unavailable.push('avro/index.js', 'avro/container.js');
  }
  assert.deepEqual(
    unavailable.filter((name) => modules.includes(name)),
    [],
    `/${subpath} loaded unrelated operations`,
  );
} else {
  const [, operation, name] = tableOperation;
  const orc = [operation === 'write' ? 'orc/write/index.js' : 'orc/index.js'];
  const parquet = [
    'parquet/index.js', 'parquet/write/index.js', 'parquet/read/plaintext.js',
  ];
  const draft = [
    'write/snapshot/root-manifest.js',
    'manifests/v4/read-tree.js',
    'manifests/v4/codec.js',
  ];
  const knownLayout = name === 'preview' || name === 'native';
  const unavailable = [
    ...(name === 'orc' ? [] : orc),
    ...(name === 'parquet' || knownLayout ? [] : parquet),
    ...(name === 'preview' ? [] : ['manifests/compat/java-preview.js']),
    ...(name === 'native' ? [] : draft),
    'index.js',
  ];
  assert.deepEqual(
    unavailable.filter((name) => modules.includes(name)),
    [],
    `${scenario} loaded unrelated codecs or layouts`,
  );
  if (name === 'orc') {
    assert.ok(modules.includes(orc[0]), scenario);
  }
  if (name === 'parquet') {
    assert.ok(
      modules.includes(
        operation === 'write'
          ? 'parquet/write/index.js'
          : 'parquet/read/plaintext.js',
      ),
      scenario,
    );
  }
  if (name === 'preview') {
    assert.ok(modules.includes('manifests/compat/java-preview.js'), scenario);
  }
  if (name === 'native') {
    assert.ok(modules.includes('manifests/v4/codec.js'), scenario);
  }
}
const dependencies = [...loaded];
const arrowScan = tableOperation?.[1] === 'arrow';
const ipcScan = tableOperation?.[1] === 'ipc';
assert.equal(modules.includes('arrow/ipc.js'), ipcScan);
assert.equal(
  dependencies.some((url) => /\/node_modules\/arrow-typescript\//.test(url)),
  arrowScan || ipcScan,
  `${scenario} loaded an unexpected Arrow dependency set`,
);
assert.ok(
  !dependencies.some((url) =>
    /\/node_modules\/(?:@aws-sdk|@smithy)\//.test(url),
  ),
  `${scenario} loaded the AWS SDK`,
);
console.log(`${scenario} loaded ${modules.length} project modules`);
