import assert from 'node:assert/strict';
import { mkdtemp, readFile, readdir, rm, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { test } from 'node:test';
import {
  createMetadata,
  IcebergTable,
  parseMetadata,
  stringifyIcebergJson,
} from '../../../dist/index.js';
import {
  encodeManifest,
  encodeManifestList,
  EntryStatus,
  FileContent,
  ManifestContent,
  readManifest,
  readManifestList,
} from '../../../dist/entrypoints/manifests.js';
import { LocalTable } from '../../../dist/entrypoints/table.js';
import { selectSnapshot } from '../../../dist/entrypoints/metadata.js';
import {
  stageSnapshot,
} from '../../../dist/catalog/rest/transaction/stage-snapshot.js';
import { encodeRows } from '../../../dist/entrypoints/avro.js';
import {
  decodeInternalAvro,
  encodeAvro,
} from '../../../dist/avro/container/index.js';
import { lineageFields } from '../../../dist/metadata/index.js';
import { checkRowIdAllocation } from
  '../../../dist/write/snapshot/prepare-manifest-list.js';

const schema = {
  type: 'struct',
  'schema-id': 0,
  fields: [{ id: 1, name: 'id', type: 'int', required: true }],
};
const spec = { 'spec-id': 0, fields: [] };
const maxLong = (1n << 63n) - 1n;

async function create(t, formatVersion) {
  const dir = await mkdtemp(join(tmpdir(), 'iceberg-manifest-lineage-'));
  t.after(() => rm(dir, { recursive: true, force: true }));
  return LocalTable.create(dir, schema, {
    formatVersion,
    properties: { 'commit.manifest-merge.enabled': 'false' },
  });
}

test('reuses legacy manifest-list validation after upgrading to v3', async (t) => {
  let table = await create(t, 2);
  table = await table.append([{ id: 1 }]);
  table = await table.append([{ id: 2 }]);
  const paths = table.metadata.snapshots.map(
    ({ 'manifest-list': path }) => path,
  );
  table = await (await table.upgrade(3)).append([{ id: 3 }]);
  const reads = [];
  const io = {
    read(path) {
      reads.push(path);
      return readFile(new URL(path));
    },
  };
  await checkRowIdAllocation(io, table.metadata, undefined);
  assert.deepEqual(reads.splice(0), paths);
  await checkRowIdAllocation(io, table.metadata, undefined);
  assert.deepEqual(reads, []);
});

async function replaceCounts(table, fields, firstRowId) {
  const snapshot = selectSnapshot(table.metadata);
  const location = new URL(snapshot['manifest-list']);
  const manifests = readManifestList(await readFile(location)).map(
    (manifest) => ({ ...manifest, ...fields }),
  );
  const bytes = encodeManifestList(
    table.metadata['format-version'],
    snapshot['snapshot-id'],
    snapshot['parent-snapshot-id'],
    snapshot['sequence-number'] ?? 0n,
    manifests,
    firstRowId ?? snapshot['first-row-id'],
  );
  await writeFile(location, bytes);
}

async function replaceTableMetadata(table, metadata) {
  await writeFile(
    new URL(table.metadataLocation),
    stringifyIcebergJson(metadata),
  );
  return LocalTable.open(table.directory);
}

test('v2 manifests only inherit sequences for added entries', async (t) => {
  const table = await (await create(t, 2)).append([{ id: 1 }]);
  const [{ file }] = await table.planFiles();
  const options = { version: 2, schema, spec, content: ManifestContent.Data };
  const entry = { snapshotId: 1n, file };
  for (const status of [EntryStatus.Existing, EntryStatus.Deleted]) {
    for (const sequences of [
      { dataSequenceNumber: null, fileSequenceNumber: 1n },
      { dataSequenceNumber: 0n, fileSequenceNumber: null },
    ]) {
      assert.throws(
        () => encodeManifest(options, [{ ...entry, status, ...sequences }]),
        {
          icebergCode: 'INVALID_ARGUMENT',
          message: /requires.*sequence numbers/,
        },
      );
    }
    assert.doesNotThrow(() => encodeManifest(options, [{
      ...entry, status, dataSequenceNumber: 0n, fileSequenceNumber: 0n,
    }]));
  }
  assert.doesNotThrow(() => encodeManifest(options, [{
    ...entry, status: EntryStatus.Added,
    dataSequenceNumber: null, fileSequenceNumber: null,
  }]));
  for (const sequence of ['dataSequenceNumber', 'fileSequenceNumber']) {
    assert.throws(() => encodeManifest(options, [{
      ...entry, status: EntryStatus.Added,
      dataSequenceNumber: null, fileSequenceNumber: null, [sequence]: -1n,
    }]), { icebergCode: 'INVALID_ARGUMENT', message: /Negative manifest/ });
  }
});

test('defaults historical snapshot sequences after a v1 to v2 upgrade',
  async (t) => {
    const before = await (await create(t, 1)).append([{ id: 1 }]);
    const original = selectSnapshot(before.metadata);
    assert.equal(original['sequence-number'], undefined);
    const upgraded = await before.upgrade(2);
    assert.equal(selectSnapshot(upgraded.metadata)['sequence-number'], 0n);
    const appended = await upgraded.append([{ id: 2 }]);
    const reopened = await LocalTable.open(appended.directory);
    assert.equal(selectSnapshot(reopened.metadata, {
      snapshotId: original['snapshot-id'],
    })['sequence-number'], 0n);
    assert.equal(selectSnapshot(reopened.metadata)['sequence-number'], 1n);
    const historical = { snapshotId: original['snapshot-id'] };
    assert.equal(await reopened.countRows(historical), 1n);
    assert.deepEqual(await Array.fromAsync(reopened.scan(historical)), [
      { id: 1 },
    ]);
  },
);

test('rejects invalid v2 snapshot manifest locations and sequences', async (t) => {
  const first = await (await create(t, 2)).append([{ id: 1 }]);
  const table = await first.append([{ id: 2 }]);
  const parse = (edit) => {
    const metadata = structuredClone(table.metadata);
    const snapshot = selectSnapshot(metadata);
    edit(snapshot);
    return parseMetadata(stringifyIcebergJson(metadata));
  };
  assert.throws(() => parse((snapshot) => {
    delete snapshot['manifest-list'];
    snapshot.manifests = [];
  }), /requires a manifest-list/);
  assert.throws(() => parse((snapshot) => {
    snapshot.manifests = [];
  }), /Invalid manifest-list/);
  assert.throws(() => parse((snapshot) => {
    delete snapshot['sequence-number'];
  }), /requires a sequence-number above its parent/);
  assert.throws(() => parse((snapshot) => {
    snapshot['sequence-number'] = 1n;
  }), /Duplicate snapshot sequence-number/);
});

test('verifies v2 snapshot operations while preserving ordinary reads',
  async (t) => {
    const table = await (await create(t, 2)).append([{ id: 1 }]);
    await assert.rejects(stageSnapshot(
      {
        async read() { assert.fail('Cannot read before validation'); },
        async write() { assert.fail('Cannot stage an invalid snapshot'); },
        async delete() {},
      },
      table.metadata,
      selectSnapshot(table.metadata),
      { groups: [], removed: [], summary: {} },
    ), { icebergCode: 'INVALID_ARGUMENT', message: /Invalid operation/ });
    for (const summary of [undefined, {}, { operation: 'bogus' }]) {
      const metadata = structuredClone(table.metadata);
      selectSnapshot(metadata).summary = summary;
      const opened = IcebergTable.fromMetadataJson(
        stringifyIcebergJson(metadata), table.metadataLocation,
      );
      assert.deepEqual(await Array.fromAsync(opened.scan()), [{ id: 1 }]);
      await assert.rejects(Array.fromAsync(opened.scan({
        verifyManifests: true,
      })), {
        icebergCode: 'INVALID_METADATA', message: /Invalid operation/,
      });
    }
  },
);

test('qualifies local v2 table locations and rejects relative ones', () => {
  const options = { formatVersion: 2 };
  assert.match(createMetadata(join(tmpdir(), 'warehouse'), schema, options)
    .location, /^file:/u);
  assert.throws(() => createMetadata('relative/table', schema, options),
    /Expected an absolute Iceberg location/);
});

test('verifies a snapshot without a sequence against its manifest artifact',
  async (t) => {
    const table = await (await create(t, 2)).append([{ id: 1 }]);
    const metadata = structuredClone(table.metadata);
    const snapshot = selectSnapshot(metadata);
    delete snapshot['sequence-number'];
    const opened = IcebergTable.fromMetadataJson(
      stringifyIcebergJson(metadata), table.metadataLocation,
    );
    const error = {
      icebergCode: 'INVALID_METADATA', message: /requires a positive sequence/,
    };
    await assert.rejects(opened.countRows(), error);
    await assert.rejects(Array.fromAsync(opened.scan()), error);
    await assert.rejects(opened.computePartitionStatistics(), error);

    const [manifest] = readManifestList(
      await readFile(new URL(snapshot['manifest-list'])),
    );
    delete snapshot['manifest-list'];
    snapshot.manifests = [manifest.path];
    const inline = IcebergTable.fromMetadataJson(
      stringifyIcebergJson(metadata), table.metadataLocation,
    );
    await assert.rejects(Array.fromAsync(inline.scan()), {
      icebergCode: 'CORRUPT_DATA', message: /requires a v1 manifest/,
    });
  },
);

test('validates committed v3 manifest entry sequences on write and read', () => {
  const options = { version: 3, schema, spec, content: ManifestContent.Data };
  const entry = {
    status: EntryStatus.Existing,
    snapshotId: 2n,
    dataSequenceNumber: 1n,
    fileSequenceNumber: 2n,
    file: {
      content: FileContent.Data,
      path: 'file:///data.avro',
      format: 'AVRO',
      partition: {},
      recordCount: 1n,
      fileSize: 1n,
      firstRowId: 0n,
    },
  };
  const message = /Data sequence number exceeds file sequence number/;
  assert.throws(
    () => encodeManifest(options, [{ ...entry, dataSequenceNumber: 3n }]),
    { icebergCode: 'INVALID_ARGUMENT', message },
  );
  const bytes = encodeManifest(options, [entry]);
  const descriptor = {
    partitionSpecId: 0,
    sequenceNumber: 4n,
    snapshotId: 4n,
    content: ManifestContent.Data,
    firstRowId: 1n,
  };
  const [decoded] = readManifest(bytes, descriptor, spec);
  assert.equal(decoded.dataSequenceNumber, 1n);
  const container = decodeInternalAvro(bytes);
  const headers = Object.fromEntries(Object.entries(container.metadata)
    .filter(([key]) => !key.startsWith('avro.'))
    .map(([key, value]) => [key, value.toString('utf8')]));
  const [record] = container.records;
  const malformed = encodeAvro(
    container.schema, [{ ...record, sequence_number: 3n }], headers,
  );
  assert.throws(
    () => [...readManifest(malformed, descriptor, spec)],
    { icebergCode: 'CORRUPT_DATA', message },
  );
  assert.throws(
    () => [...readManifest(bytes, { ...descriptor, sequenceNumber: 1n }, spec)],
    {
      icebergCode: 'CORRUPT_DATA',
      message: /exceeds manifest sequence number/,
    },
  );
});

test('rejects a manifest sequence newer than its v2 snapshot', async (t) => {
  let table = await (await create(t, 2)).append([{ id: 1 }]);
  table = await table.deleteEqual(['id'], [{ id: 1 }]);
  assert.deepEqual(await Array.fromAsync(table.scan()), []);

  const snapshot = selectSnapshot(table.metadata);
  const path = new URL(snapshot['manifest-list']);
  const bytes = await readFile(path);
  const sequence = snapshot['sequence-number'];
  const future = sequence + 1n;
  const manifests = readManifestList(bytes).map((manifest) =>
    manifest.content === ManifestContent.Data
      ? { ...manifest, sequenceNumber: future }
      : manifest,
  );
  const message = /exceeds snapshot sequence number/;
  assert.throws(
    () => encodeManifestList(
      2, snapshot['snapshot-id'], snapshot['parent-snapshot-id'],
      sequence, manifests,
    ),
    { icebergCode: 'INVALID_ARGUMENT', message },
  );

  const container = decodeInternalAvro(bytes);
  const headers = Object.fromEntries(Object.entries(container.metadata)
    .filter(([key]) => !key.startsWith('avro.'))
    .map(([key, value]) => [key, value.toString('utf8')]));
  const records = Array.from(container.records, (record) =>
    record.content === ManifestContent.Data
      ? { ...record, sequence_number: future }
      : record,
  );
  await writeFile(path, encodeAvro(container.schema, records, headers));
  const reopened = await LocalTable.open(table.directory);
  await assert.rejects(Array.fromAsync(reopened.scan()), {
    icebergCode: 'CORRUPT_DATA', message,
  });
});

test('rejects a delete manifest in a v1 manifest list', async (t) => {
  const table = await (await create(t, 1)).append([{ id: 1 }]);
  const snapshot = selectSnapshot(table.metadata);
  const [manifest] = readManifestList(
    await readFile(new URL(snapshot['manifest-list'])),
  );
  assert.throws(
    () => encodeManifestList(1, snapshot['snapshot-id'], undefined, 0n, [
      { ...manifest, content: ManifestContent.Deletes },
    ]),
    /v1 manifest lists can only contain data manifests/,
  );
});

for (const version of [1, 2, 3]) {
  test(`preserves inline v1 origins in v${version} lists`, async (t) => {
    let table = await create(t, 1);
    table = await table.append([{ id: 1 }], { format: 'avro' });
    table = await table.append([{ id: 2 }], { format: 'avro' });
    const expected = new Map();
    const metadata = structuredClone(table.metadata);
    for (const snapshot of metadata.snapshots) {
      const manifests = readManifestList(
        await readFile(new URL(snapshot['manifest-list'])),
      );
      for (const manifest of manifests) {
        expected.set(manifest.path, manifest.snapshotId);
      }
      snapshot.manifests = manifests.map((manifest) => manifest.path);
      delete snapshot['manifest-list'];
    }
    if (version === 3) {
      // The oldest manifest remains live after its origin snapshot expires.
      metadata.snapshots.shift();
      metadata['snapshot-log'].shift();
    }
    table = await replaceTableMetadata(table, metadata);
    if (version > 1) {
      table = await table.upgrade(version);
    }
    table = await table.append([{ id: 3 }], { format: 'avro' });
    const snapshot = selectSnapshot(table.metadata);
    const actual = readManifestList(
      await readFile(new URL(snapshot['manifest-list'])),
    );
    assert.equal(actual.length, 3);
    for (const manifest of actual) {
      assert.equal(
        manifest.snapshotId,
        expected.get(manifest.path) ?? snapshot['snapshot-id'],
      );
    }
    assert.deepEqual(
      (await Array.fromAsync(table.scan())).map((row) => row.id).sort(),
      [1, 2, 3],
    );
  });
}

test('reassigns adopted manifests when a branch change retries', async (
  t,
) => {
  const initial = await create(t, 2);
  const first = await initial.append([{ id: 1 }]);
  const [{ file }] = await first.planFiles();
  const second = await first.append([{ id: 2 }]);
  const branched = await second.setRef(
    'other', second.metadata['current-snapshot-id'],
  );
  const upgraded = await branched.upgrade(3);
  let attempts = 0;
  const committed = await upgraded.removeFiles([file.path], {
    retries: 1,
    async onProgress({ phase }) {
      if (phase === 'commit' && ++attempts === 1) {
        await upgraded.append([{ id: 3 }], { branch: 'other', retries: 0 });
      }
    },
  });
  assert.equal(attempts, 2);
  assert.equal(committed.metadata['next-row-id'], 4n);
  assert.deepEqual(await Array.fromAsync(committed.scan({ lineage: true })), [
    { id: 2, _row_id: 3n, _last_updated_sequence_number: 2n },
  ]);
});

test(
  'rejects false legacy manifest counts before allocating v3 row IDs and cleans staged data',
  async (t) => {
    for (const [fields, error] of [
      [{ existingRowsCount: -3n }, /Negative existing rows/],
      [
        { addedRowsCount: 0n },
        /Manifest counts do not match entries for row ID allocation/,
      ],
    ]) {
      let table = await create(t, 2);
      table = await table.append([{ id: 99 }], { format: 'avro' });
      await replaceCounts(table, fields);
      table = await table.upgrade(3);
      const files = await readdir(join(table.directory, 'data'));
      await assert.rejects(
        table.append(
          [1, 2, 3, 4].map((id) => ({ id })),
          { format: 'avro' },
        ),
        error,
      );
      const opened = await LocalTable.open(table.directory);
      assert.equal(opened.metadataVersion, table.metadataVersion);
      assert.equal(opened.metadata['next-row-id'], 0n);
      assert.deepEqual(await readdir(join(table.directory, 'data')), files);
    }
  },
);

test(
  'fills omitted v1 manifest counts when adopting lineage and preserves the v1 snapshot',
  async (t) => {
    let table = await create(t, 1);
    table = await table.append([{ id: 1 }, { id: 2 }], { format: 'avro' });
    const old = table.metadata['current-snapshot-id'];
    await replaceCounts(table, {
      addedFilesCount: null,
      existingFilesCount: null,
      deletedFilesCount: null,
      addedRowsCount: null,
      existingRowsCount: null,
      deletedRowsCount: null,
    });
    table = await table.upgrade(3);
    table = await table.append([{ id: 3 }], { format: 'avro' });
    const lineage = { lineage: true, columns: ['id'] };
    const rows = await Array.fromAsync(table.scan(lineage));
    assert.equal(table.metadata['next-row-id'], 3n);
    assert.deepEqual(rows.map((row) => row._row_id).sort(), [0n, 1n, 2n]);
    const history = await Array.fromAsync(
      table.scan({ ...lineage, snapshotId: old }),
    );
    assert.deepEqual(
      history.map((row) => row._row_id),
      [null, null],
    );
  },
);

test('assigns row IDs to upgraded files without reading stored lineage', async (t) => {
  let table = await create(t, 2);
  const path = join(table.directory, 'legacy.avro');
  const bytes = encodeRows({
    ...schema, fields: [...schema.fields, ...lineageFields([])],
  }, [{ id: 1, _row_id: 2n, _last_updated_sequence_number: 1n }]);
  await writeFile(path, bytes);
  table = await table.appendFiles([{
    path, format: 'AVRO', fileSize: bytes.length, recordCount: 1,
  }]);
  table = await table.upgrade(3);
  assert.deepEqual(await Array.fromAsync(table.scan({ lineage: true })), [
    { id: 1, _row_id: null, _last_updated_sequence_number: null },
  ]);
  table = await table.append([{ id: 2 }]);
  table = await table.rewriteManifests();
  const assigned = new Map(
    (await Array.fromAsync(table.scan({ lineage: true })))
      .map(({ id, _row_id: rowId }) => [id, rowId]),
  );
  assert.deepEqual([...assigned.values()].sort(), [0n, 1n]);
  const reopened = await LocalTable.open(table.directory);
  assert.equal(reopened.metadataLocation, table.metadataLocation);
  const nextRowId = reopened.metadata['next-row-id'];
  assert.ok(nextRowId >= 2n);

  const rewritten = await reopened.compact({ selection: { rewriteAll: true } });
  const afterRewriteRowId = rewritten.metadata['next-row-id'];
  const appended = await rewritten.append([{ id: 3 }]);
  const rows = await Array.fromAsync(appended.scan({ lineage: true }));
  const rowIds = new Map(
    rows.map(({ id, _row_id: rowId }) => [id, rowId]),
  );
  for (const [id, rowId] of assigned) {
    assert.equal(rowIds.get(id), rowId);
  }
  assert.equal(rowIds.get(3), afterRewriteRowId);
});

test(
  'rejects sequence and row ID exhaustion prior to staging metadata files',
  async () => {
    const io = {
      async read() {
        assert.fail('No old snapshots to read');
      },
      async write() {
        assert.fail('Cannot stage an exhausted allocation');
      },
      async delete() {},
    };
    const state = createMetadata('memory://catalog/table', schema, {
      formatVersion: 3,
    });
    const change = {
      removed: [],
      summary: { operation: 'append' },
      groups: [
        {
          content: 0,
          spec,
          files: [
            {
              content: FileContent.Data,
              format: 'AVRO',
              path: 'memory://catalog/data.avro',
              partition: {},
              recordCount: 2n,
              fileSize: 40n,
            },
          ],
        },
      ],
    };
    await assert.rejects(
      stageSnapshot(
        io,
        { ...state, 'last-sequence-number': maxLong },
        undefined,
        change,
      ),
      /64-bit integer for next sequence number/,
    );
    await assert.rejects(
      stageSnapshot(
        io,
        { ...state, 'next-row-id': maxLong - 1n },
        undefined,
        change,
      ),
      /64-bit integer for next row ID/,
    );
  },
);

test(
  'rejects overflow in an inherited row ID on scan and keeps the signed maximum usable',
  async (t) => {
    const table = await (
      await create(t, 3)
    ).append([{ id: 1 }, { id: 2 }], { format: 'avro' });
    const [task] = await table.planFiles();
    const at = (firstRowId) => [
      { ...task, file: { ...task.file, firstRowId } },
    ];
    const rows = await Array.fromAsync(
      table.scan({ lineage: true }, at(maxLong - 1n)),
    );
    assert.deepEqual(
      rows.map((row) => row._row_id),
      [maxLong - 1n, maxLong],
    );
    await assert.rejects(
      Array.fromAsync(table.scan({ lineage: true }, at(maxLong))),
      /64-bit integer for inherited row ID/,
    );
  },
);

test(
  'rejects a next-row-id that would reuse IDs assigned on a different retained branch',
  async (t) => {
    let table = await (
      await create(t, 3)
    ).append([{ id: 1 }], { format: 'avro' });
    table = await table.setRef('audit', table.metadata['current-snapshot-id']);
    table = await table.append([{ id: 2 }, { id: 3 }], {
      branch: 'audit',
      format: 'avro',
    });
    assert.equal(table.metadata['next-row-id'], 3n);
    table = await replaceTableMetadata(table, {
      ...table.metadata,
      'next-row-id': 2n,
    });
    const data = join(table.directory, 'data');
    const files = (await readdir(data)).sort();
    const metadataFiles = (
      await readdir(join(table.directory, 'metadata'))
    ).sort();
    await assert.rejects(
      table.append([{ id: 4 }], { format: 'avro' }),
      /next-row-id 2 overlaps assigned row IDs/,
    );
    assert.equal(
      (await table.refresh()).metadataLocation,
      table.metadataLocation,
    );
    assert.deepEqual((await readdir(data)).sort(), files);
    assert.deepEqual(
      (await readdir(join(table.directory, 'metadata'))).sort(),
      metadataFiles,
    );
    const audit = await Array.fromAsync(
      table.scan({ ref: 'audit', lineage: true }),
    );
    assert.deepEqual(audit.map((row) => row._row_id).sort(), [0n, 1n, 2n]);
  },
);

test(
  'honors a conservative added-rows bound when existing files already have explicit IDs',
  async (t) => {
    let table = await (
      await create(t, 3)
    ).append([{ id: 1 }], { format: 'avro' });
    table = await table.append([{ id: 2 }], { format: 'avro' });
    table = await table.rewriteManifests();
    const metadata = structuredClone(table.metadata);
    const snapshot = selectSnapshot(metadata);
    assert.equal(snapshot.summary.operation, 'replace');
    assert.equal(snapshot['first-row-id'], 2n);
    assert.ok(snapshot['added-rows'] > 0n);
    table = await replaceTableMetadata(table, {
      ...metadata,
      'next-row-id': 2n,
    });
    table = await table.append([{ id: 3 }], { format: 'avro' });
    const rows = (await Array.fromAsync(table.scan({
      lineage: true, verifyManifests: true,
    }))).sort((a, b) => a.id - b.id);
    assert.deepEqual(
      rows.map((row) => [row.id, row._row_id]),
      [
        [1, 0n],
        [2, 1n],
        [3, 2n],
      ],
    );
    assert.equal(table.metadata['next-row-id'], 3n);
  },
);

test('requires both lineage fields when either field is present', async (t) => {
  const v2 = await (await create(t, 2)).append([{ id: 1 }]);
  const upgraded = await v2.upgrade(3);
  const v3 = await upgraded.append([{ id: 2 }]);
  const valid = parseMetadata(stringifyIcebergJson(v3.metadata));
  assert.equal(valid.snapshots[0]['first-row-id'], undefined);
  assert.equal(valid.snapshots[0]['added-rows'], undefined);
  for (const key of ['added-rows', 'first-row-id']) {
    const metadata = structuredClone(v3.metadata);
    delete selectSnapshot(metadata)[key];
    assert.throws(() => parseMetadata(stringifyIcebergJson(metadata)), {
      icebergCode: 'INVALID_METADATA',
      message: /first-row-id and added-rows/,
    });
  }
});

test('rejects missing v3 lineage on the current or a retained branch', async (t) => {
  let table = await (await create(t, 3)).append([{ id: 1 }]);
  table = await table.setRef('audit', table.metadata['current-snapshot-id']);
  table = await table.append([{ id: 2 }], { branch: 'audit' });
  const error = {
    icebergCode: 'INVALID_METADATA',
    message: /requires first-row-id and added-rows/,
  };
  const data = join(table.directory, 'data');
  const files = (await readdir(data)).sort();
  const original = table.metadata;
  for (const ref of ['main', 'audit']) {
    const metadata = structuredClone(original);
    const snapshot = selectSnapshot(metadata, { ref });
    metadata['next-row-id'] = snapshot['first-row-id'];
    delete snapshot['first-row-id'];
    delete snapshot['added-rows'];
    if (ref === 'main') {
      metadata.snapshots = [snapshot];
      delete metadata.refs.audit;
    }
    const opened = await replaceTableMetadata(table, metadata);
    await assert.rejects(opened.countRows({ ref }), error);
    await assert.rejects(
      Array.fromAsync(opened.scan({ ref, lineage: true })), error,
    );
    await assert.rejects(opened.append([{ id: 3 }]), error);
    assert.deepEqual((await readdir(data)).sort(), files);
    assert.equal(
      (await opened.refresh()).metadataLocation, opened.metadataLocation,
    );
  }
});

test('checks v3 manifest-list headers and opt-in row ID allocations', async (t) => {
  let table = await (await create(t, 3)).append([{ id: 1 }]);
  table = await table.append([{ id: 2 }]);
  const snapshot = selectSnapshot(table.metadata);
  const path = new URL(snapshot['manifest-list']);
  const bytes = await readFile(path);
  const container = decodeInternalAvro(bytes);
  const headers = Object.fromEntries(Object.entries(container.metadata)
    .filter(([key]) => !key.startsWith('avro.'))
    .map(([key, value]) => [key, value.toString('utf8')]));
  const records = Array.from(container.records);
  const verifyManifests = true;
  assert.equal(await table.countRows({ verifyManifests }), 2n);

  await writeFile(path, encodeAvro(container.schema, records, {
    ...headers, 'first-row-id': '99',
  }));
  const badHeader = await LocalTable.open(table.directory);
  await assert.rejects(badHeader.countRows(), {
    icebergCode: 'CORRUPT_DATA',
    message: /Manifest list header does not match snapshot/,
  });

  const overlapping = records.map((record) => ({
    ...record, first_row_id: 0n,
  }));
  await writeFile(path, encodeAvro(container.schema, overlapping, headers));
  const badAllocation = await LocalTable.open(table.directory);
  assert.equal(await badAllocation.countRows(), 2n);
  const error = {
    icebergCode: 'CORRUPT_DATA',
    message: /Overlapping row ID allocations/,
  };
  await assert.rejects(badAllocation.countRows({ verifyManifests }), error);
  await assert.rejects(
    Array.fromAsync(badAllocation.scan({
      verifyManifests,
      where: { op: 'eq', column: 'id', value: 1 },
    })),
    error,
  );
});

test('rejects v3 snapshots with unassigned manifest lineage', async (t) => {
  const table = await (await create(t, 3)).append([{ id: 1 }]);
  const snapshot = selectSnapshot(table.metadata);
  const path = new URL(snapshot['manifest-list']);
  const bytes = await readFile(path);
  const container = decodeInternalAvro(bytes);
  const headers = Object.fromEntries(Object.entries(container.metadata)
    .filter(([key]) => !key.startsWith('avro.'))
    .map(([key, value]) => [key, value.toString('utf8')]));
  const records = Array.from(container.records, (record) => ({
    ...record, first_row_id: null,
  }));
  const legacy = encodeManifestList(
    2, snapshot['snapshot-id'], snapshot['parent-snapshot-id'],
    snapshot['sequence-number'], readManifestList(bytes),
  );
  const data = join(table.directory, 'data');
  const files = (await readdir(data)).sort();
  for (const [list, message] of [
    [
      encodeAvro(container.schema, records, headers),
      /Missing first row ID for data manifest/,
    ],
    [legacy, /requires a lineage manifest list/],
  ]) {
    await writeFile(path, list);
    const reopened = await LocalTable.open(table.directory);
    const error = { icebergCode: 'CORRUPT_DATA', message };
    await assert.rejects(reopened.countRows(), error);
    await assert.rejects(
      Array.fromAsync(reopened.scan({ lineage: true })), error,
    );
    await assert.rejects(reopened.append([{ id: 2 }]), error);
    assert.deepEqual((await readdir(data)).sort(), files);
    assert.equal((await reopened.refresh()).metadataLocation,
      table.metadataLocation);
  }
});

test(
  'rejects overflowing or unavailable assignments when verifying next-row-id',
  async (t) => {
    let overflowing = await (
      await create(t, 3)
    ).append([{ id: 1 }, { id: 2 }], { format: 'avro' });
    await replaceCounts(
      overflowing,
      { firstRowId: maxLong - 1n },
      maxLong - 1n,
    );
    const overflow = structuredClone(overflowing.metadata);
    selectSnapshot(overflow)['first-row-id'] = maxLong - 1n;
    overflow['next-row-id'] = maxLong;
    overflowing = await replaceTableMetadata(overflowing, overflow);
    await assert.rejects(
      overflowing.append([{ id: 3 }], { format: 'avro' }),
      /64-bit integer for next inherited row ID/,
    );
    assert.equal(
      (await overflowing.refresh()).metadataLocation,
      overflowing.metadataLocation,
    );

    let unavailable = await (
      await create(t, 3)
    ).append([{ id: 1 }], { format: 'avro' });
    const missing = structuredClone(unavailable.metadata);
    const snapshot = selectSnapshot(missing);
    snapshot['added-rows'] = 10n;
    const [manifest] = readManifestList(
      await readFile(new URL(snapshot['manifest-list'])),
    );
    await rm(new URL(manifest.path));
    unavailable = await replaceTableMetadata(unavailable, missing);
    await assert.rejects(unavailable.append([{ id: 2 }], { format: 'avro' }), {
      code: 'ENOENT',
    });
    assert.equal(
      (await unavailable.refresh()).metadataLocation,
      unavailable.metadataLocation,
    );
  },
);
