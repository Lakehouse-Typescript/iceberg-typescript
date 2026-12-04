import assert from 'node:assert/strict';
import { test } from 'node:test';
import { buildInitialMetadata } from '../../dist/metadata/index.js';
import {
  EntryStatus, FileContent, ManifestContent,
} from '../../dist/manifests/index.js';
import { ENCRYPTION_KEY_ID } from '../../dist/table/properties.js';
import { RowWritePlan } from '../../dist/write/rows/plan.js';

const tableSchema = {
  type: 'struct',
  'schema-id': 0,
  fields: [{ id: 1, name: 'id', type: 'int', required: true }],
};
const partitionField = {
  'field-id': 1000,
  'source-id': 1,
  name: 'id',
  transform: 'identity',
};

function metadata(partitioned = false) {
  return buildInitialMetadata('file:///warehouse/table', tableSchema, {
    formatVersion: 2,
    now: 1,
    ...(partitioned && {
      partitionSpec: { 'spec-id': 0, fields: [partitionField] },
    }),
  }).metadata;
}

function prepared(table, schema = tableSchema, spec) {
  return {
    files: [],
    schema,
    spec: spec ?? table['partition-specs'][0],
  };
}

function plan(
  table, operation = 'append', written = prepared(table), options = {},
  staging = {},
) {
  return new RowWritePlan(written, operation, staging, options);
}

function manifest(path, {
  specId = 0,
  content = ManifestContent.Data,
  files = 1,
  filePath = path + '.parquet',
  partitions,
  partition = {},
  status = EntryStatus.Added,
  fileProperties = {},
  dataSequenceNumber,
  fileSequenceNumber,
} = {}) {
  const file = {
    path: filePath,
    content: content === ManifestContent.Data
      ? FileContent.Data : FileContent.EqualityDeletes,
    fileSize: 1n,
    recordCount: 1n,
    partition,
    ...fileProperties,
  };
  const entry = {
    status,
    file,
    ...(dataSequenceNumber !== undefined && { dataSequenceNumber }),
    ...(fileSequenceNumber !== undefined && { fileSequenceNumber }),
  };
  return {
    path,
    length: 0n,
    partitionSpecId: specId,
    content,
    sequenceNumber: 0n,
    minSequenceNumber: 0n,
    snapshotId: 1n,
    addedFilesCount: files,
    existingFilesCount: 0,
    deletedFilesCount: 0,
    addedRowsCount: BigInt(files),
    existingRowsCount: 0n,
    deletedRowsCount: 0n,
    ...(partitions && { partitions }),
    decoded: {
      entries: files ? [entry] : [],
    },
  };
}

function intBytes(value) {
  const bytes = Buffer.alloc(4);
  bytes.writeInt32LE(value);
  return bytes;
}

function doubleBytes(value) {
  const bytes = Buffer.alloc(8);
  bytes.writeDoubleLE(value);
  return bytes;
}

test(
  'validates retry locations',
  () => {
    const initial = metadata();
    const rowPlan = plan(initial);
    assert.doesNotThrow(() => rowPlan.validateMetadata(initial, initial));
    assert.throws(() => rowPlan.validateMetadata(initial, {
      ...initial,
      location: 'file:///warehouse/other',
    }), /Table location changed during append/);
    assert.doesNotThrow(() => rowPlan.validateMetadata(initial, {
      ...initial,
      properties: { ...initial.properties },
    }));
  },
);

test(
  'requires append specs and field IDs after retry',
  () => {
    const initial = metadata(true);
    const rowPlan = plan(initial, 'append', prepared(initial));
    assert.doesNotThrow(() => rowPlan.validateMetadata(
      initial, structuredClone(initial),
    ));

    const withoutSpec = structuredClone(initial);
    withoutSpec['partition-specs'] = [];
    assert.throws(() => rowPlan.validateMetadata(initial, withoutSpec),
      /Original partition spec/);

    const changedFieldId = structuredClone(initial);
    changedFieldId['partition-specs'][0].fields[0]['field-id'] = 1001;
    assert.throws(() => rowPlan.validateMetadata(initial, changedFieldId),
      /Original partition spec/);
  },
);

test(
  'checks replacement schema and spec after retry',
  () => {
    const initial = metadata(true);
    const rowPlan = plan(initial, 'partition replacement', prepared(initial));
    const changedSchema = structuredClone(initial);
    changedSchema.schemas[0]['schema-id'] = 1;
    changedSchema['current-schema-id'] = 1;
    assert.throws(() => rowPlan.validateMetadata(initial, changedSchema),
      /Schema or partition spec changed during partition replacement/);

    const changedSpec = structuredClone(initial);
    changedSpec['partition-specs'].push({
      'spec-id': 1,
      fields: [partitionField],
    });
    changedSpec['default-spec-id'] = 1;
    assert.throws(() => rowPlan.validateMetadata(initial, changedSpec),
      /Schema or partition spec changed during partition replacement/);

    const changedKey = structuredClone(initial);
    changedKey.properties[ENCRYPTION_KEY_ID] = 'different';
    assert.throws(() => rowPlan.validateMetadata(initial, changedKey),
      /Table encryption key changed during partition replacement/);

    const changedOrcPolicy = structuredClone(initial);
    changedOrcPolicy.properties['write.orc.column-encryption'] =
      JSON.stringify({
        provider: 0,
        keys: [{
          fieldId: 1,
          name: 'key',
          version: 1,
          algorithm: 'aes-128-ctr',
        }],
      });
    assert.throws(() => rowPlan.validateMetadata(initial, changedOrcPolicy),
      /ORC table encryption policy changed during partition replacement/);
  },
);

test(
  'prepares current and historical append layouts',
  async () => {
    const table = metadata();
    const [{ file }] = manifest('data').decoded.entries;
    const written = { ...prepared(table), files: [file] };
    const current = plan(
      table, 'append', written, {}, { 'wap.id': 'batch' },
    );
    const content = await current.prepareContent({}, table);
    assert.equal(content.groups[0].historicalLayout, undefined);
    assert.equal(content.summary['wap.id'], 'batch');

    const oldSchema = { ...tableSchema, 'schema-id': 1 };
    const historical = plan(table, 'append', { ...written, schema: oldSchema });
    const historicalContent = await historical.prepareContent({}, table);
    assert.deepEqual(historicalContent.groups[0].historicalLayout, {
      schema: oldSchema,
      types: new Map(),
    });
  },
);

test(
  'requires prior manifests for partition replacement',
  async () => {
    const table = metadata(true);
    const replacement = plan(
      table, 'partition replacement', prepared(table),
    );
    await assert.rejects(replacement.prepareContent({}, table),
      /requires prior manifests/);
    const content = await replacement.prepareContent({}, table, []);
    assert.deepEqual(content.removed, []);
    assert.deepEqual(content.groups[0].files, []);
  },
);

test(
  'routes row-filter replacements and detects races',
  async () => {
    const table = metadata();
    const overwrite = plan(
      table, 'partition replacement', prepared(table),
      { overwriteByRowFilter: true },
    );
    assert.equal(await overwrite.prepareContent({}, table), undefined);

    const conflicting = plan(table, 'partition replacement', prepared(table));
    await conflicting.prepareContent({}, table, [manifest('file:///first')]);
    await assert.rejects(
      conflicting.prepareContent({}, table, [manifest('file:///second')]),
      /Data or deletes changed in a replaced partition/,
    );

    const replaceLatest = plan(
      table, 'partition replacement', prepared(table),
      { conflict: 'replace-latest' },
    );
    await replaceLatest.prepareContent({}, table, [manifest('file:///first')]);
    assert.ok(await replaceLatest.prepareContent(
      {}, table, [manifest('file:///second')],
    ));
  },
);

test(
  'skips empty manifests and rejects unknown specs',
  async () => {
    const table = metadata();
    const replacement = plan(
      table, 'partition replacement', prepared(table),
    );
    assert.ok(await replacement.prepareContent({}, table, [
      manifest('file:///empty', { files: 0, specId: 99 }),
    ]));
    await assert.rejects(
      replacement.prepareContent({}, table, [
        manifest('file:///unknown', { specId: 99 }),
      ]),
      /Missing partition spec 99/,
    );
  },
);

test(
  'filters replacement manifests using partition summaries',
  async () => {
    const table = metadata(true);
    const targetFile = {
      path: 'file:///new.parquet',
      content: FileContent.Data,
      fileSize: 1n,
      recordCount: 1n,
      partition: { id: 2 },
    };
    const written = prepared(table, tableSchema, table['partition-specs'][0]);
    written.files = [targetFile];
    const replacement = plan(table, 'partition replacement', written);
    const summary = {
      containsNull: false,
      containsNaN: false,
      lowerBound: intBytes(1),
      upperBound: intBytes(1),
    };
    const missed = await replacement.prepareContent({}, table, [manifest(
      'file:///manifest', {
        partitions: [summary],
        partition: { id: 1 },
      },
    )]);
    assert.deepEqual(missed.removed, []);

    const absent = await replacement.prepareContent({}, table, [manifest(
      'file:///manifest-unknown-summary', {
        partitions: [undefined],
        partition: { id: 1 },
      },
    )]);
    assert.deepEqual(absent.removed, []);
  },
);

test(
  'collects matching entries, skips deleted entries, and removes vectors',
  async () => {
    const table = metadata(true);
    const written = prepared(table);
    written.files = [{
      path: 'file:///replacement.parquet',
      content: FileContent.Data,
      fileSize: 1n,
      recordCount: 1n,
      partition: { id: 2 },
    }];
    const replacement = plan(table, 'partition replacement', written);
    const content = await replacement.prepareContent({}, table, [
      manifest('file:///deleted', {
        status: EntryStatus.Deleted,
        partition: { id: 2 },
      }),
      manifest('file:///matching', {
        partition: { id: 2 },
        fileProperties: {
          deletionVector: {
            location: 'file:///vector.puffin',
            cardinality: 1n,
            offset: 0n,
            sizeInBytes: 8n,
          },
        },
        dataSequenceNumber: 1n,
        fileSequenceNumber: 1n,
      }),
    ]);
    assert.deepEqual(content.removed.map(({ path }) => path), [
      'file:///matching.parquet',
      'file:///vector.puffin',
    ]);
  },
);

test(
  'tracks global equality deletes and guards wide truncate summaries',
  async () => {
    const table = metadata(true);
    table['partition-specs'].push({ 'spec-id': 1, fields: [] });
    table['partition-specs'].push({
      'spec-id': 2,
      fields: [{ ...partitionField, transform: 'bucket[4]' }],
    });
    const globalDelete = plan(
      table, 'partition replacement', prepared(table),
    );
    const deleteChange = await globalDelete.prepareContent({}, table, [manifest(
      'file:///global-delete', {
        specId: 1,
        content: ManifestContent.Deletes,
        fileProperties: { equalityIds: [1] },
      },
    )]);
    assert.deepEqual(deleteChange.removed, []);

    const otherLayout = plan(table, 'partition replacement', prepared(table));
    const skipped = await otherLayout.prepareContent({}, table, [manifest(
      'file:///other-layout', {
        specId: 2,
        partition: { id: 1 },
      },
    )]);
    assert.deepEqual(skipped.removed, []);

    const wide = {
      ...partitionField,
      transform: 'truncate[1073741825]',
    };
    const wideTable = buildInitialMetadata(
      'file:///warehouse/wide', tableSchema, {
        formatVersion: 2,
        now: 1,
        partitionSpec: { 'spec-id': 0, fields: [wide] },
      },
    ).metadata;
    const written = prepared(wideTable);
    written.files = [{
      path: 'file:///wide-new.parquet',
      content: FileContent.Data,
      fileSize: 1n,
      recordCount: 1n,
      partition: { id: 0 },
    }];
    const replacement = plan(wideTable, 'partition replacement', written);
    const content = await replacement.prepareContent({}, wideTable, [manifest(
      'file:///wide-old', {
        partitions: [{
          containsNull: false,
          containsNaN: false,
          lowerBound: intBytes(0),
          upperBound: intBytes(0),
        }],
        partition: { id: 0 },
      },
    )]);
    assert.deepEqual(content.removed.map(({ path }) => path), [
      'file:///wide-old.parquet',
    ]);
  },
);

test(
  'returns a prepared change for row-filter replacement additions',
  async () => {
    const table = metadata();
    const written = prepared(table);
    written.files = [{
      path: 'file:///added.parquet',
      content: FileContent.Data,
      fileSize: 1n,
      recordCount: 1n,
      partition: {},
    }];
    const overwrite = plan(
      table, 'partition replacement', written,
      { overwriteByRowFilter: true },
    );
    const change = await overwrite.prepareContent({}, table);
    assert.equal(change.groups.length, 1);
    assert.deepEqual(change.removed, []);
  },
);

test(
  'handles incomplete and ambiguous replacement summaries conservatively',
  async () => {
    async function replace(type, targetValue, fileValue, summary) {
      const schema = {
        ...tableSchema,
        fields: [{ ...tableSchema.fields[0], type }],
      };
      const table = buildInitialMetadata(
        'file:///warehouse/summary', schema, {
          formatVersion: 2,
          now: 1,
          partitionSpec: { 'spec-id': 0, fields: [partitionField] },
        },
      ).metadata;
      const written = prepared(
        table, table.schemas[0], table['partition-specs'][0],
      );
      written.files = [{
        path: 'file:///target.parquet',
        content: FileContent.Data,
        fileSize: 1n,
        recordCount: 1n,
        partition: { id: targetValue },
      }];
      return plan(table, 'partition replacement', written).prepareContent(
        {}, table, [manifest('file:///summary', {
          partition: { id: fileValue },
          partitions: [summary],
        })],
      );
    }

    const bound = (lowerBound, upperBound, extra = {}) => ({
      containsNull: false,
      containsNaN: false,
      lowerBound,
      upperBound,
      ...extra,
    });
    const one = intBytes(1);
    await replace('int', 2, 1, bound(null, one));
    await replace('int', 2, 1, bound(null, null));
    await replace('int', 2, 1, bound(null, null, {
      containsNull: true,
    }));
    await replace('int', 2, 1, bound(null, null, {
      containsNaN: true,
    }));
    await replace('int', 2, 1, bound(intBytes(2), one));
    await replace('int', 2, 1, bound(Buffer.of(1), Buffer.of(2)));
    await replace('uuid', '00000000-0000-0000-0000-000000000001',
      '00000000-0000-0000-0000-000000000002',
      bound(Buffer.of(1), Buffer.of(2)));
    await replace('int', undefined, 1, bound(one, one));
    await replace('int', null, 1, bound(one, one));
    await replace('double', Number.NaN, 1, bound(
      doubleBytes(1), doubleBytes(1),
    ));
  },
);
