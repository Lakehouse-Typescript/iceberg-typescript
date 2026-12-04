import assert from 'node:assert/strict';
import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { test } from 'node:test';
import { applyTransform } from '../../dist/entrypoints/expressions.js';
import { createMetadata } from '../../dist/index.js';
import { LocalTable } from '../../dist/entrypoints/table.js';
import { planPartitionSpecChange } from '../../dist/table-evolution/index.js';

const schema = {
  type: 'struct',
  'schema-id': 0,
  fields: [
    { id: 1, name: 'id', type: 'int', required: true },
    { id: 2, name: 'region', type: 'string', required: true },
  ],
};

async function create(t, formatVersion, fields) {
  const path = await mkdtemp(join(tmpdir(), 'iceberg-partition-spec-'));
  t.after(() => rm(path, { recursive: true, force: true }));
  return LocalTable.create(path, schema, {
    formatVersion,
    partitionSpec: { 'spec-id': 0, fields },
  });
}

function currentSpec(table) {
  const metadata = structuredClone(table.metadata);
  return metadata['partition-specs'].find(
    (spec) => spec['spec-id'] === metadata['default-spec-id'],
  );
}

test('checks explicit Java-compatible v2 truncate widths on creation and evolution',
  async (t) => {
    const wide = {
      'source-id': 1, name: 'truncated', transform: 'truncate[1073741825]',
    };
    const settings = {
      formatVersion: 2,
      properties: { 'write.partition.truncate-mode': 'java-compatible' },
      partitionSpec: {
        'spec-id': 0, fields: [{ ...wide, 'field-id': 1000 }],
      },
    };
    assert.throws(
      () => createMetadata('file:///warehouse/table', schema, settings),
      /for Java compatibility/,
    );
    const table = await (await create(t, 2, [])).updateProperties({
      'write.partition.truncate-mode': 'java-compatible',
    });
    await assert.rejects(
      table.updatePartitionSpec([wide]), /for Java compatibility/,
    );
    const narrowed = await table.updatePartitionSpec([{
      ...wide, transform: 'truncate[1073741824]',
    }]);
    const row = { id: 1_000_000_000, region: 'west' };
    const added = await narrowed.append([row], { format: 'avro' });
    assert.equal(await added.countRows({
      where: { op: 'eq', column: 'id', value: row.id },
    }), 1n);
  },
);

test('applies Java truncate restrictions only when requested',
  async (t) => {
    const field = {
      'source-id': 1, 'field-id': 1000, name: 'truncated',
      transform: 'truncate[10]',
    };
    const native = await create(t, 4, [field]);
    const preview = await native.updateProperties({
      'write.v4.manifest-layout': 'java-1.12-preview',
    });
    const row = { id: 1, region: 'west' };
    const writtenPreview = await preview.append([row]);
    assert.deepEqual(await Array.fromAsync(writtenPreview.scan()), [row]);

    const restricted = await (await create(t, 4, [field])).updateProperties({
      'write.v4.manifest-layout': 'java-1.12-preview',
      'write.partition.truncate-mode': 'java-compatible',
    });
    await assert.rejects(restricted.append([row]), /power-of-two int/);

    const safe = await restricted.updatePartitionSpec([{
      'source-id': 1, name: 'truncated_safe', transform: 'truncate[8]',
    }]);
    const written = await safe.append([row]);
    assert.deepEqual(await Array.fromAsync(written.scan()), [row]);

    const draft = await create(t, 4, [field]);
    const draftWritten = await draft.append([row]);
    assert.deepEqual(await Array.fromAsync(draftWritten.scan()), [row]);
  },
);

for (const version of [1, 2, 3]) {
  test(`writes v${version} spec truncate widths by default`, async (t) => {
    const field = {
      'source-id': 1, 'field-id': 1000, name: 'truncated',
      transform: 'truncate[10]',
    };
    const partitionSpec = { 'spec-id': 0, fields: [field] };
    assert.doesNotThrow(
      () => createMetadata('file:///warehouse/table', schema, {
        formatVersion: version, partitionSpec,
      }),
    );
    assert.equal(createMetadata('file:///warehouse/table', schema, {
      formatVersion: version, partitionSpec,
    })['default-spec-id'], 0);

    let table = await create(t, version, []);
    table = await table.updatePartitionSpec([field]);
    const minimum = { id: -2_147_483_648, region: 'west' };
    const positive = { id: 21, region: 'west' };
    table = await table.append([minimum, positive]);
    for (const [op, value, row] of [
      ['lt', 0, minimum], ['gt', minimum.id, positive],
      ['eq', minimum.id, minimum],
    ]) {
      assert.deepEqual(await Array.fromAsync(
        table.scan({ where: { op, column: 'id', value } }),
      ), [row]);
    }
  });
}

test('routes v2 spec-width long deletes at the signed limits', async (t) => {
  const dir = await mkdtemp(join(tmpdir(), 'iceberg-wide-partition-'));
  t.after(() => rm(dir, { recursive: true, force: true }));
  const definition = {
    ...schema,
    fields: schema.fields.map((field) =>
      field.id === 1 ? { ...field, type: 'long' } : field),
  };
  const partitionSpec = { 'spec-id': 0, fields: [{
    'source-id': 1, 'field-id': 1000, name: 'truncated',
    transform: 'truncate[10]',
  }] };
  const initial = await LocalTable.create(dir, definition, {
    formatVersion: 2,
    partitionSpec,
  });
  const minimum = { id: -(1n << 63n), region: 'west' };
  const maximum = { id: (1n << 63n) - 1n, region: 'east' };
  const table = await initial.append([minimum, maximum]);
  const where = { op: 'lt', column: 'id', value: 0n };
  assert.deepEqual(await Array.fromAsync(table.scan({ where })), [minimum]);
  const deleted = await table.deleteEqual(['id'], [minimum], {
    partitionSpec: 0,
  });
  assert.deepEqual(await Array.fromAsync(deleted.scan()), [maximum]);
});

test('applies v2 global equality deletes across partition specs', async (t) => {
  let table = await create(t, 2, []);
  table = await table.append([
    { id: 1, region: 'west' },
    { id: 2, region: 'east' },
  ]);
  table = await table.updatePartitionSpec([
    { 'source-id': 2, name: 'region', transform: 'identity' },
  ]);
  table = await table.append([
    { id: 1, region: 'north' },
    { id: 3, region: 'south' },
  ]);

  const deleted = await table.deleteEqual(['id'], [{ id: 1 }]);
  const remaining = await Array.fromAsync(deleted.scan());
  remaining.sort((left, right) => left.id - right.id);
  assert.deepEqual(remaining, [
    { id: 2, region: 'east' },
    { id: 3, region: 'south' },
  ]);
});

test(
  'reuses existing specs and field IDs for equivalent transform parameters in v1 through v3',
  async (t) => {
    const bucket = { 'source-id': 1, name: 'bucket', transform: 'bucket[4]' };
    const truncate = {
      'source-id': 2,
      name: 'prefix',
      transform: 'truncate[2]',
    };
    for (const version of [1, 2, 3]) {
      let table = await create(t, version, [
        { ...bucket, transform: 'bucket[0004]', 'field-id': 1000 },
        { ...truncate, transform: 'truncate[002]', 'field-id': 1001 },
      ]);
      assert.equal(await table.updatePartitionSpec([bucket, truncate]), table);
      if (version >= 2) {
        table = await table.updatePartitionSpec([truncate, bucket]);
        assert.equal(table.metadata['partition-specs'].length, 2);
        assert.deepEqual(
          currentSpec(table).fields.map((field) => field['field-id']),
          [1001, 1000],
        );
        table = await table.updatePartitionSpec([bucket, truncate]);
        assert.equal(currentSpec(table)['spec-id'], 0);
        assert.equal(table.metadata['last-partition-id'], 1001);
      }
    }
  },
);

test(
  'rejects explicit IDs that conflict with reused v2 partition fields',
  async (t) => {
    const region = {
      'source-id': 2, 'field-id': 1000, name: 'part', transform: 'identity',
    };
    const bucket = {
      'source-id': 1, 'field-id': 1001, name: 'bucket', transform: 'bucket[4]',
    };
    const table = await create(t, 2, [region]);
    const conflicting = { ...region, 'field-id': 2000 };
    for (const fields of [[conflicting], [conflicting, bucket]]) {
      await assert.rejects(table.updatePartitionSpec(fields), {
        icebergCode: 'INVALID_ARGUMENT',
        message: /already uses ID 1000, received 2000/,
      });
    }
    assert.equal(
      (await table.refresh()).metadataLocation, table.metadataLocation,
    );
    assert.equal(await table.updatePartitionSpec([region]), table);
    const updated = await table.updatePartitionSpec([region, bucket]);
    assert.deepEqual(currentSpec(updated).fields, [region, bucket]);
  },
);

test(
  'preserves an implicitly renamed field ID while deletes remain scoped to the spec',
  async (t) => {
    const old = { 'source-id': 2, name: 'old_region', transform: 'identity' };
    let table = await create(t, 2, [{ ...old, 'field-id': 1000 }]);
    const record = { id: 1, region: 'west' };
    table = await table.append([record], { format: 'avro' });
    table = await table.updatePartitionSpec([{ ...old, name: 'new_region' }]);
    assert.equal(currentSpec(table)['spec-id'], 1);
    assert.equal(currentSpec(table).fields[0]['field-id'], 1000);
    assert.equal(table.metadata['last-partition-id'], 1000);
    table = await table.append([record], { format: 'avro' });
    table = await table.deleteEqual(['id'], [record], {
      partitionSpec: 'current',
      format: 'avro',
    });
    const tasks = (await table.planFiles()).sort((a, b) => a.specId - b.specId);
    assert.deepEqual(
      tasks.map((task) => [task.specId, task.deletes.length]),
      [
        [0, 0],
        [1, 1],
      ],
    );
    assert.deepEqual(await Array.fromAsync(table.scan()), [record]);
  },
);

test(
  'projects and computes statistics for equivalent transforms across renamed partition specs',
  async (t) => {
    const field = {
      'source-id': 1,
      'field-id': 1000,
      name: 'old_bucket',
      transform: 'bucket[04]',
    };
    let table = await create(t, 2, [field]);
    table = await table.append([{ id: 1, region: 'old' }]);
    table = await table.updatePartitionSpec([
      { ...field, name: 'bucket', transform: 'bucket[4]' },
    ]);
    table = await table.append([{ id: 1, region: 'new' }]);
    const bucket = applyTransform('bucket[4]', 'int', 1);
    const rows = await Array.fromAsync(
      table.scan({ columns: ['_spec_id', '_partition'] }),
    );
    assert.deepEqual(
      rows.sort((a, b) => a._spec_id - b._spec_id),
      [
        { _spec_id: 0, _partition: { bucket } },
        { _spec_id: 1, _partition: { bucket } },
      ],
    );
    const stats = await table.computePartitionStatistics();
    assert.deepEqual(
      stats.map((row) => [row.spec_id, row.partition, row.data_record_count]),
      [
        [0, { bucket }, 1n],
        [1, { bucket }, 1n],
      ],
    );
  },
);

test(
  'reserves unchanged aliases before considering implicit renames and honors explicit new IDs',
  async (t) => {
    const part = { 'source-id': 2, name: 'part', transform: 'identity' };
    let table = await create(t, 3, [{ ...part, 'field-id': 1000 }]);
    table = await table.updatePartitionSpec([
      { ...part, name: 'duplicate' },
      part,
    ]);
    assert.deepEqual(
      currentSpec(table).fields.map((field) => field['field-id']),
      [1001, 1000],
    );
    table = await table.updatePartitionSpec([
      { ...part, name: 'renamed' },
      part,
    ]);
    assert.deepEqual(
      currentSpec(table).fields.map((field) => field['field-id']),
      [1001, 1000],
    );
    table = await table.updatePartitionSpec([
      { ...part, name: 'explicit', 'field-id': 1100 },
      part,
    ]);
    assert.deepEqual(
      currentSpec(table).fields.map((field) => field['field-id']),
      [1100, 1000],
    );
  },
);

test(
  'starts fresh field IDs at 1000 when unpartitioned metadata uses a lower legacy counter',
  () => {
    const metadata = {
      ...createMetadata('file:///warehouse/table', schema),
      'last-partition-id': 0,
    };
    const changed = planPartitionSpecChange(metadata, [
      { 'source-id': 2, name: 'part', transform: 'identity' },
    ]);
    assert.equal(changed.last, 0);
    assert.equal(changed.highest, 1000);
    assert.equal(changed.spec.fields[0]['field-id'], 1000);
  },
);

test(
  'preserves partitions and equality deletes after widening an int',
  async (t) => {
    const promote = {
      ...schema,
      fields: [{ ...schema.fields[0], type: 'long' }, schema.fields[1]],
    };
    const record = { id: -(2 ** 31), region: 'west' };
    let table = await create(t, 3, [{
      'source-id': 1,
      'field-id': 1000,
      name: 'truncated',
      transform: 'truncate[4]',
    }]);
    table = await table.append([record], { format: 'avro' });
    table = await table.updateSchema(promote);
    const widened = { ...record, id: BigInt(record.id) };
    table = await table.append([widened], { format: 'avro' });
    table = await table.deleteEqual(['id'], [widened], {
      partitionSpec: 'current',
      format: 'avro',
    });
    assert.deepEqual(await Array.fromAsync(table.scan()), []);
  },
);
