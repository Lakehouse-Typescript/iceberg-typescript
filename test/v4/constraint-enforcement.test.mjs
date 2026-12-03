import assert from 'node:assert/strict';
import { randomBytes } from 'node:crypto';
import { readdir, writeFile } from 'node:fs/promises';
import { join } from 'node:path';
import test from 'node:test';
import { pathToFileURL } from 'node:url';
import { LocalTable } from '../../dist/entrypoints/table.js';
import { encodeEncryptedOrc } from '../../dist/entrypoints/orc.js';
import { selectSnapshot } from '../../dist/entrypoints/metadata.js';
import { stringifyIcebergJson } from '../../dist/index.js';
import { wireMetadata } from '../../dist/metadata/schema/schema-json.js';
import {
  apply,
  check,
  constraint,
  equal,
  field,
  id,
  literal,
  local,
  reference,
  schema,
  struct,
} from './constraints-defaults-fixture.mjs';

test(
  'evaluates deterministic functions in enforced CHECK constraints before publication',
  async (t) => {
    const { table } = await local(t, schema(id), {
      constraints: [
        {
          type: 'check',
          name: 'double_matches',
          enforced: true,
          expression: equal(
            apply('double_value', reference(1)),
            literal(4, 'int'),
          ),
        },
      ],
    });
    const evaluate = (value) => value * 2;
    const constraintFunctions = (name, argumentTypes) => {
      assert.equal(name, 'double_value');
      assert.deepEqual(argumentTypes, ['int']);
      return { type: 'int', deterministic: true, evaluate };
    };
    await assert.rejects(
      table.append([{ id: 2 }]),
      /requires a deterministic function/,
    );
    await assert.rejects(
      table.append([{ id: 2 }], {
        constraintFunctions: () => ({
          type: 'int',
          deterministic: false,
          evaluate,
        }),
      }),
      /requires a deterministic function/,
    );
    const checked = await table.append([{ id: 2 }], { constraintFunctions });
    assert.deepEqual(checked.metadata.snapshots.at(-1)['constraint-statuses'], {
      validated: [1],
    });
    await assert.rejects(
      checked.append([{ id: 3 }], { constraintFunctions }),
      /would be violated/,
    );
    assert.deepEqual(await Array.fromAsync(checked.scan()), [{ id: 2 }]);
  },
);

test(
  'publishes a replace snapshot after validating existing rows under the current schema',
  async (t) => {
    const { table } = await local(t, schema(id));
    const original = await table.append([{ id: 1 }, { id: 2 }]);
    const evolved = await original.updateSchema(
      schema(id, {
        ...field(2, 'score'),
        'initial-default': 7,
        'write-default': 7,
      }),
    );
    const rules = [
      {
        type: 'check',
        name: 'default_score',
        enforced: false,
        expression: equal(reference(2), 7),
      },
      {
        type: 'check',
        name: 'all_twos',
        enforced: true,
        expression: equal(reference(1), 2),
      },
    ];
    const constrained = await evolved.updateConstraints(
      rules.map((constraint) => ({ action: 'add', constraint })),
    );
    await assert.rejects(
      constrained.validateConstraints({ names: ['missing'] }),
      /Unknown constraint missing/,
    );
    const checked = await constrained.validateConstraints({
      names: ['default_score'],
    });
    const first = selectSnapshot(checked.metadata);
    assert.equal(first.summary.operation, 'replace');
    assert.equal(
      first['parent-snapshot-id'],
      selectSnapshot(original.metadata)['snapshot-id'],
    );
    assert.equal(first['added-rows'], 0n);
    assert.deepEqual(first['constraint-statuses'], {
      validated: [1],
      unvalidated: [2],
    });
    const failed = await checked.validateConstraints({ names: ['all_twos'] });
    assert.deepEqual(selectSnapshot(failed.metadata)['constraint-statuses'], {
      validated: [1],
      invalid: [2],
    });
    assert.deepEqual(
      selectSnapshot(failed.metadata, { snapshotId: first['snapshot-id'] })[
        'constraint-statuses'
      ],
      { validated: [1], unvalidated: [2] },
    );
    assert.deepEqual(await Array.fromAsync(failed.scan()), [
      { id: 1, score: 7 },
      { id: 2, score: 7 },
    ]);
    assert.deepEqual(
      (await failed.planFiles()).map(({ file }) => file.path),
      (await original.planFiles()).map(({ file }) => file.path),
    );
  },
);

test(
  'validates only selected constraint fields and still requires keys for encrypted inputs',
  async (t) => {
    const fields = schema(
      id,
      field(
        2,
        'details',
        struct(field(3, 'code'), field(4, 'secret', 'string')),
      ),
    );
    const { directory, table } = await local(t, fields);
    const rules = [
      { type: 'unique', name: 'unique_id', enforced: false, 'field-ids': [1] },
      {
        type: 'check',
        name: 'matching_code',
        enforced: false,
        expression: equal(reference(3), 7),
      },
      {
        type: 'unique',
        name: 'unique_secret',
        enforced: false,
        'field-ids': [4],
      },
    ];
    const constrained = await table.updateConstraints(
      rules.map((constraint) => ({ action: 'add', constraint })),
    );
    const file = pathToFileURL(join(directory, 'protected.orc'));
    const { bytes, splitOffsets } = await encodeEncryptedOrc(
      fields,
      [
        { id: 1, details: { code: 7, secret: 'classified' } },
        { id: 2, details: { code: 7, secret: 'sensitive' } },
      ],
      {
        provider: 0,
        keys: [
          { fieldId: 4, name: 'secret', version: 0, algorithm: 'aes-128-ctr' },
        ],
        generateKey: () => ({
          key: randomBytes(16),
          encryptedKey: randomBytes(16),
        }),
      },
    );
    await writeFile(file, bytes);
    const registered = await constrained.appendFiles([
      {
        path: file.href,
        format: 'ORC',
        fileSize: BigInt(bytes.byteLength),
        recordCount: 2n,
        splitOffsets,
      },
    ]);
    const checked = await registered.validateConstraints({
      names: ['unique_id', 'matching_code'],
    });
    assert.deepEqual(selectSnapshot(checked.metadata)['constraint-statuses'], {
      validated: [1, 2],
      unvalidated: [3],
    });
    await assert.rejects(
      checked.validateConstraints({
        names: ['unique_secret'],
        orc: { missingKey: 'masked' },
      }),
      /requires an encryption key for "secret"/,
    );
    assert.equal(
      (await checked.refresh()).metadataLocation,
      checked.metadataLocation,
    );

    const enforced = await checked.updateConstraints(
      rules.slice(0, 2).map((rule) => ({
        action: 'update',
        name: rule.name,
        constraint: { ...rule, enforced: true },
      })),
    );
    const appended = await enforced.append([{ id: 3, details: { code: 7 } }]);
    await assert.rejects(
      appended.append([{ id: 1, details: { code: 7 } }]),
      /Constraint unique_id would be violated/,
    );
    await assert.rejects(
      appended.append([{ id: 4, details: { code: 8 } }]),
      /Constraint matching_code would be violated/,
    );
    assert.equal(
      (await appended.refresh()).metadataLocation,
      appended.metadataLocation,
    );
  },
);

test(
  'enforces local check and key constraints against candidate rows before publication',
  async (t) => {
    const { directory, table } = await local(t, schema(id, field(2, 'amount')));
    const original = await table.append([
      { id: 1, amount: -1 },
      { id: 2, amount: 5 },
    ]);
    const constraints = [
      check({ type: 'gt', left: reference(2), right: 0 }, { enforced: true }),
      constraint('primary-key', {
        'constraint-id': 2,
        enforced: true,
        'field-ids': [1],
      }),
    ];
    const metadata = {
      ...original.metadata,
      'last-constraint-id': 2,
      constraints,
    };
    await writeFile(
      new URL(original.metadataLocation),
      stringifyIcebergJson(wireMetadata(metadata)),
    );
    const current = await LocalTable.open(directory);
    const previousFiles = (
      await readdir(directory, { recursive: true })
    ).sort();
    await assert.rejects(
      current.append([{ id: 3, amount: -5 }]),
      /Constraint check would be violated/,
    );
    await assert.rejects(
      current.append([{ id: 2, amount: 6 }]),
      /Constraint primary-key would be violated/,
    );
    assert.deepEqual(
      (await readdir(directory, { recursive: true })).sort(),
      previousFiles,
    );
    assert.equal(
      (await current.refresh()).metadataLocation,
      original.metadataLocation,
    );

    const rewritten = await current.updateWhere(
      { op: 'eq', column: 'id', value: 2 },
      { amount: 6 },
    );
    assert.deepEqual(
      rewritten.metadata.snapshots.at(-1)['constraint-statuses'],
      {
        unvalidated: [1],
        validated: [2],
      },
    );
    const added = await rewritten.append([{ id: 3, amount: 2 }]);
    await assert.rejects(
      rewritten.append([{ id: 3, amount: 7 }], { retries: 1 }),
      /Constraint primary-key would be violated/,
    );
    const deleted = await added.deleteWhere({
      op: 'eq',
      column: 'id',
      value: 1,
    });
    assert.deepEqual(deleted.metadata.snapshots.at(-1)['constraint-statuses'], {
      unvalidated: [1],
      valid: [2],
    });
    const rows = (await Array.fromAsync(deleted.scan())).sort(
      (a, b) => a.id - b.id,
    );
    assert.deepEqual(rows, [
      { id: 2, amount: 6 },
      { id: 3, amount: 2 },
    ]);
  },
);

test(
  'unique ignores nullable keys and allows unrelated writes beside old duplicates',
  async (t) => {
    const { directory, table } = await local(t, schema(id, field(2, 'key')));
    const original = await table.append([
      { id: 1, key: 6 },
      { id: 2, key: 6 },
    ]);
    const constraints = [
      constraint('unique', { 'field-ids': [2], enforced: true }),
    ];
    await writeFile(
      new URL(original.metadataLocation),
      stringifyIcebergJson(
        wireMetadata({
          ...original.metadata,
          'last-constraint-id': 1,
          constraints,
        }),
      ),
    );
    const current = await LocalTable.open(directory);
    const added = await current.append([
      { id: 3, key: null },
      { id: 4, key: null },
      { id: 5, key: 9 },
    ]);
    assert.deepEqual(added.metadata.snapshots.at(-1)['constraint-statuses'], {
      invalid: [1],
    });
    await assert.rejects(
      added.append([{ id: 6, key: 6 }]),
      /Constraint unique would be violated/,
    );
    await assert.rejects(
      added.append([
        { id: 6, key: 8 },
        { id: 7, key: 8 },
      ]),
      /Constraint unique would be violated/,
    );
  },
);
