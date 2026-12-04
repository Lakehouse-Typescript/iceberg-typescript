import assert from 'node:assert/strict';
import { mkdtemp, rm, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import { pathToFileURL } from 'node:url';
import { encodeRows } from '../../dist/entrypoints/avro.js';
import { FileContent } from '../../dist/entrypoints/manifests.js';
import { LocalTable } from '../../dist/entrypoints/table.js';
import { localFileIO } from '../../dist/io/local/file-io.js';
import { positionDeleteSchema, positionSchema }
  from '../../dist/scan/deletes.js';
import {
  addPositionPayload,
  assertUnprotectedDeleteFields,
  deletePayloadFields,
  projectDeletePayload,
  readPositionDeleteRecords,
} from '../../dist/write/delete/payload.js';

const schema = {
  type: 'struct',
  'schema-id': 0,
  fields: [
    { id: 1, name: 'id', type: 'long', required: true },
    { id: 2, name: 'label', type: 'string', required: false },
    {
      id: 3,
      name: 'details',
      required: true,
      type: {
        type: 'struct',
        fields: [
          { id: 4, name: 'code', type: 'int', required: true },
          { id: 5, name: 'note', type: 'string', required: false },
        ],
      },
    },
  ],
};

test('validates and projects position delete payload fields', () => {
  assert.throws(() => deletePayloadFields(schema, []), {
    icebergCode: 'INVALID_ARGUMENT',
  });
  assert.throws(() => deletePayloadFields(schema, ['missing']), {
    icebergCode: 'INVALID_ARGUMENT',
  });

  const fields = deletePayloadFields(
    schema,
    ['label', ['details', 'code'], ['details', 'note']],
  );
  const input = {
    label: null,
    details: { code: 7, note: 'kept' },
  };
  assert.deepEqual(projectDeletePayload(fields, input), input);
  assert.deepEqual(
    projectDeletePayload(fields, input, (row, name) => row[name]),
    input,
  );
  assert.throws(() => projectDeletePayload(fields, {
    label: 'incomplete',
    details: { note: 'missing required code' },
  }), { icebergCode: 'INVALID_ARGUMENT' });
  assert.throws(() => projectDeletePayload(fields, {
    label: 'incomplete',
    details: null,
  }), { icebergCode: 'INVALID_ARGUMENT' });

  assert.doesNotThrow(() => assertUnprotectedDeleteFields({}, fields));
});

test('accepts identical position payloads and rejects conflicting copies', () => {
  const rows = new Map();
  addPositionPayload(rows, 'data.avro', 3n, { id: 7n });
  addPositionPayload(rows, 'data.avro', 3n, { id: 7n });
  addPositionPayload(rows, 'data.avro', 4n, { id: 8n });
  addPositionPayload(rows, 'other.avro', 3n, { id: 9n });

  assert.equal(rows.get('data.avro').size, 2);
  assert.throws(
    () => addPositionPayload(rows, 'data.avro', 3n, { id: 99n }),
    { icebergCode: 'INVALID_ARGUMENT' },
  );
});

test('reads position deletes with and without payload rows', async (t) => {
  const directory = await mkdtemp(join(tmpdir(), 'delete-payload-'));
  t.after(() => rm(directory, { recursive: true, force: true }));
  const tableSchema = {
    type: 'struct',
    'schema-id': 0,
    fields: [{ id: 1, name: 'id', type: 'long', required: true }],
  };
  const table = await LocalTable.create(directory, tableSchema, {
    formatVersion: 2,
  });

  async function read(name, writerSchema, records) {
    const path = pathToFileURL(join(directory, name + '.avro'));
    const bytes = encodeRows(writerSchema, records);
    await writeFile(path, bytes);
    return readPositionDeleteRecords(
      localFileIO,
      {
        path: path.href,
        format: 'AVRO',
        content: FileContent.PositionDeletes,
        recordCount: BigInt(records.length),
        fileSize: BigInt(bytes.length),
      },
      table.metadata,
    );
  }

  const withPayload = await read(
    'payload',
    positionDeleteSchema(tableSchema.fields),
    [{ file_path: 'file:///data.avro', pos: 0n, row: { id: 11n } }],
  );
  assert.deepEqual(withPayload.records, [{
    path: 'file:///data.avro',
    position: 0n,
    payload: { id: 11n },
  }]);
  assert.deepEqual(withPayload.fields.map(({ name }) => name), ['id']);

  const legacyPayload = await read(
    'legacy-payload',
    positionDeleteSchema([{
      id: 99,
      name: 'legacy',
      required: false,
      type: {
        type: 'struct',
        fields: [{ id: 100, name: 'code', type: 'int', required: true }],
      },
    }]),
    [{
      file_path: 'file:///data.avro',
      pos: 2n,
      row: { legacy: { code: 12 } },
    }],
  );
  assert.deepEqual(legacyPayload.fields.map(({ name }) => name), ['legacy']);
  assert.deepEqual(legacyPayload.records[0].payload, {
    legacy: { code: 12 },
  });

  const withoutPayload = await read(
    'no-payload',
    positionSchema,
    [{ file_path: 'file:///data.avro', pos: 1n }],
  );
  assert.equal(withoutPayload.fields, undefined);
  assert.deepEqual(withoutPayload.records, [{
    path: 'file:///data.avro',
    position: 1n,
    payload: undefined,
  }]);

  await assert.rejects(
    read(
      'empty-payload',
      positionDeleteSchema([]),
      [{ file_path: 'file:///data.avro', pos: 3n, row: {} }],
    ),
    { icebergCode: 'CORRUPT_DATA' },
  );

  await assert.rejects(
    read(
      'negative-position',
      positionSchema,
      [{ file_path: 'file:///data.avro', pos: -1n }],
    ),
    { icebergCode: 'CORRUPT_DATA' },
  );
});
