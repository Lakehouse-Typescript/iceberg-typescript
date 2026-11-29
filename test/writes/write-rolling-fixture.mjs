import { temporaryDirectory } from '../runtime/test-files.mjs';

const schema = {
  type: 'struct',
  'schema-id': 0,
  fields: [{ id: 1, name: 'id', type: 'int', required: true }],
};

const partitionedSchema = {
  ...schema,
  fields: [
    ...schema.fields,
    { id: 2, name: 'group', type: 'int', required: true },
  ],
};

const partitionSpec = {
  'spec-id': 0,
  fields: [
    { 'source-id': 2, 'field-id': 1000, name: 'group', transform: 'identity' },
  ],
};

const directory = (t) => temporaryDirectory(t, 'iceberg-write-rolling-');

function* rows(length) {
  for (let id = 0; id < length; id++) {
    yield { id };
  }
}

export { directory, partitionSpec, partitionedSchema, rows, schema };
