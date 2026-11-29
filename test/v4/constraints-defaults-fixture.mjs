import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { LocalTable } from '../../dist/entrypoints/table.js';

const struct = (...fields) => ({ type: 'struct', fields });

const schema = (...fields) => ({ 'schema-id': 0, ...struct(...fields) });

const field = (id, name, type = 'int', required = false, value) => ({
  id,
  name,
  type,
  required,
  ...(value !== undefined && { 'write-default': value }),
});

const id = field(1, 'id', 'int', true);

const constraint = (type, attributes) => ({
  'constraint-id': 1,
  type,
  name: type,
  enforced: false,
  'timestamp-ms': 9007199254740993n,
  ...attributes,
});

const check = (expression, attributes) =>
  constraint('check', { expression, ...attributes });

const reference = (id) => ({ type: 'reference', id });

const equal = (left, right) => ({ type: 'eq', left, right });

const apply = (func, ...args) => ({
  type: 'apply',
  function: func,
  arguments: args,
});

const literal = (value, type) => ({
  type: 'literal',
  value,
  ...(type !== undefined && { 'data-type': type }),
});

async function local(t, schema, options = {}) {
  const directory = await mkdtemp(
    join(tmpdir(), 'iceberg-v4-constraints-defaults-'),
  );
  t.after(() => rm(directory, { recursive: true, force: true }));
  return {
    directory,
    table: await LocalTable.create(directory, schema, {
      formatVersion: 4,
      ...options,
    }),
  };
}

export {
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
};
