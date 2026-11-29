const field = (id, name, type, required = false) => ({
  id,
  name,
  type,
  required,
});

const schema = {
  type: 'struct',
  'schema-id': 0,
  fields: [
    field(1, 'id', 'long', true),
    field(2, 'tenant', 'string'),
    field(3, 'details', {
      type: 'struct',
      fields: [field(4, 'time', 'timestamp_ns'), field(5, 'width', 'int')],
    }),
    field(6, 'score', 'double'),
  ],
};

const ref = (id) => ({ type: 'reference', id });

const literal = (value, type) => ({
  type: 'literal',
  value,
  ...(type === undefined ? {} : { 'data-type': type }),
});

const apply = (name, ...args) => ({
  type: 'apply',
  function: { catalog: 'iceberg_functions', identifier: [name] },
  arguments: args,
});

const eq = (left, right) => ({ type: 'eq', left, right });

const call = (name, ...args) => ({
  type: 'apply',
  function: name,
  arguments: args,
});

export { apply, call, eq, field, literal, ref, schema };
