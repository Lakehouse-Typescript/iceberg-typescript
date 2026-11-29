const field = (id, name, type, required = false) => ({
  id,
  name,
  type,
  required,
});

const define = (fields) => ({ type: 'struct', 'schema-id': 0, fields });

const properties = {
  'write.format.default': 'orc',
  'write.orc.stripe-size-bytes': '128',
};

const tableSchema = define([
  field(1, 'id', 'long', true),
  field(2, 'region', 'string'),
  field(3, 'message', 'string'),
]);

const sorted = (rows) =>
  rows.sort((a, b) => {
    if (a.id < b.id) {
      return -1;
    }
    if (a.id > b.id) {
      return 1;
    }
    return 0;
  });

export { define, field, properties, sorted, tableSchema };
