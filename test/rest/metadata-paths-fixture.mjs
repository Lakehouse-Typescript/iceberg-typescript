import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { pathToFileURL } from 'node:url';

const schema = {
  type: 'struct',
  'schema-id': 0,
  fields: [{ id: 1, name: 'id', type: 'int', required: true }],
};

const tableLocation = 'memory://catalog/table';

const absoluteRoot = join(tmpdir(), 'iceberg metadata%20');

const qualifiedRoot = pathToFileURL(absoluteRoot).href;

const literalRoot = 'file:' + decodeURIComponent(
  new URL(qualifiedRoot).pathname,
);

export { absoluteRoot, literalRoot, qualifiedRoot, schema, tableLocation };
