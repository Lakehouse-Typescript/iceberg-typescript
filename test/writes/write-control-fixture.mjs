import { temporaryDirectory } from '../runtime/test-files.mjs';
import { readdir } from 'node:fs/promises';
import { join } from 'node:path';
import { stringifyIcebergJson } from '../../dist/index.js';

const schema = {
  type: 'struct',
  'schema-id': 0,
  fields: [{ id: 1, name: 'id', type: 'long', required: true }],
};

const rows = [{ id: 1n }, { id: 2n }];

const json = (value) => new Response(stringifyIcebergJson(value));

const directory = (t) => temporaryDirectory(t, 'iceberg-write-control-');

async function files(root) {
  const entries = await readdir(root, { recursive: true, withFileTypes: true });
  return entries
    .filter((entry) => entry.isFile())
    .map((entry) => join(entry.parentPath, entry.name))
    .sort();
}

export { directory, files, json, rows, schema };
