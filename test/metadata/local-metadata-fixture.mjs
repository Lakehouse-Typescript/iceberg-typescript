import { execFile } from 'node:child_process';
import fs from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { promisify } from 'node:util';
import { LocalTable } from '../../dist/entrypoints/table.js';

const codecProperty = 'write.metadata.compression-codec';

const cleanupProperty = 'write.metadata.delete-after-commit.enabled';

const limitProperty = 'write.metadata.previous-versions-max';

const schema = {
  type: 'struct',
  'schema-id': 0,
  fields: [{ id: 1, name: 'id', type: 'long', required: true }],
};

const library = new URL('../../dist/entrypoints/table.js', import.meta.url).href;

const execute = promisify(execFile);

async function create(t, codec, properties = {}, durability) {
  const directory = await fs.mkdtemp(join(tmpdir(), 'iceberg-metadata-'));
  t.after(() => fs.rm(directory, { recursive: true, force: true }));
  return LocalTable.create(directory, schema, {
    formatVersion: 3,
    durability,
    properties: { [codecProperty]: codec, ...properties },
  });
}

async function versions(directory) {
  return (await fs.readdir(join(directory, 'metadata')))
    .filter((name) => /^v\d+\..*metadata\.json(?:\.gz)?$/.test(name))
    .sort();
}

export {
  cleanupProperty,
  codecProperty,
  create,
  execute,
  library,
  limitProperty,
  schema,
  versions,
};
