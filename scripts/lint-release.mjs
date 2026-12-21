import { readFile } from 'node:fs/promises';
import { join, resolve } from 'node:path';
import { publint } from 'publint';
import { formatMessage } from 'publint/utils';

const { version } = JSON.parse(await readFile(
  new URL('../package.json', import.meta.url), 'utf8',
));
const directory = resolve(process.argv[2] ?? 'release');

for (const name of ['iceberg-typescript', 'iceberg-meta']) {
  const archive = join(directory, `${name}-${version}.tgz`);
  const bytes = await readFile(archive);
  const tarball = bytes.buffer.slice(
    bytes.byteOffset, bytes.byteOffset + bytes.byteLength,
  );
  const { messages, pkg } = await publint({
    pack: { tarball },
    level: 'error',
  });
  if (messages.length === 0) {
    console.log(`${name}: release archive passed publint`);
    continue;
  }
  for (const message of messages) {
    console.error(`${name}: ${formatMessage(message, pkg)}`);
  }
  process.exitCode = 1;
}
