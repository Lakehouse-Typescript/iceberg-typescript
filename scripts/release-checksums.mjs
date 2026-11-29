import assert from 'node:assert/strict';
import { createHash } from 'node:crypto';
import { createReadStream } from 'node:fs';
import { readFile, writeFile } from 'node:fs/promises';
import { basename, join } from 'node:path';

const { version } = JSON.parse(
  await readFile(new URL('../package.json', import.meta.url), 'utf8'),
);
const checksumFile = 'SHA256SUMS';

function releaseFiles(directory) {
  return {
    full: join(directory, `iceberg-typescript-${version}.tgz`),
    metadata: join(directory, `iceberg-meta-${version}.tgz`),
    maps: join(directory, `iceberg-typescript-${version}-source-maps.tar.gz`),
  };
}

async function checksums(files) {
  const lines = await Promise.all(Object.values(files).map(async (path) => {
    const hash = createHash('sha256');
    for await (const chunk of createReadStream(path)) {
      hash.update(chunk);
    }
    return hash.digest('hex') + '  ' + basename(path);
  }));
  return lines.join('\n') + '\n';
}

export async function writeReleaseChecksums(directory) {
  await writeFile(
    join(directory, checksumFile),
    await checksums(releaseFiles(directory)),
  );
  return checksumFile;
}

export async function verifyRelease(directory) {
  const files = releaseFiles(directory);
  const manifest = await readFile(join(directory, checksumFile), 'utf8');
  assert.equal(await checksums(files), manifest, 'Release checksum mismatch');
  return files;
}
