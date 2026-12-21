import { mkdtemp, readFile, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join, resolve } from 'node:path';
import { fileURLToPath } from 'node:url';
import { gzipSync } from 'node:zlib';
import { buildWeb } from './build-web.mjs';

const root = fileURLToPath(new URL('../', import.meta.url));
const directory = await mkdtemp(join(tmpdir(), 'iceberg-bundle-analysis-'));
const outfile = join(directory, 'bundle.js');
let metafile;

try {
  await buildWeb({
    root, outfile, compact: true,
    entryPoint: 'src/web/index.ts',
    onMetafile: (value) => {metafile = value;},
  });
  const output = Object.values(metafile.outputs)[0];
  const packages = new Map();
  let localBytes = 0;
  for (const [path, { bytesInOutput }] of Object.entries(output.inputs)) {
    if (!bytesInOutput) {continue;}
    const parts = path.replaceAll('\\', '/').split('/');
    const modules = parts.lastIndexOf('node_modules');
    if (modules < 0) {
      localBytes += bytesInOutput;
      continue;
    }
    const end = modules + (parts[modules + 1]?.startsWith('@') ? 3 : 2);
    const location = resolve(root, parts.slice(0, end).join('/'));
    if (!packages.has(location)) {
      const manifest = JSON.parse(await readFile(
        join(location, 'package.json'), 'utf8',
      ));
      packages.set(location, {
        name: manifest.name, version: manifest.version, bytes: 0,
      });
    }
    packages.get(location).bytes += bytesInOutput;
  }
  const byName = new Map();
  for (const item of packages.values()) {
    const copies = byName.get(item.name) ?? [];
    copies.push(item.version);
    byName.set(item.name, copies);
  }
  const bundle = await readFile(outfile);
  console.log(JSON.stringify({
    bundleBytes: bundle.length,
    gzipBytes: gzipSync(bundle, { level: 9 }).length,
    localBytesBeforeFinalMinify: localBytes,
    packages: [...packages.values()].sort((a, b) => b.bytes - a.bytes),
    duplicatePackages: [...byName].filter(([, copies]) => copies.length > 1),
  }, null, 2));
} finally {
  await rm(directory, { recursive: true, force: true });
}
