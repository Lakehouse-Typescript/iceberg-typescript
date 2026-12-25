import assert from 'node:assert/strict';
import { readdir, readFile, rm, writeFile } from 'node:fs/promises';
import { join, relative, sep } from 'node:path';
import { fileURLToPath } from 'node:url';
import { rollup } from 'rollup';
import { dts } from 'rollup-plugin-dts';
import { minify as minifyWeb } from 'terser';
import { webExportSources } from './package-web-exports.mjs';
import { finalizeSourceMaps } from './finalize-source-maps.mjs';
import { isNodeChunk, packNodeModules } from './pack-node-modules.mjs';
import {
  isParquetReaderChunk, packParquetReader,
} from './pack-parquet-reader.mjs';

const root = fileURLToPath(new URL('../', import.meta.url));
const dist = join(root, 'dist');
const { exports, types } = JSON.parse(
  await readFile(join(root, 'package.json'), 'utf8'),
);
const files = await readdir(dist, { recursive: true });
const declarations = files.filter((path) => path.endsWith('.d.ts'));
const declarationTargets = new Set(Object.values(exports)
  .map((entry) => entry?.types)
  .filter((entry) => typeof entry === 'string'));
if (types) {
  declarationTargets.add(types);
}
assert.ok(declarationTargets.size, 'Package exports must include declarations');

const declarationEntries = Object.fromEntries(
  [...declarationTargets].map((target) => {
    const path = relative(dist, join(root, target));
    assert.ok(declarations.includes(path), `Missing declaration ${target}`);
    const name = path.slice(0, -'.d.ts'.length).split(sep).join('/');
    return [name, join(dist, path)];
  }),
);
const declarationBundle = await rollup({
  input: declarationEntries,
  preserveEntrySignatures: 'strict',
  plugins: [dts({
    tsconfig: join(root, 'tsconfig.json'),
    // Keep the server declarations usable with just the core install.
    includeExternal: [
      '@azure/identity', '@azure/core-auth', '@azure/core-util',
      '@azure/abort-controller', '@cedar-policy/cedar-wasm',
    ],
  })],
});
try {
  const { output } = await declarationBundle.write({
    dir: dist,
    format: 'es',
    entryFileNames: '[name].d.ts',
    chunkFileNames: 'types/[hash].d.ts',
  });
  const retained = new Set(output.map(({ fileName }) => join(dist, fileName)));
  await Promise.all(output.map(async (declaration) => {
    if (
      declaration.type === 'chunk' &&
      /\b(?:Buffer|BufferEncoding|NodeJS)\b/u.test(declaration.code)
    ) {
      await writeFile(
        join(dist, declaration.fileName),
        '/// <reference types="node" />\n' + declaration.code,
      );
    }
  }));
  await Promise.all(declarations
    .map((path) => join(dist, path))
    .filter((path) => !retained.has(path))
    .map((path) => rm(path)));
} finally {
  await declarationBundle.close();
}

const webBundle = relative(dist, join(root, exports['./web'].default));
const entryPoints = files
  .filter((path) => path.endsWith('.js') && path !== webBundle &&
    !isParquetReaderChunk(path) && !isNodeChunk(path))
  .map((path) => join(dist, path));
const minify = {
  platform: 'node',
  target: 'node22.15',
  minifySyntax: true,
  minifyWhitespace: false,
  minifyIdentifiers: false,
  sourcemap: 'linked',
  sourcesContent: true,
};
await packParquetReader(dist, entryPoints, minify);
await packNodeModules(dist, exports, minify);

const webBundlePath = join(dist, webBundle);
const { code } = await minifyWeb(await readFile(webBundlePath, 'utf8'), {
  ecma: 2024,
  module: true,
  format: { comments: 'some' },
});
await writeFile(webBundlePath, code + '\n');

// Browser shims are compiled into the public bundles. Node exports that use
// a shim have already bundled their copy above.
const webEntrypoints = new Set([...webExportSources(exports).keys()]
  .map((target) => relative(dist, join(root, target))));
await Promise.all(files
  .filter((path) => path.startsWith(`web${sep}`) && path.endsWith('.js') &&
    !webEntrypoints.has(path))
  .map((path) => rm(join(dist, path))));

await finalizeSourceMaps(dist, root);
