import { readFile, readdir, rm } from 'node:fs/promises';
import { basename, dirname, join, relative, resolve, sep } from 'node:path';
import { build } from 'esbuild';
import ts from 'typescript';
import { mergeNodeChunks } from './merge-node-chunks.mjs';

const packageImport = '#parquet-runtime/';
const nodeChunkDirectory = 'node-chunks';
export function isNodeChunk(path) {
  return dirname(path) === nodeChunkDirectory &&
    /^part-[A-Za-z0-9]+\.js$/u.test(basename(path));
}

function importedPath(from, specifier, dist) {
  if (specifier.startsWith(packageImport)) {
    return join(dist, specifier.slice(packageImport.length));
  }
  if (/^\.{1,2}\//u.test(specifier)) {
    return resolve(from, specifier);
  }
}

function standaloneDependencies(dist, outputs) {
  const pending = [
    'entrypoints/maintenance.js',
    'entrypoints/metadata.js',
    'entrypoints/parquet.js',
  ];
  const modules = new Set();
  while (pending.length) {
    const name = pending.pop();
    const path = resolve(dist, name);
    if (modules.has(path)) {
      continue;
    }
    modules.add(path);
    for (const dependency of outputs[name]?.imports ?? []) {
      const target = dependency.path.startsWith(packageImport)
        ? dependency.path.slice(packageImport.length) : dependency.path;
      if (Object.hasOwn(outputs, target)) {
        pending.push(target);
      }
    }
  }
  return modules;
}

async function nodeEntryPoints(dist, modules, exports) {
  // Keep the v4 manifest codec observable as a separate, lazy module.
  const separateModules = new Set([join(dist, 'manifests/v4/codec.js')]);
  const entries = new Set([
    ...separateModules,
    join(dist, 'cli.js'),
    join(dist, 'compression/bzip2.js'),
    join(dist, 'compression/xz.js'),
    join(dist, 'table/local-table.js'),
    // The benchmark can use both the built tree and the installed package.
    join(dist, 'io/http/file-io.js'),
    join(dist, 'manifests/avro/manifest-list.js'),
    join(dist, 'manifests/avro/write-entries.js'),
    join(dist, 'metadata/json.js'),
  ]);
  // Keep every public condition target, including browser and Worker exports.
  for (const entry of Object.values(exports)) {
    for (const target of Object.values(entry ?? {})) {
      if (typeof target !== 'string' || !target.startsWith('./dist/')) {
        continue;
      }
      const path = join(dist, target.slice('./dist/'.length));
      if (modules.has(path)) {
        entries.add(path);
      }
    }
  }
  await Promise.all([...modules].map(async (path) => {
    const source = ts.createSourceFile(
      path, await readFile(path, 'utf8'), ts.ScriptTarget.ESNext,
      false, ts.ScriptKind.JS,
    );
    if (path.endsWith('-worker.js')) {
      entries.add(path);
    }
    function visit(node) {
      if (ts.isMetaProperty(node) &&
          node.keywordToken === ts.SyntaxKind.ImportKeyword) {
        // Moving import.meta into a shared chunk changes its URL.
        separateModules.add(path);
        entries.add(path);
      }
      if (ts.isCallExpression(node) &&
          node.expression.kind === ts.SyntaxKind.ImportKeyword) {
        const [specifier] = node.arguments;
        if (specifier && ts.isStringLiteral(specifier)) {
          const target = importedPath(dirname(path), specifier.text, dist);
          if (modules.has(target)) {
            entries.add(target);
          }
        }
      }
      ts.forEachChild(node, visit);
    }
    visit(source);
  }));
  return { entryPoints: [...entries].sort(), separateModules };
}

export async function packNodeModules(dist, exports, minify) {
  const paths = (await readdir(dist, { recursive: true }))
    .filter((path) => path.endsWith('.js'));
  const modules = new Set(paths
    .filter((path) => !path.startsWith(`web${sep}`) && !isNodeChunk(path))
    .map((path) => join(dist, path)));
  const { entryPoints, separateModules } =
    await nodeEntryPoints(dist, modules, exports);
  const { metafile } = await build({
    ...minify,
    absWorkingDir: dist,
    entryPoints,
    outbase: dist,
    outdir: dist,
    allowOverwrite: true,
    format: 'esm',
    bundle: true,
    splitting: true,
    packages: 'external',
    chunkNames: `${nodeChunkDirectory}/part-[hash]`,
    metafile: true,
    plugins: [{
      name: 'node-package-paths',
      setup(builder) {
        builder.onResolve({ filter: /^(\.{1,2}\/|#parquet-runtime\/)/ },
          (args) => {
            const target = importedPath(args.resolveDir, args.path, dist);
            if (!modules.has(target)) {
              return;
            }
            if (args.kind === 'dynamic-import' ||
                separateModules.has(target)) {
              const path = relative(dist, target).split(sep).join('/');
              return { path: `${packageImport}${path}`, external: true };
            }
            return { path: target };
          });
      },
    }],
  });
  const outputs = new Set(Object.keys(metafile.outputs)
    .filter((path) => path.endsWith('.js'))
    .map((path) => resolve(dist, path)));
  const merged = await mergeNodeChunks(
    dist,
    [...outputs].filter((path) => !isNodeChunk(relative(dist, path))),
    nodeChunkDirectory,
    minify,
    standaloneDependencies(dist, metafile.outputs),
  );
  const oldChunks = paths.filter(isNodeChunk).map((path) => join(dist, path));
  await Promise.all([...new Set([...modules, ...oldChunks, ...outputs])]
    .filter((path) => !merged.has(path))
    .map((path) => rm(path)));
}
