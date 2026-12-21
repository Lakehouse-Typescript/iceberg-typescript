import { readFile, writeFile } from 'node:fs/promises';
import { basename, dirname, isAbsolute, join, relative, sep } from 'node:path';
import { transform } from 'esbuild';
import { rollup } from 'rollup';

function staticModules(entries, getModuleInfo) {
  const pending = [...entries];
  const modules = new Set();
  while (pending.length) {
    const path = pending.pop();
    if (modules.has(path)) {
      continue;
    }
    const info = getModuleInfo(path);
    if (info && !info.isExternal) {
      modules.add(path);
      pending.push(...info.importedIds);
    }
  }
  return modules;
}

function startupUses(dist, entries, getModuleInfo) {
  const uses = new Map();
  for (const [index, entry] of entries.entries()) {
    const path = relative(dist, entry);
    if (path !== 'index.js' && path !== 'cli.js' &&
        dirname(path) !== 'entrypoints') {
      continue;
    }
    for (const module of staticModules([entry], getModuleInfo)) {
      uses.set(module, `${uses.get(module) ?? ''}-${index}`);
    }
  }
  return uses;
}

function readPathChunks(dist, chunkDirectory, getModuleInfo) {
  const tableEntry = staticModules([
    join(dist, 'entrypoints/table.js'),
  ], getModuleInfo);
  const table = new Set([
    ...tableEntry,
    ...staticModules([
      join(dist, 'table/local/metadata-cache.js'),
    ], getModuleInfo),
  ]);
  const plan = staticModules([
    join(dist, 'scan/planning/file-plans.js'),
  ], getModuleInfo);
  const deleteIndex = staticModules([
    join(dist, 'scan/planning/delete-index.js'),
  ], getModuleInfo);
  const plain = staticModules([
    join(dist, 'parquet/read/plaintext.js'),
    join(dist, 'parquet/read/scan/batches.js'),
    join(dist, 'parquet/read/scan/selective-read.js'),
  ], getModuleInfo);
  const captured = staticModules([
    join(dist, 'parquet/read/scan/captured-flat.js'),
  ], getModuleInfo);
  // These entry points share dependencies with the table reader. Keep those
  // dependencies available without loading the local filesystem stack.
  const standalone = staticModules([
    'zstd', 'puffin', 'encryption', 'r2', 's3', 'gcs', 'azure',
    'maintenance', 'metadata', 'parquet',
  ].map((entry) => join(dist, 'entrypoints', entry + '.js')), getModuleInfo);
  const chunkPrefix = join(dist, chunkDirectory) + sep;
  const chunks = new Map();
  for (const path of tableEntry) {
    if (path.startsWith(chunkPrefix) && !standalone.has(path)) {
      chunks.set(path, 'table');
    }
  }
  const root = staticModules([join(dist, 'index.js')], getModuleInfo);
  for (const path of root) {
    if (path.startsWith(chunkPrefix) && !table.has(path) &&
        !standalone.has(path)) {
      chunks.set(path, 'root');
    }
  }
  for (const path of plan) {
    if (path.startsWith(chunkPrefix) && !table.has(path) &&
        !standalone.has(path)) {
      chunks.set(path, 'planner');
    }
  }
  // Keep the two reader paths lazy and share their common dependencies.
  for (const path of new Set([...plain, ...captured])) {
    if (!path.startsWith(chunkPrefix) || table.has(path) || plan.has(path) ||
        deleteIndex.has(path) || standalone.has(path)) {
      continue;
    }
    let chunk = 'parquet-captured';
    if (plain.has(path)) {
      chunk = captured.has(path) ? 'parquet-common' : 'parquet-plain';
    }
    chunks.set(path, chunk);
  }
  const arrow = staticModules([
    join(dist, 'entrypoints/arrow.js'),
    join(dist, 'arrow/output.js'),
  ], getModuleInfo);
  // Keep the optional Arrow peer out of bundles for unrelated entry points.
  chunks.set(join(dist, 'entrypoints/arrow.js'), 'arrow-entry');
  const columnScan = staticModules([
    join(dist, 'scan/output/columns.js'),
    join(dist, 'scan/tasks/read-planner.js'),
    join(dist, 'predicate/expression/binder.js'),
  ], getModuleInfo);
  for (const path of columnScan) {
    if (path.startsWith(chunkPrefix) && !table.has(path) &&
        !standalone.has(path) && !arrow.has(path) && !chunks.has(path)) {
      chunks.set(path, 'column-scan');
    }
  }
  return chunks;
}

export async function mergeNodeChunks(
  dist, entries, chunkDirectory, minify, standaloneDependencies,
) {
  const input = Object.fromEntries(entries.map((path) => [
    relative(dist, path).split(sep).join('/').slice(0, -3),
    path,
  ]));
  const bundle = await rollup({
    input,
    // Package imports carry the lazy and import.meta boundaries.
    external: (path) => !path.startsWith('.') && !isAbsolute(path),
    plugins: [{
      name: 'input-source-maps',
      async load(id) {
        if (!id.startsWith(dist + sep) || !id.endsWith('.js')) {
          return;
        }
        const [code, map] = await Promise.all([
          readFile(id, 'utf8'),
          readFile(id + '.map', 'utf8').catch((error) => {
            if (error.code !== 'ENOENT') {
              throw error;
            }
          }),
        ]);
        return { code, map: map ? JSON.parse(map) : null };
      },
    }, {
      name: 'original-module-url',
      resolveImportMeta(property, { moduleId, chunkId }) {
        const output = join(dist, chunkId);
        if (property === 'url' && output !== moduleId) {
          const path = relative(dirname(output), moduleId).split(sep).join('/');
          return `new URL(${JSON.stringify(path)}, import.meta.url).href`;
        }
      },
    }],
    logLevel: 'warn',
    preserveEntrySignatures: 'strict',
    onLog(level, log, handler) {
      // The first bundling pass already resolves the supported cycles.
      if (log.code !== 'CIRCULAR_DEPENDENCY') {
        handler(level, log);
      }
    },
  });
  try {
    let readChunks;
    let startup;
    const { output } = await bundle.generate({
      dir: dist,
      format: 'esm',
      entryFileNames: '[name].js',
      chunkFileNames: `${chunkDirectory}/part-[hash].js`,
      hashCharacters: 'hex',
      sourcemap: true,
      hoistTransitiveImports: false,
      manualChunks(id, { getModuleInfo }) {
        readChunks ??= readPathChunks(dist, chunkDirectory, getModuleInfo);
        const chunk = readChunks.get(id);
        if (chunk && (chunk.startsWith('parquet-') ||
            !standaloneDependencies.has(id))) {
          // Merge only modules used by the same public startup paths.
          startup ??= startupUses(dist, entries, getModuleInfo);
          return chunk + (startup.get(id) ?? '');
        }
      },
      onlyExplicitManualChunks: true,
    });
    return new Set(await Promise.all(output
      .filter((part) => part.type === 'chunk')
      .map(async (part) => {
        const path = join(dist, part.fileName);
        const map = Buffer.from(part.map.toString()).toString('base64');
        const source = part.code +
          '\n//# sourceMappingURL=data:application/json;base64,' + map;
        const result = await transform(source, {
          ...minify, format: 'esm', sourcefile: path, sourcemap: 'external',
        });
        await Promise.all([
          writeFile(path, result.code + '//# sourceMappingURL=' +
            basename(path) + '.map\n'),
          writeFile(path + '.map', result.map),
        ]);
        return path;
      })));
  } finally {
    await bundle.close();
  }
}
