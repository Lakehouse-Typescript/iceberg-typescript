import { readFile, readdir, rm } from 'node:fs/promises';
import { basename, dirname, join, relative, resolve, sep } from 'node:path';
import { build } from 'esbuild';
import ts from 'typescript';

const readerPath = join('parquet', 'read');
const chunkPrefix = 'reader-chunk-';

export function isParquetReaderChunk(path) {
  return dirname(path) === readerPath &&
    /^reader-chunk-[A-Z0-9]+\.js$/u.test(basename(path));
}

async function readerEntryPoints(directory, readerFiles, files) {
  const entries = new Set([join(directory, 'flat-worker.js')]);
  await Promise.all(files.map(async (path) => {
    const source = ts.createSourceFile(
      path, await readFile(path, 'utf8'), ts.ScriptTarget.ESNext,
      false, ts.ScriptKind.JS,
    );
    const inside = readerFiles.has(path);
    function add(specifier) {
      if (!specifier || !ts.isStringLiteral(specifier) ||
          !specifier.text.startsWith('.')) {
        return;
      }
      const target = resolve(dirname(path), specifier.text);
      if (readerFiles.has(target)) {
        entries.add(target);
      }
    }
    function visit(node) {
      if (!inside && (ts.isImportDeclaration(node) ||
          ts.isExportDeclaration(node))) {
        add(node.moduleSpecifier);
      }
      // Keep lazy branches at their original import paths.
      if (ts.isCallExpression(node) &&
          node.expression.kind === ts.SyntaxKind.ImportKeyword) {
        add(node.arguments[0]);
      }
      ts.forEachChild(node, visit);
    }
    ts.forEachChild(source, visit);
  }));
  return [...entries].sort();
}

export async function packParquetReader(dist, files, minify) {
  const directory = join(dist, readerPath);
  const readerFiles = new Set(
    files.filter((path) => path.startsWith(directory + sep)),
  );
  const entryPoints = await readerEntryPoints(directory, readerFiles, files);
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
    // Keep Worker URLs relative to the original reader directory.
    chunkNames: `parquet/read/${chunkPrefix}[hash]`,
    metafile: true,
    plugins: [{
      name: 'parquet-reader-boundary',
      setup(builder) {
        builder.onResolve({ filter: /^\.{1,2}\// }, (args) => {
          const target = resolve(args.resolveDir, args.path);
          if (!readerFiles.has(target)) {
            const path = relative(dist, target).split(sep).join('/');
            return { path: `#parquet-runtime/${path}`, external: true };
          }
        });
      },
    }],
  });
  const outputs = new Set(Object.keys(metafile.outputs)
    .filter((path) => path.endsWith('.js'))
    .map((path) => resolve(dist, path)));
  const existingChunks = (await readdir(directory))
    .map((path) => join(readerPath, path))
    .filter(isParquetReaderChunk)
    .map((path) => join(dist, path));
  await Promise.all([...readerFiles, ...existingChunks]
    .filter((path) => !outputs.has(path))
    .map((path) => rm(path)));
}
