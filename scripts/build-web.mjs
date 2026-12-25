import { mkdir, readFile, readdir, writeFile } from 'node:fs/promises';
import { createRequire } from 'node:module';
import { basename, dirname, join, relative, resolve, sep } from 'node:path';
import { fileURLToPath } from 'node:url';
import { build } from 'esbuild';
import { minify } from 'terser';
import ts from 'typescript';
import { webExportSources } from './package-web-exports.mjs';

const unsupportedProcess = '__ICEBERG_WEB_UNSUPPORTED_PROCESS__';

export async function buildWeb({
  root,
  entryPoint,
  outfile,
  gzipOnly = false,
  compact = false,
  arrowPeer = false,
  onMetafile,
  platform = 'browser',
}) {
  const src = join(root, 'src');
  const web = (path) => join(src, 'web', path + '.ts');
  const licenseFile = basename(outfile) + '.LICENSE.txt';
  const require = createRequire(join(root, 'package.json'));
  const platformImports = new Map([
    ['buffer', require.resolve('buffer/')],
    ['node:buffer', web('runtime/node-api')],
    ['node:crypto', web('crypto/crypto')],
    ['node:module', web('runtime/node-api')],
    ['node:os', web('runtime/node-api')],
    ['node:path', web('storage/path')],
    ['node:process', web('runtime/process')],
    ['node:timers/promises', web('runtime/timers')],
    ['node:url', web('runtime/node-api')],
    ['node:util', web('runtime/node-api')],
    ['node:worker_threads', web('runtime/node-api')],
    ['node:zlib', web(gzipOnly ? 'codecs/inflate' : 'codecs/zlib')],
    [
      join(src, 'compression/avro-optional-codecs.js'),
      web('codecs/avro-optional'),
    ],
    [
      join(src, 'io/http/fetch-redirect.js'),
      web('storage/fetch-redirect'),
    ],
    [join(src, 'io/http/read-request.js'), web('storage/http-read-request')],
    [join(src, 'io/local/file-io.js'), web('storage/local-file-io')],
    [join(src, 'io/local/path.js'), web('storage/local-path')],
    [join(src, 'parquet/read/scan-cache.js'), web('parquet/scan-cache')],
    [
      join(src, 'parquet/read/scan/projection-cache.js'),
      web('parquet/projection-cache'),
    ],
    [join(src, 'parquet/read/worker-pool.js'), web('parquet/workers')],
    [join(src, 'parquet/read/gzip-run.js'), web('parquet/gzip')],
    [join(src, 'parquet/write/column/pool.js'), web('parquet/workers')],
    [
      join(src, 'parquet/write/encoding/long-order.js'),
      web('parquet/long-order'),
    ],
    [
      join(src, 'catalog/rest/table-storage.js'),
      web('storage/rest-table-storage'),
    ],
    [join(src, 'runtime/codegen.js'), web('runtime/codegen')],
    [join(src, 'runtime/random.js'), web('crypto/random')],
    [join(src, 'scan/column-partitions.js'), web('parquet/column-partitions')],
    [
      join(src, 'scan/output/partitions.js'),
      web('parquet/column-partitions'),
    ],
    [
      join(src, 'scan/metadata/manifest-cache.js'),
      web('parquet/manifest-cache'),
    ],
    [join(src, 'values/utf8-length.js'), web('runtime/utf8-length')],
  ]);

  const result = await build({
    absWorkingDir: root,
    entryPoints: [entryPoint],
    outfile,
    bundle: true,
    format: 'esm',
    platform,
    ...(platform === 'neutral' && { conditions: ['worker', 'workerd'] }),
    target: 'es2024',
    minify: true,
    ...(gzipOnly && {
      legalComments: 'none',
      banner: { js: `/*! See ${licenseFile} for license notices. */` },
    }),
    metafile: true,
    external: arrowPeer ? ['arrow-typescript'] : [],
    write: false,
    inject: [web('runtime/globals')],
    define: {
      global: 'globalThis',
      process: unsupportedProcess,
      'global.process': unsupportedProcess,
      'globalThis.process': unsupportedProcess,
    },
    plugins: [
      {
        name: 'web-platform',
        setup(builder) {
          builder.onResolve(
            { filter: /^(?:\.|node:|buffer$)/ },
            (args) => {
              const key = args.path.startsWith('.')
                ? resolve(dirname(args.importer), args.path)
                : args.path;
              if (key === join(src, 'web/crypto/aes.js')) {
                return { path: 'aes', namespace: 'web-crypto' };
              }
              const path = platformImports.get(key);
              if (path) {
                return { path };
              }
            },
          );
          builder.onLoad(
            { filter: /^aes$/, namespace: 'web-crypto' },
            () => ({
              contents: 'import { ctr, gcm } from "@noble/ciphers/aes.js";' +
                ' export const loadAes = () => ({ ctr, gcm });',
              resolveDir: root,
              loader: 'js',
            }),
          );
        },
      },
    ],
  });

  const [bundle] = result.outputFiles;
  onMetafile?.(result.metafile);
  if (bundle.text.includes(unsupportedProcess)) {
    throw new Error('Unsupported Node process API in the web entry point');
  }

  for (const path of Object.keys(result.metafile.inputs)) {
    if (
      /node_modules\/(?:@aws-sdk|@smithy)\//.test(path) ||
      path.endsWith('.node')
    ) {
      throw new Error(`Server-only code in the web entry point: ${path}`);
    }
  }

  for (const output of Object.values(result.metafile.outputs)) {
    if (output.imports.some(({ path, external }) =>
      !arrowPeer || !external || !/^arrow-typescript(?:\/|$)/.test(path)
    )) {
      throw new Error('The web entry point must be standalone');
    }
  }

  const inputs = Object.values(result.metafile.outputs).flatMap((output) =>
    Object.keys(output.inputs),
  );
  const packages = new Set();
  for (const path of inputs) {
    const parts = path.replaceAll('\\', '/').split('/');
    const modules = parts.lastIndexOf('node_modules');
    if (modules < 0) {
      continue;
    }
    const end = modules + (parts[modules + 1]?.startsWith('@') ? 3 : 2);
    packages.add(resolve(root, parts.slice(0, end).join('/')));
  }
  const notices = await Promise.all(
    [...packages].map(async (directory) => {
      const { name, version } = JSON.parse(
        await readFile(join(directory, 'package.json'), 'utf8'),
      );
      const files = (await readdir(directory))
        .filter((file) => /^(?:license|notice)(?:\..+)?$/i.test(file))
        .sort();
      if (name === 'brotli' && !files.length) {
        const decoder = await readFile(
          join(directory, 'dec', 'decode.js'),
          'utf8',
        );
        return (
          name +
          '@' +
          version +
          '\n' +
          decoder.slice(0, decoder.indexOf('*/') + 2)
        );
      }
      if (!files.length) {
        throw new Error('Missing license for web dependency ' + name);
      }
      const contents = await Promise.all(
        files.map((file) => readFile(join(directory, file), 'utf8')),
      );
      return name + '@' + version + '\n' + contents.join('\n');
    }),
  );
  if (inputs.some((path) =>
    path.replaceAll('\\', '/').includes('geospatial/geodesic/')
  )) {
    notices.push(await readFile(join(root, 'THIRD_PARTY_NOTICES'), 'utf8'));
  }
  const contents = gzipOnly || compact
    ? (await minify(bundle.text, {
        ecma: 2024,
        module: true,
        ...(compact && { compress: { passes: 2 } }),
        format: { comments: 'some' },
      })).code + '\n'
    : bundle.contents;
  await mkdir(dirname(bundle.path), { recursive: true });
  await Promise.all([
    writeFile(bundle.path, contents),
    writeFile(bundle.path + '.LICENSE.txt', notices.sort().join('\n\n') + '\n'),
  ]);
  return Object.values(result.metafile.outputs)[0].exports;
}

async function writeWebEntrypoint(
  root, bundle, source, outfile, bundleExports,
) {
  const text = await readFile(join(root, source), 'utf8');
  const file = ts.createSourceFile(source, text, ts.ScriptTarget.Latest);
  const names = [];
  for (const statement of file.statements) {
    if (
      !ts.isExportDeclaration(statement) ||
      !statement.exportClause ||
      !ts.isNamedExports(statement.exportClause)
    ) {
      throw new Error(source + ' must use named re-exports');
    }
    if (!statement.isTypeOnly) {
      for (const item of statement.exportClause.elements) {
        if (!item.isTypeOnly) {
          names.push(item.name.text);
        }
      }
    }
  }
  for (const exported of names) {
    if (!bundleExports.includes(exported)) {
      throw new Error('Missing web export ' + exported + ' for ' + source);
    }
  }
  const path = relative(dirname(outfile), bundle).split(sep).join('/');
  const specifier = path.startsWith('.') ? path : './' + path;
  await mkdir(dirname(outfile), { recursive: true });
  await writeFile(
    outfile,
    'export {\n  ' + names.join(',\n  ') + ',\n} from ' +
      JSON.stringify(specifier) + ';\n',
  );
}

if (
  process.argv[1] &&
  resolve(process.argv[1]) === fileURLToPath(import.meta.url)
) {
  const root = fileURLToPath(new URL('../', import.meta.url));
  const { exports } = JSON.parse(await readFile(join(root, 'package.json')));
  const sources = webExportSources(exports);
  const main = exports['./web'].browser;
  const workerMain = exports['./web'].workerd;
  const browserSources = [...sources].filter(([target]) =>
    target.startsWith('./dist/web/'),
  );
  const workerSources = [...sources].filter(([target]) =>
    target.startsWith('./dist/worker/'),
  );
  const outfile = process.argv[2] ?? join(root, main);
  const bundleExports = await buildWeb({
    root,
    entryPoint: sources.get(main),
    outfile,
    compact: true,
  });
  if (!process.argv[2]) {
    const browserArrowTargets = new Set(
      Object.values(exports['./arrow']).filter((target) =>
        target.startsWith('./dist/web/'),
      ),
    );
    await Promise.all(browserSources
      .filter(([target]) => target !== main)
      .map(([target, source]) => {
        const output = join(root, target);
        return browserArrowTargets.has(target)
          ? buildWeb({
              root, entryPoint: source, outfile: output, arrowPeer: true,
            })
          : writeWebEntrypoint(root, outfile, source, output, bundleExports);
      }));

    const workerBundle = join(root, workerMain);
    const workerExports = await buildWeb({
      root,
      entryPoint: sources.get(workerMain),
      outfile: workerBundle,
      platform: 'neutral',
    });
    const workerArrowTargets = new Set(
      Object.values(exports['./arrow']).filter((target) =>
        target.startsWith('./dist/worker/'),
      ),
    );
    await Promise.all(workerSources
      .filter(([target]) => target !== workerMain)
      .map(([target, source]) => {
        const output = join(root, target);
        return workerArrowTargets.has(target)
          ? buildWeb({
              root,
              entryPoint: source,
              outfile: output,
              arrowPeer: true,
              platform: 'neutral',
            })
          : writeWebEntrypoint(
              root, workerBundle, source, output, workerExports,
            );
      }));
  }
}
