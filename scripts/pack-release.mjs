import assert from 'node:assert/strict';
import { execFileSync } from 'node:child_process';
import {
  copyFile,
  cp,
  mkdir,
  mkdtemp,
  readFile,
  rm,
  symlink,
  writeFile,
} from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { basename, dirname, join, relative, resolve, sep } from 'node:path';
import { fileURLToPath } from 'node:url';
import { gzipSync } from 'node:zlib';
import { build } from 'esbuild';
import { rollup } from 'rollup';
import { dts } from 'rollup-plugin-dts';
import { buildWeb } from './build-web.mjs';
import { writeReleaseChecksums } from './release-checksums.mjs';

const root = fileURLToPath(new URL('../', import.meta.url));
const metadataName = 'iceberg-meta';
const metadataEntry = 'src/entrypoints/metadata.ts';

// Browser and Worker targets ship separate platform-specific bundles.
// The package includes source maps with embedded TypeScript sources.
export const fullPackageSizeLimit = 8_000_000;
// The Node bundle includes readable output and a linked source map.
export const metadataPackageSizeLimit = 115_000;
export const webBundleSizeLimit = 800_000;

function npmPack(source, destination) {
  const npm = process.env.npm_execpath;
  if (!npm) {
    throw new Error('Run this script through npm');
  }
  const pack = execFileSync(
    process.execPath,
    [npm, 'pack', '--json', '--pack-destination', destination],
    { cwd: source, encoding: 'utf8', stdio: ['ignore', 'pipe', 'inherit'] },
  );
  const [archive] = JSON.parse(pack);
  assert.equal(
    typeof archive?.filename,
    'string',
    'npm did not report a package archive',
  );
  return archive;
}

async function buildMetadata(
  source,
  destination,
  { name, version, license, engines },
) {
  await mkdir(join(destination, 'dist'), { recursive: true });
  const guide = await readFile(
    join(source, 'docs/metadata-package.md'), 'utf8',
  );
  const readme = guide
    .replaceAll(`${name}/metadata`, metadataName)
    .replaceAll('`' + name + '`', '`' + metadataName + '`')
    .replaceAll(`npm install ${name}`, `npm install ${metadataName}`);
  const types = './dist/index.d.ts';
  const manifest = {
    name: metadataName,
    version,
    description: 'Validate and inspect Apache Iceberg table metadata',
    license,
    type: 'module',
    engines,
    types,
    exports: {
      '.': { types, browser: './dist/browser.js', default: './dist/index.js' },
    },
    files: ['dist'],
  };
  await Promise.all([
    writeFile(
      join(destination, 'package.json'),
      JSON.stringify(manifest, null, 2) + '\n',
    ),
    copyFile(join(source, 'LICENSE'), join(destination, 'LICENSE')),
    writeFile(join(destination, 'README.md'), readme),
  ]);

  const result = await build({
    absWorkingDir: source,
    entryPoints: [metadataEntry],
    outfile: join(destination, 'dist/index.js'),
    bundle: true,
    minifySyntax: true,
    platform: 'node',
    format: 'esm',
    target: 'node22',
    sourcemap: 'linked',
    sourcesContent: false,
    metafile: true,
    write: false,
  });
  const output = Object.entries(result.metafile.outputs)
    .find(([path]) => basename(path) === 'index.js')?.[1];
  assert.ok(output, 'The server metadata bundle must be present');
  assert.ok(
    output.imports.every(
      (imported) => imported.external && imported.path.startsWith('node:'),
    ),
    'The server metadata package must use only Node built-ins',
  );
  assert.ok(
    Object.keys(result.metafile.inputs).every(
      (path) => !/(?:^|\/)node_modules\//.test(path),
    ),
    'Unexpected bundled dependency in the server metadata entry point',
  );
  const server = result.outputFiles.find((file) =>
    basename(file.path) === 'index.js',
  );
  const sourceMap = result.outputFiles.find((file) =>
    basename(file.path) === 'index.js.map',
  );
  assert.ok(server && sourceMap, 'The server bundle needs a source map');
  const map = JSON.parse(sourceMap.text);
  map.sources = map.sources.map((path) => {
    const local = relative(source, resolve(dirname(server.path), path));
    assert.ok(
      local !== '..' && !local.startsWith('..' + sep),
      'Unexpected metadata source path',
    );
    return '../' + local.split(sep).join('/');
  });
  await Promise.all([
    writeFile(server.path, server.contents),
    writeFile(sourceMap.path, JSON.stringify(map)),
  ]);

  const bundle = await rollup({
    input: join(source, metadataEntry),
    plugins: [dts({ tsconfig: join(source, 'tsconfig.json') })],
  });
  try {
    const {
      output: [declaration],
    } = await bundle.write({ file: join(destination, types), format: 'es' });
    assert.deepEqual(
      [...declaration.imports, ...declaration.dynamicImports],
      [],
      'The metadata declarations must be self-contained',
    );
  } finally {
    await bundle.close();
  }

  await buildWeb({
    root: source,
    entryPoint: metadataEntry,
    outfile: join(destination, 'dist/browser.js'),
    gzipOnly: true,
  });
}

function packSourceMaps(source, workspace, destination, version) {
  const tsc = join(root, 'node_modules/typescript/bin/tsc');
  const outDir = join(workspace, 'source-maps');
  execFileSync(
    process.execPath,
    [
      tsc,
      '-p',
      join(source, 'tsconfig.json'),
      '--outDir',
      join(outDir, 'dist'),
      '--sourceMap',
      'true',
      '--inlineSources',
      'true',
      '--declaration',
      'false',
    ],
    { stdio: 'inherit' },
  );
  const filename = `iceberg-typescript-${version}-source-maps.tar.gz`;
  execFileSync(
    'tar',
    ['-czf', join(destination, filename), '-C', outDir, 'dist'],
    { stdio: 'inherit' },
  );
  return filename;
}

export async function packRelease({
  workspace,
  destination,
  sourceMaps = false,
}) {
  const source = join(workspace, 'source');
  const metadataSource = join(workspace, 'metadata');
  const archives = join(workspace, 'archives');
  await Promise.all([mkdir(source), mkdir(archives)]);
  await Promise.all([
    ...[
      'src',
      'scripts',
      'docs',
      'README.md',
      'FEATURES.md',
      'GUIDE.md',
      'LICENSE',
      'THIRD_PARTY_NOTICES',
      'package.json',
      'tsconfig.json',
    ].map((file) =>
      cp(join(root, file), join(source, file), { recursive: true }),
    ),
    symlink(
      join(root, 'node_modules'),
      join(source, 'node_modules'),
      'junction',
    ),
  ]);
  const info = JSON.parse(await readFile(join(source, 'package.json'), 'utf8'));
  const full = npmPack(source, archives);
  assert.ok(
    full.size <= fullPackageSizeLimit,
    `Full package is ${full.size} bytes (budget ${fullPackageSizeLimit})`,
  );
  assert.ok(
    full.files.every(
      ({ path }) => !path.endsWith('.node'),
    ),
    'The full package must exclude native binaries',
  );
  assert.ok(full.files.some(({ path }) => path.endsWith('.js.map')),
    'The full package must include source maps');
  const webBundle = join(source, info.exports['./web'].default);
  const webSize = gzipSync(await readFile(webBundle), { level: 9 }).length;
  assert.ok(
    webSize <= webBundleSizeLimit,
    `Web bundle is ${webSize} gzip bytes (budget ${webBundleSizeLimit})`,
  );

  await buildMetadata(source, metadataSource, info);
  const metadata = npmPack(metadataSource, archives);
  assert.ok(
    metadata.size <= metadataPackageSizeLimit,
    `Metadata package is ${metadata.size} bytes ` +
      `(budget ${metadataPackageSizeLimit})`,
  );
  const filenames = [full.filename, metadata.filename];
  if (sourceMaps) {
    filenames.push(packSourceMaps(source, workspace, archives, info.version));
    filenames.push(await writeReleaseChecksums(archives));
  }
  await mkdir(destination, { recursive: true });
  for (const filename of filenames) {
    await copyFile(join(archives, filename), join(destination, filename));
  }
  return { full, metadata, webSize, filenames };
}

if (
  process.argv[1] &&
  resolve(process.argv[1]) === fileURLToPath(import.meta.url)
) {
  const workspace = await mkdtemp(join(tmpdir(), 'iceberg-release-'));
  const destination = resolve(process.argv[2] ?? 'release');
  try {
    const { full, metadata, webSize, filenames } = await packRelease({
      workspace,
      destination,
      sourceMaps: true,
    });
    console.log(
      `Full package ${full.size} bytes, metadata package ${metadata
        .size} bytes, web bundle ${webSize} gzip bytes`,
    );
    for (const filename of filenames) {
      console.log(join(destination, filename));
    }
  } finally {
    await rm(workspace, { recursive: true, force: true });
  }
}
