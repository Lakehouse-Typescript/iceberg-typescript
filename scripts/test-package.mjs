import assert from 'node:assert/strict';
import { execFileSync } from 'node:child_process';
import {
  copyFile,
  mkdir,
  mkdtemp,
  readFile,
  readdir,
  rm,
  stat,
  writeFile,
} from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { dirname, isAbsolute, join, normalize, resolve } from 'node:path';
import { fileURLToPath } from 'node:url';
import { gzipSync } from 'node:zlib';
import { build } from 'esbuild';
import {
  fullPackageSizeLimit, metadataPackageSizeLimit, packRelease,
  webBundleSizeLimit,
} from './pack-release.mjs';
import { webExportSources } from './package-web-exports.mjs';

const root = fileURLToPath(new URL('../', import.meta.url));
const npm = process.env.npm_execpath;
if (!npm) {
  throw new Error('Run npm run test:package');
}
const runtime = process.argv[2] ?? 'node';
if (runtime !== 'node' && runtime !== 'bun' && runtime !== 'deno') {
  throw new Error('Expected node, bun, or deno');
}

const workspace = await mkdtemp(join(tmpdir(), 'iceberg-package-'));
const consumer = join(workspace, 'consumer');
const metadataConsumer = join(workspace, 'metadata-consumer');
try {
  const { dependencies, devDependencies, peerDependencies, version } =
    JSON.parse(
      await readFile(join(root, 'package.json'), 'utf8'),
    );
  const packageExternals = [
    ...Object.keys(dependencies),
    ...Object.keys(peerDependencies),
  ];
  const archives = process.argv[3]
    ? resolve(process.argv[3])
    : join(workspace, 'packs');
  if (!process.argv[3]) {
    await packRelease({ workspace, destination: archives });
  }
  const run = (args, cwd = consumer) =>
    execFileSync(process.execPath, args, { cwd, stdio: 'inherit' });
  const install = (cwd, ...packages) => {
    if (runtime === 'bun') {
      execFileSync('bun', [
        'add', '--ignore-scripts', '--no-save', '--no-progress', ...packages,
      ], { cwd, stdio: 'inherit' });
    } else {
      run([
        npm, 'install', '--ignore-scripts', '--no-audit', '--no-fund',
        '--no-package-lock', ...packages,
      ], cwd);
    }
  };
  const compile = (filename, ...options) => run([
    join(root, 'node_modules/typescript/bin/tsc'),
    '--strict',
    '--module',
    'NodeNext',
    '--target',
    'ES2024',
    '--skipLibCheck',
    '--types',
    'node',
    '--typeRoots',
    join(root, 'node_modules/@types'),
    ...options, filename,
  ]);
  const runConsumer = (cwd, filename, {
    capture = false,
    denoPermissions = ['--allow-all'],
  } = {}) => {
    const args = {
      node: [],
      bun: ['--no-install'],
      deno: [
        'run', '--no-lock', '--node-modules-dir=manual', ...denoPermissions,
      ],
    };
    return execFileSync(
      runtime === 'node' ? process.execPath : runtime,
      [...args[runtime], filename],
      { cwd, encoding: 'utf8', stdio: capture ? 'pipe' : 'inherit' },
    );
  };
  for (const [cwd, name] of [
    [consumer, 'iceberg-typescript'],
    [metadataConsumer, 'iceberg-meta'],
  ]) {
    await mkdir(cwd);
    await writeFile(
      join(cwd, 'package.json'),
      '{"private":true,"type":"module"}\n',
    );
    const archive = join(archives, `${name}-${version}.tgz`);
    const { size } = await stat(archive);
    const budget = name === 'iceberg-typescript'
      ? fullPackageSizeLimit
      : metadataPackageSizeLimit;
    assert.ok(size <= budget, `${name} is ${size} bytes (budget ${budget})`);
    console.log(`${name} tarball is ${size} bytes`);
    install(cwd, archive);
  }
  for (const name of Object.keys(peerDependencies)) {
    await assert.rejects(
      stat(join(consumer, 'node_modules', name)), { code: 'ENOENT' },
    );
  }
  await writeFile(join(consumer, 'server.mts'),
    "import 'iceberg-typescript/server';\n");
  compile('server.mts', '--skipLibCheck', 'false', '--noEmit',
    '--noUncheckedSideEffectImports');
  if (runtime === 'node') {
    const cli = (command, args, input) => execFileSync(process.execPath, [
      npm, 'exec', '--offline', '--', command, ...args,
    ], { cwd: consumer, encoding: 'utf8', input });
    for (const command of ['iceberg', 'iceberg-ts', 'iceberg-typescript']) {
      assert.equal(cli(command, ['--version']).trim(), version, command);
      const name = process.platform === 'win32' ? 'iceberg' : command;
      assert.ok(cli(command, ['--help']).startsWith('Usage: ' + name + ' '));
    }
    const table = join(consumer, 'cli-table');
    cli('iceberg', ['create', table, '--input=-'], JSON.stringify({
      type: 'struct', 'schema-id': 0,
      fields: [{ id: 1, name: 'id', type: 'long', required: true }],
    }));
    cli('iceberg-ts', [
      'append', table, '--input=-', '--input-format', 'ndjson',
    ], '{"id":9007199254740993}\n');
    const rows = cli('iceberg-typescript', ['scan', table, '--json']);
    assert.deepEqual(JSON.parse(rows), [{ id: '9007199254740993' }]);
    await writeFile(join(consumer, 'tsx-smoke.mts'), `
      import assert from 'node:assert/strict';
      import { LocalTable } from 'iceberg-typescript/table';
      const table = await LocalTable.create('./tsx-table', {
        type: 'struct', 'schema-id': 0,
        fields: [{ id: 1, name: 'id', type: 'int', required: true }],
      });
      const written = await table.append([{ id: 42 }]);
      assert.deepEqual(await Array.fromAsync(written.scan()), [{ id: 42 }]);
    `);
    run([join(root, 'node_modules/tsx/dist/cli.mjs'), 'tsx-smoke.mts']);
  }
  const installed = join(consumer, 'node_modules/iceberg-typescript');
  const readme = await readFile(join(installed, 'README.md'), 'utf8');
  const quickstart = readme.match(
    /^## Quickstart\r?\n[\s\S]*?^```js\r?\n([\s\S]+?)^```$/m,
  )?.[1];
  assert.ok(quickstart, 'Missing JavaScript example in the README quickstart');
  await writeFile(join(consumer, 'example.mjs'), quickstart);
  const exampleOutput = runConsumer(consumer, 'example.mjs', {
    capture: true,
    denoPermissions: [
      `--allow-read=${consumer},${tmpdir()}`,
      `--allow-write=${consumer},${tmpdir()}`,
      '--allow-env=TMP,TMPDIR,TEMP',
    ],
  });
  assert.equal(
    exampleOutput.trim(),
    'purchase via web\npage_view via mobile',
    'README quickstart output',
  );

  const { exports } = JSON.parse(
    await readFile(join(installed, 'package.json')),
  );
  assert.equal(Object.hasOwn(exports, './sql'), false);
  for (const [subpath, entry] of Object.entries(exports)) {
    const targets = typeof entry === 'string' ? [entry] : Object.values(entry);
    for (const target of new Set(targets)) {
      if (target !== null) {
        const file = await stat(join(installed, target), {
          throwIfNoEntry: false,
        });
        assert.ok(file?.isFile(), `Missing export ${subpath} at ${target}`);
      }
    }
  }
  const installedFiles = await readdir(installed, { recursive: true });
  const webFiles = installedFiles.filter((path) =>
    /^(?:dist\/web\/|dist\/worker\/)/.test(path.replaceAll('\\', '/')) &&
    path.endsWith('.js'),
  ).map(normalize);
  assert.deepEqual(
    webFiles.sort(),
    [...webExportSources(exports).keys()].map(normalize).sort(),
    'Installed browser and Worker JavaScript must match package exports',
  );
  assert.ok(
    installedFiles.every(
      (path) => !path.endsWith('.node'),
    ),
    'The installed package must exclude native binaries',
  );
  if (runtime === 'node') {
    const maps = installedFiles.filter((path) => path.endsWith('.js.map'));
    assert.ok(maps.length, 'The installed package must include source maps');
    const chunks = installedFiles.filter((path) =>
      /^dist\/node-chunks\/part-[^/]+\.js$/u.test(
        normalize(path).replaceAll('\\', '/'),
      ),
    );
    const nodeCode = await Promise.all(chunks.map((path) =>
      readFile(join(installed, path), 'utf8'),
    ));
    assert.ok(nodeCode.some((code) => code.split('\n').length > 100),
      'Node chunks must retain readable line breaks');
    for (const path of maps) {
      const map = JSON.parse(await readFile(join(installed, path), 'utf8'));
      assert.ok(map.sourcesContent?.length === map.sources.length,
        `Missing source content in ${path}`);
      assert.ok(map.sources.every((source) => !isAbsolute(source)),
        `Absolute source path in ${path}`);
    }
    await writeFile(join(consumer, 'stack.mjs'), `
      import { TableScan } from 'iceberg-typescript/scan';
      try {
        TableScan.prototype.useSnapshot.call({}, undefined);
      } catch (error) {
        console.log(error.stack);
      }
    `);
    const stack = execFileSync(process.execPath, [
      '--enable-source-maps', 'stack.mjs',
    ], { cwd: consumer, encoding: 'utf8' });
    assert.match(stack, /src[\\/]scan[\\/]builder\.ts:\d+:\d+/u);
  }
  const webBundle = join(installed, exports['./web'].default);
  const web = gzipSync(await readFile(webBundle), {
    level: 9,
  }).length;
  assert.ok(
    web <= webBundleSizeLimit,
    `Installed web bundle is ${web} gzip bytes (budget ${webBundleSizeLimit})`,
  );
  assert.doesNotMatch(
    await readFile(webBundle + '.LICENSE.txt', 'utf8'),
    /^arrow-typescript@/m,
  );
  console.log(`Web bundle is ${web} gzip bytes`);
  for (const [platform, conditions] of [
    ['browser', []],
    ['neutral', ['workerd']],
    ['neutral', ['worker']],
  ]) {
    const bundle = (contents) => build({
      absWorkingDir: consumer,
      stdin: { contents, resolveDir: consumer },
      bundle: true,
      format: 'esm',
      platform,
      conditions,
      write: false,
      metafile: true,
      logLevel: 'silent',
    });
    const { metafile } = await bundle([
      "export { RestCatalog } from 'iceberg-typescript';",
      'export { RestOAuth2Error, applyTableCommit, ' +
        "validateTableCommitRequirements } from 'iceberg-typescript/rest';",
    ].join('\n'));
    const source = 'node_modules/iceberg-typescript/';
    const condition = conditions[0] ?? platform;
    for (const target of [
      exports['.'][condition],
      exports['./rest'][condition],
      exports['./web'][condition],
    ]) {
      assert.ok(source + target.slice(2) in metafile.inputs);
    }
    for (const storage of ['azure', 'gcs']) {
      const entry = 'iceberg-typescript/' + storage;
      await assert.rejects(
        bundle(`export * from '${entry}';`),
        new RegExp(`Could not resolve "${entry}"`),
      );
    }
  }
  await copyFile(
    new URL('../test/package/consumer.mts', import.meta.url),
    join(consumer, 'consumer.mts'),
  );
  await copyFile(
    new URL('../test/package/subpath-loads.mjs', import.meta.url),
    join(consumer, 'subpath-loads.mjs'),
  );
  for (const entry of [
    'zstd',
    'metadata',
    'manifests',
    'avro',
    'orc',
    'parquet',
    's3',
    'gcs',
    'azure',
    'maintenance',
    'maintenance/distributed',
    'write-avro',
    'root',
    'rest',
    'unity-catalog',
    'catalog-sql',
    'table',
    'scan-avro',
    'write-orc',
    'scan-orc',
    'write-parquet',
    'scan-parquet',
    'write-preview',
    'scan-preview',
    'write-native',
    'scan-native',
  ]) {
    run(['subpath-loads.mjs', entry]);
  }
  const bundle = await build({
    absWorkingDir: consumer,
    stdin: {
      contents: 'export { parseMetadata } from "iceberg-typescript/metadata";',
      resolveDir: consumer,
    },
    bundle: true,
    minify: true,
    write: false,
    platform: 'node',
    format: 'esm',
    target: 'node22',
    external: packageExternals,
    legalComments: 'none',
  });
  const bytes = bundle.outputFiles[0].contents.byteLength;
  assert.ok(
    bytes <= 48_000,
    `Metadata bundle is ${bytes} bytes (budget 48,000)`,
  );
  console.log(`Metadata bundle is ${bytes} bytes`);
  const exceeded = [];
  for (const [path, name, budget] of [
    ['table', 'IcebergTable', 370_000],
    ['rest', 'RestCatalog', 450_000],
    ['catalog-sql', 'SQLiteCatalog', 290_000],
    ['maintenance', 'planSnapshotExpiration', 9_600],
    ['maintenance/distributed', 'commitDistributedCompaction', 12_000],
    ['parquet', 'decodeParquetFileRows', 315_000],
  ]) {
    const { metafile } = await build({
      absWorkingDir: consumer,
      stdin: {
        contents: `export { ${name} } from "iceberg-typescript/${path}";`,
        resolveDir: consumer,
      },
      bundle: true,
      minify: true,
      write: false,
      platform: 'node',
      format: 'esm',
      target: 'node22',
      external: packageExternals,
      legalComments: 'none',
      splitting: true,
      metafile: true,
      outdir: 'bundle',
    });
    const initial = new Set(['bundle/stdin.js']);
    let bytes = 0;
    for (const file of initial) {
      const output = metafile.outputs[file];
      bytes += output.bytes;
      for (const dependency of output.imports) {
        if (!dependency.external && dependency.kind === 'import-statement') {
          initial.add(
            metafile.outputs[dependency.path]
              ? dependency.path
              : normalize(join(dirname(file), dependency.path)),
          );
        }
      }
    }
    const size = `/${path} startup bundle is ${bytes} bytes (budget ${budget})`;
    if (bytes > budget) {
      exceeded.push(size);
    }
    console.log(size);
  }
  compile('consumer.mts', '--declaration');
  runConsumer(consumer, 'consumer.mjs');
  assert.throws(() => execFileSync(process.execPath, [
    join(installed, 'dist/cli.js'), 'arrow', 'parquet',
  ], { cwd: consumer, stdio: 'pipe' }), /npm install arrow-typescript/);

  const lock = JSON.parse(await readFile(join(root, 'package-lock.json')));
  const arrow = lock.packages['node_modules/arrow-typescript'];
  install(
    consumer,
    join(archives, `iceberg-typescript-${version}.tgz`),
    arrow.resolved.startsWith('file:')
      ? resolve(root, arrow.resolved.slice(5))
      : `arrow-typescript@${devDependencies['arrow-typescript']}`,
    `@aws-sdk/client-s3@${devDependencies['@aws-sdk/client-s3']}`,
  );
  for (const entry of ['arrow-parquet', 'ipc-parquet']) {
    run(['subpath-loads.mjs', entry]);
  }
  await copyFile(
    new URL('../test/package/features.mts', import.meta.url),
    join(consumer, 'features.mts'),
  );
  compile('features.mts', '--declaration');
  runConsumer(consumer, 'features.mjs');
  if (runtime === 'bun') {
    const guide = await readFile(join(installed, 'docs/bun.md'), 'utf8');
    const quickstart = guide.match(/^```ts\n([\s\S]+?)^```$/m)?.[1];
    assert.ok(quickstart, 'Missing TypeScript example in the Bun quickstart');
    const filename = 'sqlite-roundtrip.mts';
    const tableDirectory = join(workspace, 'sqlite-roundtrip');
    await writeFile(join(consumer, filename), quickstart);
    const first = '9007199254740993';
    const second = '-9223372036854775808';
    for (const [engine, command, args, expected] of [
      ['bun', 'seed', [], [first]],
      ['node', 'scan', [], [first]],
      ['node', 'append', [second], [second, first]],
      ['bun', 'scan', [], [second, first]],
    ]) {
      const executable = engine === 'bun' ? 'bun' : process.execPath;
      const flags = engine === 'bun' ? ['--no-install'] : [];
      const output = execFileSync(executable, [
        ...flags, filename, command, tableDirectory, ...args,
      ], { cwd: consumer, encoding: 'utf8' });
      assert.deepEqual(JSON.parse(output), expected, engine + ' ' + command);
    }
    console.log('Bun and Node.js shared SQLite round trip passed');

    const directory = join(workspace, 'standalone');
    await mkdir(directory);
    const source = join(consumer, 'standalone.mjs');
    const executable = join(directory, 'iceberg-smoke');
    await writeFile(source, [
      "import assert from 'node:assert/strict';",
      "import { encodePuffin, openPuffin } from 'iceberg-typescript/puffin';",
      "const { bytes } = encodePuffin([]);",
      "const file = await openPuffin({",
      "  size: bytes.length,",
      "  read: async (offset, length) =>",
      "    bytes.subarray(offset, offset + length),",
      "});",
      "assert.equal(file.properties['created-by'], " +
        JSON.stringify('iceberg-typescript version ' + version) + ");",
      "",
    ].join('\n'));
    execFileSync(
      'bun',
      ['build', '--compile', source, '--outfile', executable],
      { cwd: consumer, stdio: 'inherit' },
    );
    execFileSync(executable, [], { cwd: directory, stdio: 'inherit' });
  }

  const metadataModules = join(metadataConsumer, 'node_modules');
  assert.deepEqual(
    (await readdir(metadataModules)).filter((name) => !name.startsWith('.')),
    ['iceberg-meta'],
  );
  const metadataNode = join(metadataModules, 'iceberg-meta/dist/index.js');
  const metadataCode = await readFile(metadataNode, 'utf8');
  assert.ok(metadataCode.split('\n').length > 100,
    'Metadata Node output must be readable');
  assert.match(metadataCode, /sourceMappingURL=index\.js\.map/u);
  const metadataMap = JSON.parse(await readFile(metadataNode + '.map', 'utf8'));
  assert.ok(metadataMap.sources.every((source) =>
    source.startsWith('../src/'),
  ));
  const metadataBrowser = join(metadataModules, 'iceberg-meta/dist/browser.js');
  const metadataNotices = await readFile(
    metadataBrowser + '.LICENSE.txt', 'utf8',
  );
  assert.match(metadataNotices, /^pako@/m);
  assert.doesNotMatch(metadataNotices, /^deep-eql@/m);
  assert.match(
    await readFile(metadataBrowser, 'utf8'), /See browser\.js\.LICENSE\.txt/,
  );
  await copyFile(
    new URL('../test/package/metadata-consumer.mts', import.meta.url),
    join(metadataConsumer, 'metadata.mts'),
  );
  run(
    [
      join(root, 'node_modules/typescript/bin/tsc'),
      '--strict',
      '--module',
      'NodeNext',
      '--target',
      'ES2024',
      'metadata.mts',
    ],
    metadataConsumer,
  );
  runConsumer(metadataConsumer, 'metadata.mjs');
  const browser = await build({
    absWorkingDir: metadataConsumer,
    entryPoints: ['metadata.mts'],
    outfile: 'metadata-browser.mjs',
    platform: 'browser',
    bundle: true,
    format: 'esm',
    target: 'es2024',
    metafile: true,
  });
  assert.ok(
    Object.keys(browser.metafile.inputs).some((path) =>
      path.endsWith('iceberg-meta/dist/browser.js'),
    ),
    'The consumer bundler must resolve the browser metadata entry point',
  );
  run(['metadata-browser.mjs'], metadataConsumer);
  assert.deepEqual(exceeded, [], 'Startup bundle budgets exceeded');
} finally {
  await rm(workspace, { recursive: true, force: true });
}
