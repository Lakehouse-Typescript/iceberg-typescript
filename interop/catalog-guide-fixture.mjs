import assert from 'node:assert/strict';
import { execFile } from 'node:child_process';
import { mkdtemp, readFile, rm, writeFile } from 'node:fs/promises';
import { createRequire } from 'node:module';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { fileURLToPath, pathToFileURL } from 'node:url';
import { promisify } from 'node:util';

const run = promisify(execFile);
const root = fileURLToPath(new URL('../', import.meta.url));

export async function catalogConsumer(
  guideName = 'rest-catalogs.md', extraPackages = [],
) {
  const archive = process.env.ICEBERG_CATALOG_ARCHIVE;
  const directory = archive
    ? await mkdtemp(join(tmpdir(), 'iceberg-catalog-guides-'))
    : root;
  const close = async () => {
    if (archive) {
      await rm(directory, { recursive: true, force: true });
    }
  };
  try {
    const manifest = join(directory, 'package.json');
    if (archive) {
      const { devDependencies } = JSON.parse(
        await readFile(join(root, 'package.json'), 'utf8'),
      );
      const packages = extraPackages.map((name) =>
        devDependencies[name] ? `${name}@${devDependencies[name]}` : name,
      );
      await writeFile(manifest, '{"private":true,"type":"module"}\n');
      await run(process.execPath, [
        process.env.npm_execpath, 'install', '--ignore-scripts', '--no-audit',
        '--no-fund', '--no-package-lock', '--prefer-offline', archive,
        ...packages,
      ], { cwd: directory });
    }
    const resolve = createRequire(manifest).resolve;
    const loadEntry = (name) => import(pathToFileURL(resolve(name)));
    const [core, rest, guide] = await Promise.all([
      loadEntry('iceberg-typescript'),
      loadEntry('iceberg-typescript/rest'),
      readFile(join(archive
        ? join(directory, 'node_modules', 'iceberg-typescript')
        : directory, 'docs', guideName), 'utf8'),
    ]);
    const sections = guide.split(/^#{2,3} /m);
    const code = (heading, language = 'js') => {
      const text = sections.find((section) =>
        section.startsWith(heading + '\n'),
      );
      const start = '\x60\x60\x60' + language + '\n';
      const example = text?.split(start)[1]?.split('\n\x60\x60\x60')[0];
      assert.ok(
        example, 'Expected a ' + language + ' example under ' + heading,
      );
      return example;
    };
    async function runProgram(program, args, env = {}) {
      const { stdout } = await run(process.execPath, [
        '--input-type=module', '--eval', program,
        '--', 'example.mjs', ...args,
      ], {
        cwd: directory,
        timeout: 30_000,
        env: {
          ...process.env,
          ...env,
        },
      });
      return stdout;
    }
    async function runGuide(heading, id, options = {}) {
      const program = [
        options.beforeConnect,
        sections.some((section) => section.startsWith('Start your script\n'))
          ? code('Start your script')
          : undefined,
        code(heading),
        options.afterConnect,
        code('List and scan'),
      ].join('\n');
      return runProgram(program, [id.name, ...id.namespace], options.env);
    }
    async function verifyGuide(heading, fixture, id, expected) {
      const { endpoint, warehouse, token, oauth2, headers, s3 } = fixture;
      const stdout = await runGuide(heading, id, { env: {
        ICEBERG_CATALOG_URL: endpoint,
        ICEBERG_WAREHOUSE: warehouse ?? '',
        ICEBERG_TOKEN: token ?? '',
        ICEBERG_OAUTH_TOKEN_URL: oauth2?.tokenUrl ?? '',
        ICEBERG_CLIENT_ID: oauth2?.clientId ?? '',
        ICEBERG_CLIENT_SECRET: oauth2?.clientSecret ?? '',
        ICEBERG_OAUTH_SCOPE: oauth2?.scope ?? '',
        POLARIS_REALM: headers?.['Polaris-Realm'] ?? '',
        ICEBERG_S3_ENDPOINT: s3.endpoint,
        ICEBERG_S3_REGION: s3.region,
        ICEBERG_S3_PATH_STYLE: String(s3.pathStyle),
      } });
      assert.ok(stdout.includes('Table: ' + id.name), stdout);
      assert.ok(stdout.includes('Iceberg version: 2'), stdout);
      assert.ok(stdout.includes(String(expected) + 'n'), stdout);
    }
    return {
      ...core, ...rest, loadEntry, code, runProgram, runGuide, verifyGuide,
      close,
    };
  } catch (error) {
    await close();
    throw error;
  }
}
