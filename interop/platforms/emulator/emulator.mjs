// Compiles and starts PlatformEmulator.java, the Iceberg Java REST catalog and
// engine that stand in for cloud catalogs and query engines.
import { execFile, spawn } from 'node:child_process';
import { existsSync, readFileSync } from 'node:fs';
import { delimiter, join } from 'node:path';
import { fileURLToPath } from 'node:url';
import { promisify } from 'node:util';

const run = promisify(execFile);
const interop = fileURLToPath(new URL('../../', import.meta.url));
const classpathFile = join(interop, 'target/classpath.txt');

export const jdk = (tool) =>
  process.env.JAVA_HOME ? join(process.env.JAVA_HOME, 'bin', tool) : tool;

/** Why the emulator cannot run here, or false when it can. */
export const emulatorUnavailable =
  !existsSync(classpathFile) &&
  'Build interop/target/classpath.txt with Maven to run emulated scenarios';

/** Compiles the emulator into `directory` and returns its classpath. */
export async function compileEmulator(directory) {
  const dependencies = readFileSync(classpathFile, 'utf8').trim();
  await run(jdk('javac'), [
    '-nowarn',
    '-cp',
    dependencies,
    '-d',
    directory,
    join(interop, 'platforms/emulator/PlatformEmulator.java'),
  ]);
  return directory + delimiter + dependencies;
}

/** Starts the REST catalog and resolves with its process and base URL. */
export function startEmulator(classpath, settings) {
  return new Promise((resolve, reject) => {
    const child = spawn(
      jdk('java'),
      [
        '-cp',
        classpath,
        'PlatformEmulator',
        'serve',
        JSON.stringify(settings),
      ],
      { stdio: ['ignore', 'pipe', 'pipe'] },
    );
    let stderr = '';
    const timer = setTimeout(() => {
      child.kill();
      reject(new Error('The REST emulator did not start: ' + stderr));
    }, 60_000);
    child.stderr.on('data', (chunk) => {
      stderr = (stderr + chunk).slice(-4000);
    });
    child.stdout.on('data', (chunk) => {
      const match = /ready (\d+)/.exec(String(chunk));
      if (match) {
        clearTimeout(timer);
        resolve({ child, uri: 'http://127.0.0.1:' + match[1] });
      }
    });
    child.on('exit', (code) => {
      clearTimeout(timer);
      reject(new Error(`The REST emulator exited with ${code}: ${stderr}`));
    });
  });
}

/** Runs one Iceberg Java engine command and returns its JSON output. */
export async function runEngine(classpath, command, input) {
  const payload = JSON.stringify(input, (_, value) =>
    typeof value === 'bigint' ? String(value) : value,
  );
  const { stdout } = await run(
    jdk('java'),
    ['-cp', classpath, 'PlatformEmulator', command, payload],
    { maxBuffer: 256 * 1024 * 1024, timeout: 300_000 },
  );
  return JSON.parse(stdout.trim().split('\n').at(-1));
}
