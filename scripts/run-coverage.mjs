import { spawn } from 'node:child_process';
import { fileURLToPath } from 'node:url';

const root = fileURLToPath(new URL('../', import.meta.url));
const c8 = fileURLToPath(
  new URL('../node_modules/c8/bin/c8.js', import.meta.url),
);
const config = fileURLToPath(new URL('./coverage.json', import.meta.url));
const tests = fileURLToPath(new URL('./run-unit-tests.mjs', import.meta.url));
const child = spawn(process.execPath, [
  c8,
  '--config',
  config,
  process.execPath,
  tests,
  '--concurrency=1',
], { cwd: root, stdio: 'inherit' });

child.once('error', (error) => {
  console.error(error);
  process.exitCode = 1;
});
child.once('exit', (code) => {
  process.exitCode = code ?? 1;
});
