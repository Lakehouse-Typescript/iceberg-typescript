import { execFileSync } from 'node:child_process';
import { lstatSync, readFileSync } from 'node:fs';
import { join } from 'node:path';
import { fileURLToPath } from 'node:url';
import ts from 'typescript';

const maxLength = 80;
const verbatim = new Set([
  'package-lock.json', 'benchmarks/go/go.sum', 'benchmarks/rust/Cargo.lock',
  '.github/iceberg-java-1.12.0-rest-scan-lineage.patch',
]);
const root = fileURLToPath(new URL('../', import.meta.url));
const decoder = new TextDecoder('utf-8', { fatal: true });
const { ignorePatterns } = JSON.parse(
  readFileSync(join(root, '.oxlintrc.json'), 'utf8'),
);
const gitArgs = [
  'ls-files',
  '--cached',
  '--others',
  '--exclude-standard',
  '-z',
  '--',
  '.',
  ...ignorePatterns.map((pattern) => `:(exclude,glob)${pattern}`),
];
const names = execFileSync('git', gitArgs, { cwd: root, encoding: 'utf8' });
const files = [...new Set(names.split('\0').filter(Boolean))].sort();

function readText(path) {
  const info = lstatSync(path, { throwIfNoEntry: false });
  if (!info?.isFile()) {
    return undefined;
  }

  const bytes = readFileSync(path);
  if (bytes.includes(0)) {
    return undefined;
  }

  try {
    return decoder.decode(bytes);
  } catch (error) {
    if (!(error instanceof TypeError)) {
      throw error;
    }
    return undefined;
  }
}

function testTitles(name, text) {
  const spans = new Map();
  if (!/^(?:test|interop)\/.*\.[cm]?[jt]s$/u.test(name)) {
    return spans;
  }
  const source = ts.createSourceFile(name, text, ts.ScriptTarget.Latest, true);
  const runner =
    /^(?:test|it|describe|suite|t\.test)(?:\.(?:skip|todo|only))?$/u;
  function visit(node) {
    if (ts.isCallExpression(node) && runner.test(node.expression.getText())) {
      const [title] = node.arguments;
      if (title && ts.isStringLiteralLike(title)) {
        const start = source.getLineAndCharacterOfPosition(title.getStart());
        const end = source.getLineAndCharacterOfPosition(title.getEnd());
        if (start.line === end.line) {
          const titles = spans.get(start.line) ?? [];
          titles.push([start.character + 1, end.character - 1]);
          spans.set(start.line, titles);
        }
      }
    }
    ts.forEachChild(node, visit);
  }
  visit(source);
  return spans;
}

function withoutTitles(line, titles = []) {
  for (const [start, end] of titles.toReversed()) {
    line = line.slice(0, start) + line.slice(end);
  }
  return line;
}

function checkFile(name) {
  const text = readText(join(root, name));
  if (text === undefined) {
    return;
  }

  const lines = text.split(/\r?\n/u);
  let titles;
  for (const [index, line] of lines.entries()) {
    const length = Array.from(line).length;
    if (length > maxLength) {
      titles ??= testTitles(name, text);
      const code = withoutTitles(line, titles.get(index));
      if (Array.from(code).length <= maxLength) {
        continue;
      }
      console.error(
        `${name}:${index + 1}: ${length} characters (maximum ${maxLength})`,
      );
      process.exitCode = 1;
    }
  }
}

for (const name of files) {
  if (!verbatim.has(name)) {
    checkFile(name);
  }
}
