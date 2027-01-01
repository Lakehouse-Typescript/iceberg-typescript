#!/usr/bin/env node
import process, { argv, stderr, stdout } from 'node:process';
import packageMetadata from '#package-metadata' with { type: 'json' };
import { hasErrorCode } from './errors.js';
import {
  invalid,
  isBooleanOption,
  parseCommand,
} from './cli/arguments.js';
import { catalogCommands } from './cli/catalog.js';
import { Connection } from './cli/connection.js';
import type { Commands } from './cli/context.js';
import { Output } from './cli/output.js';
import { maintenanceCommands } from './cli/maintenance.js';
import { readCommands } from './cli/read.js';
import { transactionCommands } from './cli/transaction.js';
import { writeCommands } from './cli/write.js';

const commands: Commands = {
  ...readCommands,
  ...writeCommands,
  ...catalogCommands,
  ...maintenanceCommands,
  ...transactionCommands,
};
const invokedName = argv[1]?.split(/[\\/]/).pop();
const executable =
  invokedName === 'iceberg-ts' || invokedName === 'iceberg-typescript'
    ? invokedName
    : 'iceberg';
const optionValues: Readonly<Record<string, string>> = {
  'as-of': 'TIME',
  branch: 'NAME',
  columns: 'NAME,...',
  'field-ids': 'ID,...',
  'format-version': '1|2|3|4',
  format: 'avro|orc|parquet',
  from: 'SNAPSHOT|TAG',
  input: 'FILE',
  'input-format': 'json|ndjson',
  'identifier-columns': 'NAME,...',
  limit: 'N',
  location: 'URI',
  'max-ref-age-ms': 'MILLISECONDS',
  'max-snapshot-age-ms': 'MILLISECONDS',
  mode: 'logical|file',
  'min-snapshots-to-keep': 'N',
  names: 'NAME,...',
  'older-than': 'TIME',
  options: 'FILE',
  'options-module': 'FILE',
  output: 'text|json|ndjson',
  planning: 'client|server',
  properties: 'NAME,...',
  ref: 'NAME',
  'retain-last': 'N',
  snapshot: 'ID',
  'table-location': 'URI',
  to: 'SNAPSHOT|TAG',
  type: 'branch|tag',
  'trusted-location': 'PATH|URI',
  where: 'JSON',
};
const optionDefaults: Readonly<Record<string, string>> = {
  'format-version': '2',
  'input-format': 'json',
  type: 'branch',
};
const optionNotes: Readonly<Record<string, string>> = {
  'format-version': 'v4 is a draft',
};

function optionHelp(name: string): string {
  const value = optionValues[name];
  const usage = isBooleanOption(name)
    ? `--${name}`
    : `--${name} <${value || 'value'}>`;
  const defaultValue = optionDefaults[name];
  const note = optionNotes[name];
  return `  ${usage}${defaultValue ? ` (default: ${defaultValue})` : ''}${
    note ? ` (${note})` : ''
  }`;
}

function help(name?: string): string {
  if (name) {
    const command = Object.hasOwn(commands, name)
      ? commands[name]
      : undefined;
    if (!command) {
      invalid(`Unknown command ${name}. Run ${executable} --help for usage.`);
    }
    return [
      `${executable} ${name} ${command.usage}`,
      '',
      command.description,
      ...(command.options?.length
        ? [
            '',
            'Command options',
            ...command.options.map(optionHelp),
            ...(command.options.includes('options')
              ? [optionHelp('options-module')]
              : []),
          ]
        : []),
      '',
      `Run ${executable} --help for connection and output options.`,
      '',
    ].join('\n');
  }
  return [
    `Usage: ${executable} COMMAND [ARGUMENTS] [OPTIONS]`,
    '',
    'Targets are local tables, metadata JSON paths, or catalog identifiers.',
    '  --rest URI                 Connect to an Iceberg REST catalog',
    '  --sqlite DATABASE          Open a SQLite catalog',
    '  --warehouse LOCATION       Set a REST warehouse or SQLite warehouse',
    '  --catalog-name NAME        Set the SQLite catalog name',
    '  --config FILE              Load JSON connection settings or profiles',
    '  --catalog NAME             Select a profile from the config',
    '  --catalog-module FILE      Load a catalog connection from an ES module',
    '  --file-io-module FILE      Load a storage adapter from an ES module',
    '  --table-location URI       Set the base location of a relocatable table',
    '  --allow-local-io           Enable local files for trusted REST catalogs',
    '  --output text|json|ndjson  Select output format (default: text)',
    '                             --json selects JSON',
    '  --lossless                 Tag 64-bit integers in JSON and NDJSON',
    '  -h, --help                 Show command help',
    '  --version                  Print the installed version',
    '',
    'Commands',
    ...Object.entries(commands)
      .sort(([a], [b]) => a.localeCompare(b))
      .map(([key, command]) => `  ${key.padEnd(28)} ${command.description}`),
    '',
    'Examples:',
    `  ${executable} info ./warehouse/events --json`,
    `  ${executable} snapshots ./warehouse/events`,
    `  ${executable} scan ./warehouse/events --limit 10`,
    '',
    `Run ${executable} COMMAND --help for command-specific options.`,
    '',
  ].join('\n');
}

async function run(): Promise<void> {
  const { command, name, args } = parseCommand(
    argv.slice(2), commands, executable,
  );
  if (args.flag('version')) {
    stdout.write(packageMetadata.version + '\n');
  } else if (name === 'help' || args.flag('help') || !command) {
    stdout.write(help(name === 'help' ? args.positions(0, 1)[0] : name));
  } else {
    const output = new Output(args);
    const control = new AbortController();
    const stop = (signal: NodeJS.Signals) => {
      process.exitCode = signal === 'SIGINT' ? 130 : 143;
      control.abort();
    };
    process.once('SIGINT', stop);
    process.once('SIGTERM', stop);
    const { signal } = control;
    let connection: Connection | undefined;
    try {
      connection = await Connection.open(args, signal);
      await command.run({ args, connection, output, signal });
    } finally {
      process.removeListener('SIGINT', stop);
      process.removeListener('SIGTERM', stop);
      await connection?.close();
    }
  }
}

stdout.on('error', (error: Error) => {
  if (!hasErrorCode(error, 'EPIPE')) {
    process.exitCode ??= 1;
  }
});
try {
  await run();
} catch (error) {
  if (!hasErrorCode(error, 'EPIPE')) {
    const detail = error instanceof Error ? error.message : String(error);
    const message = hasErrorCode(error, 'ERR_PARSE_ARGS_UNKNOWN_OPTION')
      ? detail.split('. To specify a positional argument')[0] +
        `\nRun ${executable} --help for usage.`
      : detail;
    const code =
      error &&
      typeof error === 'object' &&
      'icebergCode' in error &&
      typeof error.icebergCode === 'string'
        ? error.icebergCode
        : undefined;
    const label = code === undefined ? '' : ` [${code}]`;
    const retry = code === 'COMMIT_STATE_UNKNOWN'
      ? ' Verify the catalog state before retrying.'
      : '';
    stderr.write(`${executable}${label}: ${message}${retry}\n`);
    process.exitCode ??= hasErrorCode(error, 'ABORT_ERR') ? 130 : 1;
  }
}
