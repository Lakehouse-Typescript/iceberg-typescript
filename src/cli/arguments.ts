import { readFile } from 'node:fs/promises';
import { resolve } from 'node:path';
import { pathToFileURL } from 'node:url';
import { parseArgs } from 'node:util';
import type { ParseArgsConfig } from 'node:util';
import { IcebergError } from '../errors.js';
import { asLong, object, parseIcebergJson } from '../metadata/index.js';
import type { FormatVersion } from '../metadata/index.js';
import { positiveLongProperty } from '../metadata/schema/values.js';

export const connectionOptions = [
  'catalog',
  'config',
  'rest',
  'sqlite',
  'warehouse',
  'catalog-name',
  'catalog-module',
  'file-io-module',
  'table-location',
  'allow-local-io',
];

export const selectionOptions = ['snapshot', 'ref', 'as-of'];

export const scanOptions = [
  ...selectionOptions,
  'where',
  'columns',
  'limit',
  'lineage',
  'planning',
  'options',
];

const globalOptions = [
  ...connectionOptions,
  'help',
  'version',
  'json',
  'lossless',
  'output',
];
const booleans = new Set([
  'help',
  'version',
  'json',
  'lossless',
  'allow-local-io',
  'lineage',
  'apply',
  'yes',
  'purge',
  'column-files',
  'refresh-statistics',
  'skip-if-optimal',
  'compute-updates',
  'clean-expired-metadata',
  'verify-rows',
  'compute',
]);

export function isBooleanOption(name: string): boolean {
  return booleans.has(name);
}

export interface Command<Context> {
  usage: string;
  description: string;
  options?: readonly string[];
  run(context: Context): Promise<void> | void;
}

function argumentsFor(
  keys: Iterable<string, unknown, unknown>,
): NonNullable<ParseArgsConfig['options']> {
  return Object.fromEntries(
    Array.from(keys, (name) => [
      name,
      booleans.has(name)
        ? { type: 'boolean', ...(name === 'help' && { short: 'h' }) }
        : { type: 'string' },
    ]),
  );
}

export function invalid(message: string): never {
  throw new IcebergError('INVALID_ARGUMENT', message);
}

export function parseCommand<Context>(
  argv: readonly string[],
  commands: Readonly<Record<string, Command<Context>>>,
  executable = 'iceberg',
) {
  const options = argumentsFor(
    new Set([
      ...globalOptions,
      'options-module',
      ...Object.values(commands).flatMap((command) => command.options ?? []),
    ]),
  );
  const { positionals, values } = parseArgs({
    args: [...argv],
    options,
    allowPositionals: true,
  });
  const [name, ...items] = positionals;
  const command =
    name && Object.hasOwn(commands, name) ? commands[name] : undefined;
  if (name && name !== 'help' && !command) {
    invalid(`Unknown command ${name}. Run ${executable} --help for usage.`);
  }
  if (!name && !values.help && !values.version) {
    const option = Object.keys(values).find(
      (key) => !globalOptions.includes(key),
    );
    if (option !== undefined) {
      invalid(`Pass a command before using --${option}`);
    }
  }
  if (command && !values.help) {
    const allowed = new Set([...globalOptions, ...(command.options ?? [])]);
    if (allowed.has('options')) {
      allowed.add('options-module');
    }
    for (const option of Object.keys(values)) {
      if (!allowed.has(option)) {
        invalid(
          `--${option} does not apply to ${name}. ` +
            `Run ${executable} ${name} --help for usage.`,
        );
      }
    }
  }
  return { name, command, args: new Arguments(items, values) };
}

export class Arguments {
  constructor(
    readonly items: readonly string[],
    private readonly values: Readonly<
      Record<string, string | boolean | (string | boolean)[] | undefined>
    >,
  ) {}

  text(name: string): string | undefined {
    const value = this.values[name];
    return typeof value === 'string' ? value : undefined;
  }

  flag(name: string): boolean {
    return this.values[name] === true;
  }

  required(name: string): string {
    return this.text(name) ?? invalid(`Pass --${name}`);
  }

  oneOf<T extends string>(
    name: string,
    choices: readonly T[],
  ): T | undefined {
    const value = this.text(name);
    if (value !== undefined) {
      return (
        choices.find((choice) => choice === value) ??
        invalid(`--${name} must be one of ${choices.join(', ')}`)
      );
    }
  }

  positions(count: 1): readonly [string];
  positions(count: 2): readonly [string, string];
  positions(count: 3): readonly [string, string, string];
  positions(min: number, max?: number): readonly string[];
  positions(min: number, max = min): readonly string[] {
    if (this.items.length < min || this.items.length > max) {
      invalid(`Expected ${min === max ? min : `${min} to ${max}`} arguments`);
    }
    return this.items;
  }

  integer(name: string): number | undefined {
    const value = this.text(name);
    if (value !== undefined) {
      const number = Number(value);
      if (!/^\d+$/.test(value) || !Number.isSafeInteger(number)) {
        invalid(`--${name} must be a nonnegative safe integer`);
      }
      return number;
    }
  }

  names(name: string): string[] | undefined {
    const value = this.text(name);
    if (value === undefined) {
      return;
    }
    const names = value.split(',').map((item) => item.trim());
    if (names.some((item) => !item)) {
      invalid(`--${name} must be a comma-separated list of names`);
    }
    return names;
  }

  json(name: string): unknown {
    const value = this.text(name);
    return value === undefined ? undefined : parseIcebergJson(value);
  }

  async options(): Promise<Record<string, unknown>> {
    const path = this.text('options');
    const json =
      path === undefined
        ? {}
        : object(
            parseIcebergJson(await readFile(path, 'utf8')),
            'CLI options',
          );
    const modulePath = this.text('options-module');
    if (!modulePath) {
      return json;
    }
    const module: unknown = await import(
      pathToFileURL(resolve(modulePath)).href
    );
    const { default: options } = object(module, 'CLI module');
    return { ...object(options, 'CLI options module'), ...json };
  }
}

export function id(value: string, label: string): bigint {
  if (!/^[+-]?\d+$/.test(value)) {
    invalid(`${label} must be a decimal snapshot ID`);
  }
  return asLong(BigInt(value), label);
}

export function refRetention(args: Arguments) {
  const minimum = args.text('min-snapshots-to-keep');
  const minSnapshotsToKeep = minimum === undefined
    ? undefined
    : positiveInt32(minimum, '--min-snapshots-to-keep');
  const maxSnapshotAge = args.text('max-snapshot-age-ms');
  const maxRefAge = args.text('max-ref-age-ms');
  return {
    ...(minSnapshotsToKeep !== undefined && { minSnapshotsToKeep }),
    ...(maxSnapshotAge !== undefined && {
      maxSnapshotAgeMs: positiveLongProperty(
        maxSnapshotAge, '--max-snapshot-age-ms',
      ),
    }),
    ...(maxRefAge !== undefined && {
      maxRefAgeMs: positiveLongProperty(maxRefAge, '--max-ref-age-ms'),
    }),
  };
}

export function formatVersion(
  value: string | undefined,
): FormatVersion | undefined {
  switch (value) {
    case undefined:
      return;
    case '1':
      return 1;
    case '2':
      return 2;
    case '3':
      return 3;
    case '4':
      return 4;
    default:
      return invalid('Choose format version 1, 2, 3, or 4');
  }
}

export function positiveInt32(value: string, label: string): number {
  const number = Number(value);
  if (!/^\d+$/.test(value) || number < 1 || number > 0x7fffffff) {
    invalid(`${label} must be a positive 32-bit integer`);
  }
  return number;
}

export function timestamp(value: string): bigint {
  if (/^-?\d+$/.test(value)) {
    return id(value, 'timestamp');
  }
  const dateOnly = /^\d{4}-\d{2}-\d{2}$/.test(value);
  const dateTime = new RegExp(
    '^\\d{4}-\\d{2}-\\d{2}T' +
    '\\d{2}:\\d{2}(?::\\d{2}(?:\\.\\d{1,3})?)?' +
    '(?:Z|[+-]\\d{2}:\\d{2})$',
    'i',
  ).test(value);
  const message = [
    'Use YYYY-MM-DD, an ISO date-time with Z or an offset, or',
    'milliseconds since the Unix epoch',
  ].join(' ');
  if (!dateOnly && !dateTime) {
    invalid(message);
  }
  const date = value.slice(0, 10);
  const midnight = Date.parse(`${date}T00:00:00Z`);
  if (
    !Number.isFinite(midnight) ||
    new Date(midnight).toISOString().slice(0, 10) !== date
  ) {
    invalid(message);
  }
  const time = dateOnly ? midnight : Date.parse(value);
  if (!Number.isFinite(time)) {
    invalid(message);
  }
  return BigInt(time);
}

export function selection(args: Arguments) {
  const snapshot = args.text('snapshot');
  const ref = args.text('ref');
  const asOf = args.text('as-of');
  return {
    ...(snapshot !== undefined && { snapshotId: id(snapshot, 'snapshot') }),
    ...(ref !== undefined && { ref }),
    ...(asOf !== undefined && { asOf: timestamp(asOf) }),
  };
}
