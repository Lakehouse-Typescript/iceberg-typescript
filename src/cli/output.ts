import { stdout } from 'node:process';
import { inspect } from 'node:util';
import type { Arguments } from './arguments.js';
import { invalid } from './arguments.js';
import { isOrderedMap, type MapEntry } from '../values/map.js';

type OutputFormat = 'text' | 'json' | 'ndjson';

function json(value: unknown, lossless: boolean, indent?: number): string {
  return JSON.stringify(
    value,
    function (
      this: Record<string, unknown>,
      key: string,
      item: unknown,
    ): unknown {
      const source = this[key];
      if (typeof source === 'bigint') {
        const long = source.toString();
        return lossless ? { $long: long } : long;
      }
      if (source instanceof Uint8Array) {
        return { $binary: Buffer.from(source).toString('base64') };
      }
      if (source instanceof Map || isOrderedMap(source)) {
        const entries: Map<unknown, unknown> | MapEntry[] = source;
        return { $map: Array.from(entries) };
      }
      if (typeof source === 'number' && !Number.isFinite(source)) {
        return { $number: String(source) };
      }
      if (typeof source === 'number' && Object.is(source, -0)) {
        return JSON.rawJSON('-0.0');
      }
      return item;
    },
    indent,
  );
}

async function write(text: string): Promise<void> {
  await new Promise<void>((resolve, reject) => {
    stdout.write(text, (error) => (error ? reject(error) : resolve()));
  });
}

export class Output {
  private readonly format: OutputFormat;
  private readonly lossless: boolean;

  constructor(args: Arguments) {
    const explicit = args.oneOf('output', ['text', 'json', 'ndjson']);
    if (args.flag('json') && explicit !== undefined && explicit !== 'json') {
      invalid('Use --json or --output, or use both with the same format');
    }
    this.format = explicit ?? (args.flag('json') ? 'json' : 'text');
    this.lossless = args.flag('lossless');
    if (this.lossless && this.format === 'text') {
      invalid('Use --lossless with --json or --output ndjson');
    }
  }

  result(value: unknown): Promise<void> {
    if (this.format !== 'text') {
      const indent = this.format === 'json' ? 2 : undefined;
      const text = json(value, this.lossless, indent) ?? 'null';
      return write(text + '\n');
    }
    const text =
      typeof value === 'string'
        ? value
        : inspect(value, {
            depth: null,
            maxArrayLength: null,
            maxStringLength: null,
          });
    return write(text + '\n');
  }

  async rows(
    values:
      | AsyncIterable<unknown, unknown, unknown>
      | Iterable<unknown, unknown, unknown>,
  ): Promise<void> {
    if (this.format === 'json') {
      let first = true;
      for await (const value of values) {
        await write((first ? '[\n  ' : ',\n  ') + json(value, this.lossless));
        first = false;
      }
      await write(first ? '[]\n' : '\n]\n');
      return;
    }
    for await (const value of values) {
      await this.result(value);
    }
  }

  async bytes(
    values: AsyncIterable<Uint8Array, unknown, unknown>,
  ): Promise<void> {
    if (this.format !== 'text') {
      invalid(
        'Arrow IPC uses binary output and cannot use --output or --json',
      );
    }
    for await (const value of values) {
      await new Promise<void>((resolve, reject) => {
        stdout.write(value, (error) => (error ? reject(error) : resolve()));
      });
    }
  }
}
