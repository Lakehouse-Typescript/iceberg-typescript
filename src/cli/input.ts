import { createReadStream } from 'node:fs';
import { readFile } from 'node:fs/promises';
import { stdin } from 'node:process';
import { createInterface } from 'node:readline';
import { addAbortSignal } from 'node:stream';
import {
  array,
  isArray,
  isRecord,
  object,
  parseIcebergJson,
} from '../metadata/index.js';
import type { DeepReadonly, IcebergType, MapType } from '../metadata/index.js';
import type { Row, RowStream } from '../rows/index.js';
import { mapValue } from '../values/map.js';
import { invalid } from './arguments.js';
import type { Context } from './context.js';

export function decode(value: unknown): unknown {
  if (isArray(value)) {
    return value.map(decode);
  }
  if (!isRecord(value)) {
    return value;
  }
  const entries = Object.entries(value);
  const [entry] = entries;
  if (entries.length === 1 && entry) {
    const [key, payload] = entry;
    switch (key) {
      case '$binary':
        if (
          typeof payload !== 'string' ||
          Buffer.from(payload, 'base64').toString('base64') !== payload
        ) {
          invalid('Expected canonical base64 for $binary');
        }
        return Buffer.from(payload, 'base64');
      case '$map':
        return mapValue(
          array(payload, '$map').map((entry) => {
            const pair = array(entry, 'map entry');
            if (pair.length !== 2) {
              invalid('Each map entry needs a key and value');
            }
            return [decode(pair[0]), decode(pair[1])];
          }),
        );
      case '$long':
        if (typeof payload !== 'string' || !/^-?\d+$/.test(payload)) {
          invalid('Expected a decimal string for $long');
        }
        return BigInt(payload);
      case '$number':
        if (
          payload !== 'NaN' &&
          payload !== 'Infinity' &&
          payload !== '-Infinity'
        ) {
          invalid('Expected NaN, Infinity, or -Infinity for $number');
        }
        return Number(payload);
    }
  }
  return Object.fromEntries(
    entries.map(([key, item]) => [key, decode(item)]),
  );
}

export function decodeRowValue(
  value: unknown,
  type: DeepReadonly<IcebergType>,
): unknown {
  if (typeof type === 'string') {
    return decode(value);
  }
  switch (type.type) {
    case 'struct': {
      if (!isRecord(value)) {
        return value;
      }
      const row = { ...value };
      for (const field of type.fields) {
        if (Object.hasOwn(row, field.name)) {
          row[field.name] = decodeRowValue(row[field.name], field.type);
        }
      }
      return row;
    }
    case 'list':
      return isArray(value)
        ? value.map((item) => decodeRowValue(item, type.element))
        : value;
    case 'map':
      return decodeRowMap(value, type);
  }
}

function decodeRowMap(value: unknown, type: DeepReadonly<MapType>): unknown {
  if (isRecord(value)) {
    if (Object.keys(value).length === 1 && '$map' in value &&
        (type.key !== 'string' || isArray(value.$map))) {
      value = array(value.$map, '$map');
    } else if (type.key === 'string') {
      return Object.fromEntries(Object.entries(value).map(([key, item]) =>
        [key, decodeRowValue(item, type.value)],
      ));
    }
  }
  if (!isArray(value)) {
    return value;
  }
  return value.map((entry) => {
    const pair = array(entry, 'map entry');
    if (pair.length !== 2) {
      invalid('Each map entry needs a key and value');
    }
    return [
      decodeRowValue(pair[0], type.key),
      decodeRowValue(pair[1], type.value),
    ];
  });
}

function closeAbortedStdin(signal: AbortSignal): void {
  if (signal.aborted && !stdin.readableEnded) {
    // Deno keeps the native stdin read open after the Node stream is destroyed.
    const runtime: typeof globalThis & {
      Deno?: { stdin: { close(): void } };
    } = globalThis;
    runtime.Deno?.stdin.close();
  }
}

export async function readJson({ args, signal }: Context): Promise<unknown> {
  const path = args.required('input');
  if (path !== '-') {
    const text = await readFile(path, { encoding: 'utf8', signal });
    return parseIcebergJson(text);
  }
  signal.throwIfAborted();
  stdin.setEncoding('utf8');
  const chunks: AsyncIterable<unknown, unknown, unknown> =
    addAbortSignal(signal, stdin);
  let text = '';
  try {
    for await (const chunk of chunks) {
      text += String(chunk);
    }
    signal.throwIfAborted();
    return parseIcebergJson(text);
  } finally {
    closeAbortedStdin(signal);
  }
}

export async function jsonInput(context: Context): Promise<unknown> {
  return decode(await readJson(context));
}

export async function* inputRows(
  context: Context,
  schema: DeepReadonly<IcebergType>,
): RowStream<Row, void> {
  const { args, signal } = context;
  const format = args.oneOf('input-format', ['json', 'ndjson']) ?? 'json';
  if (format === 'json') {
    const value = await readJson(context);
    for (const row of isArray(value) ? value : [value]) {
      signal.throwIfAborted();
      yield object(decodeRowValue(row, schema), 'input row');
    }
    return;
  }
  const path = args.required('input');
  signal.throwIfAborted();
  const input = path === '-'
    ? addAbortSignal(signal, stdin)
    : createReadStream(path, { signal });
  const lines: ReturnType<typeof createInterface> = createInterface({
    input,
    crlfDelay: Infinity,
  });
  try {
    for await (const line of lines) {
      signal.throwIfAborted();
      if (line.trim()) {
        const row = decodeRowValue(parseIcebergJson(line), schema);
        yield object(row, 'input row');
      }
    }
    signal.throwIfAborted();
  } finally {
    lines.close();
    if (input === stdin) {
      closeAbortedStdin(signal);
    } else {
      input.destroy();
    }
  }
}
