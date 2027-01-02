import { isArray, isRecord } from './schema/values.js';

export function parseIcebergJson(source: string): unknown {
  // Only an integer token with at least sixteen digits can exceed the safe
  // range.
  if (typeof source === 'string') {
    // Exclude long digit runs in paths and quoted IDs before tokenizing.
    if (!/(?:^|[\t\r\n ,:[])-?\d{16,}(?=[\t\r\n ,}\]]|$)/.test(source)) {
      return JSON.parse(source);
    }
    // Only check for marker collisions when a rewrite is possible.
    if (source.includes('\\u0000')) {
      return parseJsonWithSource(source);
    }
    // Skip strings, including incomplete ones, to avoid rescanning their
    // contents. Match complete integer values and let JSON.parse check syntax.
    const tokens = new RegExp(
      '"[^"\\\\]*(?:\\\\.[^"\\\\]*)*"?|(?:^|(?<=[\\t\\r\\n ' +
        ',:[]))-?[1-9]\\d{15,}(?=[\\t\\r\\n ]*(?:[,}\\]]|$))',
      'g',
    );
    // Copy unchanged spans in bulk instead of replacing every JSON string.
    let offset = 0;
    let rewritten = '';
    let match: RegExpExecArray | null;
    while ((match = tokens.exec(source)) !== null) {
      const token = match[0];
      if (token.charCodeAt(0) === 34 || Number.isSafeInteger(Number(token))) {
        continue;
      }
      rewritten += source.slice(offset, match.index) + '"\\u0000' + token + '"';
      offset = tokens.lastIndex;
    }
    if (offset === 0) {
      return JSON.parse(source);
    }
    rewritten += source.slice(offset);
    let exact: unknown;
    try {
      exact = JSON.parse(rewritten);
    } catch {
      // Report syntax errors against the original input and offsets.
      return parseJsonWithSource(source);
    }
    return restoreExactIntegers(exact);
  }
  return parseJsonWithSource(source);
}

function parseJsonWithSource(source: string): unknown {
  return JSON.parse(
    source,
    (_key: string, value: unknown, context?: { source?: string }) => {
      if (
        typeof value === 'number' &&
        context?.source &&
        /^-?\d+$/.test(context.source) &&
        !Number.isSafeInteger(value)
      ) {
        return BigInt(context.source);
      }
      return value;
    },
  );
}

export function stringifyIcebergJson(value: unknown, indent?: number): string {
  return JSON.stringify(
    value,
    (_key: string, item: unknown) => {
      if (typeof item === 'bigint') {
        const number = Number(item);
        return Number.isSafeInteger(number)
          ? number
          : JSON.rawJSON(item.toString());
      }
      return typeof item === 'number' && Object.is(item, -0)
        ? JSON.rawJSON('-0.0')
        : item;
    },
    indent,
  );
}

type JsonContainer = Record<string, unknown> | unknown[];

function restoreExactIntegers(exact: unknown): unknown {
  if (typeof exact === 'string') {
    return BigInt(exact.slice(1));
  }
  if (!isArray(exact) && !isRecord(exact)) {
    return exact;
  }
  const pending: JsonContainer[] = [exact];
  while (pending.length) {
    const container = pending.pop();
    if (isArray(container)) {
      for (let index = 0; index < container.length; index++) {
        const value = container[index];
        const restored = restoreInteger(value, pending);
        if (restored !== value) {
          container[index] = restored;
        }
      }
    } else if (container) {
      for (const key of Object.keys(container)) {
        const value = container[key];
        const restored = restoreInteger(value, pending);
        if (restored !== value) {
          container[key] = restored;
        }
      }
    }
  }
  return exact;
}

function restoreInteger(value: unknown, pending: JsonContainer[]): unknown {
  if (typeof value === 'string' && value.charCodeAt(0) === 0) {
    return BigInt(value.slice(1));
  }
  if (isArray(value) || isRecord(value)) {
    pending.push(value);
  }
  return value;
}
