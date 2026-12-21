import { inspect } from 'node:util';

function isUnknownMap(value: object): value is Map<unknown, unknown> {
  return value instanceof Map;
}

function isUnknownSet(value: object): value is Set<unknown> {
  return value instanceof Set;
}

function textValue(value: unknown, seen: WeakMap<object, object>): unknown {
  if (typeof value === 'bigint') {
    return { [inspect.custom]: () => value.toString() };
  }
  if (!value || typeof value !== 'object') {
    return value;
  }
  const cached = seen.get(value);
  if (cached) {
    return cached;
  }
  if (isUnknownMap(value)) {
    const result = new Map<unknown, unknown>();
    seen.set(value, result);
    for (const [key, item] of value) {
      result.set(textValue(key, seen), textValue(item, seen));
    }
    return result;
  }
  if (isUnknownSet(value)) {
    const result = new Set<unknown>();
    seen.set(value, result);
    for (const item of value) {
      result.add(textValue(item, seen));
    }
    return result;
  }
  const prototype = Reflect.getPrototypeOf(value);
  if (!Array.isArray(value) && prototype !== Object.prototype &&
    prototype !== null) {
    return value;
  }
  let result: object;
  if (Array.isArray(value)) {
    result = new Array<unknown>(value.length);
  } else {
    result = {};
    Object.setPrototypeOf(result, prototype);
  }
  seen.set(value, result);
  for (const key of Reflect.ownKeys(value)) {
    if (Array.isArray(value) && key === 'length') {
      continue;
    }
    const descriptor = Object.getOwnPropertyDescriptor(value, key);
    if (descriptor) {
      if ('value' in descriptor) {
        descriptor.value = textValue(descriptor.value, seen);
      }
      Object.defineProperty(result, key, descriptor);
    }
  }
  return result;
}

export function inspectText(value: unknown): string {
  return inspect(textValue(value, new WeakMap()), {
    depth: null,
    maxArrayLength: null,
    maxStringLength: null,
  });
}
