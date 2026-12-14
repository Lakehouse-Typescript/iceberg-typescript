import { IcebergError } from '../../errors.js';

const protocolVersion = 'iceberg-typescript-compaction-v1';

type PayloadKind = 'plan' | 'result';
type Decoder = (payload: readonly unknown[]) => unknown;

const decoders = new Map<string, Decoder>([
  ['null', decodeNull],
  ['undefined', decodeUndefined],
  ['boolean', decodeBoolean],
  ['string', decodeString],
  ['number', decodeNumber],
  ['bigint', decodeBigint],
  ['bytes', decodeBytes],
  ['array', decodeArray],
  ['map', decodeMap],
  ['object', decodeObject],
]);

export function serializeCompactionPayload(
  kind: PayloadKind,
  value: unknown,
): string {
  try {
    return JSON.stringify([
      protocolVersion,
      kind,
      encodeValue(value, new WeakSet<object>()),
    ]);
  } catch (cause) {
    if (cause instanceof IcebergError) {
      throw cause;
    }
    throw new IcebergError(
      'INVALID_ARGUMENT', `Could not serialize compaction ${kind}`, { cause },
    );
  }
}

export function parseCompactionPayload(
  source: string,
  kind: PayloadKind,
): unknown {
  if (typeof source !== 'string') {
    throw invalidPayload(kind);
  }
  let envelope: unknown;
  try {
    envelope = JSON.parse(source);
  } catch (cause) {
    throw invalidPayload(kind, cause);
  }
  if (
    !isArray(envelope) || envelope.length !== 3 ||
    envelope[0] !== protocolVersion || envelope[1] !== kind
  ) {
    throw invalidPayload(kind);
  }
  try {
    return decodeValue(envelope[2]);
  } catch (cause) {
    throw invalidPayload(kind, cause);
  }
}

function encodeValue(value: unknown, ancestors: WeakSet<object>): unknown {
  if (value === null) {
    return ['null'];
  }
  if (value === undefined) {
    return ['undefined'];
  }
  if (typeof value === 'boolean') {
    return ['boolean', value];
  }
  if (typeof value === 'string') {
    return ['string', value];
  }
  if (typeof value === 'number') {
    return ['number', Object.is(value, -0) ? '-0' : String(value)];
  }
  if (typeof value === 'bigint') {
    return ['bigint', value.toString()];
  }
  if (typeof value !== 'object') {
    throw new IcebergError(
      'INVALID_ARGUMENT', 'Compaction payload contains an unsupported value',
    );
  }
  if (ancestors.has(value)) {
    throw new IcebergError(
      'INVALID_ARGUMENT', 'Compaction payload contains a cycle',
    );
  }
  ancestors.add(value);
  try {
    if (value instanceof Uint8Array) {
      return ['bytes', [...value]];
    }
    if (isArray(value)) {
      return ['array', value.map((item) => encodeValue(item, ancestors))];
    }
    if (isMap(value)) {
      return [
        'map',
        [...value].map(([key, item]) => [
          encodeValue(key, ancestors),
          encodeValue(item, ancestors),
        ]),
      ];
    }
    if (!isPlainRecord(value)) {
      throw new IcebergError(
        'INVALID_ARGUMENT',
        'Compaction payload contains an unsupported object',
      );
    }
    return [
      'object',
      Object.entries(value).map(([key, item]) => [
        key,
        encodeValue(item, ancestors),
      ]),
    ];
  } finally {
    ancestors.delete(value);
  }
}

function decodeValue(value: unknown): unknown {
  if (!isArray(value) || typeof value[0] !== 'string') {
    throw new TypeError('Invalid encoded value');
  }
  const decoder = decoders.get(value[0]);
  if (!decoder) {
    throw new TypeError('Unknown compaction payload value');
  }
  return decoder(value.slice(1));
}

function decodeNull(payload: readonly unknown[]): null {
  assertLength(payload, 0);
  return null;
}

function decodeUndefined(payload: readonly unknown[]): undefined {
  assertLength(payload, 0);
  return undefined;
}

function decodeBoolean(payload: readonly unknown[]): boolean {
  assertLength(payload, 1);
  const [value] = payload;
  if (typeof value !== 'boolean') {
    throw new TypeError('Invalid encoded boolean');
  }
  return value;
}

function decodeString(payload: readonly unknown[]): string {
  assertLength(payload, 1);
  const [value] = payload;
  if (typeof value !== 'string') {
    throw new TypeError('Invalid encoded string');
  }
  return value;
}

function decodeNumber(payload: readonly unknown[]): number {
  assertLength(payload, 1);
  const [value] = payload;
  if (typeof value !== 'string' || !value) {
    throw new TypeError('Invalid encoded number');
  }
  const decoded = Number(value);
  if (Number.isNaN(decoded) && value !== 'NaN') {
    throw new TypeError('Invalid encoded number');
  }
  return decoded;
}

function decodeBigint(payload: readonly unknown[]): bigint {
  assertLength(payload, 1);
  const [value] = payload;
  if (typeof value !== 'string' || !/^-?\d+$/u.test(value)) {
    throw new TypeError('Invalid encoded integer');
  }
  return BigInt(value);
}

function decodeBytes(payload: readonly unknown[]): Uint8Array {
  assertLength(payload, 1);
  const [value] = payload;
  if (!isByteArray(value)) {
    throw new TypeError('Invalid encoded bytes');
  }
  return Uint8Array.from(value);
}

function decodeArray(payload: readonly unknown[]): unknown[] {
  assertLength(payload, 1);
  const [value] = payload;
  if (!isArray(value)) {
    throw new TypeError('Invalid encoded array');
  }
  return value.map(decodeValue);
}

function decodeMap(payload: readonly unknown[]): Map<unknown, unknown> {
  assertLength(payload, 1);
  const [value] = payload;
  if (!isArray(value) || !value.every(isPair)) {
    throw new TypeError('Invalid encoded map');
  }
  const map = new Map<unknown, unknown>();
  for (const [key, item] of value) {
    const decodedKey = decodeValue(key);
    if (map.has(decodedKey)) {
      throw new TypeError('Duplicate encoded map key');
    }
    map.set(decodedKey, decodeValue(item));
  }
  return map;
}

function decodeObject(payload: readonly unknown[]): Record<string, unknown> {
  assertLength(payload, 1);
  const [value] = payload;
  if (!isArray(value) || !value.every(isObjectPair)) {
    throw new TypeError('Invalid encoded object');
  }
  const object: Record<string, unknown> = {};
  for (const [key, item] of value) {
    if (Object.hasOwn(object, key)) {
      throw new TypeError('Duplicate encoded object key');
    }
    Object.defineProperty(object, key, {
      value: decodeValue(item),
      enumerable: true,
      configurable: true,
      writable: true,
    });
  }
  return object;
}

function assertLength(value: readonly unknown[], length: number): void {
  if (value.length !== length) {
    throw new TypeError('Invalid encoded value length');
  }
}

function isArray(value: unknown): value is unknown[] {
  return Array.isArray(value);
}

function isMap(value: unknown): value is Map<unknown, unknown> {
  return typeof value === 'object' && value !== null && value instanceof Map;
}

function isPlainRecord(value: object): value is Record<string, unknown> {
  const prototype: unknown = Object.getPrototypeOf(value);
  return prototype === Object.prototype || prototype === null;
}

function isPair(value: unknown): value is [unknown, unknown] {
  return isArray(value) && value.length === 2;
}

function isObjectPair(value: unknown): value is [string, unknown] {
  return isPair(value) && typeof value[0] === 'string';
}

function isByteArray(value: unknown): value is number[] {
  return isArray(value) && value.every((byte) =>
    typeof byte === 'number' && Number.isSafeInteger(byte) &&
    byte >= 0 && byte <= 255
  );
}

function invalidPayload(kind: PayloadKind, cause?: unknown): IcebergError {
  return new IcebergError(
    'INVALID_METADATA', `Invalid distributed compaction ${kind}`, { cause },
  );
}
