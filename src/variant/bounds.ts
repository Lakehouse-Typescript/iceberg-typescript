import { string } from '../metadata/schema/values.js';
import type { Primitive } from '../metadata/index.js';
import { binary } from '../values/index.js';
import {
  encodeVariantDictionary,
  encodeVariantObject,
  unpackVariant,
  variantArrayItems,
  variantBytes,
  variantDictionary,
  variantObjectMembers,
} from './index.js';
import type { VariantDictionary } from './index.js';
import { maxVariantBoundPaths } from './limits.js';
import {
  castVariant,
  normalizedVariantPath,
  readVariantPrimitive,
  variantDecimalType,
  variantType,
  VariantType,
  variantTypeFamily,
} from './values.js';
import type { VariantPrimitive } from './values.js';

type Truncate = (
  type: 'string' | 'binary',
  bytes: Uint8Array,
  upper: boolean,
) => Uint8Array | null;
interface Endpoint {
  value: VariantPrimitive;
  bytes: Uint8Array;
}
interface Node {
  type?: VariantType;
  invalid?: true;
  scale?: number;
  lower?: Endpoint;
  upper?: Endpoint;
  fields?: Map<string, Node>;
  items?: Node;
}

function compare(left: VariantPrimitive, right: VariantPrimitive): number {
  if (left instanceof Uint8Array) {
    return Buffer.compare(left, binary(right));
  }
  if (typeof left === 'string') {
    return Buffer.compare(
      Buffer.from(left),
      Buffer.from(string(right, 'Variant bound')),
    );
  }
  if (Object.is(left, right)) {
    return 0;
  }
  if (left === 0 && right === 0) {
    return Object.is(left, -0) ? -1 : 1;
  }
  return left < right ? -1 : 1;
}

function encodeBytes(
  type: VariantType.String | VariantType.Binary,
  payload: Uint8Array,
): Uint8Array {
  if (type === VariantType.String && payload.length < 64) {
    return Buffer.concat([Buffer.of((payload.length << 2) | 1), payload]);
  }
  const header = Buffer.alloc(5);
  header[0] = type << 2;
  header.writeUInt32LE(payload.length, 1);
  return Buffer.concat([header, payload]);
}

function endpointBytes(
  type: VariantType,
  endpoint: Endpoint,
  truncate: Truncate,
  upper: boolean,
): Uint8Array | null {
  if (type !== VariantType.String && type !== VariantType.Binary) {
    return endpoint.bytes;
  }
  const kind = type === VariantType.String ? 'string' : 'binary';
  const bytes =
    kind === 'string'
      ? Buffer.from(string(endpoint.value, 'Variant bound'))
      : binary(endpoint.value);
  const limited = truncate(kind, bytes, upper);
  return limited ? encodeBytes(type, limited) : null;
}

function flatten(
  node: Node,
  path: string[],
  truncate: Truncate,
  bounds: Map<string, { lower: Uint8Array; upper: Uint8Array }>,
): void {
  if (node.invalid) {
    return;
  }
  if (node.fields) {
    for (const [name, child] of node.fields) {
      flatten(child, [...path, name], truncate, bounds);
    }
  } else if (node.items) {
    flatten(node.items, path, truncate, bounds);
  } else if (node.type !== undefined && node.lower && node.upper) {
    const lower = endpointBytes(node.type, node.lower, truncate, false);
    const upper = endpointBytes(node.type, node.upper, truncate, true);
    if (lower && upper) {
      bounds.set(normalizedVariantPath(path), { lower, upper });
    }
  }
}

function packBounds(
  root: Node,
  truncate: Truncate,
): { lower: Uint8Array | null; upper: Uint8Array | null } {
  const bounds = new Map<string, { lower: Uint8Array; upper: Uint8Array }>();
  flatten(root, [], truncate, bounds);
  const entries = [...bounds].sort(([a], [b]) =>
    Buffer.compare(Buffer.from(a), Buffer.from(b)),
  );
  if (!entries.length) {
    return { lower: null, upper: null };
  }
  const metadata = encodeVariantDictionary(entries.map(([path]) => path));
  const pack = (side: 'lower' | 'upper') =>
    Buffer.concat([
      metadata,
      encodeVariantObject(
        new Map(
          entries.map(([path, range], id) => [
            path,
            { id, bytes: range[side] },
          ]),
        ),
      ),
    ]);
  return { lower: pack('lower'), upper: pack('upper') };
}

function observePrimitive(
  node: Node,
  bytes: Uint8Array,
  type: VariantType,
): void {
  const value = readVariantPrimitive(bytes, type);
  if (value === undefined || Number.isNaN(value)) {
    node.invalid = true;
    return;
  }
  const low = !node.lower || compare(value, node.lower.value) < 0;
  const high = !node.upper || compare(value, node.upper.value) > 0;
  if (low || high) {
    const entry = {
      value: value instanceof Uint8Array ? Uint8Array.from(value) : value,
      bytes: Uint8Array.from(bytes),
    };
    if (low) {
      node.lower = entry;
    }
    if (high) {
      node.upper = entry;
    }
  }
}

export function variantBoundsSummary(truncate: Truncate) {
  let root: Node = {};
  let nulls = 0n;
  let remaining = maxVariantBoundPaths;

  const visitObject = (
    node: Node,
    bytes: Uint8Array,
    dictionary: () => VariantDictionary,
    depth: number,
  ): void => {
    const fields = (node.fields ??= new Map());
    for (const [name, member] of variantObjectMembers(
      bytes,
      dictionary(),
    )) {
      let child = fields.get(name);
      if (!child) {
        if (!remaining) {
          continue;
        }
        remaining--;
        fields.set(name, (child = {}));
      }
      visit(child, member.bytes, dictionary, depth + 1);
    }
  };

  const visit = (
    node: Node,
    bytes: Uint8Array,
    dictionary: () => VariantDictionary,
    depth: number,
  ): void => {
    if (node.invalid) {
      return;
    }
    const type = variantTypeFamily(variantType(bytes));
    if (type === VariantType.Null) {
      return;
    }
    const scale = variantDecimalType(type) ? bytes[1] : undefined;
    if (
      node.type !== undefined &&
      (node.type !== type || node.scale !== scale)
    ) {
      node.invalid = true;
      delete node.lower;
      delete node.upper;
      delete node.fields;
      delete node.items;
      return;
    }
    node.type = type;
    if (scale !== undefined) {
      node.scale = scale;
    }
    if (type === VariantType.Object || type === VariantType.Array) {
      if (depth >= 50) {
        return;
      }
      if (type === VariantType.Object) {
        visitObject(node, bytes, dictionary, depth);
      } else {
        const items = (node.items ??= {});
        for (const item of variantArrayItems(bytes)) {
          visit(items, item, dictionary, depth + 1);
        }
      }
      return;
    }
    observePrimitive(node, bytes, type);
  };
  return {
    add(input: unknown): void {
      if (input == null) {
        nulls++;
      } else if (!root.invalid) {
        try {
          const { metadata, value } = variantBytes(input);
          let dictionary: VariantDictionary | undefined;
          visit(
            root,
            value,
            () => (dictionary ??= variantDictionary(metadata)),
            0,
          );
        } catch {
          // An opaque or malformed value cannot contribute reliable bounds.
          root = { invalid: true };
        }
      }
    },
    finish() {
      return { nulls, nans: 0n, ...packBounds(root, truncate) };
    },
  };
}

function boundValue(
  bytes: Uint8Array | undefined,
  path: string,
): Uint8Array | undefined {
  if (!bytes) {
    return;
  }
  const { metadata, value } = unpackVariant(bytes);
  return variantObjectMembers(value, variantDictionary(metadata)).get(path)
    ?.bytes;
}

export function variantRange(
  lower: Uint8Array | undefined,
  upper: Uint8Array | undefined,
  path: string,
  type: Primitive,
): { lower?: VariantPrimitive; upper?: VariantPrimitive } {
  try {
    const low = boundValue(lower, path);
    const high = boundValue(upper, path);
    if (low && high) {
      const kind = variantTypeFamily(variantType(low));
      if (
        kind !== variantTypeFamily(variantType(high)) ||
        (variantDecimalType(kind) && low[1] !== high[1])
      ) {
        return {};
      }
    }
    const min = low ? castVariant(low, type) : null;
    const max = high ? castVariant(high, type) : null;
    return {
      ...(min !== null && !Number.isNaN(min) && { lower: min }),
      ...(max !== null && !Number.isNaN(max) && { upper: max }),
    };
  } catch {
    return {};
  }
}
