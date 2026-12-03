// Browser equivalent for the records and values used by Iceberg.
export function isDeepStrictEqual(left: unknown, right: unknown): boolean {
  const active = new Map<object, object>();

  function equal(leftValue: unknown, rightValue: unknown): boolean {
    if (Object.is(leftValue, rightValue)) {
      return true;
    }
    if (
      leftValue === null || rightValue === null ||
      typeof leftValue !== 'object' || typeof rightValue !== 'object' ||
      Object.getPrototypeOf(leftValue) !== Object.getPrototypeOf(rightValue)
    ) {
      return false;
    }
    const previous = active.get(leftValue);
    if (previous) {
      return previous === rightValue;
    }
    active.set(leftValue, rightValue);
    try {
      return contentsEqual(leftValue, rightValue);
    } finally {
      active.delete(leftValue);
    }
  }

  function contentsEqual(leftObject: object, rightObject: object): boolean {
    if (
      Array.isArray(leftObject) && Array.isArray(rightObject) &&
      leftObject.length !== rightObject.length
    ) {
      return false;
    }
    if (leftObject instanceof Date && rightObject instanceof Date) {
      return Object.is(leftObject.getTime(), rightObject.getTime());
    }
    if (isMap(leftObject) && isMap(rightObject)) {
      return sameMembers(
        leftObject,
        rightObject,
        ([key, value], [otherKey, otherValue]) =>
          equal(key, otherKey) && equal(value, otherValue),
      );
    }
    if (isSet(leftObject) && isSet(rightObject)) {
      return sameMembers(leftObject, rightObject, equal);
    }
    if (
      leftObject instanceof Uint8Array && rightObject instanceof Uint8Array
    ) {
      return leftObject.length === rightObject.length &&
        leftObject.every((byte, index) => byte === rightObject[index]);
    }
    if (
      leftObject instanceof ArrayBuffer && rightObject instanceof ArrayBuffer
    ) {
      return equal(new Uint8Array(leftObject), new Uint8Array(rightObject));
    }
    if (leftObject instanceof DataView && rightObject instanceof DataView) {
      return equal(
        new Uint8Array(
          leftObject.buffer,
          leftObject.byteOffset,
          leftObject.byteLength,
        ),
        new Uint8Array(
          rightObject.buffer,
          rightObject.byteOffset,
          rightObject.byteLength,
        ),
      );
    }
    const keys = enumerableKeys(leftObject);
    if (keys.length !== enumerableKeys(rightObject).length) {
      return false;
    }
    return keys.every((key) =>
      Object.prototype.propertyIsEnumerable.call(rightObject, key) &&
      equal(
        Reflect.get(leftObject, key),
        Reflect.get(rightObject, key),
      ));
  }

  return equal(left, right);
}

function isMap(value: unknown): value is Map<unknown, unknown> {
  return value instanceof Map;
}

function isSet(value: unknown): value is Set<unknown> {
  return value instanceof Set;
}

function enumerableKeys(value: object): PropertyKey[] {
  return Reflect.ownKeys(value).filter((key) =>
    Object.prototype.propertyIsEnumerable.call(value, key));
}

function sameMembers<T>(
  left: Iterable<T, unknown, unknown> & { size: number },
  right: Iterable<T, unknown, unknown> & { size: number },
  equal: (left: T, right: T) => boolean,
): boolean {
  if (left.size !== right.size) {
    return false;
  }
  const remaining = new Set(right);
  for (const value of left) {
    let found = false;
    for (const candidate of remaining) {
      if (equal(value, candidate)) {
        remaining.delete(candidate);
        found = true;
        break;
      }
    }
    if (!found) {
      return false;
    }
  }
  return true;
}
