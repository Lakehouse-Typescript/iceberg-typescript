export function requiredValue<T>(
  value: T,
  context: string,
): NonNullable<T> {
  if (value === undefined || value === null) {
    throw new TypeError(`${context} must be present`);
  }
  return value;
}

export function requiredIndexedValue<T>(
  values: ArrayLike<T>,
  index: number,
  context: string,
): NonNullable<T> {
  return requiredValue(values[index], `${context} at index ${index}`);
}
