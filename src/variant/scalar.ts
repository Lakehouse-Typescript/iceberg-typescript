const scalarTag = Symbol('Variant scalar');

type VariantScalarFields =
  | { type: 'decimal'; unscaled: bigint; scale: number }
  | { type: 'float' | 'date'; value: number }
  | {
      type:
        | 'time'
        | 'timestamp'
        | 'timestamptz'
        | 'timestamp_ns'
        | 'timestamptz_ns';
      value: bigint;
    }
  | { type: 'uuid'; value: string };

export type VariantScalar = Readonly<VariantScalarFields> & {
  readonly [scalarTag]: true;
};

export function variantScalar<T extends VariantScalarFields>(
  fields: T,
): Readonly<T> & VariantScalar;
export function variantScalar(fields: VariantScalarFields): VariantScalar {
  const scalar: VariantScalar = { ...fields, [scalarTag]: true };
  Object.defineProperty(scalar, scalarTag, { enumerable: false });
  return Object.freeze(scalar);
}

export function isVariantScalar(value: unknown): value is VariantScalar {
  return (
    value !== null &&
    typeof value === 'object' &&
    Object.hasOwn(value, scalarTag)
  );
}

export function variantDecimalDigits(value: bigint): number {
  return (value < 0n ? -value : value).toString().length;
}

export enum VariantType {
  Null,
  True,
  False,
  Int8,
  Int16,
  Int32,
  Int64,
  Double,
  Decimal4,
  Decimal8,
  Decimal16,
  Date,
  TimestampTz,
  Timestamp,
  Float,
  Binary,
  String,
  Time,
  TimestampTzNanos,
  TimestampNanos,
  Uuid,
  Object = 64,
  Array,
}

export const variantDecimals = Object.freeze({
  [VariantType.Decimal4]: Object.freeze({ width: 4, min: 1, max: 9 }),
  [VariantType.Decimal8]: Object.freeze({ width: 8, min: 10, max: 18 }),
  [VariantType.Decimal16]: Object.freeze({ width: 16, min: 19, max: 38 }),
});

export type VariantDecimalType = keyof typeof variantDecimals;
export const maxVariantScale = variantDecimals[VariantType.Decimal16].max;

export function variantDecimalType(
  type: VariantType,
): type is VariantDecimalType {
  return Object.hasOwn(variantDecimals, type);
}

export function variantDecimalTag(precision: number): VariantDecimalType {
  if (precision <= variantDecimals[VariantType.Decimal4].max) {
    return VariantType.Decimal4;
  }
  if (precision <= variantDecimals[VariantType.Decimal8].max) {
    return VariantType.Decimal8;
  }
  return VariantType.Decimal16;
}
