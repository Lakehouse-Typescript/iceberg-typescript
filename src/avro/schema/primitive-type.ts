import type { AvroNode } from './index.js';
import { integer } from '../../metadata/schema/values.js';
import { decimalParts, fixedSize } from '../../metadata/schema/schema.js';
import { IcebergError } from '../../errors.js';
import { decimalByteWidth } from '../../values/conversion.js';
import type { Primitive } from '../../metadata/index.js';

export function avroDecimalScale(node: AvroNode): number {
  const scale =
    node.scale === undefined ? 0 : integer(node.scale, 'Avro decimal scale');
  if (scale < 0) {
    throw new IcebergError(
      'CORRUPT_DATA',
      'Avro decimal scale must be nonnegative',
    );
  }
  return scale;
}

export function avroPrimitiveType(node: AvroNode): Primitive {
  const { type, logicalType } = node;
  switch (logicalType) {
    case 'date':
      if (type === 'int') {
        return 'date';
      }
      break;
    case 'time-micros':
      if (type === 'long') {
        return 'time';
      }
      break;
    case 'timestamp-millis':
      if (type === 'long') {
        return 'timestamptz';
      }
      break;
    case 'local-timestamp-millis':
      if (type === 'long') {
        return 'timestamp';
      }
      break;
    case 'timestamp-micros':
      if (type === 'long') {
        return node['adjust-to-utc'] === true ? 'timestamptz' : 'timestamp';
      }
      break;
    case 'timestamp-nanos':
      if (type === 'long') {
        return node['adjust-to-utc'] === true
          ? 'timestamptz_ns'
          : 'timestamp_ns';
      }
      break;
    case 'decimal': {
      const decimal = avroDecimalType(node);
      if (decimal) {
        return decimal;
      }
      break;
    }
    case 'uuid':
      if (type === 'fixed' && node.size === 16) {
        return 'uuid';
      }
      if (type === 'string') {
        return 'string';
      }
      break;
  }
  const physical = avroPhysicalType(node);
  if (physical) {
    return physical;
  }
  throw new IcebergError(
    'UNSUPPORTED_FEATURE',
    `Unsupported Avro primitive type ${logicalType ?? type}`,
  );
}

export function avroDecimalType(node: AvroNode): Primitive | undefined {
  if (node.type !== 'fixed' && node.type !== 'bytes') {
    return;
  }
  const precision = node.precision;
  const scale = node.scale === undefined ? 0 : node.scale;
  if (typeof precision !== 'number' || !Number.isSafeInteger(precision) ||
      precision < 1 || typeof scale !== 'number' ||
      !Number.isSafeInteger(scale) || scale < 0 || scale > precision) {
    return;
  }
  const decimal: Primitive = `decimal(${precision},${scale})`;
  decimalParts(decimal);
  if (node.type === 'fixed' && (node.size ?? 0) < decimalByteWidth(precision)) {
    return;
  }
  return decimal;
}

function avroPhysicalType(node: AvroNode): Primitive | undefined {
  const { type } = node;
  switch (type) {
    case 'string':
    case 'boolean':
    case 'int':
    case 'long':
    case 'float':
    case 'double':
      return type;
    case 'null':
      return 'unknown';
    case 'bytes':
      return 'binary';
    case 'fixed': {
      const fixed: Primitive = `fixed[${integer(node.size,
        'Avro fixed size')}]`;
      fixedSize(fixed);
      return fixed;
    }
  }
}
