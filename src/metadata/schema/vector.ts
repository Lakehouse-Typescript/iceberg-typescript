import { IcebergError } from '../../errors.js';
import type { VectorElement, VectorType } from '../types.js';
import { INT_MAX } from './values.js';

export interface VectorParts {
  element: VectorElement;
  dimension: number;
}

const elements: readonly VectorElement[] = [
  'int8', 'int16', 'int32', 'int64', 'float16', 'float32', 'float64',
];
const vectorPattern = new RegExp(
  `^vector\\(\\s*(${elements.join('|')})\\s*,\\s*(\\d+)\\s*\\)$`,
);

export function isVectorType(type: string): type is VectorType {
  return type.startsWith('vector') && vectorParts(type) !== undefined;
}

export function vectorParts(type: string): VectorParts | undefined {
  if (!type.startsWith('vector')) {
    return;
  }
  const match = vectorPattern.exec(type);
  const element = elements.find((candidate) => candidate === match?.[1]);
  const dimension = Number(match?.[2]);
  if (!element || !Number.isSafeInteger(dimension) ||
    dimension < 1 || dimension > INT_MAX) {
    throw new IcebergError('INVALID_METADATA', `Invalid vector type ${type}`);
  }
  return { element, dimension };
}

export function requireVectorParts(type: string): VectorParts {
  const parts = vectorParts(type);
  if (!parts) {
    throw new IcebergError('INVALID_METADATA', `Invalid vector type ${type}`);
  }
  return parts;
}

export function sameVectorType(left: string, right: string): boolean {
  const a = vectorParts(left);
  const b = vectorParts(right);
  return a !== undefined && b !== undefined &&
    a.element === b.element && a.dimension === b.dimension;
}
