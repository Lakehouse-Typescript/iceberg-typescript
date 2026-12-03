import { types } from 'node:util';

export function ownPredicateValue(predicate: object, key: string): unknown {
  return Object.getOwnPropertyDescriptor(predicate, key)?.value;
}

export function isPlainPredicate(value: unknown): value is object {
  return typeof value === 'object' && value !== null &&
    !types.isProxy(value) && Object.getPrototypeOf(value) === Object.prototype;
}
