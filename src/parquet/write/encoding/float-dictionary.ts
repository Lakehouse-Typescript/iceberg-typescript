import { requiredValue } from '../../../required-value.js';
import type { DecodedArray } from '../../types.js';
import type { DictionaryBuild } from './dictionary.js';
import { dictionaryWorthwhile } from './dictionary-size.js';

const tableBits = 13;
const tableSize = 1 << tableBits;
const maxProbe = 32;

export function buildFloatDictionary(
  values: DecodedArray,
  width: number,
  limit: number | undefined,
): DictionaryBuild | undefined {
  const dictionary: number[] = [];
  const table = new Uint32Array(tableSize);
  const indexes = new Int32Array(values.length).fill(-1);
  const key = new Float64Array(1);
  const words = new Uint32Array(key.buffer);
  let present = 0;
  let zeroSign: boolean | undefined;
  for (let row = 0; row < values.length; row++) {
    const value = values[row];
    if (value == null) {
      continue;
    }
    if (typeof value !== 'number' || Number.isNaN(value)) {
      return;
    }
    if (value === 0) {
      const negative = Object.is(value, -0);
      if (zeroSign !== undefined && zeroSign !== negative) {
        return {};
      }
      zeroSign = negative;
    }
    key[0] = value;
    const word = requiredValue(
      words[0],
      "buildFloatDictionary words word",
    ) ^ requiredValue(
      words[1],
      "buildFloatDictionary words word",
    );
    const hash = Math.imul(word ^ (word >>> 16), 0x9e37_79b1);
    let slot = hash >>> (32 - tableBits);
    // Leave ample empty slots and bound the cost of a collision.
    for (let step = 0; ; step++) {
      const code = requiredValue(
        table[slot],
        "buildFloatDictionary table element",
      );
      if (!code) {
        const index = dictionary.length;
        if (limit !== undefined && (index + 1) * width > limit) {
          return {};
        }
        if (index === tableSize / 2) {
          return;
        }
        dictionary.push(value);
        table[slot] = index + 1;
        indexes[row] = index;
        break;
      }
      if (dictionary[code - 1] === value) {
        indexes[row] = code - 1;
        break;
      }
      if (step === maxProbe) {
        return;
      }
      slot = (slot + 1) & (tableSize - 1);
    }
    present++;
  }
  if (!present) {
    return {};
  }
  return dictionaryWorthwhile(
    dictionary.length, present, dictionary.length * width, present * width,
  )
    ? { dictionary, indexes }
    : {};
}
