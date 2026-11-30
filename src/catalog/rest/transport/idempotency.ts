import { randomBytes } from 'node:crypto';
import {
  nanosecondPrecisionDigits,
  nanosecondsPerMillisecond,
  nanosecondsPerSecond,
  secondsPerDay,
  secondsPerHour,
  secondsPerMinute,
} from '../../../units/time.js';

export function uuidV7(): string {
  const bytes = randomBytes(16);
  bytes.writeUIntBE(Date.now(), 0, 6);
  bytes[6] = (bytes.readUInt8(6) & 0x0f) | 0x70;
  bytes[8] = (bytes.readUInt8(8) & 0x3f) | 0x80;
  const hex = bytes.toString('hex');
  return [
    hex.slice(0, 8),
    hex.slice(8, 12),
    hex.slice(12, 16),
    hex.slice(16, 20),
    hex.slice(20),
  ].join('-');
}

export function idempotencyLifetimeMs(value: unknown): number | undefined {
  if (typeof value !== 'string') {
    return;
  }
  const match = new RegExp(
    '^([+-]?)P(?:([+-]?\\d+)D)?(?:T(?=[+-]?\\d)(?:([+-]?\\d+)H)?(?:([' +
      '+-]?\\d+)M)?(?:([+-]?\\d+)(?:[.,](\\d{0,9}))?S)?)?$',
    'i',
  ).exec(value);
  if (!match || !match.slice(2, 6).some((part) => part !== undefined)) {
    return;
  }
  const [
    ,
    sign,
    days = '0',
    hours = '0',
    minutes = '0',
    seconds = '0',
    fraction = '',
  ] = match;
  const wholeSeconds =
    BigInt(days) * secondsPerDay +
    BigInt(hours) * secondsPerHour +
    BigInt(minutes) * secondsPerMinute +
    BigInt(seconds);
  const fractionalNanos =
    BigInt(fraction.padEnd(nanosecondPrecisionDigits, '0')) *
    (seconds.startsWith('-') ? -1n : 1n);
  const nanos =
    (wholeSeconds * nanosecondsPerSecond + fractionalNanos) *
    (sign === '-' ? -1n : 1n);
  if (nanos <= 0n) {
    return 0;
  }
  if (nanos <= 0x7fff_ffff_ffff_ffffn * nanosecondsPerMillisecond) {
    return Number(nanos) / Number(nanosecondsPerMillisecond);
  }
}
