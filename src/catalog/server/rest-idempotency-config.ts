import { IcebergError } from '../../errors.js';
import type { IcebergRestServerOptions, RestServerContext } from './types.js';

export function createIdempotencyContext(
  warehouse: string,
  options: IcebergRestServerOptions['idempotency'],
): RestServerContext['idempotency'] {
  if (!options) {
    return;
  }
  const scope = options.scope ?? warehouse;
  if (
    !options.store ||
    typeof options.store.run !== 'function' ||
    typeof scope !== 'string' ||
    !scope.trim()
  ) {
    throw new IcebergError(
      'INVALID_ARGUMENT', 'Invalid REST idempotency configuration',
    );
  }
  const keyLifetime = options.keyLifetime ?? 'PT30M';
  return {
    store: options.store,
    keyLifetime,
    scope,
    lifetimeMs: parseIdempotencyLifetime(keyLifetime),
  };
}

function parseIdempotencyLifetime(value: string): number {
  const match = new RegExp(
    '^P(?:(\\d+)D)?' +
      '(?:T(?:(\\d+)H)?(?:(\\d+)M)?' +
      '(?:(\\d+)(?:\\.(\\d{1,9}))?S)?)?$',
    'u',
  ).exec(value);
  const hasTime = match?.slice(2, 6).some((part) => part !== undefined);
  if (
    !match ||
    !match.slice(1, 6).some((part) => part !== undefined) ||
    (value.includes('T') && !hasTime)
  ) {
    throw new IcebergError(
      'INVALID_ARGUMENT', 'Invalid idempotency key lifetime',
    );
  }
  const [
    ,
    days = '0',
    hours = '0',
    minutes = '0',
    seconds = '0',
    fraction = '',
  ] = match;
  const wholeMilliseconds =
    (BigInt(days) * 86_400n + BigInt(hours) * 3_600n +
      BigInt(minutes) * 60n + BigInt(seconds)) * 1_000n;
  const fractionalMilliseconds = BigInt((fraction + '00').slice(0, 3));
  const lifetimeMs = wholeMilliseconds + fractionalMilliseconds;
  if (lifetimeMs <= 0n || lifetimeMs > BigInt(Number.MAX_SAFE_INTEGER)) {
    throw new IcebergError(
      'INVALID_ARGUMENT', 'Invalid idempotency key lifetime',
    );
  }
  return Number(lifetimeMs);
}
