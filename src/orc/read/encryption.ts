import { IcebergError } from '../../errors.js';
import { createDecipheriv } from 'node:crypto';
import { Stream, streamDescriptor } from '../schema.js';
import { Proto, readOrcStream } from '../wire.js';
import { checkOrcStreamLength } from '../read-limits.js';
import type { OrcStreamFormat } from '../read-limits.js';

export type OrcEncryptionAlgorithm = 'aes-128-ctr' | 'aes-256-ctr';

export interface OrcColumnKey {
  name: string;
  version: number;
  algorithm: OrcEncryptionAlgorithm;
  provider: number;
  encryptedKey: Uint8Array;
  location?: string;
}

type LocalKey = Uint8Array | undefined;
export type OrcKeyProvider = (
  key: OrcColumnKey,
) => LocalKey | Promise<LocalKey>;

export interface OrcKeyOptions {
  keyProvider?: OrcKeyProvider;
}

export interface OrcReadOptions extends OrcKeyOptions {
  missingKey?: 'error' | 'masked';
}

export function orcKeyLocation(
  options: OrcReadOptions,
  location: string,
): OrcReadOptions {
  const provider = options.keyProvider;
  return provider
    ? { ...options, keyProvider: (key) => provider({ ...key, location }) }
    : options;
}

interface EncryptionVariant {
  root: number;
  last: number;
  keyId: number;
  name: string;
  version: number;
  algorithm: OrcEncryptionAlgorithm | undefined;
  footerKey?: Buffer;
  fileStatistics?: Buffer;
  stripeStatistics?: Proto;
}

export interface OrcEncryption {
  provider: number;
  variants: EncryptionVariant[];
}

export interface StripeEncryption {
  id: number;
  wrappedKeys: readonly Buffer[];
}

export function orcEncryption(
  footer: Proto,
  types: readonly { children: readonly number[] }[],
  inspect: boolean,
  prune: boolean,
): OrcEncryption | undefined {
  if (!footer.has(10)) {
    return;
  }
  const encryption = footer.messages(10).at(-1);
  if (!encryption) {
    throw new IcebergError('CORRUPT_DATA', 'Missing ORC encryption metadata');
  }
  const keys = encryption.messages(2);
  const last = types.map((_, index) => index);
  for (let index = types.length - 1; index >= 0; index--) {
    const type = types[index];
    if (!type) {
      throw new IcebergError(
        'CORRUPT_DATA',
        'Missing ORC encrypted column type',
      );
    }
    let end = index;
    for (const child of type.children) {
      const childEnd = last[child];
      if (childEnd === undefined) {
        throw new IcebergError(
          'CORRUPT_DATA',
          'Invalid ORC encrypted column type',
        );
      }
      end = Math.max(end, childEnd);
    }
    last[index] = end;
  }
  const variants = encryption.messages(3).map((variant): EncryptionVariant => {
    const root = variant.number(1);
    const keyId = variant.number(2);
    const key = keys[keyId];
    const name = key?.text(1);
    const end = last[root];
    if (end === undefined || !key || !name) {
      throw new IcebergError('CORRUPT_DATA', 'Invalid ORC encryption variant');
    }
    const algorithm = key.number(3);
    const footerKey = inspect ? variant.buffers(3).at(-1) : undefined;
    const fileStatistics = inspect ? variant.buffers(5).at(-1) : undefined;
    return {
      root,
      last: end,
      keyId,
      name,
      version: key.number(2),
      algorithm: (() => {
        if (algorithm === 1) {
          return 'aes-128-ctr';
        }
        if (algorithm === 2) {
          return 'aes-256-ctr';
        }
        return undefined;
      })(),
      ...(footerKey?.length && { footerKey }),
      ...(fileStatistics?.length && { fileStatistics }),
      ...(prune && { stripeStatistics: variant }),
    };
  });
  return { provider: encryption.number(4), variants };
}

export function stripeEncryption(
  stripe: Proto,
  file: OrcEncryption,
  previous?: StripeEncryption,
): StripeEncryption {
  const id = stripe.number(6, (previous?.id ?? 0) + 1);
  const keys = stripe.buffers(7);
  const wrappedKeys = keys.length ? keys : (previous?.wrappedKeys ?? []);
  if (
    id < 1 ||
    id > 0xffffff ||
    wrappedKeys.length !== file.variants.length ||
    wrappedKeys.some((key) => !key.length)
  ) {
    throw new IcebergError(
      'CORRUPT_DATA',
      'Invalid ORC stripe encryption metadata',
    );
  }
  return { id, wrappedKeys };
}

interface KeyRequest {
  identity: string;
  key: OrcColumnKey;
}

type KeyRequests<T> = Generator<KeyRequest, T, LocalKey>;

interface StreamCipher {
  algorithm: OrcEncryptionAlgorithm;
  key: Buffer;
  stripeId: number;
}

export interface StripeKeys {
  columns: Map<number, number>;
  ciphers: Map<number, StreamCipher>;
  masked: Set<number>;
}

function* variantCipher(
  file: OrcEncryption,
  variant: EncryptionVariant,
  encryptedKey: Buffer,
  stripeId: number,
): KeyRequests<StreamCipher | undefined> {
  const { algorithm, name, version } = variant;
  if (!algorithm) {
    return;
  }
  const identity = variant.keyId + ':' + encryptedKey.toString('base64');
  const key = yield {
    identity,
    key: { name, version, algorithm, provider: file.provider, encryptedKey },
  };
  if (key === undefined) {
    return;
  }
  const length = algorithm === 'aes-128-ctr' ? 16 : 32;
  if (!(key instanceof Uint8Array) || key.byteLength !== length) {
    throw new IcebergError(
      'ENCRYPTION_FAILED',
      `Invalid ORC local key for "${name}"`,
    );
  }
  return { algorithm, key: Buffer.from(key), stripeId };
}

export function* encryptedColumnSizes(
  file: OrcEncryption,
  stripes: number,
  columns: ReadonlyMap<number, boolean>,
  format: OrcStreamFormat,
): KeyRequests<ReadonlyMap<number, bigint>> {
  const sizes = new Map<number, bigint>();
  for (const variant of file.variants) {
    if (!variant.footerKey || !variant.fileStatistics) {
      continue;
    }
    const { root, last } = variant;
    const selected: number[] = [];
    for (let column = root; column <= last; column++) {
      if (columns.has(column) && !sizes.has(column)) {
        selected.push(column);
      }
    }
    if (!selected.length) {
      continue;
    }
    // The footer uses the file's stripe count, even if a merge kept older
    // stripe IDs.
    const cipher = yield* variantCipher(
      file,
      variant,
      variant.footerKey,
      stripes + 1,
    );
    if (!cipher) {
      continue;
    }
    checkOrcStreamLength(
      variant.fileStatistics.length, format.codec, format.readLimits,
    );
    const bytes = decryptOrcStream(
      variant.fileStatistics,
      root,
      Stream.FileStatistics,
      cipher,
    );
    const statistics = new Proto(readOrcStream(bytes, format)).messages(1);
    if (statistics.length !== last - root + 1) {
      throw new IcebergError(
        'CORRUPT_DATA',
        'Invalid ORC encrypted file statistics',
      );
    }
    for (const column of selected) {
      const stats = statistics[column - root];
      if (!stats) {
        throw new IcebergError(
          'CORRUPT_DATA',
          'Missing ORC encrypted file statistics',
        );
      }
      sizes.set(column, stats.uint(11));
    }
  }
  return sizes;
}

export interface OrcStatisticsRange {
  offset: number;
  length: number;
}

export function encryptedStripeRanges(
  file: OrcEncryption,
  start: number,
  end: number,
): ReadonlyMap<number, ReadonlyMap<number, OrcStatisticsRange>> {
  const result = new Map<number, Map<number, OrcStatisticsRange>>();
  let offset = start;
  for (const [id, variant] of file.variants.entries()) {
    const columns = new Map<number, OrcStatisticsRange>();
    for (const stream of variant.stripeStatistics?.messages(4) ?? []) {
      const { column, kind, length } = streamDescriptor(stream);
      if (length > end - offset) {
        throw new IcebergError(
          'CORRUPT_DATA',
          'Invalid ORC stripe statistics length',
        );
      }
      if (
        length &&
        kind === Stream.StripeStatistics &&
        variant.stripeStatistics?.has(3)
      ) {
        if (
          column < variant.root ||
          column > variant.last ||
          columns.has(column)
        ) {
          throw new IcebergError(
            'CORRUPT_DATA',
            'Invalid ORC stripe statistics column',
          );
        }
        columns.set(column, { offset, length });
      }
      offset += length;
    }
    if (columns.size) {
      result.set(id, columns);
    }
  }
  if (offset !== end) {
    throw new IcebergError(
      'CORRUPT_DATA',
      'Invalid ORC encrypted statistics size',
    );
  }
  return result;
}

export function* stripeStatisticsCipher(
  file: OrcEncryption,
  variantId: number,
  stripes: number,
): KeyRequests<StreamCipher | undefined> {
  const variant = file.variants[variantId];
  if (!variant) {
    return;
  }
  const footerKey =
    variant.footerKey ?? variant.stripeStatistics?.buffers(3).at(-1);
  if (!footerKey?.length || stripes >= 0xffffff) {
    return;
  }
  return yield* variantCipher(file, variant, footerKey, stripes + 1);
}

export function* selectStripeKeys(
  file: OrcEncryption,
  stripe: StripeEncryption,
  needed: ReadonlyMap<number, boolean>,
  options: OrcReadOptions | undefined,
): KeyRequests<StripeKeys> {
  const columns = new Map<number, number>();
  const ciphers = new Map<number, StreamCipher>();
  const missing = new Map<number, string>();
  for (const [id, variant] of file.variants.entries()) {
    const selected: number[] = [];
    for (let column = variant.root; column <= variant.last; column++) {
      if (needed.has(column) && !columns.has(column)) {
        selected.push(column);
      }
    }
    if (!selected.length) {
      continue;
    }
    if (options?.keyProvider) {
      const key = stripe.wrappedKeys[id];
      if (!key) {
        throw new IcebergError(
          'ENCRYPTION_FAILED',
          'Missing ORC stripe encryption key',
        );
      }
      const cipher = yield* variantCipher(file, variant, key, stripe.id);
      if (cipher) {
        ciphers.set(id, cipher);
        for (const column of selected) {
          columns.set(column, id);
          missing.delete(column);
        }
        continue;
      }
    }
    for (const column of selected) {
      if (!missing.has(column)) {
        missing.set(column, variant.name);
      }
    }
  }
  for (const [column, name] of missing) {
    if (options?.missingKey !== 'masked' || needed.get(column)) {
      throw new IcebergError(
        'ENCRYPTION_FAILED',
        `ORC column ${column} requires an encryption key for "${name}"`,
      );
    }
  }
  return { columns, ciphers, masked: new Set(missing.keys()) };
}

export function orcKeyCache(
  provider?: OrcKeyProvider,
): (request: KeyRequest) => ReturnType<OrcKeyProvider> {
  const keys = new Map<string, ReturnType<OrcKeyProvider>>();
  return ({ identity, key }) => {
    if (!keys.has(identity)) {
      keys.set(
        identity,
        provider?.({ ...key, encryptedKey: Buffer.from(key.encryptedKey) }),
      );
    }
    return keys.get(identity);
  };
}

export function resolveOrcKeysSync<T>(
  requests: KeyRequests<T>,
  resolve: ReturnType<typeof orcKeyCache>,
): T {
  let step = requests.next();
  while (!step.done) {
    const key = resolve(step.value);
    if (key instanceof Promise) {
      void key.catch(() => undefined);
      throw new IcebergError(
        'INVALID_ARGUMENT',
        'An async ORC key provider requires decodeOrcFile or a table scan',
      );
    }
    step = requests.next(key);
  }
  return step.value;
}

export async function resolveOrcKeys<T>(
  requests: KeyRequests<T>,
  resolve: ReturnType<typeof orcKeyCache>,
): Promise<T> {
  let step = requests.next();
  while (!step.done) {
    step = requests.next(await resolve(step.value));
  }
  return step.value;
}

export function decryptOrcStream(
  input: Buffer,
  column: number,
  kind: number,
  cipher: StreamCipher,
  offset = 0,
): Buffer {
  const reader = createDecipheriv(
    cipher.algorithm,
    cipher.key,
    orcStreamIv(column, kind, cipher.stripeId, offset),
  );
  if (offset % 16) {
    reader.update(Buffer.alloc(offset % 16));
  }
  return reader.update(input);
}

export function orcStreamIv(
  column: number,
  kind: number,
  stripeId: number,
  offset = 0,
): Buffer {
  const iv = Buffer.alloc(16);
  iv.writeUIntBE(column, 0, 3);
  iv.writeUInt16BE(kind, 3);
  iv.writeUIntBE(stripeId, 5, 3);
  iv.writeBigUInt64BE(BigInt(Math.floor(offset / 16)), 8);
  return iv;
}
