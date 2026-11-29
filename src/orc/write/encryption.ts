import { IcebergError } from '../../errors.js';
import { createCipheriv } from 'node:crypto';
import { orcStreamIv } from '../read/encryption.js';
import type {
  OrcColumnKey,
  OrcEncryptionAlgorithm,
} from '../read/encryption.js';
import { type Stream } from '../schema.js';
import type { OrcWriteColumn } from './schema.js';
import { OrcProtoWriter } from './wire.js';

export interface OrcColumnEncryptionKey {
  fieldId: number;
  name: string;
  version: number;
  algorithm: OrcEncryptionAlgorithm;
}

export interface OrcColumnEncryptionOptions {
  provider: 0 | 1 | 2 | 3 | 4;
  keys: readonly OrcColumnEncryptionKey[];
  /**
   * Returns a fresh local key and the bytes that the configured key provider
   * can unwrap.
   */
  generateKey(
    request: Readonly<
      OrcColumnEncryptionKey & {
        provider: OrcColumnKey['provider'];
        purpose: 'data' | 'footer';
      }
    >,
  ):
    | { key: Uint8Array; encryptedKey: Uint8Array }
    | Promise<{ key: Uint8Array; encryptedKey: Uint8Array }>;
}

interface LocalKey {
  key: Buffer;
  encryptedKey: Buffer;
}

export interface OrcWriteEncryptionVariant {
  root: number;
  last: number;
  name: string;
  version: number;
  algorithm: OrcEncryptionAlgorithm;
  data: LocalKey;
  footer: LocalKey;
}

export interface OrcWriteEncryption {
  provider: OrcColumnEncryptionOptions['provider'];
  variants: readonly OrcWriteEncryptionVariant[];
  columnVariants: ReadonlyMap<number, number>;
}

function structFields(root: OrcWriteColumn): Map<number, OrcWriteColumn> {
  const fields = new Map<number, OrcWriteColumn>();
  const visit = (node: OrcWriteColumn): void => {
    if (node.field.id !== undefined) {
      fields.set(node.field.id, node);
    }
    const type = node.field.type;
    if (typeof type !== 'string' && type.type === 'struct') {
      for (const child of node.children) {
        visit(child);
      }
    }
  };
  visit(root);
  return fields;
}

function lastColumn(root: OrcWriteColumn): number {
  const child = root.children.at(-1);
  return child ? lastColumn(child) : root.column;
}

export async function prepareOrcWriteEncryption(
  root: OrcWriteColumn,
  options: OrcColumnEncryptionOptions,
): Promise<OrcWriteEncryption> {
  const { provider, generateKey } = options;
  if (!Number.isInteger(provider) || provider < 0 || provider > 4) {
    throw new IcebergError('INVALID_ARGUMENT', 'Invalid ORC key provider kind');
  }
  const fields = structFields(root);
  const columnVariants = new Map<number, number>();
  const definitions = options.keys.map((definition, index) => {
    const { fieldId, name, version, algorithm } = definition;
    const column = fields.get(fieldId);
    if (!column) {
      throw new IcebergError(
        'INVALID_ARGUMENT',
        `No ORC column for encryption field ID ${fieldId}`,
      );
    }
    if (
      typeof name !== 'string' ||
      !name.trim() ||
      !Number.isInteger(version) ||
      version < 0 ||
      version > 0xffffffff ||
      (algorithm !== 'aes-128-ctr' && algorithm !== 'aes-256-ctr')
    ) {
      throw new IcebergError(
        'INVALID_ARGUMENT',
        'Invalid ORC master key metadata',
      );
    }
    const last = lastColumn(column);
    for (let id = column.column; id <= last; id++) {
      if (columnVariants.has(id)) {
        throw new IcebergError(
          'INVALID_ARGUMENT',
          `Overlapping ORC encryption fields at field ID ${fieldId}`,
        );
      }
      columnVariants.set(id, index);
    }
    return { fieldId, name, version, algorithm, root: column.column, last };
  });
  if (!definitions.length) {
    throw new IcebergError(
      'INVALID_ARGUMENT',
      'Choose at least one ORC column encryption key',
    );
  }
  const generated = new Set<string>();
  const variants = await Promise.all(
    definitions.map(
      async ({ root, last, ...master }): Promise<OrcWriteEncryptionVariant> => {
        const getKey = async (
          purpose: 'data' | 'footer',
        ): Promise<LocalKey> => {
          const { key, encryptedKey } = await generateKey({
            ...master,
            provider,
            purpose,
          });
          if (
            !(key instanceof Uint8Array) ||
            key.length !== (master.algorithm === 'aes-128-ctr' ? 16 : 32) ||
            !(encryptedKey instanceof Uint8Array) ||
            !encryptedKey.length
          ) {
            throw new IcebergError(
              'ENCRYPTION_FAILED',
              'Invalid ORC local key material',
            );
          }
          const localKey = Buffer.from(key);
          const fingerprint = localKey.toString('hex');
          if (generated.has(fingerprint)) {
            throw new IcebergError(
              'ENCRYPTION_FAILED',
              'The ORC key provider reused a local key',
            );
          }
          generated.add(fingerprint);
          return { key: localKey, encryptedKey: Buffer.from(encryptedKey) };
        };
        const [data, footer] = await Promise.all([
          getKey('data'),
          getKey('footer'),
        ]);
        return {
          root,
          last,
          name: master.name,
          version: master.version,
          algorithm: master.algorithm,
          data,
          footer,
        };
      },
    ),
  );
  return { provider, variants, columnVariants };
}

export function encryptOrcStream(
  bytes: Buffer,
  column: number,
  kind: number,
  stripe: number,
  algorithm: OrcEncryptionAlgorithm,
  key: Uint8Array,
): Buffer {
  return createCipheriv(
    algorithm,
    key,
    orcStreamIv(column, kind, stripe),
  ).update(bytes);
}

export function orcWriteStream(
  kind: Stream,
  column: number,
  length: number,
): OrcProtoWriter {
  return new OrcProtoWriter().uint(1, kind).uint(2, column).uint(3, length);
}
