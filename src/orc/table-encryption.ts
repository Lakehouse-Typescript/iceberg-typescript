import { IcebergError } from '../errors.js';
import { createHash } from 'node:crypto';
import { isDeepStrictEqual } from 'node:util';
import { fieldPath } from '../metadata/schema/fields.js';
import { fileFields } from '../values/file-value.js';
import {
  array,
  integer,
  object,
  parseIcebergJson,
  string,
  transformSourceIds,
} from '../metadata/index.js';
import type {
  IcebergType,
  PartitionSpec,
  Schema,
  TableMetadata,
} from '../metadata/index.js';
import type {
  OrcColumnEncryptionKey,
  OrcColumnEncryptionOptions,
} from './write/encryption.js';

const property = 'write.orc.column-encryption';
type KeyGenerator = OrcColumnEncryptionOptions['generateKey'];
type OrcTablePolicy = Pick<OrcColumnEncryptionOptions, 'provider' | 'keys'>;
export type TableOrcEncryptionOptions =
  Pick<OrcColumnEncryptionOptions, 'generateKey'> | OrcColumnEncryptionOptions;

export function orcTablePolicy(
  table: TableMetadata,
): OrcTablePolicy | undefined {
  const value = table.properties?.[property];
  if (value === undefined) {
    return;
  }
  const rule = object(parseIcebergJson(value), 'ORC table encryption policy');
  const provider = integer(rule.provider, 'ORC key provider kind');
  if (
    provider !== 0 &&
    provider !== 1 &&
    provider !== 2 &&
    provider !== 3 &&
    provider !== 4
  ) {
    throw new IcebergError('INVALID_METADATA', 'Invalid ORC key provider kind');
  }
  const keys = array(rule.keys, 'ORC table encryption keys').map(
    (item): OrcColumnEncryptionKey => {
      const key = object(item, 'ORC table encryption key');
      const algorithm = string(key.algorithm, 'ORC key algorithm');
      if (algorithm !== 'aes-128-ctr' && algorithm !== 'aes-256-ctr') {
        throw new IcebergError('INVALID_METADATA', 'Invalid ORC key algorithm');
      }
      return {
        fieldId: integer(key.fieldId, 'ORC encryption field ID'),
        name: string(key.name, 'ORC key name'),
        version: integer(key.version, 'ORC key version'),
        algorithm,
      };
    },
  );
  if (!keys.length) {
    throw new IcebergError(
      'INVALID_METADATA',
      'Choose at least one ORC column encryption key',
    );
  }
  return { provider, keys };
}

export function orcPrivateFields(
  schema: Schema,
  keys: readonly OrcColumnEncryptionKey[],
): Set<number> {
  const ids = new Set<number>();
  function add(id: number, type: IcebergType): void {
    ids.add(id);
    if (type === 'file') {
      for (const field of fileFields(id)) {
        add(field.id, field.type);
      }
    } else if (typeof type !== 'string') {
      if (type.type === 'struct') {
        for (const field of type.fields) {
          add(field.id, field.type);
        }
      } else if (type.type === 'list') {
        add(type['element-id'], type.element);
      } else {
        add(type['key-id'], type.key);
        add(type['value-id'], type.value);
      }
    }
  }
  for (const key of keys) {
    const path = fieldPath(schema.fields, key.fieldId);
    const field = path?.at(-1);
    if (!path || !field) {
      throw new IcebergError(
        'INVALID_METADATA',
        `No ORC column for encryption field ID ${key.fieldId}`,
      );
    }
    for (const parent of path) {
      ids.add(parent.id);
    }
    add(field.id, field.type);
  }
  return ids;
}

export function assertExternalDataFilesAllowed(table: TableMetadata): void {
  if (orcTablePolicy(table)) {
    throw new IcebergError(
      'INVALID_OPERATION',
      'ORC table encryption policy requires data files written by this ' +
        'table writer',
    );
  }
}

function sortedKeys(
  keys: readonly OrcColumnEncryptionKey[],
): OrcColumnEncryptionKey[] {
  return keys.toSorted((left, right) => left.fieldId - right.fieldId);
}

export function sameOrcTablePolicy(
  left: TableMetadata,
  right: TableMetadata,
): boolean {
  if (left.properties?.[property] === right.properties?.[property]) {
    return true;
  }
  const a = orcTablePolicy(left);
  const b = orcTablePolicy(right);
  return (
    a !== undefined &&
    b !== undefined &&
    a.provider === b.provider &&
    isDeepStrictEqual(sortedKeys(a.keys), sortedKeys(b.keys))
  );
}

export function orcTableWriteEncryption(
  table: TableMetadata,
  schema: Schema,
  spec: PartitionSpec,
  options?: TableOrcEncryptionOptions,
):
  | { keys: OrcColumnEncryptionOptions; privateFields: ReadonlySet<number> }
  | undefined {
  const policy = orcTablePolicy(table);
  if (!policy && !options) {
    return;
  }
  const keyGenerator = options?.generateKey;
  if (!keyGenerator) {
    throw new IcebergError(
      'ENCRYPTION_FAILED',
      'ORC table encryption policy requires orcEncryption.generateKey',
    );
  }
  if (
    policy &&
    options && 'keys' in options &&
    (options.provider !== policy.provider ||
      !isDeepStrictEqual(sortedKeys(options.keys), sortedKeys(policy.keys)))
  ) {
    throw new IcebergError(
      'ENCRYPTION_FAILED',
      'ORC encryption keys do not match the table policy',
    );
  }
  let configuration: OrcColumnEncryptionOptions;
  if (policy) {
    configuration = { ...policy, generateKey: keyGenerator };
  } else if (options && 'keys' in options) {
    configuration = options;
  } else {
    throw new IcebergError(
      'INVALID_ARGUMENT',
      'ORC encryption requires key definitions without a table policy',
    );
  }
  const privateFields = orcPrivateFields(schema, configuration.keys);
  if (
    spec.fields.some(
      (field) =>
        field.transform !== 'void' &&
        transformSourceIds(field).some((id) => privateFields.has(id)),
    )
  ) {
    throw new IcebergError(
      'INVALID_OPERATION',
      'ORC encryption cannot protect a field used to publish partition values',
    );
  }
  const generated = new Set<string>();
  const generateKey: KeyGenerator = async (request) => {
    const result = await keyGenerator(request);
    const fingerprint = createHash('sha256').update(result.key).digest('hex');
    if (generated.has(fingerprint)) {
      throw new IcebergError(
        'ENCRYPTION_FAILED',
        'The ORC key provider reused a local key',
      );
    }
    generated.add(fingerprint);
    return result;
  };
  return { keys: { ...configuration, generateKey }, privateFields };
}
