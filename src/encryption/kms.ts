import { IcebergError } from '../errors.js';
import type { EncryptionWriteOptions } from './index.js';

type AwsEncryptionAlgorithm =
  'SYMMETRIC_DEFAULT' | 'RSAES_OAEP_SHA_1' | 'RSAES_OAEP_SHA_256' | 'SM2PKE';

interface AwsKeyOperation {
  KeyId: string;
  EncryptionAlgorithm: AwsEncryptionAlgorithm;
}

interface AwsKeyManagementService {
  encrypt(
    input: AwsKeyOperation & { Plaintext: Uint8Array },
  ): Promise<{ CiphertextBlob?: Uint8Array | undefined }>;
  decrypt(
    input: AwsKeyOperation & { CiphertextBlob: Uint8Array },
  ): Promise<{ Plaintext?: Uint8Array | undefined }>;
  generateDataKey?(input: { KeyId: string; NumberOfBytes: number }): Promise<{
    Plaintext?: Uint8Array | undefined;
    CiphertextBlob?: Uint8Array | undefined;
  }>;
}

interface GcpKeyManagementService {
  encrypt(input: {
    name: string;
    plaintext: Uint8Array;
  }): Promise<
    readonly [
      { ciphertext?: Uint8Array | string | null | undefined },
      ...unknown[],
    ]
  >;
  decrypt(input: {
    name: string;
    ciphertext: Uint8Array;
  }): Promise<
    readonly [
      { plaintext?: Uint8Array | string | null | undefined },
      ...unknown[],
    ]
  >;
}

export interface AwsKeyManagementOptions {
  encryptionAlgorithm?: AwsEncryptionAlgorithm;
  /** Allow GenerateDataKey when using a symmetric key. Defaults to true. */
  generateDataKey?: boolean;
}

type AzureKeyWrapAlgorithm =
  | 'A128KW'
  | 'A192KW'
  | 'A256KW'
  | 'RSA-OAEP'
  | 'RSA-OAEP-256'
  | 'RSA1_5'
  | 'CKM_AES_KEY_WRAP'
  | 'CKM_AES_KEY_WRAP_PAD';

interface AzureCryptographyClient {
  wrapKey(
    algorithm: AzureKeyWrapAlgorithm,
    key: Uint8Array,
  ): Promise<{ result: Uint8Array }>;
  unwrapKey(
    algorithm: AzureKeyWrapAlgorithm,
    key: Uint8Array,
  ): Promise<{ result: Uint8Array }>;
}

export interface AzureKeyManagementOptions {
  /** Defaults to RSA-OAEP-256, as in Iceberg Java. */
  keyWrapAlgorithm?: AzureKeyWrapAlgorithm;
}

interface AliyunKeyManagementService<EncryptRequest, DecryptRequest> {
  encrypt(request: EncryptRequest): Promise<{
    body?: { ciphertextBlob?: string | undefined } | undefined;
  }>;
  decrypt(request: DecryptRequest): Promise<{
    body?: { keyId?: string | undefined; plaintext?: string | undefined }
      | undefined;
  }>;
}

interface AliyunKeyRequests<EncryptRequest, DecryptRequest> {
  EncryptRequest: new (
    input: { keyId: string; plaintext: string },
  ) => EncryptRequest;
  DecryptRequest: new (input: { ciphertextBlob: string }) => DecryptRequest;
}

function keyBytes(
  value: Uint8Array | string | null | undefined,
  label: string,
): Uint8Array {
  if (typeof value === 'string') {
    const decoded = Buffer.from(value, 'base64');
    const canonical = decoded.toString('base64');
    if (
      decoded.byteLength &&
      (value === canonical || value === canonical.replace(/=+$/, ''))
    ) {
      return decoded;
    }
  } else if (value instanceof Uint8Array && value.byteLength) {
    return value;
  }
  throw new IcebergError(
    'INVALID_RESPONSE',
    `Missing or invalid ${label} from KMS`,
  );
}

/** Adapts a caller-managed AWS SDK v3 KMS instance. */
export function createAwsKeyManagementClient(
  client: AwsKeyManagementService,
  options: AwsKeyManagementOptions = {},
): EncryptionWriteOptions {
  const encryptionAlgorithm =
    options.encryptionAlgorithm ?? 'SYMMETRIC_DEFAULT';
  const generate =
    encryptionAlgorithm === 'SYMMETRIC_DEFAULT' &&
    options.generateDataKey !== false
      ? client.generateDataKey?.bind(client)
      : undefined;
  return {
    async wrapKey(plaintext, keyId) {
      return keyBytes(
        (await client.encrypt({
          KeyId: keyId,
          EncryptionAlgorithm: encryptionAlgorithm,
          Plaintext: plaintext,
        })).CiphertextBlob,
        'ciphertext',
      );
    },
    async unwrapKey(ciphertext, keyId) {
      return keyBytes(
        (await client.decrypt({
          KeyId: keyId,
          EncryptionAlgorithm: encryptionAlgorithm,
          CiphertextBlob: ciphertext,
        })).Plaintext,
        'plaintext',
      );
    },
    ...(generate && {
      async generateKey(keyId: string, numberOfBytes: number) {
        const { Plaintext: plaintext, CiphertextBlob: ciphertext } =
          await generate({ KeyId: keyId, NumberOfBytes: numberOfBytes });
        return {
          key: keyBytes(plaintext, 'generated key'),
          wrapped: keyBytes(ciphertext, 'ciphertext'),
        };
      },
    }),
  };
}

/** Adapts a caller-managed Google Cloud KeyManagementServiceClient instance. */
export function createGcpKeyManagementClient(
  client: GcpKeyManagementService,
): EncryptionWriteOptions {
  return {
    async wrapKey(plaintext, name) {
      const [result] = await client.encrypt({ name, plaintext });
      return keyBytes(result?.ciphertext, 'ciphertext');
    },
    async unwrapKey(ciphertext, name) {
      const [result] = await client.decrypt({ name, ciphertext });
      return keyBytes(result?.plaintext, 'plaintext');
    },
  };
}

/** Adapts caller-managed Key Vault cryptography clients by wrapping key ID. */
export function createAzureKeyManagementClient(
  clientForKey: (keyId: string) => AzureCryptographyClient,
  { keyWrapAlgorithm = 'RSA-OAEP-256' }: AzureKeyManagementOptions = {},
): EncryptionWriteOptions {
  return {
    async wrapKey(key, keyId) {
      const { result } = await clientForKey(keyId).wrapKey(
        keyWrapAlgorithm, key,
      );
      return keyBytes(result, 'ciphertext');
    },
    async unwrapKey(key, keyId) {
      const { result } = await clientForKey(keyId).unwrapKey(
        keyWrapAlgorithm, key,
      );
      return keyBytes(result, 'plaintext');
    },
  };
}

/** Adapts a caller-managed @alicloud/kms20160120 client and request models. */
export function createAliyunKeyManagementClient<EncryptRequest, DecryptRequest>(
  client: AliyunKeyManagementService<EncryptRequest, DecryptRequest>,
  requests: AliyunKeyRequests<EncryptRequest, DecryptRequest>,
): EncryptionWriteOptions {
  return {
    async wrapKey(key, keyId) {
      const { body } = await client.encrypt(new requests.EncryptRequest({
        keyId,
        plaintext: Buffer.from(key).toString('base64'),
      }));
      return keyBytes(body?.ciphertextBlob, 'ciphertext');
    },
    async unwrapKey(key, keyId) {
      const { body } = await client.decrypt(new requests.DecryptRequest({
        ciphertextBlob: Buffer.from(key).toString('base64'),
      }));
      // Aliases can move to another key after an earlier write.
      const expected = keyId.replace(/^acs:kms:[^:]*:[^:]*:key\//, '');
      if (!/^(?:acs:kms:[^:]*:[^:]*:)?alias\//.test(keyId) &&
        body?.keyId !== expected) {
        throw new IcebergError(
          'INVALID_RESPONSE',
          'Aliyun KMS decrypted with a different wrapping key',
        );
      }
      return keyBytes(body?.plaintext, 'plaintext');
    },
  };
}
