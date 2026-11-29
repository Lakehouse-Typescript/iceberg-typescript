import { IcebergError, missingDependency } from '../../../errors.js';
import type { SignatureV4 } from '@smithy/signature-v4';
import { nullPrototypeRecord } from '../../../metadata/index.js';
import type { RestCatalogOptions } from '../types.js';
import type { S3FileIOOptions } from '../../../io/s3/types.js';

export interface GlueCatalogOptions extends Omit<
  RestCatalogOptions,
  'warehouse' | 'token' | 'oauth2'
> {
  region: string;
  warehouse: string;
  credentials?: S3FileIOOptions['credentials'];
  endpoint?: string | URL;
}

export type GlueRequestSigner = (
  url: URL,
  method: string,
  headers: Headers,
  body?: string,
) => Promise<Headers>;

async function glueDependency<T>(
  name: string,
  load: () => Promise<T>,
): Promise<T> {
  try {
    return await load();
  } catch (error) {
    throw missingDependency(error, name);
  }
}

async function loadGlueSigning() {
  const [{ Hash }, { HttpRequest }, { SignatureV4 }] = await Promise.all([
    glueDependency('@smithy/hash-node', () => import('@smithy/hash-node')),
    glueDependency(
      '@smithy/protocol-http', () => import('@smithy/protocol-http'),
    ),
    glueDependency(
      '@smithy/signature-v4', () => import('@smithy/signature-v4'),
    ),
  ]);
  return { Hash, HttpRequest, SignatureV4 };
}

let glueSigning: ReturnType<typeof loadGlueSigning> | undefined;

export function glueConnection({
  region,
  warehouse,
  endpoint,
  credentials,
  s3,
  ...options
}: GlueCatalogOptions): {
  endpoint: string | URL;
  settings: RestCatalogOptions;
  sign: GlueRequestSigner;
} {
  if (!/^[a-z]{2}(?:-[a-z0-9]+)+-\d+$/.test(region)) {
    throw new IcebergError('INVALID_ARGUMENT', 'Invalid AWS region');
  }
  if (!warehouse.trim()) {
    throw new IcebergError(
      'INVALID_ARGUMENT',
      'An AWS Glue catalog ID is required',
    );
  }
  const domain = region.startsWith('cn-')
    ? 'amazonaws.com.cn'
    : 'amazonaws.com';
  let defaultCredentials:
    | Promise<
        ReturnType<
          typeof import('@aws-sdk/credential-provider-node').defaultProvider
        >
      >
    | undefined;
  const provider =
    credentials ??
    (async () => {
      const resolve = await (defaultCredentials ??=
        glueDependency('@aws-sdk/credential-provider-node', () =>
          import('@aws-sdk/credential-provider-node')
        ).then(({ defaultProvider }) => defaultProvider()));
      return resolve();
    });
  let signer: SignatureV4 | undefined;
  const sign: GlueRequestSigner = async (url, method, headers, body) => {
    const { Hash, HttpRequest, SignatureV4 } = await (glueSigning ??=
      loadGlueSigning());
    signer ??= new SignatureV4({
      service: 'glue',
      region,
      credentials:
        typeof provider === 'function' ? async () => provider() : provider,
      sha256: Hash.bind(null, 'sha256'),
    });
    const query = nullPrototypeRecord<string[]>();
    for (const [key, value] of url.searchParams) {
      (query[key] ??= []).push(value);
    }
    const request = new HttpRequest({
      protocol: url.protocol,
      hostname: url.hostname,
      ...(url.port && { port: Number(url.port) }),
      method,
      path: url.pathname,
      query,
      body,
      headers: { ...Object.fromEntries(headers), host: url.host },
    });
    return new Headers((await signer.sign(request)).headers);
  };
  const settings: RestCatalogOptions = {
    ...options,
    warehouse,
    s3: { region, credentials: provider, ...s3 },
  };
  return {
    endpoint: endpoint ?? `https://glue.${region}.${domain}/iceberg`,
    settings,
    sign,
  };
}
