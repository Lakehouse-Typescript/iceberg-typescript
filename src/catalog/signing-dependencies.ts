import { loadOptionalDependency } from '../runtime/optional-dependency.js';

export async function loadSmithySigningDependencies() {
  const [{ Hash }, { HttpRequest }, { SignatureV4 }] = await Promise.all([
    loadOptionalDependency(
      '@smithy/hash-node',
      () => import('@smithy/hash-node'),
    ),
    loadOptionalDependency(
      '@smithy/protocol-http',
      () => import('@smithy/protocol-http'),
    ),
    loadOptionalDependency(
      '@smithy/signature-v4',
      () => import('@smithy/signature-v4'),
    ),
  ]);
  return { Hash, HttpRequest, SignatureV4 };
}
