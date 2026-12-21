import type { RewriteManifestsOptions } from 'iceberg-typescript/maintenance';

export const rewriteOptions = {
  skipIfOptimal: true,
  targetSizeBytes: 1024,
} satisfies RewriteManifestsOptions;

type ExpectFalse<T extends false> = T;
export type RejectStringSkipSetting = ExpectFalse<
  { skipIfOptimal: string } extends RewriteManifestsOptions ? true : false
>;
