import type {
  DeepReadonly,
  TableMetadata,
} from '../../metadata/types.js';
import type { Namespace, TableIdentifier } from '../types.js';

type Awaitable<Value> = Value | Promise<Value>;

export interface IcebergRestAuthorizationContext {
  request: Request;
  action: string;
  /** Verified caller identity resolved before the request body is read. */
  principal?: IcebergRestAuthorizationPrincipal;
  namespace?: Namespace;
  identifier?: TableIdentifier;
}

export interface IcebergRestAuthorizationPrincipal {
  id: string;
  roles?: readonly string[];
}

export type IcebergRestPrincipalResolver = (
  request: Request,
) => Awaitable<IcebergRestAuthorizationPrincipal | undefined>;

export type IcebergRestAuthorizer = (
  context: IcebergRestAuthorizationContext,
) => boolean | Promise<boolean>;

export type IcebergRestPrincipalAwareAuthorizer =
  IcebergRestAuthorizer & {
    resolvePrincipal?: IcebergRestPrincipalResolver;
    renameResourceGrants?: (
      from: IcebergRestGrantResource,
      to: IcebergRestGrantResource,
    ) => Promise<void>;
    removeResourceGrants?: (
      resource: IcebergRestGrantResource,
    ) => Promise<void>;
  };

export type IcebergRestStorageAccess = 'read-only' | 'read-write';

export interface IcebergRestStorageCredentialContext {
  request: Request;
  identifier: TableIdentifier;
  metadata: DeepReadonly<TableMetadata>;
  /** Maximum storage access granted for this table and request. */
  access: IcebergRestStorageAccess;
  planId?: string;
}

export interface IcebergRestOAuthTokenContext {
  request: Request;
  grantType: 'client_credentials';
  clientId: string;
  clientSecret: string;
  scope?: string;
}

export interface IcebergRestOAuthTokenGrant {
  accessToken: string;
  expiresIn: number;
  scope?: string;
}

export interface IcebergRestOAuthTokenFailure {
  error: 'invalid_client' | 'unauthorized_client' | 'invalid_scope';
  errorDescription?: string;
}

export type IcebergRestGrantSubject =
  | { type: 'principal'; id: string }
  | { type: 'role'; id: string }
  | { type: 'catalog-role'; id: string };

export type IcebergRestGrantResource =
  | { type: 'catalog' }
  | { type: 'namespace'; namespace: Namespace }
  | {
    type: 'table' | 'view' | 'function';
    identifier: TableIdentifier;
  };

export interface IcebergRestGrant {
  catalogId: string;
  subject: IcebergRestGrantSubject;
  resource: IcebergRestGrantResource;
  action: string;
}

export interface IcebergRestAuthorizationGrantChanges {
  catalogId: string;
  writes: readonly IcebergRestGrant[];
  deletes: readonly IcebergRestGrant[];
}

export interface IcebergRestAuthorizationGrantPageQuery {
  catalogId: string;
  resource: IcebergRestGrantResource;
  pageToken: string;
  pageSize: number;
}

export interface IcebergRestAuthorizationGrantPage {
  grants: readonly IcebergRestGrant[];
  nextPageToken: string | null;
}

export interface IcebergRestAuthorizationAuditEvent {
  id: string;
  occurredAt: number;
  catalogId: string;
  projectId?: string;
  warehouseId?: string;
  principal: IcebergRestAuthorizationPrincipal;
  action: string;
  resources: readonly IcebergRestGrantResource[];
  outcome: 'allowed' | 'denied' | 'error';
}

export interface IcebergRestAuthorizationAuditQuery {
  catalogId: string;
  pageToken: string;
  pageSize: number;
  principalId?: string;
  action?: string;
  outcome?: IcebergRestAuthorizationAuditEvent['outcome'];
}

export interface IcebergRestAuthorizationAuditPage {
  events: readonly IcebergRestAuthorizationAuditEvent[];
  nextPageToken: string | null;
}

export interface IcebergRestAuthorizationAuditStore {
  record(event: IcebergRestAuthorizationAuditEvent): Promise<void>;
  list(
    query: IcebergRestAuthorizationAuditQuery,
  ): Promise<IcebergRestAuthorizationAuditPage>;
}

export interface IcebergRestAuthorizationCheck {
  catalogId: string;
  principal: IcebergRestAuthorizationPrincipal;
  catalogRoleIds?: readonly string[];
  resources: readonly IcebergRestGrantResource[];
  action: string;
}

export interface IcebergRestAuthorizationStore {
  grant(grant: IcebergRestGrant): Promise<void>;
  revoke(grant: IcebergRestGrant): Promise<boolean>;
  list(catalogId: string): Promise<IcebergRestGrant[]>;
  isAllowed(check: IcebergRestAuthorizationCheck): Promise<boolean>;
  renameResourceGrants?(
    catalogId: string,
    from: IcebergRestGrantResource,
    to: IcebergRestGrantResource,
  ): Promise<void>;
  removeResourceGrants?(
    catalogId: string,
    resource: IcebergRestGrantResource,
  ): Promise<void>;
  isAllowedWithCatalogRoles?(
    check: IcebergRestAuthorizationCheck,
    identityRoleIds: readonly string[],
  ): Promise<boolean>;
}

export interface IcebergRestGrantManagementStore
  extends IcebergRestAuthorizationStore
{
  apply(changes: IcebergRestAuthorizationGrantChanges): Promise<void>;
  listResource(
    query: IcebergRestAuthorizationGrantPageQuery,
  ): Promise<IcebergRestAuthorizationGrantPage>;
}

export interface IcebergRestCatalogRole {
  catalogId: string;
  id: string;
  properties: Readonly<Record<string, string>>;
  createdAt: number;
  lastUpdatedAt: number;
  entityVersion: number;
}

export interface IcebergRestCatalogRoleStore {
  createCatalogRole(input: {
    catalogId: string;
    id: string;
    properties?: Readonly<Record<string, string>>;
  }): Promise<IcebergRestCatalogRole>;
  listCatalogRoles(catalogId: string): Promise<IcebergRestCatalogRole[]>;
  getCatalogRole(
    catalogId: string,
    roleId: string,
  ): Promise<IcebergRestCatalogRole | undefined>;
  updateCatalogRole(input: {
    catalogId: string;
    id: string;
    currentVersion: number;
    properties: Readonly<Record<string, string>>;
  }): Promise<IcebergRestCatalogRole>;
  deleteCatalogRole(catalogId: string, roleId: string): Promise<boolean>;
  bindIdentityRole(
    catalogId: string,
    roleId: string,
    identityRoleId: string,
  ): Promise<void>;
  unbindIdentityRole(
    catalogId: string,
    roleId: string,
    identityRoleId: string,
  ): Promise<boolean>;
  listIdentityRoles(catalogId: string, roleId: string): Promise<string[]>;
  resolveCatalogRoleIds(
    catalogId: string,
    identityRoleIds: readonly string[],
  ): Promise<string[]>;
}
