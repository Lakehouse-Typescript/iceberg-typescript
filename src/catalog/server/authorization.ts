import { randomUUID } from 'node:crypto';
import { catalogError } from '../errors.js';
import { isRecord } from '../../metadata/values.js';
import type { Namespace, TableIdentifier } from '../types.js';
import type {
  IcebergRestAuthorizationCheck,
  IcebergRestAuthorizationContext,
  IcebergRestPrincipalAwareAuthorizer,
  IcebergRestAuthorizationPrincipal,
  IcebergRestAuthorizationAuditStore,
  IcebergRestAuthorizationStore,
  IcebergRestCatalogRoleStore,
  IcebergRestGrant,
  IcebergRestGrantResource,
  IcebergRestGrantSubject,
} from './types.js';

type Awaitable<Value> = Value | Promise<Value>;
const maxPrincipalRoles = 256;
const maxAuthorizationResources = 256;

export interface IcebergRestRBACOptions {
  catalogId: string;
  store: IcebergRestAuthorizationStore;
  catalogRoleStore?: Pick<
    IcebergRestCatalogRoleStore,
    'resolveCatalogRoleIds'
  >;
  auditStore?: IcebergRestAuthorizationAuditStore;
  resolvePrincipal: (
    request: Request,
  ) => Awaitable<IcebergRestAuthorizationPrincipal | undefined>;
}

export function createIcebergRestRBACAuthorizer(
  options: IcebergRestRBACOptions,
): IcebergRestPrincipalAwareAuthorizer {
  if (!options.catalogId || !options.catalogId.trim()) {
    throw catalogError('INVALID_ARGUMENT', 'Invalid authorization catalog');
  }
  const authorize = async (context: IcebergRestAuthorizationContext) => {
    const principal = context.principal ??
      await options.resolvePrincipal(context.request);
    if (principal === undefined) {
      throw catalogError(
        'AUTHENTICATION_FAILED', 'A catalog principal is required',
      );
    }
    if (!validPrincipal(principal)) {
      throw catalogError(
        'AUTHENTICATION_FAILED', 'Invalid catalog principal',
      );
    }
    const checkPrincipal = {
      id: principal.id,
      ...(principal.roles !== undefined && { roles: [...principal.roles] }),
    };
    const resources = authorizationResources(context).map(
      copyAuthorizationResource,
    );
    const check: IcebergRestAuthorizationCheck = {
      catalogId: options.catalogId,
      principal: checkPrincipal,
      resources,
      action: context.action,
    };
    let allowed: boolean;
    try {
      const sharedRoleStore = options.catalogRoleStore === undefined ||
        Object.is(options.catalogRoleStore, options.store);
      if (options.store.isAllowedWithCatalogRoles && sharedRoleStore) {
        allowed = await options.store.isAllowedWithCatalogRoles(
          check,
          principal.roles ?? [],
        );
      } else {
        const catalogRoleIds = principal.roles?.length &&
            options.catalogRoleStore
          ? await options.catalogRoleStore.resolveCatalogRoleIds(
            options.catalogId,
            principal.roles,
          )
          : [];
        check.catalogRoleIds = catalogRoleIds;
        allowed = await options.store.isAllowed(check);
      }
    } catch (error) {
      await recordAuthorizationDecision(
        options.auditStore,
        options.catalogId,
        checkPrincipal,
        context.action,
        resources,
        'error',
      );
      throw error;
    }
    await recordAuthorizationDecision(
      options.auditStore,
      options.catalogId,
      checkPrincipal,
      context.action,
      resources,
      allowed ? 'allowed' : 'denied',
    );
    return allowed;
  };
  const renameResourceGrants = (
    from: IcebergRestGrantResource,
    to: IcebergRestGrantResource,
  ) => renameAuthorizationResourceGrants(
    options.store, options.catalogId, from, to,
  );
  const removeResourceGrants = (resource: IcebergRestGrantResource) =>
    removeAuthorizationResourceGrants(
      options.store, options.catalogId, resource,
    );
  return Object.assign(authorize, {
    resolvePrincipal: options.resolvePrincipal,
    renameResourceGrants,
    removeResourceGrants,
  });
}

export async function renameAuthorizationResourceGrants(
  store: IcebergRestAuthorizationStore,
  catalogId: string,
  from: IcebergRestGrantResource,
  to: IcebergRestGrantResource,
): Promise<void> {
  validateAuthorizationCatalogId(catalogId);
  const fromKey = authorizationResourceKey(from);
  const toKey = authorizationResourceKey(to);
  if (fromKey === toKey) {
    return;
  }
  if (store.renameResourceGrants) {
    await store.renameResourceGrants(catalogId, from, to);
    return;
  }

  const grants = (await store.list(catalogId)).filter((grant) =>
    authorizationResourceKey(grant.resource) === fromKey
  );
  await removeAuthorizationResourceGrants(store, catalogId, to);
  await removeAuthorizationResourceGrants(store, catalogId, from);
  for (const grant of grants) {
    await store.grant({ ...grant, resource: copyAuthorizationResource(to) });
  }
}

export async function removeAuthorizationResourceGrants(
  store: IcebergRestAuthorizationStore,
  catalogId: string,
  resource: IcebergRestGrantResource,
): Promise<void> {
  validateAuthorizationCatalogId(catalogId);
  const resourceKey = authorizationResourceKey(resource);
  if (store.removeResourceGrants) {
    await store.removeResourceGrants(catalogId, resource);
    return;
  }
  const grants = (await store.list(catalogId)).filter((grant) =>
    authorizationResourceKey(grant.resource) === resourceKey
  );
  for (const grant of grants) {
    await store.revoke(grant);
  }
}

function validateAuthorizationCatalogId(catalogId: string): void {
  if (typeof catalogId !== 'string' || !catalogId.trim()) {
    throw catalogError('INVALID_ARGUMENT', 'Invalid authorization catalog');
  }
}

async function recordAuthorizationDecision(
  store: IcebergRestAuthorizationAuditStore | undefined,
  catalogId: string,
  principal: IcebergRestAuthorizationPrincipal,
  action: string,
  resources: readonly IcebergRestGrantResource[],
  outcome: 'allowed' | 'denied' | 'error',
): Promise<void> {
  if (!store) {
    return;
  }
  await store.record({
    id: randomUUID(),
    occurredAt: Date.now(),
    catalogId,
    principal: {
      id: principal.id,
      ...(principal.roles !== undefined && { roles: [...principal.roles] }),
    },
    action,
    resources: resources.map(copyAuthorizationResource),
    outcome,
  });
}

export function copyAuthorizationResource(
  resource: IcebergRestGrantResource,
): IcebergRestGrantResource {
  switch (resource.type) {
    case 'catalog':
      return { type: 'catalog' };
    case 'namespace':
      return { type: 'namespace', namespace: [...resource.namespace] };
    case 'table':
    case 'view':
    case 'function':
      return {
        type: resource.type,
        identifier: {
          namespace: [...resource.identifier.namespace],
          name: resource.identifier.name,
        },
      };
  }
}

export function normalizeAuthorizationResource(
  resource: IcebergRestGrantResource,
): IcebergRestGrantResource {
  authorizationResourceKey(resource);
  return copyAuthorizationResource(resource);
}

export function authorizationSubjectKey(
  subject: IcebergRestGrantSubject,
): string {
  validateSubject(subject);
  return JSON.stringify([subject.type, subject.id]);
}

export function decodeAuthorizationSubjectKey(
  value: string,
): IcebergRestGrantSubject {
  let parsed: unknown;
  try {
    parsed = JSON.parse(value);
  } catch (cause) {
    throw catalogError(
      'INTERNAL_ERROR', 'Invalid stored authorization subject', { cause },
    );
  }
  const parts = unknownArray(parsed);
  if (
    !parts || parts.length !== 2 ||
    (parts[0] !== 'principal' && parts[0] !== 'role' &&
      parts[0] !== 'catalog-role') ||
    typeof parts[1] !== 'string' || !parts[1]
  ) {
    throw catalogError(
      'INTERNAL_ERROR', 'Invalid stored authorization subject',
    );
  }
  return { type: parts[0], id: parts[1] };
}

export function authorizationResourceKey(
  resource: IcebergRestGrantResource,
): string {
  if (!resource || typeof resource !== 'object') {
    throw catalogError('INVALID_ARGUMENT', 'Invalid grant resource');
  }
  switch (resource.type) {
    case 'catalog':
      return 'catalog';
    case 'namespace':
      validateNamespace(resource.namespace);
      return 'namespace:' + JSON.stringify(resource.namespace);
    case 'table':
    case 'view':
    case 'function':
      validateIdentifier(resource.identifier);
      return resource.type + ':' + JSON.stringify([
        ...resource.identifier.namespace,
        resource.identifier.name,
      ]);
  }
}

export function decodeAuthorizationResourceKey(
  value: string,
): IcebergRestGrantResource {
  if (value === 'catalog') {
    return { type: 'catalog' };
  }
  const separator = value.indexOf(':');
  const type = value.slice(0, separator);
  let parsed: unknown;
  try {
    parsed = JSON.parse(value.slice(separator + 1));
  } catch (cause) {
    throw catalogError(
      'INTERNAL_ERROR', 'Invalid stored authorization resource', { cause },
    );
  }
  const parts = stringArray(parsed);
  if (!parts) {
    throw catalogError(
      'INTERNAL_ERROR', 'Invalid stored authorization resource',
    );
  }
  if (type === 'namespace') {
    validateNamespace(parts);
    return { type, namespace: parts };
  }
  if (
    type === 'table' || type === 'view' || type === 'function'
  ) {
    const name = parts.at(-1);
    if (parts.length < 2 || name === undefined) {
      throw catalogError(
        'INTERNAL_ERROR', 'Invalid stored authorization resource',
      );
    }
    const identifier = {
      namespace: parts.slice(0, -1),
      name,
    };
    validateIdentifier(identifier);
    return { type, identifier };
  }
  throw catalogError(
    'INTERNAL_ERROR', 'Invalid stored authorization resource',
  );
}

export function validateIcebergRestGrant(grant: IcebergRestGrant): void {
  if (!grant || typeof grant !== 'object') {
    throw catalogError('INVALID_ARGUMENT', 'Invalid authorization grant');
  }
  if (typeof grant.catalogId !== 'string' || !grant.catalogId.trim()) {
    throw catalogError('INVALID_ARGUMENT', 'Invalid grant catalog ID');
  }
  validateSubject(grant.subject);
  authorizationResourceKey(grant.resource);
  if (
    typeof grant.action !== 'string' || !grant.action.trim() ||
    grant.action.length > 255
  ) {
    throw catalogError('INVALID_ARGUMENT', 'Invalid grant action');
  }
}

export function authorizationCheckKeys(
  check: IcebergRestAuthorizationCheck,
): {
  catalogId: string;
  subjectKeys: string[];
  resourceKeys: string[];
  actions: string[];
} {
  if (!check || typeof check !== 'object') {
    throw catalogError('INVALID_ARGUMENT', 'Invalid authorization check');
  }
  if (typeof check.catalogId !== 'string' || !check.catalogId.trim()) {
    throw catalogError('INVALID_ARGUMENT', 'Invalid authorization catalog');
  }
  if (!check.principal || typeof check.principal !== 'object') {
    throw catalogError(
      'INVALID_ARGUMENT', 'Invalid authorization principal',
    );
  }
  if (!validPrincipal(check.principal)) {
    throw catalogError(
      'INVALID_ARGUMENT', 'Invalid authorization principal',
    );
  }
  if (typeof check.action !== 'string' || !check.action.trim()) {
    throw catalogError('INVALID_ARGUMENT', 'Invalid authorization action');
  }
  if (
    !Array.isArray(check.resources) ||
    check.resources.length > maxAuthorizationResources
  ) {
    throw catalogError(
      'INVALID_ARGUMENT', 'Too many authorization resources',
    );
  }
  if (
    check.catalogRoleIds !== undefined &&
    (!isStringArray(check.catalogRoleIds) ||
      check.catalogRoleIds.length > maxPrincipalRoles ||
      check.catalogRoleIds.some((id) =>
        typeof id !== 'string' || !id.trim() || id.length > 256
      ))
  ) {
    throw catalogError('INVALID_ARGUMENT', 'Invalid catalog role IDs');
  }
  const subjectKeys = [
    authorizationSubjectKey({ type: 'principal', id: check.principal.id }),
    ...(check.principal.roles ?? []).map((id) =>
      authorizationSubjectKey({ type: 'role', id }),
    ),
    ...(check.catalogRoleIds ?? []).map((id) =>
      authorizationSubjectKey({ type: 'catalog-role', id }),
    ),
  ];
  const parts = check.action.split('.');
  if (parts.length > 16) {
    throw catalogError('INVALID_ARGUMENT', 'Invalid authorization action');
  }
  const actions = [check.action];
  for (let length = 1; length < parts.length; length += 1) {
    actions.push(parts.slice(0, length).join('.') + '.*');
  }
  actions.push('*');
  return {
    catalogId: check.catalogId,
    subjectKeys: [...new Set(subjectKeys)],
    resourceKeys: [...new Set(
      check.resources.map(authorizationResourceKey),
    )],
    actions: [...new Set(actions)],
  };
}

function isStringArray(value: unknown): value is readonly string[] {
  if (!Array.isArray(value)) {
    return false;
  }
  const entries: unknown[] = value;
  return entries.every((entry) => typeof entry === 'string');
}

function validateSubject(subject: IcebergRestGrantSubject): void {
  if (
    !subject ||
    (subject.type !== 'principal' && subject.type !== 'role' &&
      subject.type !== 'catalog-role') ||
    typeof subject.id !== 'string' || !subject.id.trim()
  ) {
    throw catalogError('INVALID_ARGUMENT', 'Invalid grant subject');
  }
}

function validPrincipal(
  value: unknown,
): value is IcebergRestAuthorizationPrincipal {
  if (!isRecord(value)) {
    return false;
  }
  const id = Reflect.get(value, 'id');
  const roles = Reflect.get(value, 'roles');
  return typeof id === 'string' && Boolean(id.trim()) &&
    (roles === undefined || validRoles(roles));
}

function validRoles(value: unknown): value is readonly string[] {
  const roles = unknownArray(value);
  return roles !== undefined && roles.length <= maxPrincipalRoles &&
    roles.every((role) => typeof role === 'string' && Boolean(role.trim()));
}

function unknownArray(value: unknown): unknown[] | undefined {
  if (!Array.isArray(value)) {
    return;
  }
  const items: unknown[] = value;
  return items;
}

function stringArray(value: unknown): string[] | undefined {
  const items = unknownArray(value);
  if (!items) {
    return;
  }
  const values: string[] = [];
  for (const item of items) {
    if (typeof item !== 'string') {
      return;
    }
    values.push(item);
  }
  return values;
}

function validateNamespace(namespace: Namespace): void {
  const parts = stringArray(namespace);
  if (
    !parts || parts.length === 0 || parts.some((part) => !part.trim())
  ) {
    throw catalogError('INVALID_ARGUMENT', 'Invalid grant namespace');
  }
}

function validateIdentifier(identifier: TableIdentifier): void {
  if (!identifier || typeof identifier !== 'object') {
    throw catalogError('INVALID_ARGUMENT', 'Invalid grant identifier');
  }
  validateNamespace(identifier.namespace);
  if (typeof identifier.name !== 'string' || !identifier.name.trim()) {
    throw catalogError('INVALID_ARGUMENT', 'Invalid grant identifier');
  }
}

function authorizationResources(
  context: IcebergRestAuthorizationContext,
): IcebergRestGrantResource[] {
  const resources: IcebergRestGrantResource[] = [{ type: 'catalog' }];
  const namespace = context.identifier?.namespace ?? context.namespace;
  if (namespace) {
    for (let length = 1; length <= namespace.length; length += 1) {
      resources.push({
        type: 'namespace',
        namespace: namespace.slice(0, length),
      });
    }
  }
  if (context.identifier) {
    let type: 'view' | 'function' | 'table' = 'table';
    if (context.action.startsWith('view.')) {
      type = 'view';
    } else if (context.action.startsWith('function.')) {
      type = 'function';
    }
    resources.push({ type, identifier: context.identifier });
  }
  return resources;
}
