import { catalogError } from '../errors.js';
import { isArray, isRecord } from '../../metadata/schema/values.js';
import type {
  EntityJson,
  EntityUid,
  Schema as CedarSchema,
  CedarValueJson,
  Type as CedarType,
} from '@cedar-policy/cedar-wasm/nodejs';
import type {
  IcebergRestAuthorizationContext,
  IcebergRestAuthorizationPrincipal,
  IcebergRestGrantResource,
} from './types.js';

const maxRoles = 256;
const maxAttributeDepth = 12;

export function defaultSchema(): CedarSchema {
  const openRecord: CedarType<string> = {
    type: 'Record',
    attributes: {},
    additionalAttributes: true,
  };
  return {
    Iceberg: {
      entityTypes: {
        Role: { shape: openRecord },
        Principal: {
          memberOfTypes: ['Role'],
          shape: {
            type: 'Record',
            attributes: { attributes: openRecord },
          },
        },
        Resource: {
          memberOfTypes: ['Resource'],
          shape: {
            type: 'Record',
            attributes: {
              kind: { type: 'String' },
              catalogId: { type: 'String' },
              namespace: {
                type: 'Set',
                element: { type: 'String' },
              },
              name: { type: 'String' },
              attributes: openRecord,
            },
          },
        },
      },
      actions: {
        authorize: {
          appliesTo: {
            principalTypes: ['Principal'],
            resourceTypes: ['Resource'],
            context: {
              type: 'Record',
              attributes: {
                operation: { type: 'String' },
                method: { type: 'String' },
                path: { type: 'String' },
              },
              additionalAttributes: true,
            },
          },
        },
      },
    },
  };
}

export function cedarRecord(
  value: unknown,
  label: string,
): Record<string, CedarValueJson> {
  if (!value || typeof value !== 'object' || Array.isArray(value)) {
    throw catalogError('INVALID_ARGUMENT', `Invalid Cedar ${label}`);
  }
  const normalized = cedarValue(value, label, 0, new WeakSet());
  if (!isCedarRecord(normalized)) {
    throw catalogError('INVALID_ARGUMENT', `Invalid Cedar ${label}`);
  }
  return normalized;
}

function isCedarRecord(
  value: CedarValueJson,
): value is Record<string, CedarValueJson> {
  return value !== null && typeof value === 'object' && !isArray(value);
}

function cedarValue(
  value: unknown,
  label: string,
  depth: number,
  ancestors: WeakSet<object>,
): CedarValueJson {
  if (depth > maxAttributeDepth) {
    throw catalogError(
      'DATA_SIZE_LIMIT', `Cedar ${label} exceeds its nesting limit`,
    );
  }
  if (typeof value === 'string' || typeof value === 'boolean') {
    return value;
  }
  if (typeof value === 'number') {
    if (!Number.isSafeInteger(value)) {
      throw catalogError(
        'INVALID_ARGUMENT', `Cedar ${label} numbers must be safe integers`,
      );
    }
    return value;
  }
  if (!value || typeof value !== 'object') {
    throw catalogError('INVALID_ARGUMENT', `Invalid Cedar ${label}`);
  }
  if (ancestors.has(value)) {
    throw catalogError(
      'INVALID_ARGUMENT', `Cedar ${label} cannot contain cycles`,
    );
  }
  ancestors.add(value);
  let result: CedarValueJson;
  if (isArray(value)) {
    result = value.map((item) =>
      cedarValue(item, label, depth + 1, ancestors),
    );
  } else {
    if (!isRecord(value)) {
      throw catalogError('INVALID_ARGUMENT', `Invalid Cedar ${label}`);
    }
    const prototype: unknown = Object.getPrototypeOf(value);
    if (prototype !== Object.prototype && prototype !== null) {
      throw catalogError(
        'INVALID_ARGUMENT', `Cedar ${label} must contain plain records`,
      );
    }
    const entries = Object.entries(value);
    if (entries.length > 1024) {
      throw catalogError(
        'DATA_SIZE_LIMIT', `Cedar ${label} contains too many attributes`,
      );
    }
    result = Object.fromEntries(entries.map(([key, item]) => [
      key,
      cedarValue(item, label, depth + 1, ancestors),
    ]));
  }
  ancestors.delete(value);
  return result;
}

export function normalizePrincipal(
  value: unknown,
): IcebergRestAuthorizationPrincipal {
  if (!isRecord(value)) {
    throw catalogError(
      'AUTHENTICATION_FAILED', 'A catalog principal is required',
    );
  }
  const id = value.id;
  const candidateRoles = value.roles;
  if (
    typeof id !== 'string' || !id.trim() ||
    (candidateRoles !== undefined &&
      (!isStringArray(candidateRoles) ||
        candidateRoles.length > maxRoles ||
        candidateRoles.some((role) => !role.trim())))
  ) {
    throw catalogError(
      'AUTHENTICATION_FAILED', 'Invalid catalog principal',
    );
  }
  return {
    id,
    ...(candidateRoles !== undefined && isStringArray(candidateRoles) && {
      roles: [...new Set(candidateRoles)],
    }),
  };
}

function isStringArray(value: unknown): value is readonly string[] {
  if (!isArray(value)) {
    return false;
  }
  for (const item of value) {
    if (typeof item !== 'string') {
      return false;
    }
  }
  return true;
}

function identifierKind(
  context: IcebergRestAuthorizationContext,
): 'table' | 'view' | 'function' {
  if (context.action.startsWith('view.')) {
    return 'view';
  }
  if (context.action.startsWith('function.')) {
    return 'function';
  }
  return 'table';
}

export function cedarUid(type: string, id: string): EntityUid {
  return { type, id };
}

function resourceEntities(
  catalogId: string,
  context: IcebergRestAuthorizationContext,
  attributes: Record<string, CedarValueJson>,
): { entities: EntityJson[]; resource: EntityUid } {
  const entities: EntityJson[] = [];
  let parent: EntityUid | undefined;
  const add = (
    kind: string,
    namespace: readonly string[],
    name: string,
    extra: Record<string, CedarValueJson> = {},
  ): EntityUid => {
    const id = JSON.stringify([catalogId, kind, ...namespace, name]);
    const entityUid = cedarUid('Iceberg::Resource', id);
    entities.push({
      uid: entityUid,
      attrs: {
        kind,
        catalogId,
        namespace: [...namespace],
        name,
        attributes: extra,
      },
      parents: parent ? [parent] : [],
    });
    parent = entityUid;
    return entityUid;
  };

  const namespace = context.identifier?.namespace ?? context.namespace ?? [];
  const catalogIsTarget = !context.identifier && namespace.length === 0;
  const catalog = add(
    'catalog',
    [],
    catalogId,
    catalogIsTarget ? attributes : {},
  );
  for (let index = 0; index < namespace.length; index += 1) {
    const isTarget = context.identifier === undefined &&
      index === namespace.length - 1;
    add(
      'namespace',
      namespace.slice(0, index),
      namespace[index] ?? '',
      isTarget ? attributes : {},
    );
  }
  if (context.identifier) {
    const identifier = context.identifier;
    const resource = add(
      identifierKind(context),
      identifier.namespace,
      identifier.name,
      attributes,
    );
    return { entities, resource };
  }
  return {
    entities,
    resource: namespace.length === 0 ? catalog : parent ?? catalog,
  };
}

export interface CedarAuthorizationEntities {
  entities: EntityJson[];
  principal: EntityUid;
  resource: EntityUid;
}

export function authorizationEntities(
  catalogId: string,
  context: IcebergRestAuthorizationContext,
  actor: IcebergRestAuthorizationPrincipal,
  principalAttributes: Record<string, CedarValueJson>,
  resourceAttributes: Record<string, CedarValueJson>,
): CedarAuthorizationEntities {
  const roles = actor.roles ?? [];
  const principalUid = cedarUid('Iceberg::Principal', actor.id);
  const principalEntities: EntityJson[] = [
    ...roles.map((role) => ({
      uid: cedarUid('Iceberg::Role', role),
      attrs: {},
      parents: [],
    })),
    {
      uid: principalUid,
      attrs: { attributes: principalAttributes },
      parents: roles.map((role) => cedarUid('Iceberg::Role', role)),
    },
  ];
  const resources = resourceEntities(
    catalogId,
    context,
    resourceAttributes,
  );
  return {
    entities: [...principalEntities, ...resources.entities],
    principal: principalUid,
    resource: resources.resource,
  };
}

export function auditResources(
  context: IcebergRestAuthorizationContext,
): IcebergRestGrantResource[] {
  const resources: IcebergRestGrantResource[] = [{ type: 'catalog' }];
  const namespace = context.identifier?.namespace ?? context.namespace;
  if (namespace) {
    for (let index = 0; index < namespace.length; index += 1) {
      resources.push({
        type: 'namespace',
        namespace: namespace.slice(0, index + 1),
      });
    }
  }
  if (context.identifier) {
    resources.push({
      type: identifierKind(context),
      identifier: {
        namespace: [...context.identifier.namespace],
        name: context.identifier.name,
      },
    });
  }
  return resources;
}
