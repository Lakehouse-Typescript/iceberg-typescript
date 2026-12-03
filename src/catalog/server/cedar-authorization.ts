import { randomUUID } from 'node:crypto';
import { catalogError, missingDependency } from '../errors.js';
import { isArray } from '../../metadata/schema/values.js';
import type {
  Schema as CedarSchema,
} from '@cedar-policy/cedar-wasm/nodejs';
import type {
  IcebergRestAuthorizationAuditStore,
  IcebergRestAuthorizationContext,
  IcebergRestAuthorizationPrincipal,
  IcebergRestPrincipalAwareAuthorizer,
} from './types.js';
import {
  auditResources,
  authorizationEntities,
  cedarRecord,
  defaultSchema,
  normalizePrincipal,
} from './cedar-authorization-model.js';

type CedarModule = typeof import('@cedar-policy/cedar-wasm/nodejs');
type Awaitable<Value> = Value | Promise<Value>;

const maxAuthorizationBytes = 64 * 1024;

export type IcebergRestCedarAttributes = Readonly<
  Record<string, unknown>
>;
export type IcebergRestCedarSchema = CedarSchema;

export interface IcebergRestCedarAuthorizerOptions {
  catalogId: string;
  policies: string | readonly string[];
  schema?: IcebergRestCedarSchema;
  auditStore?: IcebergRestAuthorizationAuditStore;
  resolvePrincipal: (
    request: Request,
  ) => Awaitable<IcebergRestAuthorizationPrincipal | undefined>;
  resolvePrincipalAttributes?: (
    request: Request,
    principal: IcebergRestAuthorizationPrincipal,
  ) => Awaitable<IcebergRestCedarAttributes>;
  resolveResourceAttributes?: (
    context: IcebergRestAuthorizationContext,
  ) => Awaitable<IcebergRestCedarAttributes>;
  resolveContext?: (
    context: IcebergRestAuthorizationContext,
    principal: IcebergRestAuthorizationPrincipal,
  ) => Awaitable<IcebergRestCedarAttributes>;
}

async function loadCedar(): Promise<CedarModule> {
  try {
    return await import('@cedar-policy/cedar-wasm/nodejs');
  } catch (error) {
    throw missingDependency(error, '@cedar-policy/cedar-wasm');
  }
}

function configuredPolicies(
  options: IcebergRestCedarAuthorizerOptions,
): string {
  if (
    !options || typeof options !== 'object' ||
    typeof options.catalogId !== 'string' || !options.catalogId.trim() ||
    typeof options.resolvePrincipal !== 'function'
  ) {
    throw catalogError(
      'INVALID_ARGUMENT', 'Invalid Cedar authorization configuration',
    );
  }
  const source = options.policies;
  let policyText = '';
  if (typeof source === 'string') {
    policyText = source;
  } else if (isStringArray(source)) {
    policyText = source.join('\n');
  }
  if (!policyText.trim()) {
    throw catalogError('INVALID_ARGUMENT', 'Cedar policies are required');
  }
  return policyText;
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

function cedarErrors(errors: readonly { message: string }[]): string {
  return errors.map(({ message }) => message).join('; ');
}

interface PreparedCedar {
  cedar: CedarModule;
  schemaName: string;
  policySetId: string;
}

async function prepareCedar(
  options: IcebergRestCedarAuthorizerOptions,
  policyText: string,
): Promise<PreparedCedar> {
  const cedar = await loadCedar();
  const schema = options.schema === undefined
    ? defaultSchema()
    : options.schema;
  const policies = { staticPolicies: policyText };
  const validation = cedar.validate({
    validationSettings: { mode: 'strict' },
    schema,
    policies,
  });
  if (validation.type === 'failure') {
    throw catalogError(
      'INVALID_ARGUMENT',
      'Invalid Cedar schema or policies: ' + cedarErrors(validation.errors),
    );
  }
  if (validation.validationErrors.length > 0) {
    throw catalogError(
      'INVALID_ARGUMENT',
      'Cedar policy validation failed: ' + cedarErrors(
        validation.validationErrors.map(({ error }) => error),
      ),
    );
  }
  const policySetId = 'iceberg-catalog-' + randomUUID();
  const schemaName = 'iceberg-schema-' + randomUUID();
  const parsedSchema = cedar.preparseSchema(schemaName, schema);
  if (parsedSchema.type === 'failure') {
    throw catalogError(
      'INVALID_ARGUMENT',
      'Invalid Cedar schema: ' + cedarErrors(parsedSchema.errors),
    );
  }
  const parsedPolicies = cedar.preparsePolicySet(policySetId, policies);
  if (parsedPolicies.type === 'failure') {
    throw catalogError(
      'INVALID_ARGUMENT',
      'Invalid Cedar policies: ' + cedarErrors(parsedPolicies.errors),
    );
  }
  return { cedar, schemaName, policySetId };
}

async function cedarOutcome(
  prepared: PreparedCedar,
  options: IcebergRestCedarAuthorizerOptions,
  context: IcebergRestAuthorizationContext,
  actor: IcebergRestAuthorizationPrincipal,
): Promise<'allowed' | 'denied'> {
  const principalAttributes = cedarRecord(
    await options.resolvePrincipalAttributes?.(context.request, actor) ?? {},
    'principal attributes',
  );
  const resourceAttributes = cedarRecord(
    await options.resolveResourceAttributes?.(context) ?? {},
    'resource attributes',
  );
  const cedarContext = cedarRecord(
    await options.resolveContext?.(context, actor) ?? {},
    'request context',
  );
  const entities = authorizationEntities(
    options.catalogId,
    context,
    actor,
    principalAttributes,
    resourceAttributes,
  );
  const url = new URL(context.request.url);
  const authorizationContext = {
    ...cedarContext,
    operation: context.action,
    method: context.request.method.toUpperCase(),
    path: url.pathname,
  };
  const input = {
    principal: entities.principal,
    action: { type: 'Iceberg::Action', id: 'authorize' },
    resource: entities.resource,
    context: authorizationContext,
    entities: entities.entities,
  };
  const serialized = JSON.stringify(input);
  if (
    serialized === undefined ||
    Buffer.byteLength(serialized) > maxAuthorizationBytes
  ) {
    throw catalogError(
      'DATA_SIZE_LIMIT', 'Cedar authorization input is too large',
    );
  }
  const answer = prepared.cedar.statefulIsAuthorized({
    ...input,
    preparsedSchemaName: prepared.schemaName,
    validateRequest: true,
    preparsedPolicySetId: prepared.policySetId,
  });
  if (
    answer.type === 'failure' ||
    answer.response.diagnostics.errors.length > 0
  ) {
    throw catalogError(
      'INTERNAL_ERROR', 'Cedar authorization evaluation failed',
    );
  }
  return answer.response.decision === 'allow' ? 'allowed' : 'denied';
}

/**
 * Create a Cedar authorizer with a stable catalog resource hierarchy.
 * Policies and the schema are validated when the authorizer is created.
 */
export async function createIcebergRestCedarAuthorizer(
  options: IcebergRestCedarAuthorizerOptions,
): Promise<IcebergRestPrincipalAwareAuthorizer> {
  const policyText = configuredPolicies(options);
  const prepared = await prepareCedar(options, policyText);
  const authorize = async (context: IcebergRestAuthorizationContext) => {
    const actor = normalizePrincipal(
      context.principal ?? await options.resolvePrincipal(context.request),
    );
    const resources = auditResources(context);
    let outcome: 'allowed' | 'denied';
    try {
      outcome = await cedarOutcome(prepared, options, context, actor);
    } catch (error) {
      await recordDecision(
        options.auditStore,
        options.catalogId,
        actor,
        context,
        resources,
        'error',
      );
      throw error;
    }
    await recordDecision(
      options.auditStore,
      options.catalogId,
      actor,
      context,
      resources,
      outcome,
    );
    return outcome === 'allowed';
  };
  return Object.assign(authorize, {
    resolvePrincipal: options.resolvePrincipal,
  });
}

async function recordDecision(
  store: IcebergRestAuthorizationAuditStore | undefined,
  catalogId: string,
  actor: IcebergRestAuthorizationPrincipal,
  context: IcebergRestAuthorizationContext,
  resources: ReturnType<typeof auditResources>,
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
      id: actor.id,
      ...(actor.roles !== undefined && { roles: [...actor.roles] }),
    },
    action: context.action,
    resources,
    outcome,
  });
}
