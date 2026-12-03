import { catalogError } from '../../../errors.js';
import type { RestActionState, RestServerContext } from '../../types.js';
import {
  authorizeRestRequest,
  jsonResponse,
  readJson,
  string,
} from './protocol.js';
import { runIdempotentMutation } from './idempotency.js';

export async function routeSql(
  context: RestServerContext,
  request: Request,
  parts: string[],
  method: string,
  actionState: RestActionState,
): Promise<Response | undefined> {
  if (parts.length !== 1 || parts[0] !== 'sql' || method !== 'POST') {
    return;
  }
  await authorizeRestRequest(context, request, actionState, 'catalog.sql');
  const executeSql = context.options.executeSql;
  if (!executeSql) {
    throw catalogError(
      'UNSUPPORTED_FEATURE', 'SQL execution is not configured',
    );
  }
  if (
    context.options.loadTableEnrichment &&
    !context.options.executeSqlEnforcesReadRestrictions
  ) {
    throw catalogError(
      'ACCESS_DENIED',
      'SQL execution requires an executor that enforces table read ' +
        'restrictions',
    );
  }
  return runIdempotentMutation(context, actionState, async () => {
    const body = await readJson(request, context.maxRequestBytes);
    const sql = string(body.sql, 'SQL statement');
    if (body.parameters !== undefined && !Array.isArray(body.parameters)) {
      throw catalogError('INVALID_ARGUMENT', 'Expected SQL parameters');
    }
    const parameters = body.parameters === undefined
      ? undefined
      : body.parameters.map((parameter: unknown) => parameter);
    const result = await executeSql({
      sql,
      ...(parameters !== undefined && { parameters }),
      request,
      signal: request.signal,
      ...(actionState.principal && { principal: actionState.principal }),
      loadReadRestrictions: async ({
        identifier,
        metadata,
        metadataLocation,
      }) => {
        const enrichment = await context.options.loadTableEnrichment?.({
          request,
          identifier,
          metadata,
          ...(metadataLocation !== undefined && { metadataLocation }),
        });
        return enrichment?.readRestrictions;
      },
    });
    return jsonResponse(result);
  });
}
