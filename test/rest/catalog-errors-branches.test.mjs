import assert from 'node:assert/strict';
import test from 'node:test';
import {
  catalogAggregateError,
  catalogCommitConflictError,
  catalogError,
  catalogLocalCommitUnknownError,
  catalogTypeError,
  errorResponse,
  IcebergError,
  isRestCommitConflict,
  managementErrorResponse,
  postgresqlTransactionUnknownError,
  RestCatalogError,
  restCommitUnknownError,
  restInvalidJsonError,
  restOAuth2Error,
  restCatalogError,
  sqliteTransactionUnknownError,
  tablePurgeError,
} from '../../dist/catalog/errors.js';

function withCode(code, message) {
  const error = { message };
  Object.defineProperty(error, 'icebergCode', { value: code });
  return error;
}

async function responseBody(error, action) {
  const response = errorResponse(error, action);
  return { response, body: await response.json() };
}

test('maps catalog not-found errors by action and preserves safe messages', async () => {
  const cases = [
    ['catalog.read', 'missing', 'NotFoundException'],
    ['catalog.table.load', 'namespace missing', 'NoSuchTableException'],
    ['catalog.table.load', 'table missing', 'NoSuchTableException'],
    ['catalog.view.load', 'view missing', 'NoSuchViewException'],
    ['catalog.function.load', 'function missing', 'NoSuchFunctionException'],
    ['catalog.namespace.load', 'missing', 'NoSuchNamespaceException'],
  ];
  for (const [action, message, type] of cases) {
    const { response, body } = await responseBody(
      new IcebergError('CATALOG_NOT_FOUND', message),
      action,
    );
    assert.equal(response.status, 404);
    assert.equal(body.error.type, type);
    assert.equal(body.error.message, message);
  }

  const plain = await responseBody(
    withCode('CATALOG_NOT_FOUND', 'namespace private detail'),
    'catalog.table.load',
  );
  assert.equal(plain.body.error.type, 'NoSuchTableException');
  assert.equal(plain.body.error.message, 'Catalog request failed');
  const internal = await responseBody(new Error('private detail'), 'catalog');
  assert.equal(internal.response.status, 500);
  assert.equal(internal.body.error.message, 'Catalog request failed');
  const codedPlain = await responseBody(
    withCode('INVALID_ARGUMENT', 'private detail'),
    'catalog.table.load',
  );
  assert.equal(codedPlain.response.status, 400);
  assert.equal(codedPlain.body.error.message, 'Catalog request failed');
});

test('maps management not-found actions to their resource types', async () => {
  const cases = [
    ['grant.list', 'missing', 'NoSuchCatalogException'],
    ['role.get', 'missing', 'NoSuchCatalogRoleException'],
    ['task.get', 'Catalog task not found', 'NoSuchCatalogTaskException'],
    ['task.get', 'warehouse missing', 'NoSuchWarehouseException'],
    ['warehouse.get', 'missing', 'NoSuchWarehouseException'],
    ['deleted-tabular.get', 'missing', 'NoSuchWarehouseException'],
    ['project.get', 'missing', 'NoSuchProjectException'],
  ];
  for (const [action, message, type] of cases) {
    const response = managementErrorResponse(
      new IcebergError('CATALOG_NOT_FOUND', message),
      action,
    );
    const body = await response.json();
    assert.equal(response.status, 404);
    assert.equal(body.error.type, type);
    assert.equal(body.error.message, message);
  }
  const plain = managementErrorResponse(
    withCode('CATALOG_NOT_FOUND', 'private detail'),
    'grant.list',
  );
  assert.equal((await plain.json()).error.message, 'Resource not found');
  assert.equal(
    (await managementErrorResponse(
      new Error('failure'), 'grant.list',
    ).json()).error.type,
    'InternalServerErrorException',
  );
});

test('matches Iceberg REST error status and exception types', async () => {
  const cases = [
    ['ACCESS_DENIED', 403, 'ForbiddenException'],
    ['DATA_SIZE_LIMIT', 413, 'RequestEntityTooLargeException'],
    ['FILE_NOT_FOUND', 404, 'NotFoundException'],
    ['SCAN_PLAN_NOT_FOUND', 404, 'NoSuchPlanIdException'],
    ['SERVICE_UNAVAILABLE', 503, 'ServiceUnavailableException'],
    ['THROTTLED', 429, 'TooManyRequestsException'],
    ['TIMEOUT', 504, 'GatewayTimeoutException'],
    ['UNSUPPORTED_FEATURE', 406, 'UnsupportedOperationException'],
  ];
  for (const [code, status, type] of cases) {
    const { response, body } = await responseBody(
      new IcebergError(code, 'request failed'),
      'table.read',
    );
    assert.equal(response.status, status, code);
    assert.equal(body.error.type, type, code);
  }
});

test('maps REST status, operation, and exception types to Iceberg codes', () => {
  const cases = [
    [400, 'NamespaceNotEmptyException', undefined, 'NAMESPACE_NOT_EMPTY'],
    [400, 'BadRequestException', undefined, 'INVALID_ARGUMENT'],
    [401, 'NotAuthorizedException', undefined, 'AUTHENTICATION_FAILED'],
    [419, 'NotAuthorizedException', undefined, 'AUTHENTICATION_FAILED'],
    [403, 'ForbiddenException', undefined, 'ACCESS_DENIED'],
    [404, 'NoSuchTableException', undefined, 'CATALOG_NOT_FOUND'],
    [404, 'NotFoundException', 'catalog', 'CATALOG_NOT_FOUND'],
    [404, 'NotFoundException', undefined, 'REST_FAILURE'],
    [405, 'MethodNotAllowed', undefined, 'UNSUPPORTED_FEATURE'],
    [406, 'NotAcceptable', undefined, 'UNSUPPORTED_FEATURE'],
    [501, 'Unsupported', undefined, 'UNSUPPORTED_FEATURE'],
    [408, 'RequestTimeout', undefined, 'TIMEOUT'],
    [504, 'GatewayTimeout', undefined, 'TIMEOUT'],
    [409, 'Conflict', 'commit', 'COMMIT_CONFLICT'],
    [409, 'Conflict', 'drop-namespace', 'NAMESPACE_NOT_EMPTY'],
    [409, 'Conflict', 'create', 'CATALOG_ALREADY_EXISTS'],
    [409, 'AlreadyExistsException', undefined, 'CATALOG_ALREADY_EXISTS'],
    [409, 'CommitFailedException', undefined, 'COMMIT_CONFLICT'],
    [409, 'NamespaceNotEmptyException', undefined, 'NAMESPACE_NOT_EMPTY'],
    [409, 'Conflict', undefined, 'REST_FAILURE'],
    [422, 'UnprocessableEntity', undefined, 'INVALID_ARGUMENT'],
    [429, 'TooManyRequestsException', undefined, 'THROTTLED'],
    [503, 'ServiceUnavailableException', undefined, 'SERVICE_UNAVAILABLE'],
    [418, 'Teapot', undefined, 'REST_FAILURE'],
  ];
  for (const [status, type, operation, code] of cases) {
    const error = new RestCatalogError(status, type, 'response failed',
      operation);
    assert.equal(error.icebergCode, code);
  }
  assert.equal(isRestCommitConflict(restCatalogError(
    409, 'CommitFailedException', 'conflict', 'commit',
  )), true);
  assert.equal(isRestCommitConflict(new Error('conflict')), false);
});

test('preserves causes and details in catalog error helpers', () => {
  const cause = new Error('cause');
  assert.equal(catalogError('INVALID_ARGUMENT', 'bad input', { cause }).cause,
    cause);
  assert.equal(catalogTypeError('bad input', { cause }).cause, cause);
  assert.deepEqual(
    [...catalogAggregateError([cause], 'multiple failures').errors],
    [cause],
  );
  assert.ok(catalogCommitConflictError() instanceof Error);
  assert.ok(catalogLocalCommitUnknownError() instanceof Error);
  assert.equal(postgresqlTransactionUnknownError(['a'], cause).cause, cause);
  assert.equal(sqliteTransactionUnknownError(['a'], cause).cause, cause);
  assert.deepEqual(tablePurgeError('metadata.json', ['data.parquet'], [cause])
    .pendingFiles, ['data.parquet']);
  assert.match(
    restCommitUnknownError('uncertain', cause).message,
    /^uncertain$/,
  );

  const conflict = restCatalogError(409, 'CommitFailedException', 'failed');
  const unknown = restCommitUnknownError('uncertain', conflict);
  assert.match(unknown.message, /HTTP 409 CommitFailedException/);
  assert.match(restCommitUnknownError('uncertain',
    restCatalogError(500, '', 'failed')).message, /HTTP 500\): failed/);
  assert.ok(restInvalidJsonError(cause) instanceof Error);
  assert.equal(restOAuth2Error(504, 'timeout').icebergCode, 'TIMEOUT');
  assert.equal(restOAuth2Error(401, 'invalid_client').icebergCode,
    'AUTHENTICATION_FAILED');
});
