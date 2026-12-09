export interface IcebergRestEndpointCapabilities {
  createTable?: boolean;
  registerTable?: boolean;
  unregisterTable?: boolean;
  views?: boolean;
  functions?: boolean;
  multiTableCommit?: boolean;
  scanPlanning?: boolean;
  deferredScanPlanning?: boolean;
  metricsReporting?: boolean;
  credentialVending?: boolean;
  remoteSigning?: boolean;
  oauthTokenExchange?: boolean;
}

/** Build the endpoint templates advertised in the REST config response. */
export function icebergRestEndpointList(
  capabilities: IcebergRestEndpointCapabilities,
): string[] {
  const root = '/v1/{prefix}';
  const namespaces = root + '/namespaces';
  const namespacePath = namespaces + '/{namespace}';
  const tables = namespacePath + '/tables';
  const table = tables + '/{table}';
  const views = namespacePath + '/views';
  const view = views + '/{view}';
  const functions = namespacePath + '/functions';
  const functionPath = functions + '/{function}';
  return [
    `GET ${namespaces}`,
    `POST ${namespaces}`,
    `GET ${namespacePath}`,
    `HEAD ${namespacePath}`,
    `DELETE ${namespacePath}`,
    `POST ${namespacePath}/properties`,
    ...(capabilities.registerTable ? [`POST ${namespacePath}/register`] : []),
    `GET ${tables}`,
    ...(capabilities.createTable ? [`POST ${tables}`] : []),
    `GET ${table}`,
    `HEAD ${table}`,
    `POST ${table}`,
    `DELETE ${table}`,
    ...(capabilities.unregisterTable ? [`POST ${table}/unregister`] : []),
    ...(capabilities.credentialVending ? [`GET ${table}/credentials`] : []),
    ...(capabilities.scanPlanning ? [`POST ${table}/plan`] : []),
    `POST ${root}/tables/rename`,
    ...(capabilities.views
      ? [
          `GET ${views}`,
          `POST ${views}`,
          `GET ${view}`,
          `HEAD ${view}`,
          `POST ${view}`,
          `DELETE ${view}`,
          `POST ${namespacePath}/register-view`,
          `POST ${root}/views/rename`,
        ]
      : []),
    ...(capabilities.multiTableCommit
      ? [`POST ${root}/transactions/commit`]
      : []),
    ...(capabilities.functions
      ? [`GET ${functions}`, `GET ${functionPath}`]
      : []),
    ...(capabilities.oauthTokenExchange ? ['POST /v1/oauth/tokens'] : []),
    ...(capabilities.remoteSigning ? [`POST ${table}/sign`] : []),
    ...(capabilities.metricsReporting ? [`POST ${table}/metrics`] : []),
    ...(capabilities.scanPlanning && capabilities.deferredScanPlanning
      ? [
          `GET ${table}/plan/{plan-id}`,
          `DELETE ${table}/plan/{plan-id}`,
          `POST ${table}/tasks`,
        ]
      : []),
  ];
}
