export function endpointList(
  root: string,
  remoteSigning: boolean,
  deferredScanPlanning: boolean,
  metricsReporting: boolean,
  oauthTokenExchange: boolean,
  basePath: string,
  sqlExecution = false,
): string[] {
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
    `POST ${namespacePath}/register`,
    `GET ${tables}`,
    `POST ${tables}`,
    `GET ${table}`,
    `HEAD ${table}`,
    `POST ${table}`,
    `DELETE ${table}`,
    `POST ${table}/unregister`,
    `GET ${table}/credentials`,
    `POST ${table}/plan`,
    `POST ${root}/tables/rename`,
    `GET ${views}`,
    `POST ${views}`,
    `GET ${view}`,
    `HEAD ${view}`,
    `POST ${view}`,
    `DELETE ${view}`,
    `POST ${namespacePath}/register-view`,
    `POST ${root}/views/rename`,
    `POST ${root}/transactions/commit`,
    `GET ${functions}`,
    `GET ${functionPath}`,
    ...(oauthTokenExchange ? [`POST ${basePath}/oauth/tokens`] : []),
    ...(sqlExecution ? [`POST ${basePath}/sql`] : []),
    ...(remoteSigning ? [`POST ${table}/sign`] : []),
    ...(metricsReporting ? [`POST ${table}/metrics`] : []),
    ...(deferredScanPlanning
      ? [
          `GET ${table}/plan/{plan-id}`,
          `DELETE ${table}/plan/{plan-id}`,
          `POST ${table}/tasks`,
        ]
      : []),
  ];
}
