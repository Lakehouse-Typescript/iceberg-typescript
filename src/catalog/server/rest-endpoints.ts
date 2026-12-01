export function endpointList(root: string, remoteSigning: boolean): string[] {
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
    `DELETE ${namespacePath}`,
    `POST ${namespacePath}/properties`,
    `POST ${namespacePath}/register`,
    `GET ${tables}`,
    `POST ${tables}`,
    `GET ${table}`,
    `POST ${table}`,
    `DELETE ${table}`,
    `GET ${table}/credentials`,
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
    ...(remoteSigning ? [`POST ${table}/sign`] : []),
  ];
}
