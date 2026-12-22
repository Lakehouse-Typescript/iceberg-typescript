import { runCatalogLifecycleTests } from './lifecycle.mjs';
import { runCatalogSpecCases } from './spec-cases.mjs';
import { createPostgreSQLCatalog } from './adapters.mjs';

const connectionString = process.env.ICEBERG_POSTGRES_TEST_URL;
const createCatalog = (options) =>
  createPostgreSQLCatalog(connectionString, options);

runCatalogSpecCases({
  name: 'PostgreSQL catalog spec cases',
  createCatalog,
  skip: !connectionString && 'ICEBERG_POSTGRES_TEST_URL is not set',
});

runCatalogLifecycleTests({
  name: 'PostgreSQL catalog table lifecycle',
  createCatalog,
  supportsCrossNamespaceRename: true,
  skip: !connectionString && 'ICEBERG_POSTGRES_TEST_URL is not set',
});
