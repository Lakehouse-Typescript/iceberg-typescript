import { runCatalogLifecycleTests } from './lifecycle.mjs';
import { runCatalogSpecCases } from './spec-cases.mjs';
import { createPostgreSQLCatalog } from './adapters.mjs';

const connectionString = process.env.ICEBERG_POSTGRES_TEST_URL;

runCatalogSpecCases({
  name: 'PostgreSQL catalog spec cases',
  createCatalog: () => createPostgreSQLCatalog(connectionString),
  skip: !connectionString && 'ICEBERG_POSTGRES_TEST_URL is not set',
});

runCatalogLifecycleTests({
  name: 'PostgreSQL catalog table lifecycle',
  createCatalog: () => createPostgreSQLCatalog(connectionString),
  supportsCrossNamespaceRename: true,
  skip: !connectionString && 'ICEBERG_POSTGRES_TEST_URL is not set',
});
