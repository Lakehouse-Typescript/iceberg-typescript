import { runCatalogLifecycleTests } from './lifecycle.mjs';
import { runCatalogSpecCases } from './spec-cases.mjs';
import { createSQLiteCatalog } from './adapters.mjs';

runCatalogSpecCases({
  name: 'SQLite catalog spec cases',
  createCatalog: createSQLiteCatalog,
});

runCatalogLifecycleTests({
  name: 'SQLite catalog table lifecycle',
  createCatalog: createSQLiteCatalog,
  supportsCrossNamespaceRename: true,
});
