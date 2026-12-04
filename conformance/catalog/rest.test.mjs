import { runCatalogLifecycleTests } from './lifecycle.mjs';
import { runCatalogSpecCases } from './spec-cases.mjs';
import { runRestCatalogProtocolCases } from './rest-protocol.mjs';
import { createRestClientCatalog } from './adapters.mjs';

runRestCatalogProtocolCases({ createCatalog: createRestClientCatalog });

runCatalogSpecCases({
  name: 'REST catalog spec cases',
  createCatalog: createRestClientCatalog,
});

runCatalogLifecycleTests({
  name: 'REST client table lifecycle',
  createCatalog: createRestClientCatalog,
  supportsCrossNamespaceRename: true,
});
