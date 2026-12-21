import {
  UnityCatalog,
  type DatabricksCredentials,
} from 'iceberg-typescript/unity-catalog';

const credentials: DatabricksCredentials = {
  async authHeaders() {
    return [{ key: 'Authorization', value: 'Bearer fixture' }];
  },
};

void UnityCatalog.connect({
  workspaceUrl: 'https://workspace.example',
  catalog: 'analytics',
  credentials,
});
