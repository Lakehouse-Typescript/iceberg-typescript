/** @module iceberg-typescript/catalog-metadata */

export { parseViewMetadata, viewSql, viewVersion } from '../catalog/view.js';
export type {
  SqlViewRepresentation,
  ViewDefinition,
  ViewHistoryEntry,
  ViewMetadata,
  ViewRepresentation,
  ViewVersion,
  ViewVersionSelection,
} from '../catalog/view.js';
export {
  createFunctionMetadata,
  functionDefinitionId,
  functionSql,
  functionVersion,
  parseFunctionMetadata,
  replaceFunctionDefinition,
  rollbackFunctionDefinition,
} from '../function-metadata/index.js';
export type {
  LocalFunctionCommitOptions,
  LocalFunctionResponse,
} from '../catalog/sql/catalog/function.js';
export type {
  CreateFunctionMetadataOptions,
  FunctionDataType,
  FunctionDefinition,
  FunctionDefinitionInput,
  FunctionDefinitionRef,
  FunctionHistoryEntry,
  FunctionImplementationInput,
  FunctionMetadata,
  FunctionParameter,
  FunctionVersion,
  FunctionVersionSelection,
  SqlFunctionRepresentation,
} from '../function-metadata/index.js';
