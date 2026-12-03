import type { SqlRepresentation, VersionSelection }
  from '../catalog/sql/catalog/definition.js';
import type { LongLike, Primitive } from '../metadata/index.js';

export {
  functionDefinitionId, parseFunctionMetadata, parseFunctionMetadataObject,
} from './parse.js';
export {
  createFunctionMetadata, functionSql, functionVersion,
  replaceFunctionDefinition, rollbackFunctionDefinition,
} from './versions.js';

export type FunctionDataType =
  | Primitive
  | { type: 'list'; element: FunctionDataType }
  | { type: 'map'; key: FunctionDataType; value: FunctionDataType }
  | {
      type: 'struct';
      fields: readonly { name: string; type: FunctionDataType }[];
    };

export interface FunctionParameter {
  name: string;
  type: FunctionDataType;
  doc?: string;
}

export interface SqlFunctionRepresentation extends SqlRepresentation {}

export interface FunctionVersion {
  'version-id': number;
  representations: SqlFunctionRepresentation[];
  deterministic: boolean;
  'on-null-input': 'return-null' | 'call';
  'timestamp-ms': bigint;
}

export interface FunctionDefinition {
  'definition-id': string;
  'specific-name'?: string;
  parameters: FunctionParameter[];
  'return-type': FunctionDataType;
  'return-nullable': boolean;
  versions: FunctionVersion[];
  'current-version-id': number;
  'function-type': 'udf' | 'udtf';
  doc?: string;
}

export interface FunctionDefinitionRef {
  'definition-id': string;
  'version-id': number;
}

export interface FunctionHistoryEntry {
  'timestamp-ms': bigint;
  'definition-versions': FunctionDefinitionRef[];
}

export interface FunctionMetadata {
  'function-uuid': string;
  'format-version': 1;
  definitions: FunctionDefinition[];
  'definition-log': FunctionHistoryEntry[];
  location?: string;
  properties?: Record<string, string>;
  secure: boolean;
  doc?: string;
}

export interface FunctionVersionSelection extends VersionSelection {}

export interface FunctionImplementationInput {
  representations: readonly SqlFunctionRepresentation[];
  deterministic?: boolean;
  onNullInput?: FunctionVersion['on-null-input'];
}

export interface FunctionDefinitionInput extends FunctionImplementationInput {
  parameters: readonly FunctionParameter[];
  returnType: FunctionDataType;
  returnNullable?: boolean;
  functionType?: FunctionDefinition['function-type'];
  specificName?: string;
  doc?: string;
}

export interface CreateFunctionMetadataOptions {
  location?: string;
  properties?: Readonly<Record<string, string>>;
  secure?: boolean;
  doc?: string;
  now?: LongLike;
}
