import { INT_MIN, INT_MAX } from '../metadata/schema/values.js';
import { IcebergError } from '../errors.js';
import { geospatialType } from '../geospatial/index.js';
import {
  array,
  asLong,
  decimalParts,
  fixedSize,
  integer,
  isIcebergPrimitive,
  object,
  metadataVersionErrorCode,
  parseMetadataJson,
  withMetadataErrors,
  string,
} from '../metadata/index.js';
import type {
  FunctionDataType, FunctionDefinition, FunctionDefinitionInput,
  FunctionImplementationInput, FunctionParameter,
  FunctionHistoryEntry, FunctionMetadata, FunctionVersion,
  SqlFunctionRepresentation,
} from './index.js';

function int32(value: unknown, label: string): number {
  const id = integer(value, label);
  if (id < INT_MIN || id > INT_MAX) {
    throw new IcebergError(
      'INVALID_METADATA',
      'Invalid signed 32-bit integer for ' + label,
    );
  }
  return id;
}

function booleanDefault(
  value: unknown,
  fallback: boolean,
  label: string,
): boolean {
  if (value === undefined) {
    return fallback;
  }
  if (typeof value !== 'boolean') {
    throw new IcebergError('INVALID_METADATA', 'Expected boolean for ' + label);
  }
  return value;
}

export function parseFunctionType(value: unknown): FunctionDataType {
  if (typeof value === 'string') {
    const spatialName = /^(?:geometry|geography)\s*(?=\(|$)/i.exec(value)?.[0];
    const type = spatialName
      ? spatialName.trimEnd().toLowerCase() + value.slice(spatialName.length)
      : value.toLowerCase().replace(/^fixed\[\s*(\d+)\s*\]$/, 'fixed[$1]');
    let decimal: ReturnType<typeof decimalParts>;
    try {
      decimal = decimalParts(type);
    } catch {
      throw new IcebergError(
        'INVALID_METADATA',
        'Invalid function type ' + value,
      );
    }
    if (decimal) {
      return `decimal(${decimal[0]}, ${decimal[1]})`;
    }
    if (/["']/.test(type) || !isIcebergPrimitive(type)) {
      throw new IcebergError(
        'INVALID_METADATA',
        'Invalid function type ' + value,
      );
    }
    const size = fixedSize(type);
    if (size !== undefined) {
      return `fixed[${size}]`;
    }
    const spatial = geospatialType(type);
    if (spatial?.type === 'GEOMETRY') {
      return `geometry(${spatial.crs})`;
    }
    if (spatial?.type === 'GEOGRAPHY') {
      return `geography(${spatial.crs}, ${spatial.algorithm.toLowerCase()})`;
    }
    return type;
  }
  const raw = object(value, 'function type');
  switch (raw.type) {
    case 'list':
      return { type: 'list', element: parseFunctionType(raw.element) };
    case 'map':
      return {
        type: 'map',
        key: parseFunctionType(raw.key),
        value: parseFunctionType(raw.value),
      };
    case 'struct': {
      const names = new Set<string>();
      const fields = array(raw.fields, 'function struct fields').map(
        (value) => {
          const field = object(value, 'function struct field');
          const name = string(field.name, 'function struct field name');
          if (!name || names.has(name)) {
            throw new IcebergError(
              'INVALID_METADATA',
              'Invalid or duplicate function struct field name ' + name,
            );
          }
          names.add(name);
          return { name, type: parseFunctionType(field.type) };
        },
      );
      return { type: 'struct', fields };
    }
    default:
      throw new IcebergError(
        'INVALID_METADATA',
        'Invalid nested function type',
      );
  }
}

function typeSignature(
  type: FunctionDataType,
  compactDecimal: boolean,
): string {
  if (typeof type === 'string') {
    return compactDecimal && type.startsWith('decimal(')
      ? type.replace(', ', ',')
      : type;
  }
  switch (type.type) {
    case 'list':
      return 'list<' + typeSignature(type.element, compactDecimal) + '>';
    case 'map':
      return (
        'map<' +
        typeSignature(type.key, compactDecimal) +
        ',' +
        typeSignature(type.value, compactDecimal) +
        '>'
      );
    case 'struct':
      return (
        'struct<' +
        type.fields
          .map(
            (field) =>
              field.name.replace(/[\\:,<>]/g, '\\$&') +
              ':' +
              typeSignature(field.type, compactDecimal),
          )
          .join(',') +
        '>'
      );
  }
}

function definitionId(
  parameterTypes: readonly FunctionDataType[],
  compactDecimal = false,
): string {
  return parameterTypes
    .map((type) => typeSignature(type, compactDecimal))
    .join(',');
}

export function functionDefinitionId(
  parameterTypes: readonly FunctionDataType[],
): string {
  return definitionId(parameterTypes.map(parseFunctionType));
}

function parseRepresentations(value: unknown): SqlFunctionRepresentation[] {
  const dialects = new Set<string>();
  return array(value, 'function representations').map((item) => {
    const row = object(item, 'function representation');
    if (row.type !== 'sql') {
      throw new IcebergError(
        'INVALID_METADATA',
        'Invalid function representation type',
      );
    }
    const dialect = string(row.dialect, 'function SQL dialect');
    const key = dialect.toLowerCase();
    if (!dialect.trim() || dialects.has(key)) {
      throw new IcebergError(
        'INVALID_METADATA',
        'Invalid or duplicate function SQL dialect ' + dialect,
      );
    }
    dialects.add(key);
    return { type: 'sql', dialect, sql: string(row.sql, 'function SQL') };
  });
}

function parseParameters(value: unknown): FunctionParameter[] {
  const names = new Set<string>();
  return array(value, 'function parameters').map(
    (item) => {
      const field = object(item, 'function parameter');
      const name = string(field.name, 'function parameter name');
      if (!name || names.has(name)) {
        throw new IcebergError(
          'INVALID_METADATA',
          'Invalid or duplicate function parameter name ' + name,
        );
      }
      names.add(name);
      return {
        name,
        type: parseFunctionType(field.type),
        ...(field.doc !== undefined && {
          doc: string(field.doc, 'function parameter doc'),
        }),
      };
    },
  );
}

function nullInputMode(value: unknown): FunctionVersion['on-null-input'] {
  if (value === undefined) {
    return 'call';
  }
  if (value !== 'call' && value !== 'return-null') {
    throw new IcebergError(
      'INVALID_METADATA',
      'Invalid function on-null-input',
    );
  }
  return value;
}

function functionKind(value: unknown): FunctionDefinition['function-type'] {
  if (value !== 'udf' && value !== 'udtf') {
    throw new IcebergError('INVALID_METADATA', 'Invalid function type');
  }
  return value;
}

export function parseFunctionImplementationInput(
  value: unknown,
): FunctionImplementationInput {
  const raw = object(value, 'function implementation');
  return {
    representations: parseRepresentations(raw.representations),
    deterministic: booleanDefault(
      raw.deterministic, false, 'function deterministic',
    ),
    onNullInput: nullInputMode(raw.onNullInput),
  };
}

export function parseFunctionDefinitionInput(
  value: unknown,
): FunctionDefinitionInput {
  const raw = object(value, 'function definition');
  return {
    ...parseFunctionImplementationInput(raw),
    parameters: parseParameters(raw.parameters),
    returnType: parseFunctionType(raw.returnType),
    returnNullable: booleanDefault(
      raw.returnNullable, true, 'function return-nullable',
    ),
    functionType: functionKind(raw.functionType ?? 'udf'),
    ...(raw.specificName !== undefined && {
      specificName: string(raw.specificName, 'function specific name'),
    }),
    ...(raw.doc !== undefined && {
      doc: string(raw.doc, 'function definition doc'),
    }),
  };
}

export function parseVersion(value: unknown): FunctionVersion {
  const raw = object(value, 'function version');
  const nullInput = nullInputMode(raw['on-null-input']);
  const representations = parseRepresentations(raw.representations);
  return {
    'version-id': int32(raw['version-id'], 'function version ID'),
    representations,
    deterministic: booleanDefault(
      raw.deterministic,
      false,
      'function deterministic',
    ),
    'on-null-input': nullInput,
    'timestamp-ms': asLong(raw['timestamp-ms'], 'function version timestamp'),
  };
}

export function parseDefinition(
  value: unknown,
  aliases?: Map<string, string>,
): FunctionDefinition {
  const raw = object(value, 'function definition');
  const storedId = string(raw['definition-id'], 'function definition ID');
  const parameters = parseParameters(raw.parameters);
  const parameterTypes = parameters.map((field) => field.type);
  const id = definitionId(parameterTypes);
  if (storedId !== id) {
    // The original version 1 spec used compact decimal types in signatures.
    if (storedId !== definitionId(parameterTypes, true)) {
      throw new IcebergError(
        'INVALID_METADATA',
        'Invalid canonical function definition ID ' + storedId,
      );
    }
    aliases?.set(storedId, id);
  }

  const kind = functionKind(raw['function-type']);
  const returnType = parseFunctionType(raw['return-type']);
  if (
    kind === 'udtf' &&
    (typeof returnType === 'string' || returnType.type !== 'struct')
  ) {
    throw new IcebergError(
      'INVALID_METADATA',
      'A table function requires a struct return type',
    );
  }
  const versions = array(raw.versions, 'function versions').map(parseVersion);
  const versionIds = new Set(versions.map((version) => version['version-id']));
  if (versionIds.size !== versions.length) {
    throw new IcebergError(
      'INVALID_METADATA',
      'Duplicate version ID for function definition ' + id,
    );
  }
  const current = int32(
    raw['current-version-id'],
    'current function version ID',
  );
  if (!versionIds.has(current)) {
    throw new IcebergError(
      'INVALID_METADATA',
      'Missing current version for function definition ' + id,
    );
  }

  return {
    'definition-id': id,
    parameters,
    'return-type': returnType,
    versions,
    'current-version-id': current,
    'function-type': kind,
    'return-nullable': booleanDefault(
      raw['return-nullable'],
      true,
      'function return-nullable',
    ),
    ...(raw['specific-name'] !== undefined && {
      'specific-name': string(raw['specific-name'], 'function specific name'),
    }),
    ...(raw.doc !== undefined && {
      doc: string(raw.doc, 'function definition doc'),
    }),
  };
}

function parseHistory(
  value: unknown,
  aliases: ReadonlyMap<string, string>,
): FunctionHistoryEntry {
  const raw = object(value, 'function history entry');
  const definitions = new Set<string>();
  const references = array(
    raw['definition-versions'],
    'function history definitions',
  ).map((item) => {
    const row = object(item, 'function history definition');
    const storedDefinitionId = string(
      row['definition-id'],
      'function history definition ID',
    );
    const definitionId = aliases.get(storedDefinitionId) ?? storedDefinitionId;
    if (definitions.has(definitionId)) {
      throw new IcebergError(
        'INVALID_METADATA',
        'Duplicate function definition in history ' + definitionId,
      );
    }
    definitions.add(definitionId);
    return {
      'definition-id': definitionId,
      'version-id': int32(row['version-id'], 'function history version ID'),
    };
  });
  return {
    'timestamp-ms': asLong(raw['timestamp-ms'], 'function history timestamp'),
    'definition-versions': references,
  };
}

export function parseFunctionMetadataObject(value: unknown): FunctionMetadata {
  return withMetadataErrors(() => readFunctionMetadata(value));
}

function readFunctionMetadata(value: unknown): FunctionMetadata {
  const raw = object(value, 'function metadata');
  if (raw['format-version'] !== 1) {
    throw new IcebergError(
      metadataVersionErrorCode(raw['format-version']),
      'Unsupported Iceberg function format version',
    );
  }
  const uuid = string(raw['function-uuid'], 'function UUID');
  if (!/^[0-9a-f]{8}(?:-[0-9a-f]{4}){3}-[0-9a-f]{12}$/i.test(uuid)) {
    throw new IcebergError('INVALID_METADATA', 'Invalid function UUID');
  }
  const ids = new Set<string>();
  const names = new Set<string>();
  const aliases = new Map<string, string>();
  const definitions = array(raw.definitions, 'function definitions').map(
    (item) => {
      const definition = parseDefinition(item, aliases);
      const id = definition['definition-id'];
      const name = definition['specific-name'];
      if (ids.has(id)) {
        throw new IcebergError(
          'INVALID_METADATA',
          'Duplicate function definition ID ' + id,
        );
      }
      ids.add(id);
      if (name !== undefined) {
        if (names.has(name)) {
          throw new IcebergError(
            'INVALID_METADATA',
            'Duplicate function specific name ' + name,
          );
        }
        names.add(name);
      }
      return definition;
    },
  );
  return {
    'function-uuid': uuid,
    'format-version': 1,
    definitions,
    'definition-log': array(
      raw['definition-log'],
      'function definition log',
    ).map((item) => parseHistory(item, aliases)),
    secure: booleanDefault(raw.secure, false, 'function secure'),
    ...(raw.location !== undefined && {
      location: string(raw.location, 'function location'),
    }),
    ...(raw.properties !== undefined && {
      properties: Object.fromEntries(
        Object.entries(object(raw.properties, 'function properties')).map(
          ([key, item]) => [key, string(item, 'function property ' + key)],
        ),
      ),
    }),
    ...(raw.doc !== undefined && { doc: string(raw.doc, 'function doc') }),
  };
}

export function parseFunctionMetadata(
  source: string | Uint8Array,
): FunctionMetadata {
  return parseFunctionMetadataObject(parseMetadataJson(source));
}
