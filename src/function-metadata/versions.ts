import { versionAtOrBefore } from '../catalog/sql/catalog/definition.js';
import { randomUUID } from 'node:crypto';
import { IcebergError } from '../errors.js';
import { asLong, type LongLike } from '../metadata/index.js';
import type {
  CreateFunctionMetadataOptions, FunctionDataType, FunctionDefinition,
  FunctionDefinitionInput, FunctionHistoryEntry, FunctionImplementationInput,
  FunctionMetadata, FunctionVersion, FunctionVersionSelection,
  SqlFunctionRepresentation,
} from './index.js';
import {
  functionDefinitionId, parseDefinition, parseFunctionMetadataObject,
  parseVersion,
} from './parse.js';

function implementation(
  input: FunctionImplementationInput,
  versionId: number,
  time: bigint,
): FunctionVersion {
  if (!input.representations.length) {
    throw new IcebergError(
      'INVALID_ARGUMENT',
      'A function implementation needs at least one SQL representation',
    );
  }
  return parseVersion({
    'version-id': versionId,
    'timestamp-ms': time,
    representations: input.representations,
    deterministic: input.deterministic,
    'on-null-input': input.onNullInput,
  });
}

function definitionHistory(
  definitions: readonly FunctionDefinition[],
  time: bigint,
): FunctionHistoryEntry {
  return {
    'timestamp-ms': time,
    'definition-versions': definitions.map((definition) => ({
      'definition-id': definition['definition-id'],
      'version-id': definition['current-version-id'],
    })),
  };
}

export function createFunctionMetadata(
  definitions: readonly FunctionDefinitionInput[],
  options: CreateFunctionMetadataOptions = {},
): FunctionMetadata {
  if (!definitions.length) {
    throw new IcebergError(
      'INVALID_ARGUMENT',
      'A function needs at least one definition',
    );
  }
  const time = asLong(options.now ?? Date.now(), 'function timestamp');
  const initial = definitions.map((input) =>
    parseDefinition({
      'definition-id': functionDefinitionId(
        input.parameters.map((parameter) => parameter.type),
      ),
      'specific-name': input.specificName,
      parameters: input.parameters,
      'return-type': input.returnType,
      'return-nullable': input.returnNullable,
      'function-type': input.functionType ?? 'udf',
      doc: input.doc,
      versions: [implementation(input, 1, time)],
      'current-version-id': 1,
    }),
  );
  return parseFunctionMetadataObject({
    'function-uuid': randomUUID(),
    'format-version': 1,
    definitions: initial,
    'definition-log': [definitionHistory(initial, time)],
    location: options.location,
    properties: options.properties,
    secure: options.secure,
    doc: options.doc,
  });
}

function functionDefinition(
  metadata: FunctionMetadata,
  signature: string | readonly FunctionDataType[],
): FunctionDefinition {
  const id =
    typeof signature === 'string' ? signature : functionDefinitionId(signature);
  const definition = metadata.definitions.find(
    (candidate) => candidate['definition-id'] === id,
  );
  if (!definition) {
    throw new IcebergError(
      'INVALID_ARGUMENT',
      'Unknown function definition ' + id,
    );
  }
  return definition;
}

function nextFunctionTime(metadata: FunctionMetadata, now: LongLike): bigint {
  let time = asLong(now, 'function timestamp');
  for (const entry of metadata['definition-log']) {
    const previous = entry['timestamp-ms'];
    if (previous >= time) {
      time = previous + 1n;
    }
  }
  return asLong(time, 'function timestamp');
}

function activateDefinition(
  metadata: FunctionMetadata,
  definition: FunctionDefinition,
  time: bigint,
): FunctionMetadata {
  const definitions = metadata.definitions.map((previous) =>
    previous['definition-id'] === definition['definition-id']
      ? definition
      : previous,
  );
  return parseFunctionMetadataObject({
    ...metadata,
    definitions,
    'definition-log': [
      ...metadata['definition-log'],
      definitionHistory(definitions, time),
    ],
  });
}

export function replaceFunctionDefinition(
  metadata: FunctionMetadata,
  signature: string | readonly FunctionDataType[],
  input: FunctionImplementationInput,
  now: LongLike = Date.now(),
): FunctionMetadata {
  const definition = functionDefinition(metadata, signature);
  const id = definition['definition-id'];
  let last = 0;
  for (const version of definition.versions) {
    last = Math.max(last, version['version-id']);
  }
  for (const entry of metadata['definition-log']) {
    for (const ref of entry['definition-versions']) {
      if (ref['definition-id'] === id) {
        last = Math.max(last, ref['version-id']);
      }
    }
  }
  const time = nextFunctionTime(metadata, now);
  const version = implementation(input, last + 1, time);
  return activateDefinition(
    metadata,
    {
      ...definition,
      versions: [...definition.versions, version],
      'current-version-id': version['version-id'],
    },
    time,
  );
}

export function rollbackFunctionDefinition(
  metadata: FunctionMetadata,
  signature: string | readonly FunctionDataType[],
  versionId: number,
  now: LongLike = Date.now(),
): FunctionMetadata {
  const definition = functionDefinition(metadata, signature);
  if (definition['current-version-id'] === versionId) {
    return metadata;
  }
  functionVersion(metadata, signature, { versionId });
  return activateDefinition(
    metadata,
    { ...definition, 'current-version-id': versionId },
    nextFunctionTime(metadata, now),
  );
}

export function functionVersion(
  metadata: FunctionMetadata,
  signature: string | readonly FunctionDataType[],
  selection: FunctionVersionSelection = {},
): FunctionVersion {
  const definition = functionDefinition(metadata, signature);
  const id = definition['definition-id'];
  let versionId = selection.versionId ?? definition['current-version-id'];
  if (selection.asOf !== undefined) {
    if (selection.versionId !== undefined) {
      throw new IcebergError(
        'INVALID_ARGUMENT',
        'Choose either a function version ID or a timestamp',
      );
    }
    const timestamp = asLong(
      selection.asOf instanceof Date
        ? selection.asOf.getTime()
        : selection.asOf,
      'function timestamp',
    );
    const latest = versionAtOrBefore(metadata['definition-log'], timestamp);
    const selected = latest?.['definition-versions'].find(
      (item) => item['definition-id'] === id,
    );
    if (!selected) {
      throw new IcebergError(
        'INVALID_OPERATION',
        'No retained function definition ' + id + ' at or before ' + timestamp,
      );
    }
    versionId = selected['version-id'];
  }
  const version = definition.versions.find(
    (candidate) => candidate['version-id'] === versionId,
  );
  if (!version) {
    throw new IcebergError(
      'INVALID_ARGUMENT',
      'Unknown function version ' + versionId + ' for definition ' + id,
    );
  }
  return version;
}

export function functionSql(
  metadata: FunctionMetadata,
  signature: string | readonly FunctionDataType[],
  dialect: string,
  selection?: FunctionVersionSelection,
): SqlFunctionRepresentation {
  const version = functionVersion(metadata, signature, selection);
  const key = dialect.toLowerCase();
  const representation = version.representations.find(
    (item) => item.dialect.toLowerCase() === key,
  );
  if (!representation) {
    throw new IcebergError(
      'UNSUPPORTED_FEATURE',
      'Function version ' +
        version['version-id'] +
        ' has no ' +
        dialect +
        ' SQL',
    );
  }
  return representation;
}
