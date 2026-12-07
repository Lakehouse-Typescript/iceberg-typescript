import { stringMap } from '../../metadata/schema/values.js';
import { catalogError } from '../errors.js';
import type { TableIdentifier } from '../types.js';
import type { FileIO } from '../../io/files/file-io.js';
import {
  array,
  integer,
  object,
  parseMetadataObject,
  string,
} from '../../metadata/index.js';
import { RestCatalogError } from './errors.js';
import { assertNoReadRestrictions, emptyReadRestrictions }
  from './catalog/restriction-shape.js';
import {
  parseRemoteSigningConfig,
  parseStorageSignResult,
  storageSignBody,
} from './signing.js';
import type {
  RestStorageSignRequest,
  RestStorageSignResult,
} from './signing.js';
import type { RestTableStorage } from './table-storage.js';
import { restEndpoint, restStringMap } from './transport/transport.js';
import type {
  RequestScope,
  RestResponse,
  RestTransport,
} from './transport/transport.js';
import type {
  RestCatalogOptions,
  RestFileIOContext,
  RestLabels,
  RestTableLoadOptions,
  RestTableLocationResolver,
  RestTableResponse,
  StorageCredential,
} from './types.js';
import { parseStorageCredentials } from '../../io/locations/credentials.js';
import { hasLegacySpecs, recoverLegacySpecs }
  from '../../manifests/legacy-specs.js';
import { assertClientPlanning } from './scan/planning-mode.js';

export interface TableRoute {
  path: string;
  name: string;
}

export function parseRestLabels(value: unknown): RestLabels | undefined {
  if (value == null) {
    return;
  }
  const raw = object(value, 'REST labels');
  const labels: RestLabels = {};
  if (raw['object-labels'] != null) {
    labels['object-labels'] = stringMap(
      raw['object-labels'],
      'REST object labels',
    );
  }
  if (raw.fields != null) {
    labels.fields = array(raw.fields, 'REST field labels').map((value) => {
      const field = object(value, 'REST field label');
      return {
        'field-id': integer(field['field-id'], 'label field ID'),
        labels: stringMap(field.labels, 'field labels'),
      };
    });
  }
  return labels;
}

function parseRestTable(
  response: RestResponse,
  identifier: TableIdentifier,
  resolveLocation?: RestTableLocationResolver,
): RestTableResponse {
  const body = object(response.body, 'table response');
  const metadata = object(body.metadata, 'table metadata');
  const config = restStringMap(body.config, 'table config');
  const metadataLocation =
    body['metadata-location'] == null
      ? undefined
      : string(body['metadata-location'], 'metadata location');
  let tableLocation: string | undefined;
  if (metadata['format-version'] === 4 && metadata.location === undefined) {
    if (body['table-location'] != null) {
      tableLocation = string(body['table-location'], 'table base location');
    } else {
      tableLocation = config['table-location'] ??
        resolveLocation?.(identifier, { metadataLocation, config })?.toString();
    }
  }
  const result: RestTableResponse = {
    metadata: parseMetadataObject(
      metadata,
      tableLocation === undefined ? {} : { tableLocation },
    ),
    config,
    storageCredentials: parseStorageCredentials(
      body['storage-credentials'] ?? [],
    ),
  };
  if (metadataLocation !== undefined) {
    result.metadataLocation = metadataLocation;
  }
  if (body['remote-signing-config'] != null) {
    result.remoteSigningConfig = parseRemoteSigningConfig(
      body['remote-signing-config'],
    );
  }
  if (!emptyReadRestrictions(body['read-restrictions'])) {
    result.readRestrictions = body['read-restrictions'];
  }
  const labels = parseRestLabels(body.labels);
  if (labels !== undefined) {
    result.labels = labels;
  }
  if (response.etag !== undefined) {
    result.etag = response.etag;
  }
  return result;
}

export class RestTableAccess {
  private storage?: Promise<RestTableStorage>;
  private omitFullSnapshotParameter = false;

  constructor(
    private readonly transport: RestTransport,
    private readonly base: URL,
    private readonly options: RestCatalogOptions,
    private readonly properties: Readonly<Record<string, string>>,
  ) {}

  parse(id: TableIdentifier, response: RestResponse): RestTableResponse {
    return parseRestTable(response, id, this.options.resolveTableLocation);
  }

  private async tableLoadRequest(
    tablePath: string,
    scope: RequestScope,
    snapshots: RestTableLoadOptions['snapshots'] = 'all',
  ): Promise<RestResponse> {
    const loadScope = { ...scope, delegateStorage: true };
    const mode =
      snapshots === 'all' && this.omitFullSnapshotParameter
        ? undefined
        : snapshots;
    try {
      return await this.transport.request(
        'GET',
        tablePath,
        { snapshots: mode },
        undefined,
        loadScope,
      );
    } catch (error) {
      if (
        mode !== 'all' ||
        !(error instanceof RestCatalogError) ||
        error.status !== 400
      ) {
        throw error;
      }
    }
    // The REST default is all snapshots. Keep the explicit query on servers
    // that use it in ETags.
    const response = await this.transport.request(
      'GET',
      tablePath,
      {},
      undefined,
      loadScope,
    );
    this.omitFullSnapshotParameter = true;
    return response;
  }

  async load(
    tablePath: string,
    id: TableIdentifier,
    scope: RequestScope,
    snapshots?: RestTableLoadOptions['snapshots'],
  ): Promise<RestTableResponse> {
    return this.parse(
      id,
      await this.tableLoadRequest(tablePath, scope, snapshots),
    );
  }

  async loadForScan(
    tablePath: string,
    id: TableIdentifier,
    scope: RequestScope,
    snapshots: NonNullable<RestTableLoadOptions['snapshots']>,
  ): Promise<RestTableResponse> {
    if (snapshots === 'refs' && !this.omitFullSnapshotParameter) {
      try {
        return await this.load(tablePath, id, scope, 'refs');
      } catch (error) {
        if (!(error instanceof RestCatalogError) || error.status !== 400) {
          throw error;
        }
      }
    }
    return this.load(tablePath, id, scope, 'all');
  }

  async loadIfChanged(
    tablePath: string,
    id: TableIdentifier,
    etag: string,
    scope: RequestScope,
    snapshots?: RestTableLoadOptions['snapshots'],
  ): Promise<RestTableResponse | undefined> {
    const response = await this.tableLoadRequest(
      tablePath,
      { ...scope, ifNoneMatch: etag },
      snapshots,
    );
    return response.notModified ? undefined : this.parse(id, response);
  }

  async credentials(
    tablePath: string,
    scope: RequestScope,
    planId?: string,
  ): Promise<StorageCredential[]> {
    const { body } = await this.transport.request(
      'GET',
      tablePath + '/credentials',
      { planId },
      undefined,
      scope,
    );
    return parseStorageCredentials(
      object(body, 'load credentials response')['storage-credentials'],
    );
  }

  async sign(
    tablePath: string,
    table: RestTableResponse,
    request: RestStorageSignRequest,
    signal?: AbortSignal,
  ): Promise<RestStorageSignResult> {
    const config = { ...this.properties, ...table.config };
    const path = config['signer.endpoint'] ?? tablePath + '/sign';
    const url = URL.canParse(path)
      ? new URL(path)
      : new URL(
          path.replace(/^\/+/, ''),
          restEndpoint(config['signer.uri'] ?? this.base),
        );
    if (
      (url.protocol !== 'https:' && url.protocol !== 'http:') ||
      url.username ||
      url.password ||
      url.hash
    ) {
      throw catalogError('INVALID_RESPONSE', 'Invalid remote signer URL');
    }
    const scope: RequestScope = {
      signal,
      signingHeaders: table.remoteSigningConfig?.headers,
    };
    if (url.origin === this.base.origin) {
      scope.authConfig = table.config;
    } else {
      const signer = this.options.remoteSigner;
      const allowed = signer && restEndpoint(signer.origin);
      if (
        !signer ||
        allowed?.pathname !== '/' ||
        allowed.origin !== url.origin
      ) {
        throw catalogError(
          'ACCESS_DENIED',
          'Remote signer origin requires explicit configuration',
        );
      }
      scope.signerAuth = signer;
    }
    const { body, cacheControl } = await this.transport.request(
      'POST',
      url,
      {},
      storageSignBody(request, table.remoteSigningConfig),
      scope,
    );
    return parseStorageSignResult(body, cacheControl);
  }

  checkFileLocation(location: string): void {
    if (
      this.options.allowLocalFileIO !== true &&
      !this.options.fileIO &&
      (!/^[a-z][a-z\d+.-]*:\/\//i.test(location) || /^file:/i.test(location))
    ) {
      throw catalogError(
        'ACCESS_DENIED',
        'Local file I/O is disabled for this REST catalog',
      );
    }
  }

  async withWriteSpecs(
    tablePath: string,
    table: RestTableResponse,
    scope: RequestScope,
    io?: FileIO,
  ): Promise<RestTableResponse> {
    if (!hasLegacySpecs(table.metadata)) {
      return table;
    }
    assertNoReadRestrictions(table);
    assertClientPlanning(table);
    const metadata = await recoverLegacySpecs(
      io ?? await this.fileIO(tablePath, table, scope),
      table.metadata,
      { signal: scope.signal, requireKnownIds: true },
    );
    return { ...table, metadata };
  }

  async fileIO(
    tablePath: string,
    table: RestTableResponse,
    scope: RequestScope = {},
    planId?: string,
  ): Promise<FileIO> {
    const credentialScope = { ...scope, authConfig: table.config };
    const context: RestFileIOContext = {
      loadCredentials: () =>
        this.credentials(tablePath, credentialScope, planId),
      signStorageRequest: (request) =>
        this.sign(tablePath, table, request, scope.signal),
    };
    if (this.options.fileIO) {
      return this.options.fileIO(table, context);
    }
    this.checkFileLocation(table.metadata.location);
    if (table.metadataLocation) {
      this.checkFileLocation(table.metadataLocation);
    }
    const storage = await (this.storage ??=
      import('./table-storage.js').then(({ createRestTableStorage }) =>
        createRestTableStorage(this.options, this.properties),
      ));
    return storage(table, context, scope.signal);
  }
}
