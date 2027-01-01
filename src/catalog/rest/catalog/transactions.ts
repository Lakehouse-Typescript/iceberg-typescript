import { assertNoReadRestrictions } from './restriction-shape.js';
import { catalogError } from '../../errors.js';
import type { TableIdentifier } from '../../types.js';
import {
  validateTableConstraints,
} from '../../../metadata/schema/constraints.js';
import type {
  TableDefinitionOptions,
} from '../../../metadata/initial-metadata.js';
import { validateSchemaVersion, validateWriteTypes }
  from '../../../metadata/schema/field-values.js';
import { cloneSchema, validateSchema }
  from '../../../metadata/schema/schema.js';
import {
  validateLegacyTableLayout,
} from '../../../metadata/schema/schema-json.js';
import { selectSnapshot } from '../../../metadata/index.js';
import type { SchemaInput, TableMetadata } from '../../../metadata/index.js';
import { legacyAbsoluteMetadataPath } from '../../../metadata/location.js';
import {
  tableStatisticsEntries,
} from '../../../metadata/metrics/statistics.js';
import { defaultFormatVersion, formatVersionProperty, tableCreationVersion }
  from '../../../metadata/schema/values.js';
import { wireSchema } from '../../../metadata/schema/wire-schema.js';
import { RestCatalogError } from '../errors.js';
import { assertClientPlanning } from '../scan/planning-mode.js';
import { restPathSegment } from '../transport/transport.js';
import type {
  RestCreateTable, RestCreateTableOptions, RestTableResponse,
} from '../types.js';
import type { RestTable } from '../table.js';
import type { RestTransaction } from '../transaction/index.js';
import type {
  RestTransactionPublisher,
  MultiTableWork,
  SingleTableWork,
} from '../transaction/publisher.js';
import { isWritableFileIO } from '../../../io/files/file-io.js';
import { WriteControl } from '../../../write/control.js';
import type {
  BranchCommitOptions,
  WriteOptions,
} from '../../../write/control.js';
import {
  requiresJavaCompatibleTruncate, validatePartitionWrite,
  validateSortOrderWrite,
} from '../../../metadata/partitioning/layout.js';
import { validateSpec } from '../../../partition/spec.js';
import { CatalogViews } from './views.js';
import { catalogCreationProperties } from '../transport/paths.js';

type TransactionWriteOptions = WriteOptions &
  Pick<BranchCommitOptions, 'retries'> & {
    /** Called when receipt checks begin. Return a shared signal to bound verification across tables. */
    verificationSignal?: () => AbortSignal;
  };

type SingleTableArguments = [
  id: TableIdentifier,
  work: SingleTableWork,
  options?: TransactionWriteOptions | undefined,
];
type MultiTableArguments = [
  ids: readonly TableIdentifier[],
  work: MultiTableWork,
  options?: TransactionWriteOptions | undefined,
];

function isSingleTableTransaction(
  args: SingleTableArguments | MultiTableArguments,
): args is SingleTableArguments {
  return 'namespace' in args[0];
}

const reservedReplacementProperties = new Set([
  formatVersionProperty,
  'uuid',
  'snapshot-count',
  'current-snapshot-id',
  'current-snapshot-summary',
  'current-snapshot-timestamp-ms',
  'current-schema',
  'default-partition-spec',
  'default-sort-order',
]);

function restCreationSettings(
  config: Readonly<Record<string, string>>,
  options: TableDefinitionOptions,
) {
  const requested = tableCreationVersion(
    options.formatVersion, options.properties?.[formatVersionProperty],
  );
  const supplied = requested === undefined
    ? options.properties
    : { ...options.properties, [formatVersionProperty]: String(requested) };
  const properties = catalogCreationProperties(config, 'table', supplied);
  const version = tableCreationVersion(
    undefined, properties?.[formatVersionProperty],
  );
  return { properties, version };
}

async function replacementMetadata(
  base: TableMetadata,
  options: Omit<RestCreateTable, 'stageCreate'>,
  config: Readonly<Record<string, string>>,
): Promise<TableMetadata> {
  const { properties, version } = restCreationSettings(config, options);
  const location =
    options.location === undefined
      ? base.location
      : legacyAbsoluteMetadataPath(options.location);
  if (location !== base.location) {
    if (
      !/^[a-z][a-z\d+.-]*:\//i.test(location) ||
      location.includes('\0') ||
      // Reject raw control characters in remote locations.
      // oxlint-disable-next-line eslint/no-control-regex
      (/[\x01-\x20?#]/.test(location) && !/^file:\/(?!\/)/i.test(location))
    ) {
      throw catalogError(
        'INVALID_ARGUMENT',
        'REST replacement requires an absolute table location',
      );
    }
    if (
      base['format-version'] === 4 &&
      (base.snapshots?.length ||
        tableStatisticsEntries(base).length ||
        base['partition-statistics']?.length ||
        base['metadata-log']?.length)
    ) {
      throw catalogError(
        'UNSUPPORTED_FEATURE',
        'REST table replacement cannot rebase retained v4 paths',
      );
    }
  }
  const persisted = Object.fromEntries(
    Object.entries(properties ?? {}).filter(
      ([key]) => !reservedReplacementProperties.has(key),
    ),
  );
  const { planTableReplacement } =
    await import('../../replace-table.js');
  const state = planTableReplacement(
    base,
    cloneSchema(options.schema),
    {
      ...options,
      formatVersion: version ?? base['format-version'],
      properties: persisted,
    },
    location,
  );
  validateTableConstraints(state);
  return state;
}

export abstract class CatalogTransactions extends CatalogViews {
  #transactions?: Promise<RestTransactionPublisher>;

  protected transactions(): Promise<RestTransactionPublisher> {
    return (this.#transactions ??=
      import('../transaction/publisher.js').then(
        ({ RestTransactionPublisher }) =>
          new RestTransactionPublisher(
            this,
            this.tables,
            (id) => this.table(id),
            this.supportsMultiTableCommit,
            this.metadataLocationGuard !== undefined,
          ),
      ));
  }

  async createTable(
    id: TableIdentifier,
    schema: SchemaInput,
    settings: RestCreateTableOptions = {},
  ): Promise<RestTable> {
    const identifier = { namespace: [...id.namespace], name: id.name };
    const response = await this.requestCreateTable(
      identifier,
      { ...settings, schema, stageCreate: false },
      settings.signal,
    );
    return this.tableHandle(identifier, response);
  }

  async createTableResponse(
    id: TableIdentifier,
    options: RestCreateTable,
    settings: Pick<WriteOptions, 'signal'> = {},
  ): Promise<RestTableResponse> {
    const identifier = { namespace: [...id.namespace], name: id.name };
    return this.requestCreateTable(
      identifier,
      options,
      settings.signal,
    );
  }

  private async requestCreateTable(
    id: TableIdentifier,
    options: RestCreateTable,
    signal?: AbortSignal,
  ): Promise<RestTableResponse> {
    const schema = cloneSchema(options.schema);
    restPathSegment(id.name);
    const { properties, version: requestedVersion } =
      restCreationSettings(this.properties, options);
    const stageCreate = options.stageCreate ?? false;
    const resolve = options.transformResolver;
    const version = requestedVersion ?? defaultFormatVersion;
    const javaCompatible = requiresJavaCompatibleTruncate({
      'format-version': version, ...(properties && { properties }),
    });
    validateSchema(schema);
    validateWriteTypes(schema, version);
    if (requestedVersion !== undefined && requestedVersion <= 2) {
      validateSchemaVersion(schema, requestedVersion);
    }
    if (requestedVersion === 1) {
      validateLegacyTableLayout(
        schema, requestedVersion, options.partitionSpec,
        options.sortOrder,
      );
    } else {
      if (options.partitionSpec) {
        validatePartitionWrite(
          schema, options.partitionSpec, version, undefined,
          javaCompatible,
        );
      }
      if (options.sortOrder) {
        validateSortOrderWrite(schema, options.sortOrder, version);
      }
    }
    if (resolve) {
      if (requestedVersion !== undefined && requestedVersion < 3) {
        throw catalogError(
          'UNSUPPORTED_FEATURE',
          'Runtime transforms require Iceberg v3 or later',
        );
      }
      if (options.partitionSpec) {
        validateSpec(
          schema,
          options.partitionSpec,
          requestedVersion ?? 3,
          false,
          resolve,
          javaCompatible,
        );
      }
      if (options.sortOrder) {
        const { rowOrdering } = await import('../../../write/sort.js');
        rowOrdering(schema, options.sortOrder, resolve);
      }
    }
    signal?.throwIfAborted();
    const table = this.tables.parse(
      id,
      await this.transport.request(
        'POST',
        this.namespace(id.namespace) + '/tables',
        {},
        {
          name: id.name,
          schema: wireSchema(schema),
          location: options.location,
          'partition-spec': options.partitionSpec,
          'write-order': options.sortOrder,
          'stage-create': stageCreate,
          properties,
        },
        {
          delegateStorage: true,
          signal,
          commit: !stageCreate,
          errorOperation: 'create',
        },
      ),
    );
    const actualVersion = table.metadata['format-version'];
    if (
      requestedVersion !== undefined &&
      requestedVersion !== actualVersion
    ) {
      const mismatch = `REST catalog returned format-version ${actualVersion
        } for requested format-version ${requestedVersion}`;
      throw catalogError(
        'INVALID_RESPONSE',
        stageCreate
          ? mismatch
          : `${mismatch}. The catalog may already have created the table.`,
      );
    }
    return table;
  }

  async createTransaction(
    id: TableIdentifier,
    options: Omit<RestCreateTable, 'stageCreate'>,
    work: (transaction: RestTransaction<undefined>) => void | Promise<void>,
    writeOptions: WriteOptions = {},
  ): Promise<RestTableResponse> {
    const control = new WriteControl(writeOptions);
    control.signal?.throwIfAborted();
    const identifier = { namespace: [...id.namespace], name: id.name };
    const base = await this.requestCreateTable(
      identifier,
      { ...options, stageCreate: true },
      control.signal,
    );
    if (
      base.metadataLocation !== undefined ||
      base.metadata.snapshots?.length ||
      selectSnapshot(base.metadata)
    ) {
      throw catalogError(
        'INVALID_RESPONSE',
        'The catalog did not return uncommitted metadata for a new table',
      );
    }
    const io = await this.tables.fileIO(this.table(identifier), base, {
      signal: control.signal,
    });
    const { RestTransactionDraft } = await import('../transaction/index.js');
    const draft = new RestTransactionDraft(
      base,
      undefined,
      io,
      isWritableFileIO(io) ? control.fileIO(io) : undefined,
      {
        mode: { kind: 'create' },
        metadataLocationGuard: this.metadataLocationGuard !== undefined,
        constraintFunctions: control.constraintFunctions,
      },
    );
    return (await this.transactions()).commitDraft(
      identifier,
      base,
      draft,
      work,
      control,
    );
  }

  async replaceTransaction(
    id: TableIdentifier,
    options: Omit<RestCreateTable, 'stageCreate'>,
    work: SingleTableWork,
    writeOptions: WriteOptions = {},
  ): Promise<RestTableResponse> {
    return this.replacementTransaction(id, options, work, writeOptions);
  }

  async createOrReplaceTransaction(
    id: TableIdentifier,
    options: Omit<RestCreateTable, 'stageCreate'>,
    work: (
      transaction: RestTransaction<string | undefined>,
    ) => void | Promise<void>,
    writeOptions: WriteOptions = {},
  ): Promise<RestTableResponse> {
    return this.replacementTransaction(
      id,
      options,
      work,
      writeOptions,
      (identifier, settings) =>
        this.createTransaction(identifier, settings, work, writeOptions),
    );
  }

  private async replacementTransaction(
    id: TableIdentifier,
    options: Omit<RestCreateTable, 'stageCreate'>,
    work: SingleTableWork,
    writeOptions: WriteOptions,
    create?: (
      id: TableIdentifier,
      options: Omit<RestCreateTable, 'stageCreate'>,
    ) => Promise<RestTableResponse>,
  ): Promise<RestTableResponse> {
    const control = new WriteControl(writeOptions);
    control.signal?.throwIfAborted();
    const identifier = { namespace: [...id.namespace], name: id.name };
    const { transformResolver, ...definition } = options;
    const settings = {
      ...structuredClone(definition),
      ...(transformResolver && { transformResolver }),
    };
    let base: RestTableResponse;
    try {
      base = await this.loadTableForWrite(identifier, {
        signal: control.signal,
      });
    } catch (error) {
      if (create && error instanceof RestCatalogError && error.status === 404) {
        return create(identifier, settings);
      }
      throw error;
    }
    assertClientPlanning(base);
    assertNoReadRestrictions(base);
    if (!base.metadataLocation) {
      throw catalogError(
        'INVALID_RESPONSE',
        'Missing committed metadata location',
      );
    }
    const state = await replacementMetadata(
      base.metadata, settings, this.properties,
    );
    const io = await this.tables.fileIO(
      this.table(identifier),
      { ...base, metadata: state },
      { signal: control.signal },
    );
    const { RestTransactionDraft } = await import('../transaction/index.js');
    const draft = new RestTransactionDraft(
      base,
      base.metadataLocation,
      io,
      isWritableFileIO(io) ? control.fileIO(io) : undefined,
      {
        mode: { kind: 'replace', state },
        metadataLocationGuard: this.metadataLocationGuard !== undefined,
        constraintFunctions: control.constraintFunctions,
      },
    );
    return (await this.transactions()).commitDraft(
      identifier,
      base,
      draft,
      work,
      control,
    );
  }

  transaction(
    id: TableIdentifier,
    work: SingleTableWork,
    options?: TransactionWriteOptions,
  ): Promise<RestTableResponse>;

  transaction(
    ids: readonly TableIdentifier[],
    work: MultiTableWork,
    options?: TransactionWriteOptions,
  ): Promise<RestTableResponse[]>;

  async transaction(
    ...args: SingleTableArguments | MultiTableArguments
  ): Promise<RestTableResponse | RestTableResponse[]> {
    const [, , options = {}] = args;
    const control = new WriteControl(options);
    control.signal?.throwIfAborted();
    const transactions = await this.transactions();
    if (isSingleTableTransaction(args)) {
      return transactions.single(
        args[0], args[1], control, options.retries, options.verificationSignal,
      );
    }
    return transactions.multi(
      args[0], args[1], control, options.retries, options.verificationSignal,
    );
  }
}
