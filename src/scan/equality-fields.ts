import { mayHaveAddedOrExistingFiles } from '../manifests/model.js';
import { decimalMayWiden } from '../metadata/schema/schema.js';
import type { ScanSourceTask } from './planning/index.js';
import type {
  Field,
  FormatVersion,
  Primitive,
  Schema,
  Snapshot,
} from '../metadata/index.js';
import type { ReadProjection, StoredFieldPath } from '../io/read/projection.js';
import type { ContentFileDescriptor } from '../manifests/index.js';
import { readEqualityFieldPaths } from './delete-files/equality.js';
import { includePath, fieldPath } from '../metadata/schema/fields.js';
import { loadSnapshotManifests } from '../manifests/snapshot-manifests.js';
import { FileContent } from '../manifests/wire.js';
import { readManifestSchema, readManifestBytes }
  from '../manifests/read-manifest.js';
import { IcebergError } from '../errors.js';
import {
  allowsPrimitivePromotion,
  dateToTimestamp,
  primitiveValue,
} from '../values/index.js';
import type { ScanContext } from './tasks/types.js';
import { equalityIdsFor } from './tasks/delete-loader.js';

type EqualityFieldContext = Pick<
  ScanContext<unknown, ScanSourceTask>,
  'scanIO' | 'schema' | 'options' | 'metadata'
>;

function promotedEqualityType(
  type: Primitive,
  known: boolean,
  candidates: readonly (Field[] | undefined)[],
  version: FormatVersion,
): Primitive {
  for (const candidate of candidates) {
    const observed = candidate?.at(-1)?.type;
    if (typeof observed !== 'string') {
      continue;
    }
    // Older Parquet writers may omit the UUID annotation on a 16-byte
    // column.
    if (
      allowsPrimitivePromotion(type, observed, version) ||
      (!known && type === 'fixed[16]' && observed === 'uuid')
    ) {
      type = observed;
    }
  }
  return type;
}

export class EqualityFieldResolver<Task extends ScanSourceTask> {
  private equalityPaths?: Map<number, Field[]>;
  private physicalEqualityPaths?: WeakMap<
    ContentFileDescriptor, Promise<StoredFieldPath>
  >;
  private archivedEqualitySchemas?: Promise<Schema[]>;

  constructor(
    private readonly scan: EqualityFieldContext,
    private readonly readOptions: ReadProjection,
    private readonly identityValues: (task: Task) => Map<number, unknown>,
    private readonly equalitySnapshots?: readonly Snapshot[],
  ) {}

  includeFields(
    task: Task,
    fields: Field[],
    equalityIds: ReadonlySet<number>,
  ): Field[] | Promise<Field[]> {
    const { schema } = this.scan;
    let historical: Map<number, Field[] | undefined> | undefined;
    for (const id of equalityIds) {
      const path = this.equalityFieldPath(id);
      const type = path?.at(-1)?.type;
      const mayWiden =
        typeof type === 'string' &&
        (type === 'int' ||
          type === 'unknown' ||
          type === 'date' ||
          decimalMayWiden(type));
      if (!path || (mayWiden && !fieldPath(schema.fields, id))) {
        (historical ??= new Map()).set(id, path);
      } else {
        fields = includePath(fields, path);
      }
    }
    return historical
      ? this.recoverEqualityFields(task, fields, historical)
      : fields;
  }

  /**
   * Resolves an equality delete field in the scan schema, or in an earlier
   * schema after the field was dropped.
   */
  private equalityFieldPath(id: number): Field[] | undefined {
    const paths = (this.equalityPaths ??= new Map());
    let path = paths.get(id);
    if (!path) {
      path = fieldPath(this.scan.schema.fields, id);
      const schemas = this.scan.metadata.schemas;
      if (!path && schemas) {
        for (let index = schemas.length - 1; index >= 0 && !path; index--) {
          const schema = schemas[index];
          if (schema) {
            path = fieldPath(schema.fields, id);
          }
        }
      }
      if (path) {
        paths.set(id, path);
      }
    }
    return path;
  }

  private storedEqualityPaths(
    file: ContentFileDescriptor,
  ): Promise<StoredFieldPath> {
    const cache = (this.physicalEqualityPaths ??= new WeakMap());
    let paths = cache.get(file);
    if (!paths) {
      const { scanIO, schema, options } = this.scan;
      paths = readEqualityFieldPaths(
        scanIO,
        file,
        schema,
        this.readOptions,
        options.encryption,
      );
      cache.set(file, paths);
    }
    return paths;
  }

  private async loadArchivedEqualitySchemas(
    snapshots: readonly Snapshot[],
  ): Promise<Schema[]> {
    const { scanIO, metadata, options } = this.scan;
    const schemas: Schema[] = [];
    const seen = new Set<string>();
    for (const snapshot of snapshots) {
      for (const manifest of await loadSnapshotManifests(
        scanIO,
        snapshot,
        metadata,
        options.encryption,
        options.readLimits,
      )) {
        if (
          seen.has(manifest.path) ||
          !mayHaveAddedOrExistingFiles(manifest)
        ) {
          continue;
        }
        seen.add(manifest.path);
        const schema =
          manifest.schemaId !== undefined
            ? (manifest.decoded?.historicalLayout?.schema ??
              metadata.schemas?.find(
                (schema) => schema['schema-id'] === manifest.schemaId,
              ))
            : await readManifestSchema(
              await readManifestBytes(scanIO, manifest),
            );
        if (schema) {
          schemas.push(schema);
        }
      }
    }
    return schemas;
  }

  private async recoverEqualityFields(
    task: Task,
    fields: Field[],
    historical: ReadonlyMap<number, Field[] | undefined>,
  ): Promise<Field[]> {
    const dataPaths = await this.storedEqualityPaths(task.file);
    const deletes = task.deletes.filter(
      ({ file }) =>
        file.content === FileContent.EqualityDeletes &&
        equalityIdsFor(file).some((id) => historical.has(id)),
    );
    const deletePaths = await Promise.all(
      deletes.map(({ file }) => this.storedEqualityPaths(file)),
    );
    const snapshots = this.equalitySnapshots;
    const needsArchive =
      snapshots &&
      [...historical].some(([id, hint]) => !hint && !dataPaths(id));
    const archived = needsArchive
      ? await (this.archivedEqualitySchemas ??=
          this.loadArchivedEqualitySchemas(snapshots))
      : [];
    const version = this.scan.metadata['format-version'];
    for (const [id, hint] of historical) {
      const known =
        hint ??
        archived.map((schema) => fieldPath(schema.fields, id)).find(Boolean);
      const dataPath = dataPaths(id);
      const keyPaths = deletePaths.map((paths) => paths(id));
      const path = known ?? keyPaths.find(Boolean) ?? dataPath;
      const leaf = path?.at(-1);
      if (!path || !leaf || typeof leaf.type !== 'string') {
        throw new IcebergError(
          'INVALID_METADATA',
          `Unknown equality field ID ${id}`,
        );
      }
      if (
        version >= 3 &&
        !known &&
        !dataPath &&
        (path.length !== 1 || !this.identityValues(task).has(id))
      ) {
        throw new IcebergError(
          'UNSUPPORTED_FEATURE',
          `Cannot recover initial default for dropped equality field ID ${
            id} missing from ${task.file.path}`,
        );
      }
      const type = promotedEqualityType(
        leaf.type, known !== undefined, [dataPath, ...keyPaths], version,
      );
      if (type === leaf.type) {
        fields = includePath(fields, path);
        continue;
      }
      const initial = leaf['initial-default'];
      const promoted = { ...leaf, type };
      if (
        leaf.type === 'date' &&
        initial != null &&
        (type === 'timestamp' || type === 'timestamp_ns')
      ) {
        promoted['initial-default'] = dateToTimestamp(
          primitiveValue('date', initial),
          type,
        );
      }
      fields = includePath(fields, [...path.slice(0, -1), promoted]);
    }
    return fields;
  }
}
