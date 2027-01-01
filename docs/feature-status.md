# Feature status

[Project overview](../README.md) · [Quick start](../README.md#quickstart) · [CLI](../README.md#command-line) · [Features](../FEATURES.md) · [Guide](../GUIDE.md)

Find your table's Iceberg version first: v1, v2, v3, or the v4 draft.
Then check its data file format and catalog in the tables below.

On this page

- [Table versions and row deletes](#format-versions)
- [Data file formats](#data-file-formats)
- [Catalog support](#catalog-support)
- [Java interoperability](#interoperability)
- [Draft v4](#draft-v4)

## Format versions

| Iceberg version | What you can use |
| --- | --- |
| v1 | File scans, append, overwrite, and copy-on-write updates and deletes. |
| v2 | Row deletes, merge-on-read, branches, tags. [Java notes][v2 Java]. |
| v3 | Lineage, deletion vectors, defaults, Variant, and geospatial types. |
| [Draft v4](#draft-v4) | Opt-in support for the pinned draft. |

[v2 Java]: #java-compatibility

V3 also adds nanosecond timestamps, `unknown`, multi-argument transforms, and
table encryption keys.

V1–v3 use Avro manifests and manifest lists. Older v1 snapshots can also list
manifest paths directly. When scanning, the reader uses each snapshot's
partition layout. Older manifests may omit a spec ID. The inferred ID can
depend on which snapshots the scan includes.

Writes and upgrades check the retained history. Local and SQL catalogs can
assign an ID to an active legacy layout when every retained layout has a known
ID.

For REST writes and upgrades, use a catalog that returns the table UUID. For a
legacy table awaiting a UUID, have the catalog assign and save one before
a REST commit. For an evolved v1 table with inline manifests, the catalog must return
the current spec ID and the partition specs used by retained snapshots.
Reload the table through REST before writing or upgrading.
The metadata parser keeps signed 64-bit values exact in plain and
gzip-compressed JSON.

### Upgrade a table

- Call `upgrade()` on a writable table. Earlier snapshots and existing v1
  branches and tags stay readable. Use v2 or later to manage branches and tags.
- The first v3 write checks row counts in the files. It also checks that
  retained legacy files have unassigned lineage before it assigns row IDs.
- If legacy files already contain lineage columns, use
  `compact({ selection: { rewriteAll: true } })` on the upgraded branch to
  rewrite them.
[Iceberg table specification]

### Row changes and delete formats

| Version | Deletes scans apply | Deletes writers can add |
| --- | --- | --- |
| v1 | Read rewritten data files | Rewrite data files |
| v2 | Position, equality | Position, equality |
| v3 | Position, equality, deletion vectors | Equality, deletion vectors |
| Draft v4 | Position, equality, deletion vectors | Deletion vectors |

- **Copy-on-write.** The default for predicate deletes, updates, and merges in
  every version.
- **Merge-on-read.** Available from v2 onward. For rows that stay in their
  original files, v2 writes position delete files. V3 and draft v4 write
  Puffin deletion vectors.
- **Equality deletes.** Use `deleteEqual()` where supported. Draft v4 reads
  position and equality deletes from earlier versions and supports
  [column-file updates](#column-files).
[Write mode properties](configuration.md#table-properties) ·
[Iceberg row-level deletes]

## Data file formats

All three formats support data reads and writes, v2 position delete files,
and v2/v3 equality delete files.

| Format | Read pruning |
| --- | --- |
| Avro | File pruning from manifest metrics. |
| Parquet | File, row group, and page pruning. |
| ORC | File, stripe, and row group pruning. |

Scans use field IDs for projection and support historical partition specs and
legacy name mappings. Range reads depend on the storage adapter. Partition
statistics can use Avro, Parquet, or ORC. Table statistics and deletion vectors
use Puffin.

### Java compatibility

- Integer and long partition truncation accepts every positive width from the
  Iceberg spec, including `truncate[10]`. Set
  `write.partition.truncate-mode=java-compatible` for the power-of-two width
  checks used by the previous Java range compatibility mode.
- Floating-point partition paths use Java 21 decimal formatting. Java 17 may
  use alternate spellings for some values. Both runtimes read the file paths
  recorded in Iceberg manifests.
- Tables created with `LocalTable.create` preserve literal percent characters
  in local manifest paths for Hadoop readers. Pass a `URL` object to use a
  standard file URL.
- For Java Hadoop readers of SQL catalog tables, choose an explicit local
  table location free of percent characters when the identifier contains `%`.
- Use Avro or Parquet for UTC instants within 999 ms before the Unix epoch
  when exchanging data with Java readers. This applies to every Iceberg
  table format version.

### V3 format choices

| Use case | Format or configuration |
| --- | --- |
| Nanosecond timestamps and Variant | Avro, Parquet, or ORC. |
| Geospatial | Avro, Parquet, or ORC. Use Avro or Parquet with Java 1.12.0. |
| Variant shredding | Parquet. |
| Tables or structs containing only `unknown` fields | Avro or ORC. |
| Lists with `unknown` elements | Avro. |
| Maps with `unknown` values | Avro automatically. Parquet on request. |
| Column defaults and row lineage | Avro, Parquet, or ORC data files. |
| Signed-zero map keys with Java ORC 1.9.9 readers | Avro or Parquet. |
| Java 1.12.0 partitioning and sorting | Single-source transforms. |

Optional null defaults are written as unset metadata fields. Iceberg resolves
an unset optional default to null, including when Java 1.12.0 reads the table.

See [spatial filters](api.md#filter-spatial-data) for supported CRS and
edge-interpolation combinations.

With automatic format selection, writes use Avro for lists with `unknown`
elements, maps with `unknown` values, and structs where every field is
`unknown`. Set a format on the table or pass one to the write to choose a
different format.

Use Avro for maps with `unknown` values when exchanging tables with Java 1.12.0.
For tables exchanged with Java 1.12.0, use scalar defaults. Leave defaults
unset or null for optional list, map, and struct columns, and pass collection
and struct values explicitly when writing rows. TypeScript supports non-null
complex defaults, including an empty struct default populated by its fields'
defaults.

## Catalog support

| Operation | Directory | SQLite | PostgreSQL | REST |
| --- | --- | --- | --- | --- |
| Read and write tables | Yes | Yes | Yes | Server and storage support |
| Plan scans on the client | Yes | Yes | Yes | Catalog permission |
| Plan scans on the server | Use client planning | Use client planning | Use client planning | Advertised endpoints |
| Single-table transactions | Yes | Yes | Yes | Server support |
| Multi-table transactions | Use a catalog | Yes | Yes | Catalog transaction endpoint |
| Namespaces | Use a catalog | Yes | Yes | Server support |
| Views | Use a catalog | JDBC v1 | JDBC v1 | Server support |
| SQL function metadata | Use a catalog | Yes | Yes | List and load on supported servers |

For browsers and Cloudflare Workers, connect to REST and use remote storage.
[Web configuration][web setup]

REST scans follow the catalog's read rules with either planning mode. If the
catalog allows manifest reads, scans can recover missing first row IDs and
data sequence numbers from the selected snapshot or append range.

For server-only lineage scans, the catalog must supply `first-row-id` and
`data-sequence-number` for v3 files that inherit lineage. It can return
`data-sequence-number` on the data file or its scan task. Snapshots from
before a v3 upgrade return null lineage.

For v4 timestamp lineage, allow reads of the root and leaf manifests so the
client can recover each file's inherited timestamp.
[Draft v4 scan planning](#scan-planning)

Use SQLite or PostgreSQL to share JDBC table registrations with Java.
[Catalog setup](configuration.md)

## Interoperability

Choose a suite that matches your format, catalog, and storage to check Java
compatibility. The Java suite exchanges tables with Iceberg Java 1.12.0.
It checks metadata, data files, row deletes, schema changes, encryption, and
selected catalog operations. Iceberg Verification fixtures check
snapshots, types, and transforms.
[Verification commands]

For multi-argument transforms, use consumers that support the Iceberg
`source-ids` metadata. TypeScript writes need a deterministic
`transformResolver`. [Iceberg partition specs][partitions]

See [Java interoperability](#java-interoperability) for the v4 layouts.

## Draft v4

To try draft v4, create a table with `{ formatVersion: 4 }` or call
`await table.upgrade(4)` on a writable table. Earlier snapshots and their
equality deletes stay readable after an upgrade. Native snapshots use Parquet
root and leaf manifests. When a new row-level delete uses a Puffin deletion
vector, the same manifest entry tracks both the data file and its vector.
[Pinned v4 draft]

### Vectors and row lineage

Use a type such as `vector(float32, 3)` for a fixed-length sequence of finite,
non-null numbers. The supported element types are `int8`, `int16`, `int32`,
`int64`, `float16`, `float32`, and `float64`. Pass an array of the declared
length when writing. Use bigint values for 64-bit integers.

Avro and Parquet support vector fields. Equality filters compare their
elements. Draft v4 scans with `{ lineage: true }` also return
`_last_updated_timestamp` alongside the row ID and sequence number. The
timestamp is expressed in microseconds.

Encrypted v4 snapshots store root key metadata on the snapshot. Pass the
table's encryption options when reading or writing encrypted snapshots.

### Table location

The table location is the base path for relative file paths. For example,
`data/file.parquet` is resolved under the table location. New v4 paths are
stored relative to that location.

To supply an omitted table location, pass `{ tableLocation }` as
the last argument to `IcebergTable.fromMetadata()` or
`IcebergTable.fromMetadataJson()`. `LocalTable.open()` uses the table
directory. If input metadata omits the location, local commits keep the
location separate from metadata. Data rewrites preserve relative `file` URIs
so they still resolve under the table location after a move.

REST catalog integrations can provide the base location through the
`table-location` response field or `config["table-location"]`; these are
client-supported conventions. For other catalog configuration keys, provide
`resolveTableLocation(identifier, { metadataLocation, config })` when
connecting. When a local or SQL catalog changes a table's location, it
rewrites affected manifests to keep existing data-file paths valid. It also
copies deletion vectors when a manifest changes a path from relative to
absolute. For every v4 REST location change, configure an atomic
`metadataLocationGuard` to cover concurrent writes, including the first
snapshot. For a populated table, pass `{ relativePaths: 'rebase' }` and keep
the files at the same relative paths under the new location.

The `file` type holds inline bytes or an external URI. Avro, Parquet, and ORC
support reads and writes. Parquet uses the `FILE` annotation introduced in
[Parquet Format 2.14.0](https://parquet.apache.org/blog/2026/09/11/2.14.0/).
Relative URIs resolve against the current table location.

### Column files

Use `updateWhere(where, patch, { columnFiles: true })` to write changed values
to a column file. The base data file and its row IDs stay in place. The
default format is Parquet. Pass `format: 'avro'` or `format: 'orc'` to choose
another format.

For a fixed patch such as `{ status: 'paid' }`, the writer projects the
filter and patch columns along with the fields needed for deletes and row
lineage. A callback receives the complete row. When reusing a prepared column
file on retry, the writer checks the entire base file for concurrent changes
because the column file covers every row position.

Scans match column-file values to the base file by row position and Iceberg
field ID, then apply deletes and filters. Keep nested value shapes aligned
between the two files. For lists, elements match by position. For maps, values
match existing keys. To change a map key, replace the whole map.

### Constraints and defaults

Use `constraints` at creation or `updateConstraints()` to define CHECK, UNIQUE,
and PRIMARY KEY rules. Expressions and keys use stable field IDs. The writer
checks enforced constraints against staged data before publishing. Use
`validateConstraints({ names, branch })` to record results for existing rows
and keep their data files intact.

Leave a field out of a row to use its write-default expression.
`sql_functions.current_timestamp` uses one timestamp per write. Pass
`writeDefaultFunctions` for additional write-default functions and
`constraintFunctions` for deterministic CHECK functions.

To enforce constraints with REST, supply an atomic metadata location
assertion through `metadataLocationGuard`. When editing constraints, use
`constraintUpdates` to encode the actions your catalog understands.

### Scan planning

Native root snapshots can use client planning over manifests. The client uses
server planning automatically when the catalog advertises
`scan-planning-v4-column-files`. If you request server planning, or the
catalog requires it, each v4 data file's plan must include a `column-files`
list. An empty list indicates zero column updates for that file.

When a scan needs a subset of column statistics, the native v4 planner
projects those fields from manifest Parquet columns. It reads leaf
manifests with live entries and skips the rest.

Use automatically assigned partition field IDs for new v4 partition fields.
The allocator reserves the statistics ID ranges and preserves IDs already
assigned to partition fields. Manifests include stats with IDs distinct from
their partition fields.

Use `rewriteManifests({ refreshStatistics: true })` to recompute scalar metrics
over visible rows while preserving data paths, row lineage, column files, and
deletion vectors. Stats-only fields can be added to v3 and v4 tables to track
partition values or deterministic value expressions. Native v4 manifests also
track estimated uncompressed byte counts for strings, binary, Variant, and
geospatial values. Hadoop-backed upgrades qualify legacy paths with the
filesystem scheme and authority.

### Java interoperability

- **Java 1.12.0** exchanges the preview layout, including Avro manifest lists,
  plaintext Parquet manifests, and Puffin deletion vectors.
- **[Iceberg Java revision `cfc80db`][Native v4 Java]** exchanges native root
  and leaf manifests, Parquet rows, and colocated deletion vectors in both
  directions.
  - If an upgrade has only inherited data manifests, commit a native v4
    snapshot. Then run `rewriteManifests({ refreshStatistics: true })` so this
    Java revision can read the new head.
  - For local and SQL tables with inherited deletes, use
    `finalizeV4Upgrade()`. For REST, use
    `catalog.finalizeV4Upgrade(id)` and configure a metadata location guard.
    This publishes a native v4 head and keeps the original files and history.
  - TypeScript applies inherited delete manifests after an upgrade, including
    after a statistics rewrite. Use the pinned Java revision for workflows
    covered by the fixture. Use TypeScript for inherited deletes, `file`
    schemas, and column-file scans.

Run the native v4 fixture from a checkout. [Verification commands]

### Java 1.12 preview layout

You can read Java 1.12 preview snapshots that use plaintext Parquet manifests.
To write the preview layout, set `write.v4.manifest-layout=java-1.12-preview`
on a new v4 table. You can also set it on a table whose snapshots are all
earlier versions or preview snapshots. The layout uses an Avro manifest list
and plaintext Parquet manifests. For this layout, leave the `file` type and
write-default expressions out of the schema. Keep this setting while the
table has preview snapshots.
The Java preview round trip runs as part of `npm run test:java`.

[Pinned v4 draft]:
https://github.com/apache/iceberg/blob/1206dce6e7ce/format/spec.md

[Native v4 Java]:
https://github.com/apache/iceberg/tree/cfc80db65bff096bc52e580d1fee9f3a78febb34

[Iceberg table specification]: https://iceberg.apache.org/spec/
[Iceberg row-level deletes]: https://iceberg.apache.org/spec/#row-level-deletes
[partitions]: https://iceberg.apache.org/spec/#partition-specs
[Verification commands]: development.md#verification
[Java 1.12 preview layout]: #java-112-preview-layout
[web setup]: configuration.md#browsers-and-cloudflare-workers
