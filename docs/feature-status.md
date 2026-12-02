# Feature status

First find your table's Iceberg version (v1, v2, v3, or the v4 draft).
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

V1–v3 use Avro manifests and manifest lists. Legacy v1 snapshots can also list
manifest paths directly. When scanning snapshots, the reader uses each
snapshot's partition layout. Legacy manifests may leave out a spec ID. In
those cases, the inferred ID can depend on which snapshots the scan includes.

Writes and upgrades validate the retained history. If every retained layout
has a known ID, local and SQL catalog writes and upgrades can assign a new ID
to an active legacy layout. For REST writes and upgrades, use a catalog that
returns the table UUID. If a legacy table has no UUID, have the catalog assign
and save one before committing through REST. For evolved v1 tables with inline
manifests, have the catalog return the current spec ID and the partition specs
used by retained snapshots. Reload the table through REST before writing or
upgrading.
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
| v1 | — | — |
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

- For v1 through v3 tables and Java v4 preview tables, choose a power-of-two
  width up to 1,073,741,824 for `int` and `long` truncate partitions. To move
  an existing table to a compatible width, evolve its partition spec and
  compact under the new spec.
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
elements, maps with `unknown` values, and structs whose fields are all
`unknown`. You can configure a specific format on the table or pass one with
the write.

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
| Plan scans on the server | — | — | — | Advertised endpoints |
| Single-table transactions | Yes | Yes | Yes | Server support |
| Multi-table transactions | — | Yes | Yes | Catalog transaction endpoint |
| Namespaces | — | Yes | Yes | Server support |
| Views | — | JDBC v1 | JDBC v1 | Server support |
| SQL function metadata | — | Yes | Yes | List and load on supported servers |

For browsers and Cloudflare Workers, connect to REST and use remote storage.
[Web configuration][web setup]

REST scans honor your catalog's read rules with either planning mode. When the
catalog permits manifest reads, scans recover missing first row IDs and data
sequence numbers from the selected snapshot or append range. For server-only
lineage scans, choose a catalog that supplies `first-row-id` and
`data-sequence-number` for v3 files that inherit lineage. Catalogs can send
`data-sequence-number` on the data file or on its scan task. Snapshots from
before a v3 upgrade return null lineage.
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

For multi-argument transforms, use consumers that support Iceberg's
`source-ids` metadata. Supply a deterministic `transformResolver` for
TypeScript writes. [Iceberg partition specs][partitions]

See [Java interoperability](#java-interoperability) for the v4 layouts.

## Draft v4

To try draft v4, create a table with `{ formatVersion: 4 }` or call
`await table.upgrade(4)` on a writable table. Earlier snapshots and their
equality deletes stay readable after an upgrade. Native snapshots use Parquet
root and leaf manifests. When a new row-level delete uses a Puffin deletion
vector, the same manifest entry tracks both the data file and its vector.
[Pinned v4 draft]

### Table location

The table location is the base path for relative file paths. For example,
`data/file.parquet` is resolved under the table location. New v4 paths are
stored relative to that location.

If the metadata does not include a table location, pass `{ tableLocation }` as
the last argument to `IcebergTable.fromMetadata()` or
`IcebergTable.fromMetadataJson()`. `LocalTable.open()` uses the table
directory. If input metadata omits the location, local commits keep the
location separate from metadata. Data rewrites preserve relative `file` URIs
so they still resolve under the table location after a move.

For REST, the catalog can return a `table-location` extension. If the catalog
stores the location separately, provide
`resolveTableLocation(identifier, { metadataLocation, config })` when
connecting. When a local or SQL catalog changes a table's location, it
rewrites affected manifests to keep existing data-file paths valid. It also
copies deletion vectors when a manifest changes a path from relative to
absolute. When moving a populated REST table, keep the files at the same
relative paths under the new location.

The `file` type holds inline bytes or an external URI. Avro, Parquet, and ORC
support reads and writes. Parquet uses the `FILE` annotation introduced in
[Parquet Format 2.14.0](https://parquet.apache.org/blog/2026/09/11/2.14.0/).
Relative URIs resolve against the current table location.

### Column files

Use `updateWhere(where, patch, { columnFiles: true })` to write updated values
to a column file while keeping the base data file and its row IDs. The default
format is Parquet. Pass `format: 'avro'` or `format: 'orc'` to choose another
format.

Scans match column-file values to the base file by row position and Iceberg
field ID, then apply deletes and filters. Keep nested value shapes aligned
between the two files. For lists, elements match by position. For maps, values
match existing keys. To change a map key, replace the whole map.

### Constraints and defaults

Use `constraints` at creation or `updateConstraints()` to define CHECK, UNIQUE,
and PRIMARY KEY rules. Expressions and keys use stable field IDs. An enforced
constraint is checked against staged data before publication. Use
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

Native root snapshots can use client planning over manifests. Server planning
is selected automatically when the catalog advertises
`scan-planning-v4-column-files`. When server planning is requested explicitly
or required by the catalog, each v4 data file's plan must include its
`column-files` list. An empty list represents a file with no column updates.

When a scan needs a subset of column statistics, the native v4 planner
projects those fields from manifest Parquet columns. It also skips leaf
manifests with no live entries.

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
  directions. For an upgrade with inherited data manifests only, commit a
  native v4 snapshot and then run
  `rewriteManifests({ refreshStatistics: true })` to make the new head
  readable in this Java revision. For local and SQL tables with inherited
  deletes, use `finalizeV4Upgrade()`; with REST, use
  `catalog.finalizeV4Upgrade(id)` and configure a metadata location guard.
  This publishes a native v4 head while preserving the original data files
  and historical snapshots. TypeScript
  applies inherited delete manifests in upgraded tables, including after a
  statistics rewrite. Use the pinned
  Java revision for the workflows covered by the fixture. Use TypeScript for
  inherited deletes, `file` schemas, and column-file scans.

Run the native v4 fixture from a checkout. [Verification commands]

### Java 1.12 preview layout

You can read Java 1.12 preview snapshots that use plaintext Parquet manifests.
To write the preview layout, set `write.v4.manifest-layout=java-1.12-preview`
on a new v4 table or a table whose snapshots are all earlier versions or
preview snapshots. The layout uses an Avro manifest list for plaintext Parquet
manifests. Use a schema that leaves out the `file` type and write-default
expressions.
Keep the preview setting while the table retains preview snapshots.
The Java preview round trip runs as part of `npm run test:java`.

[Pinned v4 draft]:
https://github.com/apache/iceberg/blob/6cf1f6e4e6cf/format/spec.md#L60-L72

[Native v4 Java]:
https://github.com/apache/iceberg/tree/cfc80db65bff096bc52e580d1fee9f3a78febb34

[Iceberg table specification]: https://iceberg.apache.org/spec/
[Iceberg row-level deletes]: https://iceberg.apache.org/spec/#row-level-deletes
[partitions]: https://iceberg.apache.org/spec/#partition-specs
[Verification commands]: development.md#verification
[Java 1.12 preview layout]: #java-112-preview-layout
[web setup]: configuration.md#browsers-and-cloudflare-workers
