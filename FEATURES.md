# Iceberg TypeScript features

[Project overview](README.md) · [Quick start](README.md#quickstart) · [CLI](README.md#command-line) · [Guide](GUIDE.md)

## Create and evolve tables

- Define a schema with typed fields and infer the rows accepted by a newly
  created local table.
- Evolve schemas and partition layouts while retaining access to
  historical snapshots.

## Read and write data

- Bind a table to its schema for typed projections and scans.
- [Filter a single Parquet file](docs/api.md#filter-a-single-parquet-file)
  with the same predicates used by table scans.
- Append rows, read selected columns and apply row-level deletes according
  to the table format.

## Connect storage and catalogs

- Open local tables or connect to a REST catalog and a cloud warehouse.
- Run reads from Node.js, Bun, Deno, browsers and Cloudflare Workers.

## Plan and maintain tables

- Inspect metadata and validate manifests before processing data files.
- Plan distributed REST scans and compact data files across workers.

[Quickstart](README.md#quickstart) ·
[Browser quickstart](README.md#browser-quickstart) ·
[API guide](docs/api.md) ·
[Format and catalog coverage](docs/feature-status.md)
