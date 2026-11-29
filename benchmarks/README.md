# Benchmarks

Compare Iceberg TypeScript with Iceberg Go, Iceberg Rust, and other Parquet
readers. Use the same local build of Iceberg TypeScript for each comparison.

On this page

- [Set up](#set-up)
- [Compare with Iceberg Go](#iceberg-go-comparison)
- [Compare with Iceberg Rust](#iceberg-rust-comparison)
- [Compare Parquet readers](#parquet-reader-comparison)

## Set up

Use Node.js 22.15 or later. Run these commands from the repository root.
Keep the test data, tools, and reports in a separate directory so you can
reuse them.

```sh
npm ci
npm run build
bench_dir="${TMPDIR:-/tmp}/iceberg-benchmarks"
mkdir -p "$bench_dir"
```

## Iceberg Go comparison

Run the 50 workloads with Go 1.26.3 or later.

```sh
npm run bench:go -- --fixtures "$bench_dir/go-cases" \
  --output "$bench_dir/go-results.json"
```

The Go runner is pinned to [Iceberg Go at 0cbb5af].

### Workloads

Both runners use the same fixtures for metadata, planning, counts, scans,
writes, and maintenance. Use a fresh fixtures directory when fixture definitions
change. Each write trial starts with fresh metadata. In each block, both
runners reopen the table after the final timed trial to verify the result.

Scans deliver Arrow batches and verify row counts on every trial. A separate
pass checks projected values. TypeScript counts use `countRows()`. Go uses
metadata counts where the fixture permits them and reads Arrow records
otherwise. Append input preparation runs outside the timer. TypeScript receives
JavaScript rows and Go receives an Arrow record reader.

The default compares synced local TypeScript writes with Go's Hadoop catalog.
Pass `--durability buffered` to measure TypeScript with operating-system
flushing.

### Results

Each block starts both runners in fresh processes and gives them the same
shuffled workload order. The runners take turns going first across blocks.
Filesystem and read caches can warm up across trials.

The report includes individual samples, p95, block ratios, and the median of
block medians. The latency threshold is 1.05 times Go's median.

- **`--cases id,id`**. Run selected workloads. The generated `cases.json` lists
  workload IDs.
- **`--blocks`, `--samples`, `--warmups`**. Adjust the run size. Defaults are 5,
  7, and 3.
- **`--ts-entry /path/to/dist/index.js`**. Run a saved TypeScript build.
- **`--go-binary "$bench_dir/go-cases/iceberg-go"`**. Reuse the pinned Go build
  from a previous run.

[Iceberg Go at 0cbb5af]:
https://github.com/apache/iceberg-go/tree/0cbb5affc36f

## Iceberg Rust comparison

Generate 20 Iceberg v3 workloads and run them on Linux with GNU `time`
and Rust 1.95 or later, as required by the pinned Iceberg Rust revision.
Use a fresh fixture directory on a filesystem with room for about 124,000
hard-link entries per format version for the large planning cases.

```sh
node benchmarks/rust/fixtures.mjs "$bench_dir/rust-fixtures" \
  --format-version 3
cargo build --release --locked --manifest-path benchmarks/rust/Cargo.toml
npm run bench:rust -- --fixtures "$bench_dir/rust-fixtures" \
  --output "$bench_dir/rust-results.json"
```

| Planning | Arrow scan |
| --- | --- |
| Local 1,024 files | HTTP first row |
| Local 10,240 files | HTTP first 25 rows |
| Local 102,400 files | HTTP full scan across 32 files |
| Local metrics for 16 columns | HTTP selective predicate |
| Local selective file bounds | HTTP 3-column projection |
| Local predicate matching zero files | HTTP dense predicate |
| Local identity-partition pruning | Local row lineage |
| Local deletion-vector association | Local 16-column projection |
| Local eight plans on one table handle | HTTP deletion vectors |
| HTTP planning across 64 manifests | HTTP equality deletes |

Each trial runs in a fresh process. Workload time starts at table open and ends
after the full result or requested prefix is consumed. The `processMs` field
includes startup, the workload, and process exit. Peak RSS includes the
runtime. Verification compares planned files, inherited first row IDs,
delete associations, projected metrics, and Arrow values on the same fixtures
before timing. The local row-lineage scan projects two data columns alongside
`_row_id` and `_last_updated_sequence_number`.
The two prefix cases consume the same rows in file order. HTTP cases use
the same loopback server and fixed delay per request.

The default is five timed trials per engine. The JSON report includes
raw samples and per-workload medians. With `--require-wins`, every selected
workload must have strictly lower median workload time and peak RSS in
TypeScript. Use `--require-cold-wins` to require strictly lower median
process time and peak RSS for every selected workload.
Use `--cases id,id` to select IDs from the generated `cases.json`, `--samples`
to change the trial count, `--ts-entry` to select a saved TypeScript build,
`--ts-executable` to use a compatible standalone TypeScript runner, and
`--rust-binary` to use a saved Rust runner.

Generate the v2 suite with `--format-version 2`. It exercises Parquet
position deletes and a local two-column projection.

## Parquet reader comparison

Compare the public Parquet read APIs with Hyparquet 1.33.2 in Node.js and
Chromium. The 30 workloads cover full reads, column projection, and HTTP
range reads. Fixtures use PyArrow and DuckDB plus the NYC TLC January 2025
yellow taxi file. The fixture script checks the TLC file's SHA-256. Use
`--taxi-file /path/to/yellow_tripdata_2025-01.parquet` to reuse a download.

```sh
python3 -m venv "$bench_dir/python"
"$bench_dir/python/bin/pip" install \
  'pyarrow==26.0.1' 'duckdb==2.0.1' 'numpy==2.5.5'
"$bench_dir/python/bin/python" benchmarks/parquet/fixtures.py \
  "$bench_dir/parquet-fixtures"

npm install --prefix "$bench_dir/peer" --ignore-scripts \
  --save-exact hyparquet@1.33.2 hyparquet-compressors@1.1.3
npm run build:web

node --expose-gc benchmarks/parquet/run.mjs \
  "$bench_dir/parquet-fixtures" "$bench_dir/peer" node \
  "$bench_dir/parquet-node.json"
ICEBERG_CHROMIUM=/usr/bin/google-chrome \
  node --expose-gc benchmarks/parquet/run.mjs \
  "$bench_dir/parquet-fixtures" "$bench_dir/peer" chromium \
  "$bench_dir/parquet-chromium.json"
```

Both readers return row objects from the same file and projection. The
runner checks every value before timing, including nested values, nulls,
binary data, and exact 64-bit integers. Each timed run checks the row count.
Memory reads start with the file in memory. Range reads include transport
over loopback HTTP and report the median request count and bytes read across
measured trials.
The range cases request the same number of rows from each reader. For older
builds, the runner stops the iterator at that count.

Each runtime runs three warmups and seven measured trials per reader in
alternating order. The report includes the median per case, the raw samples,
and the geometric mean of the per-case Hyparquet-to-TypeScript time ratios.
A ratio above 1 favors TypeScript. Pass `PARQUET_BENCH_DIST` to use a saved
build or `PARQUET_BENCH_CASES` to run matching workload IDs.
For each runtime, the target is at least 16 cases with a faster TypeScript
median and an overall time ratio above 1.
