# Benchmarks

Compare Iceberg TypeScript with Iceberg Go, Iceberg Rust, and other Parquet
readers. Each comparison uses the same local TypeScript build.

On this page

- [Set up](#set-up)
- [Measure row changes](#measure-row-changes)
- [Compare Arrow scans end to end](arrow-end-to-end.md)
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

## Measure row changes

Measure a draft v4 column update on a 22-column table or a merge-on-read
delete on a two-column table. Each invocation creates one Parquet data file
in a separate process. The main process reports wall time, CPU time, and peak
resident memory through commit, then reopens the table and checks the rows.

```sh
node --expose-gc benchmarks/row-change-performance.mjs --operation update
node --expose-gc benchmarks/row-change-performance.mjs --operation delete \
  --version 3
node --expose-gc benchmarks/row-change-performance.mjs --operation partial \
  --version 4
```

Use `--rows` to set the input size and `--build` to select a compiled
directory. For comparisons, alternate builds and compare the median results.

## Iceberg Go comparison

Run the 50 workloads with Go 1.26.3 or later.

```sh
npm run bench:go -- --fixtures "$bench_dir/go-cases" \
  --output "$bench_dir/go-results.json"
```

The Go runner is pinned to [Iceberg Go v0.8.0].

### Workloads

Both runners use the same fixtures for metadata, planning, counts, scans,
writes, and maintenance. Create a fresh fixture directory when the fixture
definitions change. Each write trial starts with fresh metadata. After the
final timed trial in each block, both runners reopen the table and check the
result.

Each scan returns Arrow batches. The runners check row counts on every trial,
then make a separate pass to check projected values. TypeScript counts use
`countRows()`. Go uses metadata counts when the fixture supports them and
reads Arrow records otherwise. Append input preparation happens outside the
timer. TypeScript receives JavaScript rows, and Go receives an Arrow record
reader.

The default compares synced local TypeScript writes with Go's Hadoop catalog.
Pass `--durability buffered` to measure TypeScript with operating-system
flushing.

### Results

Each block starts both runners in fresh processes and runs the same shuffled
workload order. Which runner goes first alternates between blocks. Filesystem
and read caches can warm up across trials.

The report includes individual samples, p95, block ratios, and the median of
block medians. The latency threshold is 1.05 times Go's median.

- **`--cases id,id`**. Run selected workloads. The generated `cases.json` lists
  workload IDs.
- **`--blocks`, `--samples`, `--warmups`**. Adjust the run size. Defaults are 5,
  7, and 3.
- **`--ts-entry /path/to/dist/index.js`**. Run a saved TypeScript build.
- **`--go-binary "$bench_dir/go-cases/iceberg-go"`**. Reuse the pinned Go build
  from a previous run.

### First scans

```sh
npm run bench:go -- --cold-scans --fixtures "$bench_dir/go-cases" \
  --cases scan-two-int-columns,scan-selective-range \
  --output "$bench_dir/go-cold-scans.json"
```

Each sample starts a fresh process, opens the table, and consumes a single scan
with zero warmups. The scan and first-batch timers start after table open. The
first-batch timer stops when the first nonempty Arrow batch arrives. The
process timer includes startup, imports, opening the table, and consuming all
batches. Both runners check row counts on the timed scan and verify values in
a separate pass. Omit `--cases` to include every scan workload. Pass
`--ts-entry` with the installed package's `dist/index.js` to measure a
published or packed build.

[Iceberg Go v0.8.0]: https://github.com/apache/iceberg-go/tree/v0.8.0

## Iceberg Rust comparison

The suite has 30 Iceberg v3 workloads. Run it on Linux with GNU `time` and
Rust 1.95 or later. The pinned Iceberg Rust revision requires this version.
For the largest planning cases, use a fresh fixture directory. Its filesystem
must support about 124,000 hard-link entries per format version.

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
| Local metrics for two of 16 columns | Local full scan across 32 files |
| HTTP pruning across eight commits | Local filter on an unprojected column |
| | Local nullable filter with a narrow string projection |
| | Local row lineage in one partition |
| | Local row lineage with deletion vectors |
| | HTTP range filter with deletion vectors |
| | Local Zstd scan across eight daily commits |
| | HTTP row lineage across two recent Zstd partitions |

Each trial runs in a fresh process. TypeScript loads the table and scan APIs,
then prepares the lazy scan readers before the timer. Applications can call
`prepareScan()` or `prepareArrowScan()` before latency-sensitive queries.
Workload time starts at table open and ends after the full result or requested
prefix is consumed. The `processMs` field includes startup, imports, scan
preparation, the workload, and process exit. Peak RSS includes the runtime.
The scan checksum reads the Arrow `int32` buffer directly in both runners.
Verification compares planned files,
inherited first row IDs, delete associations, projected metrics, and Arrow
values on the same fixtures before timing. The local row-lineage scan projects
two data columns alongside `_row_id` and `_last_updated_sequence_number`.
The two prefix cases consume the same rows in file order. HTTP cases use
the same loopback server and fixed delay per request.

The default is five timed trials per engine. The JSON report includes
raw samples, per-workload medians, and the TypeScript-to-Rust workload time
ratio. A ratio above 1 means TypeScript took longer than Rust.
With `--require-speed-wins`, every selected workload must have strictly lower
median workload time in TypeScript. With `--require-wins`, every selected
workload must have strictly lower median workload time and peak RSS in
TypeScript. Use `--require-cold-wins` to require strictly lower median
process time and peak RSS for every selected workload.
Use `--cases id,id` to select workload IDs from `cases.json`.
Use `--samples` to change the trial count.
Use `--ts-entry` to select a saved TypeScript build.
Use `--ts-executable` to select a standalone TypeScript runner.
Use `--rust-binary` to select a saved Rust runner.
Use `--batch-size 4096` to compare both engines with a smaller Arrow batch size;
the default is 16,384 rows.
Use `--count-rows-only` to time batch production separately from value iteration. The
verification samples still compare full checksums and projected values.

Use `--baseline-ts-entry /path/to/previous/dist/index.js` to compare two
TypeScript builds in the same run. The runner verifies both builds against
Rust and rotates the execution order each round. The median of the paired
TypeScript time ratios is reported as `typescriptToBaselineTimeRatio`.
A ratio below 1 favors the current build. The win checks compare the current
build with Rust.

Generate the 20-workload v2 suite with `--format-version 2`. It exercises
Parquet position deletes and a local two-column projection.

## Parquet reader comparison

Compare the local reader and Hyparquet on the same files.
After [setup](#set-up), create a Python environment for the fixture generator
and a separate npm directory for the comparison reader. The generator downloads
the January 2025 NYC yellow taxi data and checks its SHA-256 digest.
To reuse that exact file, add
`--taxi-file /path/to/yellow_tripdata_2025-01.parquet`
to the fixture command.

```sh
python3 -m venv "$bench_dir/venv"
"$bench_dir/venv/bin/python" -m pip install duckdb numpy pyarrow
"$bench_dir/venv/bin/python" benchmarks/parquet/fixtures.py \
  "$bench_dir/fixtures"
npm install --prefix "$bench_dir/peer" hyparquet hyparquet-compressors
node benchmarks/parquet/run.mjs "$bench_dir/fixtures" "$bench_dir/peer" \
  node "$bench_dir/parquet.json"
```

The JSON report includes the timings for each workload. Set
`PARQUET_BENCH_CASES` to a regular expression to select a subset.
