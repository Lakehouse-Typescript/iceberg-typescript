# Local scan and append performance

Build the project and run these commands from the repository root.

```sh
npm run build
node benchmarks/scan-performance.mjs --rows 1000000 --files 32 \
  --table /tmp/iceberg-performance --filter range --metrics
node benchmarks/scan-performance.mjs --rows 1000000 \
  --table /tmp/iceberg-performance --filter equality --columns id --metrics
node benchmarks/arrow-dictionary-performance.mjs --rows 100000 --runs 5
node benchmarks/append-performance.mjs --rows 1000000 --runs 3
node benchmarks/aggregate-performance.mjs --rows 100000 --runs 5
node benchmarks/aggregate-performance.mjs --uuid-filters --rows 100000 --runs 5
node benchmarks/sorted-append.mjs --rows 50000 --runs 5
node --expose-gc benchmarks/equality-delete-planning.mjs --files 4096 --runs 5
```

The scan benchmark creates a table when the supplied path is new and reuses it
when it exists. Use a fresh path when changing the fixture shape, file count,
partitioning or row-group size. Omit `--table` for a temporary table.
`--partitioned` creates identity partitions on service. `--row-group-bytes`
sets the Parquet row-group target. The filters include `all`, `equality`,
`partition`, `selective`, `range`, `dense` and `none`.

Select `--modes columns,arrow,utf8,rows` and `--consume none`, `values` or
`both`. Read time includes output construction. Consumption time measures
value access and checksums. The optional metrics pass reports planned files,
observed storage bytes and returned rows separately from the timed runs.
`--build` selects a saved build directory for comparisons.

The layout pass also counts row groups skipped by footer statistics and rows
in the remaining candidate groups. Candidate rows provide an upper bound on
rows that may need decoding. Page indexes, dictionaries and Bloom filters can
reduce the actual work further.

The Arrow dictionary benchmark measures construction and value consumption
separately for packed UTF-8 and string arrays. Use `--compare-build` to
interleave two builds, and `--shape high`, `low`, `unicode` or `surrogates`
to select a data shape. Each build's output is checked against the input.

The append benchmark prepares input before timing and verifies each committed
table afterward. It reports elapsed time and CPU time for each run. Use
`--durability buffered` for buffered writes and
`--directory` to select a filesystem for temporary tables. Reported file
sizes cover Parquet data files.

The aggregate benchmark queries count, null count, min and max together for
each of three nullable Parquet columns (int, decimal and UUID). The manifest
stores counts without bounds so each query must scan the column. Use
`--compare-build` to alternate two builds on the same table. Timings exclude
fixture creation, opening the table, warm-up and result checks.

With `--uuid-filters`, the aggregate benchmark runs `countRows()` with UUID
equality, a range predicate and `IN` lists of 4 and 256 values. It checks
each count against the integer IDs used to generate the UUIDs.

The sorted append benchmark measures buffered writes with shuffled integer,
decimal and UUID keys. It checks each file's sort order ID and reads back
every row ID in order. Keep the input small enough to fit one file.
Use `--build` to compare against a saved build.

The equality delete benchmark times `planFiles()` on a local v2 table with
one two-row data file and one single-key delete file per pair. It checks that
each task gets exactly the delete for its first row. Use `--compare-build`
to alternate two builds on the same table. Timings exclude the warm-up,
table creation, reopening and result checks.

The position delete benchmark streams every even position from a single file.
It measures the delete commit and peak process RSS, then reopens the table
and checks every surviving row. Fixture creation runs in a separate process.
Use `--operation merge` on v3 or v4 to start with the even positions already
deleted and time a second commit deleting positions 0 and 1. The scan checks
that position 0 stays deleted and only one additional row disappears.
Use `--operation partial` to include predicate evaluation, or pass `--build`
to compare with a saved build.

```sh
node --expose-gc benchmarks/row-change-performance.mjs \
  --operation positions --version 3 --rows 1000000
```

## Engineering options

The scores are design judgments on a 0–100 scale. The total weights
specification fit, Java design alignment and practical value in a
100:60:40 ratio. Arrow output
is a library interface, so Java alignment is an architectural judgment.

| Approach | Specification | Java | Practical value | Total |
| --- | ---: | ---: | ---: | ---: |
| Build Arrow dictionaries from packed UTF-8 | 100 | 85 | 95 | 95 |
| Reuse physical Parquet dictionaries | 100 | 90 | 78 | 93 |
| Specialize delta string decoding | 100 | 80 | 72 | 88 |
| Add a native decoding backend | 100 | 65 | 60 | 82 |

## String write options

The same specification, Java and practical-value weights apply here.

| Approach | Specification | Java | Practical value | Total |
| --- | ---: | ---: | ---: | ---: |
| Pack ASCII delta pages into byte buffers | 100 | 95 | 90 | 96 |
| Build and encode individual string suffixes | 100 | 70 | 65 | 84 |
| Add a native string encoder | 100 | 65 | 60 | 82 |
