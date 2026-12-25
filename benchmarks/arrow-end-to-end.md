# End-to-end Arrow scans

Run these commands from the Iceberg checkout. The baseline is the last
Iceberg build before the Arrow runtime change. Keep both dependency trees
separate so each build loads its own runtime.

```sh
base=$(mktemp -d)
git archive accff92bc3d2cd8e7ad61a221c017bdf693f2456 | tar -x -C "$base"
(cd "$base" && npm ci && npm run build)
npm ci
npm run build
node benchmarks/arrow-end-to-end.mjs --baseline "$base/dist" --runs 20
```

Use `--rows` and `--batch-size` to vary the workload. Omit `--baseline` for
a single build. The runner emits one JSON object per case, including median
and p95 elapsed time, median process CPU time, median time to the first usable
batch, wire bytes and a checksum.

## What the timer includes

Each sample opens table metadata, plans a scan, reads local Parquet, converts
the selected columns and consumes every returned value. The **batch** case
reads `scanArrow` directly. The **IPC** case also writes a stream with
`scanArrowIPC` and reads it incrementally with the same `readIPCStream`
consumer for both builds. This keeps the consumer constant when comparing
the two producers. The timer stops after the last batch and checksum.

Both builds read the same temporary Iceberg v3 table. Fixture creation, row
generation and appends happen before timing. Three warm-ups exercise each
case, with exact value checks on the first pass. Measured runs alternate
implementation order and verify row counts and checksums on every pass.
These are warm, local scans with one file and a single file reader.
Object storage, network latency and process startup have separate costs.

## Workloads

- **Int32** projects one required sequential ID.
- **Mixed** reads ID, a nullable city from four multilingual strings, a
  nullable double and a Boolean. Both string encodings use the same data.
- **Filtered** uses the mixed projection with a predicate on the last quarter
  of the IDs and the default dictionary encoding.
- **Unique** projects ID and a nullable customer label with one distinct
  string per non-null row. Plain UTF-8 and dictionary runs use identical rows.

## Local results

These medians compare Iceberg at `accff92b` using Apache Arrow JS 21.2.0
with the migrated build using `arrow-typescript` 0.1.0. Each run scanned
100,000 input rows in batches of up to 10,000. The filtered case returned
25,000 rows. Each comparison uses 20 timed runs per implementation.

The shared Linux host used Node.js 24.16.0 and an Intel Core i9-12900HK.
Both builds ran in the same process. The times and first ratio use
`taskset -c 2,4,6,8`. The last column shows the same comparison with default
CPU scheduling. Each ratio divides prior time by current time. Values above
1 favor the current build. Host load varied, so compare the two builds
within each workload. Small differences can vary between runs.

| Workload | Output | Prior ms | Current ms | Fixed cores | Default |
| --- | --- | ---: | ---: | ---: | ---: |
| Int32 | Batch | 56.11 | 35.99 | 1.56× | 1.35× |
| Int32 | IPC | 44.63 | 38.90 | 1.15× | 1.13× |
| Mixed dictionary | Batch | 578.67 | 151.02 | 3.83× | 3.23× |
| Mixed dictionary | IPC | 195.55 | 211.38 | 0.93× | 1.08× |
| Mixed UTF-8 | Batch | 550.69 | 314.26 | 1.75× | 1.68× |
| Mixed UTF-8 | IPC | 62.53 | 61.41 | 1.02× | 1.06× |
| Filtered | Batch | 22.88 | 10.12 | 2.26× | 2.39× |
| Filtered | IPC | 10.15 | 9.15 | 1.11× | 1.04× |
| Unique dictionary | Batch | 167.54 | 154.75 | 1.08× | 1.05× |
| Unique dictionary | IPC | 89.92 | 182.69 | 0.49× | 0.48× |
| Unique UTF-8 | Batch | 28.81 | 26.43 | 1.09× | 1.11× |
| Unique UTF-8 | IPC | 24.45 | 25.07 | 0.98× | 1.05× |

The mixed dictionary scan benefits most when the application reads each
value directly. For IPC, the shared decoder handles those reads in both
builds. The stream writer tracks distinct dictionary values across batches.
Use `arrowStringEncoding: "utf8"` for mostly unique labels to keep the
stream smaller and skip the growing dictionary.
