"""Build the independent fixtures used by the Parquet reader benchmark."""
import argparse
import hashlib
import json
import shutil
import urllib.request
from pathlib import Path

import duckdb
import numpy as np
import pyarrow as pa
import pyarrow.parquet as pq


parser = argparse.ArgumentParser(description=__doc__)
parser.add_argument("directory", type=Path)
parser.add_argument("--taxi-file", type=Path)
arguments = parser.parse_args()
directory = arguments.directory.resolve()
directory.mkdir(parents=True, exist_ok=True)

cases = []
fixtures = {}


def field(index, name, type_name, required=True):
    return dict(id=index, name=name, type=type_name, required=required)


def arrow_field(spec, data_type, include_ids):
    metadata = None
    if include_ids:
        metadata = {b"PARQUET:field_id": str(spec["id"]).encode()}
    return pa.field(spec["name"], data_type, not spec["required"], metadata)


def fixture(name, columns, codec, group, *, page="2.0", dictionary=True,
            encoding=None, include_ids=False, writer="arrow"):
    fields, arrays = zip(*columns)
    schema = pa.schema([arrow_field(s, a.type, include_ids)
                        for s, a in columns])
    table = pa.Table.from_arrays(arrays, schema=schema)
    filename = directory / (name + ".parquet")
    if writer == "duckdb":
        db = duckdb.connect()
        db.register("records", table)
        db.execute("COPY records TO ? (FORMAT parquet, COMPRESSION zstd)",
                   [str(filename)])
        db.close()
    else:
        pq.write_table(table, filename, row_group_size=group,
                       compression=codec, data_page_version=page,
                       use_dictionary=dictionary, column_encoding=encoding,
                       write_page_index=True)
    fixtures[name] = dict(filename=filename.name, codec=codec,
                          schema=fields, rowCount=table.num_rows)


def workload(name, fixture_name, columns=None, first=None):
    cases.append(dict(id=name, fixture=fixture_name, columns=columns,
                      rows=first, rangeRead=first is not None))


n = 240_000
indices = np.arange(n, dtype=np.int32)
random = np.random.default_rng(173)
groups = np.asarray(["group-a", "café-data", "花束", "group-d", "group-e"])
scores = random.normal(50, 15, n).round(3)
flat = [
    (field(1, "id", "int"), pa.array(indices)),
    (field(2, "score", "double"), pa.array(scores)),
    (field(3, "city", "string"), pa.array(groups[indices % len(groups)])),
    (field(4, "active", "boolean"), pa.array(indices % 5 != 0)),
    (field(5, "note", "string", False),
     pa.array(groups[(indices * 13) % len(groups)], mask=indices % 9 == 0)),
]
fixture("flat-snappy", flat, "snappy", 24_000, page="1.0")
fixture("flat-zstd", flat, "zstd", 120_000)
fixture("flat-gzip", flat, "gzip", 40_000, page="1.0")
fixture("duckdb-zstd", flat, "zstd", 24_000, writer="duckdb")

big = indices.astype(np.int64) + 9007199254740993
numbers = [
    flat[0],
    (field(2, "long_id", "long"), pa.array(big)),
    (field(3, "score", "double"), pa.array(scores)),
]
fixture("numbers-plain", numbers, "none", n, dictionary=False,
        include_ids=True)
fixture("numbers-delta", numbers[:2], "snappy", 60_000, dictionary=False,
        encoding="DELTA_BINARY_PACKED", include_ids=True)

regions = [
    (field(1, "country", "string"), pa.array(groups[indices % 5])),
    (field(2, "region", "string", False),
     pa.array(groups[(indices // 3) % 5], mask=indices % 11 == 0)),
]
fixture("dictionary-text", regions, "snappy", 60_000)
text = pa.array([f"item/{i:07d}/café-data/花束" for i in range(90_000)])
fixture("plain-text", [(field(1, "path", "string"), text)],
        "snappy", 30_000, dictionary=False)

nullable = [
    (field(1, "reading", "int", False),
     pa.array(indices * 3, mask=indices % 4 == 0)),
    (field(2, "signal", "double", False),
     pa.array(scores, mask=indices % 11 == 0)),
    (field(3, "active", "boolean", False),
     pa.array(indices % 5 != 0, mask=indices % 7 == 0)),
]
fixture("nullable-mixed", nullable, "zstd", 80_000, dictionary=False)

binary = pa.array([random.bytes(96) for _ in range(36_000)],
                  type=pa.binary())
fixture("binary", [(field(1, "payload", "binary"), binary)],
        "snappy", 12_000, dictionary=False)

wide = [(field(i + 1, f"v{i}", "int"),
         pa.array(indices[:60_000] * (i + 1) + i)) for i in range(24)]
fixture("wide", wide, "snappy", 20_000, dictionary=False,
        include_ids=True)

size = 60_000
nested_fields = [field(2, "value", "int"), field(3, "city", "string")]
struct = pa.StructArray.from_arrays(
    [pa.array(indices[:size]), pa.array(groups[indices[:size] % 5])],
    fields=[arrow_field(nested_fields[0], pa.int32(), True),
            arrow_field(nested_fields[1], pa.string(), True)],
    mask=pa.array(indices[:size] % 17 == 0),
)
element = arrow_field(field(5, "element", "string", False),
                      pa.string(), True)
lists = pa.array([None if i % 19 == 0 else
                  [groups[i % 5], None, groups[(i + 1) % 5]]
                  for i in range(size)], type=pa.list_(element))
fixture("nested", [
    (field(1, "event", dict(type="struct", fields=nested_fields), False),
     struct),
    (field(4, "tags", {"type": "list", "element-id": 5,
                       "element": "string", "element-required": False},
           False), lists),
], "snappy", 20_000, include_ids=True)

taxi = directory / "yellow-2025-01.parquet"
if not taxi.exists():
    if arguments.taxi_file:
        shutil.copyfile(arguments.taxi_file, taxi)
    else:
        url = ("https://d37ci6vzurychx.cloudfront.net/trip-data/"
               "yellow_tripdata_2025-01.parquet")
        with urllib.request.urlopen(url, timeout=60) as response:
            with taxi.open("wb") as target:
                shutil.copyfileobj(response, target)

with taxi.open("rb") as handle:
    sha256 = hashlib.file_digest(handle, "sha256").hexdigest()
expected_sha = (
    "9af277e4c0d3f9deb30644da822981e1e7df6af58313170fd3aa8a474485488a"
)
if sha256 != expected_sha:
    raise ValueError(f"Unexpected NYC taxi file SHA-256 {sha256}")
fixtures["taxi"] = dict(
    filename=taxi.name, codec="zstd", rowCount=3_475_226,
    schema=[field(1, "VendorID", "int", False),
            field(2, "PULocationID", "int", False),
            field(3, "trip_distance", "double", False),
            field(4, "fare_amount", "double", False)],
)

for case in (
    "flat-snappy", "flat-zstd", "flat-gzip", "duckdb-zstd",
    "numbers-plain", "numbers-delta", "dictionary-text", "plain-text",
    "nullable-mixed", "binary", "wide", "nested",
):
    workload("full-" + case, case)

for name, data, columns in (
    ("flat-int", "flat-snappy", ["id"]),
    ("flat-mixed", "flat-zstd", ["city", "score", "active"]),
    ("duckdb-text", "duckdb-zstd", ["note"]),
    ("delta-long", "numbers-delta", ["long_id"]),
    ("nullable-double", "nullable-mixed", ["signal"]),
    ("wide-sparse", "wide", ["v0", "v11", "v23"]),
    ("wide-eight", "wide", [f"v{i * 3}" for i in range(8)]),
    ("nested-struct", "nested", ["event"]),
):
    workload("project-" + name, data, columns)

for name, data, columns, rows in (
    ("flat-preview", "flat-snappy", None, 1_024),
    ("zstd-preview", "flat-zstd", None, 12_000),
    ("gzip-projection", "flat-gzip", ["id", "city"], 36_000),
    ("duckdb-projection", "duckdb-zstd", ["score", "note"], 24_000),
    ("numeric-long", "numbers-delta", ["long_id"], 240_000),
    ("wide-sparse", "wide", ["v0", "v23"], 60_000),
    ("nested-preview", "nested", ["event"], 4_096),
    ("binary-preview", "binary", None, 512),
    ("taxi-preview", "taxi", None, 1_000),
    ("taxi-100k", "taxi", None, 100_000),
):
    workload("range-" + name, data, columns, rows)

assert len(cases) == 30
for name, case in enumerate(cases, 1):
    print(f"{name:2}. {case['id']}")
(directory / "suite.json").write_text(json.dumps(dict(
    fixtures=fixtures, cases=cases, writerVersions={
        "pyarrow": pa.__version__, "duckdb": duckdb.__version__},
), indent=2) + "\n")
