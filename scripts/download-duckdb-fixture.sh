#!/usr/bin/env bash
set -euo pipefail

archive=${1:?Usage: download-duckdb-fixture.sh ARCHIVE_PATH BINARY_PATH}
binary=${2:?Usage: download-duckdb-fixture.sh ARCHIVE_PATH BINARY_PATH}
duck='duckdb-cli-linux-amd64.tar.gz'
source='https://github.com/duckdb/duckdb/releases/download/v2.0.1'

mkdir -p "$(dirname -- "$archive")"
if [[ ! -f "$archive" ]]; then
  curl --fail --silent --show-error --location --retry 3 \
    -o "$archive.tmp" "$source/$duck"
  mv "$archive.tmp" "$archive"
fi

printf '%s  %s\n' \
  'b676268be4d39e4e41a904442c9796c9914e645cc085c7505f048f2c992b5eca' \
  "$archive" | sha256sum --check

mkdir -p "$(dirname -- "$binary")"
tar -xOzf "$archive" duckdb > "$binary.tmp"
chmod 755 "$binary.tmp"
mv "$binary.tmp" "$binary"
