#!/usr/bin/env bash
set -euo pipefail

download() {
  if [[ ! -f "$1" ]]; then
    curl --fail --silent --show-error --location --retry 3 -o "$1.tmp" "$2"
    mv "$1.tmp" "$1"
  fi
}

duck='duckdb-cli-linux-amd64.tar.gz'
source='https://github.com/duckdb/duckdb/releases/download/v2.0.1'
download "$duck" "$source/$duck"
printf '%s  %s\n' \
  'b676268be4d39e4e41a904442c9796c9914e645cc085c7505f048f2c992b5eca' \
  "$duck" | sha256sum --check

clickhouse='clickhouse-common-static-26.9.40.9'
archive="$clickhouse-amd64.tgz"
download "$archive" "https://packages.clickhouse.com/tgz/stable/$archive"
sha='af0946109c9a67aad53c5de6c7eb4db8f919b2d623a9155404e225fd15f0c9948'
sha+='24292a238c6270060521324a060c0b31af163fa1fa89dc0a0d7865ff978a43d'
printf '%s  %s\n' "$sha" "$archive" | sha512sum --check

mkdir -p engines
tar -xzf "$duck" -C engines duckdb
tar -xOzf "$archive" "$clickhouse/usr/bin/clickhouse" > engines/clickhouse.tmp
chmod 755 engines/clickhouse.tmp
mv engines/clickhouse.tmp engines/clickhouse
