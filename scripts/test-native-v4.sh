#!/usr/bin/env bash
set -euo pipefail

revision=cfc80db65bff096bc52e580d1fee9f3a78febb34
project=$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)
scratch=$(mktemp -d)
trap 'rm -rf "$scratch"' EXIT

if [[ $# -eq 0 ]]; then
  reference="$scratch/reference"
  git init -q "$reference"
  git -C "$reference" fetch --depth=1 \
    https://github.com/apache/iceberg.git "$revision"
  git -C "$reference" checkout --detach -q FETCH_HEAD
else
  reference=$(cd "$1" && pwd)
  test "$(git -C "$reference" rev-parse HEAD)" = "$revision"
fi

(
  cd "$reference"
  ./gradlew --max-workers=4 \
    -I "$project/interop/java-native-v4/classpath.gradle" \
    "-Diceberg.fixture.classpath=$scratch/classpath" \
    :iceberg-core:nativeV4Classpath
)
export ICEBERG_NATIVE_V4_CLASSPATH
ICEBERG_NATIVE_V4_CLASSPATH=$(cat "$scratch/classpath")
cd "$project"
node --test interop/java-native-v4.mjs
