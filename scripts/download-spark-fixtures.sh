#!/usr/bin/env bash
set -euo pipefail

archive=spark-4.1.4-bin-hadoop3.tgz
spark=https://archive.apache.org/dist/spark/spark-4.1.4
spark_hash=1461b6c425d290913e7be97bfec738abc843c663d177dc57e32b82874d20144ed67
spark_hash+=dcca692a57efc4e5b40d2f001ee0e9e0d2d7b088ae58f5378ecac92739076

artifact=iceberg-spark-runtime-4.1_2.13
maven=https://repo.maven.apache.org/maven2/org/apache/iceberg
jar_hash=3123c3798af642dd537230923548e013ef41cc28b6626e5225808cf5670a0f82

if [[ ! -f "$archive" ]]; then
  curl -fsSL --retry 3 --output "$archive.tmp" "$spark/$archive"
  mv "$archive.tmp" "$archive"
fi
if [[ ! -f iceberg-spark.jar ]]; then
  curl -fsSL --retry 3 --output iceberg-spark.jar.tmp \
    "$maven/$artifact/1.12.0/$artifact-1.12.0.jar"
  mv iceberg-spark.jar.tmp iceberg-spark.jar
fi
printf '%s  %s\n' "$spark_hash" "$archive" | sha512sum --check
printf '%s  %s\n' "$jar_hash" iceberg-spark.jar | sha256sum --check
tar -xzf "$archive"
