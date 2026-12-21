#!/usr/bin/env bash
set -euo pipefail

download() {
  if [[ ! -f "$1" ]]; then
    curl --fail --silent --show-error --location --retry 3 -o "$1.tmp" "$2"
    mv "$1.tmp" "$1"
  fi
}

verify() {
  printf '%s  %s\n' "$1" "$2" | "$3" --check
}

bash "$(dirname "${BASH_SOURCE[0]}")/download-polaris-fixtures.sh"

source='https://github.com/lakekeeper/lakekeeper/releases/download/v0.15.1'
source+='/lakekeeper-x86_64-unknown-linux-gnu.tar.gz'
download lakekeeper.tar.gz "$source"

source='https://github.com/projectnessie/nessie/releases/download'
source+='/nessie-0.110.1'
source+='/nessie-quarkus-0.110.1-runner.jar'
download nessie.jar "$source"

source='https://github.com/apache/gravitino/releases/download/v1.3.1'
source+='/gravitino-iceberg-rest-server-1.3.1-bin.tar.gz'
download gravitino.tgz "$source"

source='https://repo.maven.apache.org/maven2/org/apache/gravitino'
source+='/gravitino-iceberg-aws-bundle/1.3.1'
source+='/gravitino-iceberg-aws-bundle-1.3.1.jar'
download gravitino-aws.jar "$source"

source='https://repo.maven.apache.org/maven2/org/postgresql/postgresql/42.7.13'
download postgresql.jar "$source/postgresql-42.7.13.jar"

verify \
  '450da6b37afce87a6e40ee94467def0664b5e879f5a8a2296b43c5a3e1796c33' \
  lakekeeper.tar.gz sha256sum

verify \
  '7261e12b156360341735adee19c5bf3c96b28ad8444101cc946e78ddbbc17687' \
  nessie.jar sha256sum

verify \
  '46524669213374b60243e7fd4b75709cbeb45ce78fd0d88fd1ac797d928ee8ba' \
  gravitino.tgz sha256sum

verify \
  'b3b77163bdeff6d2e5c0afbbdb1fdd7b50241f7972658bd785c5c53c712b3390' \
  gravitino-aws.jar sha256sum

verify \
  '6e0e4cc2d8cae902084f8a2b18728b073a6fd9d1f87c9d8bff8f298c18185b93' \
  postgresql.jar sha256sum

tar -xzf gravitino.tgz
tar -xzf lakekeeper.tar.gz lakekeeper
