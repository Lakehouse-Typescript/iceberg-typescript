#!/usr/bin/env bash
set -euo pipefail

maven=https://repo.maven.apache.org/maven2/com/adobe/testing/s3mock
release=https://github.com/fsouza/fake-gcs-server/releases/download/v1.56.1
download() {
  curl -fsSL --retry 3 --output "$1" "$2"
  printf '%s  %s\n' "$3" "$1" | sha256sum --check
}

download s3mock.jar "$maven/4.12.4/s3mock-4.12.4-exec.jar" \
  a60617fe3aabb22d8ad90c2ad40d4989f23e7c7862f5efe7b26f934d516cce3c
download fake-gcs.tgz "$release/fake-gcs-server_1.56.1_Linux_amd64.tar.gz" \
  0f2f9f6884417acd5cc27126a9aa237ccc627372a4aa5008b399641de6db9469
tar -xzf fake-gcs.tgz fake-gcs-server
npm install --prefix "$PWD" --ignore-scripts --no-audit --no-fund azurite@3.38.0
