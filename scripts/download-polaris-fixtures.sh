#!/usr/bin/env bash
set -euo pipefail

download() {
  if [[ ! -f "$1" ]]; then
    curl --fail --silent --show-error --location --retry 3 -o "$1.tmp" "$2"
    mv "$1.tmp" "$1"
  fi
}

polaris_url='https://archive.apache.org/dist/polaris/1.9.0'
download polaris.tgz "$polaris_url/polaris-bin-1.9.0.tgz"
silo_url='https://github.com/pgsty/silo/releases/download'
silo_url+='/RELEASE.2026-09-03T13-18-01Z'
download silo.tar.gz "$silo_url/silo_20260903131801.0.0_linux_amd64.tar.gz"

checksum='22cc37ebc8b7bd4288cd937cb5b332fbfb83e3b5bbf36a3a9c4326d48b37b5d4'
checksum+='7d2a1d3aa83e9071b508ac68cc802ef84e4ad647081839675082cfd48422341f'
printf '%s  %s\n' "$checksum" polaris.tgz | sha512sum --check
printf '%s  %s\n' \
  'cbe5c01eac0a97ccb22fa252eafa432e8608bfde7e3ea27a324cb5ed625a1e96' \
  silo.tar.gz | sha256sum --check

tar -xzf polaris.tgz polaris-bin-1.9.0/bin polaris-bin-1.9.0/server
tar -xzf silo.tar.gz silo
