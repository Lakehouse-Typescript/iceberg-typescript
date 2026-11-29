#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."

if command -v actionlint >/dev/null; then
  exec actionlint -color
fi

dir=$(mktemp -d)
trap 'rm -rf "$dir"' EXIT
version=1.7.12
file="actionlint_${version}_linux_amd64.tar.gz"
url="https://github.com/rhysd/actionlint/releases/download/v${version}"
hash=8aca8db96f1b94770f1b0d72b6dddcb1ebb8123cb3712530b08cc387b349a3d8
curl -fsSL --retry 3 --output "$dir/$file" "$url/$file"
printf '%s  %s\n' "$hash" "$dir/$file" | sha256sum --check
tar -xzf "$dir/$file" -C "$dir" actionlint
"$dir/actionlint" -color
