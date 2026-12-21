#!/usr/bin/env bash
set -euo pipefail

: "${WRANGLER_BIN:?Set WRANGLER_BIN}"
: "${CLOUDFLARE_ACCOUNT_ID:?Set CLOUDFLARE_ACCOUNT_ID}"
: "${CLOUDFLARE_API_TOKEN:?Set CLOUDFLARE_API_TOKEN}"
: "${CLOUDFLARE_R2_BUCKET:?Set CLOUDFLARE_R2_BUCKET}"
: "${CLOUDFLARE_WORKERS_SUBDOMAIN:?Set CLOUDFLARE_WORKERS_SUBDOMAIN}"

if [[ ! $CLOUDFLARE_ACCOUNT_ID =~ ^[a-f0-9]{32}$ ]]; then
  echo 'Invalid account ID'
  exit 1
fi
label='^[a-z0-9][a-z0-9-]{1,61}[a-z0-9]$'
if [[ ! $CLOUDFLARE_R2_BUCKET =~ $label ]]; then
  echo 'Invalid R2 bucket'
  exit 1
fi
subdomain='^[a-z0-9]([a-z0-9-]{0,61}[a-z0-9])?$'
if [[ ! $CLOUDFLARE_WORKERS_SUBDOMAIN =~ $subdomain ]]; then
  echo 'Invalid Workers subdomain'
  exit 1
fi

root=$(cd "$(dirname "$0")/.." && pwd)
scratch=$(mktemp -d "${RUNNER_TEMP:-${TMPDIR:-/tmp}}/iceberg-worker.XXXXXX")
umask 077
export HOSTED_WORKER_RUN HOSTED_WORKER_TOKEN HOSTED_WORKER_URL
random_hex() {
  node -p "require('node:crypto').randomBytes($1).toString('hex')"
}
HOSTED_WORKER_RUN=$(random_hex 16)
HOSTED_WORKER_TOKEN=$(random_hex 32)
host="iceberg-interop-${HOSTED_WORKER_RUN}.${CLOUDFLARE_WORKERS_SUBDOMAIN}"
HOSTED_WORKER_URL="https://${host}.workers.dev"
deployment_started=0
deployed=0

cleanup() {
  status=$?
  trap - EXIT
  set +e
  if (( deployed )); then
    node "$root/scripts/check-hosted-worker.mjs" cleanup || {
      echo "R2 cleanup failed for prefix interop/${HOSTED_WORKER_RUN}/"
      status=1
    }
  fi
  if (( deployment_started )); then
    "$WRANGLER_BIN" delete --config "$scratch/wrangler.json" || {
      echo "Worker cleanup failed for iceberg-interop-${HOSTED_WORKER_RUN}"
      status=1
    }
  fi
  if [[ -f "$scratch/secrets.json" ]]; then unlink "$scratch/secrets.json"; fi
  exit "$status"
}
trap cleanup EXIT

node "$root/scripts/build-hosted-worker-check.mjs" "$scratch/worker.mjs"
node --input-type=module - "$scratch" <<'JS'
import { writeFileSync } from 'node:fs';
import { join } from 'node:path';
const directory = process.argv[2];
writeFileSync(join(directory, 'wrangler.json'), JSON.stringify({
  name: 'iceberg-interop-' + process.env.HOSTED_WORKER_RUN,
  main: './worker.mjs',
  compatibility_date: '2026-07-30',
  workers_dev: true,
  r2_buckets: [{
    binding: 'DATA', bucket_name: process.env.CLOUDFLARE_R2_BUCKET,
  }],
}));
const secret = { TEST_TOKEN: process.env.HOSTED_WORKER_TOKEN };
writeFileSync(join(directory, 'secrets.json'), JSON.stringify(secret));
JS
cd "$scratch"
export CI=true WRANGLER_SEND_METRICS=false
deployment_started=1
"$WRANGLER_BIN" deploy --config "$scratch/wrangler.json" --no-bundle \
  --no-autoconfig --secrets-file "$scratch/secrets.json"
deployed=1
node "$root/scripts/check-hosted-worker.mjs" run
