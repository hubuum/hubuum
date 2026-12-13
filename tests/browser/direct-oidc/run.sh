#!/usr/bin/env bash
# Run on macOS as an unprivileged user. No provider credentials are accepted.
set -euo pipefail
umask 077
here=$(cd "$(dirname "$0")" && pwd -P)
if [[ $# -ne 0 ]]; then
  echo "Usage: bash tests/browser/direct-oidc/run.sh"
  exit 2
fi
for tool in git python3 cargo curl shasum make node npm openssl tar; do
  command -v "$tool" >/dev/null || { echo "Missing $tool" >&2; exit 1; }
done
python3 -I -S -c 'import sys; assert sys.version_info >= (3, 11)'
node -e 'if (Number(process.versions.node.split(".")[0]) < 24) throw Error("Node 24+ required")'
unset CARGO_TARGET_DIR
export CARGO_PROFILE_DEV_DEBUG=0 NEXT_TELEMETRY_DISABLED=1
repo=$(git -C "$here" rev-parse --show-toplevel)
revision=$(git -C "$repo" rev-parse --verify HEAD)
echo "Testing Hubuum $revision from git archive (excludes uncommitted changes)"
root=$(mktemp -d /tmp/hubuum-oidc.XXXXXXXX)
cd -P "$root"
export QA_ROOT="$PWD"
export PQ_LIB_DIR="$PWD/pg/lib"
export PLAYWRIGHT_BROWSERS_PATH="$PWD/browsers"
export PLAYWRIGHT_MODULE="$PWD/frontend/node_modules/playwright"
export VALKEY_SERVER="$PWD/valkey/src/valkey-server"
cleanup_fixture() {
  cd "$here"
  if [[ -n "$(find "$root" -name postmaster.pid -print -quit)" ]]; then
    echo "PostgreSQL may still be active. Check $root before removing it." >&2
  else
    rm -rf -- "$root"
  fi
}
trap cleanup_fixture EXIT
echo "Private test folder $root"
fetch_pinned() {
  local file=$1 digest=$2 url=$3
  curl --proto '=https' -fsSL --retry 2 "$url" -o "$file"
  printf '%s  %s\n' "$digest" "$file" | shasum -a 256 -c -
}
fetch_pinned cli.tar.gz 49cb95628edb21c998007ca99924623dd9899ba26ee623a65dd062bc72423b75 \
  https://codeload.github.com/hubuum/hubuum-cli/tar.gz/refs/tags/v0.0.24
fetch_pinned frontend.tar.gz 3d7fd049f515eba484562ec400cbbc4d809faae216adfe40d5982a47f256439e \
  https://codeload.github.com/hubuum/hubuum-frontend/tar.gz/refs/tags/v0.0.26
fetch_pinned valkey.tar.gz 3f9c5968701a17f16497f77396e2d1ea658c65533a455a0584d7d93fb6c072c8 \
  https://github.com/valkey-io/valkey/archive/refs/tags/9.2.2.tar.gz
fetch_pinned postgresql.tar.bz2 441dfae4280cae3e0425e5f876f80559fb0731c140f1aae22b3e5a54d0411bfd \
  https://ftp.postgresql.org/pub/source/v18.7/postgresql-18.7.tar.bz2
# Both builds use the same committed source. Only the disposable copy is patched.
git -C "$repo" archive --format=tar "$revision" > server.tar
mkdir server simulation
tar -xf server.tar -C server
tar -xf server.tar -C simulation
(cd simulation && git apply --no-index "$here/simulation.patch")

for part in cli frontend valkey; do
  mkdir "$part"
  tar -xzf "$part.tar.gz" -C "$part" --strip-components=1
done
tar -xjf postgresql.tar.bz2
(cd postgresql-18.7 && ./configure --prefix="$QA_ROOT/pg" --without-icu --without-readline --without-zlib && make -s -j6 && make -s install)
make -C valkey -j6 valkey-server
(cd cli && cargo build --locked --bin hubuum-cli)
(cd frontend && npm ci --ignore-scripts --no-audit --no-fund && npm run build && \
  cp -R public .next/standalone/ && cp -R .next/static .next/standalone/.next/ && \
  node node_modules/playwright/cli.js install chromium firefox webkit)
(cd server && cargo build --locked -F tls-rustls -F embedded-migrations --bin hubuum-admin --bin hubuum-server)
(cd simulation && cargo build --offline --locked -F tls-rustls -F embedded-migrations --bin hubuum-server)
mv simulation/target/debug/hubuum-server simulation-only

result=0
echo 'Unmodified server'
(cd server && python3 -I -S tests/python/run.py unit tooling.test_direct_oidc) || result=1
(cd server && cargo test --locked -p hubuum-auth-oidc) || result=1
(cd server && cargo test --locked -p hubuum-auth-oidc public_discovery_preflight -- --ignored) || result=1
node "$here/browsers.cjs" || result=1
echo 'Simulation with recorded discovery and synthetic credentials'
node "$here/simulation.cjs" || result=1
node "$here/clients.cjs" || result=1
exit "$result"
