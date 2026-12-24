#!/bin/sh
set -eu

repo_root=$(CDPATH='' cd -- "$(dirname -- "$0")/.." && pwd -P)
rhiza_manifest="$repo_root/crates/velorix-meta/Cargo.toml"
ci_workflow="$repo_root/.github/workflows/ci.yml"
expected_version=1.27.5

# CI builds the bundled native sources; images link the published C archive.
grep -Fq 'rhizadb = { version = "=0.54.0"' "$rhiza_manifest" || {
  echo "rhizadb pin changed; re-audit its native Go minimum before updating this contract" >&2
  exit 1
}

for required in \
  "Install Go $expected_version" \
  "go-version: '$expected_version'"; do
  grep -Fq -- "$required" "$ci_workflow" || {
    echo ".github/workflows/ci.yml is missing Go/Rhiza toolchain contract: $required" >&2
    exit 1
  }
done

for dockerfile in Dockerfile.meta Dockerfile.all-in-one; do
  path="$repo_root/$dockerfile"
  for required in \
    'GOTOOLCHAIN=local' \
    'RUN sh /tmp/fetch-rhiza-native.sh /opt/rhiza-native' \
    'ENV RHIZA_NATIVE_LIB_DIR=/opt/rhiza-native' \
    '--features "rhiza-backend"'; do
    grep -Fq -- "$required" "$path" || {
      echo "$dockerfile is missing Go/Rhiza toolchain contract: $required" >&2
      exit 1
    }
  done
done

# Match the literal shell variable in the fetch script.
# shellcheck disable=SC2016
grep -Fq 'releases/download/v0.54.0/librhiza_ffi-0.54.0-$target.a' "$repo_root/scripts/fetch-rhiza-native.sh"
grep -Fq 'target=x86_64-unknown-linux-gnu' "$repo_root/scripts/fetch-rhiza-native.sh"
grep -Fq '4be97b8effa244862d329b3067febe7cc7d57f721e8cbc41478051546ef49152' "$repo_root/scripts/fetch-rhiza-native.sh"
grep -Fq 'target=aarch64-unknown-linux-gnu' "$repo_root/scripts/fetch-rhiza-native.sh"
grep -Fq 'a711689d065fb98c5a917f85495b0a824086afb9db11963a3596214868e12ad9' "$repo_root/scripts/fetch-rhiza-native.sh"

echo "Rhiza 0.54.0: CI Go 1.27.5 and pinned Linux AMD64/ARM64 native archives configured"
