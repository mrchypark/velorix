#!/bin/sh
set -eu

repo_root=$(CDPATH='' cd -- "$(dirname -- "$0")/.." && pwd -P)
rhiza_manifest="$repo_root/crates/velorix-meta/Cargo.toml"
ci_workflow="$repo_root/.github/workflows/ci.yml"
expected_version=1.27.5
expected_sha=174b28eaedab04ef98bf14ee72d24122d14f66fcde618c76028b61d9f88fff91

# rhizadb 0.37.0's published native/go.mod requires Go 1.27.5. The checksum
# is the official go.dev/dl/?mode=json linux-amd64 archive entry for that release.
grep -Fq 'rhizadb = { version = "=0.37.0"' "$rhiza_manifest" || {
  echo "rhizadb pin changed; re-audit its native Go minimum before updating this contract" >&2
  exit 1
}

for required in "Install Go $expected_version" "go-version: '$expected_version'"; do
  grep -Fq -- "$required" "$ci_workflow" || {
    echo "CI is missing Go/Rhiza toolchain contract: $required" >&2
    exit 1
  }
done

for dockerfile in Dockerfile.meta Dockerfile.all-in-one; do
  path="$repo_root/$dockerfile"
  for required in \
    "ARG GO_VERSION=$expected_version" \
    "ARG GO_TARBALL_SHA256=$expected_sha" \
    "^go version go1\\.27\\.5 linux/amd64$" \
    'GOTOOLCHAIN=local' \
    '--features "rhiza-backend"'; do
    grep -Fq -- "$required" "$path" || {
      echo "$dockerfile is missing Go/Rhiza toolchain contract: $required" >&2
      exit 1
    }
  done
done

echo "Dockerfiles match rhizadb 0.37.0 Go 1.27.5 minimum and official Go archive checksum"
