#!/bin/sh
# Validates the intentional separation between Velorix's MSRV and build toolchain.
set -eu

repo_root=$(CDPATH= cd -- "$(dirname -- "$0")/.." && pwd)
cd "$repo_root"

msrv=1.98.0
build_toolchain=1.100.1
builder_base='FROM rust:1.100.1-bookworm@sha256:49b7b30d7c9511319995d1d5f6ad7a1859588064d6d8cb67dac487c548d71d86 AS builder'
rust_toolchain_action_sha=df2a88e9fe4098bad09cb42c3dec7187f15861fc
build_action=./.github/actions/install-build-rust
msrv_action=dtolnay/rust-toolchain@$msrv

test "$(sed -n 's/^rust-version = "\([^"]*\)"$/\1/p' Cargo.toml)" = "$msrv"
test "$(sed -n 's/^channel = "\([^"]*\)"$/\1/p' rust-toolchain.toml)" = "$build_toolchain"

grep -Fqx "      uses: dtolnay/rust-toolchain@$rust_toolchain_action_sha" .github/actions/install-build-rust/action.yml
grep -Fqx "        toolchain: $build_toolchain" .github/actions/install-build-rust/action.yml

for dockerfile in Dockerfile.api Dockerfile.all-in-one Dockerfile.meta Dockerfile.ingest-writer; do
    grep -Fqx "$builder_base" "$dockerfile"
    grep -Fqx "RUN rustc --version | grep -Eq '^rustc 1\\.100\\.1 '" "$dockerfile"
done

toolchain_refs=$(find .github/workflows -type f \( -name '*.yml' -o -name '*.yaml' \) -exec \
    sed -n 's/^[[:space:]]*uses:[[:space:]]*\([^[:space:]#]*\)[[:space:]]*$/\1/p' {} + |
    grep -E '^(dtolnay/rust-toolchain@|\./\.github/actions/install-build-rust$)' || true)
if ! printf '%s\n' "$toolchain_refs" | awk -v build="$build_action" -v minimum="$msrv_action" '
    $0 != build && $0 != minimum {
        invalid = 1
    }
    END { exit invalid }
'; then
    echo "all Rust CI actions must use an explicit build or MSRV toolchain" >&2
    exit 1
fi

# Development validation and SQL inventory are explicitly pinned build consumers.
# Keep the inventory count and its specific workflow assertion: a count alone
# could pass if this consumer disappeared and an unrelated reference was added.
test "$(printf '%s\n' "$toolchain_refs" | awk -v ref="$build_action" '$0 == ref { count += 1 } END { print count + 0 }')" -eq 13
grep -Fqx "        uses: $build_action" .github/workflows/development-validation.yml
grep -Fqx "        uses: $build_action" .github/workflows/sql-corpus-inventory.yml
test "$(printf '%s\n' "$toolchain_refs" | awk -v ref="$msrv_action" '$0 == ref { count += 1 } END { print count + 0 }')" -eq 1
grep -Fqx "        uses: $msrv_action" .github/workflows/ci.yml

echo "Rust toolchain contract passed: MSRV $msrv; build toolchain $build_toolchain"
