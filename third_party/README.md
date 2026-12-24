# Vendored Zstandard dependency backport

Only `foyer-storage` needs a local patch. Arrow IPC and Parquet 60.2 use
`zstd ^0.14.3` and `zstd ^0.14`, respectively, without local patches.
The Foyer payload is unchanged except for the normalized manifest dependency
below. The published `foyer-storage` archive contains no separate
license or notice file; its normalized and original manifests identify its
license as `Apache-2.0`. That SPDX license is supplied by the byte-identical
`third_party/LICENSE-APACHE-2.0.txt` copy of Arrow IPC's published license
text. Upstream copyright headers are unchanged, and no Foyer NOTICE file is
added because none was present in its published payload.

| Crate | Published source | Original `.crate` SHA-256 |
| --- | --- | --- |
| `foyer-storage 0.22.6` | <https://crates.io/crates/foyer-storage/0.22.6> | `118192f532ba013f0cdc607efc22324b9ed855baed185608af0daa986e835c6b` |

The archive checksum matched the pre-backport lockfile and crates.io sparse
index. The patched path entry has no registry checksum. The only change is:

| File | Published requirement | Local requirement |
| --- | --- | --- |
| `foyer-storage-0.22.6/Cargo.toml` | `zstd 0.13` | `zstd 0.14.3` |

The separate `pulldown-cmark 0.13.5` security fix is resolved in the
workspace-root `Cargo.lock`; it is not part of this Zstandard backport.

Velorix's `velorix-core` dev dependency is also updated to `zstd 0.14.3`.
The workspace path patch selects Foyer globally without changing its version.
The vendored directory is excluded from workspace formatting and linting.
Its published nested lockfile is retained; Velorix uses the workspace-root
`Cargo.lock` for dependency resolution.

## Reproduction and verification contract

For source provenance, download the exact `.crate` archive from
`https://static.crates.io/crates/<crate>/<crate>-<version>.crate`, verify its
SHA-256 against the table, extract it, and compare the result with its
`third_party/<crate>-<version>` directory. The only allowed difference is the
single `zstd` version line in the normalized `Cargo.toml`; do not change
`Cargo.toml.orig`, Rust source, licenses, notices, or other published files.

For dependency resolution, require `cargo metadata --format-version 1
--locked --all-features` and the repository's exact cargo-deny command to pass.
The separate inverse dependency checks must resolve to the fixed crate versions:

```sh
cargo tree --locked --all-features -i zstd
# root package: zstd v0.14.3 (or a compatible later fixed version)

cargo tree --locked --all-features -i zstd-safe
# root package: zstd-safe v8.2.0 (or a compatible later fixed version)
```

Workspace `cargo fmt --check` and clippy operate on the declared workspace
members; the vendored package stays excluded.

For an offline source-integrity check from the repository root, run
`sh scripts/check-vendor-integrity.sh`. `third_party/SHA256SUMS` covers every
file under `third_party/foyer-storage-0.22.6`, including the approved modified
manifest. The script checks both file-list completeness and every
hash with `sha256sum` or `shasum`; it does not fetch files. Wire this command
into the security CI job.

Remove the Foyer patch when a compatible release no longer requires the
vulnerable `zstd 0.13` line and the updated locked graph passes cargo-deny.
