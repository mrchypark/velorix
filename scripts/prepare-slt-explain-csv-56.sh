#!/bin/sh
# Offline only. Use the same existing, owned root as VELORIX_SLT_FIXTURE_ROOT.
# No archive paths are extracted to disk; only verified byte streams are published.
set -eu
umask 077
export LC_ALL=C
unset TAR_OPTIONS

die() { printf '%s\n' "$*" >&2; exit 1; }
[ "$#" -eq 1 ] || die "usage: $0 /absolute/owned-fixture-root"
case "$1" in /*) ;; *) die "expected an absolute fixture root" ;; esac
root=${1%/}
[ -d "$root" ] && [ ! -L "$root" ] || die "missing or unsafe fixture root: $root"
repo=$(CDPATH='' cd -P "$(dirname "$0")/.." && pwd -P)
cache=$repo/target/datafusion-slt-56.0.0
archive=$cache/source.tar.gz
manifest=$repo/crates/velorix-runtime/tests/fixtures/datafusion-56.0.0-explain-csv.tsv
commit=7e7ae72a820e2bf87da1205b96639fba334ed2f7
archive_sha=389c06969e9c44093715ec67884317eabac476f3664aaca09b2ba775589cb008
manifest_sha=1d22cd3e10c7328f0e73de006837504d48643b21714ecb4650efdf825d2df84f

if command -v sha256sum >/dev/null 2>&1; then
    sha256() { sha256sum; }
else
    sha256() { shasum -a 256; }
fi

regular() {
    [ -f "$1" ] && [ ! -L "$1" ] || die "missing or unsafe file: $1"
}
verify() {
    regular "$1"
    [ "$#" -eq 2 ] || [ "$(wc -c < "$1")" -eq "$3" ] || die "size mismatch: $1"
    sum=$(sha256 < "$1")
    [ "${sum%% *}" = "$2" ] || die "SHA-256 mismatch: $1"
}

[ ! -L "$repo/target" ] && [ ! -L "$cache" ] || die "unsafe archive cache"
regular "$archive"
regular "$manifest"
# Resolve the owned root once. Stage privately on its filesystem; never remove
# an existing directory or publish an unchecked file, even after interruption.
cd -P "$root"
[ "$(pwd -P)" != / ] || die "refusing filesystem root"
stage=$(mktemp -d ./.explain-csv-56.XXXXXXXX)
trap 'rm -rf "$stage"' 0
trap 'exit 1' HUP INT TERM
cp "$manifest" "$stage/pins"
verify "$stage/pins" "$manifest_sha"
cp "$archive" "$stage/archive"
verify "$stage/archive" "$archive_sha"

base=datafusion/core/tests
for dir in datafusion datafusion/core "$base" "$base/data" "$base/data/recursive_cte" "$base/tpch-csv"; do
    [ ! -L "$dir" ] || die "symlink in fixture path: $dir"
    if [ ! -e "$dir" ]; then mkdir "$dir"; fi
    [ -d "$dir" ] || die "not a directory: $dir"
done

# The digest-pinned manifest has six distinct basenames. Preflight every
# destination before publishing any new file. Never replace a different file.
tab=$(printf '\t')
while IFS="$tab" read -r path size digest; do
    case "$path" in '#'*|'') continue ;; esac
    staged=$stage/${path##*/}
    tar -xOzf "$stage/archive" "datafusion-$commit/$path" > "$staged"
    verify "$staged" "$digest" "$size"
    if [ -e "$path" ] || [ -L "$path" ]; then verify "$path" "$digest" "$size"; fi
done < "$stage/pins"

while IFS="$tab" read -r path size digest; do
    case "$path" in '#'*|'') continue ;; esac
    if [ ! -e "$path" ] && [ ! -L "$path" ]; then
        ln "$stage/${path##*/}" "${path%/*}/"
    fi
    verify "$path" "$digest" "$size"
done < "$stage/pins"
printf 'Verified DataFusion 56.0.0 EXPLAIN CSV fixtures in %s\n' "$root"
