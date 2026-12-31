#!/bin/sh
# Fetch only the 56.0.0 SQLLogicTest roots and includes, never the engine or fixtures.
# --offline verifies an existing pin or builds a missing pin from the cached archive.
set -eu
umask 077
export LC_ALL=C
unset TAR_OPTIONS

die() { printf '%s\n' "$*" >&2; exit 1; }
offline=false
case $#:${1-} in
    0:) ;;
    1:--offline) offline=true ;;
    *) die "usage: $0 [--offline]" ;;
esac

# Apache DataFusion refs/tags/56.0.0^{} (peeled commit, not the tag object).
commit=7e7ae72a820e2bf87da1205b96639fba334ed2f7
archive_sha=389c06969e9c44093715ec67884317eabac476f3664aaca09b2ba775589cb008
manifest_sha=197ea666e8d7cef6a5b407ce38466c81fef6cc1a6949a0b65e0fff479cca9297
repo=$(CDPATH='' cd -P "$(dirname "$0")/.." && pwd -P)
manifest=$repo/crates/velorix-runtime/tests/fixtures/datafusion-56.0.0.files.sha256
cache=$repo/target/datafusion-slt-56.0.0
archive=$cache/source.tar.gz
pinned=$cache/pinned
suite=datafusion/sqllogictest/test_files

if command -v sha256sum >/dev/null 2>&1; then
    sha256() { sha256sum "$@"; }
else
    sha256() { shasum -a 256 "$@"; }
fi

verify_digest() {
    [ -f "$1" ] && [ ! -L "$1" ] || die "expected regular file: $1"
    sum=$(sha256 < "$1")
    [ "${sum%% *}" = "$2" ] || die "SHA-256 mismatch: $1"
}

for dir in "$repo/target" "$cache"; do
    [ ! -L "$dir" ] || die "refusing symlink: $dir"
    [ -d "$dir" ] || mkdir "$dir"
done
# Exclusive, same-filesystem staging. Never clean up another invocation's work.
stage=$cache/.fetch-slt
mkdir "$stage" || die "cannot reserve staging directory: $stage"
trap 'rm -rf "$stage"' EXIT
trap 'exit 1' HUP INT TERM

# Pin the exact list before using any of its paths as tar members or checksum inputs.
[ -f "$manifest" ] && [ ! -L "$manifest" ] || die "missing or unsafe manifest: $manifest"
cp "$manifest" "$stage/manifest"
verify_digest "$stage/manifest" "$manifest_sha"
awk '{print $2}' "$stage/manifest" > "$stage/paths"
sort "$stage/paths" > "$stage/expected"

verify_suite() (
    [ -d "$1" ] && [ ! -L "$1" ] || die "expected real directory: $1"
    cd "$1"
    [ ! -L datafusion ] && [ ! -L datafusion/sqllogictest ] && [ ! -L "$suite" ] ||
        die "symlink in suite path: $1/$suite"
    find "$suite" ! -type d ! -type f -print > "$stage/unsafe"
    [ ! -s "$stage/unsafe" ] || die "symlink or special file in $1/$suite"
    find "$suite" -type f \( -name '*.slt' -o -name '*.slt.part' \) -print > "$stage/found"
    sort "$stage/found" > "$stage/actual"
    cmp -s "$stage/expected" "$stage/actual" || die "SLT file set differs from manifest: $1/$suite"
    sha256 -c "$stage/manifest" >/dev/null || die "SLT checksum mismatch: $1/$suite"
)

[ ! -L "$archive" ] && [ ! -L "$pinned" ] || die "refusing symlink in $cache"
if [ -e "$pinned" ]; then
    if [ -e "$archive" ]; then verify_digest "$archive" "$archive_sha"; fi
    verify_suite "$pinned"
else
    if [ -e "$archive" ]; then
        [ -f "$archive" ] || die "not a regular file: $archive"
        cp "$archive" "$stage/source.tar.gz"
    else
        [ "$offline" = false ] || die "no cached archive: $archive"
        curl -q --fail --silent --show-error --proto '=https' --retry 3 \
            --connect-timeout 15 --max-time 180 --max-filesize 14459327 \
            --output "$stage/source.tar.gz" "https://codeload.github.com/apache/datafusion/tar.gz/$commit"
    fi
    verify_digest "$stage/source.tar.gz" "$archive_sha"
    awk -v prefix="datafusion-$commit/" '{print prefix $0}' "$stage/paths" > "$stage/members"
    tar -xzf "$stage/source.tar.gz" -C "$stage" -T "$stage/members"
    verify_suite "$stage/datafusion-$commit"
    [ ! -e "$pinned" ] && [ ! -L "$pinned" ] || die "pin appeared during extraction: $pinned"
    if [ ! -e "$archive" ]; then
        ln "$stage/source.tar.gz" "$archive"
    fi
    mv "$stage/datafusion-$commit" "$pinned"
fi
printf 'Verified DataFusion 56.0.0 SLT: %s/%s\n' "$pinned" "$suite"
