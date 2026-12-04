#!/bin/sh
set -eu

if [ "$#" -ne 1 ] || [ "${1#/}" = "$1" ]; then
    echo "usage: $0 /absolute/owned-fixture-root" >&2
    exit 2
fi

root=$1
repo=$(CDPATH= cd -- "$(dirname -- "$0")/.." && pwd -P)
manifest=$repo/crates/velorix-runtime/tests/fixtures/datafusion-local-files.tsv
mkdir -p "$root"
[ -d "$root" ] && [ ! -L "$root" ] || { echo "unsafe fixture root: $root" >&2; exit 1; }

case "$(uname -s)" in
    Darwin) hash_cmd=shasum; hash_args='-a 256' ;;
    *) hash_cmd=sha256sum; hash_args= ;;
esac
command -v curl >/dev/null 2>&1 || { echo "curl is required" >&2; exit 1; }
command -v "$hash_cmd" >/dev/null 2>&1 || { echo "$hash_cmd is required" >&2; exit 1; }

stage=$(mktemp -d "$root/.fixture-fetch.XXXXXX")
trap 'rm -rf "$stage"' 0
trap 'exit 1' HUP INT TERM

seen_csv=0
seen_parquet=0
while IFS="$(printf '\t')" read -r path size expected || [ -n "$path" ]; do
    case "$path" in ''|'#'*) continue ;; esac
    case "$path" in
        testing/data/csv/aggregate_test_100.csv)
            [ "$seen_csv" -eq 0 ] || { echo "duplicate fixture manifest path: $path" >&2; exit 1; }
            seen_csv=1
            url=https://raw.githubusercontent.com/apache/arrow-testing/7df2b70baf4f081ebf8e0c6bd22745cf3cbfd824/data/csv/aggregate_test_100.csv ;;
        parquet-testing/data/alltypes_plain.parquet)
            [ "$seen_parquet" -eq 0 ] || { echo "duplicate fixture manifest path: $path" >&2; exit 1; }
            seen_parquet=1
            url=https://raw.githubusercontent.com/apache/parquet-testing/107b36603e051aee26bd93e04b871034f6c756c0/data/alltypes_plain.parquet ;;
        *) echo "unexpected fixture manifest path: $path" >&2; exit 1 ;;
    esac
    case "$size:$expected" in
        14673:7c11dc51ba127c6b2b368dcb2fe22aceefb9e412ce8735c39586d969de4a3c38|1851:12a618d20a59ee0967fef45e7ec1ff6d451e724838edc1bbeac780ca15e8fcc4) ;;
        *) echo "unexpected fixture manifest digest or size: $path" >&2; exit 1 ;;
    esac
    staged=$stage/$(basename "$path")
    curl --fail --location --silent --show-error --connect-timeout 15 --max-time 120 --max-filesize "$size" "$url" -o "$staged"
    actual_size=$(wc -c < "$staged" | tr -d ' ')
    [ "$actual_size" = "$size" ] || { echo "fixture size mismatch: $path" >&2; exit 1; }
    if [ -n "$hash_args" ]; then
        actual_hash=$($hash_cmd $hash_args "$staged" | awk '{print $1}')
    else
        actual_hash=$($hash_cmd "$staged" | awk '{print $1}')
    fi
    [ "$actual_hash" = "$expected" ] || { echo "fixture SHA-256 mismatch: $path" >&2; exit 1; }
done < "$manifest"
[ "$seen_csv" -eq 1 ] && [ "$seen_parquet" -eq 1 ] || {
    echo "fixture manifest must contain each pinned CSV and Parquet path exactly once" >&2; exit 1;
}

while IFS="$(printf '\t')" read -r path size expected || [ -n "$path" ]; do
    case "$path" in ''|'#'*) continue ;; esac
    dest=$root/$path
    current=$root
    rest=${path%/*}
    old_ifs=$IFS
    IFS=/
    set -- $rest
    IFS=$old_ifs
    for component do
        current=$current/$component
        [ ! -L "$current" ] || { echo "symlink in fixture path: $current" >&2; exit 1; }
        if [ ! -e "$current" ]; then mkdir "$current"; fi
        [ -d "$current" ] || { echo "non-directory fixture parent: $current" >&2; exit 1; }
    done
    if [ -e "$dest" ] || [ -L "$dest" ]; then
        [ -f "$dest" ] && [ ! -L "$dest" ] || { echo "unsafe existing fixture: $dest" >&2; exit 1; }
        if [ -n "$hash_args" ]; then
            existing_hash=$($hash_cmd $hash_args "$dest" | awk '{print $1}')
        else
            existing_hash=$($hash_cmd "$dest" | awk '{print $1}')
        fi
        [ "$(wc -c < "$dest" | tr -d ' ')" = "$size" ] && [ "$existing_hash" = "$expected" ] || {
            echo "refusing to overwrite different fixture: $dest" >&2; exit 1;
        }
    fi
done < "$manifest"

while IFS="$(printf '\t')" read -r path size expected || [ -n "$path" ]; do
    case "$path" in ''|'#'*) continue ;; esac
    dest=$root/$path
    if [ ! -e "$dest" ] && [ ! -L "$dest" ]; then
        mv "$stage/$(basename "$path")" "$dest"
    fi
done < "$manifest"

echo "Verified pinned DataFusion SLT fixtures in $root"
