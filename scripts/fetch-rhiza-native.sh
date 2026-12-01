#!/bin/sh
set -eu

test "$#" -eq 1 || { echo "usage: $0 DESTINATION" >&2; exit 2; }
case "$(uname -s)/$(uname -m)" in
  Linux/x86_64)
    target=x86_64-unknown-linux-gnu
    sha=0394bed6cbf822b87fb74ad198640331827dbcee1384048af888913f37270384 ;;
  Linux/aarch64)
    target=aarch64-unknown-linux-gnu
    sha=1a79e8c1be06f30045e4849cd181348ee8fa80ba45c330aa408bc432caf24c92 ;;
  *) echo "this archive pin requires Linux AMD64 or ARM64" >&2; exit 1 ;;
esac
mkdir -p "$1"
test ! -e "$1/librhiza_ffi.a"
archive=$(mktemp "$1/.rhiza.XXXXXX")
trap 'unlink "$archive"' EXIT HUP INT TERM
curl --fail --silent --show-error --location --retry 2 --connect-timeout 15 --max-time 300 \
  "https://github.com/mrchypark/rhiza/releases/download/v0.27.6/librhiza_ffi-0.27.6-$target.a" \
  -o "$archive"
printf '%s  %s\n' "$sha" "$archive" | sha256sum --check --strict
mv "$archive" "$1/librhiza_ffi.a"
trap - EXIT HUP INT TERM
