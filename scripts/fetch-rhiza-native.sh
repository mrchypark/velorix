#!/bin/sh
set -eu

test "$#" -eq 1 || { echo "usage: $0 DESTINATION" >&2; exit 2; }
case "$(uname -s)/$(uname -m)" in
  Linux/x86_64)
    target=x86_64-unknown-linux-gnu
    sha=4be97b8effa244862d329b3067febe7cc7d57f721e8cbc41478051546ef49152 ;;
  Linux/aarch64)
    target=aarch64-unknown-linux-gnu
    sha=a711689d065fb98c5a917f85495b0a824086afb9db11963a3596214868e12ad9 ;;
  *) echo "this archive pin requires Linux AMD64 or ARM64" >&2; exit 1 ;;
esac
mkdir -p "$1"
test ! -e "$1/librhiza_ffi.a"
archive=$(mktemp "$1/.rhiza.XXXXXX")
trap 'unlink "$archive"' EXIT HUP INT TERM
curl --fail --silent --show-error --location --retry 2 --connect-timeout 15 --max-time 300 \
  "https://github.com/mrchypark/rhiza/releases/download/v0.54.0/librhiza_ffi-0.54.0-$target.a" \
  -o "$archive"
printf '%s  %s\n' "$sha" "$archive" | sha256sum --check --strict
mv "$archive" "$1/librhiza_ffi.a"
trap - EXIT HUP INT TERM
