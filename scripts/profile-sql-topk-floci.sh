#!/bin/sh
# Opt-in diagnostic only. No build, pull, live cloud, or benchmark threshold.
# First = seed/initial; resume = first read after seed exits; restart = final
# verify/after_restart. Reuse pools samples 1..3 of all five phases. Logical
# S3 calls cover queries only. macOS time -l covers entire child processes.
set -eu
umask 077
export LC_ALL=C

usage() {
    cat >&2 <<'USAGE'
Usage:
  scripts/profile-sql-topk-floci.sh --summarize LOG
  scripts/profile-sql-topk-floci.sh --run PATH_TO_VELORIX_API_LIB_TEST [cache|no-cache|both]

--summarize reads a saved log and prints JSON without Docker or test execution.
A historical log alone cannot establish the binary SHA, cache mode or backend.
--run requires a preloaded pinned Floci image and a local Unix Docker socket.
Default: both, sequentially, each with a new disposable bucket and container.
Evidence: target/sql-topk-floci.*/MODE/{fixture.json,profile.log,summary.json,cleanup}
USAGE
}
die() { printf '%s\n' "$*" >&2; exit 1; }
sha256() {
    if command -v sha256sum >/dev/null; then
        digest=$(sha256sum <"$1")
    else
        digest=$(shasum -a 256 <"$1")
    fi
    printf '%s\n' "${digest%% *}"
}
parser=$(CDPATH='' cd -P "$(dirname "$0")" && pwd)/profile-sql-topk-floci.jq
summarize() {
    log_sha=$(sha256 "$1")
    metrics=$(jq -eRs -f "$parser" <"$1")
    [ "$log_sha" = "$(sha256 "$1")" ] || die "Log changed while being read: $1"
    printf '%s\n' "$metrics" | jq -e --arg sha "$log_sha" '. + {log_sha256:$sha}'
}
case ${1:-} in
    --summarize)
        [ "$#" -eq 2 ] && [ -f "$2" ] || { usage; exit 2; }
        summarize "$2"
        exit 0 ;;
    --help|-h) usage; exit 0 ;;
    --run) [ "$#" -ge 2 ] && [ "$#" -le 3 ] || { usage; exit 2; } ;;
    *) usage; exit 2 ;;
esac
case ${3-both} in
    cache|no-cache) modes=$3 ;;
    both) modes='cache no-cache' ;;
    *) usage; exit 2 ;;
esac
case $2 in /*) binary=$2 ;; *) binary=$PWD/$2 ;; esac
[ -f "$binary" ] && [ -x "$binary" ] || die "Expected executable file: $binary"
for tool in docker curl jq; do command -v "$tool" >/dev/null || die "Missing $tool"; done
curl_path=$(command -v curl)
image=floci/floci@sha256:a1e100040c3930a17ac3cf475a26688bd9c11b87ddfed37a3064259312338687
test_name=tests::native_dag_lifecycle_tests::grouped_top_k_api_process_restart
# isolated_s3_store hardcodes this name and the dummy test:test identity.
bucket=velorix-top-k
binary_sha=$(sha256 "$binary")
platform=$(uname -s)
socket=${DOCKER_HOST:-$(docker context inspect --format '{{.Endpoints.docker.Host}}')}
case "$socket" in
    unix:///*) ;;
    *) die 'A local Unix Docker socket is required' ;;
esac
unset DOCKER_CONTEXT DOCKER_TLS_VERIFY DOCKER_CERT_PATH
local_docker() { docker --host "$socket" "$@"; }
local_docker image inspect "$image" >/dev/null || die "Preload the pinned image: $image"

CDPATH='' cd "$(dirname "$parser")/.."
mkdir -p target
root=$(mktemp -d "$PWD/target/sql-topk-floci.XXXXXXXX")
printf 'Top-K local diagnostic: %s\n' "$root" >&2
label="velorix.sql-topk-run=${root##*/}"
owned_ids() { local_docker ps -aq --no-trunc --filter "label=$label"; }
remove_floci() {
    ids=$(owned_ids) || return 1
    for id in $ids; do local_docker rm -fv "$id" >/dev/null || return 1; done
    remaining=$(owned_ids) || return 1
    [ -z "$remaining" ]
}
scratch=
active=false
cleanup() {
    status=$?
    trap - 0
    trap '' HUP INT TERM
    if [ "$active" = true ] && ! remove_floci; then
        printf 'Container cleanup unverified: %s\n' "$label" >&2
        status=1
    fi
    if [ -n "$scratch" ]; then
        rm -rf "$scratch" && [ ! -e "$scratch" ] || die "Check scratch directory: $scratch"
    fi
    exit "$status"
}
trap cleanup 0
trap 'exit 129' HUP
trap 'exit 130' INT
trap 'exit 143' TERM

# Empty HOME and environment exclude cloud profiles, proxies, cache paths,
# test filters and the child-process selector. The harness sets child vars.
scratch=$(mktemp -d "$root/tmp.XXXXXXXX")
isolated() {
    env -i PATH=/usr/bin:/bin HOME="$scratch" TMPDIR="$scratch" LC_ALL=C \
        AWS_EC2_METADATA_DISABLED=true "$@"
}
isolated "$binary" --list --exact "$test_name" --color never >"$root/tests.txt"
grep -Fxq "$test_name: test" "$root/tests.txt" || die "Missing exact test: $test_name"

request() {
    isolated "$curl_path" -q --noproxy '*' --proto '=http' --silent --show-error --fail \
        --max-time 5 --aws-sigv4 'aws:amz:us-east-1:s3' --user test:test \
        --write-out '%{http_code}' "$@"
}
for mode in $modes; do
    dir=$root/$mode
    mkdir "$dir"
    active=true
    cid=$(local_docker run --pull=never -d --label "$label" -p 127.0.0.1::4566 "$image")
    address=$(local_docker port "$cid" 4566/tcp)
    port=${address#127.0.0.1:}
    case "$port" in ''|*[!0-9]*) die 'Invalid published port' ;; esac
    [ "$address" = "127.0.0.1:$port" ] && [ "$port" -gt 0 ] && [ "$port" -le 65535 ] ||
        die 'Expected only one loopback port'
    endpoint=http://127.0.0.1:$port
    jq -n --arg image "$image" --arg mode "$mode" --arg endpoint "$endpoint" \
        --arg bucket "$bucket" --arg exe "$binary" --arg sha "$binary_sha" \
        --arg platform "$platform" --arg cid "$cid" \
        '{scope:"local-floci-only",started_utc:(now|todate),platform:$platform,
          cache_mode:$mode,binary:$exe,binary_sha256:$sha,image:$image,
          container:$cid,endpoint:$endpoint,bucket:$bucket}' >"$dir/fixture.json"
    code=$(request --retry 12 --retry-all-errors --retry-delay 1 -o /dev/null "$endpoint/")
    [ "$code" = 200 ] || die "Floci not ready: $code"
    code=$(request -o /dev/null -X PUT "$endpoint/$bucket")
    [ "$code" = 200 ] || die "Bucket creation failed: $code"

    [ "$binary_sha" = "$(sha256 "$binary")" ] || die 'Binary changed before test'
    set -- VELORIX_TOP_K_PROFILE=1 VELORIX_TOP_K_S3_PORT="$port"
    if [ "$mode" = no-cache ]; then set -- "$@" VELORIX_TOP_K_DISABLE_CACHE=1; fi
    if ! isolated "$@" "$binary" --exact "$test_name" --nocapture --test-threads=1 \
            --color never >"$dir/profile.log" 2>&1; then
        die "Test failed: $dir/profile.log"
    fi
    [ "$binary_sha" = "$(sha256 "$binary")" ] || die 'Binary changed during test'
    # Distinguish real fixture writes from a stale binary using local files.
    code=$(request -o "$dir/objects.xml" "$endpoint/$bucket?list-type=2&max-keys=1")
    if [ "$code" != 200 ] || ! grep -q '<Key>[^<]' "$dir/objects.xml"; then
        die "No confirmed Floci objects: $dir"
    fi
    remove_floci || die "Cannot verify cleanup: $label"
    active=false
    printf 'removed\n' >"$dir/cleanup"

    report=$(summarize "$dir/profile.log")
    printf '%s\n' "$report" | jq -e --slurpfile fixture "$dir/fixture.json" '
        if $fixture[0].platform == "Darwin" and .macos_child_resources == null
        then error("missing macOS resource measurements")
        else . + $fixture[0] end' >"$dir/summary.json"
    jq '{cache_mode,binary_sha256,metrics,logical_calls,macos_child_resources}' "$dir/summary.json"
done
