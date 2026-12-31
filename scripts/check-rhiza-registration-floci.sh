#!/bin/sh
# Opt-in #97/#98 regressions. Preload the pinned image, toolchains and Rust/Go dependencies.
set -eu
ulimit -c 0
umask 077
[ "$#" -eq 0 ] || { echo "Usage: $0" >&2; exit 2; }
CDPATH='' cd "$(dirname "$0")/.."
image=floci/floci@sha256:a1e100040c3930a17ac3cf475a26688bd9c11b87ddfed37a3064259312338687
for tool in docker curl cargo; do command -v "$tool" >/dev/null; done

# Published loopback ports must belong to this machine. Do not inherit Docker
# client proxy settings when creating the emulator.
socket=${DOCKER_HOST:-$(docker context inspect --format '{{.Endpoints.docker.Host}}')}
case "$socket" in
    unix:///*) ;;
    *) echo 'A local Unix Docker socket is required' >&2; exit 1 ;;
esac
mkdir -p target
work=$(mktemp -d "$PWD/target/rhiza-registration-floci.XXXXXXXX")
label="velorix.issue97-run=${work##*/}"
local_docker() {
    env -i PATH="$PATH" HOME="$work" docker --config "$work" --host "$socket" "$@"
}
owned_ids() { local_docker ps -aq --no-trunc --filter "label=$label"; }
cleanup() {
    result=$?
    trap - 0
    trap '' HUP INT TERM
    # Also covers interruption before docker run returned the container ID.
    ids=$(owned_ids) || { echo "Cannot verify cleanup: $label ($work)" >&2; exit 1; }
    for id in $ids; do
        local_docker rm -fv "$id" >/dev/null || result=1
    done
    remaining=$(owned_ids) || { echo "Cannot verify cleanup: $label ($work)" >&2; exit 1; }
    if [ -n "$remaining" ]; then
        echo "Floci cleanup incomplete: $remaining ($work)" >&2
        exit 1
    fi
    rm -rf "$work"
    if [ "$result" -eq 0 ]; then
        echo 'PASS: #97 and #98 Rhiza registration, query and reopen (2 memory, 2 local Floci S3)'
    fi
    exit "$result"
}
trap cleanup 0
trap 'exit 129' HUP
trap 'exit 130' INT
trap 'exit 143' TERM

# No host mounts: removing this container and its anonymous volumes drops the bucket.
cid=$(local_docker run --pull=never -d --label "$label" -p 127.0.0.1::4566 "$image")
address=$(local_docker port "$cid" 4566/tcp)
port=${address#127.0.0.1:}
case "$port" in ''|*[!0-9]*) exit 1 ;; esac
[ "$address" = "127.0.0.1:$port" ] && [ "$port" -gt 0 ] && [ "$port" -le 65535 ] || exit 1
endpoint="http://127.0.0.1:$port"
printf 'Local #97/#98 fixture: %s %s\n' "$image" "$endpoint"

floci_request() {
    env -i PATH="$PATH" curl -q --noproxy '*' --proto '=http' --silent --show-error --fail \
        --max-time 5 --aws-sigv4 'aws:amz:us-east-1:s3' --output /dev/null \
        --write-out '%{http_code}' --config - "$@" <<'CURL'
user = "local-test-access-key:local-test-secret-key"
CURL
}
status=$(floci_request --retry 12 --retry-all-errors --retry-delay 1 "$endpoint/")
[ "$status" = 200 ]
# Each test gets a fresh namespace of objects, even with identical relation and view IDs.
for issue in issue97 issue98; do
    status=$(floci_request -X PUT "$endpoint/velorix-$issue-$port")
    [ "$status" = 200 ]
done

# env -i leaves the Tokio workers on their default stack. Only the port crosses
# into the SDK fixture; credentials, path-style addressing and loopback are fixed.
mkdir "$work/tmp"
status=0
result=$(env -i PATH="$PATH" HOME="$HOME" TMPDIR="$work/tmp" \
    CARGO_HOME="${CARGO_HOME:-$HOME/.cargo}" RUSTUP_HOME="${RUSTUP_HOME:-$HOME/.rustup}" \
    CARGO_TARGET_DIR="${CARGO_TARGET_DIR:-$PWD/target}" CARGO_BUILD_JOBS=1 CARGO_NET_OFFLINE=true \
    CARGO_PROFILE_TEST_DEBUG="${CARGO_PROFILE_TEST_DEBUG:-0}" \
    CARGO_PROFILE_DEV_DEBUG="${CARGO_PROFILE_DEV_DEBUG:-0}" \
    CARGO_INCREMENTAL="${CARGO_INCREMENTAL:-0}" \
    ${RUSTUP_TOOLCHAIN+"RUSTUP_TOOLCHAIN=$RUSTUP_TOOLCHAIN"} \
    ${RUSTFLAGS+"RUSTFLAGS=$RUSTFLAGS"} ${SDKROOT+"SDKROOT=$SDKROOT"} \
    ${MACOSX_DEPLOYMENT_TARGET+"MACOSX_DEPLOYMENT_TARGET=$MACOSX_DEPLOYMENT_TARGET"} \
    ${GOPATH+"GOPATH=$GOPATH"} ${GOMODCACHE+"GOMODCACHE=$GOMODCACHE"} \
    ${GOCACHE+"GOCACHE=$GOCACHE"} GOENV=off GOTOOLCHAIN="${GOTOOLCHAIN:-local}" GOPROXY=off \
    AWS_EC2_METADATA_DISABLED=true NO_PROXY='*' VELORIX_ISSUE97_FLOCI_PORT="$port" \
    cargo test --locked --offline -p velorix-api --features rhiza-backend \
    --test rhiza_meta_integration -- --include-ignored --exact --color never \
    --nocapture --test-threads=1 \
    issue_97::nested_lag_sum_survives_rhiza_reopen \
    issue_97::wide_lag_sum_survives_rhiza_reopen \
    issue_97::floci_wide_lag_sum_survives_rhiza_reopen \
    issue_97::floci_issue_98_narrow_lag_sum_on_default_worker) || status=$?
printf '%s\n' "$result"
[ "$status" -eq 0 ] || exit "$status"
printf '%s\n' "$result" | grep -q '^test result: ok[.] 4 passed; 0 failed; 0 ignored;' || {
    echo 'Expected exactly four tests: two #97 memory cases and the #97 and #98 Floci cases' >&2
    exit 1
}
