#!/bin/sh
# Local emulator evidence only. Preload the pinned image and Cargo dependencies.
set -eu
umask 077
case "$#:${1-}" in
    0:) summary='6 storage, 2 multiprocess, 3 API, 5 fault scenarios' ;;
    1:--checkpoint-48) summary='1 checkpoint #48 test (missing state and output)' ;;
    *) echo "Usage: $0 [--checkpoint-48]" >&2; exit 2 ;;
esac
CDPATH='' cd "$(dirname "$0")/.."
image=floci/floci@sha256:a1e100040c3930a17ac3cf475a26688bd9c11b87ddfed37a3064259312338687
for tool in docker curl cargo jq; do command -v "$tool" >/dev/null; done

# A remote daemon's published loopback port would not belong to this host.
socket=${DOCKER_HOST:-$(docker context inspect --format '{{.Endpoints.docker.Host}}')}
case "$socket" in
    unix:///*) ;;
    *) echo 'A local Unix Docker socket is required' >&2; exit 1 ;;
esac
unset DOCKER_CONTEXT DOCKER_TLS_VERIFY DOCKER_CERT_PATH
local_docker() { docker --host "$socket" "$@"; }

mkdir -p target
evidence=$(mktemp -d "$PWD/target/sql-storage-floci.XXXXXXXX")
printf 'Local Floci evidence: %s\n' "$evidence"
label="velorix.sql-storage-run=${evidence##*/}"
owned_ids() { local_docker ps -aq --no-trunc --filter "label=$label"; }
cleanup() {
    result=$?
    trap - 0
    trap '' HUP INT TERM
    # The label also covers interruption before docker run returns the ID.
    ids=$(owned_ids) || { echo "Cannot check container: $label" >&2; exit 1; }
    for id in $ids; do
        local_docker rm -fv "$id" >/dev/null || result=1
    done
    remaining=$(owned_ids) || exit 1
    if [ -n "$remaining" ]; then
        echo "Floci cleanup incomplete: $remaining" >&2
        exit 1
    fi
    printf 'removed\n' >"$evidence/cleanup"
    if [ "$result" -eq 0 ]; then
        printf 'PASS: %s (local Floci only)\n' "$summary"
    fi
    exit "$result"
}
trap cleanup 0
trap 'exit 129' HUP
trap 'exit 130' INT
trap 'exit 143' TERM

cid=$(local_docker run --pull=never -d --label "$label" -p 127.0.0.1::4566 "$image")
address=$(local_docker port "$cid" 4566/tcp)
port=${address#127.0.0.1:}
case "$port" in ''|*[!0-9]*) exit 1 ;; esac
[ "$address" = "127.0.0.1:$port" ] && [ "$port" -gt 0 ] && [ "$port" -le 65535 ] || exit 1
endpoint="http://127.0.0.1:$port"
bucket=velorix-sql-storage
printf 'scope=local-emulator-only\nimage=%s\nendpoint=%s\nbucket=%s\n' \
    "$image" "$endpoint" "$bucket" >"$evidence/fixture"

# Match the API harness's dummy identity. Never read curlrc, proxy or cloud credentials.
floci_request() {
    curl -q --noproxy '*' --proto '=http' --silent --show-error --fail \
        --max-time 5 --aws-sigv4 'aws:amz:us-east-1:s3' --output /dev/null \
        --write-out '%{http_code}' --config - "$@" <<'CURL'
user = "local-test-access-key:local-test-secret-key"
CURL
}
status=$(floci_request --retry 12 --retry-all-errors --retry-delay 1 "$endpoint/")
[ "$status" = 200 ]
status=$(floci_request -X PUT "$endpoint/$bucket")
[ "$status" = 200 ]

run_suite() {
    suite=$1 expected=$2
    shift 2
    log="$evidence/$suite.log"
    printf 'Running %s (%s expected)\n' "$suite" "$expected"
    # Match development validation defaults. Leave unset compiler flags absent
    # so they do not override Cargo configuration or change build fingerprints.
    # Do not inherit proxy, AWS, GC prefix, child-mode, or test filter overrides.
    if ! env -i PATH="$PATH" HOME="$HOME" TMPDIR="${TMPDIR:-/tmp}" \
        CARGO_HOME="${CARGO_HOME:-$HOME/.cargo}" RUSTUP_HOME="${RUSTUP_HOME:-$HOME/.rustup}" \
        CARGO_TARGET_DIR="${CARGO_TARGET_DIR:-$PWD/target}" CARGO_BUILD_JOBS=1 \
        CARGO_PROFILE_TEST_DEBUG="${CARGO_PROFILE_TEST_DEBUG:-0}" \
        CARGO_PROFILE_DEV_DEBUG="${CARGO_PROFILE_DEV_DEBUG:-0}" \
        CARGO_INCREMENTAL="${CARGO_INCREMENTAL:-0}" \
        ${RUSTUP_TOOLCHAIN+"RUSTUP_TOOLCHAIN=$RUSTUP_TOOLCHAIN"} \
        ${RUSTC+"RUSTC=$RUSTC"} ${RUSTC_WRAPPER+"RUSTC_WRAPPER=$RUSTC_WRAPPER"} \
        ${RUSTC_WORKSPACE_WRAPPER+"RUSTC_WORKSPACE_WRAPPER=$RUSTC_WORKSPACE_WRAPPER"} \
        ${RUSTFLAGS+"RUSTFLAGS=$RUSTFLAGS"} \
        ${CARGO_ENCODED_RUSTFLAGS+"CARGO_ENCODED_RUSTFLAGS=$CARGO_ENCODED_RUSTFLAGS"} \
        ${CARGO_BUILD_RUSTFLAGS+"CARGO_BUILD_RUSTFLAGS=$CARGO_BUILD_RUSTFLAGS"} \
        ${CC+"CC=$CC"} ${CXX+"CXX=$CXX"} ${CFLAGS+"CFLAGS=$CFLAGS"} ${CXXFLAGS+"CXXFLAGS=$CXXFLAGS"} \
        ${SDKROOT+"SDKROOT=$SDKROOT"} ${MACOSX_DEPLOYMENT_TARGET+"MACOSX_DEPLOYMENT_TARGET=$MACOSX_DEPLOYMENT_TARGET"} \
        AWS_EC2_METADATA_DISABLED=true AWS_REGION=us-east-1 AWS_ENDPOINT_URL="$endpoint" \
        VELORIX_S3_COMPAT=1 VELORIX_S3_BUCKET="$bucket" VELORIX_S3_PREFIX="$suite" \
        VELORIX_S3_CHECKPOINT_FAULT_MATRIX_SCENARIO_DIR="$evidence/scenarios" \
        VELORIX_TEST_LOCAL_S3_ENDPOINT="$endpoint" VELORIX_TEST_LOCAL_S3_BUCKET="$bucket" \
        VELORIX_TEST_LOCAL_S3_PREFIX="$suite" \
        sh -s -- "$@" >"$log" 2>&1 <<'TEST'
export AWS_ACCESS_KEY_ID=local-test-access-key AWS_SECRET_ACCESS_KEY=local-test-secret-key
exec cargo test --locked --offline "$@" --nocapture --test-threads=1 --color never
TEST
    then
        echo "Test command failed: $log" >&2
        exit 1
    fi
    # Multiprocess children print their own one-test summaries before the parent.
    awk -v n="$expected" '
        /skipping S3/ { skipped=1 }
        /^test result:/ { summary=$0 }
        END { exit (skipped || index(summary, "test result: ok. " n " passed; 0 failed; 0 ignored;") != 1) }
    ' "$log" || { echo "Skipped or unexpected test count: $log" >&2; exit 1; }
}

checkpoint_test=floci_stale_marker_missing_payload
if [ "${1-}" = --checkpoint-48 ]; then
    run_suite checkpoint48 1 -p velorix-storage --features s3-compat-tests \
        --test s3_compat -- --ignored --exact "$checkpoint_test"
    exit 0
fi
run_suite storage 6 -p velorix-storage --features s3-compat-tests \
    --test s3_compat -- --skip "$checkpoint_test"
# These five files are emitted by storage. API metadata CAS is tested separately;
# never synthesize a sixth scenario or promote emulator results to release evidence.
jq -es '
    (map(.name) | sort) == ["delayed_visibility", "manifest_write_failure",
        "object_write_failure", "retry_after_failure", "verification_read_failure"] and
    all(.[]; .status == "pass" and .live_s3_compatible == true and
        .backend == "external-s3-compatible" and
        (.verified | type == "string" and length > 0) and
        (.fault_injection | type == "string" and length > 0) and
        (if .name == "delayed_visibility" then
            .observed == "first read returned None; second read returned checkpoint 0"
         elif .name == "verification_read_failure" then
            .observed | contains("injected get failure for v1/state/")
         elif .name == "manifest_write_failure" then
            .observed | contains("injected put failure for v1/checkpoints/")
         else
            .observed | contains("injected put failure for v1/state/")
         end))
' "$evidence"/scenarios/*.json >/dev/null || {
    echo "Invalid fault evidence: $evidence/scenarios" >&2
    exit 1
}
run_suite multiprocess 2 -p velorix-storage --features s3-compat-tests \
    --test multi_process_ingest_admission s3_compatible_ --
run_suite api 3 -p velorix-api --lib tests::checkpoint_s3_meta_cas_tests:: -- --ignored
