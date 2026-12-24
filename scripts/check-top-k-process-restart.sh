#!/bin/sh
# Run the public router in fresh processes against a disposable S3.
set -eu
cd "$(dirname "$0")/.."
image=floci/floci@sha256:a1e100040c3930a17ac3cf475a26688bd9c11b87ddfed37a3064259312338687
test_name=tests::native_dag_lifecycle_tests::grouped_top_k_api_process_restart
case "${1:-restart}" in
    restart) ;;
    ordered-page)
        test_name=tests::native_dag_lifecycle_tests::profile_public_ordered_output_pages
        ;;
    *) echo "usage: $0 [restart|ordered-page]" >&2; exit 2 ;;
esac
export CARGO_BUILD_JOBS=1
cargo test --locked -p velorix-api --lib --no-run
cargo test --locked -p velorix-api --lib "$test_name" -- --list --exact | grep -Fx "$test_name: test" >/dev/null
id=$(docker run -d -p 127.0.0.1::4566 "$image")
cleanup() {
    docker rm -f "$id" >/dev/null || exit 1
    test -z "$(docker ps -aq --filter "id=$id")" || exit 1
}
trap cleanup EXIT
trap 'exit 130' INT TERM HUP
addr=$(docker port "$id" 4566/tcp)
case "$addr" in 127.0.0.1:*) ;; *) exit 1;; esac
export VELORIX_TOP_K_S3_PORT="${addr##*:}"
case "$VELORIX_TOP_K_S3_PORT" in ''|*[!0-9]*) exit 1;; esac
# Docker may accept TCP before the S3 handler can return an HTTP response.
curl -q --noproxy "*" --retry 12 --retry-all-errors --retry-delay 1 --max-time 3  --fail --silent --output /dev/null --aws-sigv4 "aws:amz:us-east-1:s3"  --user test:test "http://$addr/" || { docker logs "$id" >&2; exit 1; }
curl -q --noproxy '*' --retry 12 --retry-connrefused --retry-delay 1 --max-time 5 \
    --fail --silent --show-error --aws-sigv4 'aws:amz:us-east-1:s3' \
    --user test:test -X PUT "http://$addr/velorix-top-k"
if [ "${1:-restart}" = ordered-page ]; then
    export VELORIX_ORDER_PROFILE_S3_PORT="$VELORIX_TOP_K_S3_PORT"
    cargo test --locked -p velorix-api --lib "$test_name" -- --ignored --exact --nocapture --test-threads=1
elif [ "${VELORIX_TOP_K_PROFILE:-}" = 1 ]; then
    log=$(mktemp)
    trap 'rm -f "$log"; cleanup' EXIT
    if ! cargo test --locked -p velorix-api --lib "$test_name" -- --exact --nocapture >"$log" 2>&1; then
        cat "$log"
        exit 1
    fi
    cat "$log"
    # PROFILE process TOPK phase view_index sample elapsed_us GET HEAD PUT
    # LIST LIST_OFFSET LIST_DELIMITER DELETE_STREAM COPY MULTIPART_START (logical calls).
    LC_ALL=C sort -k7,7n "$log" | awk '
    /^PROFILE .* TOPK / {
        if ($2 "/" $4 !~ /^(seed\/initial|resume\/(initial|corrected|retried)|verify\/after_restart)$/) exit 1
        key = $2 "/" $4 "/" ($6 == 0 ? "first" : "repeat")
        if (NF != 16 || $5 !~ /^[0-7]$/ || $6 !~ /^[0-3]$/ || seen[key,$5,$6]++) exit 1
        us[key,++n[key]]=$7
        get[key]+=$8; head[key]+=$9; put[key]+=$10
        for(i=11;i<=16;i++) other[key]+=$i
        count++
    }
    END {
        if (count != 160) exit 1
        print "process/phase/sample n p50_ms p95_ms max_ms GET HEAD PUT other"
        for(key in n) {
            N=n[key]
            printf "%s %d %.3f %.3f %.3f %d %d %d %d\n",key,N,us[key,int((N+1)/2)]/1000,us[key,int((95*N+99)/100)]/1000,us[key,N]/1000,get[key],head[key],put[key],other[key]
        }
    }'
else
    unset VELORIX_TOP_K_PROFILE
    cargo test --locked -p velorix-api --lib "$test_name" -- --exact --nocapture
fi
