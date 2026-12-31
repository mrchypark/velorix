#!/bin/sh
# Offline controls for the exact Rust harness log, independent of corpus policy.
set -eu
checker=$(dirname "$0")/check-slt-run-log.sh
tmp=$(mktemp -d ./.slt-run-log.XXXXXXXX)
trap 'rm -rf "$tmp"' 0
trap 'exit 1' HUP INT TERM

check() {
    if sh "$checker" "$2" "$3" "$tmp/$4" "$tmp/$5" 2>"$tmp/stderr"; then
        actual=accept
    else
        actual=reject
    fi
    if [ "$actual" != "$1" ]; then
        echo "Expected $1, got $actual: $2 status=$3 log=$4 summary=$5" >&2
        cat "$tmp/stderr" >&2
        exit 1
    fi
}

base=runner::inventory_runner::official_suite_inventory
for version in 55 56; do
    case $version in
        55) release=55.1.0; name=$base; other=${base}_56 ;;
        56) release=56.0.0; name=${base}_56; other=$base ;;
    esac
    printf '{"version":"%s","queries":7,"outcomes":{}}\n' "$release" > "$tmp/clean"
    printf '{"version":"%s","queries":7,"outcomes":{"failed":2}}\n' "$release" > "$tmp/failed"
    printf '{"version":"%s","queries":7,"outcomes":{"failed":3}}\n' "$release" > "$tmp/mismatch"

    cat > "$tmp/ok" <<EOF
running 1 test
test $name ... ok
test result: ok. 1 passed; 0 failed; 0 ignored; 0 measured; 354 filtered out; finished in 0.01s
EOF
    cat > "$tmp/direct" <<EOF
running 1 test
test $name has been running for over 60 seconds
thread '$name' (63108728) panicked at crates/velorix-runtime/tests/datafusion_slt_inventory.rs:8088:18:
SLT inventory failed: "SLT inventory has 0 parse failures and 2 execution failures"
test $name ... FAILED

failures:

failures:
    $name

test result: FAILED. 0 passed; 1 failed; 0 ignored; 0 measured; 354 filtered out; finished in 279.85s
EOF
    cat "$tmp/direct" - > "$tmp/cargo" <<'EOF'
error: test failed, to rerun pass `-p velorix-runtime --test datafusion_slt_inventory`
EOF
    check accept "$version" 0 ok clean
    check accept "$version" 101 direct failed
    check accept "$version" 101 cargo failed

    # Same raw totals in the separate and serial --nocapture layouts.
    report="report=target/official$version.jsonl counts="
    counts='{"failed": 2, "parse_failed": 0, "queries": 7}'
    awk -v line="$report$counts" 'NR == 3 { print line } { print }' "$tmp/direct" > "$tmp/separate"
    cat > "$tmp/serial" <<EOF
running 1 test
test $name ... $report$counts
EXPLAIN: {"exact_text": 3}

thread '$name' (63108728) panicked at crates/velorix-runtime/tests/datafusion_slt_inventory.rs:8088:18:
SLT inventory failed: "SLT inventory has 0 parse failures and 2 execution failures"
note: run with RUST_BACKTRACE=1 environment variable to display a backtrace
FAILED

failures:

failures:
    $name

test result: FAILED. 0 passed; 1 failed; 0 ignored; 0 measured; 354 filtered out; finished in 279.85s
EOF
    cat > "$tmp/serial-ok" <<EOF
running 1 test
test $name ... ${report}{"parse_failed": 0, "queries": 7}
ok
test result: ok. 1 passed; 0 failed; 0 ignored; 0 measured; 354 filtered out; finished in 0.01s
EOF
    check accept "$version" 101 separate failed
    check accept "$version" 101 serial failed
    check accept "$version" 0 serial-ok clean
    for bad in \
        'not-json' \
        '{"failed":2,"parse_failed":0,"queries":7' \
        '{"failed":2,"parse_failed":0,"queries":7} counts={"failed":2,"parse_failed":0,"queries":7}' \
        '{"failed":1,"failed":2,"parse_failed":0,"queries":7}' \
        '{"failed":2,"parse_failed":1,"queries":7}' \
        '{"failed":2,"parse_failed":0,"queries":8}' \
        '{"failed":2,"parse_failed":0}' \
        '{"failed":"2","parse_failed":0,"queries":7}' \
        '{"failed":1,"parse_failed":0,"queries":7}'
    do
        awk -v line="test $name ... $report$bad" 'NR == 2 { $0 = line } { print }' \
            "$tmp/serial" > "$tmp/bad-counts"
        check reject "$version" 101 bad-counts failed
    done
    sed 's/"parse_failed"/"failed": false, "parse_failed"/' "$tmp/serial-ok" > "$tmp/false-count"
    check reject "$version" 0 false-count clean

    sed "2s/$name/$other/" "$tmp/serial" > "$tmp/wrong-prefix"
    sed "2s/^test $name \\.\\.\\. //" "$tmp/serial" > "$tmp/bare"
    sed '2d' "$tmp/serial" > "$tmp/no-report"
    sed '2p' "$tmp/serial" > "$tmp/two-reports"
    sed "s/^FAILED$/test $name ... FAILED/" "$tmp/serial" > "$tmp/mixed"
    sed '/^FAILED$/p' "$tmp/serial" > "$tmp/two-failed"
    sed '/^thread /p' "$tmp/serial" > "$tmp/two-panics"
    sed '/^thread /d' "$tmp/serial" > "$tmp/no-panic"
    sed "/^thread /s/$name/$other/" "$tmp/serial" > "$tmp/wrong-panic"
    sed "/^    $name$/s/$name/$other/" "$tmp/serial" > "$tmp/wrong-list"
    sed '/^    runner::/p' "$tmp/serial" > "$tmp/extra-listed"
    sed '/^SLT inventory failed:/p' "$tmp/serial" > "$tmp/two-messages"
    sed 's/2 execution failures/3 execution failures/' "$tmp/serial" > "$tmp/wrong-message"
    sed 's/0 passed; 1 failed/0 passed; 2 failed/' "$tmp/serial" > "$tmp/wrong-result"
    for bad in wrong-prefix bare no-report two-reports mixed two-failed two-panics \
        no-panic wrong-panic wrong-list extra-listed two-messages wrong-message wrong-result; do
        check reject "$version" 101 "$bad" failed
    done
    sed '/^ok$/p' "$tmp/serial-ok" > "$tmp/two-ok"
    check reject "$version" 0 two-ok clean
    for extra in FAILED "test $other ... FAILED" "thread 'worker' panicked at src/lib.rs:1:1:"; do
        { cat "$tmp/serial-ok"; echo "$extra"; } > "$tmp/extra-status"
        check reject "$version" 0 extra-status clean
    done
    { cat "$tmp/direct"; echo FAILED; } > "$tmp/extra-failed"
    check reject "$version" 101 extra-failed failed

    sed "s/$release/99.0.0/" "$tmp/clean" > "$tmp/wrong-version"
    { echo "error[E0308]: unexpected compiler error"; cat "$tmp/cargo"; } > "$tmp/extra-error"

    { cat "$tmp/ok"; echo 'error: unrelated build failure'; } > "$tmp/error"
    { echo "thread 'worker' panicked at src/lib.rs:1:1:"; cat "$tmp/cargo"; } > "$tmp/panic"
    sed "s/$name/$other/g" "$tmp/direct" > "$tmp/swapped"
    sed 's/--test datafusion_slt_inventory/--test unrelated/' "$tmp/cargo" > "$tmp/wrong-rerun"
    cat > "$tmp/zero" <<'EOF'
running 0 tests
test result: ok. 0 passed; 0 failed; 0 ignored; 0 measured; 355 filtered out; finished in 0.00s
EOF
    check reject "$version" 0 error clean
    check reject "$version" 101 extra-error failed
    check reject "$version" 0 ok wrong-version
    check reject "$version" 101 panic failed
    check reject "$version" 101 swapped failed
    check reject "$version" 101 wrong-rerun failed
    check reject "$version" 101 direct mismatch
    check reject "$version" 0 zero clean
    check reject "$version" 0 direct failed
    check reject "$version" 101 ok clean
    check reject "$version" 1 direct failed
    check reject 57 0 ok clean
done
echo "SLT run-log controls passed (55 and 56)"
