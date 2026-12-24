#!/bin/sh
# Run from the repository root on a completed, immutable JSONL inventory.
set -eu
report=${1:?expected path to the DataFusion 55.1.0 inventory}
baseline=baselines/incremental-sql/datafusion-55.1.0.json
jq -s -e --slurpfile baseline "$baseline" -f scripts/validate-slt-inventory.jq "$report" >/dev/null
# Ignore checkout-specific absolute paths, but pin SQL and expectations even
# for blocked occurrences. CI pins the upstream tarball separately.
fingerprint=$(jq -r 'select(.kind=="query")|[.root,.index,.line,.conditions,.sql,.expected]|@json' "$report" |
    LC_ALL=C sort | sha256sum)
if [ "${fingerprint%% *}" != "$(jq -er .occurrences_sha256 "$baseline")" ]; then
    echo "SQL corpus occurrence fingerprint changed" >&2
    exit 1
fi
