# Embedded Velorix Meta — Rhiza 0.55.2

`velorix-meta` targets **`rhizadb = "=0.55.2"`** (`rhiza-backend`) and leans
directly on Rhiza's native engines:
- **Indexed scoped SQL** (`velorix_meta_clock` + `velorix_meta_entries` with
  `scope_key` secondary index, per-row `rev` optimistic CAS, absent-key
  guards, linearizable `UNION ALL` snapshot reads, and automatic crash-safe
  migration from legacy 3-column v0.7.0/v0.8.0 tables). Bulk source-cut and
  bootstrap operations still read their bounded reservation sections.
- **Dual zero-consensus wakeup** (`db.watch_tables` on `velorix_meta_clock` /
  `velorix_meta_entries` reporting the local metadata `logical_tick`,
  multiplexed with QUIC `ephemeral_subscribe` on `velorix.meta.root`).
- **Native Graph view dependency projection** (`graph_execute` +
  `graph_reachable_directed`) synced best-effort on active view mutations with
  full outgoing edge reconciliation. Configure
  `RHIZA_LOCAL_GRAPH_NODE_PROPERTY_INDEXES='[{"label":"VelorixView","property":"view_key"}]'`
  to use indexed `graph_reachable_directed`; without that index, queries fall
  back to bounded `RETURN DISTINCT ... LIMIT 4096` Cypher on the same graph
  engine. SQL remains authoritative if graph sync fails under a non-graph
  managed policy.

For Operator-managed Kubernetes deployments, pair with the decoupled upstream
Rhiza Operator Helm chart (`oci://ghcr.io/mrchypark/charts/rhiza-operator`,
version `0.1.1`, `appVersion: v0.1.1`, compatible with Rhiza Core `0.55.x` and
default `--concurrency=8`) using `-f operator-values.yaml` in a dedicated
namespace. Historical 0.49.2 rehearsal notes are retained below for provenance.

### Historical Deployment Notes (Rhiza 0.49.2)

Use the **0.49.2** upstream Helm chart with `-f operator-values.yaml` in a
dedicated namespace. Install the same revision's guarded-recovery RBAC,
scoping the Service and service accounts to that namespace. Polling every
5s replaces the 10s default; budget for more Kubernetes API and probe traffic.
It does not shorten the failure grace or change the durability policy.

Render a **fresh** v1alpha2 RhizaCluster from the deployment's existing
production manifest before submitting it (not against a live cluster):

```sh
kubectl patch --local -f meta.yaml --type=json --patch-file meta-patch.yaml -o yaml > rendered.yaml
```

The sole container must be named meta with an existing env list. Apply
once, replacing any prior TMPDIR entry. Keep production native mTLS,
bearer auth, runtime Secret and the matching pinned WriterImage. Do not
add a separate guard flag. The operator supplies the guard version. The
operator mounts /var/lib/rhiza on the writer (8Gi emptyDir without PVC);
TMPDIR there avoids the 64Mi /tmp ceiling during recovery. Reserve space
for both live state and temporary files. No PVC or external volume is added.

Async can lose the unpublished tail. A faster poll is not a guarantee
of recovery time or zero loss. The rehearsal uses isolated test credentials,
not production transport or a live object store.

### Rehearsal evidence (local ARM64, 2026-12-21)

The patch also sets the existing HTTP readiness timeout to 3s and period
to 5s. The test used an isolated single-host k3s cluster, three voters,
Floci S3, automatic recovery A, async and explicit unpublished-tail loss
acceptance. The runtime profile specified 45s but the cluster CR had
spec.failureGraceSeconds=30. Do not infer an effective 45s grace.

One client acquired partition authority and published a unique checkpoint
pointer via two sequential grpcurl invocations (3s deadline per call,
700ms think time). Three PDB-respecting evictions, then Chaos Mesh
NetworkChaos partition between the three voters. The client followed
the Service selector via port-forward, not a production load balancer.

| operator poll / readiness timeout | baseline p50/p95 ms | rolling p50/p95 ms | recovery ACK gap |
|---|---:|---:|---:|
| historical 10s / 1s | 146/376 | 217/954 | 100.228s |
| 2s / 1s | 225/716 | 174/1786 | 157.878s |
| 5s / 3s | 146/517 | 164/1650 | 96.081s |

Percentiles include successful pairs only. Rolling successes were 93/94,
82/90 and 76/79 respectively. The 2s run also recovered two publications
without an ACK. In the final run, all 135 acknowledged pointers matched on
each of the three replacement nodes. All 101 attempts without a token had
no published pointer. This does not establish zero RPO or a tail-latency
improvement. Different CPU pressure, varying state size and small samples
prevent causal attribution of wall-clock differences to any one change.

### Per-record KV repeat (Rhiza 0.49.2, fresh cluster)

Same 5s poll, 3s readiness timeout, async profile and three replicas as the
last row above. One client acquired authority then published one partition
checkpoint pointer for each fresh ID, with 700 ms between attempts and a
3 s deadline per RPC. Successful pair latency includes grpcurl and routing,
not the inter-attempt delay. Nearest-rank percentiles, one trial:

| phase | previous successes | previous p50/p95 ms | record successes | record p50/p95 ms |
|---|---:|---:|---:|---:|
| baseline | 21/21 | 146/517 | 21/21 | 186/462 |
| three sequential pod evictions | 76/79 | 164/1650 | 72/72 | 236/961 |
| stable before fault | 11/11 | 196/927 | 11/11 | 168/405 |
| after generation switch | 26/26 | 167/670 | 25/25 | 194/883 |

Chaos Mesh 2.8.10 partitioned the three original-generation peers from
one another. One further publication succeeded before full injection;
99 attempts returned no token. AllInjected was observed, readiness fell
to 0/3 and the operator switched the Service to a distinct cluster UID.
The longest interval between publication acknowledgements was 83.956 s
(previously 96.081 s). After fault removal, all three new pods independently
returned matching view IDs and checkpoint keys for all 130 acknowledgements
and no pointers for the 99 no-token attempts. This checks pointer visibility,
not checkpoint bodies or a zero-loss guarantee for asynchronous storage.

Do not interpret the smaller rolling p95 as a universal speedup. The new
layout avoids re-encoding unchanged records but adds a replicated record
insert before the index CAS. Server-side publish p95 alone was 88 vs 52 ms
at baseline and 238 vs 73 ms after the switch. The small, single-client
run does not isolate replication latency from host load. The record format
requires fresh storage; do not point it at a previous snapshot deployment.

A second trial of that linearizable-per-record design exposed a startup
failure: one replacement logged capability reads of 46.494 and 30.401 s,
exceeded the 60 s readiness budget and restarted once. The 3 s client
deadline still applied. This result is retained, not filtered out.

The final version reads the root linearly and resolves only its immutable,
digest-verified records via Rhiza local reads, retrying missing keys
linearly. Serial reads avoid leaving outstanding native tasks on failure.
The fresh-cluster repeat used unchanged readiness and fault settings.

| trial | baseline p95 ms | rolling p95 ms | recovered p95 ms | ACK gap | acknowledged keys checked per pod |
|---|---:|---:|---:|---:|---:|
| linearizable records 1 | 462 (21/21) | 961 (72/72) | 883 (25/25) | 83.956 s | 130/130 |
| linearizable records 2 | 263 (20/20) | 2021 (55/65) | 731 (24/24) | 167.004 s | 110/110 |
| local immutable reads | 243 (21/21) | 1247 (70/70) | 295 (27/27) | 62.073 s | 130/130 |

Final run: evictions returned to three ready pods in 10.685, 10.720 and
10.794 s. The isolated generation reached zero ready peers, then a new UID
served writes with three ready pods and no restarts. Of 208 attempts,
78 without authority tokens had no pointer on any replacement. The last
pre-outage success preceded confirmed full injection. Server-side publish
p95 was 45 ms at baseline and 64 ms after recovery. These are single-host
development measurements, not an SLA or an async durability guarantee.

### Recovery latency experiment (opt-in, not a production default)

For a **fresh**, isolated three-voter rehearsal using the async A policy
above, set `Policy.failureGraceSeconds` to 15 in the new runtime profile
before creating its immutable Secret. Do not change durability, authorization,
cooldown, recovery limits or loss acceptance. Apply the optional JSON patch
after the regular deployment patch. For the tuned experiment, pass
`-f operator-values.yaml -f fast-operator-values.yaml` to the operator chart
in that order. Do not share this operator with unrelated deployments.
A shorter grace can promote a replacement during a transient outage. A
shorter poll interval and two reconcile workers can compete with metadata
writes for CPU. Neither setting relaxes quorum or fencing.

```sh
kubectl patch --local -f rendered.yaml --type=json \
  --patch-file fast-recovery-patch.yaml -o yaml > rehearsal.yaml
# Start after the initial three pods are ready, before the workload.
sh watch-recovery.sh "$TEST_CONTEXT" rhiza rhiza-sql "$NEW_DIR" &
observer=$!
# Run the workload, rolling evictions and isolated partition separately.
# After recovery, stop the observer and inspect the local watch timestamps.
kill "$observer"
wait "$observer"
jq -s -f recovery-timeline.jq "$NEW_DIR"/*.jsonl
```

Run the observer only in a dedicated namespace with one logical cluster.
It issues read-only Kubernetes watches and records selected fields, not
the runtime secret or request payloads. Use a new directory each time.
Compare the returned millisecond timestamps with client acknowledgements
from the same host. These are **receipt** times, not internal consensus
timestamps. Ready means all three replacement pods were reported ready;
selector means the Service chose their cluster UID, not that the first
write had already succeeded. No direct endpoint bypass or early routing.

Four new runs, same Linux ARM64 debug binary (SHA-256
`b7d9fadbb6ddfcdd92c1f47c3da34b22599b604490bed5611c949b89073ec563`),
same 3-voter async workload, eviction and Chaos Mesh protocol above.
Times in seconds. The first interval starts at the last acknowledged write,
not fault injection. CR means replacement RhizaCluster creation observed.
Start is the first running meta container, after init containers.

| CR/profile grace, poll/workers | ACK→CR | CR→pod | pod→start | start→3 ready | ready→selector | selector→ACK | ACK gap |
|---|---:|---:|---:|---:|---:|---:|---:|
| 30/45, 5/1 | 34.445 | 5.127 | 10.569 | 21.843 | 22.032 | 3.694 | 97.710 |
| 15/15, 5/1 | 34.681 | 5.154 | 12.381 | 22.714 | 5.287 | 5.591 | 85.808 |
| 15/15, 3/2 | 21.182 | 3.172 | 10.710 | 7.756 | 4.169 | 7.232 | 54.221 |
| 15/15, 3/2 repeat | 18.242 | 3.179 | 10.393 | 6.122 | 17.951 | 4.371 | 60.258 |

| trial | baseline p95 ms | rolling p95 ms | recovered p95 ms | acknowledged pointers per new pod |
|---|---:|---:|---:|---:|
| control | 609 (21/21) | 1683 (69/72) | 995 (24/24) | 116/116 |
| grace only | 318 (22/22) | 1252 (61/62) | 1083 (20/20) | 104/104 |
| tuned | 1716 (20/20) | 1333 (65/68) | 3901 (13/14) | 109/109 |
| tuned repeat | 1095 (22/22) | 860 (69/70) | 1028 (23/23) | 125/125 |

The control and grace-only runs already had timeouts before injection.
Injection request to first recovered ACK was 92.195, 78.776, 55.096
and 60.221 seconds respectively. A missing ACK in the grace-only run
corresponded to a committed pointer on all three pods. Reconcile workers,
poll interval and host load are not independently controlled; the old
62.073 s result had no watch trace. The selector-to-ACK interval includes
the harness's 3 s routing poll, port-forward and two RPCs. These results
do not justify making the faster profile the default.

### Managed readiness admission

The startup loop alone reads the index until the initial quorum-backed
validation succeeds. During this interval /readyz returns 503 immediately;
the Rhiza recovery probe remains available. Afterwards a probe must acquire
the single local permit and pass a fresh metadata capability read. Busy or
failed probes return 503; there is no cached positive response. This limits
competing application checks, not native work already running on cancellation.
It does not alter the operator's authority or the consistency of writes.

Same tuned settings and client protocol as above; two fresh clusters,
identical binary SHA-256
`b28def2b9212a4081cb0f726be04f08ef735905e10efc4c594f2a85a655f37c3`.
Seconds measured using the same watches:

| trial | ACK→CR | CR→pod | pod→start | start→3 ready | ready→selector | selector→ACK | gap |
|---|---:|---:|---:|---:|---:|---:|---:|
| gated | 16.914 | 3.108 | 9.845 | 12.720 | 4.834 | 3.268 | 50.689 |
| repeat | 17.348 | 3.123 | 8.685 | 6.064 | 1.422 | 3.233 | 39.875 |

Baseline, rolling, recovered successful pair p95 (ms) and counts:
254 (20/20), 999 (71/72), 697 (25/25); repeat 316 (21/21),
1053 (77/77), 342 (27/27). All 128 and 137 acknowledged pointers matched
on each new pod. No pointer was found for the other 60 and 49 attempts.
No replacement restart was observed. These runs improved on the previous tuned
trials, not the historical 295 ms post-switch result. No guarantee is
implied by two short runs with different host CPU pressure. Operator
evidence timing and safe requeue investigation: [Rhiza #556](https://github.com/mrchypark/rhiza/issues/556).

### Evidence and operating boundaries

All timing tables above describe historical development builds. Those
watches did not capture pod UID or select container status by name. They
cannot independently certify identity continuity or zero restarts. New
captures require that evidence. Run `sh test-timeline.sh` in this directory
to exercise invalid and ambiguous observations. An inconclusive watch
does not by itself demonstrate an unsafe Rhiza decision.

Keep recovery HTTP on a restricted operator network. Do not expose the
listener publicly: SDK authentication does not prevent unauthenticated
traffic from consuming request or blocking-worker capacity. Monitor
probe latency, readiness failures, local staging space and archive growth.
The 8 GiB volume is not a retention policy. Allow space for the measured
peak of a restore plus live state and temporary workspace. Pause new
admissions and provision more capacity before exhaustion. Do not manually
remove records to free space: failed candidates and pinned readers cannot
be distinguished safely from names alone.

The timing observer is not a workload generator. Rehearsals used one
client alternating AcquirePartitionAuthority and
PublishPartitionCheckpointPointer for fresh IDs (60 s TTL), starting
evictions after 20 successes and waiting for all three Ready plus 12 s
before proceeding. After a 10 s stable window, Chaos Mesh NetworkChaos
used action partition, mode all, direction both, with the same explicit
three current pod names as source and target, bounded to 360 s. Confirm
AllInjected and loss of quorum. Wait for the operator's new Service UID
selector and all three new pods Ready, reconnect and keep writing for
16 s, remove the experiment and observe for another 8 s. For every ID
read ReadPartitionCheckpointPointer from each new voter. Record errors,
missing or mismatched acknowledgements, and ambiguous outcomes separately.
Confirm experiment removal and destroy only the test cluster and fixtures.
