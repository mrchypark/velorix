# Object Store Capabilities V1

Status: Accepted
Applies to: production storage adapters and every authoritative write namespace.

Object storage is the durable database authority. Production Velorix must fail
closed when a configured backend cannot prove the capabilities required by the
authoritative namespaces. Capability checks are not limited to checkpoint
manifest publication.

## Required Namespaces

| Namespace | Write requirement | Read/list requirement |
| --- | --- | --- |
| `v1/ingest` | Create-only object writes; no overwrite fallback. | Read-after-create, partition/range listing, metadata or ETag. |
| `v1/ingest-admission` | Create-only serialized admission evidence writes; no overwrite fallback. | Read-after-create and stream/partition/range listing. |
| `v1/ingest-admission-index` | Create-only range-admission index transition writes; no overwrite fallback. | Read-after-create and stream/partition index listing. |
| `v1/state` | Create-only Arrow checkpoint-state object writes. | Read-after-create, metadata or ETag. |
| `v1/outputs` | Create-only output writes. | Read-after-create, metadata or ETag. |
| `v1/checkpoints` | Create-only manifest writes. | Read-after-create, listing, full reads. |
| `v1/checkpoint-index` | Create-only or compare-safe advisory index writes. | Read-after-create and listing for diagnostics. |
| `v1/checkpoint-lifecycle` | Create-only lifecycle status evidence writes. | Read-after-create. |
| `v1/checkpoint-retention` | Create-only GC retention evidence writes. | Read-after-create and listing for admin inspection. |
| `v1/checkpoint-gc-transitions` | Create-only GC transition evidence writes. | Read-after-create and listing for admin inspection. |
| `v1/checkpoint-recovery` | Create-only recovery transition evidence writes. | Read-after-create and listing for admin inspection. |
| `v1/gc-runs` | Create-only GC run evidence writes. | Read-after-create and listing for release evidence checks. |
| `v1/queries` | Create-only catalog writes. | Read-after-create. |
| `v1/tables` | Create-only catalog writes. | Read-after-create. |
| `v1/relations` | Create-only relation catalog writes. | Read-after-create. |
| `v1/ownership` | Create-only epoch records, when enabled. | Read-after-create and documented listing semantics. |

The shared startup durability profile requires conditional create, atomic
visibility, read-after-write, and list-after-write for each authoritative
namespace. Conditional update/CAS is additionally required by specific callers
such as active view lifecycle publication; it is not a field in the generic
durability profile. Overwrite-based emulation is forbidden in production.
Local filesystem or fake object-store emulation is dev/test only and must
require an explicit local mode.
Active view lifecycle records additionally require conditional update support
(`PutMode::Update` / ETag CAS) in product `velorix-api` startup, because view
activation must not fall back to last-writer-wins on shared Versity Gateway/S3-compatible
storage.

All storage users must be created through one shared object-store registry.
Velorix storage, DataFusion scans, and Foyer fetch-through must not silently use
different endpoints, credentials, retry policies, or telemetry.

## Acceptance Criteria

- Production startup probes and records `AuthoritativeObjectStoreCapabilitiesV1`.
- Missing create-only support rejects production startup.
- Each authoritative namespace is covered by the probe.
- Dev/local fallback requires an explicit non-production flag.
- Diagnostics expose backend, namespace, and capability status.
- Directly constructed storage clients are rejected outside tests.

## Current Minimal Model

Phase 2.3 records declared capability profiles as
`AuthoritativeObjectStoreCapabilitiesV1`, keyed by these authoritative
namespaces: ingest, ingest admission, state, output, checkpoint,
ingest admission index, checkpoint index, checkpoint lifecycle, checkpoint
retention, checkpoint GC transitions, checkpoint recovery, ownership, table
catalog, relation catalog, artifact catalog, benchmark evidence, GC runs,
queries, and query policy.

Startup validation rejects a missing namespace profile and rejects any namespace
whose `ObjectStoreCapabilityProfile` is missing a required durability
capability. A minimal S3-compatible storage harness now validates create-only,
conditional-update conflict behavior, read-after-write, list-after-write,
range-read behavior, and startup capabilities for every authoritative namespace
when explicitly enabled.
Capability diagnostics expose the backend name, namespace, and missing
durability capabilities for every authoritative namespace.

Range-read behavior is checked by the S3 harness; it is not represented in
`ObjectStoreCapabilityProfile` or the shared startup durability profile.
The namespace table's range/list/metadata-or-ETag entries are caller-level
requirements; the shared profile does not prove each of those per-namespace
semantics. The harness's direct range-read check is a backend operation check,
not evidence that every namespace has a distinct range-read contract.
Per-operation harness results do not establish a universal request-count
contract for production query, ingest, or checkpoint phases.

## Current Verification

- Missing namespace declarations fail validation.
- Weak namespace declarations fail validation and report the namespace plus the
  missing durability capability.
- Diagnostics report backend, namespace, and missing capability status for every
  authoritative namespace.
- Complete namespace declarations pass validation.
- Legacy persisted-source query surfaces and their compatibility feature have
  been removed. Public queries read materialized output only.
- Checked checkpoint recovery requires shared startup
  `AuthoritativeObjectStoreCapabilitiesV1` evidence for checkpoint and state
  namespaces before reading state objects.
- Checked single-writer bootstrap leased checkpoint publishing uses
  `CheckedBootstrapPublisher::new_checked` and requires output and ownership
  namespace evidence before bootstrap publication can proceed. It performs
  non-atomic check-then-write validation and is not a multi-writer production
  fencing path; production standing-view checkpoints commit through
  Meta-transactional `publish_standing_runtime_checkpoint` in `velorix-meta`.
- Kubernetes stream-watch runtime construction can reuse validated operator
  startup evidence before patching status, and Kubernetes worker-shard
  epoch-store construction can reuse validated operator startup evidence and
  requires the ownership namespace before persisting durable epoch records;
  env-gated local Kubernetes evidence reconstructs checked startup components
  over a local-filesystem authority and reads those epoch records back without
  falling through in-memory authority.
- Production persisted table creation requires shared startup capabilities for
  table-catalog, relation-catalog, and query-policy authority checks before
  writing a production table spec.
- Env-gated S3-compatible storage evidence validates create-only conflict,
  conditional-update conflict behavior, read-after-write, list-after-write, and
  range-read behavior.
- Env-gated S3-compatible capability evidence validates startup capabilities for
  every authoritative namespace.

## Future Verification

- Runtime probes reject backends without create-only support.
- Runtime probes reject overwrite-permitting backends for authoritative writes.
- Local emulation cannot run under production configuration.
- Shared registry tests prove DataFusion, Foyer, and Velorix storage use the
  same configured store identity.
