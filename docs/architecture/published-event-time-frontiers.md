# Published fixed-window event-time progress (draft)

Status: **not implemented**. Published inputs remain inadmissible as event-time
window inputs until the declaration, progress, correction and recovery paths
below are implemented together.

## Meaning and derivation

A producer may declare exactly one public event-time column when the plan
proves that it is a fixed TUMBLE or HOP window start or end. The declaration
is immutable and bound to the producer generation, plan and public schema;
it is not the current progress value. SESSION, arbitrary expressions and
ambiguous or missing public projections have no declaration in this slice.
Aliases must resolve to the actual projected public column and type.

Let `F` be the producer's **actual committed output readiness** in its input
event-time domain, after applying its late policy and any deferred-demand
frontier. For fixed window size `S`, conservative readiness for a projected
window end is `F`; for a projected window start it is `F - S`, with checked
or saturating arithmetic. The latter follows from `end = start + S`: a
window whose start is at most `F - S` ends at or before `F`. This bound is
safe for both TUMBLE and HOP; alignment may allow a tighter bound but is not
required. The formula describes first-publication readiness, not a promise
that older output cannot change.

In particular, `CorrectWithinHorizon` permits corrections older than its
retention horizon. A producer can therefore retract and replace a previously
published row below readiness. Neither `F`, `F - S`, nor `F - horizon` is an
append-only lower bound. The consumer must retain or recover the state needed
to apply such signed corrections. Reject a connection when that guarantee is
not available; do not convert readiness into a no-more-corrections claim.

For multiple dependencies, progress is the minimum of all registered active
dependency/partition frontiers only when every one has a known frontier.
An unseen or unavailable frontier pins progress; an empty list does not mean
completion. No clock, maximum row timestamp, or missing-input assumption may
advance it. A progress-only commit must propagate even with no output rows.

## Required atomic paths

* Bind the proven event-time column and its semantics into published binding
  identity and hash, validate it against the public schema, and reconstruct
  the same catalog on admission and recovery. Keep the physical delta weight
  out of the public schema.
* Carry output readiness separately from input frontiers in each committed
  producer result. Its value must correspond to the same committed output
  deltas and deferred-demand state, including idempotent replay.
* Persist and restore progress with the existing typed Arrow checkpoint path;
  validate its binding, epoch, dependency coverage and monotonicity. Do not
  add a parallel JSON checkpoint. Restore correction state and referenced
  cold objects before accepting a correction that needs them.
* Route signed published deltas and progress through every DAG edge in
  topological order. The downstream window's late policy and hydration path
  must accept old internal retractions and replacement rows without dropping
  them. Input DELETE remains outside this slice.

The current binding-to-catalog conversion sets `event_time_column_id` to
`None`; `EpochCommit` has input frontiers but no output progress; and the
existing minimum helper cannot establish that all active partitions are
represented. The fixed-window runtime also has deferred readiness and cold
state hydration, so raw input watermark copying is insufficient. Public
contract struct literal updates must be coordinated with concurrent API test
owners.

## Completion evidence

Use real admission and typed published deltas for TUMBLE and HOP start/end
aliases, with independently controlled source progress. Cover a chain of at
least two event-time stages, empty progress-only epochs, negative timestamps,
overflow boundaries, missing and lagging dependencies, internal retraction
and late replacement below readiness, checkpoint/restart before and after the
correction, and comparison against a full SQL oracle. Verify that unsupported
SESSION and unproven projections are rejected and that public schemas expose
neither hidden keys nor the physical weight column.
