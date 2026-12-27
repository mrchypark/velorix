use super::*;

const MAX_RETAINED_IDEMPOTENCY_KEYS: usize = 1_024;

/// Default checkpoint payload budget; deployments may override it through RuntimeResourceLimits.
pub const MAX_CHECKPOINT_PAYLOAD_BYTES: usize =
    velorix_core::arrow_state::DEFAULT_MAX_ARROW_STATE_BYTES;

/// Keeps checkpointed idempotency history to 1,024 entries while retaining the most recent epochs.
///
/// Idempotency keys older than this window may be applied again once evicted; callers must
/// therefore retry promptly rather than rely on the runtime as an unbounded deduplication log.
pub(super) fn retain_recent_applied_epochs(applied_epochs: &mut BTreeMap<String, LogicalEpoch>) {
    applied_epochs.retain(|key, _| key.len() <= EpochIdempotencyKey::MAX_BYTES);
    let overflow = applied_epochs
        .len()
        .saturating_sub(MAX_RETAINED_IDEMPOTENCY_KEYS);
    if overflow == 0 {
        return;
    }

    let mut oldest_first = applied_epochs
        .iter()
        .map(|(idempotency_key, logical_epoch)| (idempotency_key.clone(), *logical_epoch))
        .collect::<Vec<_>>();
    oldest_first.sort_unstable_by(|(left_key, left_epoch), (right_key, right_epoch)| {
        left_epoch
            .cmp(right_epoch)
            .then_with(|| left_key.cmp(right_key))
    });
    for (idempotency_key, _) in oldest_first.into_iter().take(overflow) {
        applied_epochs.remove(&idempotency_key);
    }
}
