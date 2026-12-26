//! Bounded concurrency utilities for object-store operations.
//!
//! Prevents unbounded request bursts (e.g., `join_all` of N GETs) that
//! can cause S3 throttling and memory spikes.

use futures::stream::{self, StreamExt, TryStreamExt};

/// Default concurrency limit for S3/object-store operations.
/// Tuned to avoid throttling on most S3-compatible backends.
pub const DEFAULT_CONCURRENCY: usize = 16;

/// Execute a list of fallible async operations with bounded concurrency,
/// preserving input order and short-circuiting on the first error.
///
/// Unlike unbounded `join_all`, this limits in-flight requests to
/// `concurrency.max(1)` and returns results in input order.
pub async fn bounded_try_map<T, F, Fut, R, E>(
    items: Vec<T>,
    f: F,
    concurrency: usize,
) -> Result<Vec<R>, E>
where
    T: Send + 'static,
    F: Fn(T) -> Fut + Send + Sync,
    Fut: std::future::Future<Output = Result<R, E>> + Send,
    R: Send + 'static,
    E: Send + 'static,
{
    let limit = concurrency.max(1);
    stream::iter(items)
        .map(f)
        .buffered(limit)
        .try_collect()
        .await
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::Arc;
    use std::time::Duration;

    #[tokio::test]
    async fn bounded_try_map_preserves_order_and_respects_concurrency_limit() {
        let active = Arc::new(AtomicUsize::new(0));
        let max_active = Arc::new(AtomicUsize::new(0));
        let items: Vec<u64> = vec![4, 1, 3, 2, 0, 5];

        let out = bounded_try_map(
            items.clone(),
            |v| {
                let active = Arc::clone(&active);
                let max_active = Arc::clone(&max_active);
                async move {
                    let cur = active.fetch_add(1, Ordering::SeqCst) + 1;
                    max_active.fetch_max(cur, Ordering::SeqCst);
                    tokio::time::sleep(Duration::from_millis(v * 3)).await;
                    active.fetch_sub(1, Ordering::SeqCst);
                    Ok::<u64, &'static str>(v * 10)
                }
            },
            2,
        )
        .await
        .unwrap();

        assert_eq!(out, vec![40, 10, 30, 20, 0, 50]);
        assert!(max_active.load(Ordering::SeqCst) <= 2);
    }

    #[tokio::test]
    async fn bounded_try_map_short_circuits_on_error() {
        let executed = Arc::new(AtomicUsize::new(0));
        let err = bounded_try_map(
            vec![0usize, 1, 2, 3, 4],
            |v| {
                let executed = Arc::clone(&executed);
                async move {
                    executed.fetch_add(1, Ordering::SeqCst);
                    if v == 0 {
                        Err("boom")
                    } else {
                        Ok(v)
                    }
                }
            },
            1,
        )
        .await
        .unwrap_err();

        assert_eq!(err, "boom");
        assert_eq!(executed.load(Ordering::SeqCst), 1);
    }
}
