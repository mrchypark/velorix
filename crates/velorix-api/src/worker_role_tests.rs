use super::*;
use object_store::memory::InMemory;
use tower::ServiceExt;

const TOKEN: &str = "worker-role-test-authentication";

async fn state(role: ServiceRole) -> ApiState {
    crate::tests::test_api_state_with_store(Arc::new(InMemory::new()), "role-test", false)
        .await
        .with_api_bearer_token(TOKEN)
        .unwrap()
        .with_service_role(role, vec!["http://worker.invalid:8080".into()], 2)
        .unwrap()
}

fn available(slots: usize, owned: usize, resident: usize) -> WorkerStatus {
    WorkerStatus {
        role: ServiceRole::Worker,
        max_concurrent_jobs: 4,
        running_jobs: 4 - slots,
        available_slots: slots,
        resident_runtimes: resident,
        owned_views: owned,
        resident_limit: 32,
        available_runtime_capacity: 32usize.saturating_sub(resident),
    }
}

#[test]
fn roles_and_split_configuration_fail_closed() {
    assert_eq!(ServiceRole::parse(None).unwrap(), ServiceRole::All);
    assert_eq!(ServiceRole::parse(Some("api")).unwrap(), ServiceRole::Api);
    assert_eq!(
        ServiceRole::parse(Some("worker")).unwrap(),
        ServiceRole::Worker
    );
    assert!(ServiceRole::parse(Some("other")).is_err());
    let endpoints = parse_worker_endpoints(Some(
        "http://one.example:8080, https://two.example,http://one.example:8080",
    ))
    .unwrap();
    assert_eq!(endpoints.len(), 2);
    assert!(parse_worker_endpoints(Some("http://user@worker.example")).is_err());
    assert!(parse_worker_endpoints(Some(
        &vec!["http://worker.example"; 33]
            .into_iter()
            .enumerate()
            .map(|(index, _)| format!("http://worker-{index}.example"))
            .collect::<Vec<_>>()
            .join(",")
    ))
    .is_err());
    for role in [ServiceRole::Api, ServiceRole::Worker] {
        assert!(validate_split_config(role, &endpoints, true, true).is_ok());
        assert!(validate_split_config(role, &endpoints, false, true).is_err());
        assert!(validate_split_config(role, &endpoints, true, false).is_err());
    }
    assert!(validate_split_config(ServiceRole::Api, &[], true, true).is_err());
    assert!(validate_split_config(ServiceRole::All, &[], false, false).is_ok());
    assert_eq!(ServiceRole::Api.compute_replica_count(9, 2), 0);
    assert_eq!(ServiceRole::Worker.compute_replica_count(9, 2), 2);
    assert_eq!(ServiceRole::All.compute_replica_count(9, 2), 9);
}

#[test]
fn worker_capacity_ranks_slots_then_ownership_and_count_headroom() {
    let mut candidates = vec![
        ("first".into(), available(4, 10, 1)),
        ("second".into(), available(4, 1, 2)),
        ("busy".into(), available(1, 0, 0)),
    ];
    order_candidates(&mut candidates);
    assert_eq!(candidates[0].0, "second");
    assert_eq!(candidates[2].0, "busy");
    assert!(!valid_status(&available(0, 0, 0)));
    let mut forged = available(4, 0, 0);
    forged.running_jobs = 1;
    assert!(!valid_status(&forged));
    forged = available(4, 0, 0);
    forged.role = ServiceRole::Api;
    assert!(!valid_status(&forged));
    // Resident capacity is a count preference, not a claimed memory-byte limit.
    assert!(valid_status(&available(4, 0, 33)));
}

#[tokio::test]
async fn equal_idle_workers_rotate_for_sequential_declarations() {
    let state = state(ServiceRole::Api)
        .await
        .with_service_role(
            ServiceRole::Api,
            vec!["http://one.example".into(), "http://two.example".into()],
            2,
        )
        .unwrap();
    let first = rotated_endpoints(&state).await[0].clone();
    let second = rotated_endpoints(&state).await[0].clone();
    assert_ne!(first, second);
    assert_eq!(first, rotated_endpoints(&state).await[0]);
}

#[tokio::test]
async fn resolve_endpoints_keeps_ip_literals_and_handles_dns_fallback() {
    let inputs = vec![
        "http://127.0.0.1:8080".into(),
        "http://localhost:8080".into(),
        "http://nonexistent.invalid:8080".into(),
    ];
    let resolved = resolve_endpoints(&inputs).await;
    assert!(resolved.iter().any(|u| u == "http://127.0.0.1:8080"));
    assert!(resolved
        .iter()
        .any(|u| u == "http://nonexistent.invalid:8080"));
    assert!(resolved
        .iter()
        .all(|u| u.starts_with("http://") && u.ends_with(":8080")));
}

#[tokio::test]
async fn api_cannot_acquire_slots_or_compute_ownership() {
    let state = state(ServiceRole::Api).await;
    assert!(!state.allows_local_materialization());
    assert_eq!(
        state.try_compute_slot().unwrap_err().status,
        StatusCode::ACCEPTED
    );
    let checkpoint = crate::tests::test_runtime_checkpoint(Vec::new());
    let error = state
        .acquire_standing_runtime_owner(&checkpoint.identity, "view")
        .await
        .unwrap_err();
    assert_eq!(error.status, StatusCode::ACCEPTED);
    assert!(remote_owner(&state, &checkpoint.identity, "view")
        .await
        .unwrap()
        .is_none());
    assert!(state.standing_runtimes.runtimes.lock().unwrap().is_empty());
    assert!(state
        .standing_runtimes
        .local_state
        .lock()
        .unwrap()
        .is_empty());
}

#[tokio::test]
async fn full_worker_rejects_claim_before_metadata_or_preparation() {
    let state = state(ServiceRole::Worker).await;
    let first = state.try_compute_slot().unwrap();
    let second = state.try_compute_slot().unwrap();
    let before = state.standing_runtimes.local_state.lock().unwrap().len();
    let error = claim(
        State(state.clone()),
        Json(ClaimRequest {
            view_id: "unregistered".into(),
            pinned_spec_hash: "unregistered".into(),
        }),
    )
    .await
    .unwrap_err();
    assert_eq!(error.status, StatusCode::ACCEPTED);
    assert_eq!(
        before,
        state.standing_runtimes.local_state.lock().unwrap().len()
    );
    let Json(status) = status(State(state.clone())).await.unwrap();
    assert_eq!(status.running_jobs, 2);
    assert_eq!(status.available_slots, 0);
    drop((first, second));
    assert_eq!(state.compute_slots.available_permits(), 2);
}

#[tokio::test]
async fn explicit_slot_arc_outlives_cancelled_waiter() {
    let state = state(ServiceRole::Worker)
        .await
        .with_service_role(ServiceRole::Worker, Vec::new(), 1)
        .unwrap();
    let slot = state.try_compute_slot().unwrap();
    let (started, ready) = tokio::sync::oneshot::channel();
    let (finish, finished) = tokio::sync::oneshot::channel();
    let commit_slot = slot.clone();
    let commit = tokio::spawn(async move {
        let _slot = commit_slot;
        started.send(()).unwrap();
        finished.await.unwrap();
    });
    ready.await.unwrap();
    drop(slot);
    assert_eq!(
        state.try_compute_slot().unwrap_err().status,
        StatusCode::ACCEPTED
    );
    finish.send(()).unwrap();
    commit.await.unwrap();
    assert_eq!(state.compute_slots.available_permits(), 1);
}

#[tokio::test]
async fn internal_status_requires_auth_and_worker_public_api_is_closed() {
    let state = state(ServiceRole::Worker).await;
    let router = app(state);
    let response = router
        .clone()
        .oneshot(
            Request::builder()
                .uri("/internal/v1/worker/status")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::UNAUTHORIZED);
    let response = router
        .clone()
        .oneshot(
            Request::builder()
                .uri("/internal/v1/worker/status")
                .header(header::AUTHORIZATION, format!("Bearer {TOKEN}"))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    let response = router
        .oneshot(
            Request::builder()
                .uri("/v1/views")
                .header(header::AUTHORIZATION, format!("Bearer {TOKEN}"))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE);
}

#[tokio::test]
async fn split_boot_accepts_an_uninitialized_registry_without_restoring_state() {
    for role in [ServiceRole::Api, ServiceRole::Worker] {
        let (state, _meta) = crate::tests::test_api_state_with_uninitialized_active_registry(
            Arc::new(InMemory::new()),
            "fresh-role",
        )
        .await;
        let state = state.with_service_role(role, Vec::new(), 1).unwrap();
        assert_eq!(
            state
                .restore_standing_program_runtimes_from_active_views()
                .await
                .unwrap(),
            0
        );
        assert!(state.standing_runtimes.runtimes.lock().unwrap().is_empty());
        assert!(state
            .standing_runtimes
            .local_state
            .lock()
            .unwrap()
            .is_empty());
    }
}

#[tokio::test]
async fn multiple_slow_worker_status_probes_share_one_deadline() {
    let mut handles = Vec::new();
    let mut endpoints = Vec::new();
    for _ in 0..8 {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        endpoints.push(format!("http://{}", listener.local_addr().unwrap()));
        let router = Router::new().route(
            "/internal/v1/worker/status",
            get(|| async {
                tokio::time::sleep(std::time::Duration::from_secs(1)).await;
                Json(available(4, 0, 0))
            }),
        );
        handles.push(tokio::spawn(async move {
            axum::serve(listener, router).await.unwrap();
        }));
    }
    let state = state(ServiceRole::Api)
        .await
        .with_service_role(ServiceRole::Api, endpoints, 1)
        .unwrap();
    let started = std::time::Instant::now();
    let result = candidates(&state, owner_routing::unix_now_ms().saturating_add(40)).await;
    let elapsed = started.elapsed();
    for handle in handles {
        handle.abort();
        let _ = handle.await;
    }
    assert!(result.is_empty());
    // Allow executor jitter, but never the previous serial endpoint timeout sum.
    assert!(
        elapsed < std::time::Duration::from_millis(250),
        "{elapsed:?}"
    );
}
