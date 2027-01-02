//! Velorix-native view fusion via `virtual` helper views and AST CTE inlining.
//!
//! Registering a view with `"materialization_mode": "virtual"` validates its SQL,
//! schema, and dependencies through the exact same admission planner (fail-closed)
//! without allocating a standing runtime, checkpoints, or output pages.
//!
//! When a downstream view (virtual or materialized) references one or more virtual
//! views, `expand_virtual_view_inputs` resolves the topological closure via
//! `sqlparser` AST manipulation (preserving existing `WITH` clauses, deduplicating
//! diamond CTEs, and rejecting cycles/conflicts fail-closed) and admits the fused
//! query into a single `NativeDagRuntime` over the underlying base inputs.

use super::*;
use sqlparser::{
    ast::{Cte, CteAsMaterialized, Ident, Query, SetExpr, Statement, TableAlias, With},
    dialect::GenericDialect,
    parser::Parser,
};

pub(super) const VIRTUAL_MODE: &str = "virtual";

pub(super) fn is_virtual_view(active: &ActiveMaterializedView) -> bool {
    active.is_virtual()
}

pub(super) fn ensure_not_virtual_for_execution(
    active: &ActiveMaterializedView,
) -> Result<(), ApiError> {
    if is_virtual_view(active) {
        return Err(ApiError::bad_request(
            "virtual view cannot be queried or backfilled directly; define a materialized view referencing it or register with materialization_mode=\"materialized\"",
        ));
    }
    Ok(())
}

pub(super) fn virtual_view_lifecycle() -> MaterializedViewLifecycleStatus {
    MaterializedViewLifecycleStatus {
        runtime_engine: "virtual_view_fusion".to_string(),
        admission_status: MaterializedViewAdmissionStatus::Admitted,
        deployment_status: MaterializedViewDeploymentStatus::NotRequired,
        message: Some("virtual view fused into downstream materialized views".to_string()),
    }
}

fn request_input_refs(request: &CreateViewRequest) -> Result<Vec<(String, String)>, ApiError> {
    let has_single = !request.input_relation_id.trim().is_empty()
        || !request.input_relation_version.trim().is_empty();
    if !request.input_relation_refs.is_empty() {
        if !request.input_relations.is_empty() || has_single {
            return Err(ApiError::bad_request(
                "view must use only one input relation selector: input_relation_id/input_relation_version, input_relation_refs, or input_relations",
            ));
        }
        Ok(request
            .input_relation_refs
            .iter()
            .map(|r| (r.relation_id.clone(), r.relation_version.clone()))
            .collect())
    } else if !request.input_relations.is_empty() {
        if has_single {
            return Err(ApiError::bad_request(
                "view must use only one input relation selector: input_relation_id/input_relation_version, input_relation_refs, or input_relations",
            ));
        }
        Ok(request
            .input_relations
            .iter()
            .map(|s| (s.relation_id.clone(), s.relation_version.clone()))
            .collect())
    } else if has_single {
        Ok(vec![(
            request.input_relation_id.clone(),
            request.input_relation_version.clone(),
        )])
    } else {
        Ok(Vec::new())
    }
}

fn parse_single_query(sql: &str, label: &str) -> Result<Query, ApiError> {
    let dialect = GenericDialect {};
    let statements = Parser::parse_sql(&dialect, sql).map_err(|error| {
        ApiError::bad_request(format!("failed to parse SQL for `{label}`: {error}"))
    })?;
    if statements.len() != 1 {
        return Err(ApiError::bad_request(format!(
            "view SQL for `{label}` must contain exactly one SELECT/WITH statement"
        )));
    }
    match statements.into_iter().next().expect("len == 1") {
        Statement::Query(query) => Ok(*query),
        _ => Err(ApiError::bad_request(format!(
            "view SQL for `{label}` must be a SELECT or WITH query"
        ))),
    }
}

fn push_cte_dedup(ctes: &mut Vec<Cte>, candidate: Cte, view_label: &str) -> Result<(), ApiError> {
    let name = candidate.alias.name.value.to_ascii_lowercase();
    if let Some(existing) = ctes
        .iter()
        .find(|c| c.alias.name.value.to_ascii_lowercase() == name)
    {
        if existing.to_string() != candidate.to_string() {
            return Err(ApiError::bad_request(format!(
                "CTE name collision while fusing virtual view `{view_label}`: `{}` has conflicting definitions",
                candidate.alias.name.value
            )));
        }
        return Ok(());
    }
    ctes.push(candidate);
    Ok(())
}

/// Checks whether `request` references any admitted `virtual` views. If so,
/// resolves their topological closure, merges all CTEs via `sqlparser` AST
/// (rejecting cycles and conflicting CTE names fail-closed), and returns the
/// rewritten `CreateViewRequest` pointing directly to the underlying base inputs.
pub(super) async fn expand_virtual_view_inputs(
    state: &ApiState,
    request: &CreateViewRequest,
) -> Result<(CreateViewRequest, Vec<String>), ApiError> {
    let refs = request_input_refs(request)?;
    if refs.is_empty() {
        return Ok((request.clone(), Vec::new()));
    }
    let active_views = view_dependencies::list_active_from_meta(state).await?;
    let virtual_by_id: BTreeMap<&str, &ActiveMaterializedView> = active_views
        .iter()
        .filter(|v| is_virtual_view(v))
        .map(|v| (v.spec.view_id.as_str(), v))
        .collect();
    if !refs
        .iter()
        .any(|(id, _)| virtual_by_id.contains_key(id.as_str()))
    {
        return Ok((request.clone(), Vec::new()));
    }

    struct FusionState<'a> {
        virtual_by_id: &'a BTreeMap<&'a str, &'a ActiveMaterializedView>,
        base_refs: Vec<(String, String)>,
        base_seen: BTreeSet<(String, String)>,
        fused_ids: Vec<String>,
        fused_ctes: Vec<Cte>,
        visited: BTreeSet<String>,
        visiting: BTreeSet<String>,
    }

    impl<'a> FusionState<'a> {
        fn visit(&mut self, view_id: &str) -> Result<(), ApiError> {
            if self.visited.contains(view_id) {
                return Ok(());
            }
            if !self.visiting.insert(view_id.to_owned()) {
                return Err(ApiError::bad_request(format!(
                    "cycle detected while fusing virtual view `{view_id}`"
                )));
            }
            let v = self.virtual_by_id.get(view_id).copied().ok_or_else(|| {
                ApiError::bad_request(format!("virtual view `{view_id}` not found"))
            })?;
            for input in &v.spec.input_relations {
                if self.virtual_by_id.contains_key(input.relation_id.as_str()) {
                    self.visit(&input.relation_id)?;
                } else {
                    let key = (input.relation_id.clone(), input.relation_version.clone());
                    if self.base_seen.insert(key.clone()) {
                        self.base_refs.push(key);
                    }
                }
            }
            let mut parsed = parse_single_query(&v.spec.sql, view_id)?;
            if let Some(with) = parsed.with.take() {
                if with.recursive {
                    return Err(ApiError::bad_request(format!(
                        "virtual view `{view_id}` uses WITH RECURSIVE which cannot be fused as a CTE"
                    )));
                }
                for cte in with.cte_tables {
                    push_cte_dedup(&mut self.fused_ctes, cte, view_id)?;
                }
            }
            let cte = Cte {
                alias: TableAlias {
                    explicit: false,
                    name: Ident::new(view_id),
                    columns: Vec::new(),
                    at: None,
                },
                query: Box::new(parsed),
                from: None,
                materialized: None::<CteAsMaterialized>,
                closing_paren_token: sqlparser::ast::helpers::attached_token::AttachedToken::empty(
                ),
            };
            push_cte_dedup(&mut self.fused_ctes, cte, view_id)?;
            if let Some(api) = v.api.as_ref() {
                for transitive in &api.fused_virtual_views {
                    if !self.fused_ids.contains(transitive) {
                        self.fused_ids.push(transitive.clone());
                    }
                }
            }
            if !self.fused_ids.contains(&view_id.to_owned()) {
                self.fused_ids.push(view_id.to_owned());
            }
            self.visiting.remove(view_id);
            self.visited.insert(view_id.to_owned());
            Ok(())
        }
    }

    let mut state = FusionState {
        virtual_by_id: &virtual_by_id,
        base_refs: Vec::new(),
        base_seen: BTreeSet::new(),
        fused_ids: Vec::new(),
        fused_ctes: Vec::new(),
        visited: BTreeSet::new(),
        visiting: BTreeSet::new(),
    };

    if virtual_by_id.contains_key(request.view_id.as_str()) {
        // Guard against self-referential re-declaration.
        state.visiting.insert(request.view_id.clone());
    }

    for (rel_id, rel_ver) in refs {
        if virtual_by_id.contains_key(rel_id.as_str()) {
            state.visit(&rel_id)?;
        } else {
            let key = (rel_id, rel_ver);
            if state.base_seen.insert(key.clone()) {
                state.base_refs.push(key);
            }
        }
    }

    let FusionState {
        base_refs,
        fused_ids,
        fused_ctes,
        ..
    } = state;

    let mut downstream = parse_single_query(&request.sql, &request.view_id)?;
    let mut final_ctes = fused_ctes;
    let mut recursive = false;
    if let Some(existing_with) = downstream.with.take() {
        recursive = existing_with.recursive;
        for cte in existing_with.cte_tables {
            let lower = cte.alias.name.value.to_ascii_lowercase();
            if final_ctes
                .iter()
                .any(|c| c.alias.name.value.to_ascii_lowercase() == lower)
            {
                return Err(ApiError::bad_request(format!(
                    "CTE name collision in view `{}`: `{}` collides with a fused virtual view",
                    request.view_id, cte.alias.name.value
                )));
            }
            final_ctes.push(cte);
        }
    }
    if matches!(downstream.body.as_ref(), SetExpr::SetOperation { .. }) {
        // Wrap cleanly in query's WITH clause (valid SQL in sqlparser & DataFusion).
    }
    downstream.with = Some(With {
        with_token: sqlparser::ast::helpers::attached_token::AttachedToken::empty(),
        recursive,
        cte_tables: final_ctes,
    });

    let mut expanded = request.clone();
    expanded.sql = downstream.to_string();
    expanded.input_relations.clear();
    if base_refs.len() == 1 {
        let (rel_id, rel_ver) = base_refs.into_iter().next().expect("len == 1");
        expanded.input_relation_id = rel_id;
        expanded.input_relation_version = rel_ver;
        expanded.input_relation_refs.clear();
    } else {
        expanded.input_relation_id.clear();
        expanded.input_relation_version.clear();
        expanded.input_relation_refs = base_refs
            .into_iter()
            .map(|(relation_id, relation_version)| InputRelationRef {
                relation_id,
                relation_version,
            })
            .collect();
    }
    Ok((expanded, fused_ids))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::tests::{
        call_json, test_authoritative_api_state_with_store, DurableCapabilityMetaStore,
    };
    use axum::http::Method;
    use object_store::memory::InMemory;
    use velorix_control::meta_admin::InMemoryMetaStore;

    async fn setup_app(
        ns: &str,
    ) -> (
        ApiState,
        axum::Router,
        Arc<dyn ObjectStore>,
        Arc<dyn MetaStore>,
    ) {
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let meta: Arc<dyn MetaStore> =
            Arc::new(DurableCapabilityMetaStore::new(InMemoryMetaStore::default()));
        let state =
            test_authoritative_api_state_with_store(Arc::clone(&store), ns, Arc::clone(&meta))
                .await
                .with_standing_runtime_owner_ttl_ms(200);
        let router = app(state.clone());
        let (st, body) = call_json(
            &router,
            Method::POST,
            "/v1/relations",
            json!({
                "catalog": {
                    "relation_schema": {
                        "relation_id": "solar_raw",
                        "relation_name": "solar_raw",
                        "relation_version": "v1",
                        "columns": [
                            {"column_id": "device_id", "name": "device_id", "logical_type": {"kind": "utf8"}, "physical_arrow_type": {"kind": "utf8"}, "nullable": false, "ordinal": 0},
                            {"column_id": "timestamp_ns", "name": "timestamp_ns", "logical_type": {"kind": "int64"}, "physical_arrow_type": {"kind": "int64"}, "nullable": false, "ordinal": 1},
                            {"column_id": "power", "name": "power", "logical_type": {"kind": "int64"}, "physical_arrow_type": {"kind": "int64"}, "nullable": false, "ordinal": 2}
                        ],
                        "primary_key_column_ids": ["device_id", "timestamp_ns"],
                        "allowed_operations": ["insert"],
                        "event_time_column_id": "timestamp_ns"
                    },
                    "adapter_id": "incremental-adapter-generic-v1"
                }
            }),
        )
        .await;
        assert!(st == StatusCode::OK || st == StatusCode::CREATED, "{body}");
        (state, router, store, meta)
    }

    async fn query_all(router: &axum::Router, view_id: &str) -> Vec<Value> {
        for _ in 0..16 {
            let (st, body) = call_json(
                router,
                Method::POST,
                &format!("/v1/views/{view_id}/query"),
                json!({"response_format": "json", "max_rows": 1000}),
            )
            .await;
            if st == StatusCode::OK {
                return body["rows"].as_array().cloned().unwrap_or_default();
            }
            if st == StatusCode::ACCEPTED {
                let (sb, bb) = call_json(
                    router,
                    Method::POST,
                    &format!("/v1/views/{view_id}/backfill"),
                    json!({"budget": {"batch_limit": 32, "max_rows": 100_000, "max_bytes": 67_108_864, "max_duration_ms": 60_000}}),
                )
                .await;
                assert!(
                    sb == StatusCode::OK || sb == StatusCode::CREATED || sb == StatusCode::ACCEPTED,
                    "{bb}"
                );
                continue;
            }
            panic!("query {view_id}: {st} {body}");
        }
        panic!("query {view_id} did not complete");
    }

    #[tokio::test]
    async fn virtual_view_4stage_pipeline_fuses_into_single_runtime_and_recovers() {
        const SEC: i64 = 1_000_000_000;
        let (state, router, store, meta) = setup_app("virt-4stage").await;
        let defs = [
            (
                "vf_clean",
                "solar_raw",
                "SELECT device_id, timestamp_ns, power FROM solar_raw WHERE power >= 0",
                "virtual",
            ),
            (
                "vf_5m",
                "vf_clean",
                "SELECT device_id, window_start, window_end, SUM(power) AS total_p, COUNT(*) AS cnt FROM TUMBLE(vf_clean, timestamp_ns, INTERVAL '300 seconds') GROUP BY device_id, window_start, window_end",
                "virtual",
            ),
            (
                "vf_rollup",
                "vf_5m",
                "SELECT device_id, SUM(total_p) AS grand_total, COUNT(*) AS win_cnt FROM vf_5m GROUP BY device_id",
                "virtual",
            ),
            (
                "vf_summary",
                "vf_rollup",
                "SELECT device_id, SUM(grand_total) AS final_total FROM vf_rollup GROUP BY device_id",
                "materialized",
            ),
        ];
        for (vid, inp, sql, mode) in defs {
            let (st, body) = call_json(
                &router,
                Method::POST,
                "/v1/views",
                json!({
                    "view_id": vid,
                    "input_relation_id": inp,
                    "input_relation_version": "v1",
                    "sql": sql,
                    "materialization_mode": mode,
                    "response_formats": ["json"]
                }),
            )
            .await;
            assert!(
                st == StatusCode::OK || st == StatusCode::CREATED,
                "{vid}: {st} {body}"
            );
        }

        let summary_active = view_dependencies::read_active_from_meta(&state, "vf_summary")
            .await
            .unwrap();
        assert_eq!(summary_active.spec.input_relations.len(), 1);
        assert_eq!(
            summary_active.spec.input_relations[0].relation_id,
            "solar_raw"
        );
        let fused = &summary_active.api.as_ref().unwrap().fused_virtual_views;
        assert_eq!(fused, &vec!["vf_clean", "vf_5m", "vf_rollup"]);

        let (st_i, body_i) = call_json(
            &router,
            Method::POST,
            "/v1/relations/solar_raw/ingest",
            json!({
                "relation_id": "solar_raw",
                "relation_version": "v1",
                "stream_id": "solar_raw-s0",
                "partition_id": 0,
                "start_offset_inclusive": 0,
                "event_time_watermark": {
                    "event_time_column_id": "timestamp_ns",
                    "max_observed_event_time_ns": 600 * SEC,
                    "watermark_ns": 600 * SEC
                },
                "rows": [
                    {"device_id": "d1", "timestamp_ns": 10 * SEC, "power": 15},
                    {"device_id": "d1", "timestamp_ns": 60 * SEC, "power": 25},
                    {"device_id": "d1", "timestamp_ns": 310 * SEC, "power": 10},
                    {"device_id": "d2", "timestamp_ns": 20 * SEC, "power": 50},
                    {"device_id": "d2", "timestamp_ns": 30 * SEC, "power": -5}
                ]
            }),
        )
        .await;
        assert!(
            st_i == StatusCode::OK || st_i == StatusCode::CREATED,
            "{body_i}"
        );

        let rows = query_all(&router, "vf_summary").await;
        assert_eq!(rows.len(), 2, "{rows:?}");
        let by_dev: BTreeMap<String, i64> = rows
            .iter()
            .map(|r| {
                (
                    r["device_id"].as_str().unwrap().to_owned(),
                    r["final_total"].as_i64().unwrap(),
                )
            })
            .collect();
        assert_eq!(by_dev.get("d1"), Some(&50));
        assert_eq!(by_dev.get("d2"), Some(&50));

        // Restart and verify recovered output matches exactly.
        state.clear_standing_runtimes().unwrap();
        drop(router);
        drop(state);
        tokio::time::sleep(std::time::Duration::from_millis(250)).await;
        let fresh = test_authoritative_api_state_with_store(store, "virt-4stage", meta)
            .await
            .with_standing_runtime_owner_ttl_ms(200);
        let fresh_router = app(fresh);
        let recovered = query_all(&fresh_router, "vf_summary").await;
        assert_eq!(recovered, rows);
    }

    #[tokio::test]
    async fn virtual_view_merges_existing_cte_and_deduplicates_diamond_references() {
        let (_state, router, _store, _meta) = setup_app("virt-diamond").await;
        for (vid, refs, sql, mode) in [
            (
                "vd_clean",
                json!([{"relation_id": "solar_raw", "relation_version": "v1"}]),
                "SELECT device_id, timestamp_ns, power FROM solar_raw WHERE power > 0",
                "virtual",
            ),
            (
                "vd_left",
                json!([{"relation_id": "vd_clean", "relation_version": "v1"}]),
                "SELECT device_id, SUM(power) AS sum_p FROM vd_clean GROUP BY device_id",
                "virtual",
            ),
            (
                "vd_right",
                json!([{"relation_id": "vd_clean", "relation_version": "v1"}]),
                "SELECT device_id, COUNT(*) AS cnt FROM vd_clean GROUP BY device_id",
                "virtual",
            ),
            (
                "vd_joined",
                json!([
                    {"relation_id": "vd_left", "relation_version": "v1"},
                    {"relation_id": "vd_right", "relation_version": "v1"}
                ]),
                "WITH extra AS (SELECT device_id, sum_p FROM vd_left) SELECT e.device_id, e.sum_p, r.cnt FROM extra e INNER JOIN vd_right r ON e.device_id = r.device_id",
                "materialized",
            ),
        ] {
            let (st, body) = call_json(
                &router,
                Method::POST,
                "/v1/views",
                json!({
                    "view_id": vid,
                    "input_relation_refs": refs,
                    "sql": sql,
                    "materialization_mode": mode,
                    "response_formats": ["json"]
                }),
            )
            .await;
            assert!(st == StatusCode::OK || st == StatusCode::CREATED, "{vid}: {st} {body}");
        }

        let (st_i, body_i) = call_json(
            &router,
            Method::POST,
            "/v1/relations/solar_raw/ingest",
            json!({
                "relation_id": "solar_raw",
                "relation_version": "v1",
                "stream_id": "solar_raw-s0",
                "partition_id": 0,
                "start_offset_inclusive": 0,
                "rows": [
                    {"device_id": "d1", "timestamp_ns": 1, "power": 10},
                    {"device_id": "d1", "timestamp_ns": 2, "power": 20},
                    {"device_id": "d2", "timestamp_ns": 3, "power": -1}
                ]
            }),
        )
        .await;
        assert!(
            st_i == StatusCode::OK || st_i == StatusCode::CREATED,
            "{body_i}"
        );

        let rows = query_all(&router, "vd_joined").await;
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0]["device_id"], "d1");
        assert_eq!(rows[0]["sum_p"], 30);
        assert_eq!(rows[0]["cnt"], 2);
    }

    #[tokio::test]
    async fn virtual_view_direct_query_backfill_and_invalid_sql_fail_closed() {
        let (_state, router, _store, _meta) = setup_app("virt-failclosed").await;
        // Unsupported SQL in virtual view fails closed at admission.
        let (st_bad, _) = call_json(
            &router,
            Method::POST,
            "/v1/views",
            json!({
                "view_id": "v_bad",
                "input_relation_id": "solar_raw",
                "input_relation_version": "v1",
                "sql": "DELETE FROM solar_raw",
                "materialization_mode": "virtual"
            }),
        )
        .await;
        assert_eq!(st_bad, StatusCode::BAD_REQUEST);

        // Valid virtual view succeeds without creating a runtime.
        let (st_ok, body_ok) = call_json(
            &router,
            Method::POST,
            "/v1/views",
            json!({
                "view_id": "v_helper",
                "input_relation_id": "solar_raw",
                "input_relation_version": "v1",
                "sql": "SELECT device_id, power FROM solar_raw WHERE power > 0",
                "materialization_mode": "virtual"
            }),
        )
        .await;
        assert!(
            st_ok == StatusCode::OK || st_ok == StatusCode::CREATED,
            "{body_ok}"
        );

        // Direct query / backfill / multi-view query all fail closed with HTTP 400.
        let (st_q, body_q) = call_json(
            &router,
            Method::POST,
            "/v1/views/v_helper/query",
            json!({"response_format": "json"}),
        )
        .await;
        assert_eq!(st_q, StatusCode::BAD_REQUEST, "{body_q}");
        assert!(body_q["error"]
            .as_str()
            .unwrap_or("")
            .contains("virtual view"));

        let (st_b, body_b) = call_json(
            &router,
            Method::POST,
            "/v1/views/v_helper/backfill",
            json!({}),
        )
        .await;
        assert_eq!(st_b, StatusCode::BAD_REQUEST, "{body_b}");

        let (st_m, body_m) = call_json(
            &router,
            Method::POST,
            "/v1/query",
            json!({"sql": "SELECT * FROM v_helper"}),
        )
        .await;
        assert_eq!(st_m, StatusCode::BAD_REQUEST, "{body_m}");

        // CTE name collision with virtual view fails closed.
        let (st_c, body_c) = call_json(
            &router,
            Method::POST,
            "/v1/views",
            json!({
                "view_id": "v_collide",
                "input_relation_id": "v_helper",
                "input_relation_version": "v1",
                "sql": "WITH v_helper AS (SELECT device_id FROM solar_raw) SELECT device_id FROM v_helper",
                "materialization_mode": "materialized"
            }),
        )
        .await;
        assert_eq!(st_c, StatusCode::BAD_REQUEST, "{body_c}");
    }

    #[tokio::test]
    async fn materialized_filter_view_propagates_event_time_and_closes_downstream_tumble() {
        const SEC: i64 = 1_000_000_000;
        let (state, router, _store, _meta) = setup_app("passthrough-wm").await;
        for (vid, inp, sql) in [
            (
                "m_clean",
                "solar_raw",
                "SELECT device_id, timestamp_ns, power FROM solar_raw WHERE power >= 0",
            ),
            (
                "m_5m",
                "m_clean",
                "SELECT device_id, window_start, window_end, SUM(power) AS total_p, COUNT(*) AS cnt FROM TUMBLE(m_clean, timestamp_ns, INTERVAL '300 seconds') GROUP BY device_id, window_start, window_end",
            ),
        ] {
            let (st, body) = call_json(
                &router,
                Method::POST,
                "/v1/views",
                json!({
                    "view_id": vid,
                    "input_relation_id": inp,
                    "input_relation_version": "v1",
                    "sql": sql,
                    "response_formats": ["json"]
                }),
            )
            .await;
            assert!(
                st == StatusCode::OK || st == StatusCode::CREATED,
                "{vid}: {st} {body}"
            );
        }
        let clean_active = view_dependencies::read_active_from_meta(&state, "m_clean")
            .await
            .unwrap();
        assert_eq!(
            clean_active.runtime.as_ref().unwrap().published_relations[0]
                .event_time_column_id
                .as_deref(),
            Some("timestamp_ns"),
            "m_clean should propagate event_time_column_id"
        );
        let (st_i, body_i) = call_json(
            &router,
            Method::POST,
            "/v1/relations/solar_raw/ingest",
            json!({
                "relation_id": "solar_raw",
                "relation_version": "v1",
                "stream_id": "solar_raw-s0",
                "partition_id": 0,
                "start_offset_inclusive": 0,
                "event_time_watermark": {
                    "event_time_column_id": "timestamp_ns",
                    "max_observed_event_time_ns": 600 * SEC,
                    "watermark_ns": 600 * SEC
                },
                "rows": [
                    {"device_id": "d1", "timestamp_ns": 10 * SEC, "power": 12},
                    {"device_id": "d1", "timestamp_ns": 60 * SEC, "power": 8},
                    {"device_id": "d1", "timestamp_ns": 120 * SEC, "power": -1}
                ]
            }),
        )
        .await;
        assert!(
            st_i == StatusCode::OK || st_i == StatusCode::CREATED,
            "{body_i}"
        );
        let rows = query_all(&router, "m_5m").await;
        assert_eq!(rows.len(), 1, "expected closed 5m window row: {rows:?}");
        assert_eq!(rows[0]["device_id"], "d1");
        assert!((rows[0]["total_p"].as_f64().unwrap() - 20.0).abs() < 1e-6);
        assert_eq!(rows[0]["cnt"], 2);
    }
}
