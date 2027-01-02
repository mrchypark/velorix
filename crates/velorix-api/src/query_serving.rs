use super::query_response::{QueryBatchResponse, QueryResponseFormat};
use super::*;
use axum::http::HeaderMap;
use velorix_runtime::runtime_contract::{
    acquire_query_permit, extract_sql_referenced_tables,
    query_multi_table_record_batches_with_bindings_and_policy_and_permit,
    query_record_batches_table_with_bindings_and_policy_and_permit,
    validate_record_batch_table_query_with_bindings_and_policy, QueryExecutionPermit,
};

struct QueryHandlerTimer(std::time::Instant);

impl QueryHandlerTimer {
    fn start() -> Self {
        Self(std::time::Instant::now())
    }
}

impl Drop for QueryHandlerTimer {
    fn drop(&mut self) {
        view_dependencies::demand_stage("query_handler_total", self.0.elapsed(), 0, 0, 0);
    }
}

struct DemandStageTimer {
    stage: &'static str,
    started: std::time::Instant,
}

impl DemandStageTimer {
    fn start(stage: &'static str) -> Self {
        Self {
            stage,
            started: std::time::Instant::now(),
        }
    }
}

impl Drop for DemandStageTimer {
    fn drop(&mut self) {
        view_dependencies::demand_stage(self.stage, self.started.elapsed(), 0, 0, 0);
    }
}

#[cfg(test)]
#[path = "query_admission_tests.rs"]
mod admission_tests;

#[path = "demand_pagination.rs"]
mod demand_pagination;

#[path = "demand_query_scope.rs"]
mod demand_query_scope;

pub(super) const DEFAULT_TENANT_ID: &str = "default";

fn uses_demand_query(epoch: Option<u64>, token: Option<&str>) -> bool {
    token.map_or(epoch.is_none(), demand_pagination::is_continuation)
}

// Route EXPLAIN before demand work, including comments, empty statements and
// multi-statement attempts. The runtime's statement validator, not this routing
// check, decides whether the entire SQL string is one read-only EXPLAIN.
fn routes_to_explain(sql: &str, policy: QueryPolicy) -> Result<bool, ApiError> {
    use sqlparser::dialect::GenericDialect;
    use sqlparser::tokenizer::{Token, Tokenizer};

    if !sql
        .as_bytes()
        .windows(7)
        .any(|w| w.eq_ignore_ascii_case(b"explain"))
    {
        return Ok(false);
    }
    if policy.max_sql_bytes.is_some_and(|max| sql.len() > max) {
        return Err(ApiError::bad_request("SQL text exceeds query policy"));
    }
    let mut start = true;
    for token in Tokenizer::new(&GenericDialect {}, sql)
        .tokenize()
        .map_err(ApiError::bad_request)?
    {
        match token {
            Token::Whitespace(_) => continue,
            Token::SemiColon => start = true,
            Token::Word(word)
                if start
                    && word.quote_style.is_none()
                    && word.value.eq_ignore_ascii_case("explain") =>
            {
                return Ok(true);
            }
            _ => start = false,
        }
    }
    Ok(false)
}

fn bind_view_query_template(
    template: &str,
    output: &str,
    api: &MaterializedViewApiMetadata,
    parameters: &BTreeMap<String, Value>,
    policy: QueryPolicy,
) -> Result<BoundViewSql, ApiError> {
    let bound = render_view_sql_template(
        &normalize_view_query_sql(template, output),
        &api.request,
        parameters,
    )?;
    // Only direct SQL can enter the published-only EXPLAIN path. Check before
    // demand scoping can wrap the selector in a WITH clause.
    if routes_to_explain(&bound.sql, policy)? {
        return Err(ApiError::bad_request(
            "EXPLAIN is not supported in view SQL templates",
        ));
    }
    Ok(bound)
}

async fn validate_explicit_materialization(
    _state: &ApiState,
    _active: &ActiveMaterializedView,
    request: &QueryViewRequest,
    explicit: bool,
    _snapshot: Option<&ActiveViewReadSnapshot>,
) -> Result<(), ApiError> {
    if !explicit {
        return Ok(());
    }
    if request.epoch.is_some() || request.page_token.is_some() {
        return Err(ApiError::bad_request(
            "explicit materialization cannot be combined with an epoch or page token; continue the pinned result without materialization controls",
        ));
    }
    Ok(())
}

pub(super) async fn create_query_policy(
    State(state): State<ApiState>,
    Json(request): Json<CreateQueryPolicyRequest>,
) -> Result<(StatusCode, Json<QueryPolicyResponse>), ApiError> {
    let record = state
        .query_policy_catalog()?
        .create_for_production_table_scan(
            DEFAULT_TENANT_ID,
            &request.query_policy_id,
            request.policy,
        )
        .await
        .map_err(query_policy_catalog_error_to_api)?;
    Ok((
        StatusCode::CREATED,
        Json(query_policy_response(record, Some("created"))),
    ))
}

pub(super) async fn get_query_policy(
    State(state): State<ApiState>,
    AxumPath(query_policy_id): AxumPath<String>,
) -> Result<Json<QueryPolicyResponse>, ApiError> {
    let record = state
        .query_policy_catalog()?
        .get_for_production_table_scan(DEFAULT_TENANT_ID, &query_policy_id)
        .await
        .map_err(query_policy_catalog_error_to_api)?;
    Ok(Json(query_policy_response(record, None)))
}

pub(super) fn query_policy_response(
    record: QueryPolicyCatalogRecord,
    outcome: Option<&str>,
) -> QueryPolicyResponse {
    QueryPolicyResponse {
        tenant_id: record.tenant_id,
        query_policy_id: record.query_policy_id,
        policy: record.policy,
        outcome: outcome.map(ToString::to_string),
    }
}

struct ViewQueryInvocation {
    view_id: String,
    output_id: Option<String>,
    request: QueryViewRequest,
    demand: demand_materialization::DemandRequest,
    explicit_materialization: bool,
    format: QueryResponseFormat,
    validate_param_sources: bool,
    allow_certified_page_token: bool,
    apply_api_response_schema: bool,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub(super) struct OwnerResidentQueryRpcRequest {
    #[serde(default)]
    pub(super) output_id: Option<String>,
    pub(super) query: QueryViewRequest,
    #[serde(default)]
    pub(super) scope_sql: Option<String>,
    pub(super) hop_count: u8,
}

pub(super) async fn owner_resident_query_rpc(
    State(state): State<ApiState>,
    AxumPath(view_id): AxumPath<String>,
    headers: HeaderMap,
    Json(request): Json<OwnerResidentQueryRpcRequest>,
) -> Result<Response, ApiError> {
    if request.hop_count != 1 {
        return Err(ApiError::bad_request(
            "invalid owner resident query hop count",
        ));
    }
    let format = QueryResponseFormat::negotiate(&headers)?;
    let demand = demand_materialization::DemandRequest {
        scope: request
            .scope_sql
            .map(|predicate| demand_materialization::DemandScope { predicate }),
        budget: demand_materialization::DemandBudget::default(),
    };
    Box::pin(execute_view_query_with_proxy(
        state,
        ViewQueryInvocation {
            view_id,
            output_id: request.output_id,
            request: request.query,
            demand,
            explicit_materialization: false,
            format,
            validate_param_sources: false,
            allow_certified_page_token: true,
            apply_api_response_schema: false,
        },
        false,
    ))
    .await
}

#[allow(clippy::too_many_arguments)]
async fn proxy_resident_query_to_owner(
    state: &ApiState,
    endpoint: &str,
    view_id: &str,
    output_id: Option<&str>,
    query: &QueryViewRequest,
    scope_sql: Option<&str>,
    format: QueryResponseFormat,
    timeout_ms: u64,
    is_continuation: bool,
) -> Result<Response, ApiError> {
    let origin = owner_routing::validate_owner_endpoint(endpoint)?;
    let mut url = reqwest::Url::parse(&origin).map_err(ApiError::bad_request)?;
    url.path_segments_mut()
        .map_err(|_| ApiError::internal("owner endpoint cannot be a base URL"))?
        .clear()
        .push("internal")
        .push("v1")
        .push("views")
        .push(view_id)
        .push("resident-query");
    let payload = OwnerResidentQueryRpcRequest {
        output_id: output_id.map(str::to_owned),
        query: query.clone(),
        scope_sql: scope_sql.map(str::to_owned),
        hop_count: 1,
    };
    let accept = match format {
        QueryResponseFormat::Arrow => query_response::ARROW_STREAM,
        QueryResponseFormat::Json => "application/json",
    };
    let mut call = state
        .fast_connect_http_client
        .post(url)
        .header(header::ACCEPT, accept)
        .timeout(std::time::Duration::from_millis(timeout_ms.max(1)))
        .json(&payload);
    if let Some(token) = &state.api_bearer_token {
        call = call.bearer_auth(token.as_ref());
    }
    let response = match call.send().await {
        Ok(resp) => resp,
        Err(error) => {
            if is_continuation {
                return Err(ApiError::bad_request(
                    "invalid or expired certified demand continuation",
                ));
            }
            return Err(ApiError::service_unavailable(format!(
                "owner resident query RPC failed: {error}"
            )));
        }
    };
    let status = response.status();
    let content_type = response.headers().get(header::CONTENT_TYPE).cloned();
    let passthrough_headers: Vec<(header::HeaderName, header::HeaderValue)> = response
        .headers()
        .iter()
        .filter(|(name, _)| name.as_str().starts_with("x-velorix-"))
        .map(|(name, val)| (name.clone(), val.clone()))
        .collect();
    let body = response.bytes().await.map_err(|error| {
        ApiError::service_unavailable(format!(
            "owner resident query response read failed: {error}"
        ))
    })?;
    let mut builder = Response::builder().status(status);
    if let Some(ct) = content_type {
        builder = builder.header(header::CONTENT_TYPE, ct);
    }
    for (name, val) in passthrough_headers {
        builder = builder.header(name, val);
    }
    builder
        .body(axum::body::Body::from(body))
        .map_err(ApiError::internal)
}

async fn execute_view_query(
    state: ApiState,
    invocation: ViewQueryInvocation,
) -> Result<Response, ApiError> {
    execute_view_query_with_proxy(state, invocation, true).await
}

async fn execute_view_query_with_proxy(
    state: ApiState,
    invocation: ViewQueryInvocation,
    allow_remote_resident_proxy: bool,
) -> Result<Response, ApiError> {
    let ViewQueryInvocation {
        view_id,
        output_id,
        request,
        demand,
        explicit_materialization,
        format,
        validate_param_sources,
        allow_certified_page_token,
        apply_api_response_schema,
    } = invocation;
    let pre_read_gen = state
        .materialized_read_cache
        .as_ref()
        .and_then(|cache| cache.current_watch_generation());
    let (active, registry_snapshot) = ActiveViewReadSnapshot::load_one(&state, &view_id).await?;
    virtual_views::ensure_not_virtual_for_execution(&active)?;
    validate_explicit_materialization(
        &state,
        &active,
        &request,
        explicit_materialization,
        Some(&registry_snapshot),
    )
    .await?;
    if validate_param_sources {
        validate_direct_view_query_parameter_sources(&active, &request.parameters)?;
    }
    if let Some(out_id) = output_id.as_deref() {
        resolve_view_query_output_id(&active, Some(out_id))?;
    }
    let query_policy_started = std::time::Instant::now();
    let mut query_policy =
        query_policy_for_view_api(&state, &active.api.clone().unwrap_or_default()).await?;
    view_dependencies::demand_stage("query_policy", query_policy_started.elapsed(), 0, 0, 0);
    let permit_started = std::time::Instant::now();
    let permit = acquire_query_permit(query_policy.policy, query_policy.limiter.as_ref())
        .map_err(ApiError::bad_request)?;
    view_dependencies::demand_stage("query_permit", permit_started.elapsed(), 0, 0, 0);
    if query_policy
        .policy
        .max_object_requests
        .is_some_and(|max| max < 2)
    {
        return Err(ApiError::bad_request(
            "native SQL read exceeds descriptor/manifest request budget",
        ));
    }
    // Even a watch-current response must pass the active view's admission.
    let warm_key = (pre_read_gen.is_some()
        && request.sql.is_none()
        && request.epoch.is_none()
        && request.page_token.is_none()
        && !explicit_materialization
        && request.parameters.is_empty())
    .then(|| materialized_read_cache::WarmResponseKey {
        view_id: view_id.clone(),
        output_id: output_id.clone(),
        query_policy_id: active
            .api
            .as_ref()
            .and_then(|api| api.query_policy_id.clone()),
        page_token: request.page_token.clone(),
        max_rows: request.max_rows,
        format: format.cache_tag(),
    });
    if let (Some(cache), Some(key)) = (state.materialized_read_cache.as_ref(), warm_key.as_ref()) {
        let deadline = query_execution_deadline(query_policy.policy);
        let hit =
            with_query_deadline(deadline, async { Ok(cache.get_warm_response(key).await) }).await?;
        // A miss (including a generation change) also spent execution time.
        remaining_query_execution_policy(query_policy.policy, deadline)?;
        query_policy.warm_deadline = deadline;
        if let Some((meta, body)) =
            hit.filter(|(meta, _)| Some(meta.watch_generation) == pre_read_gen)
        {
            return query_response::build_http_response(
                meta.content_type,
                meta.logical_epoch.unwrap_or(0),
                meta.next_page_token,
                body,
            );
        }
    }
    if let Some(sql) = request.sql.as_deref() {
        if routes_to_explain(sql, query_policy.policy)? {
            if explicit_materialization
                || request.page_token.is_some()
                || request.max_rows.is_some()
                || !request.parameters.is_empty()
            {
                return Err(ApiError::bad_request(
                    "EXPLAIN does not accept materialization, pagination or parameters",
                ));
            }
            let output = resolve_view_query_output_id(&active, output_id.as_deref())?;
            let tables = extract_sql_referenced_tables(sql, query_policy.policy)
                .map_err(ApiError::bad_request)?;
            if !matches!(tables.as_slice(), [name] if name.eq_ignore_ascii_case(&output)) {
                return Err(ApiError::bad_request(
                    "EXPLAIN must query only the requested materialized output",
                ));
            }
            let policy = query_policy.policy;
            let deadline = query_execution_deadline(policy);
            let (batches, epoch) = with_query_deadline(deadline, async {
                let page = published_explain_page(
                    &state,
                    &active,
                    &registry_snapshot,
                    &output,
                    &request,
                    remaining_query_execution_policy(policy, deadline)?,
                )
                .await?;
                let batches = query_record_batches_table_with_bindings_and_policy_and_permit(
                    &output,
                    page.batches,
                    sql,
                    &[],
                    remaining_query_execution_policy(policy, deadline)?,
                    &permit,
                )
                .await
                .map_err(ApiError::bad_request)?;
                Ok((batches, page.logical_epoch))
            })
            .await?;
            return sql_query_response(batches, epoch, policy, permit, format);
        }
    }
    if (explicit_materialization
        || ingest_epoch::is_demand_managed_view_with_snapshot(
            &state,
            &active,
            Some(&registry_snapshot),
        )
        .await?)
        && uses_demand_query(request.epoch, request.page_token.as_deref())
    {
        return Box::pin(query_physical_demand(
            state,
            active,
            request,
            demand,
            format,
            output_id,
            registry_snapshot,
            warm_key,
            pre_read_gen,
            query_policy,
            permit,
            allow_remote_resident_proxy,
        ))
        .await;
    }
    if allow_certified_page_token && output_id.is_none() && request.page_token.is_some() {
        if let Some(identity) = active_standing_runtime_identity(&active) {
            let checkpoint =
                checkpoint_publication::read_latest_standing_runtime_checkpoint_header(
                    &state,
                    identity,
                    &active.spec.view_id,
                )
                .await?;
            if let Some(record) = checkpoint.filter(|record| {
                record
                    .demand_materialization
                    .as_ref()
                    .is_some_and(|progress| progress.full_complete)
            }) {
                let response = Box::pin(query_active_view_output_batches_certified(
                    state.clone(),
                    active,
                    None,
                    request.sql,
                    request.parameters,
                    QueryReadAuthority {
                        page: SnapshotPageRequest {
                            committed_epoch: request.epoch,
                            page_token: request.page_token,
                            max_rows: request.max_rows,
                        },
                        certified_epoch: Some(record.checkpoint.logical_epoch),
                        admitted: Some((query_policy, permit)),
                    },
                    apply_api_response_schema,
                ))
                .await?;
                return finish_http_with_warm_cache(
                    &state,
                    warm_key,
                    pre_read_gen,
                    response,
                    format,
                );
            }
        }
    }
    let response = Box::pin(query_active_view_output_batches_certified(
        state.clone(),
        active,
        output_id,
        request.sql,
        request.parameters,
        QueryReadAuthority {
            page: SnapshotPageRequest {
                committed_epoch: request.epoch,
                page_token: request.page_token,
                max_rows: request.max_rows,
            },
            certified_epoch: None,
            admitted: Some((query_policy, permit)),
        },
        apply_api_response_schema,
    ))
    .await?;
    finish_http_with_warm_cache(&state, warm_key, pre_read_gen, response, format)
}

pub(super) async fn query_view_rows_get(
    State(state): State<ApiState>,
    AxumPath(view_id): AxumPath<String>,
    Query(mut query): Query<BTreeMap<String, String>>,
    headers: HeaderMap,
) -> Result<Response, ApiError> {
    let _handler_timer = QueryHandlerTimer::start();
    let format = QueryResponseFormat::negotiate(&headers)?;
    let page_request = extract_snapshot_page_request(&mut query)?;
    let request_sql = query.remove("sql").filter(|value| !value.trim().is_empty());
    let parameters = query
        .into_iter()
        .map(|(name, value)| (name, Value::String(value)))
        .collect();
    Box::pin(execute_view_query(
        state,
        ViewQueryInvocation {
            view_id,
            output_id: None,
            request: QueryViewRequest {
                sql: request_sql,
                parameters,
                epoch: page_request.committed_epoch,
                page_token: page_request.page_token,
                max_rows: page_request.max_rows,
            },
            demand: demand_materialization::DemandRequest::default(),
            explicit_materialization: false,
            format,
            validate_param_sources: true,
            allow_certified_page_token: false,
            apply_api_response_schema: true,
        },
    ))
    .await
}

pub(super) async fn query_view_output_rows_get(
    State(state): State<ApiState>,
    AxumPath((view_id, output_id)): AxumPath<(String, String)>,
    Query(mut query): Query<BTreeMap<String, String>>,
    headers: HeaderMap,
) -> Result<Response, ApiError> {
    let _handler_timer = QueryHandlerTimer::start();
    let format = QueryResponseFormat::negotiate(&headers)?;
    let page_request = extract_snapshot_page_request(&mut query)?;
    let request_sql = query.remove("sql").filter(|value| !value.trim().is_empty());
    let parameters = query
        .into_iter()
        .map(|(name, value)| (name, Value::String(value)))
        .collect();
    Box::pin(execute_view_query(
        state,
        ViewQueryInvocation {
            view_id,
            output_id: Some(output_id),
            request: QueryViewRequest {
                sql: request_sql,
                parameters,
                epoch: page_request.committed_epoch,
                page_token: page_request.page_token,
                max_rows: page_request.max_rows,
            },
            demand: demand_materialization::DemandRequest::default(),
            explicit_materialization: false,
            format,
            validate_param_sources: false,
            allow_certified_page_token: false,
            apply_api_response_schema: false,
        },
    ))
    .await
}

pub(super) fn extract_snapshot_page_request(
    query: &mut BTreeMap<String, String>,
) -> Result<SnapshotPageRequest, ApiError> {
    let committed_epoch = match query.remove("epoch") {
        Some(value) if value.trim().is_empty() => None,
        Some(value) => Some(value.parse::<u64>().map_err(|_| {
            ApiError::bad_request("pagination parameter `epoch` must be a non-negative integer")
        })?),
        None => None,
    };
    let page_token = query.remove("page_token").filter(|value| !value.is_empty());
    let max_rows = match query.remove("max_rows") {
        Some(value) if value.trim().is_empty() => None,
        Some(value) => {
            let parsed = value.parse::<usize>().map_err(|_| {
                ApiError::bad_request("pagination parameter `max_rows` must be a positive integer")
            })?;
            if parsed == 0 {
                return Err(ApiError::bad_request(
                    "pagination parameter `max_rows` must be a positive integer",
                ));
            }
            Some(parsed)
        }
        None => None,
    };
    Ok(SnapshotPageRequest {
        committed_epoch,
        page_token,
        max_rows,
    })
}

pub(super) async fn query_view_api_get(
    State(state): State<ApiState>,
    AxumPath(api_path): AxumPath<String>,
    Query(mut query): Query<BTreeMap<String, String>>,
    headers: HeaderMap,
) -> Result<Response, ApiError> {
    let _handler_timer = QueryHandlerTimer::start();
    let format = QueryResponseFormat::negotiate(&headers)?;
    let page_request = extract_snapshot_page_request(&mut query)?;
    let (active, mut parameters, registry_snapshot) =
        read_active_view_by_api_path(&state, &api_path).await?;
    let api = active.api.clone().unwrap_or_default();
    for (name, raw_value) in query {
        let value = request_query_value_for_api_field(&api, &name, raw_value.as_str())?;
        if api
            .request
            .iter()
            .any(|field| field.field_name == name && field.field_in == "path")
        {
            return Err(ApiError::bad_request(format!(
                "parameter `{name}` must be supplied by the API path"
            )));
        }
        if let Some(existing) = parameters.insert(name.clone(), value.clone()) {
            if existing != value {
                return Err(ApiError::bad_request(format!(
                    "parameter `{name}` is provided by both path and query with different values"
                )));
            }
        }
    }
    let query_policy = query_policy_for_view_api(&state, &api).await?;
    let permit = acquire_query_permit(query_policy.policy, query_policy.limiter.as_ref())
        .map_err(ApiError::bad_request)?;
    if query_policy
        .policy
        .max_object_requests
        .is_some_and(|max| max < 2)
    {
        return Err(ApiError::bad_request(
            "native SQL read exceeds descriptor/manifest request budget",
        ));
    }
    if ingest_epoch::is_demand_managed_view_with_snapshot(&state, &active, Some(&registry_snapshot))
        .await?
        && uses_demand_query(
            page_request.committed_epoch,
            page_request.page_token.as_deref(),
        )
    {
        return query_physical_demand(
            state,
            active,
            QueryViewRequest {
                sql: None,
                parameters,
                epoch: page_request.committed_epoch,
                page_token: page_request.page_token,
                max_rows: page_request.max_rows,
            },
            demand_materialization::DemandRequest::default(),
            format,
            api.output_relation_id.clone(),
            registry_snapshot,
            None,
            None,
            query_policy,
            permit,
            true,
        )
        .await;
    }
    query_active_view_output_batches_certified(
        state,
        active,
        api.output_relation_id.clone(),
        None,
        parameters,
        QueryReadAuthority {
            page: page_request,
            certified_epoch: None,
            admitted: Some((query_policy, permit)),
        },
        true,
    )
    .await?
    .into_http(format)
}

pub(super) fn request_query_value_for_api_field(
    api: &MaterializedViewApiMetadata,
    name: &str,
    raw_value: &str,
) -> Result<Value, ApiError> {
    let Some(field) = api
        .request
        .iter()
        .find(|field| field.field_name == name && field.field_in == "query")
    else {
        return Ok(Value::String(raw_value.to_string()));
    };
    if field.r#type != "array" {
        return Ok(Value::String(raw_value.to_string()));
    }
    let value = serde_json::from_str::<Value>(raw_value).map_err(|error| {
        ApiError::bad_request(format!(
            "query parameter `{name}` with type `array` must be a JSON array: {error}"
        ))
    })?;
    if !value.is_array() {
        return Err(ApiError::bad_request(format!(
            "query parameter `{name}` with type `array` must be a JSON array"
        )));
    }
    Ok(value)
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct MultiViewQueryRequest {
    sql: String,
    #[serde(default)]
    parameters: BTreeMap<String, Value>,
    #[serde(default)]
    query_policy_id: Option<String>,
}

// Pin a complete publication. In particular, never run demand materialization
// to manufacture an input for the planner, even when no epoch was requested.
async fn published_explain_page(
    state: &ApiState,
    active: &ActiveMaterializedView,
    snapshot: &ActiveViewReadSnapshot,
    output: &str,
    request: &QueryViewRequest,
    policy: QueryPolicy,
) -> Result<MaterializedViewPage, ApiError> {
    if active.lifecycle.admission_status != MaterializedViewAdmissionStatus::Admitted {
        return Err(ApiError::service_unavailable("view is not admitted"));
    }
    let identity = active_standing_runtime_identity(active)
        .ok_or_else(|| materialization_lag_error(active))?;
    let record = checkpoint_publication::read_latest_standing_runtime_checkpoint_header(
        state,
        identity,
        &active.spec.view_id,
    )
    .await?
    .ok_or_else(|| materialization_lag_error(active))?;
    let epoch = record.checkpoint.logical_epoch;
    if request.epoch.is_some_and(|requested| requested != epoch) {
        return Err(ApiError::conflict("EXPLAIN requires the published epoch"));
    }
    let page = if let Some(progress) = &record.demand_materialization {
        if !progress.full_complete {
            return Err(materialization_lag_error(active));
        }
        let prepared = demand_pagination::prepare_page(
            state,
            active,
            output,
            request,
            None,
            Some(record),
            (policy, snapshot),
        )
        .await?;
        demand_pagination::read_output_record(
            state,
            active,
            &prepared.record,
            output,
            None,
            None,
            policy,
        )
        .await?
        .0
    } else {
        let ready = ensure_view_query_ready(state, active.clone()).await?;
        ensure_view_execution_allowed(&ready)?;
        standing_runtime_page(
            state,
            &ready,
            output,
            SnapshotPageRequest {
                committed_epoch: Some(epoch),
                ..Default::default()
            },
            policy,
        )
        .await?
    };
    validate_standing_runtime_full_snapshot_page(active, output, &page, Some(epoch))?;
    Ok(page)
}

/// Executes arbitrary read-only analytical SQL across one or more admitted
/// materialized views via DataFusion without ever scanning raw source relations.
pub(super) async fn query_multi_view_post(
    State(state): State<ApiState>,
    headers: HeaderMap,
    Json(request): Json<MultiViewQueryRequest>,
) -> Result<Response, ApiError> {
    let _handler_timer = QueryHandlerTimer::start();
    let format = QueryResponseFormat::negotiate(&headers)?;
    let query_policy = query_policy_for_view_api(
        &state,
        &MaterializedViewApiMetadata {
            query_policy_id: request.query_policy_id.clone(),
            ..Default::default()
        },
    )
    .await?;
    let permit = acquire_query_permit(query_policy.policy, query_policy.limiter.as_ref())
        .map_err(ApiError::bad_request)?;
    let explain = routes_to_explain(&request.sql, query_policy.policy)?;
    if explain && !request.parameters.is_empty() {
        return Err(ApiError::bad_request("EXPLAIN does not accept parameters"));
    }
    let bound = render_caller_sql_as_parameterized_bound_sql(&request.sql, &request.parameters)?;
    // All published inputs and the planner share one budget. Ordinary queries
    // retain their existing demand-materialization timeout semantics.
    let deadline = if explain {
        query_execution_deadline(query_policy.policy)
    } else {
        None
    };
    with_query_deadline(
        deadline,
        execute_multi_view_query(
            state,
            format,
            query_policy,
            permit,
            bound,
            explain,
            deadline,
        ),
    )
    .await
}

// Local demand may already hold the immutable record. Remote outcomes carry
// only its epoch: a later head cannot stand in for the completed checkpoint.
async fn pin_completed_demand_checkpoint(
    state: &ApiState,
    active: &ActiveMaterializedView,
    outcome: &demand_materialization::DemandOutcome,
) -> Result<StandingRuntimeCheckpointRecord, ApiError> {
    let record = if let Some(record) = &outcome.checkpoint_record {
        record.as_ref().clone()
    } else {
        let identity = active_standing_runtime_identity(active)
            .ok_or_else(|| ApiError::bad_request("demand runtime identity unavailable"))?;
        let _timer = DemandStageTimer::start("checkpoint_pin");
        checkpoint_publication::read_latest_standing_runtime_checkpoint_header(
            state,
            identity,
            &active.spec.view_id,
        )
        .await?
        .ok_or_else(|| ApiError::conflict("completed demand checkpoint unavailable"))?
    };
    if outcome.checkpoint_epoch != Some(record.checkpoint.logical_epoch) {
        return Err(ApiError::conflict(
            "demand checkpoint changed before query pinning",
        ));
    }
    Ok(record)
}

// Epochs are local to a view. Compare the physical roots of the exact
// checkpoints being read, including roots reached through published inputs.
// A proven source-free view contributes an empty map, not a missing proof.
fn check_multi_demand_cut(
    roots: &mut BTreeMap<String, String>,
    progress: &demand_materialization::DemandCheckpoint,
    outcome: demand_materialization::DemandOutcome,
) -> Result<Option<Response>, ApiError> {
    if progress.full_complete {
        let cuts = progress.root_cuts.as_ref().ok_or_else(|| {
            ApiError::conflict("completed demand checkpoint lacks sealed source cuts")
        })?;
        if cuts
            .iter()
            .all(|(root, cut)| roots.get(root).is_none_or(|prior| prior == cut))
        {
            for (root, cut) in cuts {
                roots.entry(root.clone()).or_insert_with(|| cut.clone());
            }
            return Ok(None);
        }
    }
    // Multi-view SQL requests full inputs, never a narrow physical scope.
    // Retry the whole query rather than mixing cuts or serving a partial join.
    let pending = demand_materialization::DemandOutcome {
        checkpoint_epoch: None,
        status: "dependency_pending".into(),
        complete: false,
        remaining_rows: 1,
        dependency_mode: "full_closure".into(),
        checkpoint_record: None,
        ..outcome
    };
    Ok(Some(
        (
            StatusCode::ACCEPTED,
            Json(json!({"materialization": pending})),
        )
            .into_response(),
    ))
}

async fn execute_multi_view_query(
    state: ApiState,
    format: QueryResponseFormat,
    query_policy: ViewQueryPolicy,
    permit: QueryExecutionPermit,
    bound: BoundViewSql,
    explain: bool,
    deadline: Option<tokio::time::Instant>,
) -> Result<Response, ApiError> {
    let table_names = extract_sql_referenced_tables(&bound.sql, query_policy.policy)
        .map_err(ApiError::bad_request)?;
    if table_names.is_empty() {
        return Err(ApiError::bad_request(
            "POST /v1/query must reference at least one admitted materialized view",
        ));
    }

    let mut registered_tables = Vec::with_capacity(table_names.len());
    let mut demand_roots = BTreeMap::new();
    let mut max_epoch = 0u64;
    for view_name in &table_names {
        let (active, registry_snapshot) = ActiveViewReadSnapshot::load_one(&state, view_name)
            .await
            .map_err(|err| {
                if err.status == StatusCode::NOT_FOUND
                    || (err.status == StatusCode::BAD_REQUEST
                        && err.message.contains("active view")
                        && err.message.contains("not found"))
                {
                    ApiError::bad_request(format!(
                        "table `{view_name}` is not an admitted materialized view"
                    ))
                } else {
                    err
                }
            })?;
        virtual_views::ensure_not_virtual_for_execution(&active)?;
        if active.lifecycle.admission_status != MaterializedViewAdmissionStatus::Admitted {
            return Err(ApiError::service_unavailable(format!(
                "materialized view `{view_name}` is not admitted"
            )));
        }
        let output_id = resolve_view_query_output_id(&active, None)?;
        if explain {
            let page = published_explain_page(
                &state,
                &active,
                &registry_snapshot,
                &output_id,
                &QueryViewRequest {
                    sql: Some(bound.sql.clone()),
                    parameters: BTreeMap::new(),
                    epoch: None,
                    page_token: None,
                    max_rows: None,
                },
                remaining_query_execution_policy(query_policy.policy, deadline)?,
            )
            .await?;
            max_epoch = max_epoch.max(page.logical_epoch);
            registered_tables.push((view_name.clone(), page.batches));
            continue;
        }
        let is_demand = ingest_epoch::is_demand_managed_view_with_snapshot(
            &state,
            &active,
            Some(&registry_snapshot),
        )
        .await?;
        let (active, page, pinned_epoch) = if is_demand {
            let outcome = demand_materialization::materialize_demand_with_snapshot(
                &state,
                &active,
                &demand_materialization::DemandRequest::default(),
                demand_materialization::DemandOrder::Forward,
                true,
                Some(registry_snapshot.clone()),
            )
            .await?;
            if !outcome.complete {
                return Ok((
                    StatusCode::ACCEPTED,
                    Json(serde_json::json!({"materialization": outcome})),
                )
                    .into_response());
            }
            let record = pin_completed_demand_checkpoint(&state, &active, &outcome).await?;
            let prepared = demand_pagination::prepare_page(
                &state,
                &active,
                &output_id,
                &QueryViewRequest {
                    sql: Some(bound.sql.clone()),
                    parameters: BTreeMap::new(),
                    epoch: None,
                    page_token: None,
                    max_rows: None,
                },
                None,
                Some(record),
                (query_policy.policy, &registry_snapshot),
            )
            .await?;
            if table_names.len() > 1 {
                let progress = prepared
                    .record
                    .demand_materialization
                    .as_ref()
                    .ok_or_else(|| ApiError::conflict("pinned demand evidence missing"))?;
                let pending = check_multi_demand_cut(&mut demand_roots, progress, outcome)?;
                if let Some(pending) = pending {
                    return Ok(pending);
                }
            }
            let (page, _) = demand_pagination::read_output_record(
                &state,
                &active,
                &prepared.record,
                &output_id,
                None,
                None,
                query_policy.policy,
            )
            .await?;
            (active, page, Some(prepared.record.checkpoint.logical_epoch))
        } else {
            let active = ensure_view_query_ready(&state, active).await?;
            ensure_view_execution_allowed(&active)?;
            let page = standing_runtime_page(
                &state,
                &active,
                &output_id,
                SnapshotPageRequest::default(),
                query_policy.policy,
            )
            .await?;
            (active, page, None)
        };
        validate_standing_runtime_full_snapshot_page(&active, &output_id, &page, pinned_epoch)?;
        max_epoch = max_epoch.max(page.logical_epoch);
        registered_tables.push((view_name.clone(), page.batches));
    }

    let batches = query_multi_table_record_batches_with_bindings_and_policy_and_permit(
        registered_tables,
        &bound.sql,
        &bound.bind_values,
        remaining_query_execution_policy(query_policy.policy, deadline)?,
        &permit,
    )
    .await
    .map_err(ApiError::bad_request)?;
    sql_query_response(batches, max_epoch, query_policy.policy, permit, format)
}

fn sql_query_response(
    batches: Vec<RecordBatch>,
    logical_epoch: u64,
    policy: QueryPolicy,
    permit: QueryExecutionPermit,
    format: QueryResponseFormat,
) -> Result<Response, ApiError> {
    let schema = batches
        .first()
        .map(RecordBatch::schema)
        .ok_or_else(|| ApiError::internal("query returned no typed result schema"))?;
    ViewQueryBatches {
        response: QueryBatchResponse {
            schema,
            batches,
            logical_epoch,
            next_page_token: None,
        },
        policy,
        json_view_schema: None,
        response_schema: None,
        permit,
    }
    .into_http(format)
}

pub(super) async fn query_view_rows_post(
    State(state): State<ApiState>,
    AxumPath(view_id): AxumPath<String>,
    headers: HeaderMap,
    Json(body): Json<serde_json::Value>,
) -> Result<Response, ApiError> {
    let _handler_timer = QueryHandlerTimer::start();
    let explicit_materialization = body.get("materialization").is_some();
    let envelope: demand_materialization::DemandQueryRequest =
        serde_json::from_value(body).map_err(ApiError::bad_request)?;
    let format = QueryResponseFormat::negotiate(&headers)?;
    let validate_param_sources = envelope.query.sql.is_none();
    Box::pin(execute_view_query(
        state,
        ViewQueryInvocation {
            view_id,
            output_id: None,
            request: envelope.query,
            demand: envelope.materialization,
            explicit_materialization,
            format,
            validate_param_sources,
            allow_certified_page_token: true,
            apply_api_response_schema: true,
        },
    ))
    .await
}

#[allow(clippy::too_many_arguments)]
async fn query_physical_demand(
    state: ApiState,
    active: ActiveMaterializedView,
    request: QueryViewRequest,
    mut demand: demand_materialization::DemandRequest,
    format: QueryResponseFormat,
    requested_output_id: Option<String>,
    registry_snapshot: ActiveViewReadSnapshot,
    warm_key: Option<materialized_read_cache::WarmResponseKey>,
    pre_read_gen: Option<u64>,
    mut query_policy: ViewQueryPolicy,
    permit: QueryExecutionPermit,
    allow_remote_resident_proxy: bool,
) -> Result<Response, ApiError> {
    if active.lifecycle.admission_status != MaterializedViewAdmissionStatus::Admitted {
        return Err(ApiError::service_unavailable("view is not admitted"));
    }
    let output = resolve_view_query_output_id(&active, requested_output_id.as_deref())?;
    let schema = active
        .spec
        .output_relations
        .iter()
        .find(|schema| schema.relation_id == output)
        .ok_or_else(|| ApiError::bad_request("query output schema missing"))?;
    let api = active.api.clone().unwrap_or_default();
    let setup_started = std::time::Instant::now();
    let parameters = if request.sql.is_some() {
        request.parameters.clone()
    } else {
        resolve_request_parameters(&api.request, &request.parameters)?
    };
    // Validate and bind the selector before any durable materialization work.
    validate_standing_runtime_query_contract(
        &active.spec.view_id,
        request.sql.as_ref(),
        &api,
        &parameters,
        &SnapshotPageRequest::default(),
    )?;
    let (selector, binds) = if let Some(sql) = &request.sql {
        let bound = render_caller_sql_as_parameterized_bound_sql(sql, &parameters)?;
        (bound.sql, bound.bind_values)
    } else if let Some(template) = &api.sql_template {
        let bound =
            bind_view_query_template(template, &output, &api, &parameters, query_policy.policy)?;
        (bound.sql, bound.bind_values)
    } else {
        (
            format!("SELECT * FROM \"{}\"", output.replace('"', "\"\"")),
            Vec::new(),
        )
    };
    let continuation_token = request
        .page_token
        .as_deref()
        .filter(|token| demand_pagination::is_continuation(token));
    if let Some(token) = continuation_token {
        // A continuation request carries only the signed token. Replay the
        // scope certified with that token so the next page stays inside the
        // same certified result instead of re-inferring a different scope.
        let certified = demand_pagination::continuation_scope_sql(&state, token)?;
        if demand.scope.is_none() {
            demand.scope =
                certified.map(|predicate| demand_materialization::DemandScope { predicate });
        } else if demand.scope.as_ref().map(|scope| scope.predicate.as_str())
            != certified.as_deref()
        {
            return Err(ApiError::bad_request(
                "continuation scope does not match the certified demand scope",
            ));
        }
    } else if demand.scope.is_none() {
        demand.scope = demand_query_scope::infer_scope(
            &normalize_view_query_sql(&selector, &output),
            &binds,
            schema,
        )
        .map(|predicate| demand_materialization::DemandScope { predicate });
    }
    let page_predicate =
        demand_scope_page_predicate(demand.scope.as_ref(), &selector, &binds, schema);
    let source_pageable =
        request.sql.is_none() && api.sql_template.is_none() && demand.scope.is_none();
    let scoped_sql = match demand.scope.as_ref() {
        Some(scope) => format!(
            "WITH \"{}\" AS (SELECT * FROM \"{}\" WHERE ({})) {}",
            output.replace('"', "\"\""),
            output.replace('"', "\"\""),
            scope.predicate,
            selector
        ),
        None => selector,
    };
    let scoped_sql = normalize_view_query_sql(&scoped_sql, &output);
    view_dependencies::demand_stage("query_setup", setup_started.elapsed(), 0, 0, 0);
    let query_policy_hash = serde_json::to_vec(&query_policy.policy)
        .ok()
        .map(|bytes| stable_bytes_hash(&bytes));
    if !source_pageable {
        let validated_sql_key = state
            .materialized_read_cache
            .as_ref()
            .zip(query_policy_hash.as_ref())
            .map(|(_, policy_hash)| {
                let binds_hash = stable_bytes_hash(format!("{binds:?}").as_bytes());
                materialized_read_cache::ValidatedSqlCacheKey {
                    output: output.clone(),
                    schema_fingerprint: schema.schema_fingerprint.clone(),
                    scoped_sql: scoped_sql.clone(),
                    binds_hash,
                    query_policy_hash: policy_hash.clone(),
                }
            });
        let cached_valid = state
            .materialized_read_cache
            .as_ref()
            .zip(validated_sql_key.as_ref())
            .is_some_and(|(cache, key)| cache.contains_validated_sql(key));
        if !cached_valid {
            let sql_validation_started = std::time::Instant::now();
            validate_record_batch_table_query_with_bindings_and_policy(
                &output,
                active_output_arrow_schema(&active, schema)?,
                &scoped_sql,
                &binds,
                query_policy.policy,
            )
            .await
            .map_err(ApiError::bad_request)?;
            if let (Some(cache), Some(key)) =
                (state.materialized_read_cache.as_ref(), validated_sql_key)
            {
                cache.insert_validated_sql(key);
            }
            view_dependencies::demand_stage(
                "sql_validation",
                sql_validation_started.elapsed(),
                0,
                0,
                0,
            );
        }
    }
    let continuation = request
        .page_token
        .as_deref()
        .is_some_and(demand_pagination::is_continuation);
    if let Some(token) = request
        .page_token
        .as_deref()
        .filter(|token| demand_pagination::is_resident_continuation(token))
    {
        match demand_pagination::serve_resident_continuation(
            &state,
            &active,
            &output,
            schema,
            &request,
            demand.scope.as_ref().map(|scope| scope.predicate.as_str()),
            token,
            query_policy.policy,
        )? {
            demand_pagination::ResidentContinuationLookup::Local((
                result_schema,
                batches,
                logical_epoch,
                next_page_token,
            )) => {
                return ViewQueryBatches {
                    response: QueryBatchResponse {
                        schema: result_schema,
                        batches,
                        logical_epoch,
                        next_page_token,
                    },
                    policy: query_policy.policy,
                    json_view_schema: if request.sql.is_none() && api.sql_template.is_none() {
                        Some(schema.clone())
                    } else {
                        None
                    },
                    response_schema: if request.sql.is_none() {
                        api.response_schema
                    } else {
                        None
                    },
                    permit,
                }
                .into_http(format);
            }
            demand_pagination::ResidentContinuationLookup::RemoteOwner { endpoint } => {
                if !allow_remote_resident_proxy {
                    return Err(ApiError::bad_request(
                        "invalid or expired certified demand continuation",
                    ));
                }
                let timeout_ms = query_policy
                    .policy
                    .execution_timeout_ms
                    .unwrap_or(demand.budget.max_duration_ms);
                return proxy_resident_query_to_owner(
                    &state,
                    &endpoint,
                    &active.spec.view_id,
                    requested_output_id.as_deref(),
                    &request,
                    demand.scope.as_ref().map(|scope| scope.predicate.as_str()),
                    format,
                    timeout_ms,
                    true,
                )
                .await;
            }
        }
    }
    let first_record = if continuation {
        None
    } else {
        // Priority spans remote waits; only the worker's per-view lock serializes work.
        let foreground = state.demand_scheduler.foreground_guard();
        let foreground_timer = DemandStageTimer::start("foreground_hold");
        let materialization_timer = DemandStageTimer::start("demand_materialization");
        // Demand work has its own budget. Pause, but do not reset, a warm miss deadline.
        remaining_query_execution_policy(query_policy.policy, query_policy.warm_deadline)?;
        let started = tokio::time::Instant::now();
        let mut outcome = Box::pin(demand_materialization::materialize_demand_with_snapshot(
            &state,
            &active,
            &demand,
            demand_materialization::DemandOrder::Forward,
            true,
            Some(registry_snapshot.clone()),
        ))
        .await?;
        query_policy.warm_deadline = query_policy
            .warm_deadline
            .map(|end| end + started.elapsed());
        drop(materialization_timer);
        if !outcome.complete {
            drop(foreground);
            drop(foreground_timer);
            return Ok((
                StatusCode::ACCEPTED,
                Json(serde_json::json!({"materialization": outcome})),
            )
                .into_response());
        }
        if !continuation && request.epoch.is_none() {
            if allow_remote_resident_proxy && outcome.buffered_resident {
                if let Some(endpoint) = outcome.remote_owner_endpoint.as_deref() {
                    drop(foreground);
                    drop(foreground_timer);
                    let timeout_ms = query_policy
                        .policy
                        .execution_timeout_ms
                        .unwrap_or(demand.budget.max_duration_ms);
                    return proxy_resident_query_to_owner(
                        &state,
                        endpoint,
                        &active.spec.view_id,
                        requested_output_id.as_deref(),
                        &request,
                        demand.scope.as_ref().map(|scope| scope.predicate.as_str()),
                        format,
                        timeout_ms,
                        false,
                    )
                    .await;
                }
            }
            if let Some(buffered) = state.buffered_resident_views.get(&active.spec.view_id) {
                if Some(buffered.logical_epoch) == outcome.checkpoint_epoch {
                    if let Some(runtime) =
                        state.standing_runtime(&buffered.identity, &active.spec.view_id)?
                    {
                        let deadline = query_policy.execution_deadline();
                        if let Some(live_batches) =
                            buffered_checkpoints::extract_live_output_batches(
                                runtime,
                                schema.clone(),
                                state.max_standing_runtime_expansion_bytes,
                            )
                            .await?
                        {
                            let batches = if source_pageable {
                                if live_batches.is_empty() {
                                    vec![RecordBatch::new_empty(active_output_arrow_schema(
                                        &active, schema,
                                    )?)]
                                } else {
                                    live_batches
                                }
                            } else {
                                query_record_batches_table_with_bindings_and_policy_and_permit(
                                    &output,
                                    live_batches,
                                    &scoped_sql,
                                    &binds,
                                    remaining_query_execution_policy(
                                        query_policy.policy,
                                        deadline,
                                    )?,
                                    &permit,
                                )
                                .await
                                .map_err(ApiError::bad_request)?
                            };
                            let result_schema =
                                batches.first().map(RecordBatch::schema).ok_or_else(|| {
                                    ApiError::internal("resident query returned no schema")
                                })?;
                            if let Some((paged_batches, next_page_token)) =
                                demand_pagination::paginate_resident_first_page(
                                    &state,
                                    &active,
                                    &output,
                                    schema,
                                    &request,
                                    demand.scope.as_ref().map(|scope| scope.predicate.as_str()),
                                    query_policy.policy,
                                    buffered.logical_epoch,
                                    &result_schema,
                                    batches,
                                )?
                            {
                                drop(foreground);
                                drop(foreground_timer);
                                return ViewQueryBatches {
                                    response: QueryBatchResponse {
                                        schema: result_schema,
                                        batches: paged_batches,
                                        logical_epoch: buffered.logical_epoch,
                                        next_page_token,
                                    },
                                    policy: query_policy.policy,
                                    json_view_schema: if request.sql.is_none()
                                        && api.sql_template.is_none()
                                    {
                                        Some(schema.clone())
                                    } else {
                                        None
                                    },
                                    response_schema: if request.sql.is_none() {
                                        api.response_schema
                                    } else {
                                        None
                                    },
                                    permit,
                                }
                                .into_http(format);
                            }
                            let _ = buffered_checkpoints::flush_view_checkpoint(
                                &state,
                                &active.spec.view_id,
                            )
                            .await?;
                            outcome.checkpoint_record = None;
                        }
                    }
                }
            }
        }
        let record = pin_completed_demand_checkpoint(&state, &active, &outcome).await?;
        drop(foreground);
        drop(foreground_timer);
        Some(record)
    };
    let prepare_started = std::time::Instant::now();
    let prepared = demand_pagination::prepare_page(
        &state,
        &active,
        &output,
        &request,
        demand.scope.as_ref().map(|scope| scope.predicate.as_str()),
        first_record,
        (query_policy.policy, &registry_snapshot),
    )
    .await?;
    view_dependencies::demand_stage("prepare_page", prepare_started.elapsed(), 0, 0, 0);
    let row_range = source_pageable.then(|| prepared.row_range());
    let epoch_warm_key = state.materialized_read_cache.as_ref().and_then(|_| {
        if prepared.record.manifest_hash.is_empty() {
            return None;
        }
        let policy_hash = query_policy_hash.clone()?;
        let params_bytes = serde_json::to_vec(&request.parameters).ok()?;
        Some(materialized_read_cache::EpochWarmResponseKey {
            view_id: active.spec.view_id.clone(),
            output_id: Some(output.clone()),
            logical_epoch: prepared.record.checkpoint.logical_epoch,
            checkpoint_manifest_hash: prepared.record.manifest_hash.clone(),
            query_policy_hash: policy_hash,
            sql: request.sql.clone(),
            scope_sql: demand.scope.as_ref().map(|scope| scope.predicate.clone()),
            parameters_json: String::from_utf8_lossy(&params_bytes).into_owned(),
            page_token: request.page_token.clone(),
            max_rows: request.max_rows,
            format: format.cache_tag(),
            apply_api_response_schema: false,
        })
    });
    let deadline = query_policy.execution_deadline();
    if let (Some(cache), Some(key)) = (
        state.materialized_read_cache.as_ref(),
        epoch_warm_key.as_ref(),
    ) {
        if let Some(hit) = cache.get_epoch_warm_response(key) {
            remaining_query_execution_policy(query_policy.policy, deadline)?;
            return query_response::build_http_response(
                hit.content_type,
                hit.logical_epoch
                    .unwrap_or(prepared.record.checkpoint.logical_epoch),
                hit.next_page_token,
                hit.body,
            );
        }
    }
    let exec_future = async {
        let output_read_started = std::time::Instant::now();
        let (page, native_page) = demand_pagination::read_output_record(
            &state,
            &active,
            &prepared.record,
            &output,
            page_predicate.as_ref(),
            row_range,
            remaining_query_execution_policy(query_policy.policy, deadline)?,
        )
        .await?;
        view_dependencies::demand_stage("output_read", output_read_started.elapsed(), 0, 0, 0);
        let has_more_native_pages = page.next_page_token.is_some();
        let batches = if source_pageable {
            remaining_query_execution_policy(query_policy.policy, deadline)?;
            if page.batches.is_empty() {
                vec![RecordBatch::new_empty(active_output_arrow_schema(
                    &active, schema,
                )?)]
            } else {
                page.batches
            }
        } else {
            let sql_execution_started = std::time::Instant::now();
            let batches = query_record_batches_table_with_bindings_and_policy_and_permit(
                &output,
                page.batches,
                &scoped_sql,
                &binds,
                remaining_query_execution_policy(query_policy.policy, deadline)?,
                &permit,
            )
            .await
            .map_err(ApiError::bad_request)?;
            view_dependencies::demand_stage(
                "sql_execution",
                sql_execution_started.elapsed(),
                0,
                0,
                0,
            );
            batches
        };
        Ok::<_, ApiError>((
            page.logical_epoch,
            native_page,
            has_more_native_pages,
            batches,
        ))
    };
    let (logical_epoch, native_page, has_more_native_pages, batches) = match deadline {
        Some(deadline) => tokio::time::timeout_at(deadline, exec_future)
            .await
            .map_err(|_| ApiError::bad_request("query execution timeout exceeded"))??,
        None => exec_future.await?,
    };
    let result_schema = batches
        .first()
        .map(RecordBatch::schema)
        .ok_or_else(|| ApiError::internal("query returned no typed result schema"))?;
    let response = ViewQueryBatches {
        response: QueryBatchResponse {
            schema: result_schema,
            batches,
            logical_epoch,
            next_page_token: None,
        },
        policy: query_policy.policy,
        json_view_schema: if request.sql.is_none() && api.sql_template.is_none() {
            Some(schema.clone())
        } else {
            None
        },
        response_schema: if request.sql.is_none() {
            api.response_schema
        } else {
            None
        },
        permit,
    };
    let finish_started = std::time::Instant::now();
    let response = if source_pageable && native_page {
        demand_pagination::finish_native_page(&state, prepared, response, has_more_native_pages)?
    } else {
        demand_pagination::finish_page(&state, prepared, response)?
    };
    view_dependencies::demand_stage("finish_page", finish_started.elapsed(), 0, 0, 0);
    let response_encode_started = std::time::Instant::now();
    let response = finish_http_with_epoch_warm_cache(
        &state,
        warm_key,
        epoch_warm_key,
        pre_read_gen,
        response,
        format,
    );
    view_dependencies::demand_stage(
        "response_encode",
        response_encode_started.elapsed(),
        0,
        0,
        0,
    );
    response
}

pub(super) async fn query_view_output_rows_post(
    State(state): State<ApiState>,
    AxumPath((view_id, output_id)): AxumPath<(String, String)>,
    headers: HeaderMap,
    Json(body): Json<serde_json::Value>,
) -> Result<Response, ApiError> {
    let _handler_timer = QueryHandlerTimer::start();
    let explicit_materialization = body.get("materialization").is_some();
    let envelope: demand_materialization::DemandQueryRequest =
        serde_json::from_value(body).map_err(ApiError::bad_request)?;
    let format = QueryResponseFormat::negotiate(&headers)?;
    Box::pin(execute_view_query(
        state,
        ViewQueryInvocation {
            view_id,
            output_id: Some(output_id),
            request: envelope.query,
            demand: envelope.materialization,
            explicit_materialization,
            format,
            validate_param_sources: false,
            allow_certified_page_token: false,
            apply_api_response_schema: false,
        },
    ))
    .await
}

pub(super) async fn read_active_view_by_api_path(
    state: &ApiState,
    api_path: &str,
) -> Result<
    (
        ActiveMaterializedView,
        BTreeMap<String, Value>,
        ActiveViewReadSnapshot,
    ),
    ApiError,
> {
    let normalized = normalize_api_path(api_path);
    ActiveViewReadSnapshot::load_api_path(state, &normalized).await
}

struct ViewQueryBatches {
    response: QueryBatchResponse,
    policy: QueryPolicy,
    json_view_schema: Option<RelationSchema>,
    response_schema: Option<MaterializedViewResponseSchema>,
    permit: QueryExecutionPermit,
}

impl ViewQueryBatches {
    fn into_http_parts(
        mut self,
        format: QueryResponseFormat,
    ) -> Result<query_response::EncodedHttpQueryResponse, ApiError> {
        let _permit = self.permit;
        if format == QueryResponseFormat::Arrow {
            if let Some(response_schema) = &self.response_schema {
                self.response =
                    query_response::apply_response_schema(self.response, response_schema)?;
            }
        }
        let view_schema = self.json_view_schema;
        let response_schema = self.response_schema;
        self.response
            .into_http_response_parts(format, self.policy, |batches| {
                view_query_json_rows(batches, view_schema.as_ref(), response_schema.as_ref())
            })
    }

    fn into_http(self, format: QueryResponseFormat) -> Result<Response, ApiError> {
        let parts = self.into_http_parts(format)?;
        query_response::build_http_response(
            parts.content_type,
            parts.logical_epoch,
            parts.next_page_token,
            parts.body,
        )
    }
}

fn finish_http_with_warm_cache(
    state: &ApiState,
    warm_key: Option<materialized_read_cache::WarmResponseKey>,
    pre_read_gen: Option<u64>,
    batches: ViewQueryBatches,
    format: QueryResponseFormat,
) -> Result<Response, ApiError> {
    finish_http_with_epoch_warm_cache(state, warm_key, None, pre_read_gen, batches, format)
}

fn finish_http_with_epoch_warm_cache(
    state: &ApiState,
    warm_key: Option<materialized_read_cache::WarmResponseKey>,
    epoch_warm_key: Option<materialized_read_cache::EpochWarmResponseKey>,
    pre_read_gen: Option<u64>,
    batches: ViewQueryBatches,
    format: QueryResponseFormat,
) -> Result<Response, ApiError> {
    let parts = batches.into_http_parts(format)?;
    let needs_warm_vec =
        state.materialized_read_cache.is_some() && warm_key.is_some() && pre_read_gen.is_some();
    let warm_vec = needs_warm_vec.then(|| parts.body.clone());
    let shared_body = bytes::Bytes::from(parts.body);
    if let (Some(cache), Some(key)) = (state.materialized_read_cache.as_ref(), epoch_warm_key) {
        cache.put_epoch_warm_response(
            key,
            materialized_read_cache::CachedHttpResponse {
                content_type: parts.content_type,
                body: shared_body.clone(),
                logical_epoch: Some(parts.logical_epoch),
                next_page_token: parts.next_page_token.clone(),
            },
        );
    }
    if let (Some(cache), Some(key), Some(generation), Some(body)) = (
        state.materialized_read_cache.as_ref(),
        warm_key,
        pre_read_gen,
        warm_vec,
    ) {
        cache.put_warm_response(
            &state.materialized_read_cache_store_id,
            state.materialized_read_cache_namespace(),
            key,
            generation,
            parts.content_type,
            Some(parts.logical_epoch),
            parts.next_page_token.clone(),
            body,
        );
    }
    query_response::build_http_response(
        parts.content_type,
        parts.logical_epoch,
        parts.next_page_token,
        shared_body,
    )
}

fn view_query_json_rows(
    batches: &[RecordBatch],
    view_schema: Option<&RelationSchema>,
    response_schema: Option<&MaterializedViewResponseSchema>,
) -> Result<Vec<Value>, ApiError> {
    let rows = match view_schema {
        Some(schema) => record_batches_to_json_rows_for_view_schema(schema, batches)?,
        None => record_batches_to_json_rows(batches)?,
    };
    match response_schema {
        Some(schema) => materialized_rows_to_api_rows(&rows, schema),
        None => Ok(rows),
    }
}

struct QueryReadAuthority {
    page: SnapshotPageRequest,
    certified_epoch: Option<u64>,
    admitted: Option<(ViewQueryPolicy, QueryExecutionPermit)>,
}

async fn query_active_view_output_batches_certified(
    state: ApiState,
    active: ActiveMaterializedView,
    requested_output_id: Option<String>,
    request_sql: Option<String>,
    parameters: BTreeMap<String, Value>,
    authority: QueryReadAuthority,
    use_view_api_metadata: bool,
) -> Result<ViewQueryBatches, ApiError> {
    let QueryReadAuthority {
        page: page_request,
        certified_epoch,
        admitted,
    } = authority;
    let active = if let Some(epoch) = certified_epoch {
        if (page_request.page_token.is_none() && page_request.committed_epoch != Some(epoch))
            || active.lifecycle.admission_status != MaterializedViewAdmissionStatus::Admitted
        {
            return Err(ApiError::conflict(
                "demand query does not match certified checkpoint",
            ));
        }
        active
    } else {
        let active = ensure_view_query_ready(&state, active).await?;
        ensure_view_execution_allowed(&active)?;
        active
    };
    let output_id = resolve_view_query_output_id(&active, requested_output_id.as_deref())?;
    let active_api = active.api.clone().unwrap_or_default();
    let raw_sql_query = request_sql.is_some();
    let use_view_api_metadata = use_view_api_metadata && !raw_sql_query;
    let api = if use_view_api_metadata {
        active_api.clone()
    } else {
        MaterializedViewApiMetadata::default()
    };
    let parameters = if raw_sql_query {
        parameters
    } else {
        resolve_request_parameters(&api.request, &parameters)?
    };
    let (query_policy, permit) = match admitted {
        Some(admitted) => admitted,
        None => {
            let policy = query_policy_for_view_api(&state, &active_api).await?;
            let permit = acquire_query_permit(policy.policy, policy.limiter.as_ref())
                .map_err(ApiError::bad_request)?;
            (policy, permit)
        }
    };
    let policy = query_policy.policy;
    let json_view_schema = if !raw_sql_query && api.sql_template.is_none() {
        active
            .spec
            .output_relations
            .iter()
            .find(|schema| schema.relation_id == output_id)
            .cloned()
    } else {
        None
    };

    match active.execution_mode {
        MaterializedViewExecutionMode::StandingRuntime => {
            validate_standing_runtime_query_contract(
                &active.spec.view_id,
                request_sql.as_ref(),
                &api,
                &parameters,
                &page_request,
            )?;
            let (batches, logical_epoch, next_page_token) = if let Some(sql) = request_sql {
                let sql = render_caller_sql_as_bound_sql(&sql, &parameters)?;
                let bound_sql = BoundViewSql {
                    sql: normalize_view_query_sql(&sql, &output_id),
                    bind_values: Vec::new(),
                };
                query_standing_runtime_batches_with_sql(
                    &state,
                    &active,
                    &output_id,
                    bound_sql,
                    page_request,
                    query_policy,
                    &permit,
                )
                .await?
            } else if let Some(sql_template) = api.sql_template.as_deref() {
                let bound_sql =
                    bind_view_query_template(sql_template, &output_id, &api, &parameters, policy)?;
                query_standing_runtime_batches_with_sql(
                    &state,
                    &active,
                    &output_id,
                    bound_sql,
                    page_request,
                    query_policy,
                    &permit,
                )
                .await?
            } else {
                query_standing_runtime_batches(
                    &state,
                    &active,
                    &output_id,
                    page_request,
                    query_policy,
                )
                .await?
            };
            let schema = batches
                .first()
                .map(RecordBatch::schema)
                .ok_or_else(|| ApiError::internal("query returned no typed result schema"))?;
            Ok(ViewQueryBatches {
                response: QueryBatchResponse {
                    schema,
                    batches,
                    logical_epoch,
                    next_page_token,
                },
                policy,
                json_view_schema,
                response_schema: api.response_schema,
                permit,
            })
        }
    }
}

pub(super) fn resolve_view_query_output_id(
    active: &ActiveMaterializedView,
    requested_output_id: Option<&str>,
) -> Result<String, ApiError> {
    if let Some(output_id) = requested_output_id {
        if active
            .spec
            .output_relations
            .iter()
            .any(|schema| schema.relation_id == output_id)
        {
            return Ok(output_id.to_string());
        }
        return Err(ApiError::bad_request(format!(
            "view `{}` has no output relation `{output_id}`",
            active.spec.view_id
        )));
    }
    if active.spec.output_relations.len() == 1 {
        return Ok(active.spec.output_relations[0].relation_id.clone());
    }
    if active
        .spec
        .output_relations
        .iter()
        .any(|schema| schema.relation_id == active.spec.view_id)
    {
        return Ok(active.spec.view_id.clone());
    }
    Err(ApiError::bad_request(format!(
        "view `{}` has multiple output relations; query one explicitly with `/v1/views/{}/outputs/{{output_id}}/query`",
        active.spec.view_id, active.spec.view_id
    )))
}

pub(super) fn ensure_view_execution_allowed(
    active: &ActiveMaterializedView,
) -> Result<(), ApiError> {
    if active.lifecycle.admission_status != MaterializedViewAdmissionStatus::Admitted
        || active.lifecycle.deployment_status != MaterializedViewDeploymentStatus::Running
    {
        return Err(ApiError::service_unavailable(format!(
            "standing_runtime_not_deployed: view `{}` is not running yet",
            active.spec.view_id
        )));
    }
    Ok(())
}

pub(super) async fn ensure_view_query_ready(
    state: &ApiState,
    active: ActiveMaterializedView,
) -> Result<ActiveMaterializedView, ApiError> {
    if view_query_availability(&active.lifecycle) {
        if let Some(meta_store) = state.meta_store.as_ref() {
            let identity = active_standing_runtime_identity(&active).ok_or_else(|| {
                ApiError::service_unavailable(format!(
                    "standing_runtime_not_deployed: view `{}` has no runtime identity",
                    active.spec.view_id
                ))
            })?;
            let control = meta_store
                .read_view_bootstrap(
                    &identity.tenant_id,
                    &identity.program_id,
                    &active.spec.view_id,
                )
                .await
                .map_err(meta_error_to_api)?;
            if !control.is_some_and(|control| {
                control.lifecycle == ViewBootstrapLifecycleV1::Active
                    && control.active_checkpoint.is_some()
            }) {
                return Err(ApiError::service_unavailable(format!(
                    "MATERIALIZATION_LAG: authoritative activation is incomplete for view `{}`",
                    active.spec.view_id
                )));
            }
        }
        ensure_published_input_cursors_current(state, &active).await?;
        return Ok(active);
    }
    if view_has_backfill_required_lag(&active) {
        return Err(materialization_lag_error(&active));
    }

    ensure_view_execution_allowed(&active)?;
    Ok(active)
}

/// Producer epochs are local to each dependency; a consumer's own checkpoint
/// sequence cannot establish freshness. Validate the complete durable cut and
/// each cursor against that producer's authoritative published head.
async fn ensure_published_input_cursors_current(
    state: &ApiState,
    active: &ActiveMaterializedView,
) -> Result<(), ApiError> {
    let Some(runtime) = &active.runtime else {
        return Ok(());
    };
    if !runtime
        .input_bindings
        .iter()
        .any(|input| matches!(input, StandingInputBindingV1::PublishedView { .. }))
    {
        return Ok(());
    }
    let identity = active_standing_runtime_identity(active)
        .ok_or_else(|| materialization_lag_error(active))?;
    let record =
        read_latest_standing_runtime_checkpoint_header(state, identity, &active.spec.view_id)
            .await?
            .ok_or_else(|| materialization_lag_error(active))?;
    let inputs = consumer_direct_view_inputs(active, &record)?;
    for input in inputs {
        let cursor = &input.cursor;
        let producer = latest_checkpoint_record_for_scope(
            state,
            &cursor.producer_tenant_id,
            &cursor.producer_program_id,
            &cursor.producer_view_id,
        )
        .await?
        .ok_or_else(|| materialization_lag_error(active))?;
        if cursor.output_epoch < producer.checkpoint.logical_epoch {
            return Err(materialization_lag_error(active));
        }
        // Includes equality of epoch, producer identity, stream, schema and
        // authoritative digest. An ahead/conflicting cursor fails closed.
        validate_authoritative_view_cursor_commit(
            state,
            &input.published_relation,
            cursor,
            &producer,
        )
        .await?;
    }
    Ok(())
}

pub(super) fn materialization_lag_error(active: &ActiveMaterializedView) -> ApiError {
    ApiError::service_unavailable_with_details(
        format!(
            "MATERIALIZATION_LAG: view `{}` is not fully materialized; query reads published materialized output only, run `/v1/views/{}/backfill` before querying",
            active.spec.view_id, active.spec.view_id
        ),
        json!({
            "code": "MATERIALIZATION_LAG",
            "view_id": active.spec.view_id,
            "query_authority": "published_materialized_output",
            "coverage_state": materialization_coverage_response(&active.lifecycle, false).state,
            "committed_frontier": {
                "status": "ahead_of_materialized_output",
                "source_read_on_query_path": false
            },
            "materialized_frontier": {
                "status": "not_queryable_until_backfill_checkpoint_published"
            },
            "recovery_action": format!("/v1/views/{}/backfill", active.spec.view_id)
        }),
    )
}

pub(super) async fn activate_authoritative_view_bootstrap(
    state: &ApiState,
    identity: &StandingProgramIdentity,
    view_id: &str,
) -> Result<(), ApiError> {
    let Some(meta_store) = state.meta_store.as_ref() else {
        return Ok(());
    };
    let control = meta_store
        .read_view_bootstrap(&identity.tenant_id, &identity.program_id, view_id)
        .await
        .map_err(meta_error_to_api)?
        .ok_or_else(|| {
            ApiError::service_unavailable(format!(
                "authoritative view bootstrap control is unavailable for `{view_id}`"
            ))
        })?;
    if control.lifecycle == ViewBootstrapLifecycleV1::Active {
        return Ok(());
    }
    let owner = state
        .acquire_standing_runtime_owner(identity, view_id)
        .await?
        .ok_or_else(|| {
            ApiError::service_unavailable(
                "authoritative view activation requires a metadata owner fence",
            )
        })?;
    let fixed = meta_store
        .fix_view_bootstrap_activation_cut(FixViewBootstrapActivationCutRequest {
            tenant_id: identity.tenant_id.clone(),
            program_id: identity.program_id.clone(),
            view_id: view_id.to_string(),
            bootstrap_generation: control.bootstrap_generation,
            plan_hash: control.plan_hash.clone(),
            owner: owner.clone(),
        })
        .await
        .map_err(meta_error_to_api)?;
    let fixed_control = match fixed {
        FixViewBootstrapActivationCutOutcome::Fixed(control)
        | FixViewBootstrapActivationCutOutcome::Duplicate(control) => control,
        FixViewBootstrapActivationCutOutcome::Conflict => {
            return Err(ApiError::conflict(format!(
                "view `{view_id}` activation cut could not be fixed because the current checkpoint does not cover the bootstrap cut"
            )))
        }
    };
    let checkpoint = meta_store
        .read_standing_runtime_checkpoint(&identity.tenant_id, &identity.program_id, view_id)
        .await
        .map_err(meta_error_to_api)?
        .ok_or_else(|| {
            ApiError::service_unavailable(format!(
                "authoritative standing runtime checkpoint is unavailable for `{view_id}`"
            ))
        })?;
    let bootstrap = PromoteViewBootstrapRequest {
        tenant_id: identity.tenant_id.clone(),
        program_id: identity.program_id.clone(),
        view_id: view_id.to_string(),
        bootstrap_generation: fixed_control.bootstrap_generation,
        plan_hash: fixed_control.plan_hash,
        checkpoint,
        owner,
    };
    let active = view_dependencies::read_active_view_record_version(state, view_id).await?;
    let mut record = active.record;
    record.lifecycle = Some(MaterializedViewLifecycleStatus::standing_runtime());
    match meta_store
        .promote_view_bootstrap_with_active_view_record(
            PromoteViewBootstrapWithActiveViewRecordRequestV1 {
                bootstrap,
                scope: view_dependencies::active_view_registry_scope(state),
                expected_generation: active.generation,
                record,
            },
        )
        .await
        .map_err(meta_error_to_api)?
    {
        PromoteViewBootstrapOutcome::Promoted(_)
        | PromoteViewBootstrapOutcome::Duplicate(_) => Ok(()),
        PromoteViewBootstrapOutcome::Conflict => Err(ApiError::conflict(format!(
            "view `{view_id}` activation was fenced because the current checkpoint does not cover the fixed activation cut"
        ))),
    }
}

impl ViewQueryPolicy {
    fn execution_deadline(&self) -> Option<tokio::time::Instant> {
        self.warm_deadline
            .or_else(|| query_execution_deadline(self.policy))
    }
}

fn query_execution_deadline(policy: QueryPolicy) -> Option<tokio::time::Instant> {
    policy
        .execution_timeout_ms
        .map(|ms| tokio::time::Instant::now() + std::time::Duration::from_millis(ms))
}

async fn with_query_deadline<T>(
    deadline: Option<tokio::time::Instant>,
    query: impl std::future::Future<Output = Result<T, ApiError>>,
) -> Result<T, ApiError> {
    match deadline {
        Some(deadline) => tokio::time::timeout_at(deadline, query)
            .await
            .map_err(|_| ApiError::bad_request("query execution timeout exceeded"))?,
        None => query.await,
    }
}

pub(super) fn remaining_query_execution_policy(
    mut policy: QueryPolicy,
    deadline: Option<tokio::time::Instant>,
) -> Result<QueryPolicy, ApiError> {
    if let Some(deadline) = deadline {
        let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
        if remaining.is_zero() {
            return Err(ApiError::bad_request("query execution timeout exceeded"));
        }
        // Keep a positive submillisecond budget valid; timeout_at enforces the exact deadline.
        policy.execution_timeout_ms = Some((remaining.as_millis() as u64).max(1));
    }
    Ok(policy)
}

async fn query_standing_runtime_batches_with_sql(
    state: &ApiState,
    active: &ActiveMaterializedView,
    output_id: &str,
    bound_sql: BoundViewSql,
    page_request: SnapshotPageRequest,
    query_policy: ViewQueryPolicy,
    permit: &QueryExecutionPermit,
) -> Result<(Vec<RecordBatch>, u64, Option<String>), ApiError> {
    let policy = query_policy.policy;
    let deadline = query_policy.execution_deadline();
    let requested_epoch = page_request.committed_epoch;
    let predicate =
        materialized_sql_predicate(active, output_id, &bound_sql.sql, &bound_sql.bind_values);
    let query = async {
        let page = standing_runtime_sql_page(
            state,
            active,
            output_id,
            page_request,
            predicate.as_ref(),
            remaining_query_execution_policy(policy, deadline)?,
        )
        .await?;
        validate_standing_runtime_full_snapshot_page(active, output_id, &page, requested_epoch)?;
        let batches = query_record_batches_table_with_bindings_and_policy_and_permit(
            output_id,
            page.batches,
            &bound_sql.sql,
            &bound_sql.bind_values,
            remaining_query_execution_policy(policy, deadline)?,
            permit,
        )
        .await
        .map_err(ApiError::bad_request)?;

        Ok((batches, page.logical_epoch, None))
    };
    with_query_deadline(deadline, query).await
}

pub(super) async fn standing_runtime_sql_page(
    state: &ApiState,
    active: &ActiveMaterializedView,
    output_id: &str,
    request: SnapshotPageRequest,
    predicate: Option<&velorix_core::query::PagePredicate>,
    policy: QueryPolicy,
) -> Result<MaterializedViewPage, ApiError> {
    state.validate_standing_runtime_fencing_or_evict().await?;
    if let Some(identity) = active_standing_runtime_identity(active) {
        // Pruning is optional; SQL still needs complete bounded materialized input.
        let predicate = predicate.unwrap_or(&velorix_core::query::PagePredicate::Unknown);
        if let Some(page) = materialized_output_pages::query_filtered(
            state,
            active,
            identity,
            output_id,
            request.clone(),
            predicate,
            policy,
        )
        .await?
        {
            return Ok(page);
        }
    }
    let mut complete = request;
    complete.max_rows = None;
    standing_runtime_page(state, active, output_id, complete, policy).await
}

fn materialized_sql_predicate(
    active: &ActiveMaterializedView,
    output_id: &str,
    sql: &str,
    binds: &[QueryBindValue],
) -> Option<velorix_core::query::PagePredicate> {
    let schema = active
        .spec
        .output_relations
        .iter()
        .find(|s| s.relation_id == output_id)?;
    velorix_core::query::materialized_page_predicate(sql, schema, binds)
}

fn demand_scope_page_predicate(
    scope: Option<&demand_materialization::DemandScope>,
    selector: &str,
    binds: &[QueryBindValue],
    schema: &RelationSchema,
) -> Option<velorix_core::query::PagePredicate> {
    match scope {
        Some(scope) => Some(
            scope_dependencies::parse_predicate(&scope.predicate, binds, schema)
                .unwrap_or(velorix_core::query::PagePredicate::Unknown),
        ),
        None => velorix_core::query::materialized_page_predicate(selector, schema, binds),
    }
}

pub(super) fn validate_standing_runtime_full_snapshot_page(
    active: &ActiveMaterializedView,
    output_id: &str,
    page: &MaterializedViewPage,
    requested_epoch: Option<u64>,
) -> Result<(), ApiError> {
    let identity = active_standing_runtime_identity(active).ok_or_else(|| {
        ApiError::conflict(format!(
            "standing runtime view `{}` is missing runtime identity",
            active.spec.view_id
        ))
    })?;
    let expected_view = ScopedViewId {
        tenant_id: identity.tenant_id.clone(),
        program_id: identity.program_id.clone(),
        view_id: output_id.to_string(),
    };
    if page.view != expected_view {
        return Err(ApiError::conflict(format!(
            "standing runtime view `{}` output `{output_id}` returned a page for a different scoped view",
            active.spec.view_id
        )));
    }
    if let Some(epoch) = requested_epoch {
        if page.logical_epoch != epoch {
            return Err(ApiError::conflict(format!(
                "standing runtime view `{}` returned epoch {} for requested epoch {epoch}",
                active.spec.view_id, page.logical_epoch
            )));
        }
    }
    if page.next_page_token.is_some() {
        return Err(ApiError::conflict(format!(
            "full materialized snapshot is unavailable for standing runtime view `{}`",
            active.spec.view_id
        )));
    }
    let output_schema = active
        .spec
        .output_relations
        .iter()
        .find(|schema| schema.relation_id == output_id)
        .ok_or_else(|| {
            ApiError::conflict(format!(
                "standing runtime view `{}` has no matching output schema for `{output_id}`",
                active.spec.view_id
            ))
        })?;
    if page.schema_fingerprint != output_schema.schema_fingerprint {
        return Err(ApiError::conflict(format!(
            "standing runtime view `{}` returned schema fingerprint `{}` but active schema fingerprint is `{}`",
            active.spec.view_id, page.schema_fingerprint, output_schema.schema_fingerprint
        )));
    }
    let expected_arrow_schema = active_output_arrow_schema(active, output_schema)?;
    if page.batches.is_empty() {
        return Err(ApiError::conflict(format!(
            "standing runtime view `{}` returned no record batches",
            active.spec.view_id
        )));
    }
    for batch in &page.batches {
        if batch.schema().as_ref() != expected_arrow_schema.as_ref() {
            return Err(ApiError::conflict(format!(
                "standing runtime view `{}` returned batches that do not match the active output schema",
                active.spec.view_id
            )));
        }
    }

    Ok(())
}

async fn query_standing_runtime_batches(
    state: &ApiState,
    active: &ActiveMaterializedView,
    output_id: &str,
    mut page_request: SnapshotPageRequest,
    query_policy: ViewQueryPolicy,
) -> Result<(Vec<RecordBatch>, u64, Option<String>), ApiError> {
    if let Some(max_rows) = query_policy.policy.max_output_rows {
        page_request.max_rows = Some(
            page_request
                .max_rows
                .map_or(max_rows, |requested| requested.min(max_rows)),
        );
    }
    let deadline = query_policy.execution_deadline();
    let policy = remaining_query_execution_policy(query_policy.policy, deadline)?;
    let page = with_query_deadline(
        deadline,
        standing_runtime_page(state, active, output_id, page_request, policy),
    )
    .await?;
    // A synchronous decode can finish the final poll after timeout_at's deadline.
    remaining_query_execution_policy(policy, deadline)?;
    Ok((page.batches, page.logical_epoch, page.next_page_token))
}

pub(super) async fn standing_runtime_page(
    state: &ApiState,
    active: &ActiveMaterializedView,
    output_id: &str,
    page_request: SnapshotPageRequest,
    policy: QueryPolicy,
) -> Result<MaterializedViewPage, ApiError> {
    state.validate_standing_runtime_fencing_or_evict().await?;
    let identity = active_standing_runtime_identity(active).ok_or_else(|| {
        ApiError::conflict(format!(
            "standing runtime view `{}` is missing runtime identity",
            active.spec.view_id
        ))
    })?;
    if let Some(page) = standing_runtime_page_from_output_manifest(
        state,
        active,
        identity,
        output_id,
        page_request.clone(),
        policy,
    )
    .await?
    {
        return Ok(page);
    }

    standing_runtime_page_from_checkpoint_published_output(
        state,
        active,
        identity,
        output_id,
        page_request,
    )
    .await?
    .ok_or_else(|| materialization_lag_error(active))
}

pub(super) async fn standing_runtime_page_from_output_manifest(
    state: &ApiState,
    active: &ActiveMaterializedView,
    identity: &StandingProgramIdentity,
    output_id: &str,
    page_request: SnapshotPageRequest,
    policy: QueryPolicy,
) -> Result<Option<MaterializedViewPage>, ApiError> {
    if let Some(page) = materialized_output_pages::query_with_policy(
        state,
        active,
        identity,
        output_id,
        page_request.clone(),
        policy,
    )
    .await?
    {
        return Ok(Some(page));
    }
    let schema = active
        .spec
        .output_relations
        .iter()
        .find(|s| s.relation_id == output_id)
        .ok_or_else(|| ApiError::conflict("materialized output schema is unavailable"))?;
    let mut page = legacy_materialized_page(
        state,
        &active.spec.view_id,
        identity,
        output_id,
        schema,
        page_request,
        false,
        policy,
        0,
        0,
    )
    .await?;
    bind_output_timestamp_units(
        &mut page.batches,
        &active_output_arrow_schema(active, schema)?,
    )?;
    Ok(Some(page))
}
pub(super) async fn standing_runtime_checkpoint_output_manifest(
    state: &ApiState,
    record: &StandingRuntimeCheckpointRecord,
    output_id: &str,
) -> Result<Option<StandingRuntimeOutputManifestRecord>, ApiError> {
    if let Some(output_ref) = record
        .checkpoint
        .output_manifest_refs
        .iter()
        .find(|output_ref| {
            output_ref
                .strip_prefix(STANDING_RUNTIME_OUTPUT_MANIFEST_REF_PREFIX)
                .and_then(|key| {
                    ObjectKey::parse_standing_runtime_output_manifest(key.to_string())
                        .ok()
                        .map(|(_, parts)| parts)
                })
                .is_some_and(|parts| parts.view_id == output_id)
        })
    {
        return read_standing_runtime_output_manifest_record(state, output_ref, &record.view_id)
            .await
            .map(|(_key, manifest)| Some(manifest));
    }

    let checkpoint_key =
        ObjectKey::parse_standing_runtime_checkpoint(record.checkpoint_key.clone())
            .map_err(ApiError::bad_request)?
            .0;
    if is_materialized_bag_checkpoint(&record.checkpoint) {
        return Err(ApiError::service_unavailable(
            "materialized bag materialized output manifest is unavailable",
        ));
    }
    let Some(publication) = standing_runtime_output_manifest_record_for_checkpoint_with_limits(
        &record.checkpoint,
        output_id,
        &checkpoint_key,
        state.runtime_resource_limits(),
        state.meta_store.is_some(),
    )?
    else {
        return Ok(None);
    };
    let output_ref = format!(
        "{STANDING_RUNTIME_OUTPUT_MANIFEST_REF_PREFIX}{}",
        publication.manifest_key.as_str()
    );
    maybe_read_standing_runtime_output_manifest_record(state, &output_ref, &record.view_id)
        .await
        .map(|record| record.map(|(_key, manifest)| manifest))
}

fn fixed_binary_delta_bytes(
    schema: &RelationSchema,
    delta: &DeltaBatch,
    limit: usize,
) -> Result<u64, ApiError> {
    if !schema
        .columns
        .iter()
        .any(|c| matches!(c.data_type, SqlDataType::Binary { .. }))
    {
        return Ok(0);
    }
    let copies = delta.records().iter().try_fold(0usize, |n, row| {
        let weight = usize::try_from(row.weight.max(0)).map_err(ApiError::bad_request)?;
        n.checked_add(weight)
            .ok_or_else(|| ApiError::bad_request("legacy expansion size overflow"))
    })?;
    Ok(sql_fixed_binary_bytes(&schema.columns, copies, limit)? as u64)
}

pub(super) async fn standing_runtime_page_from_checkpoint_published_output(
    state: &ApiState,
    active: &ActiveMaterializedView,
    identity: &StandingProgramIdentity,
    output_id: &str,
    page_request: SnapshotPageRequest,
) -> Result<Option<MaterializedViewPage>, ApiError> {
    let Some(record) =
        read_latest_standing_runtime_checkpoint(state, identity, &active.spec.view_id).await?
    else {
        return Ok(None);
    };
    if is_materialized_bag_checkpoint(&record.checkpoint) {
        return Err(ApiError::service_unavailable(
            "materialized bag queries require persisted materialized output",
        ));
    }
    let Some(published_output) = standing_runtime_checkpoint_published_output_with_limits(
        &record.checkpoint,
        state.runtime_resource_limits(),
    ) else {
        return Ok(None);
    };
    let output_schema = active
        .spec
        .output_relations
        .iter()
        .find(|schema| schema.relation_id == output_id)
        .ok_or_else(|| {
            ApiError::conflict(format!(
                "standing runtime view `{}` has no matching output schema for `{output_id}`",
                active.spec.view_id
            ))
        })?;
    let published_output: DeltaBatch = serde_json::from_value(published_output)
        .map_err(|source| ApiError::bad_request(source.to_string()))?;
    fixed_binary_delta_bytes(
        output_schema,
        &published_output,
        state.max_standing_runtime_expansion_bytes,
    )?;
    let aggregate_outputs =
        standing_runtime_output_aggregate_outputs_for_checkpoint(&record.checkpoint)?;
    let scoped_view = ScopedViewId {
        tenant_id: identity.tenant_id.clone(),
        program_id: identity.program_id.clone(),
        view_id: output_id.to_string(),
    };
    let page =
        velorix_runtime::materialized_view_runtime::materialized_delta_to_page_with_checkpoint(
            output_schema,
            &published_output,
            scoped_view,
            record.checkpoint.logical_epoch,
            page_request,
            aggregate_outputs.as_deref(),
            &record.checkpoint,
        )
        .map_err(ApiError::bad_request)?;
    Ok(Some(page))
}

pub(super) async fn standing_runtime_published_output_from_manifest_page(
    state: &ApiState,
    manifest: &StandingRuntimeOutputManifestRecord,
) -> Result<DeltaBatch, ApiError> {
    if materialized_output_pages::is_materialized_codec(&manifest.output_encoding) {
        // IPC pages carry canonical public rows and are bound by the manifest's
        // page hashes/schema/statistics; their decoded root header may be empty.
        let mut output = DeltaBatch::default();
        for page in &manifest.pages {
            let (_, record) =
                read_standing_runtime_output_page_record(state, page, &manifest.view_id).await?;
            let rows = materialized_output_pages::validate_page_binding_with_limit(
                manifest,
                &record,
                state.max_standing_runtime_expansion_bytes,
            )?;
            output = output.combine(&rows);
        }
        return Ok(output);
    }
    let Some(page) = manifest.pages.iter().find(|page| page.page_index == 0) else {
        return Err(ApiError::bad_request(format!(
            "standing runtime output manifest has no first page for `{}/{}/{}`",
            manifest.tenant_id, manifest.program_id, manifest.view_id
        )));
    };
    let (_key, page_record) =
        read_standing_runtime_output_page_record(state, page, &manifest.view_id).await?;
    if page_record.output_content_hash != manifest.output_content_hash
        || page_record.logical_epoch != manifest.logical_epoch
        || page_record.tenant_id != manifest.tenant_id
        || page_record.program_id != manifest.program_id
        || page_record.view_id != manifest.view_id
    {
        return Err(ApiError::bad_request(format!(
            "standing runtime output page is not bound to manifest for `{}/{}/{}`",
            manifest.tenant_id, manifest.program_id, manifest.view_id
        )));
    }
    serde_json::from_value(page_record.published_output)
        .map_err(|source| ApiError::bad_request(source.to_string()))
}

pub(super) fn standing_runtime_output_aggregate_outputs_for_checkpoint(
    checkpoint: &RuntimeCheckpoint,
) -> Result<Option<Vec<SupportedAggregateOutput>>, ApiError> {
    let Some(state_payload) = &checkpoint.state_payload else {
        return Ok(None);
    };
    let payload: Value = state_payload
        .payload
        .project(&["runtime_kind", "plan", "logical_plan"])
        .map_err(|source| ApiError::bad_request(source.to_string()))?;
    match payload.get("runtime_kind").and_then(Value::as_str) {
        Some(
            "filter_project"
            | "analytic_row_number"
            | "latest_by_key"
            | "scalar_aggregate_filter"
            | "analytic_window_frame"
            | "ordered_window"
            | "generic_set_ops_v1"
            | "typed_join_project_v1"
            | "two_input_semi_anti_join_project_v1",
        ) => return Ok(None),
        Some(
            "interval_join"
            | "interval_join_v2"
            | "cross_join_v2"
            | "recursive_fixpoint_v2"
            | "temporal_join_v1",
        ) => return Ok(Some(Vec::new())),
        Some("two_input_join_sum_count" | "two_input_join_common_dag_reference_v1") => {
            let Some(plan) = payload.get("plan").filter(|plan| !plan.is_null()) else {
                return Err(ApiError::bad_request(
                    "two_input_join_sum_count checkpoint is missing its admitted plan",
                ));
            };
            let plan: SupportedJoinViewPlan = serde_json::from_value(plan.clone())
                .map_err(|source| ApiError::bad_request(source.to_string()))?;
            return Ok(Some(supported_join_view_plan_aggregate_outputs(&plan)));
        }
        Some("three_input_inner_join_count_dag_v1") => {
            let Some(logical_plan) = payload
                .get("logical_plan")
                .filter(|logical_plan| !logical_plan.is_null())
            else {
                return Err(ApiError::bad_request(
                    "three-input join checkpoint is missing its admitted plan",
                ));
            };
            let logical_plan: VelorixLogicalViewPlanV1 =
                serde_json::from_value(logical_plan.clone())
                    .map_err(|source| ApiError::bad_request(source.to_string()))?;
            let VelorixLogicalViewExecutionV1::ThreeInputInnerJoinCount { plan } =
                logical_plan.execution
            else {
                return Err(ApiError::bad_request(
                    "three-input join checkpoint execution does not match its runtime kind",
                ));
            };
            return Ok(Some(vec![SupportedAggregateOutput {
                function: LogicalPlanAggregateFunctionV1::Count,
                input_column_id: None,
                input_relation_side: None,
                input_expression: None,
                output_column_id: plan.count_output_column_id,
            }]));
        }
        Some("tumbling_event_time_aggregate") => {
            let Some(plan) = payload.get("plan").filter(|plan| !plan.is_null()) else {
                return Err(ApiError::bad_request(
                    "tumbling_event_time_aggregate checkpoint is missing its admitted plan",
                ));
            };
            let plan: SupportedTumblingWindowPlan = serde_json::from_value(plan.clone())
                .map_err(|source| ApiError::bad_request(source.to_string()))?;
            return Ok(Some(plan.aggregate_outputs));
        }
        Some("single_key_sum_count") => {
            let Some(plan) = payload.get("plan").filter(|plan| !plan.is_null()) else {
                return Err(ApiError::bad_request(
                    "single_key_sum_count checkpoint is missing its admitted plan",
                ));
            };
            let plan: SupportedViewPlan = serde_json::from_value(plan.clone())
                .map_err(|source| ApiError::bad_request(source.to_string()))?;
            return Ok(Some(supported_view_plan_aggregate_outputs(&plan)));
        }
        Some(kind) => {
            return Err(ApiError::bad_request(format!(
                "unsupported standing runtime checkpoint kind `{kind}`"
            )))
        }
        None => {}
    }
    let Some(plan) = payload.get("plan").filter(|plan| !plan.is_null()) else {
        return Ok(None);
    };
    let plan: SupportedViewPlan = serde_json::from_value(plan.clone())
        .map_err(|source| ApiError::bad_request(source.to_string()))?;
    Ok(Some(supported_view_plan_aggregate_outputs(&plan)))
}

fn is_materialized_bag_checkpoint(checkpoint: &RuntimeCheckpoint) -> bool {
    checkpoint
        .state_payload
        .as_ref()
        .and_then(|state| {
            state
                .payload
                .project(&["runtime_kind", "plan", "logical_plan"])
                .ok()
        })
        .and_then(|state| {
            state
                .get("runtime_kind")
                .and_then(Value::as_str)
                .map(str::to_string)
        })
        .is_some_and(|kind| {
            matches!(
                kind.as_str(),
                "generic_set_ops_v1" | "typed_join_project_v1"
            )
        })
}
pub(super) struct ActiveViewBackfillStepOutcome {
    active: ActiveMaterializedView,
    replay: StandingRuntimeBackfillReplayOutcome,
}

pub(super) async fn run_view_backfill_step(
    state: &ApiState,
    view_id: &str,
    batch_limit: Option<usize>,
    range: Option<&BackfillRangeRequest>,
    scope: Option<&BackfillScopeRequest>,
) -> Result<BackfillViewResponse, ApiError> {
    let active = view_dependencies::read_active_from_meta(state, view_id).await?;
    let outcome = run_active_view_backfill_step(state, active, batch_limit, range, scope).await?;
    let progress = committed_backfill_progress(state, &outcome.active).await?;
    Ok(backfill_view_response(
        &outcome.active,
        if outcome.replay.remaining_batches == 0 {
            "completed"
        } else {
            "advanced"
        },
        "sync",
        outcome.replay.applied_batches,
        outcome.replay.remaining_batches,
        progress,
        state.experimental_advanced_view_features,
    ))
}

pub(super) async fn run_active_view_backfill_step(
    state: &ApiState,
    active: ActiveMaterializedView,
    batch_limit: Option<usize>,
    range: Option<&BackfillRangeRequest>,
    scope: Option<&BackfillScopeRequest>,
) -> Result<ActiveViewBackfillStepOutcome, ApiError> {
    state.require_local_materialization()?;
    let relations = active
        .spec
        .input_relations
        .iter()
        .map(|input| (input.relation_id.as_str(), input.relation_version.as_str()))
        .collect::<BTreeSet<_>>();
    let mut _relation_guards = Vec::new();
    for (relation_id, relation_version) in relations {
        _relation_guards.push(
            state
                .relation_operation_lock(relation_id, relation_version)?
                .lock_owned()
                .await,
        );
    }
    upgrade_existing_published_bootstrap(state, &active).await?;
    let published_replay = replay_existing_published_commits(state, &active, batch_limit).await?;
    if published_replay.remaining_batches != 0 {
        return Ok(ActiveViewBackfillStepOutcome {
            active,
            replay: published_replay,
        });
    }
    if view_query_availability(&active.lifecycle) {
        let progress = committed_backfill_progress(state, &active).await?;
        if progress.remaining_batches != 0
            && batch_limit.is_some_and(|limit| published_replay.applied_batches >= limit)
        {
            return Ok(ActiveViewBackfillStepOutcome {
                active,
                replay: StandingRuntimeBackfillReplayOutcome {
                    applied_batches: published_replay.applied_batches,
                    remaining_batches: progress.remaining_batches,
                },
            });
        }
        if progress.remaining_batches == 0 {
            if let Some(identity) = active_standing_runtime_identity(&active) {
                activate_authoritative_view_bootstrap(state, identity, &active.spec.view_id)
                    .await?;
            }
            return Ok(ActiveViewBackfillStepOutcome {
                active,
                replay: published_replay,
            });
        }
    } else if !view_has_backfill_required_lag(&active) {
        ensure_view_execution_allowed(&active)?;
        return Ok(ActiveViewBackfillStepOutcome {
            active,
            replay: StandingRuntimeBackfillReplayOutcome::default(),
        });
    }
    let Some(identity) = active_standing_runtime_identity(&active) else {
        return Err(ApiError::service_unavailable(format!(
            "standing_runtime_not_deployed: view `{}` is backfill pending but has no runtime binding",
            active.spec.view_id
        )));
    };
    let replay_plan = if state
        .standing_runtime(identity, &active.spec.view_id)?
        .is_some()
    {
        read_latest_standing_runtime_checkpoint(state, identity, &active.spec.view_id)
            .await?
            .as_ref()
            .map(standing_runtime_replay_plan_from_record_ref)
            .unwrap_or_default()
    } else {
        ensure_standing_runtime_for_active_view(state, &active)
            .await?
            .unwrap_or_default()
    };
    let mut replay = replay_committed_ingest_into_standing_runtime_limited(
        state,
        &active,
        &replay_plan,
        batch_limit.map(|limit| limit.saturating_sub(published_replay.applied_batches)),
        range,
        scope,
    )
    .await?;
    replay.applied_batches += published_replay.applied_batches;
    if range.is_none() && scope.is_none() && replay.remaining_batches == 0 {
        activate_authoritative_view_bootstrap(state, identity, &active.spec.view_id).await?;
    }

    let refreshed = view_dependencies::read_active_from_meta(state, &active.spec.view_id).await?;
    Ok(ActiveViewBackfillStepOutcome {
        active: refreshed,
        replay,
    })
}

async fn replay_existing_published_commits(
    state: &ApiState,
    active: &ActiveMaterializedView,
    batch_limit: Option<usize>,
) -> Result<StandingRuntimeBackfillReplayOutcome, ApiError> {
    if batch_limit == Some(0) {
        return Err(ApiError::bad_request(
            "backfill batch_limit must be a positive integer",
        ));
    }
    let mut outcome = StandingRuntimeBackfillReplayOutcome::default();
    if !active
        .runtime
        .as_ref()
        .is_some_and(view_has_published_view_inputs)
    {
        return Ok(outcome);
    }
    let identity = active_standing_runtime_identity(active)
        .ok_or_else(|| ApiError::bad_request("consumer runtime identity missing"))?;
    // Hold one owner lease across the checkpoint/cursor reads and every
    // producer artifact traversal so a foreign replica never starts replay.
    let lease =
        owner_lease::BackfillOwnerLease::start(state, identity, &active.spec.view_id).await?;
    lease.ensure_owned()?;
    let Some(record) =
        read_latest_standing_runtime_checkpoint(state, identity, &active.spec.view_id).await?
    else {
        return Ok(outcome);
    };
    for input in consumer_direct_view_inputs(active, &record)? {
        lease.ensure_owned()?;
        let mut cursor = input.cursor;
        let commits = view_dependencies::read_validated_producer_commits_after_cursor_with_lease(
            state,
            &input.published_relation,
            &cursor,
            &lease,
        )
        .await?;
        for commit in commits {
            if batch_limit.is_some_and(|limit| outcome.applied_batches >= limit) {
                outcome.remaining_batches += 1;
                continue;
            }
            lease.ensure_owned()?;
            apply_validated_producer_commit_to_consumer(
                state,
                active,
                &input.published_relation,
                &cursor.input_edge,
                &cursor,
                &commit,
            )
            .await?;
            cursor.output_epoch = commit.logical_epoch;
            cursor.commit_digest = commit.commit_digest;
            outcome.applied_batches += 1;
        }
    }
    Ok(outcome)
}

// Legacy JSON checkpoints still use the established proof/hydration readers.
// This request-local store bounds their reads before JSON decoding and charges
// the preceding native-format probe, including warm metadata cache hits.
#[derive(Clone, Debug)]
struct LegacyQueryStore {
    inner: Arc<dyn ObjectStore>,
    policy: QueryPolicy,
    usage: Arc<Mutex<LegacyReadUsage>>,
}
#[derive(Debug)]
struct LegacyReadUsage {
    requests: usize,
    bytes: u64,
    files: BTreeSet<String>,
    exceeded: bool,
}
impl std::fmt::Display for LegacyQueryStore {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "LegacyQueryStore({})", self.inner)
    }
}
impl LegacyQueryStore {
    fn failure() -> object_store::Error {
        object_store::Error::Generic {
            store: "legacy materialized query",
            source: Box::new(std::io::Error::other(
                "legacy materialized read exceeds query source budget",
            )),
        }
    }
    fn charge(
        &self,
        path: Option<&object_store::path::Path>,
        bytes: u64,
        request: bool,
    ) -> object_store::Result<()> {
        let mut usage = self.usage.lock().unwrap();
        if request {
            usage.requests = usage.requests.saturating_add(1);
        }
        usage.bytes = usage.bytes.saturating_add(bytes);
        if let Some(path) = path {
            // Scan files are output pages, as in the native reader. State
            // hydration remains charged against requests and bytes.
            if path
                .as_ref()
                .starts_with("v1/standing-runtime-output-pages/")
            {
                usage.files.insert(path.to_string());
            }
        }
        if self
            .policy
            .max_object_requests
            .is_some_and(|n| usage.requests > n)
            || self
                .policy
                .max_scan_files
                .is_some_and(|n| usage.files.len() > n)
            || self.policy.max_scan_bytes.is_some_and(|n| usage.bytes > n)
            || self
                .policy
                .memory_limit_bytes
                .is_some_and(|n| usage.bytes.saturating_mul(16) > n)
        {
            usage.exceeded = true;
            return Err(Self::failure());
        }
        Ok(())
    }
}
#[async_trait::async_trait]
impl ObjectStore for LegacyQueryStore {
    async fn put_opts(
        &self,
        path: &object_store::path::Path,
        payload: object_store::PutPayload,
        opts: object_store::PutOptions,
    ) -> object_store::Result<object_store::PutResult> {
        self.inner.put_opts(path, payload, opts).await
    }
    async fn put_multipart_opts(
        &self,
        path: &object_store::path::Path,
        opts: object_store::PutMultipartOptions,
    ) -> object_store::Result<Box<dyn object_store::MultipartUpload>> {
        self.inner.put_multipart_opts(path, opts).await
    }
    async fn get_opts(
        &self,
        path: &object_store::path::Path,
        opts: object_store::GetOptions,
    ) -> object_store::Result<object_store::GetResult> {
        use futures::StreamExt;
        self.charge(Some(path), 0, true)?;
        let result = self.inner.get_opts(path, opts).await?;
        let meta = result.meta.clone();
        let range = result.range.clone();
        let attributes = result.attributes.clone();
        let extensions = result.extensions.clone();
        // Object metadata rejects oversized bodies before consuming the stream.
        self.charge(None, range.end.saturating_sub(range.start), false)?;
        let mut stream = result.into_stream();
        let mut bytes = Vec::new();
        while let Some(chunk) = stream.next().await {
            let chunk = chunk?;
            let next = bytes
                .len()
                .checked_add(chunk.len())
                .ok_or_else(Self::failure)?;
            if next as u64 > range.end.saturating_sub(range.start) {
                self.usage.lock().unwrap().exceeded = true;
                return Err(Self::failure());
            }
            bytes.extend_from_slice(&chunk);
        }
        Ok(object_store::GetResult {
            payload: object_store::GetResultPayload::Stream(Box::pin(futures::stream::once(
                async move { Ok(bytes::Bytes::from(bytes)) },
            ))),
            meta,
            range,
            attributes,
            extensions,
        })
    }
    fn list(
        &self,
        prefix: Option<&object_store::path::Path>,
    ) -> futures::stream::BoxStream<'static, object_store::Result<object_store::ObjectMeta>> {
        if let Err(error) = self.charge(None, 0, true) {
            return Box::pin(futures::stream::once(async move { Err(error) }));
        }
        let budget = self.clone();
        let stream = self.inner.list(prefix);
        Box::pin(futures::stream::try_unfold(
            (stream, budget, 0usize),
            |(mut stream, budget, entries)| async move {
                use futures::TryStreamExt;
                // ObjectStore does not expose provider LIST page requests. Charge
                // each poll conservatively, including the terminating poll.
                budget.charge(None, 0, true)?;
                let Some(meta) = stream.try_next().await? else {
                    return Ok(None);
                };
                let entries = entries.saturating_add(1);
                if entries > DEFAULT_MAX_STANDING_RUNTIME_STATE_PAYLOAD_BYTES / 1024
                    || meta.location.as_ref().len()
                        > DEFAULT_MAX_STANDING_RUNTIME_STATE_PAYLOAD_BYTES
                {
                    budget.usage.lock().unwrap().exceeded = true;
                    return Err(Self::failure());
                }
                Ok(Some((meta, (stream, budget, entries))))
            },
        ))
    }
    fn delete_stream(
        &self,
        paths: futures::stream::BoxStream<'static, object_store::Result<object_store::path::Path>>,
    ) -> futures::stream::BoxStream<'static, object_store::Result<object_store::path::Path>> {
        self.inner.delete_stream(paths)
    }
    async fn list_with_delimiter(
        &self,
        prefix: Option<&object_store::path::Path>,
    ) -> object_store::Result<object_store::ListResult> {
        self.charge(None, 0, true)?;
        self.inner.list_with_delimiter(prefix).await
    }
    async fn copy_opts(
        &self,
        from: &object_store::path::Path,
        to: &object_store::path::Path,
        opts: object_store::CopyOptions,
    ) -> object_store::Result<()> {
        self.inner.copy_opts(from, to, opts).await
    }
}

// The explicit arguments preserve the already charged probe and the admitted
// output schema without reloading admission metadata or changing SQL semantics.
#[allow(clippy::too_many_arguments)]
pub(super) async fn legacy_materialized_page(
    state: &ApiState,
    view_id: &str,
    identity: &StandingProgramIdentity,
    output_id: &str,
    schema: &RelationSchema,
    mut request: SnapshotPageRequest,
    complete_sql: bool,
    policy: QueryPolicy,
    metadata_bytes: u64,
    metadata_requests: usize,
) -> Result<MaterializedViewPage, ApiError> {
    if complete_sql {
        if request.page_token.is_some() {
            return Err(ApiError::bad_request("SQL cannot use a raw page cursor"));
        }
        request.max_rows = None;
    }
    let store = Arc::new(LegacyQueryStore {
        inner: state.store.clone(),
        policy,
        usage: Arc::new(Mutex::new(LegacyReadUsage {
            requests: metadata_requests,
            bytes: metadata_bytes,
            files: BTreeSet::new(),
            exceeded: false,
        })),
    });
    store.charge(None, 0, false).map_err(|_| {
        ApiError::bad_request("legacy materialized read exceeds query source budget")
    })?;
    let mut bounded = state.clone();
    bounded.store = store.clone();
    // Compressed state can be much larger than its fetched bytes. Enforce the
    // query memory allowance on the decoded body before Arrow allocates it.
    if let Some(memory_bytes) = policy.memory_limit_bytes {
        bounded.max_standing_runtime_state_payload_bytes = bounded
            .max_standing_runtime_state_payload_bytes
            // State length already charges expanded typed nodes and strings.
            // Reserve compressed copies, Arrow buffers and restored state together.
            .min(usize::try_from(memory_bytes.saturating_sub(16 * 1024) / 8).unwrap_or(usize::MAX));
    }
    let cache_hit_store = store.clone();
    bounded.materialized_read_cache_hit_accountant = Some(Arc::new(move |path, bytes| {
        let path = ObjectPath::from(path.to_string());
        cache_hit_store
            .charge(Some(&path), bytes, true)
            .map_err(ApiError::bad_request)
    }));
    let result = async {
        let expected_head = match &state.meta_store {
            Some(meta) => meta
                .read_standing_runtime_checkpoint(
                    &identity.tenant_id,
                    &identity.program_id,
                    view_id,
                )
                .await
                .map_err(meta_error_to_api)?,
            None => None,
        };
        let record = read_latest_standing_runtime_checkpoint(&bounded, identity, view_id)
            .await?
            .ok_or_else(|| {
                ApiError::service_unavailable(format!(
                    "MATERIALIZATION_LAG: view `{view_id}` is not fully materialized; materialized checkpoint is unavailable"
                ))
            })?;
        let published = if let Some(manifest) =
            standing_runtime_checkpoint_output_manifest(&bounded, &record, output_id).await?
        {
            if manifest.checkpoint_key != record.checkpoint_key
                || manifest.logical_epoch != record.checkpoint.logical_epoch
                || manifest.checkpoint_content_hash != record.checkpoint.state_root.content_hash
            {
                return Err(ApiError::bad_request(
                    "legacy manifest is not bound to the current checkpoint",
                ));
            }
            standing_runtime_published_output_from_manifest_page(&bounded, &manifest).await?
        } else {
            // A checkpoint-only publication has one logical output source.
            // Hydration is metadata for a paged publication, but here the
            // checkpoint itself supplies the scanned rows.
            store.usage.lock().unwrap().files.insert(record.checkpoint_key.clone());
            store.charge(None, 0, false).map_err(ApiError::bad_request)?;
            serde_json::from_value(
                standing_runtime_checkpoint_published_output(&record.checkpoint)
                    .ok_or_else(|| ApiError::conflict("materialized output is unavailable"))?,
            )
            .map_err(ApiError::bad_request)?
        };
        let aggregates =
            standing_runtime_output_aggregate_outputs_for_checkpoint(&record.checkpoint)?;
        // Reject BAG expansion before the runtime allocates repeated Arrow rows.
        let fixed_bytes = fixed_binary_delta_bytes(schema, &published, state.max_standing_runtime_expansion_bytes)?;
        let expanded = published.records().iter().try_fold(0u64, |n, row| {
            let bytes = serde_json::to_vec(row)
                .map_err(ApiError::bad_request)?
                .len() as u64;
            let copies = u64::try_from(row.weight.max(0)).map_err(ApiError::bad_request)?;
            n.checked_add(bytes.saturating_mul(copies))
                .ok_or_else(|| ApiError::bad_request("legacy expansion size overflow"))
        })?;
        let retained = store.usage.lock().unwrap().bytes.saturating_mul(16);
        if policy
            .memory_limit_bytes
            .is_some_and(|n| retained.saturating_add(expanded.saturating_mul(16)).saturating_add(fixed_bytes) > n)
        {
            return Err(ApiError::bad_request(
                "legacy materialized expansion exceeds query memory budget",
            ));
        }
        let page =
            velorix_runtime::materialized_view_runtime::materialized_delta_to_page_with_checkpoint(
            schema,
            &published,
            ScopedViewId {
                tenant_id: identity.tenant_id.clone(),
                program_id: identity.program_id.clone(),
                view_id: output_id.into(),
            },
            record.checkpoint.logical_epoch,
            request,
            aggregates.as_deref(),
            &record.checkpoint,
        )
        .map_err(ApiError::bad_request)?;
        let retained = store.usage.lock().unwrap().bytes.saturating_mul(16);
        let arrays = page
            .batches
            .iter()
            .try_fold(0u64, |n, b| n.checked_add(b.get_array_memory_size() as u64))
            .ok_or_else(|| ApiError::bad_request("legacy query memory size overflow"))?;
        if policy
            .memory_limit_bytes
            .is_some_and(|n| retained.saturating_add(arrays) > n)
        {
            return Err(ApiError::bad_request(
                "legacy materialized expansion exceeds query memory budget",
            ));
        }
        // Preserve a single head across descriptor, state and page reads.
        if let Some(meta) = &state.meta_store {
            let current = meta
                .read_standing_runtime_checkpoint(
                    &identity.tenant_id,
                    &identity.program_id,
                    view_id,
                )
                .await
                .map_err(meta_error_to_api)?;
            if current != expected_head
                || current.as_ref().is_none_or(|p| {
                    p.checkpoint_key != record.checkpoint_key
                        || p.logical_epoch != record.checkpoint.logical_epoch
                        || p.content_hash != record.checkpoint.state_root.content_hash
                })
            {
                return Err(ApiError::conflict(
                    "materialized output head changed during legacy paging",
                ));
            }
        } else {
            let mut requests = 0;
            let current = materialized_output_pages::discover_checkpoint_head(
                &bounded,
                identity,
                view_id,
                QueryPolicy::default(),
                &mut requests,
            )
            .await?;
            if current.is_none_or(|(path, parts)| {
                path != record.checkpoint_key
                    || parts.logical_epoch != record.checkpoint.logical_epoch
                    || parts.content_hash != record.checkpoint.state_root.content_hash
            }) {
                return Err(ApiError::conflict(
                    "materialized output head changed during legacy paging",
                ));
            }
        }
        Ok(page)
    }
    .await;
    if store.usage.lock().unwrap().exceeded {
        return Err(ApiError::bad_request(
            "legacy materialized read exceeds query source budget",
        ));
    }
    result
}

#[cfg(test)]
mod multi_demand_cut_tests {
    use super::*;
    use demand_materialization::{DemandCheckpoint, DemandOrder, DemandOutcome};

    fn sealed(cuts: &[(&str, &str)]) -> DemandCheckpoint {
        DemandCheckpoint {
            schema_version: 1,
            spec_hash: "spec".into(),
            plan_hash: "plan".into(),
            output_schema_hash: "schema".into(),
            paused: false,
            order: DemandOrder::Forward,
            artifacts: BTreeMap::new(),
            certificates: Vec::new(),
            full_complete: true,
            root_cuts: Some(
                cuts.iter()
                    .map(|(id, cut)| ((*id).to_owned(), stable_bytes_hash(cut.as_bytes())))
                    .collect(),
            ),
            event_time_replay_id: None,
            event_time_output_readiness: Vec::new(),
        }
    }

    fn completed(epoch: u64) -> DemandOutcome {
        DemandOutcome {
            checkpoint_epoch: Some(epoch),
            work_units: 1,
            status: "complete".into(),
            complete: true,
            processed_rows: 2,
            read_bytes: 100,
            remaining_rows: 0,
            dependency_mode: "full_closure".into(),
            buffered_resident: false,
            remote_owner_endpoint: None,
            checkpoint_record: None,
        }
    }

    #[tokio::test]
    async fn shared_root_advance_between_pins_returns_202_without_rows() {
        let mut roots = BTreeMap::new();
        let first = sealed(&[("orders", "before")]);
        let unrelated = sealed(&[("customers", "stable")]);
        let later = sealed(&[("customers", "stable"), ("orders", "after")]);
        for progress in [&first, &unrelated] {
            assert!(check_multi_demand_cut(&mut roots, progress, completed(7))
                .unwrap()
                .is_none());
        }
        // Even equal view-local epochs cannot make these physical cuts agree.
        let response = check_multi_demand_cut(&mut roots, &later, completed(7))
            .unwrap()
            .unwrap();
        assert_eq!(response.status(), StatusCode::ACCEPTED);
        let bytes = axum::body::to_bytes(response.into_body(), 4096)
            .await
            .unwrap();
        let body: Value = serde_json::from_slice(&bytes).unwrap();
        assert!(body.get("rows").is_none());
        let pending = &body["materialization"];
        assert_eq!(pending["status"], "dependency_pending");
        assert_eq!(pending["complete"], false);
        assert!(pending["checkpoint_epoch"].is_null());
        assert_eq!(pending["read_bytes"], 100);

        // A fresh request can succeed at different epochs after catch-up.
        let mut retry = BTreeMap::new();
        let caught_up = sealed(&[("orders", "after")]);
        for (progress, epoch) in [(&caught_up, 8), (&later, 7)] {
            assert!(
                check_multi_demand_cut(&mut retry, progress, completed(epoch))
                    .unwrap()
                    .is_none()
            );
        }
    }

    #[test]
    fn partial_and_missing_proofs_are_not_source_free() {
        let mut roots = BTreeMap::new();
        let mut progress = sealed(&[]);
        assert!(check_multi_demand_cut(&mut roots, &progress, completed(1))
            .unwrap()
            .is_none());
        progress.root_cuts = None;
        let error = check_multi_demand_cut(&mut roots, &progress, completed(2)).unwrap_err();
        assert_eq!(error.status, StatusCode::CONFLICT);
        progress.full_complete = false;
        let pending = check_multi_demand_cut(&mut roots, &progress, completed(3))
            .unwrap()
            .unwrap();
        assert_eq!(pending.status(), StatusCode::ACCEPTED);
        // Even a retained map from a previous seal cannot certify partial work.
        progress.root_cuts = sealed(&[("orders", "old")]).root_cuts;
        let pending = check_multi_demand_cut(&mut roots, &progress, completed(4))
            .unwrap()
            .unwrap();
        assert_eq!(pending.status(), StatusCode::ACCEPTED);
        assert!(roots.is_empty());
    }
}
