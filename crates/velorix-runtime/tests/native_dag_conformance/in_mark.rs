use super::*;
use arrow::array::BooleanArray;
use datafusion::prelude::SessionConfig;
use velorix_core::{
    arrow_state::ArrowState,
    standing_program::{EventTimeStateRef, EventTimeStateRequest},
    view_contract::SqlDataType,
    view_plan::{
        generic_dag::{GenericDagJoinKindV1, GenericDagNodeKindV1},
        validate_supported_semi_anti_join_sql, SupportedSemiAntiJoinKindV1, ViewPlanError,
    },
};
use velorix_runtime::materialized_view_runtime::{
    create_standing_runtime_with_logical_plan_and_catalogs_with_limits,
    datafusion_scalar_expr::try_plan_datafusion_generic_dag_view,
    restore_standing_runtime_with_limits,
};

// (row id, nullable key, signed multiplicity). Only the oracle expands copies.
type Input = (i64, Option<i64>, i64);
type Phase<'a> = (&'a [Input], &'a [Input], [Option<bool>; 3]);
type Bag = BTreeMap<(i64, Option<i64>, Option<bool>), i64>;
const IN: &str = "k IN (SELECT k FROM choices WHERE id > 0)";
const NOT_IN: &str = "k NOT IN (SELECT k FROM choices WHERE id > 0)";

fn catalogs() -> [VelorixRelationCatalogV1; 2] {
    ["probes", "choices"].map(|name| {
        df_dag_catalog(
            name,
            &[
                ("id", ArrowPhysicalTypeV1::Int64, false),
                ("k", ArrowPhysicalTypeV1::Int64, true),
            ],
        )
    })
}

fn rows(input: &[Input]) -> RecordBatch {
    RecordBatch::try_new(
        Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("k", DataType::Int64, true),
            Field::new("velorix_weight", DataType::Int64, false),
        ])),
        vec![
            Arc::new(Int64Array::from_iter_values(input.iter().map(|r| r.0))),
            Arc::new(Int64Array::from_iter(input.iter().map(|r| r.1))),
            Arc::new(Int64Array::from_iter_values(input.iter().map(|r| r.2))),
        ],
    )
    .unwrap()
}

fn input(catalog: &VelorixRelationCatalogV1, offset: u64, changes: &[Input]) -> RelationInputBatch {
    let name = &catalog.relation_schema.relation_id;
    RelationInputBatch::source_relation(
        name.clone(),
        "v1".into(),
        format!("{name}-stream"),
        0,
        catalog.schema_fingerprint.to_string(),
        offset,
        offset + changes.len() as u64,
        None,
        vec![rows(changes)],
    )
}

async fn runtime(
    sql: &str,
    catalogs: &[VelorixRelationCatalogV1],
    limits: RuntimeResourceLimits,
) -> Result<Box<dyn StandingProgramRuntime + Send>, Box<dyn Error + Send + Sync>> {
    let logical = try_plan_datafusion_generic_dag_view(sql, catalogs, "view", limits)
        .await?
        .unwrap_or_else(|| panic!("not admitted: {sql}"));
    let VelorixLogicalViewExecutionV1::NativeDag { plan, .. } = &logical.execution else {
        panic!("not NativeDag: {sql}");
    };
    let mut joins = plan
        .nodes
        .iter()
        .filter(|n| matches!(&n.kind, GenericDagNodeKindV1::Join { .. }));
    let join = joins.next().expect("missing IN join");
    assert!(joins.next().is_none(), "unexpected extra join: {sql}");
    let GenericDagNodeKindV1::Join {
        left,
        join_kind: GenericDagJoinKindV1::LeftInMark,
        left_keys,
        right_keys,
        filter_sql: None,
        filter_backend_id: None,
        ..
    } = &join.kind
    else {
        panic!("expected a dedicated IN mark without a residual: {sql}");
    };
    assert_eq!((left_keys.len(), right_keys.len()), (1, 1));
    let lhs = plan.nodes.iter().find(|n| &n.node_id == left).unwrap();
    let (mark, prefix) = join.fields.split_last().unwrap();
    assert_eq!(prefix.len(), lhs.fields.len());
    for (actual, expected) in prefix.iter().zip(&lhs.fields) {
        assert_eq!(actual.name, expected.name);
        assert_eq!(actual.data_type, expected.data_type);
        assert_eq!(actual.nullable, expected.nullable);
        assert_eq!(actual.physical_arrow_type, expected.physical_arrow_type);
    }
    assert_eq!(mark.data_type, SqlDataType::Bool);
    assert!(mark.nullable);
    let output = plan.output_schema.clone();
    let inputs = catalogs
        .iter()
        .map(catalog_input_relation_schema)
        .collect::<Result<Vec<_>, _>>()?;
    let mut id = identity(sql, &catalogs[0], &output);
    id.input_catalog_hash = stable_bytes_hash(&serde_json::to_vec(&inputs)?);
    Ok(
        create_standing_runtime_with_logical_plan_and_catalogs_with_limits(
            &id,
            catalogs,
            logical,
            &inputs,
            &[output],
            limits,
        )?,
    )
}

fn read_rows(batches: &[RecordBatch], projection: bool) -> Bag {
    let mut bag = Bag::new();
    for batch in batches {
        assert_eq!(batch.num_columns(), if projection { 3 } else { 2 });
        let ids = batch
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        let keys = batch
            .column(1)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        let hits = projection.then(|| {
            batch
                .column(2)
                .as_any()
                .downcast_ref::<BooleanArray>()
                .unwrap()
        });
        for (i, (id, key)) in ids.iter().zip(keys.iter()).enumerate() {
            let hit = hits.filter(|a| a.is_valid(i)).map(|a| a.value(i));
            *bag.entry((id.unwrap(), key, hit)).or_default() += 1;
        }
    }
    bag
}

fn snapshot(
    rt: &dyn StandingProgramRuntime,
    epoch: u64,
    projection: bool,
) -> Result<Bag, Box<dyn Error + Send + Sync>> {
    let page = rt.materialized_view_page(
        ScopedViewId {
            tenant_id: "conformance".into(),
            program_id: "native-dag".into(),
            view_id: "view".into(),
        },
        SnapshotPageRequest::default(),
    )?;
    assert_eq!(page.logical_epoch, epoch);
    assert!(page.next_page_token.is_none());
    Ok(read_rows(&page.batches, projection))
}

enum Query {
    Project(&'static str),
    Filter(&'static str),
}

async fn check(query: Query, predicate: fn(i64, Option<bool>) -> Option<bool>) -> TestResult {
    let projection = matches!(query, Query::Project(_));
    let sql = match query {
        Query::Project(expr) => format!("SELECT id, k, {expr} AS hit FROM probes"),
        Query::Filter(expr) => format!("SELECT id, k FROM probes WHERE {expr}"),
    };
    let catalogs = catalogs();
    let mut rt = runtime(&sql, &catalogs, Default::default()).await?;
    let mut sources = [Vec::<Input>::new(), Vec::new()];
    let mut offsets = [0, 0];
    let mut published = Bag::new();

    // Independent SQL truth table: IN for keys (10, 20, NULL), respectively.
    // id=0 choices must never participate, even when they are the only rows.
    const T: Option<bool> = Some(true);
    const F: Option<bool> = Some(false);
    const U: Option<bool> = None;
    let phases: &[Phase<'_>] = &[
        (
            &[(1, Some(10), 2), (2, Some(20), 1), (3, None, 1)],
            &[],
            [F, F, F],
        ),
        (&[], &[(0, None, 1), (0, Some(20), 1)], [F, F, F]),
        (&[], &[(5, Some(10), 1), (9, Some(10), 1)], [T, F, U]),
        (&[(4, Some(10), 1)], &[(6, None, 2)], [T, U, U]),
        (&[], &[(5, Some(10), -1), (6, None, -1)], [T, U, U]),
        (&[(1, Some(10), -1)], &[(9, Some(10), -1)], [U, U, U]),
        (&[], &[(7, Some(20), 1)], [U, T, U]),
        (&[], &[(6, None, -1)], [F, T, U]),
        (&[(3, None, -1)], &[(7, Some(20), -1)], [F, F, F]),
        (&[(3, None, 2)], &[], [F, F, F]),
        (&[], &[(8, None, 2)], [U, U, U]),
        (&[(3, None, -2), (10, None, 1)], &[], [U, U, U]),
        (&[], &[(8, None, -2)], [F, F, F]),
    ];
    for (index, &(left, right, marks)) in phases.iter().enumerate() {
        let epoch = index as u64 + 1;
        let key = EpochIdempotencyKey::new(format!("in-{epoch}"))?;
        let mut changes = Vec::new();
        for (side, updates) in [left, right].into_iter().enumerate() {
            if updates.is_empty() {
                continue;
            }
            changes.push(input(&catalogs[side], offsets[side], updates));
            offsets[side] += updates.len() as u64;
            let source = &mut sources[side];
            for &(id, k, weight) in updates {
                let row = (id, k, 1);
                for _ in 0..weight.unsigned_abs() {
                    if weight > 0 {
                        source.push(row);
                    } else {
                        let pos = source.iter().position(|r| *r == row).unwrap();
                        source.swap_remove(pos);
                    }
                }
            }
        }
        let mut expected = Bag::new();
        for &(id, k, _) in &sources[0] {
            let mark = match k {
                Some(10) => marks[0],
                Some(20) => marks[1],
                None => marks[2],
                _ => unreachable!(),
            };
            let result = predicate(id, mark);
            if projection || result == T {
                *expected
                    .entry((id, k, if projection { result } else { None }))
                    .or_default() += 1;
            }
        }

        let ctx = SessionContext::new_with_config(SessionConfig::new().with_target_partitions(1));
        for (catalog, source) in catalogs.iter().zip(&sources) {
            ctx.register_batch(
                &catalog.relation_schema.relation_id,
                rows(source).project(&[0, 1])?,
            )?;
        }
        let df = ctx.sql(&sql).await?.collect().await?;
        assert_eq!(
            read_rows(&df, projection),
            expected,
            "DF56 epoch {epoch}: {sql}"
        );

        let commit = rt.apply_changes_delta_only(epoch, key.clone(), changes.clone())?;
        assert_eq!(commit.logical_epoch, epoch);
        assert!(commit.output_batches.is_empty());
        for delta in commit.output_deltas {
            assert_eq!(delta.view_id, "view");
            if matches!(epoch, 2 | 5) {
                assert!(
                    delta.delta.records().is_empty(),
                    "filtered or duplicate-only RHS change emitted rows at epoch {epoch}: {sql}"
                );
            }
            for record in delta.delta.records() {
                let row = record.value.as_json();
                let id = row["id"].as_i64().unwrap();
                let k = serde_json::from_value(row.get("k").unwrap().clone())?;
                let hit = if projection {
                    serde_json::from_value(row.get("hit").unwrap().clone())?
                } else {
                    None
                };
                *published.entry((id, k, hit)).or_default() += record.weight;
            }
        }
        published.retain(|_, count| *count != 0);
        assert_eq!(published, expected, "signed deltas epoch {epoch}: {sql}");
        assert_eq!(
            snapshot(rt.as_ref(), epoch, projection)?,
            expected,
            "live epoch {epoch}: {sql}"
        );
        if matches!(epoch, 4 | 8 | 11) {
            rt = restore_standing_runtime(rt.checkpoint()?)?;
            let replay = rt.apply_changes_delta_only(epoch, key, changes)?;
            assert!(replay.output_deltas.is_empty());
            assert_eq!(
                snapshot(rt.as_ref(), epoch, projection)?,
                expected,
                "restore epoch {epoch}: {sql}"
            );
        }
    }
    Ok(())
}

#[tokio::test]
async fn project_in() -> TestResult {
    check(Query::Project(IN), |_, mark| mark).await
}

#[tokio::test]
async fn project_not_in() -> TestResult {
    check(Query::Project(NOT_IN), |_, mark| mark.map(|hit| !hit)).await
}

#[tokio::test]
async fn where_in() -> TestResult {
    check(Query::Filter(IN), |_, mark| mark).await
}

#[tokio::test]
async fn where_not_in() -> TestResult {
    check(Query::Filter(NOT_IN), |_, mark| mark.map(|hit| !hit)).await
}

// A bag-only probe catalog would bypass specialization even without the guards.
fn keyed_probes() -> [VelorixRelationCatalogV1; 2] {
    let [probes, choices] = catalogs();
    let mut schema = probes.relation_schema;
    schema.primary_key_column_ids = vec!["id".into()];
    schema.columns[0].semantic_role = RelationSemanticRoleV1::PrimaryKey;
    let probes = VelorixRelationCatalogV1::from_relation_schema(
        schema,
        CATALOG_GENERIC_INCREMENTAL_ADAPTER_ID.into(),
    )
    .unwrap();
    [probes, choices]
}

fn assert_skips_specialization(sql: &str, sources: &[VelorixRelationCatalogV1]) {
    assert!(
        matches!(
            validate_supported_semi_anti_join_sql(sql, sources),
            Err(ViewPlanError::UnsupportedShape { .. })
        ),
        "{sql}"
    );
    // The synchronous schema probe must also decline so the DataFusion
    // admission path gets the original, unmodified SQL.
    assert!(
        infer_generic_dag_output_columns(sql, sources).is_err(),
        "{sql}"
    );
}

#[test]
fn non_null_not_in_still_requires_distinct_aliases_and_an_rhs_payload() -> TestResult {
    // Neither rejection can be explained by the existing nullable NOT IN guard.
    let mut sources = keyed_probes();
    let plain = "SELECT x.id, x.k FROM probes x WHERE x.id NOT IN (SELECT c.id FROM choices c)";
    let shadowed = "SELECT x.id, x.k FROM probes x WHERE x.id NOT IN (SELECT X.id FROM choices X)";
    let plan = validate_supported_semi_anti_join_sql(plain, &sources)?;
    assert_eq!(plan.join_kind, SupportedSemiAntiJoinKindV1::Anti);
    assert_skips_specialization(shadowed, &sources);
    sources[1] = df_dag_catalog("choices", &[("id", ArrowPhysicalTypeV1::Int64, false)]);
    assert_skips_specialization(plain, &sources);
    Ok(())
}

#[tokio::test]
async fn shadowed_in_aliases_keep_the_probe_and_candidate_in_their_own_scopes() -> TestResult {
    let sources = keyed_probes();
    let plain = "SELECT x.id, x.k FROM probes x WHERE x.k IN (SELECT c.id FROM choices c)";
    let plan = validate_supported_semi_anti_join_sql(plain, &sources)?;
    assert_eq!(plan.join_kind, SupportedSemiAntiJoinKindV1::Semi);
    assert_eq!(plan.left_join_key_column_id, "k");
    assert_eq!(plan.right_join_key_column_id, "id");

    for op in ["IN", "NOT IN"] {
        let sql =
            format!("SELECT x.id, x.k FROM probes x WHERE x.k {op} (SELECT x.id FROM choices x)");
        assert_skips_specialization(&sql, &sources);
        let mut rt = runtime(&sql, &sources, Default::default()).await?;
        // Comparing probes.id to choices.k instead would match row 2.
        let left = [(1, Some(10), 1), (2, Some(20), 1), (3, None, 1)];
        rt.apply_changes_delta_only(
            1,
            EpochIdempotencyKey::new("shadowed")?,
            vec![
                input(&sources[0], 0, &left),
                input(&sources[1], 0, &[(10, Some(2), 1)]),
            ],
        )?;
        let retained = if op == "IN" { 1 } else { 2 };
        assert_eq!(
            snapshot(rt.as_ref(), 1, false)?,
            Bag::from([((retained, Some(retained * 10), None), 1)]),
            "{sql}"
        );
    }
    Ok(())
}

#[tokio::test]
async fn key_only_in_rhs_uses_marks_through_null_and_empty_transitions() -> TestResult {
    let mut sources = keyed_probes();
    sources[1] = df_dag_catalog("choices", &[("k", ArrowPhysicalTypeV1::Int64, true)]);
    let left = [(1, Some(10), 1), (2, Some(20), 1), (3, None, 1)];
    for op in ["IN", "NOT IN"] {
        let sql =
            format!("SELECT p.id, p.k FROM probes p WHERE p.k {op} (SELECT c.k FROM choices c)");
        assert_skips_specialization(&sql, &sources);
        let mut rt = runtime(&sql, &sources, Default::default()).await?;
        let rhs = |offset, updates: &[Input]| {
            let mut batch = input(&sources[1], offset, updates);
            batch.batches[0] = batch.batches[0].project(&[1, 2]).unwrap();
            batch
        };
        rt.apply_changes_delta_only(
            1,
            EpochIdempotencyKey::new("seed")?,
            vec![
                input(&sources[0], 0, &left),
                rhs(0, &[(0, Some(10), 1), (0, None, 1)]),
            ],
        )?;
        let matched = Bag::from([((1, Some(10), None), 1)]);
        let negated = op == "NOT IN";
        let expected = if negated { Bag::new() } else { matched.clone() };
        assert_eq!(snapshot(rt.as_ref(), 1, false)?, expected, "{sql}");
        rt = restore_standing_runtime(rt.checkpoint()?)?;
        rt.apply_changes_delta_only(
            2,
            EpochIdempotencyKey::new("remove-null")?,
            vec![rhs(2, &[(0, None, -1)])],
        )?;
        let expected = if negated {
            Bag::from([((2, Some(20), None), 1)])
        } else {
            matched
        };
        assert_eq!(snapshot(rt.as_ref(), 2, false)?, expected, "{sql}");
        rt.apply_changes_delta_only(
            3,
            EpochIdempotencyKey::new("empty")?,
            vec![rhs(3, &[(0, Some(10), -1)])],
        )?;
        let expected = if negated {
            left.iter().map(|&(id, k, w)| ((id, k, None), w)).collect()
        } else {
            Bag::new()
        };
        assert_eq!(snapshot(rt.as_ref(), 3, false)?, expected, "{sql}");
    }
    Ok(())
}

#[tokio::test]
async fn negated_mark_in_boolean_projection() -> TestResult {
    check(
        Query::Project("id = 3 OR (NOT (k IN (SELECT k FROM choices WHERE id > 0)) AND id <> 2)"),
        |id, mark| match id {
            3 => Some(true),
            2 => Some(false),
            _ => mark.map(|hit| !hit),
        },
    )
    .await
}

#[tokio::test]
async fn where_not_in_is_unknown() -> TestResult {
    check(
        Query::Filter("(k NOT IN (SELECT k FROM choices WHERE id > 0)) IS NULL"),
        |_, mark| Some(mark.is_none()),
    )
    .await
}

#[tokio::test]
async fn rejected_global_null_transition_is_atomic_and_key_can_be_retried() -> TestResult {
    let catalogs = catalogs();
    let limits = RuntimeResourceLimits {
        max_expansion_rows: 64,
        ..Default::default()
    };
    let sql = "SELECT id, k, k IN (SELECT k FROM choices) AS hit FROM probes";
    let mut rt = runtime(sql, &catalogs, limits).await?;
    let mut expected = Bag::new();
    for epoch in 1..=10 {
        let offset = (epoch - 1) * 4;
        let chunk: Vec<_> = (offset..offset + 4)
            .map(|i| {
                let id = i as i64;
                expected.insert((id, Some(id), Some(false)), 1);
                (id, Some(id), 1)
            })
            .collect();
        rt.apply_changes_delta_only(
            epoch,
            EpochIdempotencyKey::new(format!("seed-{epoch}"))?,
            vec![input(&catalogs[0], offset, &chunk)],
        )?;
    }
    // One NULL would retract 40 false marks and publish 40 unknown marks.
    // An invalid signed input and a budget failure must both roll back fully.
    let key = EpochIdempotencyKey::new("retry")?;
    for weight in [-1, 1] {
        let err = rt
            .apply_changes_delta_only(
                11,
                key.clone(),
                vec![input(&catalogs[1], 0, &[(1, None, weight)])],
            )
            .unwrap_err();
        if weight > 0 {
            assert!(err.to_string().contains("row limit"), "{err}");
        }
        assert_eq!(snapshot(rt.as_ref(), 10, true)?, expected);
    }
    // A single non-null key changes only one probe, within the same budget.
    rt.apply_changes_delta_only(11, key, vec![input(&catalogs[1], 0, &[(1, Some(7), 1)])])?;
    expected.remove(&(7, Some(7), Some(false)));
    expected.insert((7, Some(7), Some(true)), 1);
    assert_eq!(snapshot(rt.as_ref(), 11, true)?, expected);
    Ok(())
}

fn stage_spills(
    rt: &mut dyn StandingProgramRuntime,
    store: &mut BTreeMap<String, ArrowState>,
) -> Result<Vec<EventTimeStateRef>, Box<dyn Error + Send + Sync>> {
    let mut staged = Vec::new();
    loop {
        let objects = rt.export_event_time_state()?;
        if objects.is_empty() {
            break;
        }
        let mut refs = Vec::new();
        for object in objects {
            let key = object.reference.state_root.object_key.clone();
            assert!(store.insert(key, object.payload).is_none());
            refs.push(object.reference);
        }
        rt.stage_event_time_state(&refs)?;
        staged.extend(refs);
    }
    assert!(!staged.is_empty(), "expected join buckets to spill");
    Ok(staged)
}

fn hydrate(
    rt: &mut dyn StandingProgramRuntime,
    store: &BTreeMap<String, ArrowState>,
    requests: &[EventTimeStateRequest],
) -> TestResult {
    for request in requests {
        let reference = request.reference.as_ref().expect("no source replay");
        rt.hydrate_event_time_state(request, &store[&reference.state_root.object_key])?;
    }
    Ok(())
}

fn assert_requested_refs<'a>(
    requests: &[EventTimeStateRequest],
    refs: impl IntoIterator<Item = &'a EventTimeStateRef>,
) {
    let expected: BTreeMap<_, _> = refs.into_iter().map(|r| (&r.window_key, Some(r))).collect();
    let actual: BTreeMap<_, _> = requests
        .iter()
        .map(|r| (&r.window_key, r.reference.as_ref()))
        .collect();
    assert_eq!(requests.len(), expected.len());
    assert_eq!(actual, expected);
}

#[tokio::test]
async fn rhs_null_changes_unmatched_spilled_probes_after_restore() -> TestResult {
    let catalogs = catalogs();
    let limits = RuntimeResourceLimits {
        max_hot_state_bytes: 1,
        ..Default::default()
    };
    let sql = "SELECT id, k, k IN (SELECT k FROM choices) AS hit FROM probes";
    let mut rt = runtime(sql, &catalogs, limits).await?;
    let mut left: Vec<Input> = (0..128).map(|i| (i, Some(i), 1)).collect();
    left.push((128, None, 1));
    let right: Vec<Input> = (0..128).step_by(4).map(|i| (i, Some(i), 1)).collect();
    let expected = |rhs_null: bool| {
        left.iter()
            .map(|&(id, k, weight)| {
                let hit = match k {
                    Some(key) if key % 4 == 0 => Some(true),
                    Some(_) if !rhs_null => Some(false),
                    _ => None,
                };
                ((id, k, hit), weight)
            })
            .collect::<Bag>()
    };
    rt.apply_changes_delta_only(
        1,
        EpochIdempotencyKey::new("seed")?,
        vec![
            input(&catalogs[0], 0, &left),
            input(&catalogs[1], 0, &right),
        ],
    )?;
    let mut store = BTreeMap::new();
    let refs = stage_spills(rt.as_mut(), &mut store)?;
    let before = rt.checkpoint()?;
    rt.acknowledge_event_time_state(&refs)?;

    // The snapshot fits, but flipping 96 unmatched probes costs 192 signed rows.
    let tight = RuntimeResourceLimits {
        max_expansion_rows: 160,
        ..limits
    };
    rt = restore_standing_runtime_with_limits(before.clone(), tight)?;
    assert_eq!(snapshot(rt.as_ref(), 1, true)?, expected(false));
    let offset = right.len() as u64;
    let changes = vec![input(&catalogs[1], offset, &[(129, None, 1)])];
    let key = EpochIdempotencyKey::new("add-null")?;
    let requests = rt.event_time_state_requests(&changes)?;
    assert!(requests.len() > 1, "global NULL needs cold probe buckets");
    // Every seeded RHS key is also a probe. Asking for all probe keys covers
    // even the matched-only objects outside the NULL transition's read set.
    let all_keys = [input(&catalogs[0], left.len() as u64, &left)];
    let all_requests = rt.event_time_state_requests(&all_keys)?;
    assert_requested_refs(&all_requests, &refs);
    hydrate(rt.as_mut(), &store, &requests)?;
    assert!(rt.event_time_state_requests(&changes)?.is_empty());
    let err = rt
        .apply_changes_delta_only(2, key.clone(), changes.clone())
        .unwrap_err();
    assert!(err.to_string().contains("row limit"), "{err}");
    assert_eq!(snapshot(rt.as_ref(), 1, true)?, expected(false));
    assert_eq!(rt.checkpoint()?, before);
    // Check the live read set before restoring: a restart would hide leaked reads.
    assert_eq!(rt.event_time_state_requests(&changes)?, requests);
    assert_eq!(rt.event_time_state_requests(&all_keys)?, all_requests);

    rt = restore_standing_runtime_with_limits(rt.checkpoint()?, limits)?;
    assert_eq!(rt.event_time_state_requests(&changes)?, requests);
    hydrate(rt.as_mut(), &store, &requests)?;
    rt.apply_changes_delta_only(2, key, changes)?;
    assert_eq!(snapshot(rt.as_ref(), 2, true)?, expected(true));

    // Only the RHS NULL bucket was written. Re-spill it so its final
    // retraction must also recover the NULL count from durable state.
    let changed = stage_spills(rt.as_mut(), &mut store)?;
    assert_eq!(changed.len(), 1, "read-only buckets were dirtied");
    let with_null = rt.checkpoint()?;
    rt.acknowledge_event_time_state(&changed)?;
    rt = restore_standing_runtime_with_limits(with_null, limits)?;
    let remove = vec![input(&catalogs[1], offset + 1, &[(129, None, -1)])];
    let read_only: Vec<_> = requests
        .iter()
        .filter(|r| r.window_key != changed[0].window_key)
        .map(|r| r.reference.as_ref().expect("no source replay"))
        .collect();
    assert_eq!(read_only.len() + 1, requests.len());
    let reads = rt.event_time_state_requests(&remove)?;
    assert_requested_refs(&reads, read_only.iter().copied().chain(&changed));
    hydrate(rt.as_mut(), &store, &reads)?;
    rt.apply_changes_delta_only(3, EpochIdempotencyKey::new("remove-null")?, remove)?;
    assert_eq!(snapshot(rt.as_ref(), 3, true)?, expected(false));
    rt = restore_standing_runtime_with_limits(rt.checkpoint()?, limits)?;
    assert_eq!(snapshot(rt.as_ref(), 3, true)?, expected(false));
    // The edited NULL bucket is hot; the unmatched buckets still use the
    // original epoch-1 objects even after two global transitions and restore.
    let add_again = [input(&catalogs[1], offset + 2, &[(129, None, 1)])];
    assert_requested_refs(&rt.event_time_state_requests(&add_again)?, read_only);
    Ok(())
}

#[tokio::test]
async fn net_zero_edits_preserve_staged_in_mark_references() -> TestResult {
    let catalogs = catalogs();
    let limits = RuntimeResourceLimits {
        max_hot_state_bytes: 1,
        ..Default::default()
    };
    let sql = "SELECT id, k, k IN (SELECT k FROM choices) AS hit FROM probes";
    let mut rt = runtime(sql, &catalogs, limits).await?;
    let left = [(1, Some(10), 2), (2, Some(20), 1), (3, None, 1)];
    let right = [(4, Some(10), 1), (5, None, 1)];
    rt.apply_changes_delta_only(
        1,
        EpochIdempotencyKey::new("seed")?,
        vec![
            input(&catalogs[0], 0, &left),
            input(&catalogs[1], 0, &right),
        ],
    )?;
    let expected = Bag::from([
        ((1, Some(10), Some(true)), 2),
        ((2, Some(20), None), 1),
        ((3, None, None), 1),
    ]);
    let mut store = BTreeMap::new();
    let refs = stage_spills(rt.as_mut(), &mut store)?;
    // Deliberately leave the staged rows resident until after this commit.
    let cancel = |rows: &[Input]| {
        rows.iter()
            .flat_map(|&(id, k, _)| [(id, k, 1), (id, k, -1)])
            .collect::<Vec<_>>()
    };
    let cancel_left = cancel(&left);
    let cancel_right = cancel(&right);
    let commit = rt.apply_changes_delta_only(
        2,
        EpochIdempotencyKey::new("cancel")?,
        vec![
            input(&catalogs[0], left.len() as u64, &cancel_left),
            input(&catalogs[1], right.len() as u64, &cancel_right),
        ],
    )?;
    for delta in commit.output_deltas {
        assert!(delta.delta.records().is_empty());
    }
    assert_eq!(snapshot(rt.as_ref(), 2, true)?, expected);
    assert!(rt.export_event_time_state()?.is_empty());
    let checkpoint = rt.checkpoint()?;
    rt.acknowledge_event_time_state(&refs)?;
    rt = restore_standing_runtime_with_limits(checkpoint, limits)?;
    assert_eq!(snapshot(rt.as_ref(), 2, true)?, expected);
    let offset = (right.len() + cancel_right.len()) as u64;
    let remove = vec![input(
        &catalogs[1],
        offset,
        &[(4, Some(10), -1), (5, None, -1)],
    )];
    let requests = rt.event_time_state_requests(&remove)?;
    assert_requested_refs(&requests, &refs);
    hydrate(rt.as_mut(), &store, &requests)?;
    rt.apply_changes_delta_only(3, EpochIdempotencyKey::new("empty-rhs")?, remove)?;
    let empty_rhs = left
        .into_iter()
        .map(|(id, k, weight)| ((id, k, Some(false)), weight))
        .collect::<Bag>();
    assert_eq!(snapshot(rt.as_ref(), 3, true)?, empty_rhs);
    Ok(())
}

#[tokio::test]
async fn unsupported_subqueries_do_not_fall_back_to_other_joins() {
    let mut sources = catalogs();
    for sql in [
        "SELECT p.k FROM probes p WHERE p.k IN (SELECT c.k FROM choices c WHERE c.id = p.id)",
        "SELECT (id, k) NOT IN (SELECT id, k FROM choices) AS hit FROM probes",
        "SELECT k IN (SELECT id, k FROM choices) AS hit FROM probes",
    ] {
        let plan =
            try_plan_datafusion_generic_dag_view(sql, &sources, "view", Default::default()).await;
        assert!(!matches!(plan, Ok(Some(_))), "unexpected admission: {sql}");
    }
    sources[1] = df_dag_catalog("choices", &[("k", ArrowPhysicalTypeV1::Int32, true)]);
    let sql = "SELECT id FROM probes WHERE k NOT IN (SELECT k FROM choices)";
    let plan =
        try_plan_datafusion_generic_dag_view(sql, &sources, "view", Default::default()).await;
    assert!(!matches!(plan, Ok(Some(_))), "Int64/Int32 coercion: {sql}");
}
