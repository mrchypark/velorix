use std::{
    collections::{BTreeMap, BTreeSet},
    error::Error,
    fs,
    path::PathBuf,
    sync::Arc,
};

use arrow::{
    array::{
        Array, ArrayRef, Float64Array, Int64Array, StringArray, TimestampNanosecondArray,
        UInt64Array,
    },
    compute::cast,
    datatypes::{DataType, Field, Schema, TimeUnit},
    record_batch::RecordBatch,
};
use datafusion::{datasource::MemTable, prelude::SessionContext};
use serde::Deserialize;
use serde_json::{Map, Number, Value};
use velorix_core::{
    delta::DeltaBatch,
    relation::{
        ArrowPhysicalTypeV1, DataFusionRegistrationModeV1, DataFusionRegistrationV1,
        IncrementalAdapterBindingV1, IncrementalRelationBindingV1, RelationColumnV1,
        RelationOperationV1, RelationSemanticRoleV1, SchemaFingerprintV1, VelorixLogicalTypeV1,
        VelorixRelationCatalogV1, VelorixRelationSchemaV1, VelorixRelationSourceV1,
        CATALOG_GENERIC_INCREMENTAL_ADAPTER_ID, RELATION_SCHEMA_VERSION_V1,
    },
    standing_program::{
        BuiltinRuntimeIdentity, EpochIdempotencyKey, InputEventTimeWatermark, NativeCodePolicy,
        RelationInputBatch, RelationInputEncodingV1, ScopedViewId, SnapshotPageRequest,
        StandingProgramIdentity, StandingProgramRuntime,
    },
    view_contract::{
        catalog_from_published_relation_binding, catalog_input_relation_schema,
        published_relation_binding_v1, stable_bytes_hash, ColumnSchema, PublishedRelationBindingV1,
        RelationSchema, SqlDataType, PUBLISHED_DELTA_WEIGHT_FIELD_V1,
        PUBLISHED_RELATION_DELTA_CODEC_V1,
    },
    view_plan::{
        lower_supported_analytic_row_number_sql_to_logical_plan,
        lower_supported_sql_to_logical_plan, lower_supported_tumbling_window_sql_to_logical_plan,
        lower_supported_tumbling_window_sql_to_logical_plan_with_policy, LateRowPolicy,
        VelorixLogicalViewExecutionV1, VelorixLogicalViewPlanV1, ViewPlanError,
    },
};
use velorix_runtime::{
    frontier_conformance::{
        CommittedFrontierEvidenceV1, FrontierConformanceVerifierV1, WeightedCanonicalRowV1,
    },
    incremental_sql_comparison::{
        ComparisonEngineV1, ComparisonPlanEvidenceV1, ComparisonProtocolV1, CorrectnessOutcomeV2,
        CorrectnessStatusV2, IncrementalSqlComparisonResultV2, NativeIdentityEvidenceV1,
    },
    materialized_view_runtime::{
        create_standing_runtime_with_logical_plan_and_catalogs, restore_standing_runtime,
        CRATE_NAME,
    },
};

const CORPUS: &str = include_str!("../benches/fixtures/incremental_sql_corpus_v1.json");

type DynError = Box<dyn Error + Send + Sync>;
type SourceState = BTreeMap<String, BTreeMap<String, Map<String, Value>>>;

#[derive(Deserialize)]
struct Corpus {
    workloads: Vec<Workload>,
    phases: Vec<Phase>,
    #[serde(default)]
    dag_stages: BTreeMap<String, DagSpec>,
}

#[derive(Deserialize)]
struct Workload {
    id: String,
    sql: Vec<String>,
    expected_final: Vec<Map<String, Value>>,
}

#[derive(Deserialize)]
struct Phase {
    name: String,
    events: Vec<Change>,
}

#[derive(Clone, Deserialize)]
struct Change {
    relation: String,
    op: String,
    before: Option<Map<String, Value>>,
    after: Option<Map<String, Value>>,
}

#[tokio::main]
async fn main() -> Result<(), DynError> {
    let (output, source_revision) = arguments()?;
    let corpus: Corpus = serde_json::from_str(CORPUS)?;
    let catalogs = corpus_catalogs()?;
    let mut correctness = Vec::with_capacity(corpus.workloads.len());

    for workload in &corpus.workloads {
        let result = match corpus.dag_stages.get(&workload.id) {
            Some(dag) => {
                run_explicit_dag(
                    &dag.stages,
                    &dag.final_stage,
                    &corpus.phases,
                    &catalogs,
                    &workload.expected_final,
                )
                .await
            }
            None => run_workload(workload, &corpus.phases, &catalogs).await,
        };
        let outcome = match result {
            Ok(outcome) => outcome,
            Err(error) => CorrectnessStatusV2::Failed {
                reason: error.to_string(),
            },
        };
        correctness.push(CorrectnessOutcomeV2 {
            workload_id: workload.id.clone(),
            outcome,
        });
    }

    let result = IncrementalSqlComparisonResultV2 {
        schema_version: 2,
        corpus_version: "incremental-sql-corpus-v1".to_string(),
        engine: ComparisonEngineV1 {
            name: "velorix".to_string(),
            version: env!("CARGO_PKG_VERSION").to_string(),
            source_revision,
            configuration: BTreeMap::from([
                (
                    "runner".to_string(),
                    "velorix-runtime-example-v1".to_string(),
                ),
                ("workers".to_string(), "1".to_string()),
                ("batch_oracle".to_string(), "datafusion".to_string()),
            ]),
            durability_mode: "in_memory_runtime_checkpoint_restore".to_string(),
            input_semantics: "primary_key_updates_lowered_to_signed_rows".to_string(),
            state_retention_policy: "all_history_unless_plan_declares_watermark_bound".to_string(),
        },
        protocol: ComparisonProtocolV1 {
            warm_up_iterations: 0,
            measured_iterations: 1,
            initial_rows: 7,
            change_events: 4,
            change_mix: BTreeMap::from([
                ("insert".to_string(), 2),
                ("update".to_string(), 1),
                ("delete".to_string(), 1),
            ]),
        },
        correctness,
        performance: Vec::new(),
    };
    let workload_ids = corpus
        .workloads
        .iter()
        .map(|workload| workload.id.as_str())
        .collect::<Vec<_>>();
    result.validate_for_workloads(&workload_ids)?;
    let failed = result
        .correctness
        .iter()
        .any(|outcome| matches!(outcome.outcome, CorrectnessStatusV2::Failed { .. }));

    if let Some(parent) = output.parent() {
        fs::create_dir_all(parent)?;
    }
    fs::write(&output, serde_json::to_vec_pretty(&result)?)?;
    println!("{}", output.display());
    if failed {
        return Err("Velorix corpus baseline contains a correctness failure".into());
    }
    Ok(())
}

async fn run_workload(
    workload: &Workload,
    phases: &[Phase],
    all_catalogs: &[VelorixRelationCatalogV1],
) -> Result<CorrectnessStatusV2, DynError> {
    if workload.sql.len() > 1 {
        return run_chained_workload(workload, phases, all_catalogs).await;
    }
    if workload.sql.len() != 1 {
        return Ok(CorrectnessStatusV2::Unsupported {
            reason: "corpus runner does not execute multiple materialized-view statements"
                .to_string(),
        });
    }
    let sql = &workload.sql[0];
    // DataFusion does not parse Velorix's TUMBLE(... DESCRIPTOR(...)) syntax;
    // compare each frontier using its equivalent timestamp-bucket query.
    let oracle_sql = if workload.id == "fixed_window" {
        "SELECT customer_id, date_bin(INTERVAL '2' MINUTE, event_time, TIMESTAMP '1970-01-01 00:00:00') AS window_start, SUM(amount) AS total FROM orders GROUP BY customer_id, window_start"
    } else {
        sql.as_str()
    };
    let output_schema = output_schema(&workload.id)?;
    let admission_catalogs = corpus_input_catalogs(&workload.id, all_catalogs)?;
    let plan = match lower_corpus_sql(sql, &admission_catalogs, &output_schema) {
        Ok(plan) => plan,
        Err(error) => {
            return Ok(CorrectnessStatusV2::Unsupported {
                reason: error.to_string(),
            });
        }
    };
    let plan_evidence = plan_evidence(&plan)?;
    let window_event_time = match &plan.execution {
        VelorixLogicalViewExecutionV1::TumblingEventTimeAggregate { plan } => {
            Some((plan.event_time_column_id.clone(), plan.window_size_ns))
        }
        _ => None,
    };
    let catalogs = plan
        .input_relations
        .iter()
        .map(|input| {
            all_catalogs
                .iter()
                .find(|catalog| catalog.relation_schema.relation_id == input.relation_id)
                .cloned()
                .ok_or_else(|| format!("missing catalog {}", input.relation_id))
        })
        .collect::<Result<Vec<_>, _>>()?;
    let input_schemas = catalogs
        .iter()
        .map(catalog_input_relation_schema)
        .collect::<Result<Vec<_>, _>>()?;
    let identity = standing_identity(&workload.id, sql);
    let mut runtime = create_standing_runtime_with_logical_plan_and_catalogs(
        &identity,
        &catalogs,
        plan,
        &input_schemas,
        std::slice::from_ref(&output_schema),
    )?;
    let input_ids = catalogs
        .iter()
        .map(|catalog| catalog.relation_schema.relation_id.as_str())
        .collect::<BTreeSet<_>>();
    let mut source = SourceState::new();
    for catalog in all_catalogs {
        source.insert(catalog.relation_schema.relation_id.clone(), BTreeMap::new());
    }
    let mut offsets = input_ids
        .iter()
        .map(|relation| ((*relation).to_string(), 0_u64))
        .collect::<BTreeMap<_, _>>();
    let mut event_time_max_observed = BTreeMap::new();
    let mut logical_epoch = 0_u64;
    let mut verifier = FrontierConformanceVerifierV1::default();
    let mut verified_phases = Vec::with_capacity(phases.len());

    for (phase_index, phase) in phases.iter().enumerate() {
        for change in &phase.events {
            apply_source_change(&mut source, change)?;
        }
        let relevant = phase
            .events
            .iter()
            .filter(|change| input_ids.contains(change.relation.as_str()))
            .cloned()
            .collect::<Vec<_>>();
        let observed_delta = if phase.name == "checkpoint_restart" {
            runtime = restore_standing_runtime(runtime.checkpoint()?)?;
            Vec::new()
        } else if relevant.is_empty() {
            Vec::new()
        } else {
            logical_epoch += 1;
            let batches = relation_input_batches(
                &catalogs,
                &relevant,
                &mut offsets,
                window_event_time
                    .as_ref()
                    .map(|(column, size)| (column.as_str(), *size)),
                &mut event_time_max_observed,
            )?;
            let commit = runtime.apply_changes(
                logical_epoch,
                EpochIdempotencyKey::new(format!("{}-{logical_epoch}", workload.id))?,
                batches,
            )?;
            if commit.output_deltas.len() != 1 {
                return Err(format!(
                    "{} epoch {} emitted {} output deltas",
                    workload.id,
                    logical_epoch,
                    commit.output_deltas.len()
                )
                .into());
            }
            canonical_delta(&output_schema, &commit.output_deltas[0].delta)?
        };
        let oracle_snapshot = oracle_snapshot(oracle_sql, &catalogs, &source).await?;
        let runtime_snapshot = runtime_snapshot(
            runtime.as_ref(),
            &identity,
            &workload.id,
            &output_schema,
            logical_epoch,
        )?;
        verifier.verify_committed_frontier(CommittedFrontierEvidenceV1 {
            frontier: phase_index as u64 + 1,
            oracle_snapshot,
            observed_delta,
            observed_snapshot: runtime_snapshot,
        })?;
        verified_phases.push(phase.name.clone());
    }

    let observed = runtime_snapshot(
        runtime.as_ref(),
        &identity,
        &workload.id,
        &output_schema,
        logical_epoch,
    )?;
    let expected = workload
        .expected_final
        .iter()
        .map(|row| {
            let mut row = row.clone();
            if workload.id == "fixed_window" {
                let timestamp = timestamp_value_ns(&row["window_start"])?;
                row.insert("window_start".to_string(), timestamp.into());
            }
            Ok(WeightedCanonicalRowV1 {
                row: canonical_json(&Value::Object(row)),
                weight: 1,
            })
        })
        .collect::<Result<Vec<_>, DynError>>()?;
    let expected_digest = bag_digest(&expected)?;
    let observed_digest = bag_digest(&observed)?;
    if expected_digest != observed_digest {
        return Ok(CorrectnessStatusV2::Failed {
            reason: format!(
                "final corpus result digest mismatch: expected {expected_digest}, observed {observed_digest}"
            ),
        });
    }
    Ok(CorrectnessStatusV2::Passed {
        expected_digest,
        observed_digest,
        verified_phases,
        plan_evidence,
    })
}

#[derive(Clone, Deserialize)]
struct DagStage {
    name: String,
    sql: String,
    oracle_sql: String,
    inputs: Vec<String>,
    output: RelationSchema,
    late_policy: Option<LateRowPolicy>,
}

#[derive(Deserialize)]
struct DagSpec {
    final_stage: String,
    stages: Vec<DagStage>,
}

struct DagRuntime {
    stage: DagStage,
    identity: StandingProgramIdentity,
    input_catalogs: Vec<VelorixRelationCatalogV1>,
    binding: PublishedRelationBindingV1,
    runtime: Box<dyn StandingProgramRuntime + Send>,
    verifier: FrontierConformanceVerifierV1,
    epoch: u64,
    offsets: BTreeMap<String, u64>,
    watermark: BTreeMap<String, i64>,
    window: Option<(String, i64)>,
    evidence: ComparisonPlanEvidenceV1,
}

fn apply_dag_source_change(
    source: &mut SourceState,
    catalogs: &[VelorixRelationCatalogV1],
    change: &Change,
) -> Result<(), DynError> {
    let catalog = catalogs
        .iter()
        .find(|catalog| catalog.relation_schema.relation_id == change.relation)
        .ok_or("unknown DAG source")?;
    let rows = source
        .get_mut(&change.relation)
        .ok_or("missing DAG source state")?;
    let key_for = |row: &Map<String, Value>| -> Result<Option<String>, DynError> {
        if catalog.relation_schema.primary_key_column_ids.is_empty() {
            return Ok(None);
        }
        let mut values = Vec::new();
        for id in &catalog.relation_schema.primary_key_column_ids {
            let column = catalog
                .relation_schema
                .columns
                .iter()
                .find(|column| &column.column_id == id)
                .ok_or("missing DAG source key column")?;
            let value = row
                .get(&column.name)
                .ok_or("missing DAG source key value")?;
            if value.is_null() {
                return Err("NULL DAG source key".into());
            }
            values.push(value.clone());
        }
        Ok(Some(canonical_json(&Value::Array(values))))
    };
    let before_key = if matches!(change.op.as_str(), "delete" | "update") {
        let before = change.before.as_ref().ok_or("missing DAG before row")?;
        let key = match key_for(before)? {
            Some(key) => key,
            None => rows
                .iter()
                .find(|(_, row)| *row == before)
                .map(|(key, _)| key.clone())
                .ok_or("missing DAG bag retraction")?,
        };
        if rows.get(&key) != Some(before) {
            return Err("DAG before row differs from source state".into());
        }
        Some(key)
    } else {
        None
    };
    let after = if matches!(change.op.as_str(), "insert" | "update") {
        Some(change.after.as_ref().ok_or("missing DAG after row")?)
    } else {
        None
    };
    if !matches!(change.op.as_str(), "insert" | "update" | "delete") {
        return Err("unsupported DAG source operation".into());
    }
    let after_key = if let Some(row) = after {
        match key_for(row)? {
            Some(key) => {
                if rows.contains_key(&key) && before_key.as_ref() != Some(&key) {
                    return Err("duplicate DAG source key".into());
                }
                Some(key)
            }
            None => {
                let prefix = canonical_json(&Value::Object(row.clone()));
                let mut ordinal = 0_u64;
                loop {
                    let key = format!("{prefix}#{ordinal}");
                    if !rows.contains_key(&key) || before_key.as_ref() == Some(&key) {
                        break Some(key);
                    }
                    ordinal = ordinal.checked_add(1).ok_or("DAG bag identity overflow")?;
                }
            }
        }
    } else {
        None
    };
    if let Some(key) = before_key {
        rows.remove(&key);
    }
    if let (Some(key), Some(row)) = (after_key, after) {
        rows.insert(key, row.clone());
    }
    Ok(())
}

async fn run_explicit_dag(
    stages: &[DagStage],
    final_stage: &str,
    phases: &[Phase],
    all_catalogs: &[VelorixRelationCatalogV1],
    expected_final: &[Map<String, Value>],
) -> Result<CorrectnessStatusV2, DynError> {
    if stages.is_empty() {
        return Err("DAG requires at least one stage".into());
    }
    let mut available = all_catalogs
        .iter()
        .map(|c| (c.relation_schema.relation_id.clone(), c.clone()))
        .collect::<BTreeMap<_, _>>();
    let base_ids = available.keys().cloned().collect::<BTreeSet<_>>();
    if base_ids.len() != all_catalogs.len() {
        return Err("DAG source relation names must be unique".into());
    }
    let mut names = BTreeSet::new();
    for stage in stages {
        if stage.name.is_empty()
            || !names.insert(stage.name.clone())
            || base_ids.contains(&stage.name)
            || stage.output.relation_id != stage.name
            || stage.output.relation_name != stage.name
            || stage.inputs.is_empty()
            || stage.inputs.iter().collect::<BTreeSet<_>>().len() != stage.inputs.len()
        {
            return Err(
                "DAG stage names, output identities, and inputs must be unique and explicit".into(),
            );
        }
    }
    if !names.contains(final_stage)
        || stages
            .iter()
            .any(|stage| stage.inputs.iter().any(|id| id == final_stage))
    {
        return Err("DAG final stage must name a terminal stage".into());
    }
    let mut pending = (0..stages.len()).collect::<BTreeSet<_>>();
    let mut ordered = Vec::new();
    while !pending.is_empty() {
        let ready = pending.iter().copied().find(|index| {
            stages[*index]
                .inputs
                .iter()
                .all(|id| available.contains_key(id))
        });
        let Some(index) = ready else {
            return Err("DAG has a cycle or an unknown input".into());
        };
        pending.remove(&index);
        let stage = stages[index].clone();
        let catalogs = stage
            .inputs
            .iter()
            .map(|id| available[id].clone())
            .collect::<Vec<_>>();
        let plan = if let Some(policy) = stage.late_policy {
            let [catalog] = catalogs.as_slice() else {
                return Err("window policy requires one input".into());
            };
            lower_supported_tumbling_window_sql_to_logical_plan_with_policy(
                &stage.sql,
                catalog,
                &stage.output,
                Some(policy),
            )?
        } else {
            lower_corpus_sql(&stage.sql, &catalogs, &stage.output)?
        };
        let evidence = plan_evidence(&plan)?;
        let window = match &plan.execution {
            VelorixLogicalViewExecutionV1::TumblingEventTimeAggregate { plan } => {
                Some((plan.event_time_column_id.clone(), plan.window_size_ns))
            }
            _ => None,
        };
        if window.is_some() && stage.inputs.iter().any(|id| !base_ids.contains(id)) {
            return Err(
                "DAG event-time stages over published inputs require watermark propagation".into(),
            );
        }
        let binding = published_relation_binding_v1(
            &stage.name,
            1,
            plan.plan_hash.as_deref().ok_or("DAG plan has no hash")?,
            &stage.output,
        )?;
        let output_catalog = catalog_from_published_relation_binding(&binding)?;
        let identity = standing_identity(&stage.name, &stage.sql);
        let schemas = catalogs
            .iter()
            .map(catalog_input_relation_schema)
            .collect::<Result<Vec<_>, _>>()?;
        let runtime = create_standing_runtime_with_logical_plan_and_catalogs(
            &identity,
            &catalogs,
            plan,
            &schemas,
            std::slice::from_ref(&stage.output),
        )?;
        available.insert(stage.name.clone(), output_catalog.clone());
        ordered.push(DagRuntime {
            stage,
            identity,
            input_catalogs: catalogs,
            binding,
            runtime,
            verifier: FrontierConformanceVerifierV1::default(),
            epoch: 0,
            offsets: BTreeMap::new(),
            watermark: BTreeMap::new(),
            window,
            evidence,
        });
    }
    let final_name = final_stage.to_string();
    let bindings = ordered
        .iter()
        .map(|node| (node.stage.name.clone(), node.binding.clone()))
        .collect::<BTreeMap<_, _>>();
    let mut source = all_catalogs
        .iter()
        .map(|catalog| (catalog.relation_schema.relation_id.clone(), BTreeMap::new()))
        .collect::<SourceState>();
    // Publish each stage's epoch-zero snapshot before consuming source changes.
    // Singleton aggregates can have a real output row even on empty input.
    let mut initial = BTreeMap::<String, Vec<WeightedCanonicalRowV1>>::new();
    for node in &mut ordered {
        let mut inputs = Vec::new();
        for catalog in &node.input_catalogs {
            let id = &catalog.relation_schema.relation_id;
            if base_ids.contains(id) {
                continue;
            }
            let rows = initial.get(id).ok_or("missing initial upstream snapshot")?;
            if rows.is_empty() {
                continue;
            }
            let rows = rows
                .iter()
                .map(|row| {
                    Ok((
                        serde_json::from_str::<Map<String, Value>>(&row.row)?,
                        row.weight,
                    ))
                })
                .collect::<Result<Vec<_>, DynError>>()?;
            inputs.push(dag_published_input(
                catalog,
                bindings.get(id).ok_or("missing upstream binding")?,
                &rows,
                node.offsets.entry(id.clone()).or_default(),
            )?);
        }
        if !inputs.is_empty() {
            node.epoch += 1;
            node.runtime.apply_changes(
                node.epoch,
                EpochIdempotencyKey::new(format!("dag-{}-{}", node.stage.name, node.epoch))?,
                inputs,
            )?;
        }
        let snapshot = runtime_snapshot(
            node.runtime.as_ref(),
            &node.identity,
            &node.stage.name,
            &node.stage.output,
            node.epoch,
        )?;
        initial.insert(node.stage.name.clone(), snapshot);
    }
    let initial_oracle = oracle_dag_snapshots(&ordered, all_catalogs, &source).await?;
    for node in &mut ordered {
        let snapshot = initial
            .remove(&node.stage.name)
            .ok_or("missing initial DAG snapshot")?;
        node.verifier
            .verify_committed_frontier(CommittedFrontierEvidenceV1 {
                frontier: 1,
                oracle_snapshot: initial_oracle
                    .get(&node.stage.name)
                    .ok_or("missing initial DAG oracle")?
                    .clone(),
                observed_delta: snapshot.clone(),
                observed_snapshot: snapshot,
            })?;
    }
    let mut verified_phases = Vec::new();
    for (phase_index, phase) in phases.iter().enumerate() {
        if phase.name == "checkpoint_restart" && !phase.events.is_empty() {
            return Err("checkpoint restart phase must not contain changes".into());
        }
        for change in &phase.events {
            apply_dag_source_change(&mut source, all_catalogs, change)?;
        }
        let mut deltas = BTreeMap::<String, Vec<WeightedCanonicalRowV1>>::new();
        for node in &mut ordered {
            if phase.name == "checkpoint_restart" {
                node.runtime = restore_standing_runtime(node.runtime.checkpoint()?)?;
                deltas.insert(node.stage.name.clone(), Vec::new());
                continue;
            }
            let source_catalogs = node
                .input_catalogs
                .iter()
                .filter(|c| base_ids.contains(&c.relation_schema.relation_id))
                .cloned()
                .collect::<Vec<_>>();
            let mut inputs = relation_input_batches(
                &source_catalogs,
                &phase.events,
                &mut node.offsets,
                node.window
                    .as_ref()
                    .map(|(column, size)| (column.as_str(), *size)),
                &mut node.watermark,
            )?;
            for catalog in &node.input_catalogs {
                let id = &catalog.relation_schema.relation_id;
                if base_ids.contains(id) {
                    continue;
                }
                let Some(rows) = deltas.get(id) else {
                    return Err(format!("missing upstream delta {id}").into());
                };
                if rows.is_empty() {
                    continue;
                }
                let upstream = bindings.get(id).ok_or("missing upstream binding")?;
                let rows = rows
                    .iter()
                    .map(|row| {
                        Ok((
                            serde_json::from_str::<Map<String, Value>>(&row.row)?,
                            row.weight,
                        ))
                    })
                    .collect::<Result<Vec<_>, DynError>>()?;
                inputs.push(dag_published_input(
                    catalog,
                    upstream,
                    &rows,
                    node.offsets.entry(id.clone()).or_default(),
                )?);
            }
            let delta = if inputs.is_empty() {
                Vec::new()
            } else {
                node.epoch += 1;
                let commit = node.runtime.apply_changes(
                    node.epoch,
                    EpochIdempotencyKey::new(format!("dag-{}-{}", node.stage.name, node.epoch))?,
                    inputs,
                )?;
                if commit.output_deltas.len() != 1 {
                    return Err("DAG stage must emit exactly one delta".into());
                }
                canonical_delta(&node.stage.output, &commit.output_deltas[0].delta)?
            };
            deltas.insert(node.stage.name.clone(), delta);
        }
        let oracle = oracle_dag_snapshots(&ordered, all_catalogs, &source).await?;
        for node in &mut ordered {
            let snapshot = runtime_snapshot(
                node.runtime.as_ref(),
                &node.identity,
                &node.stage.name,
                &node.stage.output,
                node.epoch,
            )?;
            node.verifier
                .verify_committed_frontier(CommittedFrontierEvidenceV1 {
                    frontier: phase_index as u64 + 2,
                    oracle_snapshot: oracle
                        .get(&node.stage.name)
                        .ok_or("missing DAG oracle stage")?
                        .clone(),
                    observed_delta: deltas.remove(&node.stage.name).ok_or("missing DAG delta")?,
                    observed_snapshot: snapshot,
                })?;
        }
        verified_phases.push(phase.name.clone());
    }
    let final_node = ordered
        .iter()
        .find(|node| node.stage.name == final_name)
        .ok_or("missing final DAG stage")?;
    let observed = runtime_snapshot(
        final_node.runtime.as_ref(),
        &final_node.identity,
        &final_name,
        &final_node.stage.output,
        final_node.epoch,
    )?;
    let expected = expected_final
        .iter()
        .map(|row| WeightedCanonicalRowV1 {
            row: canonical_json(&Value::Object(row.clone())),
            weight: 1,
        })
        .collect::<Vec<_>>();
    let expected_digest = bag_digest(&expected)?;
    let observed_digest = bag_digest(&observed)?;
    if expected_digest != observed_digest {
        return Ok(CorrectnessStatusV2::Failed { reason: format!("final DAG result digest mismatch: expected {expected_digest}, observed {observed_digest}") });
    }
    Ok(CorrectnessStatusV2::Passed {
        expected_digest,
        observed_digest,
        verified_phases,
        plan_evidence: final_node.evidence.clone(),
    })
}

fn dag_published_input(
    catalog: &VelorixRelationCatalogV1,
    binding: &PublishedRelationBindingV1,
    rows: &[(Map<String, Value>, i64)],
    offset: &mut u64,
) -> Result<RelationInputBatch, DynError> {
    let batch = catalog_batch(catalog, rows, true)?;
    let mut fields = batch
        .schema()
        .fields()
        .iter()
        .map(|field| field.as_ref().clone())
        .collect::<Vec<_>>();
    *fields
        .last_mut()
        .ok_or("published delta has no weight field")? =
        Field::new(PUBLISHED_DELTA_WEIGHT_FIELD_V1, DataType::Int64, false);
    let batch = RecordBatch::try_new(Arc::new(Schema::new(fields)), batch.columns().to_vec())?;
    let start = *offset;
    *offset += batch.num_rows() as u64;
    Ok(RelationInputBatch {
        encoding: RelationInputEncodingV1::PublishedRelationDeltaV1 {
            delta_codec_identity: PUBLISHED_RELATION_DELTA_CODEC_V1.to_string(),
            output_schema_hash: binding.output_schema_hash.clone(),
            weight_field_name: PUBLISHED_DELTA_WEIGHT_FIELD_V1.to_string(),
            weight_field_index: batch.num_columns() - 1,
        },
        relation_id: catalog.relation_schema.relation_id.clone(),
        relation_version: catalog.relation_schema.relation_version.clone(),
        stream_id: binding.output_stream_id.clone(),
        partition_id: 0,
        schema_fingerprint: catalog.schema_fingerprint.to_string(),
        start_offset_inclusive: start,
        end_offset_exclusive: *offset,
        event_time_watermark: None,
        batches: vec![batch],
    })
}

async fn oracle_dag_snapshots(
    stages: &[DagRuntime],
    catalogs: &[VelorixRelationCatalogV1],
    source: &SourceState,
) -> Result<BTreeMap<String, Vec<WeightedCanonicalRowV1>>, DynError> {
    let context = SessionContext::new();
    for catalog in catalogs {
        let rows = source
            .get(&catalog.relation_schema.relation_id)
            .ok_or("missing source state")?
            .values()
            .cloned()
            .map(|row| (row, 1))
            .collect::<Vec<_>>();
        let batch = catalog_batch(catalog, &rows, false)?;
        context.register_table(
            &catalog.datafusion_registration.name,
            Arc::new(MemTable::try_new(batch.schema(), vec![vec![batch]])?),
        )?;
    }
    let mut snapshots = BTreeMap::new();
    for node in stages {
        let frame = context.sql(&node.stage.oracle_sql).await?;
        let schema = Arc::new(frame.schema().as_arrow().clone());
        let batches = frame.collect().await?;
        let mut rows = Vec::new();
        for batch in &batches {
            rows.extend(canonical_record_batch(batch)?);
        }
        snapshots.insert(
            node.stage.name.clone(),
            rows.into_iter()
                .map(|row| WeightedCanonicalRowV1 { row, weight: 1 })
                .collect(),
        );
        context.register_table(
            &node.stage.name,
            Arc::new(MemTable::try_new(schema, vec![batches])?),
        )?;
    }
    Ok(snapshots)
}

async fn run_chained_workload(
    workload: &Workload,
    phases: &[Phase],
    all_catalogs: &[VelorixRelationCatalogV1],
) -> Result<CorrectnessStatusV2, DynError> {
    // This metadata describes the existing two-stage corpus fixture.
    let statements = workload
        .sql
        .iter()
        .map(|sql| {
            let (head, query) = sql.split_once(" AS ")?;
            let name = head.strip_prefix("CREATE MATERIALIZED VIEW ")?;
            Some((name.to_string(), query.to_string()))
        })
        .collect::<Option<Vec<_>>>()
        .ok_or("invalid CREATE MATERIALIZED VIEW corpus statement")?;
    if statements.len() != 2 {
        return Err("corpus fixture requires explicit metadata for exactly two stages".into());
    }
    let first = &statements[0];
    let second = &statements[1];
    let stages = vec![
        DagStage {
            name: first.0.clone(),
            sql: first.1.clone(),
            oracle_sql: first.1.clone(),
            inputs: vec!["orders".into()],
            output: fixture_stage_schema(
                &first.0,
                vec![
                    ("customer_id", SqlDataType::Utf8),
                    ("total", SqlDataType::Int64),
                ],
                vec!["customer_id"],
            ),
            late_policy: None,
        },
        DagStage {
            name: second.0.clone(),
            sql: second.1.clone(),
            oracle_sql: second.1.clone(),
            inputs: vec!["customers".into(), first.0.clone()],
            output: fixture_stage_schema(
                &second.0,
                vec![("region", SqlDataType::Utf8), ("total", SqlDataType::Int64)],
                vec!["region"],
            ),
            late_policy: None,
        },
    ];
    run_explicit_dag(
        &stages,
        &second.0,
        phases,
        all_catalogs,
        &workload.expected_final,
    )
    .await
}

#[cfg(test)]
fn find_catalog(
    catalogs: &[VelorixRelationCatalogV1],
    id: &str,
) -> Result<VelorixRelationCatalogV1, DynError> {
    catalogs
        .iter()
        .find(|c| c.relation_schema.relation_id == id)
        .cloned()
        .ok_or_else(|| format!("missing corpus catalog {id}").into())
}

fn fixture_stage_schema(
    name: &str,
    columns: Vec<(&str, SqlDataType)>,
    key: Vec<&str>,
) -> RelationSchema {
    RelationSchema {
        relation_id: name.into(),
        relation_name: name.into(),
        relation_version: "corpus-v1".into(),
        schema_fingerprint: stable_bytes_hash(format!("corpus-{name}-v1").as_bytes()),
        columns: columns
            .into_iter()
            .map(|(name, data_type)| ColumnSchema {
                name: name.into(),
                data_type,
                nullable: false,
            })
            .collect(),
        primary_key: key.into_iter().map(str::to_string).collect(),
    }
}

#[cfg(test)]
async fn oracle_chained_snapshot(
    statements: &[(String, String)],
    catalogs: &[VelorixRelationCatalogV1],
    source: &SourceState,
) -> Result<Vec<WeightedCanonicalRowV1>, DynError> {
    let context = SessionContext::new();
    for catalog in catalogs {
        let rows = source
            .get(&catalog.relation_schema.relation_id)
            .unwrap()
            .values()
            .cloned()
            .map(|row| (row, 1))
            .collect::<Vec<_>>();
        let batch = catalog_batch(catalog, &rows, false)?;
        context.register_table(
            &catalog.datafusion_registration.name,
            Arc::new(MemTable::try_new(batch.schema(), vec![vec![batch]])?),
        )?;
    }
    let first = context.sql(&statements[0].1).await?.collect().await?;
    let schema = first
        .first()
        .map(|batch| batch.schema())
        .unwrap_or_else(|| Arc::new(Schema::empty()));
    context.register_table(
        &statements[0].0,
        Arc::new(MemTable::try_new(schema, vec![first])?),
    )?;
    let batches = context.sql(&statements[1].1).await?.collect().await?;
    let mut rows = Vec::new();
    for batch in &batches {
        rows.extend(canonical_record_batch(batch)?);
    }
    Ok(rows
        .into_iter()
        .map(|row| WeightedCanonicalRowV1 { row, weight: 1 })
        .collect())
}

fn lower_corpus_sql(
    sql: &str,
    catalogs: &[VelorixRelationCatalogV1],
    output_schema: &RelationSchema,
) -> Result<VelorixLogicalViewPlanV1, ViewPlanError> {
    if let [catalog] = catalogs {
        match lower_supported_tumbling_window_sql_to_logical_plan(sql, catalog, output_schema) {
            Ok(plan) => return Ok(plan),
            Err(ViewPlanError::UnsupportedShape { .. }) => {}
            Err(error) => return Err(error),
        }
        match lower_supported_analytic_row_number_sql_to_logical_plan(sql, catalog, output_schema) {
            Ok(plan) => return Ok(plan),
            Err(ViewPlanError::UnsupportedShape { .. }) => {}
            Err(error) => return Err(error),
        }
    }
    lower_supported_sql_to_logical_plan(sql, catalogs, output_schema)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn corpus_admits_ranking_with_projected_columns() {
        let corpus: Corpus = serde_json::from_str(CORPUS).unwrap();
        let catalogs = corpus_catalogs().unwrap();
        let ranking = corpus.workloads.iter().find(|w| w.id == "ranking").unwrap();
        let orders = corpus_input_catalogs("ranking", &catalogs).unwrap();
        let schema = output_schema("ranking").unwrap();
        assert!(lower_corpus_sql(&ranking.sql[0], &orders, &schema).is_ok());
    }

    #[tokio::test]
    async fn corpus_join_sql_matches_every_frontier_and_restart() {
        let corpus: Corpus = serde_json::from_str(CORPUS).unwrap();
        let catalogs = corpus_catalogs().unwrap();
        for id in ["inner_join", "left_join"] {
            let workload = corpus.workloads.iter().find(|w| w.id == id).unwrap();
            let outcome = run_workload(workload, &corpus.phases, &catalogs)
                .await
                .unwrap();
            assert!(
                matches!(outcome, CorrectnessStatusV2::Passed { .. }),
                "{id}: {outcome:?}"
            );
        }
    }

    #[tokio::test]
    async fn fixed_window_rfc3339_matches_datafusion_through_late_changes_and_restart() {
        let corpus: Corpus = serde_json::from_str(CORPUS).unwrap();
        let catalogs = corpus_catalogs().unwrap();
        let workload = corpus
            .workloads
            .iter()
            .find(|workload| workload.id == "fixed_window")
            .unwrap();
        let outcome = run_workload(workload, &corpus.phases, &catalogs)
            .await
            .unwrap();
        let CorrectnessStatusV2::Passed {
            verified_phases, ..
        } = outcome
        else {
            panic!("fixed_window workload did not pass: {outcome:?}");
        };
        assert_eq!(
            verified_phases,
            corpus
                .phases
                .iter()
                .map(|phase| phase.name.clone())
                .collect::<Vec<_>>()
        );
    }

    #[tokio::test]
    async fn chained_view_sql_matches_every_frontier_and_restart() {
        let corpus: Corpus = serde_json::from_str(CORPUS).unwrap();
        let catalogs = corpus_catalogs().unwrap();
        let workload = corpus
            .workloads
            .iter()
            .find(|workload| workload.id == "chained_view")
            .unwrap();
        let outcome = run_workload(workload, &corpus.phases, &catalogs)
            .await
            .unwrap();
        let CorrectnessStatusV2::Passed {
            verified_phases, ..
        } = outcome
        else {
            panic!("chained workload did not pass: {outcome:?}");
        };
        assert_eq!(
            verified_phases,
            corpus
                .phases
                .iter()
                .map(|phase| phase.name.clone())
                .collect::<Vec<_>>()
        );
    }

    #[tokio::test]
    async fn renamed_two_stage_views_match_every_frontier_and_restart() {
        let corpus: Corpus = serde_json::from_str(CORPUS).unwrap();
        let original = corpus
            .workloads
            .iter()
            .find(|workload| workload.id == "chained_view")
            .unwrap();
        let workload = Workload {
            id: original.id.clone(),
            sql: original
                .sql
                .iter()
                .map(|sql| {
                    sql.replace("customer_totals", "account_sums")
                        .replace("region_totals", "area_sums")
                })
                .collect(),
            expected_final: original.expected_final.clone(),
        };
        let outcome = run_workload(&workload, &corpus.phases, &corpus_catalogs().unwrap())
            .await
            .unwrap();
        let CorrectnessStatusV2::Passed {
            verified_phases, ..
        } = outcome
        else {
            panic!("renamed chained workload did not pass: {outcome:?}");
        };
        assert_eq!(
            verified_phases,
            corpus
                .phases
                .iter()
                .map(|phase| phase.name.clone())
                .collect::<Vec<_>>()
        );
    }
}

fn corpus_input_catalogs(
    workload: &str,
    all_catalogs: &[VelorixRelationCatalogV1],
) -> Result<Vec<VelorixRelationCatalogV1>, DynError> {
    let relation_ids: &[&str] = match workload {
        "filter_project" | "aggregate" | "distinct_aggregate" | "top_k" | "fixed_window"
        | "ranking" => &["orders"],
        "inner_join" | "left_join" => &["customers", "orders"],
        other => return Err(format!("no single-runtime input binding for {other}").into()),
    };
    relation_ids
        .iter()
        .map(|relation_id| {
            all_catalogs
                .iter()
                .find(|catalog| catalog.relation_schema.relation_id == *relation_id)
                .cloned()
                .ok_or_else(|| format!("missing corpus catalog {relation_id}").into())
        })
        .collect()
}

fn relation_input_batches(
    catalogs: &[VelorixRelationCatalogV1],
    changes: &[Change],
    offsets: &mut BTreeMap<String, u64>,
    window_event_time: Option<(&str, i64)>,
    event_time_max_observed: &mut BTreeMap<String, i64>,
) -> Result<Vec<RelationInputBatch>, DynError> {
    let mut batches = Vec::new();
    for catalog in catalogs {
        let relation_id = &catalog.relation_schema.relation_id;
        let relation_changes = changes
            .iter()
            .filter(|change| &change.relation == relation_id)
            .collect::<Vec<_>>();
        if relation_changes.is_empty() {
            continue;
        }
        let mut rows = Vec::new();
        for change in &relation_changes {
            match change.op.as_str() {
                "insert" => rows.push((change.after.as_ref().unwrap().clone(), 1)),
                "delete" => rows.push((change.before.as_ref().unwrap().clone(), -1)),
                "update" => {
                    rows.push((change.before.as_ref().unwrap().clone(), -1));
                    rows.push((change.after.as_ref().unwrap().clone(), 1));
                }
                other => return Err(format!("unsupported corpus operation {other}").into()),
            }
        }
        let start = *offsets.get(relation_id).unwrap_or(&0);
        let end = start + relation_changes.len() as u64;
        offsets.insert(relation_id.clone(), end);
        let event_time_watermark =
            if let Some((event_time_column_id, window_size_ns)) = window_event_time {
                let event_time_column = catalog
                    .relation_schema
                    .columns
                    .iter()
                    .find(|column| column.column_id == event_time_column_id)
                    .ok_or("window event-time column is missing from its input catalog")?;
                let event_times = rows
                    .iter()
                    .map(|(row, _)| timestamp_value_ns(&row[&event_time_column.name]))
                    .collect::<Result<Vec<_>, _>>()?;
                if let Some(max_observed_event_time_ns) = event_times.into_iter().max() {
                    let max_observed_event_time_ns = event_time_max_observed
                        .get(relation_id)
                        .copied()
                        .unwrap_or(i64::MIN)
                        .max(max_observed_event_time_ns);
                    event_time_max_observed.insert(relation_id.clone(), max_observed_event_time_ns);
                    let watermark_ns = max_observed_event_time_ns
                        .checked_add(window_size_ns)
                        .ok_or("corpus event-time watermark overflowed")?;
                    Some(InputEventTimeWatermark {
                        stream_id: format!("{relation_id}-corpus-stream"),
                        partition_id: 0,
                        event_time_column_id: event_time_column_id.to_string(),
                        // The corpus oracle compares complete event-time buckets, so the synthetic
                        // source frontier advances through the current bucket's end.
                        max_observed_event_time_ns: watermark_ns,
                        watermark_ns,
                    })
                } else {
                    None
                }
            } else {
                None
            };
        batches.push(RelationInputBatch {
            encoding: RelationInputEncodingV1::SourceRelationV1,
            relation_id: relation_id.clone(),
            relation_version: catalog.relation_schema.relation_version.clone(),
            stream_id: format!("{relation_id}-corpus-stream"),
            partition_id: 0,
            schema_fingerprint: catalog.schema_fingerprint.to_string(),
            start_offset_inclusive: start,
            end_offset_exclusive: end,
            event_time_watermark,
            batches: vec![catalog_batch(catalog, &rows, true)?],
        });
    }
    Ok(batches)
}

async fn oracle_snapshot(
    sql: &str,
    catalogs: &[VelorixRelationCatalogV1],
    source: &SourceState,
) -> Result<Vec<WeightedCanonicalRowV1>, DynError> {
    let context = SessionContext::new();
    for catalog in catalogs {
        let rows = source
            .get(&catalog.relation_schema.relation_id)
            .unwrap()
            .values()
            .cloned()
            .map(|row| (row, 1))
            .collect::<Vec<_>>();
        let batch = catalog_batch(catalog, &rows, false)?;
        let table = MemTable::try_new(batch.schema(), vec![vec![batch]])?;
        context.register_table(&catalog.datafusion_registration.name, Arc::new(table))?;
    }
    let batches = context.sql(sql).await?.collect().await?;
    let mut rows = Vec::new();
    for batch in &batches {
        rows.extend(canonical_record_batch(batch)?);
    }
    Ok(rows
        .into_iter()
        .map(|row| WeightedCanonicalRowV1 { row, weight: 1 })
        .collect())
}

fn runtime_snapshot(
    runtime: &(dyn StandingProgramRuntime + Send),
    identity: &StandingProgramIdentity,
    view_id: &str,
    _output_schema: &RelationSchema,
    logical_epoch: u64,
) -> Result<Vec<WeightedCanonicalRowV1>, DynError> {
    let page = runtime.materialized_view_page(
        ScopedViewId {
            tenant_id: identity.tenant_id.clone(),
            program_id: identity.program_id.clone(),
            view_id: view_id.to_string(),
        },
        SnapshotPageRequest {
            committed_epoch: Some(logical_epoch),
            page_token: None,
            max_rows: None,
        },
    )?;
    let mut rows = Vec::new();
    for batch in &page.batches {
        rows.extend(canonical_record_batch(batch)?);
    }
    Ok(rows
        .into_iter()
        .map(|row| WeightedCanonicalRowV1 { row, weight: 1 })
        .collect())
}

fn canonical_delta(
    output_schema: &RelationSchema,
    delta: &DeltaBatch,
) -> Result<Vec<WeightedCanonicalRowV1>, DynError> {
    delta
        .net_rows()?
        .into_iter()
        .map(|record| {
            let mut row = Map::new();
            let key = record.key.as_json();
            let value = record.value.as_json();
            for column in &output_schema.columns {
                let key_position = output_schema
                    .primary_key
                    .iter()
                    .position(|name| name == &column.name);
                let projected = if output_schema.primary_key.is_empty() {
                    match value.as_object() {
                        Some(values) => values.get(&column.name),
                        None => key.as_object().and_then(|keys| keys.get(&column.name)),
                    }
                } else if let Some(position) = key_position {
                    key.as_object()
                        .and_then(|keys| keys.get(&column.name))
                        .or_else(|| key.as_array().and_then(|keys| keys.get(position)))
                        .or_else(|| {
                            (output_schema.primary_key.len() == 1
                                && !key.is_object()
                                && !key.is_array())
                            .then_some(key)
                        })
                } else {
                    value
                        .as_object()
                        .and_then(|values| values.get(&column.name))
                        .or_else(|| key.as_object().and_then(|keys| keys.get(&column.name)))
                };
                row.insert(
                    column.name.clone(),
                    projected
                        .cloned()
                        .ok_or_else(|| format!("output delta is missing column {}", column.name))?,
                );
            }
            Ok(WeightedCanonicalRowV1 {
                row: canonical_json(&Value::Object(row)),
                weight: record.weight,
            })
        })
        .collect()
}

fn canonical_record_batch(batch: &RecordBatch) -> Result<Vec<String>, DynError> {
    let mut rows = Vec::with_capacity(batch.num_rows());
    for row_index in 0..batch.num_rows() {
        let mut row = Map::new();
        for (column_index, field) in batch.schema().fields().iter().enumerate() {
            row.insert(
                field.name().clone(),
                arrow_value(batch.column(column_index), row_index)?,
            );
        }
        rows.push(canonical_json(&Value::Object(row)));
    }
    Ok(rows)
}

fn arrow_value(array: &ArrayRef, row: usize) -> Result<Value, DynError> {
    if array.is_null(row) {
        return Ok(Value::Null);
    }
    match array.data_type() {
        DataType::Utf8 => Ok(Value::String(
            array
                .as_any()
                .downcast_ref::<StringArray>()
                .unwrap()
                .value(row)
                .to_string(),
        )),
        DataType::Utf8View => Ok(Value::String(
            array
                .as_any()
                .downcast_ref::<arrow::array::StringViewArray>()
                .ok_or("invalid Utf8View array")?
                .value(row)
                .to_string(),
        )),
        DataType::LargeUtf8 => Ok(Value::String(
            array
                .as_any()
                .downcast_ref::<arrow::array::LargeStringArray>()
                .ok_or("invalid LargeUtf8 array")?
                .value(row)
                .to_string(),
        )),
        DataType::Int64 => Ok(Value::Number(
            array
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap()
                .value(row)
                .into(),
        )),
        DataType::Timestamp(TimeUnit::Nanosecond, _) => Ok(Value::Number(
            array
                .as_any()
                .downcast_ref::<TimestampNanosecondArray>()
                .unwrap()
                .value(row)
                .into(),
        )),
        DataType::UInt64 => Ok(Value::Number(
            array
                .as_any()
                .downcast_ref::<UInt64Array>()
                .unwrap()
                .value(row)
                .into(),
        )),
        DataType::Float64 => Number::from_f64(
            array
                .as_any()
                .downcast_ref::<Float64Array>()
                .unwrap()
                .value(row),
        )
        .map(Value::Number)
        .ok_or_else(|| "non-finite float output".into()),
        other => Err(format!("baseline runner does not encode Arrow output type {other}").into()),
    }
}

fn timestamp_value_ns(value: &Value) -> Result<i64, DynError> {
    if let Some(value) = value.as_i64() {
        return Ok(value);
    }
    let value = value
        .as_str()
        .ok_or("corpus event-time value must be an RFC3339 string")?;
    let strings = StringArray::from(vec![value]);
    let timestamps = cast(&strings, &DataType::Timestamp(TimeUnit::Nanosecond, None))?;
    Ok(timestamps
        .as_any()
        .downcast_ref::<TimestampNanosecondArray>()
        .ok_or("RFC3339 cast did not produce TimestampNanosecond")?
        .value(0))
}

fn catalog_batch(
    catalog: &VelorixRelationCatalogV1,
    rows: &[(Map<String, Value>, i64)],
    include_weight: bool,
) -> Result<RecordBatch, DynError> {
    let mut fields = Vec::new();
    let mut arrays = Vec::new();
    for column in &catalog.relation_schema.columns {
        if column.semantic_role == RelationSemanticRoleV1::Weight && !include_weight {
            continue;
        }
        if column.semantic_role != RelationSemanticRoleV1::Weight {
            for (row, _) in rows {
                let value = row
                    .get(&column.name)
                    .ok_or_else(|| format!("missing source column {}", column.name))?;
                if value.is_null() && !column.nullable {
                    return Err(format!("NULL in non-null source column {}", column.name).into());
                }
                if !value.is_null()
                    && matches!(column.physical_arrow_type, ArrowPhysicalTypeV1::Utf8)
                    && !value.is_string()
                {
                    return Err(format!("expected text in source column {}", column.name).into());
                }
            }
        }
        let (field, array): (Field, ArrayRef) = match &column.physical_arrow_type {
            ArrowPhysicalTypeV1::Utf8 => (
                Field::new(&column.name, DataType::Utf8, column.nullable),
                Arc::new(StringArray::from(
                    rows.iter()
                        .map(|(row, _)| row[&column.name].as_str())
                        .collect::<Vec<_>>(),
                )),
            ),
            ArrowPhysicalTypeV1::Int64 => {
                let values = if column.semantic_role == RelationSemanticRoleV1::Weight {
                    rows.iter()
                        .map(|(_, weight)| Some(*weight))
                        .collect::<Vec<_>>()
                } else {
                    rows.iter()
                        .map(|(row, _)| {
                            let value = &row[&column.name];
                            if value.is_null() {
                                Ok(None)
                            } else {
                                value.as_i64().map(Some).ok_or_else(|| {
                                    format!("expected Int64 in source column {}", column.name)
                                })
                            }
                        })
                        .collect::<Result<Vec<_>, _>>()?
                };
                (
                    Field::new(&column.name, DataType::Int64, column.nullable),
                    Arc::new(Int64Array::from(values)),
                )
            }
            ArrowPhysicalTypeV1::TimestampNanosecond { timezone } => {
                let values = rows
                    .iter()
                    .map(|(row, _)| {
                        let value = &row[&column.name];
                        if value.is_null() {
                            Ok(None)
                        } else {
                            timestamp_value_ns(value).map(Some)
                        }
                    })
                    .collect::<Result<Vec<_>, _>>()?;
                let data_type =
                    DataType::Timestamp(TimeUnit::Nanosecond, timezone.clone().map(Into::into));
                (
                    Field::new(&column.name, data_type, column.nullable),
                    Arc::new(
                        TimestampNanosecondArray::from(values).with_timezone_opt(timezone.clone()),
                    ),
                )
            }
            ArrowPhysicalTypeV1::Float64 => {
                let values = rows
                    .iter()
                    .map(|(row, _)| {
                        let value = &row[&column.name];
                        if value.is_null() {
                            Ok(None)
                        } else {
                            value
                                .as_f64()
                                .filter(|value| value.is_finite())
                                .map(Some)
                                .ok_or_else(|| {
                                    format!(
                                        "expected finite Float64 in source column {}",
                                        column.name
                                    )
                                })
                        }
                    })
                    .collect::<Result<Vec<_>, _>>()?;
                (
                    Field::new(&column.name, DataType::Float64, column.nullable),
                    Arc::new(Float64Array::from(values)),
                )
            }
            other => return Err(format!("unsupported corpus Arrow type {other:?}").into()),
        };
        fields.push(field);
        arrays.push(array);
    }
    Ok(RecordBatch::try_new(Arc::new(Schema::new(fields)), arrays)?)
}

fn apply_source_change(source: &mut SourceState, change: &Change) -> Result<(), DynError> {
    let relation = source
        .get_mut(&change.relation)
        .ok_or_else(|| format!("unknown relation {}", change.relation))?;
    match change.op.as_str() {
        "insert" => {
            let row = change.after.as_ref().unwrap();
            relation.insert(primary_key(&change.relation, row)?, row.clone());
        }
        "update" => {
            let before = change.before.as_ref().unwrap();
            let after = change.after.as_ref().unwrap();
            relation.remove(&primary_key(&change.relation, before)?);
            relation.insert(primary_key(&change.relation, after)?, after.clone());
        }
        "delete" => {
            let before = change.before.as_ref().unwrap();
            relation.remove(&primary_key(&change.relation, before)?);
        }
        other => return Err(format!("unsupported corpus operation {other}").into()),
    }
    Ok(())
}

fn primary_key(relation: &str, row: &Map<String, Value>) -> Result<String, DynError> {
    let column = match relation {
        "orders" => "order_id",
        "customers" => "customer_id",
        "products" => "product_id",
        other => return Err(format!("unknown corpus relation {other}").into()),
    };
    Ok(canonical_json(&row[column]))
}

fn plan_evidence(plan: &VelorixLogicalViewPlanV1) -> Result<ComparisonPlanEvidenceV1, DynError> {
    let implementation = plan
        .execution_implementation
        .as_ref()
        .ok_or("admitted plan has no execution implementation")?;
    Ok(ComparisonPlanEvidenceV1 {
        native_logical_plan: NativeIdentityEvidenceV1::Available {
            identity: plan
                .plan_hash
                .clone()
                .ok_or("admitted plan has no plan hash")?,
        },
        native_physical_dag: NativeIdentityEvidenceV1::Available {
            identity: implementation.physical_operator_dag_hash.clone(),
        },
        diagnostic_explain_digest: None,
    })
}

fn bag_digest(rows: &[WeightedCanonicalRowV1]) -> Result<String, DynError> {
    let mut bag = BTreeMap::<String, i64>::new();
    for row in rows {
        *bag.entry(row.row.clone()).or_default() += row.weight;
    }
    bag.retain(|_, weight| *weight != 0);
    Ok(stable_bytes_hash(&serde_json::to_vec(&bag)?))
}

fn canonical_json(value: &Value) -> String {
    match value {
        Value::Null | Value::Bool(_) | Value::Number(_) | Value::String(_) => {
            serde_json::to_string(value).unwrap()
        }
        Value::Array(values) => format!(
            "[{}]",
            values
                .iter()
                .map(canonical_json)
                .collect::<Vec<_>>()
                .join(",")
        ),
        Value::Object(values) => {
            let mut fields = values
                .iter()
                .map(|(key, value)| {
                    format!(
                        "{}:{}",
                        serde_json::to_string(key).unwrap(),
                        canonical_json(value)
                    )
                })
                .collect::<Vec<_>>();
            fields.sort();
            format!("{{{}}}", fields.join(","))
        }
    }
}

fn corpus_catalogs() -> Result<Vec<VelorixRelationCatalogV1>, DynError> {
    Ok(vec![
        relation_catalog(
            "orders",
            "order_id",
            vec![
                (
                    "order_id",
                    VelorixLogicalTypeV1::Utf8,
                    ArrowPhysicalTypeV1::Utf8,
                ),
                (
                    "customer_id",
                    VelorixLogicalTypeV1::Utf8,
                    ArrowPhysicalTypeV1::Utf8,
                ),
                (
                    "product_id",
                    VelorixLogicalTypeV1::Utf8,
                    ArrowPhysicalTypeV1::Utf8,
                ),
                (
                    "amount",
                    VelorixLogicalTypeV1::Int64,
                    ArrowPhysicalTypeV1::Int64,
                ),
                (
                    "event_time",
                    VelorixLogicalTypeV1::Timestamp { timezone: None },
                    ArrowPhysicalTypeV1::TimestampNanosecond { timezone: None },
                ),
            ],
            Some("event_time"),
        )?,
        relation_catalog(
            "customers",
            "customer_id",
            vec![
                (
                    "customer_id",
                    VelorixLogicalTypeV1::Utf8,
                    ArrowPhysicalTypeV1::Utf8,
                ),
                (
                    "region",
                    VelorixLogicalTypeV1::Utf8,
                    ArrowPhysicalTypeV1::Utf8,
                ),
            ],
            None,
        )?,
        relation_catalog(
            "products",
            "product_id",
            vec![
                (
                    "product_id",
                    VelorixLogicalTypeV1::Utf8,
                    ArrowPhysicalTypeV1::Utf8,
                ),
                (
                    "category",
                    VelorixLogicalTypeV1::Utf8,
                    ArrowPhysicalTypeV1::Utf8,
                ),
            ],
            None,
        )?,
    ])
}

fn relation_catalog(
    relation_id: &str,
    primary_key: &str,
    columns: Vec<(&str, VelorixLogicalTypeV1, ArrowPhysicalTypeV1)>,
    event_time: Option<&str>,
) -> Result<VelorixRelationCatalogV1, DynError> {
    let mut relation_columns = columns
        .into_iter()
        .enumerate()
        .map(
            |(ordinal, (name, logical_type, physical_arrow_type))| RelationColumnV1 {
                column_id: name.to_string(),
                name: name.to_string(),
                logical_type,
                physical_arrow_type,
                nullable: false,
                ordinal: ordinal as u32,
                semantic_role: if name == primary_key {
                    RelationSemanticRoleV1::PrimaryKey
                } else if Some(name) == event_time {
                    RelationSemanticRoleV1::EventTime
                } else {
                    RelationSemanticRoleV1::Value
                },
            },
        )
        .collect::<Vec<_>>();
    relation_columns.push(RelationColumnV1 {
        column_id: "delta".to_string(),
        name: "delta".to_string(),
        logical_type: VelorixLogicalTypeV1::Int64,
        physical_arrow_type: ArrowPhysicalTypeV1::Int64,
        nullable: false,
        ordinal: relation_columns.len() as u32,
        semantic_role: RelationSemanticRoleV1::Weight,
    });
    let relation_schema = VelorixRelationSchemaV1 {
        relation_id: relation_id.to_string(),
        relation_name: relation_id.to_string(),
        relation_version: "corpus-v1".to_string(),
        columns: relation_columns,
        primary_key_column_ids: vec![primary_key.to_string()],
        weight_column_id: "delta".to_string(),
        allowed_operations: vec![RelationOperationV1::Insert, RelationOperationV1::Delete],
        event_time_column_id: event_time.map(str::to_string),
    };
    let fingerprint = SchemaFingerprintV1::for_relation_schema(&relation_schema)?;
    Ok(VelorixRelationCatalogV1 {
        relation_source: VelorixRelationSourceV1::SourceRelation,
        schema_version: RELATION_SCHEMA_VERSION_V1,
        relation_schema,
        schema_fingerprint: fingerprint.clone(),
        datafusion_registration: DataFusionRegistrationV1 {
            name: relation_id.to_string(),
            mode: DataFusionRegistrationModeV1::Table,
        },
        incremental_relation: IncrementalRelationBindingV1 {
            relation_id: relation_id.to_string(),
            schema_fingerprint: fingerprint,
        },
        incremental_adapter: IncrementalAdapterBindingV1 {
            adapter_id: CATALOG_GENERIC_INCREMENTAL_ADAPTER_ID.to_string(),
        },
    })
}

fn output_schema(workload: &str) -> Result<RelationSchema, DynError> {
    let (columns, primary_key) = match workload {
        "filter_project" => (
            vec![
                ("order_id", SqlDataType::Utf8),
                ("doubled", SqlDataType::Int64),
            ],
            vec!["order_id"],
        ),
        "aggregate" => (
            vec![
                ("customer_id", SqlDataType::Utf8),
                ("total", SqlDataType::Int64),
                ("order_count", SqlDataType::Int64),
                ("minimum", SqlDataType::Int64),
                ("maximum", SqlDataType::Int64),
                ("average", SqlDataType::Float64),
            ],
            vec!["customer_id"],
        ),
        "distinct_aggregate" => (
            vec![
                ("customer_id", SqlDataType::Utf8),
                ("product_count", SqlDataType::Int64),
            ],
            vec!["customer_id"],
        ),
        "inner_join" => (
            vec![("region", SqlDataType::Utf8), ("total", SqlDataType::Int64)],
            vec!["region"],
        ),
        "left_join" => (
            vec![
                ("customer_id", SqlDataType::Utf8),
                ("order_count", SqlDataType::Int64),
            ],
            vec!["customer_id"],
        ),
        "top_k" => (
            vec![
                ("customer_id", SqlDataType::Utf8),
                ("total", SqlDataType::Int64),
            ],
            vec!["customer_id"],
        ),
        "fixed_window" => (
            vec![
                ("customer_id", SqlDataType::Utf8),
                ("window_start", SqlDataType::Int64),
                ("total", SqlDataType::Int64),
            ],
            vec!["customer_id", "window_start"],
        ),
        "ranking" => (
            vec![
                ("customer_id", SqlDataType::Utf8),
                ("order_id", SqlDataType::Utf8),
                ("rank", SqlDataType::Int64),
            ],
            vec!["order_id"],
        ),
        "chained_view" => return Err("chained view has multiple output schemas".into()),
        other => return Err(format!("unknown workload {other}").into()),
    };
    Ok(RelationSchema {
        relation_id: format!("corpus_{workload}"),
        relation_name: format!("corpus_{workload}"),
        relation_version: "v1".to_string(),
        schema_fingerprint: format!("corpus-{workload}-v1"),
        columns: columns
            .into_iter()
            .map(|(name, data_type)| ColumnSchema {
                name: name.to_string(),
                data_type,
                nullable: false,
            })
            .collect(),
        primary_key: primary_key.into_iter().map(str::to_string).collect(),
    })
}

fn standing_identity(workload: &str, sql: &str) -> StandingProgramIdentity {
    StandingProgramIdentity {
        tenant_id: "corpus".to_string(),
        program_id: "incremental-sql-baseline".to_string(),
        view_ids: vec![workload.to_string()],
        sql_hash: stable_bytes_hash(sql.as_bytes()),
        input_catalog_hash: format!("sha256:{}", "1".repeat(64)),
        output_schema_hash: format!("sha256:{}", "2".repeat(64)),
        planner_identity: "velorix-logical-view-planner@1".to_string(),
        builtin_runtime_identities: vec![BuiltinRuntimeIdentity {
            name: CRATE_NAME.to_string(),
            version: env!("CARGO_PKG_VERSION").to_string(),
        }],
        runtime_capabilities: vec!["materialized-view-runtime-v1".to_string()],
        runtime_compatibility: "velorix-materialized-view-runtime-v1".to_string(),
        checkpoint_codec_identity: "velorix-standing-program-checkpoint-v1".to_string(),
        native_code_policy: NativeCodePolicy::DisabledNoExternalDependencies,
    }
}

fn arguments() -> Result<(PathBuf, String), DynError> {
    let mut output = None;
    let mut source_revision = None;
    let mut args = std::env::args().skip(1);
    while let Some(argument) = args.next() {
        match argument.as_str() {
            "--output" => output = args.next().map(PathBuf::from),
            "--source-revision" => source_revision = args.next(),
            other => return Err(format!("unknown argument {other}").into()),
        }
    }
    Ok((
        output.ok_or("--output is required")?,
        source_revision.ok_or("--source-revision is required")?,
    ))
}
