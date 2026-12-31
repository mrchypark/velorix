// DF 56.0.0, sqllogictest/src/engines: conversion::varchar_to_str, then
// datafusion_engine::normalize::{expand_row, normalize_paths}, in that order.
fn render_explain_56(
    batches: &[datafusion::arrow::record_batch::RecordBatch],
) -> Result<Vec<String>, String> {
    use datafusion::arrow::array::{Array, StringArray};

    fn varchar(value: &str) -> String {
        if value.is_empty() {
            "(empty)".to_owned()
        } else {
            value.trim_end_matches('\n').replace('\0', "\\0")
        }
    }

    if batches.is_empty() {
        return Err("EXPLAIN: no batch to verify TT schema".into());
    }
    let expected = datafusion::logical_expr::LogicalPlan::explain_schema();
    let root = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .ancestors()
        .nth(2)
        .ok_or("EXPLAIN: missing workspace root")?;
    let root = object_store::path::Path::parse(
        root.to_string_lossy()
            .replace(std::path::MAIN_SEPARATOR, "/"),
    )
    .map_err(|err| format!("EXPLAIN: invalid workspace root: {err}"))?;
    let root: &str = root.as_ref();
    let normalize = |s: &str| s.replace(root, "WORKSPACE_ROOT");

    let mut lines = Vec::new();
    for (index, batch) in batches.iter().enumerate() {
        if batch.schema() != expected {
            return Err(format!(
                "EXPLAIN batch {index}: expected TT (plan_type Utf8 NOT NULL, plan Utf8 NOT NULL), got {:?}",
                batch.schema()
            ));
        }
        let column = |i: usize| {
            batch
                .column(i)
                .as_any()
                .downcast_ref::<StringArray>()
                .filter(|array| array.null_count() == 0)
                .ok_or_else(|| format!("EXPLAIN batch {index} column {i}: expected non-null Utf8"))
        };
        let kinds = column(0)?;
        let plans = column(1)?;
        for row in 0..batch.num_rows() {
            let kind = normalize(&varchar(kinds.value(row)));
            let plan = varchar(plans.value(row));
            if !plan.contains('\n') {
                lines.push(format!("{kind} {}", normalize(&plan)));
                continue;
            }
            lines.push(kind);
            for (i, line) in plan.split('\n').enumerate() {
                let content = line.trim_start();
                // Upstream counts UTF-8 bytes, not characters or tab stops.
                let indent = "-".repeat(line.len() - content.len());
                lines.push(normalize(&format!("{:02}){indent}{content}", i + 1)));
            }
        }
    }
    Ok(lines)
}

#[cfg(test)]
mod explain_format_56_tests {
    use super::render_explain_56;
    use datafusion::arrow::{
        array::StringArray,
        datatypes::{DataType, Field, Schema},
        record_batch::RecordBatch,
    };
    use std::sync::Arc;

    fn batch(kinds: Vec<&str>, plans: Vec<&str>) -> RecordBatch {
        RecordBatch::try_new(
            datafusion::logical_expr::LogicalPlan::explain_schema(),
            vec![
                Arc::new(StringArray::from(kinds)),
                Arc::new(StringArray::from(plans)),
            ],
        )
        .unwrap()
    }

    #[test]
    fn preserves_batch_order_and_restarts_numbering_per_multiline_plan() {
        let logical = batch(
            vec!["logical_plan", "logical_plan after rule"],
            vec!["EmptyRelation: rows=0\n\n", "Sort: x\n  Scan: t\n"],
        );
        let physical = batch(
            vec!["physical_plan"],
            vec!["ProjectionExec: expr=[x@0 as x]\n  RepartitionExec: partition_count=7\n"],
        );
        assert_eq!(
            render_explain_56(&[logical, physical]).unwrap(),
            [
                "logical_plan EmptyRelation: rows=0",
                "logical_plan after rule",
                "01)Sort: x",
                "02)--Scan: t",
                "physical_plan",
                "01)ProjectionExec: expr=[x@0 as x]",
                "02)--RepartitionExec: partition_count=7",
            ]
        );
    }

    #[test]
    fn preserves_blank_lines_trailing_spaces_and_non_indentation_bytes() {
        let rows = batch(
            vec!["", "type\0\n", "plan"],
            vec!["", "  single  \n", "x\0  \r\n\n\t\u{2003}y  \n\n"],
        );
        assert_eq!(
            render_explain_56(&[rows]).unwrap(),
            [
                "(empty) (empty)",
                "type\\0   single  ",
                "plan",
                "01)x\\0  \r",
                "02)",
                "03)----y  ",
            ]
        );
    }

    #[test]
    fn normalizes_only_the_workspace_object_store_path() {
        let root = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
            .ancestors()
            .nth(2)
            .unwrap()
            .to_string_lossy()
            .replace(std::path::MAIN_SEPARATOR, "/");
        let path = format!(
            "Scan: {}/data/t.csv\n  Scan: other/data/t.csv",
            root.trim_start_matches('/')
        );
        let rows = batch(vec!["physical_plan"], vec![&path]);
        assert_eq!(
            render_explain_56(&[rows]).unwrap(),
            [
                "physical_plan",
                "01)Scan: WORKSPACE_ROOT/data/t.csv",
                "02)--Scan: other/data/t.csv",
            ]
        );
    }

    #[test]
    fn rejects_missing_or_malformed_tt_even_in_later_empty_batches() {
        assert!(render_explain_56(&[]).is_err());
        let text = |name| Field::new(name, DataType::Utf8, false);
        for fields in [
            vec![text("plan")],
            vec![text("plan"), text("plan_type")],
            vec![
                text("plan_type"),
                Field::new("plan", DataType::LargeUtf8, false),
            ],
            vec![Field::new("plan_type", DataType::Utf8, true), text("plan")],
            vec![text("plan_type"), Field::new("plan", DataType::Utf8, true)],
        ] {
            let invalid = RecordBatch::new_empty(Arc::new(Schema::new(fields)));
            let valid = batch(vec!["logical_plan"], vec!["EmptyRelation: rows=0"]);
            assert!(render_explain_56(&[valid, invalid]).is_err());
        }
    }
}
