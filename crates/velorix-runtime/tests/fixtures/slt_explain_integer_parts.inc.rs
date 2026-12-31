// EXPLAIN fixture only. Plan the original checked query in an empty session.
// No COPY statement, filesystem URL or external relation enters the planner.
mod explain_integer_parts_56 {
    use super::*;
    use datafusion::{
        logical_expr::LogicalPlan,
        parquet::arrow::ArrowWriter,
        sql::{
            parser::{CopyToSource, Statement as Df},
            sqlparser::ast::{DataType as SqlType, Ident, Query, TableFactor},
        },
    };

    pub(super) const MAX_SQL_BYTES: usize = 8192;
    const INVALID: &str = "expected bounded integer VALUES or a simple aliased projection";

    pub(super) fn candidate(source: &CopyToSource) -> Option<&Query> {
        let CopyToSource::Query(query) = source else {
            return None;
        };
        match query.body.as_ref() {
            SetExpr::Values(_) => Some(query),
            SetExpr::Select(select)
                if matches!(
                    select.from.first().map(|t| &t.relation),
                    Some(TableFactor::Derived { alias: Some(_), .. })
                ) =>
            {
                Some(query)
            }
            _ => None,
        }
    }

    fn local(id: &Ident) -> bool {
        id.quote_style.is_none() && id.value.len() <= 64 && scratch_component_56(&id.value)
    }

    // Compare the entire SELECT with a model, including every query modifier.
    // Accept only * or one signed integer cast per input, in declaration order.
    fn dimensions(query: &Query) -> Option<(usize, usize)> {
        if let SetExpr::Values(_) = query.body.as_ref() {
            return values_dimensions(query);
        }
        let SetExpr::Select(select) = query.body.as_ref() else {
            return None;
        };
        let TableFactor::Derived {
            subquery,
            alias: Some(alias),
            ..
        } = &select.from.first()?.relation
        else {
            return None;
        };
        // Validate the borrowed input before copying it into the comparison
        // model. Never walk an arbitrary nested query to render or clone it.
        let (rows, width) = values_dimensions(subquery)?;
        let mut names = BTreeSet::new();
        if !local(&alias.name)
            || alias.at.is_some()
            || alias.columns.len() != width
            || !alias.columns.iter().all(|col| {
                col.data_type.is_none()
                    && local(&col.name)
                    && names.insert(col.name.value.to_ascii_lowercase())
            })
        {
            return None;
        }
        let Statement::Query(mut model) = parse_one("SELECT * FROM (VALUES (0)) AS t(a)").ok()?
        else {
            return None;
        };
        let SetExpr::Select(plain) = model.body.as_mut() else {
            return None;
        };
        if plain.projection != select.projection {
            if select.projection.len() != width {
                return None;
            }
            for (item, col) in select.projection.iter().zip(&alias.columns) {
                let SelectItem::ExprWithAlias {
                    expr: Expr::Cast { data_type, .. },
                    ..
                } = item
                else {
                    return None;
                };
                let ty = match data_type {
                    SqlType::TinyInt(None) => "TINYINT",
                    SqlType::SmallInt(None) => "SMALLINT",
                    SqlType::Int(None) => "INT",
                    SqlType::BigInt(None) => "BIGINT",
                    _ => return None,
                };
                let id = &col.name;
                let Statement::Query(expected) =
                    parse_one(&format!("SELECT CAST({id} AS {ty}) AS {id}")).ok()?
                else {
                    return None;
                };
                let SetExpr::Select(expected) = expected.body.as_ref() else {
                    return None;
                };
                if expected.projection.first()? != item {
                    return None;
                }
            }
            plain.projection.clone_from(&select.projection);
        }
        let TableFactor::Derived {
            subquery: input,
            alias: name,
            ..
        } = &mut plain.from[0].relation
        else {
            return None;
        };
        input.clone_from(subquery);
        *name = Some(alias.clone());
        (model.as_ref() == query).then_some((rows, width))
    }

    fn values_dimensions(input: &Query) -> Option<(usize, usize)> {
        let SetExpr::Values(values) = input.body.as_ref() else {
            return None;
        };
        let width = values.rows.first()?.len();
        let rows = values.rows.len();
        if !bare_values_query(input) || !(1..=64).contains(&rows) || !(1..=16).contains(&width) {
            return None;
        }
        let mut typed = vec![false; width];
        for row in &values.rows {
            if row.len() != width {
                return None;
            }
            for (cell, known) in row.iter().zip(&mut typed) {
                let literal = match cell {
                    Expr::Value(v) if matches!(v.value, SqlValue::Null) => continue,
                    Expr::UnaryOp {
                        op: UnaryOperator::Minus | UnaryOperator::Plus,
                        expr,
                    } => expr.as_ref(),
                    other => other,
                };
                if !matches!(literal, Expr::Value(v)
                    if matches!(&v.value, SqlValue::Number(n, false) if n.len() <= 19 && n.parse::<i64>().is_ok()))
                {
                    return None;
                }
                *known = true;
            }
        }
        typed.into_iter().all(|v| v).then_some((rows, width))
    }

    pub(super) async fn snapshot(query: &Query, ctx: &SessionContext) -> Result<Vec<u8>, String> {
        let state = ctx.state();
        let parquet = &state.config_options().execution.parquet;
        let (rows, width) = dimensions(query).ok_or(INVALID)?;
        // Only a shallow, validated tree reaches Display. Keep the normalized
        // limit too: compact SQL can grow when DataFusion inserts whitespace.
        if !(1..=1_048_576).contains(&parquet.max_row_group_size)
            || query.to_string().len() > MAX_SQL_BYTES
        {
            return Err("scratch VALUES query or row group limit".into());
        }
        let isolated = SessionContext::new();
        let statement = Df::Statement(Box::new(Statement::Query(Box::new(query.clone()))));
        let plan = isolated
            .state()
            .statement_to_plan(statement)
            .await
            .map_err(|e| e.to_string())?;
        let mut node = &plan;
        loop {
            match node {
                LogicalPlan::Projection(p) => node = p.input.as_ref(),
                LogicalPlan::SubqueryAlias(a) => node = a.input.as_ref(),
                LogicalPlan::Values(v)
                    if v.values.len() == rows && v.schema.fields().len() == width =>
                {
                    break;
                }
                _ => return Err("unexpected scratch VALUES plan".into()),
            }
        }
        let batches = isolated
            .execute_logical_plan(plan)
            .await
            .map_err(|e| e.to_string())?
            .collect()
            .await
            .map_err(|e| e.to_string())?;
        let [batch] = batches.as_slice() else {
            return Err("expected one scratch VALUES batch".into());
        };
        if batch.num_rows() != rows || batch.num_columns() != width {
            return Err("scratch VALUES shape mismatch".into());
        }
        let properties = parquet
            .into_writer_properties_builder()
            .map_err(|e| e.to_string())?
            .build();
        let mut writer = ArrowWriter::try_new(Vec::new(), batch.schema(), Some(properties))
            .map_err(|e| e.to_string())?;
        writer.write(batch).map_err(|e| e.to_string())?;
        let bytes = writer.into_inner().map_err(|e| e.to_string())?;
        if bytes.len() > 1024 * 1024 {
            return Err("scratch VALUES Parquet byte limit".into());
        }
        Ok(bytes)
    }
}
