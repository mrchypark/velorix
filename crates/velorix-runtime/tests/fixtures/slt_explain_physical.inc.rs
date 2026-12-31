// EXPLAIN only: keep the actual Arrow buffers of a small, losslessly
// checkable projection. The derived CREATE is never executed or registered
// with the native adapter. COPY history still uses its own narrower proof.
enum PhysicalInput {
    Named(String),
    Literal(RecordBatch),
}

struct PhysicalProjection {
    name: String,
    input: PhysicalInput,
    columns: Vec<Column>,
    query: Box<Query>,
    write: usize,
}

fn epoch_type(target: &str) -> Option<DataType> {
    use arrow::datatypes::TimeUnit;
    let unit = match target {
        "Timestamp(s)" | "Timestamp(Second, None)" => TimeUnit::Second,
        "Timestamp(ms)" | "Timestamp(Millisecond, None)" => TimeUnit::Millisecond,
        "Timestamp(us)" | "Timestamp(Microsecond, None)" => TimeUnit::Microsecond,
        "Timestamp(ns)" | "Timestamp(Nanosecond, None)" => TimeUnit::Nanosecond,
        _ => return None,
    };
    Some(DataType::Timestamp(unit, None))
}

fn constant_input(expr: &Expr, ty: &DataType) -> Option<ArrayRef> {
    if let (DataType::Date64, Expr::TypedString(date)) = (ty, expr) {
        let SqlValue::SingleQuotedString(value) = &date.value.value else {
            return None;
        };
        if date.data_type.to_string() == "DATE" && value.len() == 10 {
            return Some(Arc::new(StringArray::from(vec![value.as_str()])));
        }
        return None;
    }
    if !ctas_literal(expr) {
        return None;
    }
    let ticks = expr.to_string().parse::<i64>().ok()?;
    Some(Arc::new(Int64Array::from(vec![ticks])))
}

fn inline_source(relation: &TableFactor) -> Option<(String, String)> {
    let TableFactor::Derived {
        lateral: false,
        subquery,
        alias: Some(alias),
        sample: None,
    } = relation
    else {
        return None;
    };
    let SetExpr::Values(values) = subquery.body.as_ref() else {
        return None;
    };
    if !bare_values_query(subquery)
        || !(1..=64).contains(&values.rows.len())
        || !(1..=16).contains(&alias.columns.len())
        || values.rows.iter().any(|row| row.len() != alias.columns.len())
        || !ctas_values_are_literals(&subquery.body)
        || alias.columns.iter().any(|c| plain(&c.name).is_none())
    {
        return None;
    }
    let names = alias.columns.iter().map(|c| c.name.to_string()).collect::<Vec<_>>();
    let suffix = format!(" FROM ({subquery}) AS {}({})", alias.name, names.join(", "));
    Some((plain(&alias.name)?, suffix))
}

// Only a plain SELECT of aliased epoch casts, or a projection of literal
// VALUES. Rebuild the complete whitelist model to catch function modifiers,
// extra clauses, additional sources, and aliases with unmodeled options.
fn literal_projection(query: &Query) -> Option<(PhysicalInput, Vec<Column>)> {
    let SetExpr::Select(select) = query.body.as_ref() else {
        return None;
    };
    if !(1..=16).contains(&select.projection.len()) {
        return None;
    }
    let (qualifier, suffix) = match select.from.as_slice() {
        [] => (None, String::new()),
        [from] if from.joins.is_empty() => {
            let (name, suffix) = inline_source(&from.relation)?;
            (Some(name), suffix)
        }
        _ => return None,
    };

    let mut fields = Vec::new();
    let mut columns = Vec::new();
    let mut names = BTreeSet::new();
    let mut constants = Vec::new();
    let mut physical = false;
    for item in &select.projection {
        let (expr, alias) = match item {
            SelectItem::UnnamedExpr(expr) => (expr, None),
            SelectItem::ExprWithAlias { expr, alias } => (expr, Some(alias)),
            _ => return None,
        };
        let (arg, ty, field) = if let Expr::Function(f) = expr {
            let (arg, target) = ctas_arrow_cast_args(expr)?;
            let ty = match target {
                "Date64" => DataType::Date64,
                "Date32" if qualifier.is_some() => DataType::Date32,
                "Float16" if qualifier.is_some() => DataType::Float16,
                "Float32" if qualifier.is_some() => DataType::Float32,
                "Float64" if qualifier.is_some() => DataType::Float64,
                _ if qualifier.is_none() => epoch_type(target)?,
                _ => return None,
            };
            physical |= matches!(ty, DataType::Date64 | DataType::Float16 | DataType::Timestamp(..));
            let field = format!("{}({arg}, '{target}') AS {}", f.name, alias?);
            (arg, Some(ty), field)
        } else if alias.is_none() {
            (expr, None, expr.to_string())
        } else {
            return None;
        };
        let input = if let Some(relation) = &qualifier {
            match arg {
                Expr::Identifier(id) => plain(id)?,
                Expr::CompoundIdentifier(ids) if ids.len() == 2 && plain(&ids[0])? == *relation => {
                    plain(&ids[1])?
                }
                _ => return None,
            }
        } else {
            let name = plain(alias?)?;
            constants.push((name.clone(), constant_input(arg, ty.as_ref()?)?));
            name
        };
        let output = match alias {
            Some(id) => plain(id)?,
            None => input.clone(),
        };
        if !names.insert(output.clone()) {
            return None;
        }
        fields.push(field);
        columns.push(Column {
            input,
            output,
            cast: ty,
        });
    }
    if !physical {
        return None;
    }
    let model = format!("SELECT {}{suffix}", fields.join(", "));
    let Statement::Query(parsed) = parse_one(&model).ok()? else {
        return None;
    };
    if parsed.as_ref() != query {
        return None;
    }
    let batch = if qualifier.is_some() {
        // Reuse the adapter's independent VALUES type, alias and cell checks.
        let inline = inline_ctas_values(&model, None, &[]).ok()??;
        slt_oracle_source_batch(&inline.table)
    } else {
        RecordBatch::try_from_iter(constants).ok()?
    };
    for column in &columns {
        let source = batch.column_by_name(&column.input)?.data_type();
        let valid = match (column.cast.as_ref(), source) {
            (None, _) | (Some(DataType::Date64 | DataType::Timestamp(_, None)), DataType::Int64)
            | (Some(DataType::Date32), DataType::Utf8 | DataType::Utf8View)
            | (Some(DataType::Float16 | DataType::Float32 | DataType::Float64), DataType::Float64) => true,
            (Some(DataType::Date64), DataType::Utf8) => qualifier.is_none(),
            _ => false,
        };
        if !valid {
            return None;
        }
    }
    Some((PhysicalInput::Literal(batch), columns))
}

#[derive(Default)]
struct PhysicalCatalog {
    sources: Vec<(usize, Df)>,
    projections: Vec<PhysicalProjection>,
}

fn physical_catalog(statements: Vec<Df>) -> Option<PhysicalCatalog> {
    let mut catalog = PhysicalCatalog::default();
    let mut names = BTreeSet::new();
    let mut sources = BTreeSet::new();
    let mut used = BTreeSet::new();
    for (write, statement) in statements.into_iter().enumerate() {
        let Df::Statement(stmt) = &statement else {
            return None;
        };
        let Statement::CreateTable(table) = stmt.as_ref() else {
            return None;
        };
        let name = simple_relation_name(&table.name)?;
        let query = table.query.as_ref()?;
        if !ordinary_create_shape_supported(table) || !names.insert(name.clone()) {
            return None;
        }
        if let SetExpr::Values(values) = query.body.as_ref() {
            if !(1..=64).contains(&values.rows.len())
                || !(1..=16).contains(&table.columns.len())
                || !ctas_values_are_literals(&query.body)
                || !matches!(explain_catalog_56::declaration(table), Ok(None))
            {
                return None;
            }
            sources.insert(name);
            catalog.sources.push((write, statement));
            continue;
        }
        if !table.columns.is_empty() {
            return None;
        }
        let (input, columns) = match shape(stmt, query) {
            Some((source, Shape::Project(columns)))
                if sources.contains(&source)
                    && columns.iter().any(|c| c.cast == Some(DataType::Date64)) =>
            {
                used.insert(source.clone());
                (PhysicalInput::Named(source), columns)
            }
            None => literal_projection(query)?,
            _ => return None,
        };
        catalog.projections.push(PhysicalProjection {
            name,
            input,
            columns,
            query: query.clone(),
            write,
        });
    }
    (!catalog.projections.is_empty() && sources == used).then_some(catalog)
}

// Only needed when the scoped session observed non-default identifier
// handling. Use the same whole-catalog proof as provider selection, not a
// single cast or a table name from a possibly retired generation.
pub(super) fn uses_physical_catalog(setup: &[(String, String, usize)]) -> bool {
    if setup.len() > 32
        || setup.iter().map(|(_, sql, _)| sql.len()).sum::<usize>() > 64 * 1024
        || setup.iter().any(|(_, sql, _)| contains_remote_location(sql))
    {
        return false;
    }
    setup
        .iter()
        .map(|(_, sql, _)| explain_single_56(sql))
        .collect::<Option<Vec<_>>>()
        .and_then(physical_catalog)
        .is_some()
}

// The scoped oracle stream retains successful SET/RESETs interleaved with
// live writes. Capture the same starting session as relation_scope_with_explain,
// then snapshot each write, never a setting observed at the final EXPLAIN.
async fn physical_write_configs(
    setup: &[String],
    sizes: &[usize],
    oracle: &[String],
) -> Result<Vec<SessionConfig>, String> {
    use datafusion::logical_expr::Statement as PlanStatement;

    let ctx = SessionContext::new_with_config(SessionConfig::new().with_target_partitions(4));
    let mut configs = Vec::with_capacity(setup.len());
    for sql in oracle {
        if setup.get(configs.len()) == Some(sql) {
            let config = ctx.state().config().clone();
            if sizes.get(configs.len()) != Some(&config.batch_size())
                || !(1..=1024).contains(&config.target_partitions())
                || config.options().catalog.location.is_some()
                || !config.options().sql_parser.enable_ident_normalization
                || config.options().sql_parser.parse_float_as_decimal
            {
                return Err("unverified EXPLAIN physical write settings".into());
            }
            configs.push(config);
            continue;
        }
        // Never dispatch DDL, reads, or other statements from the oracle.
        let statement = explain_single_56(sql).ok_or("invalid EXPLAIN physical history")?;
        match &statement {
            Df::Reset(_) => {}
            Df::Statement(stmt)
                if matches!(stmt.as_ref(), Statement::Set(_) | Statement::Reset(_)) => {}
            _ => return Err("EXPLAIN physical write history mismatch".into()),
        }
        let plan = ctx
            .state()
            .statement_to_plan(statement)
            .await
            .map_err(|e| e.to_string())?;
        let key = match &plan {
            LogicalPlan::Statement(PlanStatement::SetVariable(s)) => &s.variable,
            LogicalPlan::Statement(PlanStatement::ResetVariable(s)) => &s.variable,
            _ => return Err("unexpected EXPLAIN physical setting plan".into()),
        };
        // Later settings cannot change a completed write. Identifier mode
        // still controls column binding at EXPLAIN, including a later RESET.
        if configs.len() == setup.len() && key != "datafusion.sql_parser.enable_ident_normalization" {
            continue;
        }
        if !explain_plan_setting_56(sql)
            && !matches!(
                key.as_str(),
                "datafusion.execution.target_partitions"
                    | "datafusion.execution.batch_size"
                    | "datafusion.execution.time_zone"
                    | "datafusion.sql_parser.enable_ident_normalization"
                    | "datafusion.sql_parser.parse_float_as_decimal"
            )
        {
            return Err(format!("unsupported EXPLAIN physical write setting: {key}"));
        }
        ctx.execute_logical_plan(plan)
            .await
            .map_err(|e| e.to_string())?
            .collect()
            .await
            .map_err(|e| e.to_string())?;
    }
    if configs.len() != setup.len() {
        return Err("incomplete EXPLAIN physical write history".into());
    }
    if !ctx.state().config_options().sql_parser.enable_ident_normalization {
        return Err("explain_provider_identifier_normalization_unsupported".into());
    }
    Ok(configs)
}

// Round-robin repartition can interleave the original batches. Check every
// typed row exactly once (including duplicates) without sorting, coalescing,
// or otherwise changing the partitions supplied to the plan oracle.
fn verify_partitioned_projection(
    columns: &[Column],
    input: &RecordBatch,
    actual: &RecordBatch,
    partitions: usize,
) -> Option<()> {
    if partitions == 1 {
        return projection_matches(columns, input, actual);
    }
    if input.num_rows() != actual.num_rows() || !(1..=64).contains(&input.num_rows()) {
        return None;
    }
    let mut remaining = (0..input.num_rows()).collect::<Vec<_>>();
    for row in 0..actual.num_rows() {
        let output = actual.slice(row, 1);
        let matched = remaining.iter().position(|&candidate| {
            projection_matches(columns, &input.slice(candidate, 1), &output).is_some()
        })?;
        remaining.swap_remove(matched);
    }
    Some(())
}

#[test]
fn partitioned_projection_checks_whole_rows_and_multiplicity() {
    let columns = ["x", "y"].map(|name| Column {
        input: name.into(),
        output: name.into(),
        cast: None,
    });
    let batch = |x: [i64; 3], y: [i64; 3]| {
        RecordBatch::try_from_iter([
            ("x", Arc::new(Int64Array::from(x.to_vec())) as ArrayRef),
            ("y", Arc::new(Int64Array::from(y.to_vec())) as ArrayRef),
        ])
        .unwrap()
    };
    let original = batch([1, 1, 2], [7, 7, 8]);
    let reordered = batch([1, 2, 1], [7, 8, 7]);
    assert!(verify_partitioned_projection(&columns, &original, &reordered, 2).is_some());
    assert!(verify_partitioned_projection(&columns, &original, &reordered, 1).is_none());
    for invalid in [batch([1, 2, 2], [7, 8, 8]), batch([1, 1, 2], [7, 8, 7])] {
        assert!(verify_partitioned_projection(&columns, &original, &invalid, 2).is_none());
    }
}

pub(super) async fn physical_providers(
    statements: Vec<Df>,
    setup: &[String],
    sizes: &[usize],
    oracle: &[String],
) -> Result<Option<ExplainProviders56>, String> {
    let Some(catalog) = physical_catalog(statements) else {
        return Ok(None);
    };
    let configs = physical_write_configs(setup, sizes, oracle).await?;
    let mut tables = ExplainProviders56::new();
    for (write, source) in catalog.sources {
        let ctx = SessionContext::new_with_config(configs[write].clone());
        tables.extend(explain_catalog_56::providers_in(ctx, vec![source], &[sizes[write]]).await?);
    }
    for step in catalog.projections {
        let ctx = SessionContext::new_with_config(configs[step.write].clone());
        let input = match step.input {
            PhysicalInput::Literal(batch) => batch,
            PhysicalInput::Named(source) => {
                let (_, provider) = tables
                    .iter()
                    .find(|(n, _)| n == &source)
                    .ok_or("missing EXPLAIN projection source")?;
                let batches = ctx
                    .read_table(provider.clone())
                    .map_err(|e| e.to_string())?
                    .collect()
                    .await
                    .map_err(|e| e.to_string())?;
                decode_slt_rows(&batches, RowPurpose::Fixture)?;
                let batch = concat_batches(&provider.schema(), &batches).map_err(|e| e.to_string())?;
                if step.columns.iter().any(|column| {
                    !batch.column_by_name(&column.input)
                        .is_some_and(|array| declared_projection_input(column, array.data_type()))
                }) {
                    return Err("unsupported EXPLAIN projection input".into());
                }
                if ctx
                    .register_table(source.as_str(), provider.clone())
                    .map_err(|e| e.to_string())?
                    .is_some()
                {
                    return Err("duplicate EXPLAIN projection input".into());
                }
                batch
            }
        };
        let plan = ctx
            .state()
            .statement_to_plan(Df::Statement(Box::new(Statement::Query(step.query))))
            .await
            .map_err(|e| e.to_string())?;
        if !matches!(plan, LogicalPlan::Projection(_)) {
            return Err("unexpected EXPLAIN physical projection plan".into());
        }
        // As for CTAS, retain the optimizer's actual partitions (including
        // empty ones). A target partition count is not a physical layout.
        let partitions = ctx
            .execute_logical_plan(plan)
            .await
            .map_err(|e| e.to_string())?
            .collect_partitioned()
            .await
            .map_err(|e| e.to_string())?;
        let schema = partitions
            .iter()
            .flatten()
            .next()
            .ok_or("empty EXPLAIN physical projection")?
            .schema();
        let actual = concat_batches(&schema, partitions.iter().flatten()).map_err(|e| e.to_string())?;
        verify_partitioned_projection(&step.columns, &input, &actual, partitions.len())
            .ok_or_else(|| format!("EXPLAIN physical projection mismatch for {}", step.name))?;
        let provider = datafusion::datasource::MemTable::try_new(schema, partitions)
            .map_err(|e| e.to_string())?;
        tables.push((step.name, Arc::new(provider)));
    }
    Ok(Some(tables))
}
