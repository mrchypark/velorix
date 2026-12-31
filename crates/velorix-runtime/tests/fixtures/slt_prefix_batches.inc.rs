// Called only after strict_prefix::prepare has admitted the whole history.
// The fixture builder never sees the query under test or the replay session.
async fn verify_inactive_setup_56(
    history: &[EarlierStatement],
    oracle: &SessionContext,
) -> Result<Vec<String>, String> {
    let expected = prefix_batches::build(history)
        .map_err(|error| format!("immutable setup unavailable: {error}"))?;
    if expected.len() != history.len() {
        return Err(format!(
            "{CTAS_SCHEMA_MISMATCH}: incomplete fixture history"
        ));
    }
    let mut verified = Vec::with_capacity(expected.len());
    for (name, batch) in expected {
        let replay_error = |error: datafusion::error::DataFusionError| {
            format!("immutable setup replay {name}: {error}")
        };
        let frame = oracle.table(name.as_str()).await.map_err(replay_error)?;
        if frame.schema().fields() != batch.schema().fields() {
            return Err(format!(
                "{CTAS_SCHEMA_MISMATCH}: {name} fixture={:?}, oracle={:?}",
                batch.schema().fields(),
                frame.schema().fields()
            ));
        }
        let actual = frame.collect().await.map_err(replay_error)?;
        prefix_batches::compare(&name, &batch, &actual)?;
        verified.push(name);
    }
    Ok(verified)
}

mod prefix_batches {
    use super::*;
    use arrow::{
        array::{
            BooleanArray, FixedSizeListArray, Float64Array, LargeListArray, ListArray,
            new_empty_array, new_null_array,
        },
        buffer::OffsetBuffer,
        compute::{CastOptions, cast_with_options, concat},
    };
    use datafusion::{
        common::DFSchema,
        logical_expr::{LogicalPlan, LogicalPlanBuilder},
        sql::sqlparser::ast::{
            CreateTable, FunctionArg, FunctionArgExpr, FunctionArguments, Select, TableFactor,
        },
    };

    // The guard bounds each input at 32 rows. Consume one matching row at a
    // time: neither row order, partitioning, nor SLT display strings are keys.
    pub(super) fn compare(
        name: &str,
        fixture: &RecordBatch,
        actual: &[RecordBatch],
    ) -> Result<(), String> {
        let mut remaining: Vec<_> = (0..fixture.num_rows()).collect();
        let mismatch = || format!("CTAS_NATIVE_ORACLE_MISMATCH: immutable setup rows for {name}");
        for batch in actual {
            if fixture.schema().fields() != batch.schema().fields() {
                return Err(format!("{CTAS_SCHEMA_MISMATCH}: {name}"));
            }
            for row in 0..batch.num_rows() {
                let position =
                    remaining
                        .iter()
                        .position(|&idx| {
                            fixture.columns().iter().zip(batch.columns()).all(|(a, b)| {
                                a.slice(idx, 1).to_data() == b.slice(row, 1).to_data()
                            })
                        })
                        .ok_or_else(mismatch)?;
                remaining.swap_remove(position);
            }
        }
        if remaining.is_empty() {
            Ok(())
        } else {
            Err(mismatch())
        }
    }

    fn cast(array: ArrayRef, ty: &DataType) -> Result<ArrayRef, DynError> {
        if array.data_type() == ty {
            return Ok(array);
        }
        let options = CastOptions {
            safe: false,
            ..Default::default()
        };
        Ok(cast_with_options(array.as_ref(), ty, &options)?)
    }

    fn list_type(text: &str) -> Result<DataType, DynError> {
        let child = |ty| Arc::new(Field::new("item", ty, true));
        Ok(match text {
            "Int64" => DataType::Int64,
            "Float64" => DataType::Float64,
            "Utf8" => DataType::Utf8,
            "Boolean" => DataType::Boolean,
            _ => {
                let body = text.strip_suffix(')').ok_or("unsupported list type")?;
                if let Some(inner) = body.strip_prefix("List(") {
                    DataType::List(child(list_type(inner)?))
                } else if let Some(inner) = body.strip_prefix("LargeList(") {
                    DataType::LargeList(child(list_type(inner)?))
                } else {
                    let (width, inner) = body
                        .strip_prefix("FixedSizeList(")
                        .and_then(|s| s.split_once(", "))
                        .ok_or("invalid list type")?;
                    let width = width.parse::<i32>()?;
                    if !(1..=16).contains(&width) {
                        return Err("invalid fixed list width".into());
                    }
                    DataType::FixedSizeList(child(list_type(inner)?), width)
                }
            }
        })
    }

    fn args(expr: &Expr) -> Result<(String, Vec<&Expr>), DynError> {
        let Expr::Function(f) = expr else {
            return Err("expected constructor".into());
        };
        let FunctionArguments::List(list) = &f.args else {
            return Err("missing arguments".into());
        };
        if f.uses_odbc_syntax
            || !matches!(f.parameters, FunctionArguments::None)
            || f.filter.is_some()
            || f.null_treatment.is_some()
            || f.over.is_some()
            || !f.within_group.is_empty()
            || list.duplicate_treatment.is_some()
            || !list.clauses.is_empty()
        {
            return Err("unsupported constructor modifier".into());
        }
        let name = simple_relation_name(&f.name).ok_or("qualified constructor")?;
        let mut inputs = Vec::new();
        for arg in &list.args {
            let FunctionArg::Unnamed(FunctionArgExpr::Expr(input)) = arg else {
                return Err("invalid constructor argument".into());
            };
            inputs.push(input);
        }
        Ok((name, inputs))
    }

    fn cast_parts<'a>(inputs: &[&'a Expr]) -> Result<(&'a Expr, DataType), DynError> {
        let [input, Expr::Value(target)] = inputs else {
            return Err("invalid arrow_cast".into());
        };
        let SqlValue::SingleQuotedString(text) = &target.value else {
            return Err("nonliteral arrow_cast target".into());
        };
        Ok((*input, list_type(text)?))
    }

    // Build from the original AST, not from SQL execution. In particular,
    // empty lists, NULL parents and a list containing NULL have distinct buffers.
    fn cell(expr: &Expr, ty: &DataType) -> Result<ArrayRef, DynError> {
        let children: Vec<&Expr> = match expr {
            Expr::Value(v) if v.value == SqlValue::Null => return Ok(new_null_array(ty, 1)),
            Expr::Value(v) => {
                let value: ArrayRef = match &v.value {
                    SqlValue::Boolean(b) => Arc::new(BooleanArray::from(vec![*b])),
                    SqlValue::SingleQuotedString(s) => {
                        Arc::new(StringArray::from(vec![s.as_str()]))
                    }
                    SqlValue::Number(n, false) => return number(n, ty),
                    _ => return Err("unsupported literal".into()),
                };
                return cast(value, ty);
            }
            Expr::UnaryOp {
                op: UnaryOperator::Minus,
                ..
            } => return number(&expr.to_string(), ty),
            Expr::Array(a) => a.elem.iter().collect(),
            Expr::Function(_) => {
                let (name, inputs) = args(expr)?;
                match name.as_str() {
                    "make_array" => inputs,
                    "arrow_cast" => {
                        let (input, target) = cast_parts(&inputs)?;
                        if target != *ty {
                            return Err("mixed list cast layouts".into());
                        }
                        return cell(input, ty);
                    }
                    _ => return Err("unsupported constructor".into()),
                }
            }
            _ => return Err("not a literal".into()),
        };
        let field = match ty {
            DataType::List(field) | DataType::LargeList(field) => field,
            DataType::FixedSizeList(field, width) if *width as usize == children.len() => field,
            _ => return Err("invalid list layout or width".into()),
        };
        let elements = column(children, field.data_type())?;
        let n = elements.len();
        Ok(match ty {
            DataType::List(_) => Arc::new(ListArray::try_new(
                field.clone(),
                OffsetBuffer::new(vec![0, i32::try_from(n)?].into()),
                elements,
                None,
            )?),
            DataType::LargeList(_) => Arc::new(LargeListArray::try_new(
                field.clone(),
                OffsetBuffer::new(vec![0, i64::try_from(n)?].into()),
                elements,
                None,
            )?),
            DataType::FixedSizeList(_, width) => Arc::new(FixedSizeListArray::try_new(
                field.clone(),
                *width,
                elements,
                None,
            )?),
            _ => return Err("invalid list type".into()),
        })
    }

    fn number(n: &str, ty: &DataType) -> Result<ArrayRef, DynError> {
        let value: ArrayRef = if let Ok(i) = n.parse::<i64>() {
            Arc::new(Int64Array::from(vec![i]))
        } else if n.contains(['.', 'E', 'e']) {
            let value = n.parse::<f64>()?;
            if !value.is_finite() {
                return Err("nonfinite literal".into());
            }
            Arc::new(Float64Array::from(vec![value]))
        } else {
            return Err("unsupported number".into());
        };
        cast(value, ty)
    }

    fn column(exprs: Vec<&Expr>, ty: &DataType) -> Result<ArrayRef, DynError> {
        if exprs.is_empty() {
            return Ok(new_empty_array(ty));
        }
        let cells = exprs
            .into_iter()
            .map(|e| cell(e, ty))
            .collect::<Result<Vec<_>, _>>()?;
        Ok(concat(
            &cells.iter().map(AsRef::as_ref).collect::<Vec<_>>(),
        )?)
    }

    // Infer common VALUES types and *logical* nullability (not null_count)
    // using only the scalar analyzer with an empty input schema. No plan runs.
    fn values(
        context: &SessionContext,
        table: &CreateTable,
        values: &datafusion::sql::sqlparser::ast::Values,
    ) -> Result<RecordBatch, DynError> {
        let rows = &values.rows;
        let fields = if table.columns.is_empty() {
            let state = context.state();
            let empty = DFSchema::empty();
            let expressions = rows
                .iter()
                .map(|row| {
                    row.iter()
                        .map(|e| state.create_logical_expr(&e.to_string(), &empty))
                        .collect::<Result<Vec<_>, _>>()
                })
                .collect::<Result<Vec<_>, _>>()?;
            let plan = LogicalPlanBuilder::values(expressions)?.build()?;
            let LogicalPlan::Values(plan) = state.analyzer().execute_and_check(
                plan,
                state.config_options().as_ref(),
                |_, _| {},
            )?
            else {
                return Err("not a VALUES plan".into());
            };
            plan.schema.fields().clone()
        } else {
            let declared = table
                .columns
                .iter()
                .map(|c| {
                    let kind = literal_table_declared_type(&c.data_type.to_string())
                        .ok_or("unsupported declared field")?;
                    Ok(Field::new(
                        c.name.value.to_ascii_lowercase(),
                        kind.arrow_type(),
                        true,
                    ))
                })
                .collect::<Result<Vec<_>, DynError>>()?;
            arrow::datatypes::Fields::from(declared)
        };
        if rows.is_empty() || fields.is_empty() || rows.iter().any(|r| r.len() != fields.len()) {
            return Err("invalid VALUES dimensions".into());
        }
        let arrays = fields
            .iter()
            .enumerate()
            .map(|(i, field)| column(rows.iter().map(|row| &row[i]).collect(), field.data_type()))
            .collect::<Result<Vec<_>, _>>()?;
        Ok(RecordBatch::try_new(Arc::new(Schema::new(fields)), arrays)?)
    }

    fn project(
        table: &CreateTable,
        select: &Select,
        bases: &BTreeMap<String, RecordBatch>,
    ) -> Result<RecordBatch, DynError> {
        let [source] = select.from.as_slice() else {
            return Err("not one source".into());
        };
        let TableFactor::Table { name, .. } = &source.relation else {
            return Err("not a table".into());
        };
        // Never let replay read a second source or apply clauses absent
        // from the batch transform, even if called outside the normal gate.
        let projection = select
            .projection
            .iter()
            .map(ToString::to_string)
            .collect::<Vec<_>>()
            .join(", ");
        let model = format!(
            "CREATE TABLE {} AS SELECT {projection} FROM {name}",
            table.name
        );
        let Statement::CreateTable(modeled) = parse_one(&model).map_err(|e| e.reason)? else {
            return Err("invalid projection shape".into());
        };
        if !table.columns.is_empty() || modeled.query != table.query {
            return Err("unsupported projection shape".into());
        }
        let name = simple_relation_name(name).ok_or("invalid source name")?;
        let input = bases.get(&name).ok_or("missing VALUES fixture")?;
        let schema = input.schema();
        let mut fields = Vec::new();
        let mut arrays = Vec::new();
        for item in &select.projection {
            let (id, alias, target) = match item {
                SelectItem::UnnamedExpr(Expr::Identifier(id)) => (id, id, None),
                SelectItem::ExprWithAlias { expr, alias } => {
                    let (name, inputs) = args(expr)?;
                    let (Expr::Identifier(id), ty) = cast_parts(&inputs)? else {
                        return Err("not a column cast".into());
                    };
                    if name != "arrow_cast" {
                        return Err("invalid projection".into());
                    }
                    (id, alias, Some(ty))
                }
                _ => return Err("unsupported projection".into()),
            };
            let idx = schema.index_of(&id.value.to_ascii_lowercase())?;
            let field = schema.field(idx);
            let ty = target.as_ref().unwrap_or(field.data_type());
            fields.push(Field::new(
                alias.value.to_ascii_lowercase(),
                ty.clone(),
                field.is_nullable(),
            ));
            arrays.push(cast(input.column(idx).clone(), ty)?);
        }
        Ok(RecordBatch::try_new(Arc::new(Schema::new(fields)), arrays)?)
    }

    pub(super) fn build(
        history: &[EarlierStatement],
    ) -> Result<Vec<(String, RecordBatch)>, DynError> {
        if !(1..=96).contains(&history.len()) {
            return Err("invalid immutable setup length".into());
        }
        let context = SessionContext::new();
        let mut names = BTreeSet::new();
        let mut bases = BTreeMap::new();
        let mut batches = Vec::with_capacity(history.len());
        for item in history {
            let Statement::CreateTable(table) = parse_one(&item.sql).map_err(|e| e.reason)? else {
                return Err("expected ordinary CREATE TABLE".into());
            };
            let name = simple_relation_name(&table.name).ok_or("invalid fixture name")?;
            if !item.usable
                || item.expected != StatementExpect::Ok
                || !names.insert(name.clone())
                || !ordinary_create_shape_supported(&table)
            {
                return Err("invalid immutable setup statement".into());
            }
            let query = table.query.as_deref().ok_or("missing fixture source")?;
            let batch = match query.body.as_ref() {
                SetExpr::Values(v) if bare_values_query(query) => {
                    let batch =
                        values(&context, &table, v).map_err(|error| format!("{name}: {error}"))?;
                    bases.insert(name.clone(), batch.clone());
                    batch
                }
                SetExpr::Select(s) => {
                    project(&table, s, &bases).map_err(|error| format!("{name}: {error}"))?
                }
                _ => return Err("invalid fixture source".into()),
            };
            batches.push((name, batch));
        }
        Ok(batches)
    }
}

#[tokio::test]
async fn immutable_batches_replay_nested_offsets_nulls_widths_and_declared_columns() {
    let mut history = generation_history(&[
        "CREATE TABLE declared (a INT, d FLOAT, s VARCHAR) AS VALUES \
         (1, 1.1, 'a'), (NULL, 2.2, '')",
        "CREATE TABLE items AS VALUES \
         (make_array([1, NULL], [2]), -1), (NULL, 2), (make_array([1, NULL], [2]), -1)",
        "CREATE TABLE wide AS SELECT \
         arrow_cast(column1, 'LargeList(LargeList(Int64))') AS nesting, column2 FROM items",
        "CREATE TABLE fixed AS SELECT \
         arrow_cast(column1, 'FixedSizeList(2, List(Int64))') AS nesting FROM items",
        "CREATE TABLE constants AS VALUES \
         (arrow_cast(make_array([[1]], [[2, 3]]), 'FixedSizeList(2, List(List(Int64)))')), \
         (NULL)",
        "CREATE TABLE empties AS VALUES (make_array(1, 2)), (make_array()), \
         (make_array(NULL, NULL)), (NULL)",
    ]);
    // Exercise a full-length prefix without depending on target/ or a download.
    for i in history.len()..71 {
        history.push(EarlierStatement {
            sql: format!("CREATE TABLE extra{i} AS SELECT column2 FROM items"),
            usable: true,
            expected: StatementExpect::Ok,
        });
    }
    let batches = prefix_batches::build(&history).unwrap();
    assert_eq!(batches.len(), history.len());
    let wide = batches[2].1.column(0);
    assert!(matches!(wide.data_type(), DataType::LargeList(f)
        if matches!(f.data_type(), DataType::LargeList(_))));
    let fixed = batches[3].1.column(0);
    assert!(matches!(fixed.data_type(), DataType::FixedSizeList(f, 2)
        if matches!(f.data_type(), DataType::List(_))));
    assert!(fixed.is_null(1));
    assert!(batches[0].1.schema().field(1).is_nullable());
    let oracle = SessionContext::new();
    for item in &history {
        oracle
            .sql(&item.sql)
            .await
            .unwrap()
            .collect()
            .await
            .unwrap();
    }
    let proof = verify_inactive_setup_56(&history, &oracle).await.unwrap();
    assert_eq!(
        proof,
        batches
            .iter()
            .map(|(name, _)| name.clone())
            .collect::<Vec<_>>()
    );
}

#[tokio::test]
async fn immutable_batches_invalid_sources_and_widths_are_not_mismatches() {
    for ddl in [
        "CREATE TABLE bad AS SELECT missing FROM items",
        "CREATE TABLE bad AS SELECT column1 FROM missing",
        "CREATE TABLE bad AS SELECT column1 FROM items CROSS JOIN hidden",
        "CREATE TABLE bad AS SELECT column1 FROM items WHERE false",
        "CREATE TABLE bad AS VALUES (arrow_cast([1], 'FixedSizeList(2, Int64)'))",
    ] {
        let history = generation_history(&["CREATE TABLE items AS VALUES ([1, 2])", ddl]);
        let error = verify_inactive_setup_56(&history, &SessionContext::new())
            .await
            .unwrap_err();
        assert!(error.starts_with("immutable setup unavailable:"), "{error}");
        assert!(!ctas_adaptation_mismatch(&error));
    }
}

#[test]
fn immutable_batches_compare_typed_bags_not_rendered_values_or_order() {
    let history = generation_history(&[
        "CREATE TABLE items AS VALUES (['NULL']), ([NULL]), (['NULL'])",
        "CREATE TABLE wide AS SELECT arrow_cast(column1, 'LargeList(Utf8)') AS column1 FROM items",
    ]);
    let batches = prefix_batches::build(&history).unwrap();
    let items = &batches[0].1;
    let reordered = [items.slice(1, 2), items.slice(0, 1)];
    prefix_batches::compare("items", items, &reordered).unwrap();
    let drift = [items.slice(0, 2), items.slice(1, 1)];
    let field = items.schema().field(0).clone();
    let changed = field.clone().with_nullable(!field.is_nullable());
    let changed_schema = RecordBatch::try_new(
        Arc::new(Schema::new(vec![changed])),
        items.columns().to_vec(),
    )
    .unwrap();
    for actual in [
        &drift[..],
        &reordered[..1],
        std::slice::from_ref(&batches[1].1),
        std::slice::from_ref(&changed_schema),
    ] {
        let error = prefix_batches::compare("items", items, actual).unwrap_err();
        assert!(ctas_adaptation_mismatch(&error), "{error}");
    }
}
