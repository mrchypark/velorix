async fn expected_registry_rows(
    sql: &str,
    orders: &[(&str, &str, i64, &str)],
    customers: &[(&str, &str)],
) -> Vec<serde_json::Value> {
    registry_context_rows(&registry_context(orders, customers), sql).await
}

fn registry_context(
    orders: &[(&str, &str, i64, &str)],
    customers: &[(&str, &str)],
) -> datafusion::prelude::SessionContext {
    use arrow::array::{ArrayRef, Int64Array, StringArray};
    use arrow::compute::cast;
    use arrow::datatypes::{DataType, TimeUnit};
    use arrow::record_batch::RecordBatch;
    use datafusion::prelude::{SessionConfig, SessionContext};
    use std::sync::Arc;

    let event_time = cast(
        &StringArray::from_iter_values(orders.iter().map(|row| row.3)),
        &DataType::Timestamp(TimeUnit::Nanosecond, None),
    )
    .expect("cast registry event_time to timestamp");
    assert_eq!(event_time.null_count(), 0, "invalid registry event_time");
    let orders = RecordBatch::try_from_iter([
        (
            "order_id",
            Arc::new(StringArray::from_iter_values(
                orders.iter().map(|row| row.0),
            )) as ArrayRef,
        ),
        (
            "customer_id",
            Arc::new(StringArray::from_iter_values(
                orders.iter().map(|row| row.1),
            )),
        ),
        (
            "amount",
            Arc::new(Int64Array::from_iter_values(orders.iter().map(|row| row.2))),
        ),
        (
            "product_id",
            Arc::new(StringArray::from_iter_values(
                orders.iter().map(|row| registry_product_id(row.0)),
            )) as ArrayRef,
        ),
        ("event_time", event_time),
    ])
    .expect("build registry orders batch");
    let customers = RecordBatch::try_from_iter([
        (
            "customer_id",
            Arc::new(StringArray::from_iter_values(
                customers.iter().map(|row| row.0),
            )) as ArrayRef,
        ),
        (
            "region",
            Arc::new(StringArray::from_iter_values(
                customers.iter().map(|row| row.1),
            )),
        ),
    ])
    .expect("build registry customers batch");

    let ctx = SessionContext::new_with_config(SessionConfig::new().with_target_partitions(1));
    ctx.register_batch("orders", orders).unwrap();
    ctx.register_batch("customers", customers).unwrap();
    ctx
}

async fn registry_context_rows(
    ctx: &datafusion::prelude::SessionContext,
    sql: &str,
) -> Vec<serde_json::Value> {
    use arrow::array::AsArray;
    use arrow::datatypes::{DataType, Float64Type, Int64Type, UInt64Type};
    use serde_json::{Map, Number, Value};

    let batches = ctx
        .sql(sql)
        .await
        .unwrap_or_else(|err| panic!("plan registry SELECT `{sql}`: {err}"))
        .collect()
        .await
        .unwrap_or_else(|err| panic!("execute registry SELECT `{sql}`: {err}"));

    let mut rows = Vec::new();
    for batch in batches {
        let schema = batch.schema();
        for index in 0..batch.num_rows() {
            let mut row = Map::new();
            for (field, column) in schema.fields().iter().zip(batch.columns()) {
                // A LEFT JOIN can produce a NULL aggregate, not an absent key or zero.
                let value = if column.is_null(index) {
                    Value::Null
                } else {
                    match field.data_type() {
                        DataType::Utf8 => Value::from(column.as_string::<i32>().value(index)),
                        DataType::Int64 => {
                            Value::from(column.as_primitive::<Int64Type>().value(index))
                        }
                        DataType::UInt64 => {
                            Value::from(column.as_primitive::<UInt64Type>().value(index))
                        }
                        DataType::Float64 => Value::Number(
                            Number::from_f64(column.as_primitive::<Float64Type>().value(index))
                                .expect("registry average must be finite"),
                        ),
                        other => panic!("unexpected registry result type {other:?} for `{sql}`"),
                    }
                };
                row.insert(field.name().clone(), value);
            }
            rows.push(Value::Object(row));
        }
    }
    rows
}
