use super::*;

const KEYS: &str = "{{context.params.keys | is_array(element=integer)}}";

fn keys_field() -> MaterializedViewRequestFieldSpec {
    MaterializedViewRequestFieldSpec {
        field_name: "keys".into(),
        field_in: "query".into(),
        r#type: "array".into(),
        default_value: None,
        description: None,
        validators: vec!["array(element=integer)".into()],
    }
}

async fn rows(sql: &str, keys: &Value) -> Vec<Value> {
    let params = BTreeMap::from([("keys".into(), keys.clone())]);
    let bound = render_caller_sql_as_parameterized_bound_sql(sql, &params).unwrap();
    let fields = [keys_field()];
    let resolved = resolve_request_parameters(&fields, &params).unwrap();
    assert_eq!(
        render_view_sql_template(sql, &fields, &resolved).unwrap(),
        bound,
        "{sql}: {keys}"
    );

    // Exercise the same typed query execution as the published-view reader.
    let k: ArrayRef = Arc::new(Int64Array::from(vec![Some(7), Some(8), None]));
    let batch = RecordBatch::try_from_iter([("k", k)]).unwrap();
    let result = query_record_batches_table_with_bindings_and_policy_and_limiter(
        "probes",
        vec![batch],
        &bound.sql,
        &bound.bind_values,
        QueryPolicy::default(),
        None,
    )
    .await
    .unwrap_or_else(|error| panic!("{bound:?}: {error}"));
    record_batches_to_json_rows(&result).unwrap()
}

#[tokio::test]
async fn in_unnest_and_not_in_unnest_obey_three_valued_logic() {
    let projection = format!(
        "SELECT k, k IN UNNEST({KEYS}) AS hit, k NOT IN UNNEST({KEYS}) AS miss \
         FROM probes ORDER BY k NULLS LAST"
    );
    let null_probe = format!(
        "SELECT CAST(NULL AS BIGINT) IN UNNEST({KEYS}) AS hit, \
         CAST(NULL AS BIGINT) NOT IN UNNEST({KEYS}) AS miss FROM probes WHERE k = 7"
    );
    let hits = format!("SELECT k FROM probes WHERE k IN UNNEST({KEYS}) ORDER BY k NULLS LAST");
    let misses =
        format!("SELECT k FROM probes WHERE k NOT IN UNNEST({KEYS}) ORDER BY k NULLS LAST");
    let yes = Some(true);
    let no = Some(false);
    for (keys, marks) in [
        (json!([]), [no, no, no]),
        (json!([null]), [None, None, None]),
        (json!([7, null, 7]), [yes, None, None]),
        (json!([7, 9]), [yes, no, None]),
    ] {
        let mut expected = Vec::new();
        let mut included = Vec::new();
        let mut excluded = Vec::new();
        for (k, hit) in [Some(7), Some(8), None].into_iter().zip(marks) {
            expected.push(json!({"k":k, "hit":hit, "miss":hit.map(|v| !v)}));
            match hit {
                Some(true) => included.push(json!({"k":k})),
                Some(false) => excluded.push(json!({"k":k})),
                None => {}
            }
        }
        assert_eq!(rows(&projection, &keys).await, expected, "{keys}");
        assert_eq!(rows(&hits, &keys).await, included, "{keys}");
        assert_eq!(rows(&misses, &keys).await, excluded, "{keys}");
        assert_eq!(
            rows(&null_probe, &keys).await,
            vec![json!({"hit":marks[2], "miss":marks[2].map(|v| !v)})],
            "{keys}"
        );
    }
}

#[tokio::test]
async fn empty_membership_preserves_probe_and_boolean_grouping() {
    let sql = format!(
        "SELECT k, NOT ((k + 1) IN UNNEST({KEYS})) AS a, \
         k NOT IN UNNEST({KEYS}) AND k IS NULL AS b, \
         k IN UNNEST({KEYS}) OR k = 7 AS c FROM probes ORDER BY k NULLS LAST"
    );
    assert_eq!(
        rows(&sql, &json!([])).await,
        vec![
            json!({"k":7, "a":true, "b":false, "c":true}),
            json!({"k":8, "a":true, "b":false, "c":false}),
            json!({"k":null, "a":true, "b":true, "c":null}),
        ]
    );
}

#[test]
fn unnest_keeps_scalar_types_and_renumbers_only_real_placeholders() {
    let bound = rewrite_array_unnest_placeholders(BoundViewSql {
        sql: "SELECT $1, 'it''s IN UNNEST($99)', \"IN UNNEST($88)\", \
              k NOT iN \n UnNeSt ( $2 ), $3 /* /* inner */ IN UNNEST($77) */ -- $66\nFROM probes"
            .into(),
        bind_values: vec![
            QueryBindValue::Boolean(true),
            QueryBindValue::Utf8Array(vec!["a'b".into(), "한글".into()]),
            QueryBindValue::UInt64(u64::MAX),
        ],
    })
    .unwrap();
    assert_eq!(
        bound.sql,
        "SELECT $1, 'it''s IN UNNEST($99)', \"IN UNNEST($88)\", \
         k NOT IN ($2, $3), $4 /* /* inner */ IN UNNEST($77) */ -- $66\nFROM probes"
    );
    assert_eq!(
        bound.bind_values,
        vec![
            QueryBindValue::Boolean(true),
            QueryBindValue::Utf8("a'b".into()),
            QueryBindValue::Utf8("한글".into()),
            QueryBindValue::UInt64(u64::MAX),
        ]
    );
    let mixed = rewrite_array_unnest_placeholders(BoundViewSql {
        sql: "SELECT $1 IN UNNEST($2) AS a, '$0' AS s, k IN UNNEST($3) AS b, $4 FROM probes".into(),
        bind_values: vec![
            QueryBindValue::Int64(7),
            QueryBindValue::Int64Array(vec![]),
            QueryBindValue::Int64Array(vec![8]),
            QueryBindValue::Boolean(false),
        ],
    })
    .unwrap();
    assert_eq!(
        mixed.bind_values,
        vec![
            QueryBindValue::Int64(7),
            QueryBindValue::Int64(8),
            QueryBindValue::Boolean(false)
        ]
    );
    assert!(mixed.sql.contains("'$0'"));
    assert!(mixed.sql.contains("$1 IS NULL"));
    assert!(mixed.sql.contains("k IN ($2)"));
    assert!(mixed.sql.contains("$3 FROM probes"));
}

#[test]
fn unnest_binding_rejects_invalid_inputs_and_ignores_identifier_suffixes() {
    let sql = format!("SELECT k IN UNNEST({KEYS}) FROM probes");
    for bad in [json!(7), json!([null, "not an integer"]), json!([[1]])] {
        let params = BTreeMap::from([("keys".into(), bad)]);
        assert!(render_caller_sql_as_parameterized_bound_sql(&sql, &params).is_err());
    }
    for sql in [
        "SELECT k IN UNNEST($0)",
        "SELECT k IN UNNEST($2)",
        "SELECT k IN UNNEST($1)",
    ] {
        assert!(rewrite_array_unnest_placeholders(BoundViewSql {
            sql: sql.into(),
            bind_values: vec![QueryBindValue::Int64(7)],
        })
        .is_err());
    }
    let unrelated = BoundViewSql {
        sql: "SELECT * FROM probes JOIN UNNEST($1) AS x ON TRUE".into(),
        bind_values: vec![QueryBindValue::Int64Array(vec![])],
    };
    assert_eq!(
        rewrite_array_unnest_placeholders(unrelated.clone()).unwrap(),
        unrelated
    );
    for keys in [json!([]), json!([null]), json!([1])] {
        let params = BTreeMap::from([("keys".into(), keys)]);
        assert!(render_caller_sql_as_bound_sql(&format!("{sql}; SELECT 1"), &params).is_err());
    }
}

#[test]
fn membership_template_validation_and_nullable_string_binds_stay_parameterized() {
    let sql = format!("SELECT k NOT IN UNNEST({KEYS}) AS miss FROM probes");
    let validated = render_view_sql_template_for_validation(&sql, &[keys_field()]).unwrap();
    assert_eq!(validated.sql, "SELECT k NOT IN ($1) AS miss FROM probes");
    assert!(matches!(
        validated.bind_values.as_slice(),
        [QueryBindValue::Int64(_)]
    ));

    let sql = "SELECT name iN UnNeSt ( {{context.params.names | is_array(element=string)}} ), \
               {{context.params.n | is_integer}} FROM probes";
    let params = BTreeMap::from([
        ("names".into(), json!([null, "O'Brien", "NULL", null])),
        ("n".into(), json!(42)),
    ]);
    let bound = render_caller_sql_as_parameterized_bound_sql(sql, &params).unwrap();
    assert_eq!(bound.sql, "SELECT name IN ($1, $2, NULL), $3 FROM probes");
    assert_eq!(
        bound.bind_values,
        vec![
            QueryBindValue::Utf8("O'Brien".into()),
            QueryBindValue::Utf8("NULL".into()),
            QueryBindValue::Int64(42),
        ]
    );
}
