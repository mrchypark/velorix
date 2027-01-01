use std::borrow::Cow;
use std::sync::Arc;

use arrow::{
    array::{
        ArrayRef, BinaryBuilder, BooleanBuilder, Date32Builder, Decimal128Builder,
        FixedSizeBinaryBuilder, Float32Builder, Float64Builder, Int16Builder, Int32Builder,
        Int64Builder, Int8Builder, ListArray, StringArray, StringBuilder, Time64NanosecondBuilder,
        TimestampNanosecondBuilder, UInt16Builder, UInt32Builder, UInt64Builder, UInt8Builder,
    },
    buffer::{NullBuffer, OffsetBuffer},
    datatypes::{DataType, Field, Schema, TimeUnit},
    record_batch::RecordBatch,
};
use serde_json::Value;
use velorix_core::{
    delta::DeltaBatch,
    standing_program::{SnapshotPageRequest, StandingProgramRuntimeError},
    view_contract::{ColumnSchema, RelationSchema, SqlDataType, MAX_SQL_TYPE_NESTING_DEPTH},
    view_plan::{
        keyed_output_order, OutputSortKey, SupportedAggregateOutput, VelorixLogicalViewExecutionV1,
        VelorixLogicalViewPlanNodeV1, VelorixLogicalViewPlanV1,
    },
};

use velorix_core::delta::DeltaRecord;

use super::{
    canonical_json, invalid_runtime_state, project_aggregate_value,
    FLOAT32_NEGATIVE_INFINITY_SENTINEL, FLOAT32_POSITIVE_INFINITY_SENTINEL,
    FLOAT64_NEGATIVE_INFINITY_SENTINEL, FLOAT64_POSITIVE_INFINITY_SENTINEL,
};
use velorix_core::delta::encode_kv_ordered;

pub(super) fn materialized_delta_to_record_batch(
    output_schema: &RelationSchema,
    state: &DeltaBatch,
    aggregate_outputs: Option<&[SupportedAggregateOutput]>,
) -> Result<RecordBatch, StandingProgramRuntimeError> {
    let rows = state.net_rows().map_err(|_| invalid_runtime_state())?;
    materialized_delta_refs_to_record_batch(output_schema, rows.iter(), aggregate_outputs)
}

pub(super) fn materialized_delta_refs_to_record_batch<'a>(
    output_schema: &RelationSchema,
    rows: impl IntoIterator<Item = &'a DeltaRecord>,
    aggregate_outputs: Option<&[SupportedAggregateOutput]>,
) -> Result<RecordBatch, StandingProgramRuntimeError> {
    let mut rows: Vec<&'a DeltaRecord> = rows.into_iter().collect();
    rows.sort_by_cached_key(|row| encode_kv_ordered(row.key.as_json(), &Value::Null));
    materialized_presorted_delta_refs_to_record_batch(output_schema, rows, aggregate_outputs)
}

/// Encodes rows already ordered by `encode_kv_ordered(row.key, Null)` directly
/// into Arrow buffers without re-encoding keys or sorting.
pub(super) fn materialized_presorted_delta_refs_to_record_batch<'a>(
    output_schema: &RelationSchema,
    rows: impl IntoIterator<Item = &'a DeltaRecord>,
    aggregate_outputs: Option<&[SupportedAggregateOutput]>,
) -> Result<RecordBatch, StandingProgramRuntimeError> {
    let key_count = output_schema.primary_key.len();
    if output_schema.columns.len() < key_count {
        return Err(invalid_runtime_state());
    }
    let (key_columns, aggregate_columns) = output_schema.columns.split_at(key_count);
    let aggregate_outputs = aggregate_outputs.ok_or_else(invalid_runtime_state)?;
    if aggregate_columns.len() != aggregate_outputs.len() {
        return Err(invalid_runtime_state());
    }
    let rows_iter = rows.into_iter();
    let (hint, _) = rows_iter.size_hint();
    let mut key_builders = key_columns
        .iter()
        .map(|column| OutputColumnBuilder::new(column, hint))
        .collect::<Result<Vec<_>, _>>()?;
    let mut agg_builders = aggregate_columns
        .iter()
        .map(|column| OutputColumnBuilder::new(column, hint))
        .collect::<Result<Vec<_>, _>>()?;
    for row in rows_iter {
        if row.weight != 1 {
            return Err(StandingProgramRuntimeError::InvalidProgramIdentityDynamic {
                field: Cow::Owned(format!("generic_page_weight:{}", row.weight)),
            });
        }
        let value = row
            .value
            .as_json()
            .as_object()
            .ok_or_else(invalid_runtime_state)?;
        if key_count == 1 {
            key_builders[0].push(row.key.as_json())?;
        } else {
            let key = row
                .key
                .as_json()
                .as_object()
                .ok_or_else(invalid_runtime_state)?;
            for (index, column) in key_columns.iter().enumerate() {
                let cell = key
                    .get(column.name.as_str())
                    .ok_or_else(invalid_runtime_state)?;
                key_builders[index].push(cell)?;
            }
        }
        for (index, aggregate) in aggregate_outputs.iter().enumerate() {
            let cell = project_aggregate_value(value, aggregate)?;
            agg_builders[index].push(&cell)?;
        }
    }

    let mut fields = Vec::with_capacity(output_schema.columns.len());
    let mut arrays = Vec::with_capacity(output_schema.columns.len());
    for (column, builder) in key_columns.iter().zip(key_builders) {
        fields.push(Field::new(
            column.name.as_str(),
            arrow_data_type(&column.data_type)?,
            column.nullable,
        ));
        arrays.push(builder.finish()?);
    }
    for (column, builder) in aggregate_columns.iter().zip(agg_builders) {
        fields.push(Field::new(
            column.name.as_str(),
            arrow_data_type(&column.data_type)?,
            column.nullable,
        ));
        arrays.push(builder.finish()?);
    }
    RecordBatch::try_new(Arc::new(Schema::new(fields)), arrays).map_err(|_| invalid_runtime_state())
}

pub(super) fn materialized_delta_page_batch(
    output_schema: &RelationSchema,
    published_output: &DeltaBatch,
    logical_epoch: u64,
    page: SnapshotPageRequest,
    aggregate_outputs: Option<&[SupportedAggregateOutput]>,
) -> Result<(RecordBatch, Option<String>), StandingProgramRuntimeError> {
    if let Some(requested) = page.committed_epoch {
        if requested != logical_epoch {
            return Err(StandingProgramRuntimeError::UnavailableCommittedEpoch {
                requested,
                current: logical_epoch,
            });
        }
    }
    let mut rows = published_output
        .net_rows()
        .map_err(|_| invalid_runtime_state())?;
    if let Some(page_token) = &page.page_token {
        // Use the same encoding as net_rows() for consistent ordering.
        // page_token is canonical_json(key), which sorts identically to
        // encode_kv_ordered(key, Null) for key comparison purposes.
        let token_key = encode_kv_ordered(
            &serde_json::from_str::<serde_json::Value>(page_token)
                .map_err(|_| invalid_runtime_state())?,
            &Value::Null,
        );
        let start = rows
            .partition_point(|row| encode_kv_ordered(row.key.as_json(), &Value::Null) <= token_key);
        rows = rows[start..].to_vec();
    }

    let limit = page.max_rows.unwrap_or(rows.len());
    if page.max_rows == Some(0) {
        return Err(StandingProgramRuntimeError::InvalidProgramIdentity {
            field: "snapshot_page.max_rows",
        });
    }
    let has_next = rows.len() > limit;
    if has_next {
        rows.truncate(limit);
    }
    let next_page_token = if has_next {
        rows.last().map(|row| canonical_json(row.key.as_json()))
    } else {
        None
    };
    materialized_delta_to_record_batch(
        output_schema,
        &DeltaBatch::from_records(rows),
        aggregate_outputs,
    )
    .map(|batch| (batch, next_page_token))
}

pub(super) fn materialized_tumbling_delta_to_record_batch(
    output_schema: &RelationSchema,
    state: &DeltaBatch,
    aggregate_outputs: &[SupportedAggregateOutput],
) -> Result<RecordBatch, StandingProgramRuntimeError> {
    let key_count = output_schema.primary_key.len();
    if key_count == 0 || output_schema.columns.len() != key_count + aggregate_outputs.len() {
        return Err(invalid_runtime_state());
    }
    enum ColSource<'a> {
        Key {
            pk_index: usize,
            col: &'a ColumnSchema,
        },
        Agg {
            agg_index: usize,
            col: &'a ColumnSchema,
        },
    }
    let mut sources = Vec::with_capacity(output_schema.columns.len());
    for col in &output_schema.columns {
        if let Some(pk_index) = output_schema
            .primary_key
            .iter()
            .position(|k| k == &col.name)
        {
            sources.push(ColSource::Key { pk_index, col });
        } else if let Some(agg_index) = aggregate_outputs
            .iter()
            .position(|a| a.output_column_id == col.name)
        {
            sources.push(ColSource::Agg { agg_index, col });
        } else {
            return Err(invalid_runtime_state());
        }
    }
    let rows = state.net_rows().map_err(|_| invalid_runtime_state())?;
    let mut col_values = vec![Vec::with_capacity(rows.len()); output_schema.columns.len()];
    for row in rows {
        if row.weight != 1 {
            return Err(StandingProgramRuntimeError::InvalidProgramIdentityDynamic {
                field: Cow::Owned(format!("generic_page_weight:{}", row.weight)),
            });
        }
        let key_values = row
            .key
            .as_json()
            .as_array()
            .ok_or_else(invalid_runtime_state)?;
        if key_values.len() != key_count {
            return Err(invalid_runtime_state());
        }
        let value = row
            .value
            .as_json()
            .as_object()
            .ok_or_else(invalid_runtime_state)?;
        for (idx, source) in sources.iter().enumerate() {
            match source {
                ColSource::Key { pk_index, .. } => {
                    col_values[idx].push(key_values[*pk_index].clone());
                }
                ColSource::Agg { agg_index, .. } => {
                    col_values[idx].push(project_aggregate_value(
                        value,
                        &aggregate_outputs[*agg_index],
                    )?);
                }
            }
        }
    }
    let mut fields = Vec::with_capacity(output_schema.columns.len());
    let mut arrays = Vec::with_capacity(output_schema.columns.len());
    for (source, values) in sources.iter().zip(col_values.iter()) {
        match source {
            ColSource::Key { pk_index, col } => {
                fields.push(Field::new(
                    col.name.as_str(),
                    arrow_data_type(&col.data_type)?,
                    false,
                ));
                let is_group_key = *pk_index == 0 && key_count >= 2 && {
                    // Only the group key uses key_array when it is the first key in a keyed window;
                    // window_start/window_end are Int64 and work identically with output_value_array.
                    col.data_type != SqlDataType::Int64
                        || output_schema.primary_key[0] != "window_start"
                };
                if is_group_key {
                    arrays.push(key_array(&col.data_type, values)?);
                } else {
                    arrays.push(output_value_array(&col.data_type, values)?);
                }
            }
            ColSource::Agg { col, .. } => {
                fields.push(Field::new(
                    col.name.as_str(),
                    arrow_data_type(&col.data_type)?,
                    col.nullable,
                ));
                arrays.push(output_column_value_array(col, values)?);
            }
        }
    }
    RecordBatch::try_new(Arc::new(Schema::new(fields)), arrays).map_err(|_| invalid_runtime_state())
}

pub(super) fn materialized_tumbling_delta_page_batch(
    output_schema: &RelationSchema,
    published_output: &DeltaBatch,
    aggregate_outputs: &[SupportedAggregateOutput],
    logical_epoch: u64,
    page: SnapshotPageRequest,
) -> Result<(RecordBatch, Option<String>), StandingProgramRuntimeError> {
    if let Some(requested) = page.committed_epoch {
        if requested != logical_epoch {
            return Err(StandingProgramRuntimeError::UnavailableCommittedEpoch {
                requested,
                current: logical_epoch,
            });
        }
    }
    let mut rows = published_output
        .net_rows()
        .map_err(|_| invalid_runtime_state())?;
    if let Some(page_token) = &page.page_token {
        let token_key = encode_kv_ordered(
            &serde_json::from_str::<serde_json::Value>(page_token)
                .map_err(|_| invalid_runtime_state())?,
            &Value::Null,
        );
        let start = rows
            .partition_point(|row| encode_kv_ordered(row.key.as_json(), &Value::Null) <= token_key);
        rows = rows[start..].to_vec();
    }

    let limit = page.max_rows.unwrap_or(rows.len());
    if page.max_rows == Some(0) {
        return Err(StandingProgramRuntimeError::InvalidProgramIdentity {
            field: "snapshot_page.max_rows",
        });
    }
    let has_next = rows.len() > limit;
    if has_next {
        rows.truncate(limit);
    }
    let next_page_token = if has_next {
        rows.last().map(|row| canonical_json(row.key.as_json()))
    } else {
        None
    };
    materialized_tumbling_delta_to_record_batch(
        output_schema,
        &DeltaBatch::from_records(rows),
        aggregate_outputs,
    )
    .map(|batch| (batch, next_page_token))
}

pub(super) fn materialized_generic_delta_to_record_batch(
    output_schema: &RelationSchema,
    state: &DeltaBatch,
) -> Result<RecordBatch, StandingProgramRuntimeError> {
    let rows = state.net_rows().map_err(|_| invalid_runtime_state())?;
    materialized_generic_rows_to_record_batch(output_schema, &rows)
}

// Call only with already consolidated rows; weights and column values are still
// validated here. This avoids sorting a freshly consolidated snapshot again.
pub(super) fn materialized_generic_rows_to_record_batch(
    output_schema: &RelationSchema,
    rows: &[DeltaRecord],
) -> Result<RecordBatch, StandingProgramRuntimeError> {
    materialized_generic_delta_refs_to_record_batch(output_schema, rows.iter())
}

pub(super) fn materialized_generic_delta_refs_to_record_batch<'a>(
    output_schema: &RelationSchema,
    rows: impl IntoIterator<Item = &'a DeltaRecord>,
) -> Result<RecordBatch, StandingProgramRuntimeError> {
    let [key_name] = output_schema.primary_key.as_slice() else {
        return Err(invalid_runtime_state());
    };
    let mut column_values = vec![Vec::new(); output_schema.columns.len()];
    for row in rows {
        if row.weight != 1 {
            return Err(StandingProgramRuntimeError::InvalidProgramIdentityDynamic {
                field: Cow::Owned(format!("generic_page_weight:{}", row.weight)),
            });
        }
        for (index, column) in output_schema.columns.iter().enumerate() {
            let value = if column.name == *key_name {
                row.key.as_json().clone()
            } else {
                row.value
                    .as_json()
                    .as_object()
                    .and_then(|value| value.get(column.name.as_str()))
                    .cloned()
                    .ok_or_else(invalid_runtime_state)?
            };
            column_values[index].push(value);
        }
    }

    let mut fields = Vec::with_capacity(output_schema.columns.len());
    for column in &output_schema.columns {
        fields.push(Field::new(
            column.name.as_str(),
            arrow_data_type(&column.data_type)?,
            column.nullable,
        ));
    }
    let mut arrays = Vec::with_capacity(output_schema.columns.len());
    for (column, values) in output_schema.columns.iter().zip(column_values.iter()) {
        arrays.push(if column.name == *key_name {
            key_array(&column.data_type, values)?
        } else {
            output_column_value_array(column, values)?
        });
    }
    RecordBatch::try_new(Arc::new(Schema::new(fields)), arrays).map_err(|_| invalid_runtime_state())
}

pub(super) fn materialized_generic_delta_page_batch(
    output_schema: &RelationSchema,
    published_output: &DeltaBatch,
    logical_epoch: u64,
    page: SnapshotPageRequest,
) -> Result<(RecordBatch, Option<String>), StandingProgramRuntimeError> {
    if let Some(requested) = page.committed_epoch {
        if requested != logical_epoch {
            return Err(StandingProgramRuntimeError::UnavailableCommittedEpoch {
                requested,
                current: logical_epoch,
            });
        }
    }
    let mut rows = published_output
        .net_rows()
        .map_err(|_| invalid_runtime_state())?;
    if rows.iter().any(|row| row.weight != 1) {
        let total = rows.iter().try_fold(0usize, |total, row| {
            let copies = usize::try_from(row.weight)
                .ok()
                .filter(|n| *n > 0)
                .ok_or_else(invalid_runtime_state)?;
            total.checked_add(copies).ok_or_else(invalid_runtime_state)
        })?;
        let offset = if let Some(token) = &page.page_token {
            let token = token
                .strip_prefix("velorix-bag:")
                .ok_or_else(invalid_runtime_state)?;
            let (schema, epoch, offset): (String, u64, usize) =
                serde_json::from_str(token).map_err(|_| invalid_runtime_state())?;
            if schema != output_schema.schema_fingerprint
                || epoch != logical_epoch
                || offset >= total
            {
                return Err(invalid_runtime_state());
            }
            offset
        } else {
            0
        };
        let limit = page.max_rows.unwrap_or(total);
        if limit == 0 {
            return Err(StandingProgramRuntimeError::InvalidProgramIdentity {
                field: "snapshot_page.max_rows",
            });
        }
        let count = limit.min(total - offset);
        let end = offset + count;
        let next = if end < total {
            Some(format!(
                "velorix-bag:{}",
                serde_json::to_string(&(&output_schema.schema_fingerprint, logical_epoch, end,))
                    .map_err(|_| invalid_runtime_state())?
            ))
        } else {
            None
        };
        return materialized_canonical_output_rows_batch(output_schema, &rows, offset, count)
            .map(|batch| (batch, next));
    }
    if let Some(page_token) = &page.page_token {
        let token_key = encode_kv_ordered(
            &serde_json::from_str::<serde_json::Value>(page_token)
                .map_err(|_| invalid_runtime_state())?,
            &Value::Null,
        );
        let start = rows
            .partition_point(|row| encode_kv_ordered(row.key.as_json(), &Value::Null) <= token_key);
        rows = rows[start..].to_vec();
    }

    let limit = page.max_rows.unwrap_or(rows.len());
    if page.max_rows == Some(0) {
        return Err(StandingProgramRuntimeError::InvalidProgramIdentity {
            field: "snapshot_page.max_rows",
        });
    }
    let has_next = rows.len() > limit;
    if has_next {
        rows.truncate(limit);
    }
    let next_page_token = if has_next {
        rows.last().map(|row| canonical_json(row.key.as_json()))
    } else {
        None
    };
    materialized_generic_delta_to_record_batch(output_schema, &DeltaBatch::from_records(rows))
        .map(|batch| (batch, next_page_token))
}

fn key_array(
    data_type: &SqlDataType,
    values: &[Value],
) -> Result<ArrayRef, StandingProgramRuntimeError> {
    if !matches!(data_type, SqlDataType::Json) {
        return output_value_array(data_type, values);
    }
    Ok(Arc::new(StringArray::from(
        values.iter().map(canonical_json).collect::<Vec<_>>(),
    )))
}

fn output_value_array(
    data_type: &SqlDataType,
    values: &[Value],
) -> Result<ArrayRef, StandingProgramRuntimeError> {
    output_column_value_array(
        &ColumnSchema {
            name: String::new(),
            data_type: data_type.clone(),
            nullable: false,
        },
        values,
    )
}

/// Single-pass typed Arrow column builder that encodes `&serde_json::Value`
/// directly into Arrow buffers without intermediate `Vec<Vec<Value>>` clones.
pub(super) enum OutputColumnBuilder {
    List {
        child: Box<Self>,
        offsets: Vec<i32>,
        valid: Vec<bool>,
        nullable: bool,
    },
    Null {
        len: usize,
    },
    Int8 {
        b: Int8Builder,
        nullable: bool,
    },
    Int16 {
        b: Int16Builder,
        nullable: bool,
    },
    Int32 {
        b: Int32Builder,
        nullable: bool,
    },
    Int64 {
        b: Int64Builder,
        nullable: bool,
    },
    UInt8 {
        b: UInt8Builder,
        nullable: bool,
    },
    UInt16 {
        b: UInt16Builder,
        nullable: bool,
    },
    UInt32 {
        b: UInt32Builder,
        nullable: bool,
    },
    UInt64 {
        b: UInt64Builder,
        nullable: bool,
    },
    Float32 {
        b: Float32Builder,
        nullable: bool,
    },
    Float64 {
        b: Float64Builder,
        nullable: bool,
    },
    Bool {
        b: BooleanBuilder,
        nullable: bool,
    },
    Utf8 {
        b: StringBuilder,
        nullable: bool,
    },
    Json {
        b: StringBuilder,
        nullable: bool,
    },
    Date {
        b: Date32Builder,
        nullable: bool,
    },
    Time {
        b: Time64NanosecondBuilder,
        nullable: bool,
    },
    Timestamp {
        b: TimestampNanosecondBuilder,
        nullable: bool,
        timezone: Option<String>,
    },
    Decimal {
        b: Decimal128Builder,
        nullable: bool,
        precision: u8,
        scale: u8,
    },
    Binary {
        b: BinaryBuilder,
        nullable: bool,
    },
    FixedSizeBinary {
        b: FixedSizeBinaryBuilder,
        nullable: bool,
    },
}

pub(super) fn fixed_binary_width(length: u32) -> Result<i32, StandingProgramRuntimeError> {
    i32::try_from(length)
        .ok()
        .filter(|width| *width > 0)
        .ok_or_else(invalid_runtime_state)
}

fn binary_bytes(value: &Value) -> Result<Vec<u8>, StandingProgramRuntimeError> {
    let raw = value.as_str().ok_or_else(invalid_runtime_state)?.trim();
    let raw = raw
        .strip_prefix("0x")
        .or_else(|| raw.strip_prefix("0X"))
        .unwrap_or(raw);
    hex::decode(raw).map_err(|_| invalid_runtime_state())
}

impl OutputColumnBuilder {
    pub(super) fn new(
        column: &ColumnSchema,
        capacity: usize,
    ) -> Result<Self, StandingProgramRuntimeError> {
        let nullable = column.nullable;
        Ok(match &column.data_type {
            SqlDataType::Array { .. } => {
                let (depth, leaf) = list_shape(&column.data_type)?;
                let mut builder = Self::new(
                    &ColumnSchema {
                        name: "item".into(),
                        data_type: leaf.clone(),
                        nullable: true,
                    },
                    0,
                )?;
                for level in 1..=depth {
                    builder = Self::List {
                        child: Box::new(builder),
                        offsets: vec![0],
                        valid: Vec::with_capacity(if level == depth { capacity } else { 0 }),
                        nullable: level != depth || nullable,
                    };
                }
                builder
            }
            SqlDataType::Null if nullable => Self::Null { len: 0 },
            SqlDataType::Int8 => Self::Int8 {
                b: Int8Builder::with_capacity(capacity),
                nullable,
            },
            SqlDataType::Int16 => Self::Int16 {
                b: Int16Builder::with_capacity(capacity),
                nullable,
            },
            SqlDataType::Int32 => Self::Int32 {
                b: Int32Builder::with_capacity(capacity),
                nullable,
            },
            SqlDataType::Int64 => Self::Int64 {
                b: Int64Builder::with_capacity(capacity),
                nullable,
            },
            SqlDataType::UInt8 => Self::UInt8 {
                b: UInt8Builder::with_capacity(capacity),
                nullable,
            },
            SqlDataType::UInt16 => Self::UInt16 {
                b: UInt16Builder::with_capacity(capacity),
                nullable,
            },
            SqlDataType::UInt32 => Self::UInt32 {
                b: UInt32Builder::with_capacity(capacity),
                nullable,
            },
            SqlDataType::UInt64 => Self::UInt64 {
                b: UInt64Builder::with_capacity(capacity),
                nullable,
            },
            SqlDataType::Float32 => Self::Float32 {
                b: Float32Builder::with_capacity(capacity),
                nullable,
            },
            SqlDataType::Float64 => Self::Float64 {
                b: Float64Builder::with_capacity(capacity),
                nullable,
            },
            SqlDataType::Bool => Self::Bool {
                b: BooleanBuilder::with_capacity(capacity),
                nullable,
            },
            SqlDataType::Utf8 | SqlDataType::Char { .. } | SqlDataType::Uuid => Self::Utf8 {
                b: StringBuilder::with_capacity(capacity, capacity.saturating_mul(16)),
                nullable,
            },
            SqlDataType::Json => Self::Json {
                b: StringBuilder::with_capacity(capacity, capacity.saturating_mul(16)),
                nullable,
            },
            SqlDataType::Date => Self::Date {
                b: Date32Builder::with_capacity(capacity),
                nullable,
            },
            SqlDataType::Time => Self::Time {
                b: Time64NanosecondBuilder::with_capacity(capacity),
                nullable,
            },
            SqlDataType::Timestamp { timezone } => Self::Timestamp {
                b: TimestampNanosecondBuilder::with_capacity(capacity),
                nullable,
                timezone: timezone.clone(),
            },
            SqlDataType::Decimal { precision, scale } => Self::Decimal {
                b: Decimal128Builder::with_capacity(capacity),
                nullable,
                precision: *precision,
                scale: *scale,
            },
            SqlDataType::Binary { length } => Self::FixedSizeBinary {
                // Do not allocate capacity * width from untrusted schema metadata.
                b: FixedSizeBinaryBuilder::with_capacity(0, fixed_binary_width(*length)?),
                nullable,
            },
            SqlDataType::Varbinary => Self::Binary {
                b: BinaryBuilder::with_capacity(capacity, capacity.saturating_mul(16)),
                nullable,
            },
            _ => {
                return Err(StandingProgramRuntimeError::InvalidProgramIdentity {
                    field: "output_schema.sum",
                })
            }
        })
    }

    pub(super) fn push(&mut self, value: &Value) -> Result<(), StandingProgramRuntimeError> {
        let is_null = value.is_null();
        match self {
            Self::List {
                child,
                offsets,
                valid,
                nullable,
            } => {
                let start = *offsets.last().ok_or_else(invalid_runtime_state)?;
                let end = match value {
                    Value::Null if *nullable => start,
                    Value::Array(items) => {
                        let len =
                            i32::try_from(items.len()).map_err(|_| invalid_runtime_state())?;
                        let end = start.checked_add(len).ok_or_else(invalid_runtime_state)?;
                        for item in items {
                            child.push(item)?;
                        }
                        end
                    }
                    _ => return Err(invalid_runtime_state()),
                };
                offsets.push(end);
                valid.push(!is_null);
            }
            Self::Null { len } => {
                if !is_null {
                    return Err(invalid_runtime_state());
                }
                *len = len.checked_add(1).ok_or_else(invalid_runtime_state)?;
            }
            Self::Int8 { b, nullable } => {
                if is_null {
                    if !*nullable {
                        return Err(invalid_runtime_state());
                    }
                    b.append_null();
                } else {
                    b.append_value(
                        value
                            .as_i64()
                            .and_then(|n| i8::try_from(n).ok())
                            .ok_or_else(invalid_runtime_state)?,
                    );
                }
            }
            Self::Int16 { b, nullable } => {
                if is_null {
                    if !*nullable {
                        return Err(invalid_runtime_state());
                    }
                    b.append_null();
                } else {
                    b.append_value(
                        value
                            .as_i64()
                            .and_then(|n| i16::try_from(n).ok())
                            .ok_or_else(invalid_runtime_state)?,
                    );
                }
            }
            Self::Int32 { b, nullable } => {
                if is_null {
                    if !*nullable {
                        return Err(invalid_runtime_state());
                    }
                    b.append_null();
                } else {
                    b.append_value(
                        value
                            .as_i64()
                            .and_then(|n| i32::try_from(n).ok())
                            .ok_or_else(invalid_runtime_state)?,
                    );
                }
            }
            Self::Int64 { b, nullable } => {
                if is_null {
                    if !*nullable {
                        return Err(invalid_runtime_state());
                    }
                    b.append_null();
                } else {
                    b.append_value(value.as_i64().ok_or_else(invalid_runtime_state)?);
                }
            }
            Self::UInt8 { b, nullable } => {
                if is_null {
                    if !*nullable {
                        return Err(invalid_runtime_state());
                    }
                    b.append_null();
                } else {
                    b.append_value(
                        value
                            .as_u64()
                            .and_then(|n| u8::try_from(n).ok())
                            .ok_or_else(invalid_runtime_state)?,
                    );
                }
            }
            Self::UInt16 { b, nullable } => {
                if is_null {
                    if !*nullable {
                        return Err(invalid_runtime_state());
                    }
                    b.append_null();
                } else {
                    b.append_value(
                        value
                            .as_u64()
                            .and_then(|n| u16::try_from(n).ok())
                            .ok_or_else(invalid_runtime_state)?,
                    );
                }
            }
            Self::UInt32 { b, nullable } => {
                if is_null {
                    if !*nullable {
                        return Err(invalid_runtime_state());
                    }
                    b.append_null();
                } else {
                    b.append_value(
                        value
                            .as_u64()
                            .and_then(|n| u32::try_from(n).ok())
                            .ok_or_else(invalid_runtime_state)?,
                    );
                }
            }
            Self::UInt64 { b, nullable } => {
                if is_null {
                    if !*nullable {
                        return Err(invalid_runtime_state());
                    }
                    b.append_null();
                } else {
                    b.append_value(value.as_u64().ok_or_else(invalid_runtime_state)?);
                }
            }
            Self::Float32 { b, nullable } => {
                if is_null {
                    if !*nullable {
                        return Err(invalid_runtime_state());
                    }
                    b.append_null();
                } else {
                    b.append_value(output_float32_value(value).ok_or_else(invalid_runtime_state)?);
                }
            }
            Self::Float64 { b, nullable } => {
                if is_null {
                    if !*nullable {
                        return Err(invalid_runtime_state());
                    }
                    b.append_null();
                } else {
                    b.append_value(output_float64_value(value).ok_or_else(invalid_runtime_state)?);
                }
            }
            Self::Bool { b, nullable } => {
                if is_null {
                    if !*nullable {
                        return Err(invalid_runtime_state());
                    }
                    b.append_null();
                } else {
                    b.append_value(value.as_bool().ok_or_else(invalid_runtime_state)?);
                }
            }
            Self::Utf8 { b, nullable } => {
                if is_null {
                    if !*nullable {
                        return Err(invalid_runtime_state());
                    }
                    b.append_null();
                } else {
                    b.append_value(value.as_str().ok_or_else(invalid_runtime_state)?);
                }
            }
            Self::Json { b, nullable } => {
                if is_null {
                    if !*nullable {
                        return Err(invalid_runtime_state());
                    }
                    b.append_null();
                } else {
                    b.append_value(canonical_json(value));
                }
            }
            Self::Date { b, nullable } => {
                if is_null {
                    if !*nullable {
                        return Err(invalid_runtime_state());
                    }
                    b.append_null();
                } else {
                    b.append_value(
                        value
                            .as_i64()
                            .and_then(|n| i32::try_from(n).ok())
                            .ok_or_else(invalid_runtime_state)?,
                    );
                }
            }
            Self::Time { b, nullable } => {
                if is_null {
                    if !*nullable {
                        return Err(invalid_runtime_state());
                    }
                    b.append_null();
                } else {
                    b.append_value(value.as_i64().ok_or_else(invalid_runtime_state)?);
                }
            }
            Self::Timestamp { b, nullable, .. } => {
                if is_null {
                    if !*nullable {
                        return Err(invalid_runtime_state());
                    }
                    b.append_null();
                } else {
                    b.append_value(value.as_i64().ok_or_else(invalid_runtime_state)?);
                }
            }
            Self::Decimal {
                b,
                nullable,
                precision,
                scale,
            } => {
                if is_null {
                    if !*nullable {
                        return Err(invalid_runtime_state());
                    }
                    b.append_null();
                } else {
                    let s = value.as_str().ok_or_else(invalid_runtime_state)?;
                    b.append_value(
                        parse_decimal128(s, *precision, *scale)
                            .ok_or_else(invalid_runtime_state)?,
                    );
                }
            }
            Self::Binary { b, nullable } => {
                if is_null {
                    if !*nullable {
                        return Err(invalid_runtime_state());
                    }
                    b.append_null();
                } else {
                    b.append_value(binary_bytes(value)?);
                }
            }
            Self::FixedSizeBinary { b, nullable } => {
                if is_null {
                    if !*nullable {
                        return Err(invalid_runtime_state());
                    }
                    b.append_null();
                } else {
                    b.append_value(binary_bytes(value)?)
                        .map_err(|_| invalid_runtime_state())?;
                }
            }
        }
        Ok(())
    }

    pub(super) fn finish(self) -> Result<ArrayRef, StandingProgramRuntimeError> {
        Ok(match self {
            Self::List {
                child,
                offsets,
                valid,
                ..
            } => {
                let values = child.finish()?;
                let nulls = valid.contains(&false).then(|| NullBuffer::from(valid));
                Arc::new(
                    ListArray::try_new(
                        list_field(values.data_type().clone()),
                        OffsetBuffer::new(offsets.into()),
                        values,
                        nulls,
                    )
                    .map_err(|_| invalid_runtime_state())?,
                )
            }
            Self::Null { len } => Arc::new(arrow::array::NullArray::new(len)),
            Self::Int8 { mut b, .. } => Arc::new(b.finish()),
            Self::Int16 { mut b, .. } => Arc::new(b.finish()),
            Self::Int32 { mut b, .. } => Arc::new(b.finish()),
            Self::Int64 { mut b, .. } => Arc::new(b.finish()),
            Self::UInt8 { mut b, .. } => Arc::new(b.finish()),
            Self::UInt16 { mut b, .. } => Arc::new(b.finish()),
            Self::UInt32 { mut b, .. } => Arc::new(b.finish()),
            Self::UInt64 { mut b, .. } => Arc::new(b.finish()),
            Self::Float32 { mut b, .. } => Arc::new(b.finish()),
            Self::Float64 { mut b, .. } => Arc::new(b.finish()),
            Self::Bool { mut b, .. } => Arc::new(b.finish()),
            Self::Utf8 { mut b, .. } | Self::Json { mut b, .. } => Arc::new(b.finish()),
            Self::Date { mut b, .. } => Arc::new(b.finish()),
            Self::Time { mut b, .. } => Arc::new(b.finish()),
            Self::Timestamp {
                mut b, timezone, ..
            } => Arc::new(b.finish().with_timezone_opt(timezone)),
            Self::Decimal {
                mut b,
                precision,
                scale,
                ..
            } => Arc::new(
                b.finish()
                    .with_precision_and_scale(
                        precision,
                        i8::try_from(scale).map_err(|_| invalid_runtime_state())?,
                    )
                    .map_err(|_| invalid_runtime_state())?,
            ),
            Self::Binary { mut b, .. } => Arc::new(b.finish()),
            Self::FixedSizeBinary { mut b, .. } => Arc::new(b.finish()),
        })
    }
}

pub(super) fn output_column_value_array(
    column: &ColumnSchema,
    values: &[Value],
) -> Result<ArrayRef, StandingProgramRuntimeError> {
    let mut builder = OutputColumnBuilder::new(column, values.len())?;
    for value in values {
        builder.push(value)?;
    }
    builder.finish()
}

fn output_float32_value(value: &Value) -> Option<f32> {
    match value.as_str() {
        Some(FLOAT32_POSITIVE_INFINITY_SENTINEL) => return Some(f32::INFINITY),
        Some(FLOAT32_NEGATIVE_INFINITY_SENTINEL) => return Some(f32::NEG_INFINITY),
        Some(s) => return super::decode_nan32(s),
        _ => {}
    }
    let converted = value.as_f64()? as f32;
    converted.is_finite().then_some(converted)
}

fn output_float64_value(value: &Value) -> Option<f64> {
    match value.as_str() {
        Some(FLOAT64_POSITIVE_INFINITY_SENTINEL) => Some(f64::INFINITY),
        Some(FLOAT64_NEGATIVE_INFINITY_SENTINEL) => Some(f64::NEG_INFINITY),
        Some(s) => super::decode_nan64(s),
        _ => value.as_f64(),
    }
}

fn list_field(data_type: DataType) -> Arc<Field> {
    Arc::new(Field::new("item", data_type, true))
}

// A NullArray may have no backing buffers at all. Bound the actual JSON
// allocations, not the Arrow buffer size or just the number of outer rows.
pub(super) struct ListBudget {
    remaining: usize,
    pub(super) slot_bytes: usize,
    field: &'static str,
}

impl ListBudget {
    pub(super) fn new(remaining: usize, field: &'static str) -> Self {
        Self {
            remaining,
            slot_bytes: 0,
            field,
        }
    }

    pub(super) fn reserve(&mut self, bytes: usize) -> Result<(), StandingProgramRuntimeError> {
        self.remaining = self
            .remaining
            .checked_sub(bytes)
            .ok_or(StandingProgramRuntimeError::InvalidProgramIdentity { field: self.field })?;
        Ok(())
    }

    pub(super) fn slots(&mut self, count: usize) -> Result<(), StandingProgramRuntimeError> {
        let bytes = count
            .checked_mul(std::mem::size_of::<Value>())
            .ok_or(StandingProgramRuntimeError::InvalidProgramIdentity { field: self.field })?;
        self.reserve(bytes)?;
        self.slot_bytes += bytes;
        Ok(())
    }

    fn stored_value(
        &mut self,
        value: &Value,
        depth: usize,
        copies: usize,
    ) -> Result<(), StandingProgramRuntimeError> {
        if value.is_null() {
            return Ok(());
        }
        if depth == 0 {
            if value.is_array() || value.is_object() {
                return Err(invalid_runtime_state());
            }
            if let Some(text) = value.as_str() {
                self.reserve(
                    text.len()
                        .checked_mul(copies)
                        .ok_or_else(invalid_runtime_state)?,
                )?;
            }
            return Ok(());
        }
        let items = value.as_array().ok_or_else(invalid_runtime_state)?;
        self.slots(
            items
                .len()
                .checked_mul(copies)
                .ok_or_else(invalid_runtime_state)?,
        )?;
        for item in items {
            self.stored_value(item, depth - 1, copies)?;
        }
        Ok(())
    }

    fn append_stored(
        &mut self,
        column: &ColumnSchema,
        values: &mut Vec<Value>,
        value: &Value,
        copies: usize,
    ) -> Result<(), StandingProgramRuntimeError> {
        // Arrow reserves a full slot even for NULL, unlike the stored value.
        if let SqlDataType::Binary { length } = column.data_type {
            let width = fixed_binary_width(length)? as usize;
            self.reserve(
                width
                    .checked_mul(copies)
                    .ok_or_else(invalid_runtime_state)?,
            )?;
        }
        if matches!(column.data_type, SqlDataType::Array { .. }) {
            let (depth, _) = list_shape(&column.data_type)?;
            self.slots(copies)?;
            self.stored_value(value, depth, copies)?;
        }
        values.extend(std::iter::repeat_n(value.clone(), copies));
        Ok(())
    }
}

// Only allow leaves that round-trip through the NativeDag delta boundary.
// In particular the generic Json builder would stringify nested values.
fn list_shape(mut ty: &SqlDataType) -> Result<(usize, &SqlDataType), StandingProgramRuntimeError> {
    let mut depth = 0;
    while let SqlDataType::Array { element_type } = ty {
        depth += 1;
        if depth > MAX_SQL_TYPE_NESTING_DEPTH {
            return Err(invalid_runtime_state());
        }
        ty = element_type;
    }
    match ty {
        SqlDataType::Null
        | SqlDataType::Bool
        | SqlDataType::Utf8
        | SqlDataType::Date
        | SqlDataType::Timestamp { timezone: None }
        | SqlDataType::Int8
        | SqlDataType::Int16
        | SqlDataType::Int32
        | SqlDataType::Int64
        | SqlDataType::UInt8
        | SqlDataType::UInt16
        | SqlDataType::UInt32
        | SqlDataType::UInt64
        | SqlDataType::Float32
        | SqlDataType::Float64 => Ok((depth, ty)),
        SqlDataType::Decimal { precision, scale }
            if (1..=38).contains(precision) && scale <= precision =>
        {
            Ok((depth, ty))
        }
        _ => Err(invalid_runtime_state()),
    }
}

pub(super) fn arrow_data_type(
    data_type: &SqlDataType,
) -> Result<DataType, StandingProgramRuntimeError> {
    match data_type {
        SqlDataType::Array { .. } => {
            let (depth, leaf) = list_shape(data_type)?;
            let mut ty = arrow_data_type(leaf)?;
            for _ in 0..depth {
                ty = DataType::List(list_field(ty));
            }
            Ok(ty)
        }
        SqlDataType::Null => Ok(DataType::Null),
        SqlDataType::Utf8 | SqlDataType::Char { .. } | SqlDataType::Uuid => Ok(DataType::Utf8),
        SqlDataType::Int8 => Ok(DataType::Int8),
        SqlDataType::Int16 => Ok(DataType::Int16),
        SqlDataType::Int32 => Ok(DataType::Int32),
        SqlDataType::Int64 => Ok(DataType::Int64),
        SqlDataType::UInt8 => Ok(DataType::UInt8),
        SqlDataType::UInt16 => Ok(DataType::UInt16),
        SqlDataType::UInt32 => Ok(DataType::UInt32),
        SqlDataType::UInt64 => Ok(DataType::UInt64),
        SqlDataType::Float32 => Ok(DataType::Float32),
        SqlDataType::Float64 => Ok(DataType::Float64),
        SqlDataType::Binary { length } => {
            Ok(DataType::FixedSizeBinary(fixed_binary_width(*length)?))
        }
        SqlDataType::Varbinary => Ok(DataType::Binary),
        SqlDataType::Time => Ok(DataType::Time64(TimeUnit::Nanosecond)),
        SqlDataType::Bool => Ok(DataType::Boolean),
        SqlDataType::Decimal { precision, scale } => Ok(DataType::Decimal128(
            *precision,
            i8::try_from(*scale).map_err(|_| invalid_runtime_state())?,
        )),
        SqlDataType::Json => Ok(DataType::Utf8),
        SqlDataType::Date => Ok(DataType::Date32),
        SqlDataType::Timestamp { timezone } => Ok(DataType::Timestamp(
            TimeUnit::Nanosecond,
            timezone.clone().map(Into::into),
        )),
        _ => Err(StandingProgramRuntimeError::InvalidProgramIdentity {
            field: "output_schema",
        }),
    }
}

pub(super) fn parse_decimal128(value: &str, precision: u8, scale: u8) -> Option<i128> {
    let (negative, digits) = match value.strip_prefix('-') {
        Some(rest) => (true, rest),
        None => (false, value),
    };
    let scale = usize::from(scale);
    let (whole, fractional) = match digits.split_once('.') {
        Some((whole, fractional)) => (whole, fractional),
        None if scale == 0 => (digits, ""),
        None => return None,
    };
    if whole.is_empty()
        || !whole.bytes().all(|byte| byte.is_ascii_digit())
        || fractional.len() != scale
        || !fractional.bytes().all(|byte| byte.is_ascii_digit())
    {
        return None;
    }
    let mut magnitude = whole.parse::<i128>().ok()?;
    let factor = 10_i128.checked_pow(scale.try_into().ok()?)?;
    magnitude = magnitude.checked_mul(factor)?;
    if scale > 0 {
        magnitude = magnitude.checked_add(fractional.parse::<i128>().ok()?)?;
    }
    if magnitude.unsigned_abs().to_string().len() > usize::from(precision) {
        return None;
    }
    if negative {
        magnitude.checked_neg()
    } else {
        Some(magnitude)
    }
}

pub(super) fn materialized_bag_delta_page_batch(
    schema: &RelationSchema,
    state: &DeltaBatch,
    epoch: u64,
    page: SnapshotPageRequest,
) -> Result<(RecordBatch, Option<String>), StandingProgramRuntimeError> {
    ordered_bag_page(schema, state, epoch, page, &[], &[])
}

fn keyed_read_order(
    plan: &VelorixLogicalViewPlanV1,
    schema: &RelationSchema,
) -> Result<Vec<OutputSortKey>, StandingProgramRuntimeError> {
    let mut ranks = plan.nodes.iter().filter_map(|node| match node {
        VelorixLogicalViewPlanNodeV1::TopK {
            order_by,
            descending,
            ..
        } if order_by.relation_id == schema.relation_id => Some((&order_by.column_id, *descending)),
        _ => None,
    });
    let Some((column, descending)) = ranks.next() else {
        return keyed_output_order(&plan.view_sql, schema).map_err(|_| invalid_runtime_state());
    };
    if ranks.next().is_some() {
        return Err(invalid_runtime_state());
    }
    // Publication strips hidden filter/project inputs. A projected alias
    // with the same spelling is not the metric used for membership.
    if matches!(
        &plan.execution,
        VelorixLogicalViewExecutionV1::FilterProject { plan }
            if plan.top_k.as_ref().is_some_and(|k| k.order_input_column_id.is_some())
    ) {
        return Ok(Vec::new());
    }
    // LIMIT/OFFSET already selected the published rows. Only restore their
    // presentation order, with the same NullsMax and PK ties as API reads.
    let mut keys = vec![OutputSortKey {
        column: column.clone(),
        descending,
        nulls_first: descending,
    }];
    keys.extend(
        schema
            .primary_key
            .iter()
            .filter(|id| *id != column)
            .map(|id| OutputSortKey {
                column: id.clone(),
                descending: false,
                nulls_first: false,
            }),
    );
    Ok(keys)
}

/// Materialization and checkpoints are in canonical key order. Rank the
/// entire visible batch before slicing, never just a canonical page.
pub(super) fn keyed_read_page(
    plan: &VelorixLogicalViewPlanV1,
    schema: &RelationSchema,
    epoch: u64,
    page: SnapshotPageRequest,
    render: impl FnOnce(
        SnapshotPageRequest,
    ) -> Result<(RecordBatch, Option<String>), StandingProgramRuntimeError>,
) -> Result<(RecordBatch, Option<String>), StandingProgramRuntimeError> {
    let keys = keyed_read_order(plan, schema)?;
    if keys.is_empty() {
        return render(page);
    }
    let offset = ordered_page_offset(epoch, &page)?;
    let (all, next) = render(SnapshotPageRequest {
        committed_epoch: Some(epoch),
        page_token: None,
        max_rows: None,
    })?;
    if next.is_some() || offset > all.num_rows() {
        return Err(invalid_runtime_state());
    }
    let total = all.num_rows();
    let end = offset
        .saturating_add(page.max_rows.unwrap_or(total))
        .min(total);
    let batch = velorix_core::view_plan::ordered_output_page(&[all], &keys, offset..end)
        .map_err(|_| invalid_runtime_state())?;
    Ok((batch, ordered_page_token(epoch, end, total)?))
}

fn ordered_page_offset(
    epoch: u64,
    page: &SnapshotPageRequest,
) -> Result<usize, StandingProgramRuntimeError> {
    if let Some(requested) = page.committed_epoch {
        if requested != epoch {
            return Err(StandingProgramRuntimeError::UnavailableCommittedEpoch {
                requested,
                current: epoch,
            });
        }
    }
    if page.max_rows == Some(0) {
        return Err(invalid_runtime_state());
    }
    let Some(token) = &page.page_token else {
        return Ok(0);
    };
    let (token_epoch, offset): (u64, usize) =
        serde_json::from_str(token).map_err(|_| invalid_runtime_state())?;
    if token_epoch != epoch {
        return Err(invalid_runtime_state());
    }
    Ok(offset)
}

fn ordered_page_token(
    epoch: u64,
    end: usize,
    total: usize,
) -> Result<Option<String>, StandingProgramRuntimeError> {
    (end < total)
        .then(|| serde_json::to_string(&(epoch, end)))
        .transpose()
        .map_err(|_| invalid_runtime_state())
}

pub(super) fn ordered_bag_page(
    schema: &RelationSchema,
    state: &DeltaBatch,
    epoch: u64,
    page: SnapshotPageRequest,
    keys: &[velorix_core::view_plan::OutputSortKey],
    timestamp_units: &[TimeUnit],
) -> Result<(RecordBatch, Option<String>), StandingProgramRuntimeError> {
    let offset = ordered_page_offset(epoch, &page)?;
    let rows = state.net_rows().map_err(|_| invalid_runtime_state())?;
    let total = rows.iter().try_fold(0usize, |total, row| {
        let copies = usize::try_from(row.weight)
            .ok()
            .filter(|copies| *copies > 0)
            .ok_or_else(invalid_runtime_state)?;
        total.checked_add(copies).ok_or_else(invalid_runtime_state)
    })?;
    if offset > total {
        return Err(invalid_runtime_state());
    }
    let end = offset
        .saturating_add(page.max_rows.unwrap_or(total))
        .min(total);
    let batch = if keys.is_empty() {
        materialized_bag_canonical_rows_batch(schema, &rows, offset, end - offset, timestamp_units)?
    } else {
        let full = materialized_bag_canonical_rows_batch(schema, &rows, 0, total, timestamp_units)?;
        velorix_core::view_plan::ordered_output_page(&[full], keys, offset..end)
            .map_err(|_| invalid_runtime_state())?
    };
    Ok((batch, ordered_page_token(epoch, end, total)?))
}

/// Converts only supplied canonical stored-page rows. Offsets are relative to
/// these rows, not the full snapshot. Never consolidates or reads runtime state.
fn materialized_bag_canonical_rows_batch(
    schema: &RelationSchema,
    rows: &[DeltaRecord],
    offset: usize,
    count: usize,
    timestamp_units: &[TimeUnit],
) -> Result<RecordBatch, StandingProgramRuntimeError> {
    let end = offset
        .checked_add(count)
        .ok_or_else(invalid_runtime_state)?;
    let mut values = vec![Vec::new(); schema.columns.len()];
    let mut budget = ListBudget::new(
        super::RuntimeResourceLimits::default().max_snapshot_bytes,
        "runtime_snapshot_bytes",
    );
    let mut position = 0usize;
    for row in rows {
        let copies = usize::try_from(row.weight).map_err(|_| invalid_runtime_state())?;
        let next = position
            .checked_add(copies)
            .ok_or_else(invalid_runtime_state)?;
        let take = next.min(end).saturating_sub(position.max(offset));
        if take > 0 {
            for (index, column) in schema.columns.iter().enumerate() {
                let value = if schema.primary_key.is_empty() {
                    match row.value.as_json().as_object() {
                        Some(value) => value.get(&column.name),
                        None => row
                            .key
                            .as_json()
                            .as_object()
                            .and_then(|key| key.get(&column.name)),
                    }
                } else if schema.primary_key == [column.name.clone()] {
                    Some(
                        row.key
                            .as_json()
                            .as_object()
                            .and_then(|key| key.get(&column.name))
                            .unwrap_or_else(|| row.key.as_json()),
                    )
                } else {
                    row.key
                        .as_json()
                        .as_object()
                        .and_then(|key| key.get(&column.name))
                        .or_else(|| {
                            row.value
                                .as_json()
                                .as_object()
                                .and_then(|value| value.get(&column.name))
                        })
                }
                .ok_or_else(invalid_runtime_state)?;
                budget.append_stored(column, &mut values[index], value, take)?;
            }
        }
        position = next;
        if position >= end {
            break;
        }
    }
    stored_rows_batch(schema, &values, timestamp_units)
}

// RelationSchema has no timestamp precision field. Keep the unit with coarse
// ticks across the JSON delta boundary so detached pages cannot read them as ns.
pub(super) fn timestamp_delta_value(unit: TimeUnit, ticks: i64) -> Value {
    match unit {
        TimeUnit::Second => serde_json::json!({"timestamp_seconds": ticks}),
        TimeUnit::Millisecond => serde_json::json!({"timestamp_millis": ticks}),
        TimeUnit::Microsecond => serde_json::json!({"timestamp_micros": ticks}),
        TimeUnit::Nanosecond => Value::from(ticks),
    }
}

fn timestamp_delta_ticks(value: &Value) -> Result<(TimeUnit, i64), StandingProgramRuntimeError> {
    if let Some(ns) = value.as_i64() {
        return Ok((TimeUnit::Nanosecond, ns));
    }
    let tagged = value
        .as_object()
        .filter(|map| map.len() == 1)
        .ok_or_else(invalid_runtime_state)?;
    let (name, ticks) = tagged.iter().next().ok_or_else(invalid_runtime_state)?;
    let unit = match name.as_str() {
        "timestamp_seconds" => TimeUnit::Second,
        "timestamp_millis" => TimeUnit::Millisecond,
        "timestamp_micros" => TimeUnit::Microsecond,
        _ => return Err(invalid_runtime_state()),
    };
    Ok((unit, ticks.as_i64().ok_or_else(invalid_runtime_state)?))
}

fn stored_rows_batch(
    schema: &RelationSchema,
    values: &[Vec<Value>],
    timestamp_units: &[TimeUnit],
) -> Result<RecordBatch, StandingProgramRuntimeError> {
    let mut fields = Vec::with_capacity(schema.columns.len());
    let mut arrays = Vec::with_capacity(schema.columns.len());
    for (index, (column, values)) in schema.columns.iter().zip(values).enumerate() {
        let mut data_type = arrow_data_type(&column.data_type)?;
        let array = if let DataType::Timestamp(physical, None) = &mut data_type {
            let mut unit = timestamp_units.get(index).copied();
            let ticks = values
                .iter()
                .map(|value| {
                    if column.nullable && value.is_null() {
                        return Ok(None);
                    }
                    let (actual, ticks) = timestamp_delta_ticks(value)?;
                    if *unit.get_or_insert(actual) != actual {
                        return Err(invalid_runtime_state());
                    }
                    Ok(Some(ticks))
                })
                .collect::<Result<Vec<_>, _>>()?;
            *physical = unit.unwrap_or(TimeUnit::Nanosecond);
            timestamp_array(*physical, ticks)
        } else {
            output_column_value_array(column, values)?
        };
        fields.push(Field::new(&column.name, data_type, column.nullable));
        arrays.push(array);
    }
    let batch = RecordBatch::try_new(Arc::new(Schema::new(fields)), arrays)
        .map_err(|_| invalid_runtime_state())?;
    Ok(batch)
}

fn timestamp_array(unit: TimeUnit, ticks: Vec<Option<i64>>) -> ArrayRef {
    use arrow::array::*;
    match unit {
        TimeUnit::Second => Arc::new(TimestampSecondArray::from(ticks)),
        TimeUnit::Millisecond => Arc::new(TimestampMillisecondArray::from(ticks)),
        TimeUnit::Microsecond => Arc::new(TimestampMicrosecondArray::from(ticks)),
        TimeUnit::Nanosecond => Arc::new(TimestampNanosecondArray::from(ticks)),
    }
}

pub(super) fn materialized_bag_canonical_batch(
    schema: &RelationSchema,
    rows: &DeltaBatch,
) -> Result<RecordBatch, StandingProgramRuntimeError> {
    materialized_bag_canonical_batch_with_limit(schema, rows, 512)
}

pub(super) fn materialized_bag_canonical_batch_with_limit(
    schema: &RelationSchema,
    rows: &DeltaBatch,
    max_rows: usize,
) -> Result<RecordBatch, StandingProgramRuntimeError> {
    let mut total = 0usize;
    let mut previous = None;
    for row in rows.records() {
        let copies = usize::try_from(row.weight)
            .ok()
            .filter(|copies| *copies > 0)
            .ok_or_else(invalid_runtime_state)?;
        total = total
            .checked_add(copies)
            .filter(|total| *total <= max_rows)
            .ok_or_else(invalid_runtime_state)?;
        let order = encode_kv_ordered(row.key.as_json(), row.value.as_json());
        if previous.as_ref().is_some_and(|previous| previous >= &order) {
            return Err(invalid_runtime_state());
        }
        previous = Some(order);
    }
    materialized_bag_canonical_rows_batch(schema, rows.records(), 0, total, &[])
}
fn materialized_canonical_output_rows_batch(
    schema: &RelationSchema,
    rows: &[DeltaRecord],
    offset: usize,
    count: usize,
) -> Result<RecordBatch, StandingProgramRuntimeError> {
    let end = offset
        .checked_add(count)
        .ok_or_else(invalid_runtime_state)?;
    let mut values = vec![Vec::new(); schema.columns.len()];
    let mut budget = ListBudget::new(
        super::RuntimeResourceLimits::default().max_snapshot_bytes,
        "runtime_snapshot_bytes",
    );
    let mut position = 0usize;
    for row in rows {
        let copies = usize::try_from(row.weight).map_err(|_| invalid_runtime_state())?;
        let next = position
            .checked_add(copies)
            .ok_or_else(invalid_runtime_state)?;
        let take = next.min(end).saturating_sub(position.max(offset));
        if take > 0 {
            for (index, column) in schema.columns.iter().enumerate() {
                let value = row
                    .value
                    .as_json()
                    .as_object()
                    .and_then(|value| value.get(&column.name))
                    .or_else(|| {
                        row.key
                            .as_json()
                            .as_object()
                            .and_then(|key| key.get(&column.name))
                    })
                    .or_else(|| {
                        if schema.primary_key == [column.name.clone()] {
                            Some(row.key.as_json())
                        } else {
                            None
                        }
                    })
                    .ok_or_else(invalid_runtime_state)?;
                budget.append_stored(column, &mut values[index], value, take)?;
            }
        }
        position = next;
        if position >= end {
            break;
        }
    }
    stored_rows_batch(schema, &values, &[])
}

pub(super) fn materialized_canonical_output_batch(
    schema: &RelationSchema,
    rows: &DeltaBatch,
) -> Result<RecordBatch, StandingProgramRuntimeError> {
    materialized_canonical_output_batch_with_limit(schema, rows, 512)
}

pub(super) fn materialized_canonical_output_batch_with_limit(
    schema: &RelationSchema,
    rows: &DeltaBatch,
    max_rows: usize,
) -> Result<RecordBatch, StandingProgramRuntimeError> {
    let mut total = 0usize;
    let mut previous = None;
    for row in rows.records() {
        let copies = usize::try_from(row.weight)
            .ok()
            .filter(|copies| *copies > 0)
            .ok_or_else(invalid_runtime_state)?;
        total = total
            .checked_add(copies)
            .filter(|total| *total <= max_rows)
            .ok_or_else(invalid_runtime_state)?;
        let order = encode_kv_ordered(row.key.as_json(), row.value.as_json());
        if previous.as_ref().is_some_and(|previous| previous >= &order) {
            return Err(invalid_runtime_state());
        }
        previous = Some(order);
    }
    materialized_canonical_output_rows_batch(schema, rows.records(), 0, total)
}
#[cfg(test)]
mod bag_page_tests {
    use super::*;
    use arrow::array::{Float32Array, Float64Array, Int64Array, TimestampNanosecondArray};
    use serde_json::json;
    use velorix_core::delta::{DeltaKey, DeltaValue};

    fn stored_page_schema() -> RelationSchema {
        RelationSchema {
            relation_id: "fact".into(),
            relation_name: "fact".into(),
            relation_version: "v1".into(),
            schema_fingerprint: "bound".into(),
            columns: vec![
                ColumnSchema {
                    name: "date".into(),
                    data_type: SqlDataType::Timestamp { timezone: None },
                    nullable: false,
                },
                ColumnSchema {
                    name: "power".into(),
                    data_type: SqlDataType::Float64,
                    nullable: true,
                },
            ],
            primary_key: vec!["date".into()],
        }
    }

    fn stored_row(power: Value, weight: i64) -> DeltaRecord {
        DeltaRecord {
            key: DeltaKey::from_json(json!({"date": 1_234_567_890_123_i64})),
            value: DeltaValue::from_json(json!({"power": power})),
            weight,
        }
    }

    #[test]
    fn stored_timestamps_reject_mixed_or_mislabeled_units() {
        let schema = stored_page_schema();
        let seconds = timestamp_delta_value(TimeUnit::Second, 10_000_000_000);
        let mixed = [vec![seconds.clone(), json!(1)], vec![Value::Null; 2]];
        assert!(stored_rows_batch(&schema, &mixed, &[]).is_err());
        let rows = [vec![seconds], vec![Value::Null]];
        assert!(stored_rows_batch(&schema, &rows, &[TimeUnit::Millisecond]).is_err());
    }

    #[test]
    fn fixed_binary_materializes_exact_width_including_empty_and_null_batches() {
        use arrow::array::{Array, FixedSizeBinaryArray};
        let mut col = ColumnSchema {
            name: "bytes".into(),
            data_type: SqlDataType::Binary { length: 2 },
            nullable: true,
        };
        let mut budget = ListBudget::new(5, "runtime_snapshot_bytes");
        let mut stored = Vec::new();
        budget
            .append_stored(&col, &mut stored, &Value::Null, 2)
            .unwrap();
        assert!(budget
            .append_stored(&col, &mut stored, &Value::Null, 1)
            .is_err());
        assert!(budget
            .append_stored(&col, &mut stored, &Value::Null, usize::MAX)
            .is_err());
        assert_eq!(stored.len(), 2);
        for values in [
            vec![],
            vec![Value::Null],
            vec![json!("0x00fF"), Value::Null],
        ] {
            let array = output_column_value_array(&col, &values).unwrap();
            assert_eq!(array.data_type(), &DataType::FixedSizeBinary(2));
            assert_eq!(array.len(), values.len());
            let bytes = array
                .as_any()
                .downcast_ref::<FixedSizeBinaryArray>()
                .unwrap();
            for (index, value) in values.iter().enumerate() {
                assert_eq!(bytes.is_null(index), value.is_null());
                if !value.is_null() {
                    assert_eq!(bytes.value(index), &[0, 255]);
                }
            }
        }
        col.nullable = false;
        for value in [Value::Null, json!("ff"), json!("000102"), json!("gggg")] {
            assert!(output_column_value_array(&col, &[value]).is_err());
        }
        for length in [0, u32::MAX] {
            col.data_type = SqlDataType::Binary { length };
            assert!(arrow_data_type(&col.data_type).is_err());
            assert!(output_column_value_array(&col, &[]).is_err());
        }
        col.data_type = SqlDataType::Varbinary;
        let array = output_column_value_array(&col, &[json!(""), json!("000102")]).unwrap();
        assert_eq!(array.data_type(), &DataType::Binary);
    }

    #[test]
    fn null_output_requires_nullable_schema_and_only_null_values() {
        let mut column = ColumnSchema {
            name: "n".into(),
            data_type: SqlDataType::Null,
            nullable: true,
        };
        let values = [Value::Null, Value::Null];
        let array = output_column_value_array(&column, &values).unwrap();
        assert_eq!(array.data_type(), &DataType::Null);
        assert_eq!(array.logical_null_count(), 2);
        assert!(output_column_value_array(&column, &[json!(0)]).is_err());
        column.nullable = false;
        assert!(output_column_value_array(&column, &values).is_err());
    }

    #[test]
    fn terminal_list_builder_rejects_invalid_elements_and_overdeep_schemas() {
        let list = |ty| SqlDataType::Array {
            element_type: Box::new(ty),
        };
        let mut column = ColumnSchema {
            name: "items".into(),
            data_type: list(SqlDataType::Int8),
            nullable: false,
        };
        for value in [
            json!(null),
            json!(1),
            json!([128]),
            json!([true]),
            json!([[1]]),
        ] {
            assert!(output_column_value_array(&column, &[value]).is_err());
        }
        let array =
            output_column_value_array(&column, &[json!([]), json!([null, -128, 127])]).unwrap();
        assert_eq!(array.data_type(), &DataType::new_list(DataType::Int8, true));
        column.data_type = list(SqlDataType::Null);
        assert!(output_column_value_array(&column, &[json!([1])]).is_err());
        for ty in [
            SqlDataType::Json,
            SqlDataType::Decimal {
                precision: 2,
                scale: 3,
            },
            SqlDataType::Timestamp {
                timezone: Some("UTC".into()),
            },
        ] {
            column.data_type = list(ty);
            assert!(arrow_data_type(&column.data_type).is_err());
            assert!(output_column_value_array(&column, &[]).is_err());
        }
        column.data_type =
            (0..MAX_SQL_TYPE_NESTING_DEPTH).fold(SqlDataType::Bool, |ty, _| list(ty));
        assert_eq!(
            output_column_value_array(&column, &[]).unwrap().data_type(),
            &arrow_data_type(&column.data_type).unwrap()
        );
        column.data_type = list(column.data_type);
        assert!(arrow_data_type(&column.data_type).is_err());
        assert!(output_column_value_array(&column, &[]).is_err());
    }

    #[test]
    fn stored_list_rejects_weighted_expansion_before_cloning() {
        let mut schema = stored_page_schema();
        schema.columns[1].data_type = SqlDataType::Array {
            element_type: Box::new(SqlDataType::Utf8),
        };
        let state = DeltaBatch::from_records([stored_row(json!(["x".repeat(32768)]), 512)]);
        for result in [
            materialized_bag_canonical_batch(&schema, &state),
            materialized_canonical_output_batch(&schema, &state),
        ] {
            assert!(matches!(
                result,
                Err(StandingProgramRuntimeError::InvalidProgramIdentity {
                    field: "runtime_snapshot_bytes"
                })
            ));
        }
    }

    #[test]
    fn nullable_group_key_values_remain_null_in_arrow_output() {
        for (data_type, value) in [
            (SqlDataType::Utf8, json!("north")),
            (SqlDataType::Int64, json!(42)),
        ] {
            let column = ColumnSchema {
                name: "group_key".into(),
                data_type,
                nullable: true,
            };
            let array = output_column_value_array(&column, &[Value::Null, value]).unwrap();
            assert!(array.is_null(0));
            assert!(!array.is_null(1));
        }
    }

    #[test]
    fn float_infinity_sentinels_materialize_only_for_their_matching_float_type() {
        for (data_type, sentinel, negative) in [
            (
                SqlDataType::Float32,
                FLOAT32_POSITIVE_INFINITY_SENTINEL,
                false,
            ),
            (
                SqlDataType::Float32,
                FLOAT32_NEGATIVE_INFINITY_SENTINEL,
                true,
            ),
            (
                SqlDataType::Float64,
                FLOAT64_POSITIVE_INFINITY_SENTINEL,
                false,
            ),
            (
                SqlDataType::Float64,
                FLOAT64_NEGATIVE_INFINITY_SENTINEL,
                true,
            ),
        ] {
            let column = ColumnSchema {
                name: "value".into(),
                data_type: data_type.clone(),
                nullable: false,
            };
            let array =
                output_column_value_array(&column, &[Value::String(sentinel.to_string())]).unwrap();
            let (is_infinite, is_sign_negative) = match data_type {
                SqlDataType::Float32 => {
                    let values = array.as_any().downcast_ref::<Float32Array>().unwrap();
                    (
                        values.value(0).is_infinite(),
                        values.value(0).is_sign_negative(),
                    )
                }
                SqlDataType::Float64 => {
                    let values = array.as_any().downcast_ref::<Float64Array>().unwrap();
                    (
                        values.value(0).is_infinite(),
                        values.value(0).is_sign_negative(),
                    )
                }
                _ => unreachable!(),
            };
            assert!(is_infinite);
            assert_eq!(is_sign_negative, negative);
        }

        let float32_column = ColumnSchema {
            name: "value".into(),
            data_type: SqlDataType::Float32,
            nullable: false,
        };
        assert!(output_column_value_array(
            &float32_column,
            &[Value::String(FLOAT64_POSITIVE_INFINITY_SENTINEL.into())]
        )
        .is_err());
        let float64_column = ColumnSchema {
            name: "value".into(),
            data_type: SqlDataType::Float64,
            nullable: false,
        };
        assert!(output_column_value_array(
            &float64_column,
            &[Value::String(FLOAT32_POSITIVE_INFINITY_SENTINEL.into())]
        )
        .unwrap_err()
        .to_string()
        .contains("invalid"));
        assert!(
            output_column_value_array(&float32_column, &[serde_json::json!(1e100)])
                .unwrap_err()
                .to_string()
                .contains("invalid")
        );
        let underflow =
            output_column_value_array(&float32_column, &[serde_json::json!(1e-100)]).unwrap();
        assert_eq!(
            underflow
                .as_any()
                .downcast_ref::<Float32Array>()
                .unwrap()
                .value(0),
            0.0
        );
    }

    #[test]
    fn canonical_stored_pages_preserve_split_weights_and_same_key_values() {
        let schema = stored_page_schema();
        let null = stored_row(Value::Null, 510);
        let number = stored_row(json!(2.5), 2);
        let mut first_rows = vec![null.clone(), number.clone()];
        first_rows
            .sort_by_cached_key(|row| encode_kv_ordered(row.key.as_json(), row.value.as_json()));
        let first = materialized_bag_canonical_batch(
            &schema,
            &DeltaBatch::from_records(first_rows.clone()),
        )
        .unwrap();
        assert_eq!(first.num_rows(), 512);
        assert_eq!(first.column(1).null_count(), 510);
        let timestamps = first
            .column(0)
            .as_any()
            .downcast_ref::<TimestampNanosecondArray>()
            .unwrap();
        assert_eq!(timestamps.value(511), 1_234_567_890_123);
        // The boundary pair continues in the next page without deduplication.
        let mut continuation = first_rows.last().unwrap().clone();
        continuation.weight = 3;
        let second = materialized_bag_canonical_batch(
            &schema,
            &DeltaBatch::from_records(vec![continuation]),
        )
        .unwrap();
        assert_eq!(second.num_rows(), 3);
        for column in 0..2 {
            assert_eq!(
                first.column(column).slice(511, 1).to_data(),
                second.column(column).slice(0, 1).to_data()
            );
        }
        let empty =
            materialized_bag_canonical_batch(&schema, &DeltaBatch::from_records(vec![])).unwrap();
        assert_eq!(empty.num_rows(), 0);
        assert_eq!(empty.schema(), first.schema());
    }

    #[test]
    fn canonical_stored_pages_fail_closed_without_consolidating() {
        let schema = stored_page_schema();
        for weight in [-1, 0, 513, i64::MAX] {
            assert!(materialized_bag_canonical_batch(
                &schema,
                &DeltaBatch::from_records(vec![stored_row(Value::Null, weight)]),
            )
            .is_err());
        }
        // Signed cancellation and repeated pairs are not repaired on reads.
        for rows in [
            vec![stored_row(Value::Null, 2), stored_row(Value::Null, -1)],
            vec![stored_row(Value::Null, 1), stored_row(Value::Null, 1)],
            vec![stored_row(Value::Null, 512), stored_row(json!(1), i64::MAX)],
        ] {
            assert!(
                materialized_bag_canonical_batch(&schema, &DeltaBatch::from_records(rows),)
                    .is_err()
            );
        }
        let mut rows = vec![stored_row(Value::Null, 1), stored_row(json!(1), 1)];
        rows.sort_by_cached_key(|row| encode_kv_ordered(row.key.as_json(), row.value.as_json()));
        rows.reverse();
        assert!(
            materialized_bag_canonical_batch(&schema, &DeltaBatch::from_records(rows),).is_err()
        );
        for value in [json!({}), json!({"power": "NaN"})] {
            let mut row = stored_row(Value::Null, 1);
            row.value = DeltaValue::from_json(value);
            assert!(materialized_bag_canonical_batch(
                &schema,
                &DeltaBatch::from_records(vec![row]),
            )
            .is_err());
        }
        let mut row = stored_row(Value::Null, 1);
        row.key = DeltaKey::from_json(json!({"date": null}));
        assert!(
            materialized_bag_canonical_batch(&schema, &DeltaBatch::from_records(vec![row]),)
                .is_err()
        );
    }

    #[test]
    fn composite_keys_nonadjacent_columns_and_bag_copy_pagination() {
        let schema = RelationSchema {
            relation_id: "raw".into(),
            relation_name: "raw".into(),
            relation_version: "r42".into(),
            schema_fingerprint: "bound".into(),
            columns: vec![
                ColumnSchema {
                    name: "timestamp".into(),
                    data_type: SqlDataType::Int64,
                    nullable: false,
                },
                ColumnSchema {
                    name: "power".into(),
                    data_type: SqlDataType::Float64,
                    nullable: true,
                },
                ColumnSchema {
                    name: "series_key".into(),
                    data_type: SqlDataType::Utf8,
                    nullable: false,
                },
            ],
            primary_key: vec!["timestamp".into(), "series_key".into()],
        };
        let output = DeltaBatch::from_records(vec![DeltaRecord {
            key: DeltaKey::from_json(json!({"timestamp": 17, "series_key": "p"})),
            value: DeltaValue::from_json(json!({"power": null})),
            weight: 2,
        }]);
        let request = SnapshotPageRequest {
            committed_epoch: Some(7),
            max_rows: Some(1),
            ..Default::default()
        };
        let (first, token) =
            materialized_bag_delta_page_batch(&schema, &output, 7, request).unwrap();
        assert_eq!(first.num_rows(), 1);
        assert_eq!(
            first
                .column(0)
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap()
                .value(0),
            17
        );
        assert_eq!(
            first
                .column(2)
                .as_any()
                .downcast_ref::<StringArray>()
                .unwrap()
                .value(0),
            "p"
        );
        assert_eq!(first.column(1).null_count(), 1);
        let (second, end) = materialized_bag_delta_page_batch(
            &schema,
            &output,
            7,
            SnapshotPageRequest {
                page_token: token.clone(),
                max_rows: Some(1),
                ..Default::default()
            },
        )
        .unwrap();
        assert_eq!(second, first);
        assert!(end.is_none());
        assert!(materialized_bag_delta_page_batch(
            &schema,
            &output,
            8,
            SnapshotPageRequest {
                page_token: token,
                ..Default::default()
            }
        )
        .is_err());
    }
}
