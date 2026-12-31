//! Incremental typed Arrow DAG execution; admission remains controlled by Core.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use crate::compiled_expression::CompiledTypedExpr;
use crate::materialized_view_runtime::expression_eval::{RuntimeScalarValue, TimestampProjection};
use arrow::array::{
    Array, ArrayRef, BinaryArray, BinaryBuilder, BooleanArray, FixedSizeBinaryArray,
    FixedSizeBinaryBuilder, Int64Array, ListArray, StructArray,
};
use arrow::buffer::{NullBuffer, OffsetBuffer};
use arrow::compute::{filter, filter_record_batch};
use arrow::datatypes::{DataType, Field, Fields, Schema, SchemaRef, TimeUnit};
use arrow::ipc::{
    reader::StreamReader,
    writer::{IpcWriteOptions, StreamWriter},
    CompressionType,
};
use arrow::record_batch::RecordBatch;
use velorix_core::arrow_state::ArrowState;
use velorix_core::engine::LogicalEpoch;
use velorix_core::relation::{
    validate_record_batch_matches_catalog, VelorixRelationCatalogV1, VelorixRelationSourceV1,
};
use velorix_core::standing_program::{
    DurableStateRoot, EpochIdempotencyKey, EventTimeStateObject, EventTimeStateRef,
    EventTimeStateRequest, InputEventTimeFrontier, RelationFrontier, RelationInputBatch,
    RelationInputEncodingV1,
};
use velorix_core::view_plan::{RuntimeScalarTypeV1, TypedExprProgramV1};

#[derive(Clone, Debug, Eq, Ord, PartialEq, PartialOrd, serde::Serialize, serde::Deserialize)]
pub(crate) struct SourceId {
    pub relation_id: String,
    pub relation_version: String,
    pub schema_fingerprint: String,
}

#[derive(Clone, Debug)]
pub(crate) struct ChangeBatch {
    pub rows: RecordBatch,
    pub weights: Int64Array,
}

impl ChangeBatch {
    pub(crate) fn new(rows: RecordBatch, weights: Int64Array) -> Result<Self, String> {
        if rows.num_rows() != weights.len()
            || weights.null_count() != 0
            || weights.values().contains(&0)
        {
            return Err("invalid change weights".into());
        }
        Ok(Self { rows, weights })
    }
}

struct StagedRoots {
    inputs: BTreeMap<SourceId, Vec<ChangeBatch>>,
    frontiers: Vec<RelationFrontier>,
    event_frontiers: Vec<InputEventTimeFrontier>,
}

// Dictionary indices are batch-local, not stable scalar identities. Decode
// after catalog validation and before source retention, routing or evaluation.
fn decode_dictionary_utf8(
    array: &dyn Array,
    nullable: bool,
    remaining: &mut usize,
) -> Result<ArrayRef, String> {
    use arrow::array::{
        types::ArrowDictionaryKeyType, DictionaryArray, StringArray, StringBuilder,
    };
    use arrow::datatypes::{
        Int16Type, Int32Type, Int64Type, Int8Type, UInt16Type, UInt32Type, UInt64Type, UInt8Type,
    };

    fn decode<K: ArrowDictionaryKeyType>(
        array: &dyn Array,
        nullable: bool,
        remaining: &mut usize,
    ) -> Result<ArrayRef, String>
    where
        usize: TryFrom<K::Native>,
    {
        let dict = array
            .as_any()
            .downcast_ref::<DictionaryArray<K>>()
            .ok_or("dictionary key layout mismatch")?;
        let values = dict
            .values()
            .as_any()
            .downcast_ref::<StringArray>()
            .ok_or("dictionary requires Utf8 values")?;
        let lookup = |row| -> Result<Option<&str>, String> {
            if dict.keys().is_null(row) {
                return Ok(None);
            }
            let key =
                usize::try_from(dict.keys().value(row)).map_err(|_| "invalid dictionary key")?;
            if key >= values.len() {
                return Err("dictionary key out of bounds".into());
            }
            Ok((!values.is_null(key)).then(|| values.value(key)))
        };
        // Bound offsets, validity and repeated values before allocating.
        let overhead = dict
            .len()
            .checked_add(1)
            .and_then(|n| n.checked_mul(std::mem::size_of::<i32>()))
            .and_then(|n| n.checked_add(dict.len().div_ceil(8)))
            .ok_or("dictionary size overflow")?;
        let mut available = remaining
            .checked_sub(overhead)
            .ok_or("dictionary expansion byte limit")?;
        let mut bytes = 0usize;
        for row in 0..dict.len() {
            match lookup(row)? {
                None if !nullable => return Err("null in non-nullable dictionary".into()),
                None => {}
                Some(value) => {
                    available = available
                        .checked_sub(value.len())
                        .ok_or("dictionary expansion byte limit")?;
                    bytes = bytes
                        .checked_add(value.len())
                        .filter(|&n| n <= i32::MAX as usize)
                        .ok_or("dictionary Utf8 offset overflow")?;
                }
            }
        }
        let mut strings = StringBuilder::with_capacity(dict.len(), bytes);
        for row in 0..dict.len() {
            strings.append_option(lookup(row)?);
        }
        *remaining = available;
        Ok(Arc::new(strings.finish()))
    }

    let DataType::Dictionary(key, _) = array.data_type() else {
        return Err("expected dictionary input".into());
    };
    match key.as_ref() {
        DataType::Int8 => decode::<Int8Type>(array, nullable, remaining),
        DataType::Int16 => decode::<Int16Type>(array, nullable, remaining),
        DataType::Int32 => decode::<Int32Type>(array, nullable, remaining),
        DataType::Int64 => decode::<Int64Type>(array, nullable, remaining),
        DataType::UInt8 => decode::<UInt8Type>(array, nullable, remaining),
        DataType::UInt16 => decode::<UInt16Type>(array, nullable, remaining),
        DataType::UInt32 => decode::<UInt32Type>(array, nullable, remaining),
        DataType::UInt64 => decode::<UInt64Type>(array, nullable, remaining),
        _ => Err("unsupported dictionary key type".into()),
    }
}

fn decode_source_dictionaries(
    batch: RecordBatch,
    remaining: &mut usize,
) -> Result<RecordBatch, String> {
    let schema = batch.schema();
    if !schema
        .fields()
        .iter()
        .any(|field| matches!(field.data_type(), DataType::Dictionary(_, _)))
    {
        return Ok(batch);
    }
    let mut fields = schema.fields().to_vec();
    let mut columns = batch.columns().to_vec();
    for (field, column) in fields.iter_mut().zip(&mut columns) {
        if matches!(field.data_type(), DataType::Dictionary(_, _)) {
            *column = decode_dictionary_utf8(column.as_ref(), field.is_nullable(), remaining)?;
            *field = Arc::new(field.as_ref().clone().with_data_type(DataType::Utf8));
        }
    }
    let schema = Schema::new_with_metadata(fields, schema.metadata().clone());
    RecordBatch::try_new(Arc::new(schema), columns).map_err(|error| error.to_string())
}

/// Validate and stage actual source catalogs, rows and progress without mutation.
/// Published-input bindings are deliberately rejected until their full contract is wired.
fn stage_real_roots(
    catalogs: &[VelorixRelationCatalogV1],
    inputs: &[RelationInputBatch],
    frontiers: &[RelationFrontier],
    event_frontiers: &[InputEventTimeFrontier],
    limits: super::RuntimeResourceLimits,
) -> Result<StagedRoots, String> {
    let mut dictionary_bytes = limits.max_expansion_bytes;
    let mut staged = StagedRoots {
        inputs: BTreeMap::new(),
        frontiers: frontiers.to_vec(),
        event_frontiers: event_frontiers.to_vec(),
    };
    for input in inputs {
        if input.stream_id.trim().is_empty()
            || input.end_offset_exclusive < input.start_offset_inclusive
            || (input.batches.is_empty()
                && input.encoding.is_source()
                && input.event_time_watermark.is_none())
        {
            return Err("invalid source input envelope".into());
        }
        let matches: Vec<_> = catalogs
            .iter()
            .filter(|catalog| {
                catalog.relation_schema.relation_id == input.relation_id
                    && catalog.relation_schema.relation_version == input.relation_version
                    && catalog.schema_fingerprint.to_string() == input.schema_fingerprint
            })
            .collect();
        let [catalog] = matches.as_slice() else {
            return Err("source catalog identity mismatch".into());
        };
        catalog.validate().map_err(|error| error.to_string())?;
        match (&catalog.relation_source, &input.encoding) {
            (
                VelorixRelationSourceV1::SourceRelation,
                RelationInputEncodingV1::SourceRelationV1,
            ) => {}
            (
                VelorixRelationSourceV1::PublishedViewOutput { .. },
                RelationInputEncodingV1::PublishedRelationDeltaV1 { .. },
            ) => {
                super::published_input_empty_delta(input, catalog).map_err(|e| e.to_string())?;
            }
            _ => return Err("input origin and encoding mismatch".into()),
        }
        let weight = catalog
            .relation_schema
            .columns
            .iter()
            .position(|column| column.column_id == catalog.relation_schema.weight_column_id)
            .ok_or("missing weight column")?;
        let visible: Vec<_> = (0..catalog.relation_schema.columns.len())
            .filter(|index| *index != weight)
            .collect();
        let source = SourceId {
            relation_id: input.relation_id.clone(),
            relation_version: input.relation_version.clone(),
            schema_fingerprint: input.schema_fingerprint.clone(),
        };
        for batch in &input.batches {
            validate_record_batch_matches_catalog(catalog, batch)
                .map_err(|error| error.to_string())?;
            let weights = batch
                .column(weight)
                .as_any()
                .downcast_ref::<Int64Array>()
                .ok_or("source weight must be Int64")?
                .clone();
            let rows = batch.project(&visible).map_err(|error| error.to_string())?;
            let rows = decode_source_dictionaries(rows, &mut dictionary_bytes)?;
            staged
                .inputs
                .entry(source.clone())
                .or_default()
                .push(ChangeBatch::new(rows, weights)?);
        }
        if let Some(watermark) = &input.event_time_watermark {
            let event_column = catalog
                .relation_schema
                .columns
                .iter()
                .find(|column| column.column_id == watermark.event_time_column_id)
                .ok_or("missing source event-time column")?;
            if catalog.relation_schema.event_time_column_id.as_deref()
                != Some(watermark.event_time_column_id.as_str())
                || watermark.stream_id != input.stream_id
                || watermark.partition_id != input.partition_id
                || !matches!(
                    &event_column.physical_arrow_type,
                    velorix_core::relation::ArrowPhysicalTypeV1::Int64
                        | velorix_core::relation::ArrowPhysicalTypeV1::Date32
                        | velorix_core::relation::ArrowPhysicalTypeV1::TimestampNanosecond { .. }
                )
            {
                return Err("source watermark binding mismatch".into());
            }
        }
        super::advance_input_frontier(&mut staged.frontiers, input)
            .map_err(|error| error.to_string())?;
        super::advance_input_event_time_frontier(&mut staged.event_frontiers, input)
            .map_err(|error| error.to_string())?;
    }
    Ok(staged)
}

fn coarse_timestamp(data_type: &DataType) -> Option<TimeUnit> {
    match data_type {
        DataType::Timestamp(unit, None) if *unit != TimeUnit::Nanosecond => Some(*unit),
        _ => None,
    }
}

// Coarse timestamp ticks are signed storage cells, never nanosecond operands.
// Keep scalar_type strict for expression input binding.
fn storage_scalar_type(data_type: &DataType) -> Result<RuntimeScalarTypeV1, String> {
    if coarse_timestamp(data_type).is_some() {
        Ok(RuntimeScalarTypeV1::Int64)
    } else {
        scalar_type(data_type)
    }
}

fn scalar_type(data_type: &DataType) -> Result<RuntimeScalarTypeV1, String> {
    Ok(match data_type {
        DataType::Null => RuntimeScalarTypeV1::Null,
        DataType::Boolean => RuntimeScalarTypeV1::Boolean,
        DataType::Int8 => RuntimeScalarTypeV1::Int8,
        DataType::Int16 => RuntimeScalarTypeV1::Int16,
        DataType::Int32 => RuntimeScalarTypeV1::Int32,
        DataType::Int64 => RuntimeScalarTypeV1::Int64,
        DataType::UInt8 => RuntimeScalarTypeV1::UInt8,
        DataType::UInt16 => RuntimeScalarTypeV1::UInt16,
        DataType::UInt32 => RuntimeScalarTypeV1::UInt32,
        DataType::UInt64 => RuntimeScalarTypeV1::UInt64,
        DataType::Float32 => RuntimeScalarTypeV1::Float32,
        DataType::Float64 => RuntimeScalarTypeV1::Float64,
        DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View => RuntimeScalarTypeV1::Utf8,
        DataType::Date32 => RuntimeScalarTypeV1::Date32,
        DataType::Timestamp(TimeUnit::Nanosecond, None) => RuntimeScalarTypeV1::TimestampNanosecond,
        DataType::Decimal128(precision, scale) => RuntimeScalarTypeV1::Decimal128 {
            precision: *precision,
            scale: *scale,
        },
        _ => return Err("unsupported typed Arrow field".into()),
    })
}

/// Validate every typed column reference against the resolved input schema,
/// even when no input rows will be evaluated.
fn validate_expression_bindings(
    schema: &arrow::datatypes::Schema,
    programs: &[&TypedExprProgramV1],
    bindings: &[(String, usize)],
) -> Result<(), String> {
    use velorix_core::view_plan::{BuiltinScalarFunctionV1, TypedExprKindV1};
    let mut fields = BTreeMap::new();
    for (id, ordinal) in bindings {
        if id.is_empty()
            || *ordinal >= schema.fields().len()
            || fields.insert(id.as_str(), *ordinal).is_some()
        {
            return Err("invalid typed column binding".into());
        }
    }
    let mut used = BTreeSet::new();
    for program in programs {
        CompiledTypedExpr::compile(program).map_err(|error| error.to_string())?;
        let mut pending = vec![&program.root];
        while let Some(node) = pending.pop() {
            match &node.kind {
                TypedExprKindV1::Column { column_id } => {
                    let ordinal = *fields
                        .get(column_id.as_str())
                        .ok_or("unbound typed column")?;
                    let field = schema.field(ordinal);
                    if scalar_type(field.data_type())? != node.result_type
                        || field.is_nullable() != node.nullable
                    {
                        return Err("typed column input contract mismatch".into());
                    }
                    used.insert(column_id.as_str());
                }
                TypedExprKindV1::Literal { .. } => {}
                TypedExprKindV1::Call { function, args } => {
                    if matches!(
                        function,
                        BuiltinScalarFunctionV1::JsonValid
                            | BuiltinScalarFunctionV1::JsonExtractString
                    ) {
                        return Err("JSON has no bounded typed evaluation contract".into());
                    }
                    pending.extend(args)
                }
                TypedExprKindV1::UdfCall { .. } => {
                    return Err("UDF has no bounded typed evaluation contract".into())
                }
            }
        }
    }
    if used.len() != fields.len() {
        return Err("unused typed column binding".into());
    }
    Ok(())
}

// Check the aggregate's own schema, not just the slots read by its consumers.
// A folded type inspection, for example, has no remaining column binding.
fn validate_group_outputs(
    input: &Schema,
    group_ordinals: &[usize],
    aggregates: &[velorix_core::view_plan::generic_dag::GenericDagAggregateV1],
    outputs: &[velorix_core::view_plan::generic_dag::GenericDagAggregateOutputV1],
    schema: &Schema,
) -> Result<(), String> {
    use velorix_core::view_plan::generic_dag::{
        GenericDagAggregateOutputV1 as O, GenericDagAggregateV1 as A,
    };
    use RuntimeScalarTypeV1 as T;

    if outputs.is_empty()
        || outputs.len() != schema.fields().len()
        || aggregates.len() > outputs.len()
        || group_ordinals.iter().any(|&i| i >= input.fields().len())
    {
        return Err("invalid group output".into());
    }
    let mut represented = vec![false; aggregates.len()];
    for (slot, field) in outputs.iter().zip(schema.fields()) {
        let ty = scalar_type(field.data_type())?;
        let valid = match slot {
            O::Group { index } => {
                let ordinal = *group_ordinals
                    .get(*index)
                    .ok_or("invalid group output index")?;
                let key = input.field(ordinal);
                ty == scalar_type(key.data_type())? && (field.is_nullable() || !key.is_nullable())
            }
            O::Aggregate { index } => {
                let agg = aggregates
                    .get(*index)
                    .ok_or("invalid aggregate output index")?;
                represented[*index] = true;
                let type_matches = match agg {
                    A::Count { .. } => ty == T::Int64,
                    A::Sum { input, .. } => match input.program.root.result_type {
                        T::Int8 | T::Int16 | T::Int32 | T::Int64 => ty == T::Int64,
                        T::UInt8 | T::UInt16 | T::UInt32 | T::UInt64 => ty == T::UInt64,
                        T::Float32 => matches!(ty, T::Float32 | T::Float64),
                        T::Float64 => ty == T::Float64,
                        T::Decimal128 { precision, scale } => matches!(
                            ty, T::Decimal128 { precision: p, scale: s } if p >= precision && s == scale
                        ),
                        _ => false,
                    },
                    A::Avg { input, .. } => {
                        ty == T::Float64
                            || matches!(
                                (input.program.root.result_type, ty),
                                (T::Decimal128 { precision, scale }, T::Decimal128 { precision: p, scale: s })
                                    if p >= precision && s >= scale
                            )
                    }
                    A::Min { input, .. }
                    | A::Max { input, .. }
                    | A::Median { input }
                    | A::BitAnd { input, .. }
                    | A::BitOr { input, .. }
                    | A::BitXor { input, .. }
                    | A::AnyValue { input } => ty == input.program.root.result_type,
                    A::PercentileCont { input, .. }
                        if input.program.root.result_type == T::Float32 =>
                    {
                        ty == T::Float32
                    }
                    A::PercentileCont { .. }
                    | A::VarPop { .. }
                    | A::VarSamp { .. }
                    | A::StddevPop { .. }
                    | A::StddevSamp { .. } => ty == T::Float64,
                    A::BoolAnd { .. } | A::BoolOr { .. } => ty == T::Boolean,
                    A::StringAgg { .. } => ty == T::Utf8,
                };
                let nullable = !matches!(agg, A::Count { .. });
                type_matches && field.is_nullable() == nullable
            }
        };
        if !valid {
            return Err(format!(
                "aggregate output binding mismatch for {}",
                field.name()
            ));
        }
    }
    // Group keys may be omitted. Every computed aggregate, however, needs
    // a typed slot even if the next projection does not expose its value.
    if represented.contains(&false) {
        return Err("missing aggregate output slot".into());
    }
    Ok(())
}

fn bound_column<'a>(
    batch: &'a RecordBatch,
    bindings: &[(String, usize)],
    id: &str,
) -> Option<&'a dyn Array> {
    let index = bindings.iter().find(|(name, _)| name == id)?.1;
    batch.columns().get(index).map(|array| array.as_ref())
}

fn column_string_size(array: &dyn Array, row: usize) -> Option<usize> {
    if row >= array.len() {
        return None;
    }
    if array.is_null(row) {
        return Some(0);
    }
    match array.data_type() {
        DataType::Utf8 => {
            let strings = array.as_any().downcast_ref::<arrow::array::StringArray>()?;
            usize::try_from(strings.value_length(row)).ok()
        }
        DataType::LargeUtf8 => {
            let strings = array
                .as_any()
                .downcast_ref::<arrow::array::LargeStringArray>()?;
            usize::try_from(strings.value_length(row)).ok()
        }
        DataType::Utf8View => {
            let strings = array
                .as_any()
                .downcast_ref::<arrow::array::StringViewArray>()?;
            Some(strings.value(row).len())
        }
        _ => Some(0),
    }
}

fn fixed_scalar_bytes(data_type: RuntimeScalarTypeV1) -> usize {
    match data_type {
        RuntimeScalarTypeV1::Boolean | RuntimeScalarTypeV1::Int8 | RuntimeScalarTypeV1::UInt8 => 1,
        RuntimeScalarTypeV1::Int16 | RuntimeScalarTypeV1::UInt16 => 2,
        RuntimeScalarTypeV1::Int32
        | RuntimeScalarTypeV1::UInt32
        | RuntimeScalarTypeV1::Float32
        | RuntimeScalarTypeV1::Date32 => 4,
        RuntimeScalarTypeV1::Int64
        | RuntimeScalarTypeV1::UInt64
        | RuntimeScalarTypeV1::Float64
        | RuntimeScalarTypeV1::TimestampNanosecond => 8,
        RuntimeScalarTypeV1::Decimal128 { .. } => 16,
        RuntimeScalarTypeV1::Null | RuntimeScalarTypeV1::Utf8 => 0,
    }
}

fn fixed_project_bytes(schema: &arrow::datatypes::Schema, rows: usize) -> Result<usize, String> {
    // Count nullable fixed-width slots conservatively; actual NULL values are unchanged.
    let width = schema
        .fields()
        .iter()
        .try_fold(std::mem::size_of::<i64>(), |sum, field| {
            sum.checked_add(fixed_scalar_bytes(storage_scalar_type(field.data_type())?))
                .ok_or_else(|| "DAG work byte overflow".to_owned())
        })?;
    rows.checked_mul(width)
        .ok_or_else(|| "DAG work byte overflow".to_owned())
}

// Lists are stored at the scan or output boundary, never as typed operands
// or group keys.
// The logical Array contract can only reconstruct nullable "item" children.
fn validate_list_type(mut ty: &DataType) -> Result<(), String> {
    let mut depth = 0;
    while let DataType::List(child) = ty {
        depth += 1;
        if depth > velorix_core::view_contract::MAX_SQL_TYPE_NESTING_DEPTH
            || child.name() != "item"
            || !child.is_nullable()
            || !child.metadata().is_empty()
        {
            return Err("noncanonical or over-deep DAG list".into());
        }
        ty = child.data_type();
    }
    scalar_type(ty).map(|_| ())
}

// Scan-only layout. Do not make Struct a scalar operand or a publishable type.
pub(super) fn inactive_struct_type(
    fields: &[velorix_core::view_contract::SqlStructField],
) -> Result<DataType, String> {
    if fields.is_empty() || fields.len() > velorix_core::view_contract::MAX_SQL_STRUCT_FIELDS {
        return Err("invalid scan struct width".into());
    }
    let fields: Fields = fields
        .iter()
        .map(|child| {
            let ty = super::output::arrow_data_type(&child.data_type).map_err(|e| e.to_string())?;
            if ty == DataType::Utf8
                && child.data_type != velorix_core::view_contract::SqlDataType::Utf8
            {
                return Err("noncanonical logical scan struct string".into());
            }
            Ok(Field::new(&child.name, ty, child.nullable))
        })
        .collect::<Result<Vec<_>, String>>()?
        .into();
    validate_struct_fields(&fields)?;
    Ok(DataType::Struct(fields))
}

fn validate_struct_fields(fields: &Fields) -> Result<(), String> {
    use velorix_core::view_contract::{MAX_SQL_STRUCT_FIELDS, MAX_SQL_STRUCT_FIELD_NAME_BYTES};
    if fields.is_empty() || fields.len() > MAX_SQL_STRUCT_FIELDS {
        return Err("invalid scan struct width".into());
    }
    let mut names = BTreeSet::new();
    for child in fields {
        if child.name().trim().is_empty()
            || child.name().len() > MAX_SQL_STRUCT_FIELD_NAME_BYTES
            || !names.insert(child.name())
            || !child.metadata().is_empty()
            || matches!(
                child.data_type(),
                DataType::Null | DataType::LargeUtf8 | DataType::Utf8View
            )
        {
            return Err("noncanonical scan struct child".into());
        }
        scalar_type(child.data_type())?;
    }
    Ok(())
}

// The largest fixed key is the Decimal128 tag and its 16-byte payload.
const CELL_AND_KEY_BYTES: usize = std::mem::size_of::<StoredCell>() + 17;

// Even a NULL parent needs a slot in every Arrow child during reconstruction.
fn struct_row_bytes(fields: &Fields) -> Result<usize, String> {
    (fields.len() + 1)
        .checked_mul(CELL_AND_KEY_BYTES)
        .ok_or_else(|| "struct storage overflow".into())
}

fn preflight_struct_slots(schema: &Schema, rows: usize, max_bytes: usize) -> Result<bool, String> {
    let mut width = 0usize;
    for field in schema.fields() {
        if let DataType::Struct(children) = field.data_type() {
            validate_struct_fields(children)?;
            width = width
                .checked_add(struct_row_bytes(children)?)
                .ok_or("struct IPC width overflow")?;
        }
    }
    if width.checked_mul(rows).is_none_or(|n| n > max_bytes) {
        return Err("runtime_checkpoint_bytes: struct IPC exceeds limit".into());
    }
    Ok(width != 0)
}

// NULL takes a full slot in a fixed-width Arrow buffer. A stored NULL has
// no payload, so neither its key nor its serialized size bounds allocation.
pub(super) fn fixed_binary_row_bytes(schema: &Schema) -> Result<usize, String> {
    schema
        .fields()
        .iter()
        .try_fold(0usize, |bytes, field| match field.data_type() {
            DataType::FixedSizeBinary(width) if *width > 0 => bytes
                .checked_add(*width as usize)
                .ok_or_else(|| "fixed binary row width overflow".into()),
            DataType::FixedSizeBinary(_) => Err("invalid fixed binary width".into()),
            _ => Ok(bytes),
        })
}

fn preflight_fixed_binary(
    schema: &Schema,
    rows: usize,
    max_bytes: usize,
    ipc: bool,
) -> Result<(), String> {
    let mut width = fixed_binary_row_bytes(schema)?;
    if width == 0 {
        return Ok(());
    }
    if ipc {
        // Restore also charges the cell and exact key for every slot, even
        // when NULL. Check the entire bag before building the first chunk.
        let columns = schema
            .fields()
            .iter()
            .filter(|f| matches!(f.data_type(), DataType::FixedSizeBinary(_)))
            .count();
        width = width
            .checked_mul(3)
            .and_then(|n| n.checked_add(columns.checked_mul(CELL_AND_KEY_BYTES)?))
            .ok_or("fixed binary IPC width overflow")?;
    }
    if width.checked_mul(rows).is_none_or(|n| n > max_bytes) {
        return Err(if ipc {
            "runtime_checkpoint_bytes: fixed binary IPC exceeds limit".into()
        } else {
            "runtime_snapshot_bytes: fixed binary buffers exceed limit".into()
        });
    }
    Ok(())
}

// Charge materialized cells and their exact keys before expanding Arrow
// buffers. In particular a NullArray can have many elements and no buffers.
fn expanded_cell_bytes(array: &dyn Array) -> Result<usize, String> {
    if let DataType::Struct(fields) = array.data_type() {
        validate_struct_fields(fields)?;
        let values = array
            .as_any()
            .downcast_ref::<StructArray>()
            .ok_or("invalid struct array")?;
        let mut bytes = struct_row_bytes(fields)?
            .checked_mul(values.len())
            .ok_or("struct storage overflow")?;
        for column in values.columns() {
            if column.data_type() == &DataType::Utf8 {
                let offsets = column
                    .as_any()
                    .downcast_ref::<arrow::array::StringArray>()
                    .ok_or("invalid struct string")?
                    .value_offsets();
                let len = (offsets[values.len()] - offsets[0]) as usize;
                bytes = len
                    .checked_mul(2)
                    .and_then(|n| bytes.checked_add(n))
                    .ok_or("struct storage overflow")?;
            }
        }
        return Ok(bytes);
    }
    // Both the retained cell and its exact row key own the payload. Charge
    // the slice, not the entire backing buffer, and include fixed NULL slots.
    if is_binary(array.data_type()) {
        let payload = match array.data_type() {
            DataType::FixedSizeBinary(width) if *width > 0 => {
                array.len().checked_mul(*width as usize)
            }
            DataType::Binary => {
                let offsets = array
                    .as_any()
                    .downcast_ref::<BinaryArray>()
                    .ok_or("invalid binary array")?
                    .value_offsets();
                usize::try_from(offsets[array.len()] - offsets[0]).ok()
            }
            _ => None,
        }
        .ok_or("invalid binary width or storage overflow")?;
        return array
            .len()
            .checked_mul(CELL_AND_KEY_BYTES)
            .and_then(|n| n.checked_add(payload.checked_mul(2)?))
            .ok_or_else(|| "binary storage overflow".into());
    }
    if !matches!(array.data_type(), DataType::List(_) | DataType::Null) {
        return Ok(0);
    }
    validate_list_type(array.data_type())?;
    let mut values = array;
    let mut range = 0..array.len();
    let mut bytes = 0usize;
    loop {
        let cells = range
            .len()
            .checked_mul(CELL_AND_KEY_BYTES)
            .ok_or("list storage overflow")?;
        bytes = bytes.checked_add(cells).ok_or("list storage overflow")?;
        if !matches!(values.data_type(), DataType::List(_)) {
            if matches!(
                values.data_type(),
                DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View
            ) {
                for row in range {
                    let len = column_string_size(values, row).ok_or("invalid list string")?;
                    bytes = len
                        .checked_mul(2)
                        .and_then(|n| bytes.checked_add(n))
                        .ok_or("list storage overflow")?;
                }
            }
            return Ok(bytes);
        }
        let list = values
            .as_any()
            .downcast_ref::<ListArray>()
            .ok_or("invalid list array")?;
        let offsets = list.value_offsets();
        range = offsets[range.start] as usize..offsets[range.end] as usize;
        values = list.values().as_ref();
    }
}

fn batch_work(
    batch: &ChangeBatch,
    columns: Option<&[usize]>,
    keep: Option<&[bool]>,
) -> Result<(usize, usize), String> {
    let rows = keep.map_or(batch.rows.num_rows(), |mask| {
        mask.iter().filter(|v| **v).count()
    });
    let mut bytes = rows
        .checked_mul(std::mem::size_of::<i64>())
        .ok_or("DAG work byte overflow")?;
    let count = columns.map_or(batch.rows.num_columns(), <[usize]>::len);
    for position in 0..count {
        let index = columns.map_or(position, |indices| indices[position]);
        let array = batch.rows.column(index);
        if matches!(
            array.data_type(),
            DataType::List(_) | DataType::Struct(_) | DataType::Null
        ) || is_binary(array.data_type())
        {
            bytes = bytes
                .checked_add(expanded_cell_bytes(array.as_ref())?)
                .ok_or("DAG work byte overflow")?;
            continue;
        }
        let width = fixed_scalar_bytes(storage_scalar_type(array.data_type())?);
        for row in 0..array.len() {
            if keep.is_some_and(|mask| !mask[row]) {
                continue;
            }
            let amount = if array.is_null(row) {
                0
            } else if width == 0 {
                column_string_size(array.as_ref(), row).ok_or("invalid string array")?
            } else {
                width
            };
            bytes = bytes.checked_add(amount).ok_or("DAG work byte overflow")?;
        }
    }
    Ok((rows, bytes))
}

fn reserve_work(
    rows: usize,
    bytes: usize,
    total_rows: &mut usize,
    remaining_bytes: &mut usize,
    limits: super::RuntimeResourceLimits,
) -> Result<(), String> {
    let next_rows = total_rows
        .checked_add(rows)
        .filter(|n| *n <= limits.max_expansion_rows)
        .ok_or("DAG work row limit")?;
    let next_bytes = remaining_bytes
        .checked_sub(bytes)
        .ok_or("DAG work byte limit")?;
    *total_rows = next_rows;
    *remaining_bytes = next_bytes;
    Ok(())
}

fn scalar_logical_bytes(value: &RuntimeScalarValue) -> usize {
    match value {
        RuntimeScalarValue::Null(_) => 0,
        RuntimeScalarValue::Boolean(_)
        | RuntimeScalarValue::Int8(_)
        | RuntimeScalarValue::UInt8(_) => 1,
        RuntimeScalarValue::Int16(_) | RuntimeScalarValue::UInt16(_) => 2,
        RuntimeScalarValue::Int32(_)
        | RuntimeScalarValue::UInt32(_)
        | RuntimeScalarValue::Float32(_)
        | RuntimeScalarValue::Date32(_) => 4,
        RuntimeScalarValue::Int64(_)
        | RuntimeScalarValue::UInt64(_)
        | RuntimeScalarValue::Float64(_)
        | RuntimeScalarValue::TimestampNanosecond(_) => 8,
        RuntimeScalarValue::Decimal128 { .. } => 16,
        RuntimeScalarValue::Utf8(value) => value.len(),
    }
}

fn arrow_scalar(array: &dyn Array, row: usize) -> Result<RuntimeScalarValue, String> {
    use arrow::array::*;
    if row >= array.len() {
        return Err("scalar row outside batch".into());
    }
    let data_type = storage_scalar_type(array.data_type())?;
    if array.is_null(row) {
        return Ok(RuntimeScalarValue::Null(data_type));
    }
    macro_rules! primitive {
        ($array_type:ty, $variant:ident) => {
            RuntimeScalarValue::$variant(
                array
                    .as_any()
                    .downcast_ref::<$array_type>()
                    .ok_or("invalid Arrow array")?
                    .value(row),
            )
        };
    }
    Ok(match data_type {
        RuntimeScalarTypeV1::Null => RuntimeScalarValue::Null(data_type),
        RuntimeScalarTypeV1::Boolean => primitive!(BooleanArray, Boolean),
        RuntimeScalarTypeV1::Int8 => primitive!(Int8Array, Int8),
        RuntimeScalarTypeV1::Int16 => primitive!(Int16Array, Int16),
        RuntimeScalarTypeV1::Int32 => primitive!(Int32Array, Int32),
        RuntimeScalarTypeV1::Int64 => match coarse_timestamp(array.data_type()) {
            Some(TimeUnit::Second) => primitive!(TimestampSecondArray, Int64),
            Some(TimeUnit::Millisecond) => primitive!(TimestampMillisecondArray, Int64),
            Some(TimeUnit::Microsecond) => primitive!(TimestampMicrosecondArray, Int64),
            _ => primitive!(Int64Array, Int64),
        },
        RuntimeScalarTypeV1::UInt8 => primitive!(UInt8Array, UInt8),
        RuntimeScalarTypeV1::UInt16 => primitive!(UInt16Array, UInt16),
        RuntimeScalarTypeV1::UInt32 => primitive!(UInt32Array, UInt32),
        RuntimeScalarTypeV1::UInt64 => primitive!(UInt64Array, UInt64),
        RuntimeScalarTypeV1::Float32 => primitive!(Float32Array, Float32),
        RuntimeScalarTypeV1::Float64 => primitive!(Float64Array, Float64),
        RuntimeScalarTypeV1::Utf8 => {
            let s = match array.data_type() {
                DataType::Utf8 => array
                    .as_any()
                    .downcast_ref::<StringArray>()
                    .ok_or("invalid Arrow array")?
                    .value(row),
                DataType::LargeUtf8 => array
                    .as_any()
                    .downcast_ref::<LargeStringArray>()
                    .ok_or("invalid Arrow array")?
                    .value(row),
                DataType::Utf8View => array
                    .as_any()
                    .downcast_ref::<StringViewArray>()
                    .ok_or("invalid Arrow array")?
                    .value(row),
                _ => return Err("invalid Arrow string array".into()),
            };
            RuntimeScalarValue::Utf8(s.to_owned())
        }
        RuntimeScalarTypeV1::Date32 => primitive!(Date32Array, Date32),
        RuntimeScalarTypeV1::TimestampNanosecond => {
            primitive!(TimestampNanosecondArray, TimestampNanosecond)
        }
        RuntimeScalarTypeV1::Decimal128 { scale, .. } => RuntimeScalarValue::Decimal128 {
            unscaled: array
                .as_any()
                .downcast_ref::<Decimal128Array>()
                .ok_or("invalid Arrow array")?
                .value(row),
            scale,
        },
    })
}

fn filter_changes(batch: &ChangeBatch, mask: &BooleanArray) -> Result<ChangeBatch, String> {
    let rows = filter_record_batch(&batch.rows, mask).map_err(|error| error.to_string())?;
    let filtered = filter(&batch.weights, mask).map_err(|error| error.to_string())?;
    let weights = filtered
        .as_any()
        .downcast_ref::<Int64Array>()
        .ok_or("invalid filtered weights")?
        .clone();
    ChangeBatch::new(rows, weights)
}

fn values_batch(
    node: &Node,
    rows: &[Vec<TypedExprProgramV1>],
    total_rows: &mut usize,
    remaining_bytes: &mut usize,
    limits: super::RuntimeResourceLimits,
) -> Result<ChangeBatch, String> {
    let cells = rows
        .len()
        .checked_mul(node.schema.fields().len())
        .ok_or("values cell overflow")?;
    let bytes = fixed_project_bytes(&node.schema, rows.len())?
        .checked_add(
            cells
                .checked_mul(std::mem::size_of::<RuntimeScalarValue>())
                .ok_or("values size overflow")?,
        )
        .ok_or("values size overflow")?;
    reserve_work(rows.len(), bytes, total_rows, remaining_bytes, limits)?;
    let mut columns = vec![Vec::with_capacity(rows.len()); node.schema.fields().len()];
    for row in rows {
        if row.len() != columns.len() {
            return Err("values row width mismatch".into());
        }
        for (index, program) in row.iter().enumerate() {
            let expression = CompiledTypedExpr::compile(program).map_err(|e| e.to_string())?;
            let value = expression
                .evaluate_with_string_budget(&|_| None, &|_| None, remaining_bytes)
                .map_err(|e| e.to_string())?;
            columns[index].push(value);
        }
    }
    let string_bytes = columns
        .iter()
        .flatten()
        .try_fold(0usize, |n, value| match value {
            RuntimeScalarValue::Utf8(text) => n
                .checked_add(text.len())
                .ok_or("values string size overflow"),
            _ => Ok(n),
        })?;
    *remaining_bytes = remaining_bytes
        .checked_sub(string_bytes)
        .ok_or("values string byte limit")?;
    let arrays = columns
        .iter()
        .zip(node.schema.fields())
        .map(|(values, field)| scalar_array(values, field))
        .collect::<Result<Vec<_>, _>>()?;
    let batch = RecordBatch::try_new(node.schema.clone(), arrays).map_err(|e| e.to_string())?;
    ChangeBatch::new(batch, Int64Array::from(vec![1; rows.len()]))
}

fn scalar_array(
    values: &[RuntimeScalarValue],
    field: &arrow::datatypes::Field,
) -> Result<arrow::array::ArrayRef, String> {
    use arrow::array::*;
    let data_type = storage_scalar_type(field.data_type())?;
    macro_rules! collect_values {
        ($variant:ident, $array_type:ty) => {{
            let items = values
                .iter()
                .map(|value| match value {
                    RuntimeScalarValue::$variant(value) => Ok(Some(*value)),
                    RuntimeScalarValue::Null(actual)
                        if *actual == data_type && field.is_nullable() =>
                    {
                        Ok(None)
                    }
                    _ => Err("typed projection scalar mismatch".to_owned()),
                })
                .collect::<Result<Vec<_>, String>>()?;
            Arc::new(<$array_type>::from(items)) as ArrayRef
        }};
    }
    Ok(match data_type {
        RuntimeScalarTypeV1::Null => {
            if !field.is_nullable()
                || values.iter().any(|value| {
                    !matches!(value, RuntimeScalarValue::Null(RuntimeScalarTypeV1::Null))
                })
            {
                return Err("typed projection scalar mismatch".to_owned());
            }
            Arc::new(NullArray::new(values.len())) as ArrayRef
        }
        RuntimeScalarTypeV1::Boolean => collect_values!(Boolean, BooleanArray),
        RuntimeScalarTypeV1::Int8 => collect_values!(Int8, Int8Array),
        RuntimeScalarTypeV1::Int16 => collect_values!(Int16, Int16Array),
        RuntimeScalarTypeV1::Int32 => collect_values!(Int32, Int32Array),
        RuntimeScalarTypeV1::Int64 => match coarse_timestamp(field.data_type()) {
            Some(TimeUnit::Second) => collect_values!(Int64, TimestampSecondArray),
            Some(TimeUnit::Millisecond) => collect_values!(Int64, TimestampMillisecondArray),
            Some(TimeUnit::Microsecond) => collect_values!(Int64, TimestampMicrosecondArray),
            _ => collect_values!(Int64, Int64Array),
        },
        RuntimeScalarTypeV1::UInt8 => collect_values!(UInt8, UInt8Array),
        RuntimeScalarTypeV1::UInt16 => collect_values!(UInt16, UInt16Array),
        RuntimeScalarTypeV1::UInt32 => collect_values!(UInt32, UInt32Array),
        RuntimeScalarTypeV1::UInt64 => collect_values!(UInt64, UInt64Array),
        RuntimeScalarTypeV1::Float32 => collect_values!(Float32, Float32Array),
        RuntimeScalarTypeV1::Float64 => collect_values!(Float64, Float64Array),
        RuntimeScalarTypeV1::Date32 => collect_values!(Date32, Date32Array),
        RuntimeScalarTypeV1::TimestampNanosecond => {
            collect_values!(TimestampNanosecond, TimestampNanosecondArray)
        }
        RuntimeScalarTypeV1::Utf8 => {
            let items = values
                .iter()
                .map(|value| match value {
                    RuntimeScalarValue::Utf8(value) => Ok(Some(value.as_str())),
                    RuntimeScalarValue::Null(actual)
                        if *actual == data_type && field.is_nullable() =>
                    {
                        Ok(None)
                    }
                    _ => Err("typed projection scalar mismatch".to_owned()),
                })
                .collect::<Result<Vec<_>, String>>()?;
            match field.data_type() {
                DataType::LargeUtf8 => Arc::new(LargeStringArray::from(items)) as ArrayRef,
                DataType::Utf8View => Arc::new(StringViewArray::from(items)) as ArrayRef,
                _ => Arc::new(StringArray::from(items)) as ArrayRef,
            }
        }
        RuntimeScalarTypeV1::Decimal128 { precision, scale } => {
            let items = values
                .iter()
                .map(|value| match value {
                    RuntimeScalarValue::Decimal128 {
                        unscaled,
                        scale: actual,
                    } if *actual == scale => Ok(Some(*unscaled)),
                    RuntimeScalarValue::Null(actual)
                        if *actual == data_type && field.is_nullable() =>
                    {
                        Ok(None)
                    }
                    _ => Err("typed projection scalar mismatch".to_owned()),
                })
                .collect::<Result<Vec<_>, String>>()?;
            Arc::new(
                Decimal128Array::from(items)
                    .with_precision_and_scale(precision, scale)
                    .map_err(|error| error.to_string())?,
            ) as ArrayRef
        }
    })
}

#[derive(Clone, Debug)]
pub(crate) enum NodeOp {
    Scan(SourceId),
    Values {
        rows: Vec<Vec<TypedExprProgramV1>>,
    },
    Project {
        input: String,
        columns: Vec<usize>,
    },
    TypedFilter {
        input: String,
        program: TypedExprProgramV1,
        bindings: Vec<(String, usize)>,
    },
    TypedProject {
        input: String,
        programs: Vec<TypedExprProgramV1>,
        bindings: Vec<(String, usize)>,
    },
    DataFusionFilter {
        input: String,
        filter: Arc<super::datafusion_scalar_expr::CompiledStatelessFilter>,
    },
    DataFusionProject {
        input: String,
        projection: Arc<super::datafusion_scalar_expr::CompiledStatelessProjection>,
    },
    Join {
        left: String,
        right: String,
        join_kind: velorix_core::view_plan::generic_dag::GenericDagJoinKindV1,
        left_keys: Vec<usize>,
        right_keys: Vec<usize>,
        left_schema: SchemaRef,
        right_schema: SchemaRef,
        filter: Option<Arc<super::datafusion_scalar_expr::CompiledStatelessFilter>>,
    },
    UnionAll {
        left: String,
        right: String,
    },
    GlobalCount {
        input: String,
        count_column: Option<usize>,
    },
    GroupAggregate {
        input: String,
        group_ordinals: Vec<usize>,
        group_programs: Vec<TypedExprProgramV1>,
        aggregates: Vec<velorix_core::view_plan::generic_dag::GenericDagAggregateV1>,
        outputs: Vec<velorix_core::view_plan::generic_dag::GenericDagAggregateOutputV1>,
        bindings: Vec<(String, usize)>,
    },
    AnalyticWindow {
        input: String,
        windows: Vec<velorix_core::view_plan::generic_dag::GenericDagWindowExprV1>,
        input_schema: SchemaRef,
    },
    EventTimeWindowAssign {
        input: String,
        time_ordinal: usize,
        kind: velorix_core::view_plan::generic_dag::GenericDagWindowKindV1,
    },
    WatermarkGate {
        input: String,
        window_end_ordinal: usize,
        watermark_sources: Vec<String>,
        lateness_allowance_ns: i64,
        correction_horizon_ns: Option<i64>,
    },
}

impl NodeOp {
    fn inputs(&self) -> Vec<&str> {
        match self {
            Self::Scan(_) | Self::Values { .. } => Vec::new(),
            Self::Project { input, .. }
            | Self::TypedFilter { input, .. }
            | Self::TypedProject { input, .. }
            | Self::DataFusionFilter { input, .. }
            | Self::DataFusionProject { input, .. }
            | Self::GroupAggregate { input, .. }
            | Self::AnalyticWindow { input, .. }
            | Self::EventTimeWindowAssign { input, .. }
            | Self::WatermarkGate { input, .. }
            | Self::GlobalCount { input, .. } => vec![input],
            Self::UnionAll { left, right } | Self::Join { left, right, .. } => vec![left, right],
        }
    }
}

#[derive(Clone, Debug)]
pub(crate) struct Node {
    pub id: String,
    pub schema: SchemaRef,
    pub op: NodeOp,
}

/// A stateless schedule for one change set. `max_nodes` must come from the
/// enclosing runtime's established resource policy, not SQL text or this module.
pub(crate) struct ArrowSchedule {
    nodes: BTreeMap<String, Node>,
    order: Vec<String>,
    sources: BTreeMap<SourceId, SchemaRef>,
    append_only_sources: BTreeSet<SourceId>,
    output: String,
}

pub(super) fn terminal_timestamp_units(
    plan: &velorix_core::view_plan::generic_dag::GenericDagPlanV1,
) -> Result<(&str, BTreeMap<usize, TimeUnit>), String> {
    use velorix_core::view_plan::generic_dag::GenericDagNodeKindV1;

    // Only the terminal projection can retain a coarser physical unit.
    // Interior consumers still require checked nanosecond scalars.
    let terminal = plan
        .nodes
        .iter()
        .find(|node| node.node_id == plan.output_node_id)
        .ok_or("missing DAG output")?;
    let projection_id = match &terminal.kind {
        GenericDagNodeKindV1::Output { input } => input,
        _ => &terminal.node_id,
    };
    let mut output_units = BTreeMap::new();
    if let Some(GenericDagNodeKindV1::Project { expressions, .. }) = plan
        .nodes
        .iter()
        .find(|node| &node.node_id == projection_id)
        .map(|node| &node.kind)
    {
        for (index, expression) in expressions.iter().enumerate() {
            if expression.program.root.result_type == RuntimeScalarTypeV1::TimestampNanosecond {
                if let Some(timestamp) = TimestampProjection::compile(&expression.program)
                    .map_err(|error| error.to_string())?
                {
                    output_units.insert(index, timestamp.unit());
                }
            }
        }
    }
    Ok((projection_id, output_units))
}

impl ArrowSchedule {
    /// Verify the complete Core logical identity against the runtime's actual bindings.
    pub(crate) fn from_attested_logical_plan(
        logical: &velorix_core::view_plan::VelorixLogicalViewPlanV1,
        catalogs: &[VelorixRelationCatalogV1],
        output_schema: &velorix_core::view_contract::RelationSchema,
        limits: super::RuntimeResourceLimits,
    ) -> Result<Self, String> {
        use velorix_core::view_plan::{
            generic_dag::validate_native_dag_runtime_binding, VelorixLogicalViewExecutionV1,
        };
        validate_native_dag_runtime_binding(logical, catalogs, output_schema)
            .map_err(|error| error.to_string())?;
        let VelorixLogicalViewExecutionV1::NativeDag { plan, .. } = &logical.execution else {
            return Err("expected native DAG execution".into());
        };
        Self::from_core_plan(plan, &logical.view_sql, catalogs, output_schema, limits)
    }

    /// Construct only after the Core planner has revalidated the original SQL and roots.
    /// This private constructor does not attest a checkpoint codec or enable dispatch.
    pub(crate) fn from_core_plan(
        plan: &velorix_core::view_plan::generic_dag::GenericDagPlanV1,
        original_sql: &str,
        catalogs: &[VelorixRelationCatalogV1],
        output_schema: &velorix_core::view_contract::RelationSchema,
        limits: super::RuntimeResourceLimits,
    ) -> Result<Self, String> {
        use arrow::datatypes::{Field, Schema};
        use velorix_core::relation::ArrowPhysicalTypeV1;
        use velorix_core::view_contract::SqlDataType;
        use velorix_core::view_plan::generic_dag::{
            validate_generic_dag_binding, GenericDagAggregateOutputV1, GenericDagAggregateV1,
            GenericDagExprV1, GenericDagNodeKindV1,
        };
        // This is also the authoritative LeftInMark type/layout guard:
        // Core runs supports_left_in_mark_keys and validate_left_in_mark_output
        // before we erase GenericDagFieldV1 identities into Arrow fields.
        validate_generic_dag_binding(plan, original_sql, catalogs, output_schema)
            .map_err(|error| error.to_string())?;
        let max_nodes = limits.max_expansion_rows;
        let bindings =
            |input: &str, exprs: &[&GenericDagExprV1]| -> Result<Vec<(String, usize)>, String> {
                let mut result = BTreeMap::<String, usize>::new();
                for expr in exprs {
                    for binding in &expr.bindings {
                        if binding.field.node_id != input {
                            return Err("expression input binding mismatch".into());
                        }
                        let ordinal = usize::try_from(binding.field.ordinal)
                            .map_err(|error| error.to_string())?;
                        if result
                            .insert(binding.column_id.clone(), ordinal)
                            .is_some_and(|old| old != ordinal)
                        {
                            return Err("conflicting expression field binding".into());
                        }
                    }
                }
                Ok(result.into_iter().collect())
            };
        let (projection_id, output_units) = terminal_timestamp_units(plan)?;
        let mut nodes: Vec<Node> = Vec::with_capacity(plan.nodes.len());
        for node in &plan.nodes {
            let fields = node
                .fields
                .iter()
                .enumerate()
                .map(|(index, field)| {
                    let mut data_type = match (&field.data_type, field.physical_arrow_type.as_ref())
                    {
                        (SqlDataType::Struct { fields }, None)
                            if matches!(node.kind, GenericDagNodeKindV1::Scan { .. }) =>
                        {
                            inactive_struct_type(fields)?
                        }
                        (SqlDataType::Struct { .. }, _)
                        | (_, Some(ArrowPhysicalTypeV1::Struct { .. })) => {
                            return Err("struct is only allowed on an attested scan".into())
                        }
                        (_, Some(ArrowPhysicalTypeV1::LargeUtf8)) => DataType::LargeUtf8,
                        (_, Some(ArrowPhysicalTypeV1::Utf8View)) => DataType::Utf8View,
                        _ => super::output::arrow_data_type(&field.data_type)
                            .map_err(|error| error.to_string())?,
                    };
                    if node.node_id == projection_id || node.node_id == plan.output_node_id {
                        if let (DataType::Timestamp(unit, None), Some(&native)) =
                            (&mut data_type, output_units.get(&index))
                        {
                            *unit = native;
                        }
                    }
                    Ok::<_, String>(Field::new(&field.name, data_type, field.nullable))
                })
                .collect::<Result<Vec<_>, _>>()?;
            let schema = Arc::new(Schema::new(fields));
            let op = match &node.kind {
                GenericDagNodeKindV1::Values { rows } => {
                    if rows.len() > max_nodes
                        || rows
                            .iter()
                            .try_fold(0usize, |n, row| n.checked_add(row.len()))
                            .is_none()
                    {
                        return Err("values row or cell limit".into());
                    }
                    NodeOp::Values { rows: rows.clone() }
                }
                GenericDagNodeKindV1::Scan {
                    relation,
                    source_column_ids,
                } => {
                    let roots: Vec<_> = catalogs
                        .iter()
                        .filter(|catalog| {
                            catalog.relation_schema.relation_id == relation.relation_id
                                && catalog.relation_schema.relation_version
                                    == relation.relation_version
                                && catalog.schema_fingerprint.to_string()
                                    == relation.schema_fingerprint
                        })
                        .collect();
                    let [catalog] = roots.as_slice() else {
                        return Err("scan root catalog mismatch".into());
                    };
                    let input = velorix_core::view_contract::catalog_input_relation_schema(catalog)
                        .map_err(|error| error.to_string())?;
                    let visible: Vec<_> = catalog
                        .relation_schema
                        .columns
                        .iter()
                        .enumerate()
                        .filter(|(_, column)| {
                            column.column_id != catalog.relation_schema.weight_column_id
                        })
                        .collect();
                    if visible.len() != source_column_ids.len()
                        || visible.len() != node.fields.len()
                        || visible.len() != input.columns.len()
                        || visible
                            .iter()
                            .zip(source_column_ids)
                            .any(|((_, column), id)| &column.column_id != id)
                        || input
                            .columns
                            .iter()
                            .zip(&node.fields)
                            .any(|(column, field)| {
                                column.name != field.name
                                    || column.data_type != field.data_type
                                    || column.nullable != field.nullable
                            })
                    {
                        return Err("scan source-column binding mismatch".into());
                    }
                    let physical = velorix_core::relation::datafusion_schema_from_catalog(catalog)
                        .map_err(|error| error.to_string())?;
                    let indices: Vec<_> = visible.iter().map(|(index, _)| *index).collect();
                    let visible_schema = physical
                        .project(&indices)
                        .map_err(|error| error.to_string())?;
                    if visible_schema
                        .fields()
                        .iter()
                        .zip(schema.fields())
                        .any(|(a, b)| {
                            // Only the bounded source dictionary decoder changes layout.
                            (a.data_type() != b.data_type()
                                && !matches!(
                                    (a.data_type(), b.data_type()),
                                    (DataType::Dictionary(key, value), DataType::Utf8)
                                        if key.is_integer() && **value == DataType::Utf8
                                ))
                                || a.is_nullable() != b.is_nullable()
                        })
                    {
                        return Err("scan physical Arrow layout mismatch".into());
                    }
                    NodeOp::Scan(SourceId {
                        relation_id: relation.relation_id.clone(),
                        relation_version: relation.relation_version.clone(),
                        schema_fingerprint: relation.schema_fingerprint.clone(),
                    })
                }
                GenericDagNodeKindV1::Filter { input, predicate } => NodeOp::TypedFilter {
                    input: input.clone(),
                    program: predicate.program.clone(),
                    bindings: bindings(input, &[predicate])?,
                },
                GenericDagNodeKindV1::Project { input, expressions } => NodeOp::TypedProject {
                    input: input.clone(),
                    programs: expressions
                        .iter()
                        .map(|expr| expr.program.clone())
                        .collect(),
                    bindings: bindings(input, &expressions.iter().collect::<Vec<_>>())?,
                },
                GenericDagNodeKindV1::DataFusionFilter {
                    input,
                    backend_id,
                    predicate_sql,
                } => {
                    use super::datafusion_scalar_expr::{
                        CompiledStatelessFilter, DataFusionStatelessRuntime, StatelessExprPolicy,
                        DATAFUSION_SCALAR_BACKEND_ID,
                    };
                    if backend_id != DATAFUSION_SCALAR_BACKEND_ID {
                        return Err(format!(
                            "DataFusion filter backend mismatch: expected {DATAFUSION_SCALAR_BACKEND_ID}, got {backend_id}"
                        ));
                    }
                    let input_schema = Arc::clone(
                        &nodes
                            .iter()
                            .find(|n| n.id == *input)
                            .ok_or("missing DataFusion filter input")?
                            .schema,
                    );
                    let policy = StatelessExprPolicy::default();
                    let filter = DataFusionStatelessRuntime::compile_sync(async {
                        CompiledStatelessFilter::compile_async(input_schema, predicate_sql, policy)
                            .await
                            .map_err(|e| {
                                velorix_core::standing_program::StandingProgramRuntimeError::ExternalRuntime {
                                    reason: e.to_string(),
                                }
                            })
                    })
                    .map_err(|e| e.to_string())?;
                    NodeOp::DataFusionFilter {
                        input: input.clone(),
                        filter: Arc::new(filter),
                    }
                }
                GenericDagNodeKindV1::DataFusionProject {
                    input,
                    backend_id,
                    projection_sql,
                } => {
                    use super::datafusion_scalar_expr::{
                        CompiledStatelessProjection, DataFusionStatelessRuntime,
                        StatelessExprPolicy, DATAFUSION_SCALAR_BACKEND_ID,
                    };
                    if backend_id != DATAFUSION_SCALAR_BACKEND_ID {
                        return Err(format!(
                            "DataFusion projection backend mismatch: expected {DATAFUSION_SCALAR_BACKEND_ID}, got {backend_id}"
                        ));
                    }
                    let input_schema = Arc::clone(
                        &nodes
                            .iter()
                            .find(|n| n.id == *input)
                            .ok_or("missing DataFusion projection input")?
                            .schema,
                    );
                    let list_input = input_schema
                        .fields()
                        .iter()
                        .any(|field| matches!(field.data_type(), DataType::List(_)));
                    if list_input
                        || input_schema
                            .fields()
                            .iter()
                            .any(|field| matches!(field.data_type(), DataType::FixedSizeBinary(_)))
                    {
                        let [catalog] = catalogs else {
                            return Err("array scan requires a single input catalog".into());
                        };
                        if super::datafusion_scalar_expr::bound_list_projection_sql(
                            original_sql,
                            catalog,
                        )
                        .as_deref()
                            != Some(projection_sql.as_str())
                        {
                            return Err("array projection differs from its SQL binding".into());
                        }
                    }
                    let source_free = plan.input_relations.is_empty();
                    let mut policy = StatelessExprPolicy::default();
                    if source_free {
                        // The DAG charges logical cells after evaluation. Also cap retained
                        // Arrow output as columns are produced, without raising the DF cap.
                        policy.max_output_bytes =
                            policy.max_output_bytes.min(limits.max_expansion_bytes);
                    }
                    let mut projection = DataFusionStatelessRuntime::compile_sync(async {
                        if source_free {
                            CompiledStatelessProjection::compile_source_free_async(
                                input_schema, projection_sql, policy,
                            ).await
                        } else if list_input {
                            CompiledStatelessProjection::compile_list_async(
                                input_schema, projection_sql, policy,
                            ).await
                        } else {
                            CompiledStatelessProjection::compile_async(
                                input_schema, projection_sql, policy,
                            ).await
                        }
                        .map_err(|e| {
                            velorix_core::standing_program::StandingProgramRuntimeError::ExternalRuntime {
                                reason: e.to_string(),
                            }
                        })
                    })
                    .map_err(|e| e.to_string())?;
                    if projection.expands_rows() {
                        projection
                            .limit_expansion(limits.max_expansion_rows, limits.max_expansion_bytes);
                    }
                    NodeOp::DataFusionProject {
                        input: input.clone(),
                        projection: Arc::new(projection),
                    }
                }
                GenericDagNodeKindV1::Join {
                    left,
                    right,
                    join_kind,
                    left_keys,
                    right_keys,
                    filter_sql,
                    filter_backend_id,
                } => {
                    let left_schema = nodes
                        .iter()
                        .find(|n| n.id == *left)
                        .ok_or_else(|| format!("missing join left node `{left}`"))?
                        .schema
                        .clone();
                    let right_schema = nodes
                        .iter()
                        .find(|n| n.id == *right)
                        .ok_or_else(|| format!("missing join right node `{right}`"))?
                        .schema
                        .clone();
                    let filter = match (filter_sql.as_deref(), filter_backend_id.as_deref()) {
                        (None, None) => None,
                        (Some(sql), Some(backend_id)) => {
                            use super::datafusion_scalar_expr::{
                                CompiledStatelessFilter, DataFusionStatelessRuntime,
                                StatelessExprPolicy, DATAFUSION_SCALAR_BACKEND_ID,
                            };
                            if backend_id != DATAFUSION_SCALAR_BACKEND_ID {
                                return Err(format!(
                                    "DataFusion join filter backend mismatch: expected {DATAFUSION_SCALAR_BACKEND_ID}, got {backend_id}"
                                ));
                            }
                            let combined_fields: Vec<Field> = left_schema
                                .fields()
                                .iter()
                                .chain(right_schema.fields().iter())
                                .map(|f| f.as_ref().clone())
                                .collect();
                            let combined_schema = Arc::new(Schema::new(combined_fields));
                            let policy = StatelessExprPolicy::default();
                            let compiled = DataFusionStatelessRuntime::compile_sync(async {
                                CompiledStatelessFilter::compile_async(combined_schema, sql, policy)
                                    .await
                                    .map_err(|e| {
                                        velorix_core::standing_program::StandingProgramRuntimeError::ExternalRuntime {
                                            reason: e.to_string(),
                                        }
                                    })
                            })
                            .map_err(|e| e.to_string())?;
                            Some(Arc::new(compiled))
                        }
                        _ => {
                            return Err(
                                "join filter_sql and filter_backend_id must both be set or unset"
                                    .into(),
                            );
                        }
                    };
                    NodeOp::Join {
                        left: left.clone(),
                        right: right.clone(),
                        join_kind: *join_kind,
                        left_keys: left_keys.clone(),
                        right_keys: right_keys.clone(),
                        left_schema,
                        right_schema,
                        filter,
                    }
                }
                GenericDagNodeKindV1::UnionAll { inputs } => {
                    let [left, right] = inputs.as_slice() else {
                        return Err("UNION ALL must have two inputs".into());
                    };
                    NodeOp::UnionAll {
                        left: left.clone(),
                        right: right.clone(),
                    }
                }
                GenericDagNodeKindV1::Aggregate {
                    input,
                    group_keys,
                    aggregates,
                    output,
                } if group_keys.is_empty()
                    && matches!(
                        aggregates.as_slice(),
                        [GenericDagAggregateV1::Count {
                            input: None,
                            distinct: false,
                        }]
                    )
                    && matches!(
                        output.as_slice(),
                        [GenericDagAggregateOutputV1::Aggregate { index: 0 }]
                    ) =>
                {
                    NodeOp::GlobalCount {
                        input: input.clone(),
                        count_column: None,
                    }
                }
                GenericDagNodeKindV1::Aggregate {
                    input,
                    group_keys,
                    aggregates,
                    output,
                } => {
                    let mut exprs = group_keys.iter().collect::<Vec<_>>();
                    for aggregate in aggregates {
                        match aggregate {
                            GenericDagAggregateV1::Count {
                                input: None,
                                distinct: false,
                            } => {}
                            GenericDagAggregateV1::Count {
                                input: None,
                                distinct: true,
                            } => {
                                return Err("COUNT(DISTINCT *) is invalid".into());
                            }
                            GenericDagAggregateV1::Count {
                                input: Some(expr), ..
                            } => exprs.push(expr),
                            GenericDagAggregateV1::Median { input: expr } => {
                                if !matches!(
                                    expr.program.root.result_type,
                                    RuntimeScalarTypeV1::Float32 | RuntimeScalarTypeV1::Float64
                                ) {
                                    return Err("MEDIAN requires Float32 or Float64 input".into());
                                }
                                exprs.push(expr);
                            }
                            GenericDagAggregateV1::PercentileCont {
                                input: expr,
                                percentile_bits,
                                ..
                            } => {
                                let p = f64::from_bits(*percentile_bits);
                                if !super::exact_percentile::numeric_type(
                                    expr.program.root.result_type,
                                ) || !p.is_finite()
                                    || !(0.0..=1.0).contains(&p)
                                {
                                    return Err(
                                        "invalid continuous percentile type or parameter".into()
                                    );
                                }
                                exprs.push(expr);
                            }
                            GenericDagAggregateV1::Sum { input: expr, .. }
                            | GenericDagAggregateV1::Avg { input: expr, .. }
                            | GenericDagAggregateV1::VarPop { input: expr, .. }
                            | GenericDagAggregateV1::VarSamp { input: expr, .. }
                            | GenericDagAggregateV1::StddevPop { input: expr, .. }
                            | GenericDagAggregateV1::StddevSamp { input: expr, .. } => {
                                if !matches!(
                                    expr.program.root.result_type,
                                    RuntimeScalarTypeV1::Int8
                                        | RuntimeScalarTypeV1::Int16
                                        | RuntimeScalarTypeV1::Int32
                                        | RuntimeScalarTypeV1::Int64
                                        | RuntimeScalarTypeV1::UInt8
                                        | RuntimeScalarTypeV1::UInt16
                                        | RuntimeScalarTypeV1::UInt32
                                        | RuntimeScalarTypeV1::UInt64
                                        | RuntimeScalarTypeV1::Float32
                                        | RuntimeScalarTypeV1::Float64
                                        | RuntimeScalarTypeV1::Decimal128 { .. }
                                ) {
                                    return Err("unsupported numeric aggregate input type".into());
                                }
                                exprs.push(expr);
                            }
                            GenericDagAggregateV1::BoolAnd { input: expr, .. }
                            | GenericDagAggregateV1::BoolOr { input: expr, .. } => {
                                if expr.program.root.result_type != RuntimeScalarTypeV1::Boolean {
                                    return Err("BOOL_AND/BOOL_OR require Boolean input".into());
                                }
                                exprs.push(expr);
                            }
                            GenericDagAggregateV1::BitAnd { input: expr, .. }
                            | GenericDagAggregateV1::BitOr { input: expr, .. }
                            | GenericDagAggregateV1::BitXor { input: expr, .. } => {
                                if !matches!(
                                    expr.program.root.result_type,
                                    RuntimeScalarTypeV1::Int8
                                        | RuntimeScalarTypeV1::Int16
                                        | RuntimeScalarTypeV1::Int32
                                        | RuntimeScalarTypeV1::Int64
                                        | RuntimeScalarTypeV1::UInt8
                                        | RuntimeScalarTypeV1::UInt16
                                        | RuntimeScalarTypeV1::UInt32
                                        | RuntimeScalarTypeV1::UInt64
                                ) {
                                    return Err(
                                        "BIT_AND/BIT_OR/BIT_XOR require integer input".into()
                                    );
                                }
                                exprs.push(expr);
                            }
                            GenericDagAggregateV1::StringAgg { input: expr, .. } => {
                                if expr.program.root.result_type != RuntimeScalarTypeV1::Utf8 {
                                    return Err("STRING_AGG requires Utf8 input".into());
                                }
                                exprs.push(expr);
                            }
                            GenericDagAggregateV1::Min { input: expr, .. }
                            | GenericDagAggregateV1::Max { input: expr, .. }
                            | GenericDagAggregateV1::AnyValue { input: expr } => {
                                exprs.push(expr);
                            }
                        }
                    }
                    let mut group_ordinals = Vec::new();
                    for key in group_keys {
                        let [binding] = key.bindings.as_slice() else {
                            return Err("invalid group key binding".into());
                        };
                        if binding.field.node_id != *input {
                            return Err("invalid group input".into());
                        }
                        group_ordinals.push(
                            usize::try_from(binding.field.ordinal).map_err(|e| e.to_string())?,
                        );
                    }
                    NodeOp::GroupAggregate {
                        input: input.clone(),
                        group_ordinals,
                        group_programs: group_keys.iter().map(|key| key.program.clone()).collect(),
                        aggregates: aggregates.clone(),
                        outputs: output.clone(),
                        bindings: bindings(input, &exprs)?,
                    }
                }
                GenericDagNodeKindV1::AnalyticWindow { input, windows } => {
                    let input_schema = nodes
                        .iter()
                        .find(|n| n.id == *input)
                        .ok_or("missing analytic window input")?
                        .schema
                        .clone();
                    NodeOp::AnalyticWindow {
                        input: input.clone(),
                        windows: windows.clone(),
                        input_schema,
                    }
                }
                GenericDagNodeKindV1::EventTimeWindowAssign {
                    input,
                    time_ordinal,
                    window_kind: kind,
                    ..
                } => NodeOp::EventTimeWindowAssign {
                    input: input.clone(),
                    time_ordinal: *time_ordinal,
                    kind: *kind,
                },
                GenericDagNodeKindV1::WatermarkGate {
                    input,
                    window_end_ordinal,
                    watermark_sources,
                    lateness_allowance_ns,
                    correction_horizon_ns,
                    ..
                } => NodeOp::WatermarkGate {
                    input: input.clone(),
                    window_end_ordinal: *window_end_ordinal,
                    watermark_sources: watermark_sources.clone(),
                    lateness_allowance_ns: *lateness_allowance_ns,
                    correction_horizon_ns: *correction_horizon_ns,
                },
                GenericDagNodeKindV1::Output { input } => NodeOp::Project {
                    input: input.clone(),
                    columns: (0..node.fields.len()).collect(),
                },
            };
            nodes.push(Node {
                id: node.node_id.clone(),
                schema,
                op,
            });
        }
        let mut schedule = Self::new(nodes, plan.output_node_id.clone(), max_nodes)?;
        // Probe the physical keys even for an empty state. This same binding is
        // used by capability checks, runtime creation and checkpoint restore.
        let schema = &schedule.nodes[&schedule.output].schema;
        for key in &plan.output_order {
            let mut fields = schema.fields().iter().filter(|f| f.name() == &key.column);
            let field = fields
                .next()
                .ok_or_else(|| format!("missing DAG ORDER BY column: {}", key.column))?;
            if fields.next().is_some() || storage_scalar_type(field.data_type()).is_err() {
                return Err(format!("invalid DAG ORDER BY column: {}", key.column));
            }
        }
        schedule.append_only_sources = catalogs
            .iter()
            .filter(|catalog| {
                let ops = &catalog.relation_schema.allowed_operations;
                !ops.is_empty()
                    && ops
                        .iter()
                        .all(|op| matches!(op, velorix_core::relation::RelationOperationV1::Insert))
            })
            .map(|catalog| SourceId {
                relation_id: catalog.relation_schema.relation_id.clone(),
                relation_version: catalog.relation_schema.relation_version.clone(),
                schema_fingerprint: catalog.schema_fingerprint.as_str().to_string(),
            })
            .collect();
        Ok(schedule)
    }

    pub(crate) fn new(nodes: Vec<Node>, output: String, max_nodes: usize) -> Result<Self, String> {
        if nodes.is_empty() || nodes.len() > max_nodes || output.is_empty() {
            return Err("invalid graph size or output".into());
        }
        let mut by_id = BTreeMap::new();
        let mut sources = BTreeMap::<SourceId, SchemaRef>::new();
        for node in nodes {
            if node.id.is_empty() {
                return Err("empty node id".into());
            }
            if let NodeOp::Scan(source) = &node.op {
                if source.relation_id.is_empty()
                    || source.relation_version.is_empty()
                    || source.schema_fingerprint.is_empty()
                {
                    return Err("invalid source identity".into());
                }
                if let Some(schema) = sources.get(source) {
                    if schema.as_ref() != node.schema.as_ref() {
                        return Err("conflicting scan schemas".into());
                    }
                } else {
                    sources.insert(source.clone(), Arc::clone(&node.schema));
                }
            }
            if by_id.insert(node.id.clone(), node).is_some() {
                return Err("duplicate node id".into());
            }
        }
        if !by_id.contains_key(&output) {
            return Err("missing output".into());
        }
        let mut reachable = BTreeSet::new();
        let mut pending = vec![output.clone()];
        while let Some(id) = pending.pop() {
            if !reachable.insert(id.clone()) {
                continue;
            }
            let node = by_id.get(&id).ok_or("missing input node")?;
            pending.extend(node.op.inputs().into_iter().map(str::to_owned));
        }
        if reachable.len() != by_id.len() {
            return Err("unreachable node".into());
        }
        // Binary bytes have exact bag identity, not a typed scalar, ordering
        // or aggregate contract. Reject consumers we cannot restore, even
        // when admission sees an empty input.
        for node in by_id.values() {
            if node.op.inputs().iter().any(|id| {
                by_id[*id]
                    .schema
                    .fields()
                    .iter()
                    .any(|f| is_binary(f.data_type()))
            }) && !matches!(
                node.op,
                NodeOp::Project { .. }
                    | NodeOp::DataFusionProject { .. }
                    | NodeOp::DataFusionFilter { .. }
                    | NodeOp::UnionAll { .. }
            ) {
                return Err("binary input requires a stateless Arrow projection or filter".into());
            }
        }
        // Output lowers to an identity Project. Since every node is reachable,
        // a direct Scan -> DataFusionProject -> Output chain also proves there
        // are no other consumers of a list-valued scan, even on empty input.
        for node in by_id.values() {
            let mut has_list = false;
            let mut has_struct = false;
            for field in node.schema.fields() {
                match field.data_type() {
                    DataType::Struct(fields) => {
                        validate_struct_fields(fields)?;
                        has_struct = true;
                    }
                    DataType::List(_) => {
                        validate_list_type(field.data_type())?;
                        has_list = true;
                    }
                    DataType::LargeList(_)
                    | DataType::FixedSizeList(_, _)
                    | DataType::ListView(_)
                    | DataType::LargeListView(_) => {
                        return Err("unsupported DAG list encoding".into());
                    }
                    _ => {}
                }
            }
            if has_struct && (!has_list || !matches!(node.op, NodeOp::Scan(_))) {
                return Err("inactive struct requires a list-bearing scan".into());
            }
            if !has_list {
                continue;
            }
            let NodeOp::Project { input, columns } = &by_id[&output].op else {
                return Err("list requires terminal DataFusion projection".into());
            };
            let projection = &by_id[input];
            let NodeOp::DataFusionProject {
                input: source,
                projection: compiled,
            } = &projection.op
            else {
                return Err("list requires terminal DataFusion projection".into());
            };
            if !columns
                .iter()
                .copied()
                .eq(0..projection.schema.fields().len())
            {
                return Err("list requires identity output".into());
            }
            if matches!(node.op, NodeOp::Scan(_)) {
                if source != &node.id
                    || compiled.input_schema().fields() != node.schema.fields()
                    || projection
                        .schema
                        .fields()
                        .iter()
                        .any(|field| scalar_type(field.data_type()).is_err())
                {
                    return Err("list scan requires direct scalar DataFusion projection".into());
                }
            } else if node.id != output && &node.id != input {
                return Err("list requires terminal DataFusion projection".into());
            }
        }
        let mut remaining: BTreeSet<String> = by_id.keys().cloned().collect();
        let mut finished = BTreeSet::<String>::new();
        let mut order = Vec::with_capacity(by_id.len());
        while !remaining.is_empty() {
            let ready = remaining
                .iter()
                .find(|id| {
                    by_id[*id]
                        .op
                        .inputs()
                        .iter()
                        .all(|input| finished.contains(*input))
                })
                .cloned()
                .ok_or("cyclic graph")?;
            let node = &by_id[&ready];
            match &node.op {
                NodeOp::Scan(_) => {}
                NodeOp::Values { rows } => {
                    for row in rows {
                        if row.len() != node.schema.fields().len() {
                            return Err("values row width mismatch".into());
                        }
                        validate_expression_bindings(
                            &arrow::datatypes::Schema::empty(),
                            &row.iter().collect::<Vec<_>>(),
                            &[],
                        )?;
                        for (program, field) in row.iter().zip(node.schema.fields()) {
                            if scalar_type(field.data_type())? != program.root.result_type
                                || (!field.is_nullable() && program.root.nullable)
                            {
                                return Err("values output binding mismatch".into());
                            }
                        }
                    }
                }
                NodeOp::Project { input, columns } => {
                    let schema = &by_id[input].schema;
                    if columns.iter().any(|index| *index >= schema.fields().len()) {
                        return Err("projection column outside input schema".into());
                    }
                    let projected = schema.project(columns).map_err(|error| error.to_string())?;
                    if &projected != node.schema.as_ref() {
                        return Err("projection schema mismatch".into());
                    }
                }
                NodeOp::TypedFilter {
                    input,
                    program,
                    bindings,
                } => {
                    let schema = &by_id[input].schema;
                    if schema.as_ref() != node.schema.as_ref()
                        || program.root.result_type != RuntimeScalarTypeV1::Boolean
                    {
                        return Err("typed filter schema mismatch".into());
                    }
                    validate_expression_bindings(schema, &[program], bindings)?;
                }
                NodeOp::TypedProject {
                    input,
                    programs,
                    bindings,
                } => {
                    let schema = &by_id[input].schema;
                    if programs.is_empty() || programs.len() != node.schema.fields().len() {
                        return Err("typed projection width mismatch".into());
                    }
                    validate_expression_bindings(
                        schema,
                        &programs.iter().collect::<Vec<_>>(),
                        bindings,
                    )?;
                    for (program, field) in programs.iter().zip(node.schema.fields()) {
                        let matches = if let Some(unit) = coarse_timestamp(field.data_type()) {
                            TimestampProjection::compile(program)
                                .map_err(|error| error.to_string())?
                                .is_some_and(|timestamp| timestamp.unit() == unit)
                        } else {
                            scalar_type(field.data_type())? == program.root.result_type
                        };
                        if !matches || (!field.is_nullable() && program.root.nullable) {
                            return Err("typed projection output binding mismatch".into());
                        }
                    }
                }
                NodeOp::DataFusionFilter { input, .. } => {
                    let schema = &by_id[input].schema;
                    if schema.as_ref() != node.schema.as_ref() {
                        return Err("DataFusion filter schema mismatch".into());
                    }
                }
                NodeOp::DataFusionProject { projection, .. } => {
                    if projection.output_schema().as_ref() != node.schema.as_ref() {
                        return Err("DataFusion projection output schema mismatch".into());
                    }
                }
                NodeOp::AnalyticWindow {
                    input,
                    windows,
                    input_schema,
                } => {
                    let actual_in = &by_id[input].schema;
                    if actual_in.as_ref() != input_schema.as_ref()
                        || windows.is_empty()
                        || node.schema.fields().len() != input_schema.fields().len() + windows.len()
                    {
                        return Err("analytic window schema mismatch".into());
                    }
                }
                NodeOp::EventTimeWindowAssign {
                    input,
                    time_ordinal,
                    ..
                } => {
                    let actual_in = &by_id[input].schema;
                    if *time_ordinal >= actual_in.fields().len()
                        || node.schema.fields().len() != actual_in.fields().len() + 2
                    {
                        return Err("event-time window assign schema mismatch".into());
                    }
                }
                NodeOp::WatermarkGate {
                    input,
                    window_end_ordinal,
                    watermark_sources,
                    ..
                } => {
                    let actual_in = &by_id[input].schema;
                    if *window_end_ordinal >= actual_in.fields().len()
                        || watermark_sources.is_empty()
                        || node.schema.as_ref() != actual_in.as_ref()
                    {
                        return Err("watermark gate schema mismatch".into());
                    }
                }
                NodeOp::Join {
                    left_keys,
                    right_keys,
                    left_schema,
                    right_schema,
                    join_kind,
                    filter,
                    ..
                } => {
                    use velorix_core::view_plan::generic_dag::GenericDagJoinKindV1;
                    if left_keys.is_empty() || left_keys.len() != right_keys.len() {
                        return Err("join keys must be non-empty and equal length".into());
                    }
                    if *join_kind == GenericDagJoinKindV1::LeftInMark {
                        if left_keys.len() != 1 || filter.is_some() {
                            return Err("LeftInMark requires one key and no residual filter".into());
                        }
                        if !node.schema.fields().starts_with(left_schema.fields()) {
                            return Err("LeftInMark must preserve the left fields".into());
                        }
                    }
                    for (&lk, &rk) in left_keys.iter().zip(right_keys) {
                        let lf = left_schema
                            .fields()
                            .get(lk)
                            .ok_or("left join key out of bounds")?;
                        let rf = right_schema
                            .fields()
                            .get(rk)
                            .ok_or("right join key out of bounds")?;
                        if lf.data_type() != rf.data_type() {
                            return Err("join key Arrow types must match".into());
                        }
                    }
                    let expected_fields: Vec<(&DataType, bool)> = match join_kind {
                        GenericDagJoinKindV1::Inner => left_schema
                            .fields()
                            .iter()
                            .chain(right_schema.fields().iter())
                            .map(|f| (f.data_type(), f.is_nullable()))
                            .collect(),
                        GenericDagJoinKindV1::Left => left_schema
                            .fields()
                            .iter()
                            .map(|f| (f.data_type(), f.is_nullable()))
                            .chain(right_schema.fields().iter().map(|f| (f.data_type(), true)))
                            .collect(),
                        GenericDagJoinKindV1::Right => left_schema
                            .fields()
                            .iter()
                            .map(|f| (f.data_type(), true))
                            .chain(
                                right_schema
                                    .fields()
                                    .iter()
                                    .map(|f| (f.data_type(), f.is_nullable())),
                            )
                            .collect(),
                        GenericDagJoinKindV1::Full => left_schema
                            .fields()
                            .iter()
                            .chain(right_schema.fields().iter())
                            .map(|f| (f.data_type(), true))
                            .collect(),
                        GenericDagJoinKindV1::LeftSemi | GenericDagJoinKindV1::LeftAnti => {
                            left_schema
                                .fields()
                                .iter()
                                .map(|f| (f.data_type(), f.is_nullable()))
                                .collect()
                        }
                        GenericDagJoinKindV1::LeftMark | GenericDagJoinKindV1::LeftInMark => {
                            left_schema
                                .fields()
                                .iter()
                                .map(|f| (f.data_type(), f.is_nullable()))
                                .chain(std::iter::once((
                                    &DataType::Boolean,
                                    *join_kind == GenericDagJoinKindV1::LeftInMark,
                                )))
                                .collect()
                        }
                    };
                    if node.schema.fields().len() != expected_fields.len()
                        || node.schema.fields().iter().zip(expected_fields).any(
                            |(actual, (dt, nullable))| {
                                actual.data_type() != dt || (nullable && !actual.is_nullable())
                            },
                        )
                    {
                        return Err("join output schema mismatch".into());
                    }
                }
                NodeOp::UnionAll { left, right } => {
                    let left_schema = &by_id[left].schema;
                    let right_schema = &by_id[right].schema;
                    if left_schema.fields().len() != right_schema.fields().len()
                        || left_schema.fields().len() != node.schema.fields().len()
                        || left_schema
                            .fields()
                            .iter()
                            .zip(right_schema.fields())
                            .zip(node.schema.fields())
                            .any(|((left, right), output)| {
                                left.data_type() != right.data_type()
                                    || output.data_type() != left.data_type()
                                    || output.name() != left.name()
                                    || output.is_nullable()
                                        != (left.is_nullable() || right.is_nullable())
                            })
                    {
                        return Err("union schema mismatch".into());
                    }
                }
                NodeOp::GlobalCount {
                    input,
                    count_column,
                } => {
                    if count_column.is_some_and(|index| index >= by_id[input].schema.fields().len())
                        || node.schema.fields().len() != 1
                        || node.schema.field(0).data_type() != &DataType::Int64
                        || node.schema.field(0).is_nullable()
                    {
                        return Err("global count schema mismatch".into());
                    }
                }
                NodeOp::GroupAggregate {
                    input,
                    group_ordinals,
                    group_programs,
                    aggregates,
                    outputs,
                    bindings,
                } => {
                    validate_group_outputs(
                        &by_id[input].schema,
                        group_ordinals,
                        aggregates,
                        outputs,
                        &node.schema,
                    )?;
                    let mut programs = group_programs.iter().collect::<Vec<_>>();
                    for aggregate in aggregates {
                        use velorix_core::view_plan::generic_dag::GenericDagAggregateV1 as A;
                        match aggregate {
                            A::Count { input: None, .. } => {}
                            A::Count {
                                input: Some(expr), ..
                            }
                            | A::Sum { input: expr, .. }
                            | A::Min { input: expr, .. }
                            | A::Max { input: expr, .. }
                            | A::Avg { input: expr, .. }
                            | A::Median { input: expr }
                            | A::PercentileCont { input: expr, .. }
                            | A::BoolAnd { input: expr, .. }
                            | A::BoolOr { input: expr, .. }
                            | A::BitAnd { input: expr, .. }
                            | A::BitOr { input: expr, .. }
                            | A::BitXor { input: expr, .. }
                            | A::VarPop { input: expr, .. }
                            | A::VarSamp { input: expr, .. }
                            | A::StddevPop { input: expr, .. }
                            | A::StddevSamp { input: expr, .. }
                            | A::StringAgg { input: expr, .. }
                            | A::AnyValue { input: expr } => programs.push(&expr.program),
                        }
                    }
                    validate_expression_bindings(&by_id[input].schema, &programs, bindings)?;
                }
            }
            remaining.remove(&ready);
            finished.insert(ready.clone());
            order.push(ready);
        }
        Ok(Self {
            nodes: by_id,
            order,
            sources,
            append_only_sources: BTreeSet::new(),
            output,
        })
    }

    /// Pure staging only: no mutation or externally visible output on error.
    #[cfg(test)]
    pub(crate) fn stage(
        &self,
        inputs: &BTreeMap<SourceId, Vec<ChangeBatch>>,
    ) -> Result<Vec<ChangeBatch>, String> {
        if self.nodes.values().any(|node| {
            matches!(
                &node.op,
                NodeOp::GlobalCount { .. } | NodeOp::GroupAggregate { .. }
            )
        }) {
            return Err("stateful node requires candidate count state".into());
        }
        self.stage_counts(inputs, &BTreeMap::new())
            .map(|(output, _)| output)
    }

    /// Pure candidate state; the caller must supply the real epoch transaction.
    #[cfg(test)]
    pub(crate) fn stage_counts(
        &self,
        inputs: &BTreeMap<SourceId, Vec<ChangeBatch>>,
        previous_counts: &BTreeMap<String, i64>,
    ) -> Result<(Vec<ChangeBatch>, BTreeMap<String, i64>), String> {
        self.stage_counts_with_limits(
            inputs,
            previous_counts,
            super::RuntimeResourceLimits::default(),
        )
    }

    #[cfg(test)]
    fn stage_counts_with_limits(
        &self,
        inputs: &BTreeMap<SourceId, Vec<ChangeBatch>>,
        previous_counts: &BTreeMap<String, i64>,
        limits: super::RuntimeResourceLimits,
    ) -> Result<(Vec<ChangeBatch>, BTreeMap<String, i64>), String> {
        self.stage_counts_with_groups(
            inputs,
            previous_counts,
            &mut BTreeMap::new(),
            &mut BTreeMap::new(),
            limits,
        )
    }

    #[cfg(test)]
    fn stage_counts_with_groups(
        &self,
        inputs: &BTreeMap<SourceId, Vec<ChangeBatch>>,
        previous_counts: &BTreeMap<String, i64>,
        group_states: &mut BTreeMap<String, BucketedGroupState>,
        join_states: &mut BTreeMap<String, JoinState>,
        limits: super::RuntimeResourceLimits,
    ) -> Result<(Vec<ChangeBatch>, BTreeMap<String, i64>), String> {
        let mut analytic_states = BTreeMap::new();
        let mut watermark_states = BTreeMap::new();
        self.stage_counts_with_values(
            inputs,
            previous_counts,
            group_states,
            join_states,
            &mut analytic_states,
            &mut watermark_states,
            &[],
            STATE_BUCKET_COUNT,
            limits,
            false,
        )
    }

    #[allow(clippy::too_many_arguments)]
    fn stage_counts_with_values(
        &self,
        inputs: &BTreeMap<SourceId, Vec<ChangeBatch>>,
        previous_counts: &BTreeMap<String, i64>,
        group_states: &mut BTreeMap<String, BucketedGroupState>,
        join_states: &mut BTreeMap<String, JoinState>,
        analytic_states: &mut BTreeMap<String, RowBag>,
        watermark_states: &mut BTreeMap<String, WatermarkGateState>,
        event_frontiers: &[InputEventTimeFrontier],
        bucket_count: u16,
        limits: super::RuntimeResourceLimits,
        emit_values: bool,
    ) -> Result<(Vec<ChangeBatch>, BTreeMap<String, i64>), String> {
        let mut touched = BTreeSet::new();
        let mut pruned = BTreeSet::new();
        self.stage_counts_with_values_tracking(
            inputs,
            previous_counts,
            group_states,
            join_states,
            analytic_states,
            watermark_states,
            event_frontiers,
            bucket_count,
            limits,
            emit_values,
            &mut touched,
            &mut pruned,
        )
    }

    fn has_upstream_window_assign(&self, node_id: &str) -> bool {
        let mut current = node_id;
        for _ in 0..=self.nodes.len() {
            let Some(node) = self.nodes.get(current) else {
                return false;
            };
            match &node.op {
                NodeOp::EventTimeWindowAssign { .. } => return true,
                NodeOp::Project { input, .. }
                | NodeOp::TypedFilter { input, .. }
                | NodeOp::TypedProject { input, .. }
                | NodeOp::DataFusionFilter { input, .. }
                | NodeOp::DataFusionProject { input, .. }
                | NodeOp::WatermarkGate { input, .. } => current = input,
                _ => return false,
            }
        }
        false
    }

    fn is_append_only_upstream(&self, node_id: &str) -> bool {
        let mut stack = vec![node_id];
        let mut visited = BTreeSet::new();
        while let Some(current) = stack.pop() {
            if !visited.insert(current) {
                return false;
            }
            let Some(node) = self.nodes.get(current) else {
                return false;
            };
            match &node.op {
                NodeOp::Scan(source) => {
                    if !self.append_only_sources.contains(source) {
                        return false;
                    }
                }
                NodeOp::Values { .. } => {}
                NodeOp::Project { input, .. }
                | NodeOp::TypedFilter { input, .. }
                | NodeOp::TypedProject { input, .. }
                | NodeOp::DataFusionFilter { input, .. }
                | NodeOp::DataFusionProject { input, .. }
                | NodeOp::EventTimeWindowAssign { input, .. }
                | NodeOp::WatermarkGate { input, .. } => stack.push(input),
                NodeOp::UnionAll { left, right } => {
                    stack.push(left);
                    stack.push(right);
                }
                NodeOp::Join { .. }
                | NodeOp::GroupAggregate { .. }
                | NodeOp::AnalyticWindow { .. }
                | NodeOp::GlobalCount { .. } => return false,
            }
        }
        true
    }

    fn checkpoint_group_plan(&self, id: &str) -> Result<GroupPlan<'_>, String> {
        let node = self
            .nodes
            .get(id)
            .ok_or("unknown group node in checkpoint")?;
        let NodeOp::GroupAggregate {
            input,
            group_ordinals,
            aggregates,
            outputs,
            bindings,
            ..
        } = &node.op
        else {
            return Err("checkpoint group state node kind mismatch".into());
        };
        Ok(GroupPlan {
            input_schema: &self.nodes[input].schema,
            output_schema: &node.schema,
            group_ordinals,
            aggregates,
            outputs,
            bindings,
            allow_algebraic: self.allows_algebraic_group(input),
            window_key_pos: self.group_window_key_position(input, group_ordinals),
        })
    }

    fn allows_algebraic_group(&self, node_id: &str) -> bool {
        self.has_upstream_window_assign(node_id) || self.is_append_only_upstream(node_id)
    }

    fn group_window_key_position(&self, input: &str, group_ordinals: &[usize]) -> Option<usize> {
        let mut current = input;
        let mut cur_ords: Vec<Option<usize>> = group_ordinals.iter().copied().map(Some).collect();
        for _ in 0..=self.nodes.len() {
            let node = self.nodes.get(current)?;
            match &node.op {
                NodeOp::EventTimeWindowAssign {
                    input: assign_in, ..
                } => {
                    let in_cols = self.nodes.get(assign_in)?.schema.fields().len();
                    if let Some(pos) = cur_ords.iter().position(|o| *o == Some(in_cols + 1)) {
                        return Some(pos);
                    }
                    return cur_ords.iter().position(|o| *o == Some(in_cols));
                }
                NodeOp::Project { input, columns } => {
                    for slot in &mut cur_ords {
                        if let Some(o) = *slot {
                            *slot = columns.get(o).copied();
                        }
                    }
                    current = input;
                }
                NodeOp::TypedFilter { input, .. }
                | NodeOp::DataFusionFilter { input, .. }
                | NodeOp::WatermarkGate { input, .. } => current = input,
                _ => return None,
            }
        }
        None
    }

    fn output_window_column(&self) -> Option<usize> {
        let num_out = self.nodes.get(&self.output)?.schema.fields().len();
        let mut current = self.output.as_str();
        let mut cur_ords: Vec<Option<usize>> = (0..num_out).map(Some).collect();
        for _ in 0..=self.nodes.len() {
            let node = self.nodes.get(current)?;
            match &node.op {
                NodeOp::EventTimeWindowAssign {
                    input: assign_in, ..
                } => {
                    let in_cols = self.nodes.get(assign_in)?.schema.fields().len();
                    if let Some(pos) = cur_ords.iter().position(|o| *o == Some(in_cols + 1)) {
                        return Some(pos);
                    }
                    return cur_ords.iter().position(|o| *o == Some(in_cols));
                }
                NodeOp::Project { input, columns } => {
                    for slot in &mut cur_ords {
                        if let Some(o) = *slot {
                            *slot = columns.get(o).copied();
                        }
                    }
                    current = input;
                }
                NodeOp::GroupAggregate {
                    input,
                    group_ordinals,
                    outputs,
                    ..
                } => {
                    use velorix_core::view_plan::generic_dag::GenericDagAggregateOutputV1 as Out;
                    for slot in &mut cur_ords {
                        if let Some(o) = *slot {
                            *slot = match outputs.get(o) {
                                Some(Out::Group { index }) => group_ordinals.get(*index).copied(),
                                _ => None,
                            };
                        }
                    }
                    current = input;
                }
                NodeOp::TypedFilter { input, .. }
                | NodeOp::DataFusionFilter { input, .. }
                | NodeOp::WatermarkGate { input, .. } => current = input,
                _ => return None,
            }
        }
        None
    }

    #[allow(clippy::too_many_arguments)]
    fn stage_counts_with_values_tracking(
        &self,
        inputs: &BTreeMap<SourceId, Vec<ChangeBatch>>,
        previous_counts: &BTreeMap<String, i64>,
        group_states: &mut BTreeMap<String, BucketedGroupState>,
        join_states: &mut BTreeMap<String, JoinState>,
        analytic_states: &mut BTreeMap<String, RowBag>,
        watermark_states: &mut BTreeMap<String, WatermarkGateState>,
        event_frontiers: &[InputEventTimeFrontier],
        bucket_count: u16,
        limits: super::RuntimeResourceLimits,
        emit_values: bool,
        touched_cold_keys: &mut BTreeSet<String>,
        pruned_cold_keys: &mut BTreeSet<String>,
    ) -> Result<(Vec<ChangeBatch>, BTreeMap<String, i64>), String> {
        if previous_counts.iter().any(|(id, count)| {
            *count < 0
                || !matches!(
                    self.nodes.get(id).map(|node| &node.op),
                    Some(NodeOp::GlobalCount { .. })
                )
        }) {
            return Err("invalid count state".into());
        }
        let mut next_counts = previous_counts.clone();
        if inputs
            .keys()
            .any(|source| !self.sources.contains_key(source))
        {
            return Err("unknown source".into());
        }
        let mut staged = BTreeMap::<String, Vec<ChangeBatch>>::new();
        let mut remaining_bytes = limits.max_expansion_bytes;
        let mut total_rows = 0usize;
        for id in &self.order {
            let node = &self.nodes[id];
            let output = match &node.op {
                NodeOp::Values { rows } => {
                    if emit_values && !rows.is_empty() {
                        vec![values_batch(
                            node,
                            rows,
                            &mut total_rows,
                            &mut remaining_bytes,
                            limits,
                        )?]
                    } else {
                        Vec::new()
                    }
                }
                NodeOp::Scan(source) => inputs
                    .get(source)
                    .into_iter()
                    .flatten()
                    .map(|batch| {
                        transform_batch(
                            node,
                            batch,
                            &mut GroupBudget {
                                total_rows: &mut total_rows,
                                remaining_bytes: &mut remaining_bytes,
                                limits,
                                snapshot: false,
                            },
                        )
                    })
                    .collect::<Result<Vec<_>, String>>()?,
                NodeOp::Project { input, .. }
                | NodeOp::TypedFilter { input, .. }
                | NodeOp::TypedProject { input, .. }
                | NodeOp::DataFusionFilter { input, .. }
                | NodeOp::DataFusionProject { input, .. } => staged[input]
                    .iter()
                    .map(|batch| {
                        transform_batch(
                            node,
                            batch,
                            &mut GroupBudget {
                                total_rows: &mut total_rows,
                                remaining_bytes: &mut remaining_bytes,
                                limits,
                                snapshot: false,
                            },
                        )
                    })
                    .collect::<Result<Vec<_>, String>>()?,
                NodeOp::Join {
                    left,
                    right,
                    join_kind,
                    left_keys,
                    right_keys,
                    left_schema,
                    right_schema,
                    filter,
                } => {
                    let join_state = join_states.entry(id.clone()).or_default();
                    // Other joins keep their original input-based tracking. IN marks
                    // dirty buckets only for consolidated edits to the input bags.
                    if !node.op.is_left_in_mark() {
                        for (side, keys) in [(left, left_keys), (right, right_keys)] {
                            for batch in &staged[side] {
                                for row in 0..batch.rows.num_rows() {
                                    let cells = batch
                                        .rows
                                        .columns()
                                        .iter()
                                        .map(|a| arrow_scalar(a.as_ref(), row).map(store_cell))
                                        .collect::<Result<Vec<_>, _>>()?;
                                    let bucket = join_key_from_cells(&cells, keys)
                                        .map_or(0, |jk| {
                                            state_bucket_for_key_with_count(&jk, bucket_count)
                                        });
                                    touched_cold_keys.insert(join_bucket_cold_key(id, bucket));
                                }
                            }
                        }
                    }
                    let batch = stage_join_node(
                        &staged[left],
                        &staged[right],
                        *join_kind,
                        left_keys,
                        right_keys,
                        left_schema,
                        right_schema,
                        &node.schema,
                        filter.as_deref(),
                        join_state,
                        Some(InMarkTouches {
                            id,
                            bucket_count,
                            touched_cold_keys,
                        }),
                        &mut GroupBudget {
                            total_rows: &mut total_rows,
                            remaining_bytes: &mut remaining_bytes,
                            limits,
                            snapshot: false,
                        },
                    )?;
                    if batch.rows.num_rows() == 0 {
                        Vec::new()
                    } else {
                        vec![batch]
                    }
                }
                NodeOp::EventTimeWindowAssign {
                    input,
                    time_ordinal,
                    kind,
                } => staged[input]
                    .iter()
                    .map(|batch| {
                        eval_event_time_window_assign(
                            batch,
                            *time_ordinal,
                            *kind,
                            &node.schema,
                            limits,
                        )
                    })
                    .collect::<Result<Vec<_>, String>>()?,
                NodeOp::WatermarkGate {
                    input,
                    window_end_ordinal,
                    watermark_sources,
                    lateness_allowance_ns,
                    correction_horizon_ns,
                } => {
                    let wm_state = watermark_states.entry(id.clone()).or_default();
                    let effective_wm = effective_gate_watermark(
                        event_frontiers,
                        watermark_sources,
                        *lateness_allowance_ns,
                    );
                    let horizon_cutoff = effective_wm
                        .zip(*correction_horizon_ns)
                        .map(|(wm, horizon)| wm.saturating_sub(horizon.max(0)));
                    if let Some(wm) = effective_wm {
                        for &end in wm_state.held_by_end.range(..=wm).map(|(end, _)| end) {
                            if horizon_cutoff.is_none_or(|cutoff| end > cutoff) {
                                touched_cold_keys.insert(watermark_gate_cold_key(id, end));
                            }
                        }
                    }
                    if let Some(cutoff) = horizon_cutoff {
                        pruned_cold_keys.extend(
                            wm_state
                                .released_by_end
                                .range(..=cutoff)
                                .map(|(&end, _)| watermark_gate_cold_key(id, end)),
                        );
                    }
                    for batch in &staged[input] {
                        for row in 0..batch.rows.num_rows() {
                            if let Ok(RuntimeScalarValue::TimestampNanosecond(end))
                            | Ok(RuntimeScalarValue::Int64(end)) =
                                arrow_scalar(batch.rows.column(*window_end_ordinal).as_ref(), row)
                            {
                                if horizon_cutoff.is_none_or(|cutoff| end > cutoff) {
                                    touched_cold_keys.insert(watermark_gate_cold_key(id, end));
                                }
                            }
                        }
                    }
                    let batch = stage_watermark_gate_node(
                        &staged[input],
                        *window_end_ordinal,
                        effective_wm,
                        *correction_horizon_ns,
                        &node.schema,
                        wm_state,
                        limits,
                    )?;
                    if batch.rows.num_rows() == 0 {
                        Vec::new()
                    } else {
                        vec![batch]
                    }
                }
                NodeOp::AnalyticWindow {
                    input,
                    windows,
                    input_schema,
                } => {
                    let input_bag = analytic_states.entry(id.clone()).or_default();
                    let batch = stage_analytic_window_node(
                        &staged[input],
                        windows,
                        input_schema,
                        &node.schema,
                        input_bag,
                        limits,
                    )?;
                    if batch.rows.num_rows() == 0 {
                        Vec::new()
                    } else {
                        vec![batch]
                    }
                }
                NodeOp::UnionAll { left, right } => staged[left]
                    .iter()
                    .chain(&staged[right])
                    .map(|batch| {
                        transform_batch(
                            node,
                            batch,
                            &mut GroupBudget {
                                total_rows: &mut total_rows,
                                remaining_bytes: &mut remaining_bytes,
                                limits,
                                snapshot: false,
                            },
                        )
                    })
                    .collect::<Result<Vec<_>, String>>()?,
                NodeOp::GroupAggregate {
                    input,
                    group_ordinals,
                    aggregates,
                    outputs,
                    bindings,
                    ..
                } => {
                    let window_key_pos = self.group_window_key_position(input, group_ordinals);
                    for batch in &staged[input] {
                        if group_ordinals.is_empty() {
                            touched_cold_keys.insert(group_bucket_key_cold_key(
                                id,
                                GroupBucketKey::Hash(state_bucket_for_key_with_count(
                                    &[],
                                    bucket_count,
                                )),
                            ));
                        } else if let Ok(keys_batch) = batch.rows.project(group_ordinals) {
                            for row in 0..keys_batch.num_rows() {
                                if let Ok(g_key) = group_row_key(&keys_batch, row) {
                                    let bkey = group_bucket_key_from_batch(
                                        &keys_batch,
                                        row,
                                        &g_key,
                                        window_key_pos,
                                        bucket_count,
                                    );
                                    touched_cold_keys.insert(group_bucket_key_cold_key(id, bkey));
                                }
                            }
                        }
                    }
                    stage_group_aggregate(
                        id,
                        &GroupPlan {
                            input_schema: &self.nodes[input].schema,
                            output_schema: &node.schema,
                            group_ordinals,
                            aggregates,
                            outputs,
                            bindings,
                            allow_algebraic: self.allows_algebraic_group(input),
                            window_key_pos,
                        },
                        &staged[input],
                        group_states,
                        bucket_count,
                        &mut GroupBudget {
                            total_rows: &mut total_rows,
                            remaining_bytes: &mut remaining_bytes,
                            limits,
                            snapshot: false,
                        },
                    )?
                }
                NodeOp::GlobalCount {
                    input,
                    count_column,
                } => {
                    let old = previous_counts.get(id).copied();
                    let mut next = i128::from(old.unwrap_or(0));
                    for batch in &staged[input] {
                        for row in 0..batch.rows.num_rows() {
                            if count_column
                                .is_none_or(|column| !batch.rows.column(column).is_null(row))
                            {
                                next = next
                                    .checked_add(i128::from(batch.weights.value(row)))
                                    .ok_or("count overflow")?;
                            }
                        }
                    }
                    if next < 0 {
                        return Err("negative count state".into());
                    }
                    let next = i64::try_from(next).map_err(|_| "count overflow")?;
                    next_counts.insert(id.clone(), next);
                    let mut values = Vec::new();
                    let mut weights = Vec::new();
                    if let Some(old) = old {
                        if old != next {
                            values.push(old);
                            weights.push(-1);
                        }
                    }
                    if old != Some(next) {
                        values.push(next);
                        weights.push(1);
                    }
                    if values.is_empty() {
                        Vec::new()
                    } else {
                        let bytes = values
                            .len()
                            .checked_mul(2 * std::mem::size_of::<i64>())
                            .ok_or("DAG work byte overflow")?;
                        reserve_work(
                            values.len(),
                            bytes,
                            &mut total_rows,
                            &mut remaining_bytes,
                            limits,
                        )?;
                        let batch = RecordBatch::try_new(
                            node.schema.clone(),
                            vec![Arc::new(Int64Array::from(values))],
                        )
                        .map_err(|error| error.to_string())?;
                        vec![ChangeBatch::new(batch, Int64Array::from(weights))?]
                    }
                }
            };
            staged.insert(id.clone(), output);
        }
        let output = staged
            .remove(&self.output)
            .ok_or_else(|| "missing staged output".to_owned())?;
        Ok((output, next_counts))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow::array::{ArrayRef, UInt64Array};
    use arrow::datatypes::{Field, Schema};

    async fn projection_limit_dag(limits: super::super::RuntimeResourceLimits) -> ArrowDag {
        // Small logical values, but each result column retains an Arrow array.
        let columns = (0..8)
            .map(|i| format!("find_in_set('{i}', '1,2,3') AS n{i}"))
            .collect::<Vec<_>>()
            .join(", ");
        source_free_dag(&format!("SELECT {columns}"), limits).await
    }

    async fn source_free_dag(sql: &str, limits: super::super::RuntimeResourceLimits) -> ArrowDag {
        use super::super::datafusion_scalar_expr::try_plan_datafusion_generic_dag_view;
        use velorix_core::view_plan::VelorixLogicalViewExecutionV1;

        let logical = try_plan_datafusion_generic_dag_view(sql, &[], "out", limits)
            .await
            .unwrap()
            .unwrap();
        let VelorixLogicalViewExecutionV1::NativeDag { plan, .. } = &logical.execution else {
            panic!("expected a native DAG");
        };
        ArrowDag::from_attested_logical_plan(&logical, &[], &plan.output_schema, limits).unwrap()
    }

    #[tokio::test]
    async fn source_free_unnest_reserves_seed_work_before_expansion() {
        let sql = "SELECT unnest([1, 2, 3, 4]) AS x";
        let limits = |max_expansion_rows| super::super::RuntimeResourceLimits {
            max_expansion_rows,
            ..Default::default()
        };
        let key = EpochIdempotencyKey::new("seed").unwrap();
        let tight = source_free_dag(sql, limits(4)).await;
        let error = tight
            .prepare_epoch(&tight.initial_state().unwrap(), 1, &key, &[])
            .err()
            .expect("the seed leaves only three rows for expansion");
        assert!(error.to_string().contains("UNNEST"), "{error}");

        let writer = source_free_dag(sql, limits(9)).await;
        let PreparedEpoch::Candidate(first) = writer
            .prepare_epoch(&writer.initial_state().unwrap(), 1, &key, &[])
            .unwrap()
        else {
            panic!("expected expanded seed");
        };
        let (state, delta) = first.into_parts();
        assert_eq!(delta[0].weights.values().as_ref(), &[1, 1, 1, 1]);
        let checkpoint = writer.encode_state(&state).unwrap();
        let reader = source_free_dag(sql, limits(3)).await;
        assert!(reader.restore_state(&checkpoint).is_err());
        let restored = writer.restore_state(&checkpoint).unwrap();
        assert_eq!(restored.output, state.output);
    }

    fn assert_projection_limit<T>(result: Result<T, impl std::fmt::Display>) {
        let Err(error) = result else {
            panic!("expected the compiled projection to reject oversized Arrow output");
        };
        // The later DAG bag checks would also reject this row, for a different reason.
        let message = error.to_string();
        assert!(
            message.contains("stateless expression output bytes")
                && message.contains("exceeded limit 256"),
            "{message}"
        );
    }

    #[tokio::test]
    async fn source_free_projection_recompiles_with_the_runtime_output_limit() {
        let tight = projection_limit_dag(super::super::RuntimeResourceLimits {
            max_expansion_bytes: 256,
            ..Default::default()
        })
        .await;
        let initial = tight.initial_state().unwrap();
        let key = EpochIdempotencyKey::new("seed").unwrap();
        assert_projection_limit(tight.prepare_epoch(&initial, 1, &key, &[]));
        assert_eq!(initial.logical_epoch(), 0);
        assert!(initial.applied.is_empty());
        assert!(initial.output.is_empty());

        // A failed attempt must not consume the seed or its idempotency key.
        let normal = projection_limit_dag(Default::default()).await;
        let original = tight.encode_state(&initial).unwrap();
        let retry = normal.restore_state(&original).unwrap();
        let PreparedEpoch::Candidate(candidate) =
            normal.prepare_epoch(&retry, 1, &key, &[]).unwrap()
        else {
            panic!("failed seed was incorrectly treated as committed");
        };
        let (state, changes) = candidate.into_parts();
        assert_eq!(state.logical_epoch(), 1);
        assert_eq!(changes.len(), 1);
        assert_eq!(changes[0].weights, Int64Array::from(vec![1]));
        let row = changes[0]
            .rows
            .columns()
            .iter()
            .map(|column| arrow::util::display::array_value_to_string(column.as_ref(), 0).unwrap())
            .collect::<Vec<_>>();
        assert_eq!(row, ["0", "1", "2", "3", "0", "0", "0", "0"]);
    }

    #[tokio::test]
    async fn source_free_projection_restore_replays_under_current_limits() {
        let writer = projection_limit_dag(Default::default()).await;
        let key = EpochIdempotencyKey::new("seed").unwrap();
        let initial = writer.initial_state().unwrap();
        let PreparedEpoch::Candidate(candidate) =
            writer.prepare_epoch(&initial, 1, &key, &[]).unwrap()
        else {
            panic!("expected first seed");
        };
        let (committed, _) = candidate.into_parts();
        let checkpoint = writer.encode_state(&committed).unwrap();
        let tight = projection_limit_dag(super::super::RuntimeResourceLimits {
            max_expansion_bytes: 256,
            ..Default::default()
        })
        .await;
        assert_eq!(writer.plan_hash, tight.plan_hash);
        assert_eq!(writer.physical_hash, tight.physical_hash);
        let projection_hash = |dag: &ArrowDag| {
            dag.schedule
                .nodes
                .values()
                .find_map(|node| match &node.op {
                    NodeOp::DataFusionProject { projection, .. } => {
                        Some(projection.identity_hash().to_owned())
                    }
                    _ => None,
                })
                .expect("expected a source-free DF projection")
        };
        assert_eq!(projection_hash(&writer), projection_hash(&tight));
        // Epoch one replays VALUES during restore, before any new input.
        assert_projection_limit(tight.restore_state(&checkpoint));

        // Reopen the same checkpoint without rewriting it or reapplying the seed.
        let reader = projection_limit_dag(Default::default()).await;
        let restored = reader.restore_state(&checkpoint).unwrap();
        assert_eq!(restored.logical_epoch(), 1);
        assert_eq!(restored.output, committed.output);
        assert_eq!(restored.applied, committed.applied);
        assert!(matches!(
            reader.prepare_epoch(&restored, 1, &key, &[]).unwrap(),
            PreparedEpoch::Replay
        ));
    }

    #[test]
    fn project_reserves_each_batch_before_next_expression() {
        use velorix_core::view_plan::{
            BuiltinScalarFunctionV1 as F, ScalarLiteralV1 as L, TypedExprKindV1 as K,
            TypedExprNodeV1 as Expr,
        };
        let schema = Arc::new(Schema::new(vec![Field::new("v", DataType::Int64, false)]));
        let column = Expr {
            result_type: RuntimeScalarTypeV1::Int64,
            nullable: false,
            kind: K::Column {
                column_id: "v".into(),
            },
        };
        let literal = Expr {
            result_type: RuntimeScalarTypeV1::Int64,
            nullable: false,
            kind: K::Literal {
                value: L::Int64(10),
            },
        };
        let program = TypedExprProgramV1 {
            encoding_version: 1,
            root: Expr {
                result_type: RuntimeScalarTypeV1::Int64,
                nullable: false,
                kind: K::Call {
                    function: F::DivideInt64,
                    args: vec![literal.clone(), column],
                },
            },
        };
        let graph = ArrowSchedule::new(
            vec![
                Node {
                    id: "scan".into(),
                    schema: schema.clone(),
                    op: NodeOp::Scan(source()),
                },
                Node {
                    id: "project".into(),
                    schema: schema.clone(),
                    op: NodeOp::TypedProject {
                        input: "scan".into(),
                        programs: vec![program],
                        bindings: vec![("v".into(), 0)],
                    },
                },
            ],
            "project".into(),
            2,
        )
        .unwrap();
        let make_batch = |value| {
            ChangeBatch::new(
                RecordBatch::try_new(
                    schema.clone(),
                    vec![Arc::new(Int64Array::from(vec![value]))],
                )
                .unwrap(),
                Int64Array::from(vec![1]),
            )
            .unwrap()
        };
        let inputs = BTreeMap::from([(source(), vec![make_batch(1), make_batch(0)])]);
        let limits = super::super::RuntimeResourceLimits {
            max_expansion_bytes: 56,
            ..Default::default()
        };
        let error = graph
            .stage_counts_with_limits(&inputs, &BTreeMap::new(), limits)
            .err()
            .unwrap();
        assert!(error.contains("DAG work byte limit"), "{error}");

        let constant = TypedExprProgramV1 {
            encoding_version: 1,
            root: literal,
        };
        let constant_graph = ArrowSchedule::new(
            vec![
                Node {
                    id: "scan".into(),
                    schema: schema.clone(),
                    op: NodeOp::Scan(source()),
                },
                Node {
                    id: "project".into(),
                    schema: schema.clone(),
                    op: NodeOp::TypedProject {
                        input: "scan".into(),
                        programs: vec![constant],
                        bindings: vec![],
                    },
                },
            ],
            "project".into(),
            2,
        )
        .unwrap();
        let limits = super::super::RuntimeResourceLimits {
            max_expansion_bytes: 64,
            ..Default::default()
        };
        let (output, _) = constant_graph
            .stage_counts_with_limits(&inputs, &BTreeMap::new(), limits)
            .unwrap();
        assert_eq!(output.len(), 2);
    }

    #[test]
    fn all_null_scalar_array_round_trips_without_a_validity_bitmap() {
        let field = Field::new("n", DataType::Null, true);
        let null = RuntimeScalarValue::Null(RuntimeScalarTypeV1::Null);
        let array = scalar_array(std::slice::from_ref(&null), &field).unwrap();
        assert_eq!(array.data_type(), &DataType::Null);
        assert_eq!(arrow_scalar(array.as_ref(), 0).unwrap(), null);
        assert!(scalar_array(
            &[RuntimeScalarValue::Null(RuntimeScalarTypeV1::Float64)],
            &field,
        )
        .is_err());
        assert!(scalar_array(&[null], &Field::new("n", DataType::Null, false)).is_err());
    }

    #[test]
    fn fixed_project_preflight_counts_nullable_slots_and_checks_overflow() {
        let schema = Schema::new(vec![
            Field::new("n", DataType::Int64, true),
            Field::new("m", DataType::Int32, false),
            Field::new("text", DataType::Utf8, true),
        ]);
        assert_eq!(fixed_project_bytes(&schema, 3).unwrap(), 60);
        let err = fixed_project_bytes(&schema, usize::MAX)
            .expect_err("usize::MAX rows must overflow fixed_project_bytes");
        assert!(
            err.contains("overflow")
                || err.contains("byte")
                || err.contains("budget")
                || err.contains("size"),
            "unexpected: {err}"
        );
    }

    #[test]
    fn nullable_fixed_projection_preflights_before_matrix_and_preserves_nulls() {
        use velorix_core::view_plan::{ScalarLiteralV1, TypedExprKindV1, TypedExprNodeV1};
        let input = Arc::new(Schema::new(vec![Field::new("v", DataType::Int64, false)]));
        let output = Arc::new(Schema::new(
            (0..4)
                .map(|i| Field::new(format!("c{i}"), DataType::Int64, true))
                .collect::<Vec<_>>(),
        ));
        let program = TypedExprProgramV1 {
            encoding_version: 1,
            root: TypedExprNodeV1 {
                result_type: RuntimeScalarTypeV1::Int64,
                nullable: true,
                kind: TypedExprKindV1::Literal {
                    value: ScalarLiteralV1::Null {
                        data_type: RuntimeScalarTypeV1::Int64,
                    },
                },
            },
        };
        let graph = ArrowSchedule::new(
            vec![
                Node {
                    id: "scan".into(),
                    schema: input.clone(),
                    op: NodeOp::Scan(source()),
                },
                Node {
                    id: "project".into(),
                    schema: output,
                    op: NodeOp::TypedProject {
                        input: "scan".into(),
                        programs: vec![program; 4],
                        bindings: vec![],
                    },
                },
            ],
            "project".into(),
            2,
        )
        .unwrap();
        let rows =
            RecordBatch::try_new(input, vec![Arc::new(Int64Array::from(vec![1, 2]))]).unwrap();
        let inputs = BTreeMap::from([(
            source(),
            vec![ChangeBatch::new(rows, Int64Array::from(vec![1, 1])).unwrap()],
        )]);
        let mut limits = super::super::RuntimeResourceLimits {
            max_expansion_bytes: 80,
            ..Default::default()
        };
        assert!(graph
            .stage_counts_with_limits(&inputs, &BTreeMap::new(), limits)
            .is_err());
        limits.max_expansion_bytes = 256;
        let (output, _) = graph
            .stage_counts_with_limits(&inputs, &BTreeMap::new(), limits)
            .unwrap();
        assert!(output[0]
            .rows
            .columns()
            .iter()
            .all(|column| column.null_count() == 2));
    }

    fn source() -> SourceId {
        SourceId {
            relation_id: "real-relation".into(),
            relation_version: "v1".into(),
            schema_fingerprint: "fingerprint".into(),
        }
    }

    #[test]
    fn typed_column_bindings_are_checked_before_empty_input() {
        use velorix_core::view_plan::{ScalarLiteralV1, TypedExprKindV1, TypedExprNodeV1};
        fn column(data_type: RuntimeScalarTypeV1, nullable: bool) -> TypedExprProgramV1 {
            TypedExprProgramV1 {
                encoding_version: 1,
                root: TypedExprNodeV1 {
                    result_type: data_type,
                    nullable,
                    kind: TypedExprKindV1::Column {
                        column_id: "c".into(),
                    },
                },
            }
        }
        fn graph(
            input_type: DataType,
            input_nullable: bool,
            program: TypedExprProgramV1,
            bindings: Vec<(String, usize)>,
        ) -> Result<ArrowSchedule, String> {
            let input = Arc::new(Schema::new(vec![Field::new(
                "visible",
                input_type,
                input_nullable,
            )]));
            let output = Arc::new(Schema::new(vec![Field::new(
                "result",
                DataType::Int64,
                program.root.nullable,
            )]));
            ArrowSchedule::new(
                vec![
                    Node {
                        id: "scan".into(),
                        schema: input,
                        op: NodeOp::Scan(source()),
                    },
                    Node {
                        id: "project".into(),
                        schema: output,
                        op: NodeOp::TypedProject {
                            input: "scan".into(),
                            programs: vec![program],
                            bindings,
                        },
                    },
                ],
                "project".into(),
                2,
            )
        }
        let bind = || vec![("c".to_string(), 0)];
        for nullable in [false, true] {
            let graph = graph(
                DataType::Int64,
                nullable,
                column(RuntimeScalarTypeV1::Int64, nullable),
                bind(),
            )
            .unwrap();
            assert!(graph.stage(&BTreeMap::new()).unwrap().is_empty());
        }
        assert!(graph(
            DataType::Utf8,
            true,
            column(RuntimeScalarTypeV1::Int64, false),
            bind()
        )
        .is_err());
        assert!(graph(
            DataType::Int64,
            true,
            column(RuntimeScalarTypeV1::Int64, false),
            bind()
        )
        .is_err());
        assert!(graph(
            DataType::Int64,
            false,
            column(RuntimeScalarTypeV1::Int64, true),
            bind()
        )
        .is_err());
        assert!(graph(
            DataType::Int64,
            false,
            column(RuntimeScalarTypeV1::Int64, false),
            vec![]
        )
        .is_err());
        assert!(graph(
            DataType::Int64,
            false,
            column(RuntimeScalarTypeV1::Int64, false),
            vec![("c".into(), 1)]
        )
        .is_err());
        assert!(graph(
            DataType::Int64,
            false,
            column(RuntimeScalarTypeV1::Int64, false),
            vec![("c".into(), 0), ("extra".into(), 0)]
        )
        .is_err());
        assert!(graph(
            DataType::Int64,
            false,
            column(RuntimeScalarTypeV1::Int64, false),
            vec![("c".into(), 0), ("c".into(), 0)]
        )
        .is_err());
        let literal = TypedExprProgramV1 {
            encoding_version: 1,
            root: TypedExprNodeV1 {
                result_type: RuntimeScalarTypeV1::Int64,
                nullable: false,
                kind: TypedExprKindV1::Literal {
                    value: ScalarLiteralV1::Int64(1),
                },
            },
        };
        assert!(graph(DataType::Int64, false, literal, vec![]).is_ok());
    }

    #[test]
    fn typed_filter_binding_rejects_wrong_nullability_on_empty_input() {
        use velorix_core::view_plan::{TypedExprKindV1, TypedExprNodeV1};
        let schema = Arc::new(Schema::new(vec![Field::new(
            "flag",
            DataType::Boolean,
            true,
        )]));
        let build = |nullable| {
            ArrowSchedule::new(
                vec![
                    Node {
                        id: "scan".into(),
                        schema: schema.clone(),
                        op: NodeOp::Scan(source()),
                    },
                    Node {
                        id: "filter".into(),
                        schema: schema.clone(),
                        op: NodeOp::TypedFilter {
                            input: "scan".into(),
                            bindings: vec![("flag_id".into(), 0)],
                            program: TypedExprProgramV1 {
                                encoding_version: 1,
                                root: TypedExprNodeV1 {
                                    result_type: RuntimeScalarTypeV1::Boolean,
                                    nullable,
                                    kind: TypedExprKindV1::Column {
                                        column_id: "flag_id".into(),
                                    },
                                },
                            },
                        },
                    },
                ],
                "filter".into(),
                2,
            )
        };
        let err = build(false)
            .err()
            .expect("cycle/invalid DAG must fail build");
        assert!(
            err.contains("invalid")
                || err.contains("node")
                || err.contains("type")
                || err.contains("column")
                || err.contains("order")
                || err.contains("input"),
            "unexpected: {err}"
        );
        assert!(build(true)
            .unwrap()
            .stage(&BTreeMap::new())
            .unwrap()
            .is_empty());
    }

    fn boolean_filter(input: &str) -> NodeOp {
        use velorix_core::view_plan::{TypedExprKindV1, TypedExprNodeV1};
        NodeOp::TypedFilter {
            input: input.into(),
            bindings: vec![("keep_id".into(), 1)],
            program: TypedExprProgramV1 {
                encoding_version: 1,
                root: TypedExprNodeV1 {
                    result_type: RuntimeScalarTypeV1::Boolean,
                    nullable: true,
                    kind: TypedExprKindV1::Column {
                        column_id: "keep_id".into(),
                    },
                },
            },
        }
    }

    fn graph(schema: SchemaRef) -> ArrowSchedule {
        ArrowSchedule::new(
            vec![
                Node {
                    id: "scan".into(),
                    schema: schema.clone(),
                    op: NodeOp::Scan(source()),
                },
                Node {
                    id: "a".into(),
                    schema: schema.clone(),
                    op: NodeOp::Project {
                        input: "scan".into(),
                        columns: vec![0, 1],
                    },
                },
                Node {
                    id: "b".into(),
                    schema: schema.clone(),
                    op: boolean_filter("scan"),
                },
                Node {
                    id: "out".into(),
                    schema,
                    op: NodeOp::UnionAll {
                        left: "a".into(),
                        right: "b".into(),
                    },
                },
            ],
            "out".into(),
            4,
        )
        .unwrap()
    }

    #[test]
    fn fanout_preserves_uint64_null_duplicates_and_signed_weights() {
        let schema = Arc::new(Schema::new(vec![
            Field::new("value", DataType::UInt64, true),
            Field::new("keep", DataType::Boolean, true),
        ]));
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(UInt64Array::from(vec![
                    Some(u64::MAX),
                    None,
                    Some(u64::MAX),
                ])) as ArrayRef,
                Arc::new(BooleanArray::from(vec![Some(true), None, Some(false)])),
            ],
        )
        .unwrap();
        let changes = ChangeBatch::new(batch, Int64Array::from(vec![1, -1, 1])).unwrap();
        let output = graph(schema)
            .stage(&BTreeMap::from([(source(), vec![changes])]))
            .unwrap();
        assert_eq!(output.len(), 2);
        assert_eq!(output[0].rows.num_rows(), 3);
        assert_eq!(output[0].weights.values().as_ref(), &[1, -1, 1]);
        assert!(output[0].rows.column(0).is_null(1));
        assert_eq!(output[1].rows.num_rows(), 1);
        assert_eq!(
            output[1]
                .rows
                .column(0)
                .as_any()
                .downcast_ref::<UInt64Array>()
                .unwrap()
                .value(0),
            u64::MAX
        );
        assert_eq!(output[1].weights.value(0), 1);
    }

    #[test]
    fn union_aligns_position_names_and_nullability_without_copying_arrays() {
        let left_schema = Arc::new(Schema::new(vec![Field::new(
            "left_value",
            DataType::Int64,
            false,
        )]));
        let right_schema = Arc::new(Schema::new(vec![Field::new(
            "right_value",
            DataType::Int64,
            true,
        )]));
        let output_schema = Arc::new(Schema::new(vec![Field::new(
            "left_value",
            DataType::Int64,
            true,
        )]));
        let right_source = SourceId {
            relation_id: "other-real-relation".into(),
            relation_version: "v1".into(),
            schema_fingerprint: "other-fingerprint".into(),
        };
        let graph = ArrowSchedule::new(
            vec![
                Node {
                    id: "left".into(),
                    schema: left_schema.clone(),
                    op: NodeOp::Scan(source()),
                },
                Node {
                    id: "right".into(),
                    schema: right_schema.clone(),
                    op: NodeOp::Scan(right_source.clone()),
                },
                Node {
                    id: "out".into(),
                    schema: output_schema.clone(),
                    op: NodeOp::UnionAll {
                        left: "left".into(),
                        right: "right".into(),
                    },
                },
            ],
            "out".into(),
            3,
        )
        .unwrap();
        let left_rows =
            RecordBatch::try_new(left_schema, vec![Arc::new(Int64Array::from(vec![5, 5]))])
                .unwrap();
        let right_rows = RecordBatch::try_new(
            right_schema,
            vec![Arc::new(Int64Array::from(vec![None, Some(5)]))],
        )
        .unwrap();
        let right_array = right_rows.column(0).clone();
        let inputs = BTreeMap::from([
            (
                source(),
                vec![ChangeBatch::new(left_rows, Int64Array::from(vec![1, -1])).unwrap()],
            ),
            (
                right_source,
                vec![ChangeBatch::new(right_rows, Int64Array::from(vec![1, 2])).unwrap()],
            ),
        ]);
        let output = graph.stage(&inputs).unwrap();
        assert_eq!(output.len(), 2);
        assert_eq!(output[0].rows.schema().as_ref(), output_schema.as_ref());
        assert_eq!(output[1].rows.schema().as_ref(), output_schema.as_ref());
        assert!(Arc::ptr_eq(output[1].rows.column(0), &right_array));
        assert!(output[1].rows.column(0).is_null(0));
        assert_eq!(output[0].weights.values().as_ref(), &[1, -1]);
        assert_eq!(output[1].weights.values().as_ref(), &[1, 2]);
    }

    #[test]
    fn invalid_input_does_not_mutate_schedule_or_publish_partial_output() {
        let schema = Arc::new(Schema::new(vec![
            Field::new("value", DataType::UInt64, true),
            Field::new("keep", DataType::Boolean, true),
        ]));
        let graph = graph(schema.clone());
        let wrong_schema = Arc::new(Schema::new(vec![Field::new(
            "value",
            DataType::UInt64,
            true,
        )]));
        let wrong = RecordBatch::try_new(
            wrong_schema,
            vec![Arc::new(UInt64Array::from(vec![Some(1)]))],
        )
        .unwrap();
        let inputs = BTreeMap::from([(
            source(),
            vec![ChangeBatch::new(wrong, Int64Array::from(vec![1])).unwrap()],
        )]);
        let err = graph
            .stage(&inputs)
            .expect_err("mismatched schema batch must fail stage");
        assert!(
            err.contains("schema") || err.contains("type") || err.contains("input"),
            "unexpected: {err}"
        );
        assert!(graph.stage(&BTreeMap::new()).unwrap().is_empty());
        assert!(ArrowSchedule::new(
            vec![Node {
                id: "loop".into(),
                schema,
                op: boolean_filter("loop")
            }],
            "loop".into(),
            1
        )
        .is_err());
    }

    #[test]
    fn typed_filter_uses_compiled_expression_and_preserves_signed_weights() {
        use velorix_core::view_plan::{TypedExprKindV1, TypedExprNodeV1};
        let schema = Arc::new(Schema::new(vec![
            Field::new("value", DataType::UInt64, true),
            Field::new("keep", DataType::Boolean, true),
        ]));
        let program = TypedExprProgramV1 {
            encoding_version: 1,
            root: TypedExprNodeV1 {
                result_type: RuntimeScalarTypeV1::Boolean,
                nullable: true,
                kind: TypedExprKindV1::Column {
                    column_id: "bound_keep".into(),
                },
            },
        };
        let graph = ArrowSchedule::new(
            vec![
                Node {
                    id: "scan".into(),
                    schema: schema.clone(),
                    op: NodeOp::Scan(source()),
                },
                Node {
                    id: "filter".into(),
                    schema: schema.clone(),
                    op: NodeOp::TypedFilter {
                        input: "scan".into(),
                        program,
                        bindings: vec![("bound_keep".into(), 1)],
                    },
                },
            ],
            "filter".into(),
            2,
        )
        .unwrap();
        let rows = RecordBatch::try_new(
            schema,
            vec![
                Arc::new(UInt64Array::from(vec![Some(u64::MAX), None, Some(1)])) as ArrayRef,
                Arc::new(BooleanArray::from(vec![Some(true), None, Some(false)])),
            ],
        )
        .unwrap();
        let output = graph
            .stage(&BTreeMap::from([(
                source(),
                vec![ChangeBatch::new(rows, Int64Array::from(vec![-1, 1, 1])).unwrap()],
            )]))
            .unwrap();
        assert_eq!(output[0].rows.num_rows(), 1);
        assert_eq!(output[0].weights.value(0), -1);
        assert_eq!(
            output[0]
                .rows
                .column(0)
                .as_any()
                .downcast_ref::<UInt64Array>()
                .unwrap()
                .value(0),
            u64::MAX
        );
    }

    #[test]
    fn typed_projection_preserves_uint64_null_and_weight() {
        use velorix_core::view_plan::{TypedExprKindV1, TypedExprNodeV1};
        let input = Arc::new(Schema::new(vec![Field::new(
            "value",
            DataType::UInt64,
            true,
        )]));
        let output = Arc::new(Schema::new(vec![Field::new(
            "renamed",
            DataType::UInt64,
            true,
        )]));
        let program = TypedExprProgramV1 {
            encoding_version: 1,
            root: TypedExprNodeV1 {
                result_type: RuntimeScalarTypeV1::UInt64,
                nullable: true,
                kind: TypedExprKindV1::Column {
                    column_id: "bound_value".into(),
                },
            },
        };
        let graph = ArrowSchedule::new(
            vec![
                Node {
                    id: "scan".into(),
                    schema: input.clone(),
                    op: NodeOp::Scan(source()),
                },
                Node {
                    id: "project".into(),
                    schema: output,
                    op: NodeOp::TypedProject {
                        input: "scan".into(),
                        programs: vec![program],
                        bindings: vec![("bound_value".into(), 0)],
                    },
                },
            ],
            "project".into(),
            2,
        )
        .unwrap();
        let rows = RecordBatch::try_new(
            input,
            vec![Arc::new(UInt64Array::from(vec![Some(u64::MAX), None]))],
        )
        .unwrap();
        let result = graph
            .stage(&BTreeMap::from([(
                source(),
                vec![ChangeBatch::new(rows, Int64Array::from(vec![1, -1])).unwrap()],
            )]))
            .unwrap();
        let values = result[0]
            .rows
            .column(0)
            .as_any()
            .downcast_ref::<UInt64Array>()
            .unwrap();
        assert_eq!(values.value(0), u64::MAX);
        assert!(values.is_null(1));
        assert_eq!(result[0].weights.value(1), -1);
    }

    #[test]
    fn global_count_over_fanout_initializes_and_retracts_without_mutation() {
        let input = Arc::new(Schema::new(vec![Field::new(
            "value",
            DataType::UInt64,
            true,
        )]));
        let output = Arc::new(Schema::new(vec![Field::new(
            "count",
            DataType::Int64,
            false,
        )]));
        let graph = ArrowSchedule::new(
            vec![
                Node {
                    id: "scan".into(),
                    schema: input.clone(),
                    op: NodeOp::Scan(source()),
                },
                Node {
                    id: "union".into(),
                    schema: input.clone(),
                    op: NodeOp::UnionAll {
                        left: "scan".into(),
                        right: "scan".into(),
                    },
                },
                Node {
                    id: "count".into(),
                    schema: output,
                    op: NodeOp::GlobalCount {
                        input: "union".into(),
                        count_column: None,
                    },
                },
            ],
            "count".into(),
            3,
        )
        .unwrap();
        let (initial, state0) = graph
            .stage_counts(&BTreeMap::new(), &BTreeMap::new())
            .unwrap();
        assert_eq!(
            initial[0]
                .rows
                .column(0)
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap()
                .value(0),
            0
        );
        assert_eq!(initial[0].weights.value(0), 1);
        let rows = RecordBatch::try_new(
            input,
            vec![Arc::new(UInt64Array::from(vec![Some(u64::MAX)]))],
        )
        .unwrap();
        let changes = |weight| {
            BTreeMap::from([(
                source(),
                vec![ChangeBatch::new(rows.clone(), Int64Array::from(vec![weight])).unwrap()],
            )])
        };
        let (added, state1) = graph.stage_counts(&changes(1), &state0).unwrap();
        assert_eq!(state1["count"], 2);
        assert_eq!(added[0].weights.values().as_ref(), &[-1, 1]);
        let (removed, state2) = graph.stage_counts(&changes(-1), &state1).unwrap();
        assert_eq!(state2["count"], 0);
        assert_eq!(
            removed[0]
                .rows
                .column(0)
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap()
                .value(1),
            0
        );
        let err = graph
            .stage_counts(&changes(-1), &state2)
            .expect_err("negative count must fail stage_counts");
        assert!(
            err.contains("count") || err.contains("negative") || err.contains("underflow"),
            "unexpected: {err}"
        );
        assert_eq!(state2["count"], 0);
    }

    #[test]
    fn actual_source_root_stages_weight_and_real_partition_frontier() {
        use velorix_core::relation::{
            datafusion_schema_from_catalog, ArrowPhysicalTypeV1, RelationColumnV1,
            RelationOperationV1, RelationSemanticRoleV1, VelorixLogicalTypeV1,
            VelorixRelationSchemaV1, CATALOG_GENERIC_INCREMENTAL_ADAPTER_ID,
        };
        let schema = VelorixRelationSchemaV1 {
            relation_id: "physical-source".into(),
            relation_name: "physical_source".into(),
            relation_version: "v1".into(),
            columns: vec![
                RelationColumnV1 {
                    column_id: "value".into(),
                    name: "value".into(),
                    logical_type: VelorixLogicalTypeV1::Int64,
                    physical_arrow_type: ArrowPhysicalTypeV1::Int64,
                    nullable: false,
                    ordinal: 0,
                    semantic_role: RelationSemanticRoleV1::Value,
                },
                RelationColumnV1 {
                    column_id: "weight".into(),
                    name: "weight".into(),
                    logical_type: VelorixLogicalTypeV1::Int64,
                    physical_arrow_type: ArrowPhysicalTypeV1::Int64,
                    nullable: false,
                    ordinal: 1,
                    semantic_role: RelationSemanticRoleV1::Weight,
                },
            ],
            primary_key_column_ids: vec![],
            weight_column_id: "weight".into(),
            allowed_operations: vec![RelationOperationV1::Insert, RelationOperationV1::Delete],
            event_time_column_id: Some("value".into()),
        };
        let catalog = VelorixRelationCatalogV1::from_relation_schema(
            schema,
            CATALOG_GENERIC_INCREMENTAL_ADAPTER_ID.into(),
        )
        .unwrap();
        let batch = RecordBatch::try_new(
            datafusion_schema_from_catalog(&catalog).unwrap(),
            vec![
                Arc::new(Int64Array::from(vec![7, 7])),
                Arc::new(Int64Array::from(vec![1, -1])),
            ],
        )
        .unwrap();
        let input = RelationInputBatch::source_relation(
            "physical-source".into(),
            "v1".into(),
            "source-stream".into(),
            2,
            catalog.schema_fingerprint.to_string(),
            0,
            2,
            Some(velorix_core::standing_program::InputEventTimeWatermark {
                stream_id: "source-stream".into(),
                partition_id: 2,
                event_time_column_id: "value".into(),
                max_observed_event_time_ns: 7,
                watermark_ns: 6,
            }),
            vec![batch],
        );
        let staged = stage_real_roots(
            std::slice::from_ref(&catalog),
            std::slice::from_ref(&input),
            &[],
            &[],
            Default::default(),
        )
        .unwrap();
        assert_eq!(staged.frontiers.len(), 1);
        assert_eq!(staged.frontiers[0].relation_id, "physical-source");
        assert_eq!(staged.frontiers[0].stream_id, "source-stream");
        assert_eq!(staged.frontiers[0].partition_id, 2);
        assert_eq!(staged.frontiers[0].committed_offset_exclusive, 2);
        let source = SourceId {
            relation_id: "physical-source".into(),
            relation_version: "v1".into(),
            schema_fingerprint: catalog.schema_fingerprint.to_string(),
        };
        assert_eq!(staged.inputs[&source][0].rows.num_columns(), 1);
        assert_eq!(staged.inputs[&source][0].weights.value(1), -1);
        let original = staged.frontiers.clone();
        assert!(stage_real_roots(
            std::slice::from_ref(&catalog),
            std::slice::from_ref(&input),
            &original,
            &[],
            Default::default(),
        )
        .is_err());
        assert_eq!(original[0].committed_offset_exclusive, 2);
        let input_schema = staged.inputs[&source][0].rows.schema();
        let count_schema = Arc::new(Schema::new(vec![Field::new(
            "count",
            DataType::Int64,
            false,
        )]));
        let graph = ArrowSchedule::new(
            vec![
                Node {
                    id: "scan".into(),
                    schema: input_schema,
                    op: NodeOp::Scan(source.clone()),
                },
                Node {
                    id: "count".into(),
                    schema: count_schema,
                    op: NodeOp::GlobalCount {
                        input: "scan".into(),
                        count_column: None,
                    },
                },
            ],
            "count".into(),
            2,
        )
        .unwrap();
        let key = EpochIdempotencyKey::new("epoch-1").unwrap();
        let engine = ArrowDag {
            schedule: graph,
            catalogs: vec![catalog.clone()],
            plan_hash: "source-test-plan".into(),
            physical_hash: "source-test-physical".into(),
            limits: super::super::RuntimeResourceLimits::default(),
        };
        let previous = engine.initial_state().unwrap();
        let PreparedEpoch::Candidate(candidate) = engine
            .prepare_epoch(&previous, 1, &key, std::slice::from_ref(&input))
            .unwrap()
        else {
            panic!("first epoch must be staged")
        };
        let (next, output) = candidate.into_parts();
        assert_eq!(next.frontiers[0].committed_offset_exclusive, 2);
        assert_eq!(next.event_frontiers[0].watermark_ns, 6);
        assert_eq!(next.counts["count"], 0);
        assert!(output.is_empty());
        let next = engine
            .restore_state(&engine.encode_state(&next).unwrap())
            .unwrap();
        assert_eq!(next.event_frontiers[0].watermark_ns, 6);
        assert_eq!(
            engine.output_bag(&next).unwrap()[0]
                .rows
                .column(0)
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap()
                .value(0),
            0
        );
        assert!(matches!(
            engine
                .prepare_epoch(&next, 1, &key, std::slice::from_ref(&input))
                .unwrap(),
            PreparedEpoch::Replay
        ));
        assert!(engine
            .prepare_epoch(
                &next,
                2,
                &EpochIdempotencyKey::new("stale-offset").unwrap(),
                std::slice::from_ref(&input)
            )
            .is_err());
        let mut regressed = input.clone();
        regressed.start_offset_inclusive = 2;
        regressed.end_offset_exclusive = 4;
        let watermark = regressed.event_time_watermark.as_mut().unwrap();
        watermark.max_observed_event_time_ns = 6;
        watermark.watermark_ns = 5;
        assert!(engine
            .prepare_epoch(
                &next,
                2,
                &EpochIdempotencyKey::new("stale-watermark").unwrap(),
                &[regressed]
            )
            .is_err());
        assert_eq!(next.event_frontiers[0].watermark_ns, 6);
        let invalid_batch = RecordBatch::try_new(
            datafusion_schema_from_catalog(&catalog).unwrap(),
            vec![
                Arc::new(Int64Array::from(vec![99])),
                Arc::new(Int64Array::from(vec![-1])),
            ],
        )
        .unwrap();
        let invalid_input = RelationInputBatch::source_relation(
            "physical-source".into(),
            "v1".into(),
            "source-stream".into(),
            2,
            catalog.schema_fingerprint.to_string(),
            2,
            3,
            None,
            vec![invalid_batch],
        );
        assert!(engine
            .prepare_epoch(
                &next,
                2,
                &EpochIdempotencyKey::new("epoch-2").unwrap(),
                &[invalid_input],
            )
            .is_err());
        assert_eq!(next.epoch, 1);
        assert_eq!(next.frontiers[0].committed_offset_exclusive, 2);
        assert_eq!(next.counts["count"], 0);
    }

    #[test]
    fn source_bag_retraction_checks_exact_arrow_row_bits_without_mutating_old_state() {
        use arrow::array::Float64Array;
        use velorix_core::relation::{
            datafusion_schema_from_catalog, ArrowPhysicalTypeV1, RelationColumnV1,
            RelationOperationV1, RelationSemanticRoleV1, VelorixLogicalTypeV1,
            VelorixRelationSchemaV1, CATALOG_GENERIC_INCREMENTAL_ADAPTER_ID,
        };
        let column =
            |id: &str, name: &str, ordinal, logical_type, physical_arrow_type, semantic_role| {
                RelationColumnV1 {
                    column_id: id.into(),
                    name: name.into(),
                    logical_type,
                    physical_arrow_type,
                    nullable: false,
                    ordinal,
                    semantic_role,
                }
            };
        let catalog = VelorixRelationCatalogV1::from_relation_schema(
            VelorixRelationSchemaV1 {
                relation_id: "bit-source".into(),
                relation_name: "bit_source".into(),
                relation_version: "v1".into(),
                columns: vec![
                    column(
                        "column-17",
                        "float",
                        0,
                        VelorixLogicalTypeV1::Float64,
                        ArrowPhysicalTypeV1::Float64,
                        RelationSemanticRoleV1::Value,
                    ),
                    column(
                        "column-42",
                        "id",
                        1,
                        VelorixLogicalTypeV1::UInt64,
                        ArrowPhysicalTypeV1::UInt64,
                        RelationSemanticRoleV1::Value,
                    ),
                    column(
                        "hidden-weight",
                        "weight",
                        2,
                        VelorixLogicalTypeV1::Int64,
                        ArrowPhysicalTypeV1::Int64,
                        RelationSemanticRoleV1::Weight,
                    ),
                ],
                primary_key_column_ids: vec![],
                weight_column_id: "hidden-weight".into(),
                allowed_operations: vec![RelationOperationV1::Insert, RelationOperationV1::Delete],
                event_time_column_id: None,
            },
            CATALOG_GENERIC_INCREMENTAL_ADAPTER_ID.into(),
        )
        .unwrap();
        let physical = datafusion_schema_from_catalog(&catalog).unwrap();
        let schema = Arc::new(physical.project(&[0, 1]).unwrap());
        let source = SourceId {
            relation_id: "bit-source".into(),
            relation_version: "v1".into(),
            schema_fingerprint: catalog.schema_fingerprint.to_string(),
        };
        let schedule = ArrowSchedule::new(
            vec![Node {
                id: "scan".into(),
                schema,
                op: NodeOp::Scan(source.clone()),
            }],
            "scan".into(),
            1,
        )
        .unwrap();
        let engine = ArrowDag {
            schedule,
            catalogs: vec![catalog.clone()],
            plan_hash: "bit-plan".into(),
            physical_hash: "bit-physical".into(),
            limits: super::super::RuntimeResourceLimits::default(),
        };
        let nan = f64::from_bits(0x7ff8_0000_0000_0123);
        let batch = |start: u64, values: Vec<f64>, weight: Vec<i64>| {
            let count = values.len();
            let rows = RecordBatch::try_new(
                physical.clone(),
                vec![
                    Arc::new(Float64Array::from(values)),
                    Arc::new(UInt64Array::from(vec![u64::MAX; count])),
                    Arc::new(Int64Array::from(weight)),
                ],
            )
            .unwrap();
            RelationInputBatch::source_relation(
                "bit-source".into(),
                "v1".into(),
                "bit-stream".into(),
                0,
                catalog.schema_fingerprint.to_string(),
                start,
                start + count as u64,
                None,
                vec![rows],
            )
        };
        let initial = engine.initial_state().unwrap();
        let PreparedEpoch::Candidate(candidate) = engine
            .prepare_epoch(
                &initial,
                1,
                &EpochIdempotencyKey::new("bits-1").unwrap(),
                &[batch(0, vec![-0.0, 0.0, nan], vec![1, 1, 1])],
            )
            .unwrap()
        else {
            panic!("expected candidate")
        };
        let first = candidate.into_parts().0;
        assert_eq!(first.sources[&source].len(), 3);
        let restored = engine
            .restore_state(&engine.encode_state(&first).unwrap())
            .unwrap();
        let rows = engine.output_bag(&restored).unwrap();
        let bits: BTreeSet<_> = rows
            .iter()
            .flat_map(|batch| {
                let flags = batch
                    .rows
                    .column(1)
                    .as_any()
                    .downcast_ref::<UInt64Array>()
                    .unwrap();
                let floats = batch
                    .rows
                    .column(0)
                    .as_any()
                    .downcast_ref::<Float64Array>()
                    .unwrap();
                (0..batch.rows.num_rows()).map(move |row| {
                    assert_eq!(flags.value(row), u64::MAX);
                    floats.value(row).to_bits()
                })
            })
            .collect();
        assert_eq!(
            bits,
            BTreeSet::from([(-0.0_f64).to_bits(), 0.0_f64.to_bits(), nan.to_bits()])
        );
        assert!(engine
            .prepare_epoch(
                &restored,
                2,
                &EpochIdempotencyKey::new("bits-2").unwrap(),
                &[batch(3, vec![42.0], vec![-1])]
            )
            .is_err());
        assert_eq!(restored.sources[&source].len(), 3);
        assert_eq!(restored.input_frontiers()[0].committed_offset_exclusive, 3);
        let PreparedEpoch::Candidate(candidate) = engine
            .prepare_epoch(
                &restored,
                2,
                &EpochIdempotencyKey::new("bits-2").unwrap(),
                &[batch(3, vec![-0.0], vec![-1])],
            )
            .unwrap()
        else {
            panic!("expected candidate")
        };
        let second = candidate.into_parts().0;
        assert_eq!(second.sources[&source].len(), 2);
        assert_eq!(first.sources[&source].len(), 3);
        let restored_second = engine
            .restore_state(&engine.encode_state(&second).unwrap())
            .unwrap();
        assert_eq!(restored_second.sources[&source].len(), 2);
    }

    #[test]
    fn core_scan_binds_column_ids_not_sql_names_and_hides_only_actual_weight() {
        use velorix_core::relation::{
            datafusion_schema_from_catalog, ArrowPhysicalTypeV1, RelationColumnV1,
            RelationOperationV1, RelationSemanticRoleV1, VelorixLogicalTypeV1,
            VelorixRelationSchemaV1, CATALOG_GENERIC_INCREMENTAL_ADAPTER_ID,
        };
        use velorix_core::view_contract::{ColumnSchema, RelationSchema, SqlDataType};
        use velorix_core::view_plan::generic_dag::plan_generic_dag;
        let relation = VelorixRelationSchemaV1 {
            relation_id: "physical_source".into(),
            relation_name: "physical_source".into(),
            relation_version: "v1".into(),
            columns: vec![
                RelationColumnV1 {
                    column_id: "internal_first".into(),
                    name: "sql_value".into(),
                    logical_type: VelorixLogicalTypeV1::Int64,
                    physical_arrow_type: ArrowPhysicalTypeV1::Int64,
                    nullable: false,
                    ordinal: 0,
                    semantic_role: RelationSemanticRoleV1::Value,
                },
                RelationColumnV1 {
                    column_id: "visible_other".into(),
                    name: "weight".into(),
                    logical_type: VelorixLogicalTypeV1::Int64,
                    physical_arrow_type: ArrowPhysicalTypeV1::Int64,
                    nullable: false,
                    ordinal: 1,
                    semantic_role: RelationSemanticRoleV1::Value,
                },
                RelationColumnV1 {
                    column_id: "hidden_diff".into(),
                    name: "actual_delta".into(),
                    logical_type: VelorixLogicalTypeV1::Int64,
                    physical_arrow_type: ArrowPhysicalTypeV1::Int64,
                    nullable: false,
                    ordinal: 2,
                    semantic_role: RelationSemanticRoleV1::Weight,
                },
            ],
            primary_key_column_ids: vec![],
            weight_column_id: "hidden_diff".into(),
            allowed_operations: vec![RelationOperationV1::Insert, RelationOperationV1::Delete],
            event_time_column_id: None,
        };
        let catalog = VelorixRelationCatalogV1::from_relation_schema(
            relation,
            CATALOG_GENERIC_INCREMENTAL_ADAPTER_ID.into(),
        )
        .unwrap();
        let output = RelationSchema {
            relation_id: "out".into(),
            relation_name: "out".into(),
            relation_version: "v1".into(),
            schema_fingerprint: "out-schema".into(),
            columns: vec![
                ColumnSchema {
                    name: "x".into(),
                    data_type: SqlDataType::Int64,
                    nullable: false,
                },
                ColumnSchema {
                    name: "y".into(),
                    data_type: SqlDataType::Int64,
                    nullable: false,
                },
            ],
            primary_key: vec![],
        };
        let sql =
            "SELECT d.x, d.y FROM (SELECT sql_value AS x, weight AS y FROM physical_source) d";
        let plan = plan_generic_dag(sql, std::slice::from_ref(&catalog), &output).unwrap();
        let logical = velorix_core::view_plan::generic_dag::lower_native_dag_to_logical_plan(
            sql,
            std::slice::from_ref(&catalog),
            &output,
        )
        .unwrap();
        let limits = super::super::RuntimeResourceLimits {
            max_expansion_rows: 16,
            ..Default::default()
        };
        assert!(ArrowSchedule::from_attested_logical_plan(
            &logical,
            std::slice::from_ref(&catalog),
            &output,
            limits,
        )
        .is_ok());
        let mut wrong_output = output.clone();
        wrong_output.columns[0].nullable = true;
        assert!(ArrowSchedule::from_attested_logical_plan(
            &logical,
            std::slice::from_ref(&catalog),
            &wrong_output,
            limits,
        )
        .is_err());
        let mut wrong_logical = logical.clone();
        wrong_logical.view_sql = "SELECT 1".into();
        assert!(ArrowSchedule::from_attested_logical_plan(
            &wrong_logical,
            std::slice::from_ref(&catalog),
            &output,
            limits,
        )
        .is_err());
        let graph = ArrowSchedule::from_core_plan(
            &plan,
            sql,
            std::slice::from_ref(&catalog),
            &output,
            limits,
        )
        .unwrap();
        let mut forged = plan.clone();
        let scan = forged
            .nodes
            .iter_mut()
            .find(|node| {
                matches!(
                    &node.kind,
                    velorix_core::view_plan::generic_dag::GenericDagNodeKindV1::Scan { .. }
                )
            })
            .unwrap();
        let velorix_core::view_plan::generic_dag::GenericDagNodeKindV1::Scan {
            source_column_ids,
            ..
        } = &mut scan.kind
        else {
            unreachable!()
        };
        source_column_ids[0] = "sql_value".into();
        assert!(ArrowSchedule::from_core_plan(
            &forged,
            sql,
            std::slice::from_ref(&catalog),
            &output,
            limits
        )
        .is_err());
        assert!(ArrowSchedule::from_core_plan(
            &plan,
            "SELECT 1",
            std::slice::from_ref(&catalog),
            &output,
            limits
        )
        .is_err());
        let batch = RecordBatch::try_new(
            datafusion_schema_from_catalog(&catalog).unwrap(),
            vec![
                Arc::new(Int64Array::from(vec![7, 7])),
                Arc::new(Int64Array::from(vec![99, 99])),
                Arc::new(Int64Array::from(vec![1, -1])),
            ],
        )
        .unwrap();
        let input = RelationInputBatch::source_relation(
            "physical_source".into(),
            "v1".into(),
            "source-stream".into(),
            0,
            catalog.schema_fingerprint.to_string(),
            0,
            2,
            None,
            vec![batch],
        );
        let roots = stage_real_roots(
            std::slice::from_ref(&catalog),
            &[input],
            &[],
            &[],
            Default::default(),
        )
        .unwrap();
        let result = graph.stage(&roots.inputs).unwrap();
        assert_eq!(result[0].rows.num_columns(), 2);
        assert_eq!(result[0].rows.schema().field(0).name(), "x");
        assert_eq!(result[0].rows.schema().field(1).name(), "y");
        assert_eq!(
            result[0]
                .rows
                .column(1)
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap()
                .value(0),
            99
        );
        assert_eq!(result[0].weights.value(1), -1);
    }
}

// Bit-preserving cells used by the typed checkpoint envelope. Floating point is
// represented as its integer bits because ArrowState rejects non-finite floats.
#[derive(Clone, Debug, Eq, PartialEq, serde::Serialize, serde::Deserialize)]
enum StoredCell {
    Null,
    Bool(bool),
    Signed(i64),
    Unsigned(u64),
    Float32(u32),
    Float64(u64),
    Decimal(i128),
    Text(String),
    List(Vec<StoredCell>),
    Bytes(Vec<u8>),
}

fn is_binary(ty: &DataType) -> bool {
    matches!(ty, DataType::Binary | DataType::FixedSizeBinary(_))
}

pub(super) fn binary_value(array: &dyn Array, row: usize) -> Result<&[u8], String> {
    if row >= array.len() || array.is_null(row) {
        return Err("missing binary value".into());
    }
    match array.data_type() {
        DataType::Binary => array
            .as_any()
            .downcast_ref::<BinaryArray>()
            .map(|a| a.value(row)),
        DataType::FixedSizeBinary(width) if *width > 0 => array
            .as_any()
            .downcast_ref::<FixedSizeBinaryArray>()
            .map(|a| a.value(row))
            .filter(|bytes| bytes.len() == *width as usize),
        _ => None,
    }
    .ok_or_else(|| "invalid binary array or width".into())
}

fn store_cell(value: RuntimeScalarValue) -> StoredCell {
    use RuntimeScalarValue as V;
    match value {
        V::Null(_) => StoredCell::Null,
        V::Boolean(v) => StoredCell::Bool(v),
        V::Int8(v) => StoredCell::Signed(v.into()),
        V::Int16(v) => StoredCell::Signed(v.into()),
        V::Int32(v) => StoredCell::Signed(v.into()),
        V::Int64(v) => StoredCell::Signed(v),
        V::UInt8(v) => StoredCell::Unsigned(v.into()),
        V::UInt16(v) => StoredCell::Unsigned(v.into()),
        V::UInt32(v) => StoredCell::Unsigned(v.into()),
        V::UInt64(v) => StoredCell::Unsigned(v),
        V::Float32(v) => StoredCell::Float32(v.to_bits()),
        V::Float64(v) => StoredCell::Float64(v.to_bits()),
        V::Decimal128 { unscaled, .. } => StoredCell::Decimal(unscaled),
        V::Utf8(v) => StoredCell::Text(v),
        V::Date32(v) => StoredCell::Signed(v.into()),
        V::TimestampNanosecond(v) => StoredCell::Signed(v),
    }
}

fn load_cell(
    cell: &StoredCell,
    field: &arrow::datatypes::Field,
) -> Result<RuntimeScalarValue, String> {
    use RuntimeScalarTypeV1 as T;
    use RuntimeScalarValue as V;
    let ty = storage_scalar_type(field.data_type())?;
    if matches!(cell, StoredCell::Null) {
        return if field.is_nullable() {
            Ok(V::Null(ty))
        } else {
            Err("null in non-null field".into())
        };
    }
    Ok(match (cell, ty) {
        (StoredCell::Bool(v), T::Boolean) => V::Boolean(*v),
        (StoredCell::Signed(v), T::Int8) => V::Int8(i8::try_from(*v).map_err(|e| e.to_string())?),
        (StoredCell::Signed(v), T::Int16) => {
            V::Int16(i16::try_from(*v).map_err(|e| e.to_string())?)
        }
        (StoredCell::Signed(v), T::Int32) => {
            V::Int32(i32::try_from(*v).map_err(|e| e.to_string())?)
        }
        (StoredCell::Signed(v), T::Int64) => V::Int64(*v),
        (StoredCell::Unsigned(v), T::UInt8) => {
            V::UInt8(u8::try_from(*v).map_err(|e| e.to_string())?)
        }
        (StoredCell::Unsigned(v), T::UInt16) => {
            V::UInt16(u16::try_from(*v).map_err(|e| e.to_string())?)
        }
        (StoredCell::Unsigned(v), T::UInt32) => {
            V::UInt32(u32::try_from(*v).map_err(|e| e.to_string())?)
        }
        (StoredCell::Unsigned(v), T::UInt64) => V::UInt64(*v),
        (StoredCell::Float32(v), T::Float32) => V::Float32(f32::from_bits(*v)),
        (StoredCell::Float64(v), T::Float64) => V::Float64(f64::from_bits(*v)),
        (StoredCell::Decimal(v), T::Decimal128 { scale, .. }) => V::Decimal128 {
            unscaled: *v,
            scale,
        },
        (StoredCell::Text(v), T::Utf8) => V::Utf8(v.clone()),
        (StoredCell::Signed(v), T::Date32) => {
            V::Date32(i32::try_from(*v).map_err(|e| e.to_string())?)
        }
        (StoredCell::Signed(v), T::TimestampNanosecond) => V::TimestampNanosecond(*v),
        _ => return Err("checkpoint cell type mismatch".into()),
    })
}

fn stored_cell_at(array: &dyn Array, row: usize) -> Result<StoredCell, String> {
    if let DataType::Struct(fields) = array.data_type() {
        let parent = array
            .as_any()
            .downcast_ref::<StructArray>()
            .filter(|a| row < a.len())
            .ok_or("invalid struct row")?;
        // Child slots under a NULL parent are undefined, not part of its key.
        // The attested field fixes the tuple's arity and child types, so the
        // existing length-prefixed sequence key is unambiguous at this ordinal.
        if parent.is_null(row) {
            return Ok(StoredCell::Null);
        }
        let mut children = Vec::with_capacity(fields.len());
        for (child, column) in fields.iter().zip(parent.columns()) {
            let cell = store_cell(arrow_scalar(column.as_ref(), row)?);
            if !child.is_nullable() && matches!(cell, StoredCell::Null) {
                return Err("null in non-null struct child".into());
            }
            children.push(cell);
        }
        return Ok(StoredCell::List(children));
    }
    if is_binary(array.data_type()) {
        if row < array.len() && array.is_null(row) {
            return Ok(StoredCell::Null);
        }
        return Ok(StoredCell::Bytes(binary_value(array, row)?.to_vec()));
    }
    if !matches!(array.data_type(), DataType::List(_)) {
        return arrow_scalar(array, row).map(store_cell);
    }
    let list = array
        .as_any()
        .downcast_ref::<ListArray>()
        .filter(|list| row < list.len())
        .ok_or("invalid list row")?;
    if list.is_null(row) {
        return Ok(StoredCell::Null);
    }
    let offsets = list.value_offsets();
    let range = offsets[row] as usize..offsets[row + 1] as usize;
    let mut children = Vec::with_capacity(range.len());
    for i in range {
        children.push(stored_cell_at(list.values().as_ref(), i)?);
    }
    Ok(StoredCell::List(children))
}

// Replay starts with stored cells, not Arrow buffers. Account for the same
// expansion as expanded_cell_bytes before rebuilding a row or its exact key.
fn replay_cell_bytes(cell: &StoredCell) -> Result<usize, String> {
    match cell {
        StoredCell::List(items) => items.iter().try_fold(CELL_AND_KEY_BYTES, |bytes, item| {
            bytes
                .checked_add(replay_cell_bytes(item)?)
                .ok_or_else(|| "list storage overflow".into())
        }),
        StoredCell::Text(_) | StoredCell::Bytes(_) => estimate_cell_bytes(cell)
            .saturating_sub(std::mem::size_of::<StoredCell>())
            .checked_mul(2)
            .and_then(|bytes| bytes.checked_add(CELL_AND_KEY_BYTES))
            .ok_or_else(|| "list storage overflow".into()),
        _ => Ok(CELL_AND_KEY_BYTES),
    }
}

fn stored_cells_at(batch: &RecordBatch, row: usize) -> Result<Vec<StoredCell>, String> {
    batch
        .columns()
        .iter()
        .map(|column| stored_cell_at(column.as_ref(), row))
        .collect()
}

fn stored_array<'a>(
    cells: impl Iterator<Item = &'a StoredCell>,
    field: &Field,
) -> Result<ArrayRef, String> {
    if let DataType::Struct(fields) = field.data_type() {
        validate_struct_fields(fields)?;
        let rows = cells
            .map(|cell| match cell {
                StoredCell::Null if field.is_nullable() => Ok(None),
                StoredCell::List(items) if items.len() == fields.len() => {
                    Ok(Some(items.as_slice()))
                }
                _ => Err("checkpoint struct cell mismatch"),
            })
            .collect::<Result<Vec<_>, _>>()?;
        let mut columns = Vec::with_capacity(fields.len());
        for (i, child) in fields.iter().enumerate() {
            // Required children may have null slots only where the parent is
            // null. Check present rows against the original field first.
            let ty = scalar_type(child.data_type())?;
            let values = rows
                .iter()
                .map(|row| match row {
                    Some(items) => load_cell(&items[i], child),
                    None => Ok(RuntimeScalarValue::Null(ty)),
                })
                .collect::<Result<Vec<_>, _>>()?;
            let storage = child.as_ref().clone().with_nullable(true);
            columns.push(scalar_array(&values, &storage)?);
        }
        let nulls = rows
            .iter()
            .any(Option::is_none)
            .then(|| NullBuffer::from(rows.iter().map(Option::is_some).collect::<Vec<_>>()));
        let array = StructArray::try_new(fields.clone(), columns, nulls)
            .map_err(|error| error.to_string())?;
        return Ok(Arc::new(array));
    }
    if is_binary(field.data_type()) {
        let mut variable = BinaryBuilder::new();
        let mut fixed = match field.data_type() {
            DataType::FixedSizeBinary(width) if *width > 0 => {
                Some(FixedSizeBinaryBuilder::with_capacity(0, *width))
            }
            DataType::Binary => None,
            _ => return Err("invalid fixed binary width".into()),
        };
        for cell in cells {
            match (cell, &mut fixed) {
                (StoredCell::Null, Some(builder)) if field.is_nullable() => builder.append_null(),
                (StoredCell::Null, None) if field.is_nullable() => variable.append_null(),
                (StoredCell::Bytes(bytes), Some(builder)) => {
                    builder.append_value(bytes).map_err(|e| e.to_string())?;
                }
                (StoredCell::Bytes(bytes), None) => variable.append_value(bytes),
                _ => return Err("invalid binary checkpoint cell".into()),
            }
        }
        return Ok(match fixed {
            Some(mut builder) => Arc::new(builder.finish()),
            None => Arc::new(variable.finish()),
        });
    }
    let DataType::List(child) = field.data_type() else {
        let scalars = cells
            .map(|cell| load_cell(cell, field))
            .collect::<Result<Vec<_>, _>>()?;
        return scalar_array(&scalars, field);
    };
    validate_list_type(field.data_type())?;
    let mut offsets = vec![0i32];
    let mut valid = Vec::new();
    let mut children = Vec::new();
    for cell in cells {
        match cell {
            StoredCell::Null if field.is_nullable() => valid.push(false),
            StoredCell::List(items) => {
                let end = children
                    .len()
                    .checked_add(items.len())
                    .ok_or("list length overflow")?;
                i32::try_from(end).map_err(|_| "list offset overflow")?;
                children.extend(items.iter());
                valid.push(true);
            }
            _ => return Err("checkpoint list cell mismatch".into()),
        }
        offsets.push(children.len() as i32);
    }
    let values = stored_array(children.into_iter(), child)?;
    let nulls = valid.contains(&false).then(|| NullBuffer::from(valid));
    let list = ListArray::try_new(
        child.clone(),
        OffsetBuffer::new(offsets.into()),
        values,
        nulls,
    )
    .map_err(|e| e.to_string())?;
    Ok(Arc::new(list))
}

#[derive(Clone, Debug, Eq, PartialEq, serde::Serialize, serde::Deserialize)]
struct StoredRow {
    cells: Vec<StoredCell>,
    count: i64,
}

type RowBag = BTreeMap<Vec<u8>, StoredRow>;
#[derive(Clone, Debug, Default, Eq, PartialEq)]
struct AlgebraicGroupAcc {
    key_cells: Vec<StoredCell>,
    total_rows: i128,
    nonnull: Vec<i128>,
    sums: Vec<i128>,
    extrema: Vec<BTreeMap<i64, i128>>,
}

#[derive(Clone, Debug, Default, Eq, PartialEq, serde::Serialize, serde::Deserialize)]
struct GroupBag {
    rows: RowBag,
    extrema: Vec<BTreeMap<i64, i128>>,
    #[serde(skip)]
    algebraic: Option<AlgebraicGroupAcc>,
}
type GroupState = BTreeMap<Vec<u8>, GroupBag>;
type BucketedGroupState = BTreeMap<GroupBucketKey, Arc<GroupState>>;
type BucketedRowBag = BTreeMap<GroupBucketKey, Arc<RowBag>>;

const OUTPUT_BATCH_CHUNK_ROWS: usize = 4_096;

fn stored_columns(rows: &[&StoredRow], schema: &SchemaRef) -> Result<Vec<ArrayRef>, String> {
    if rows
        .iter()
        .any(|row| row.cells.len() != schema.fields().len() || row.count <= 0)
    {
        return Err("invalid checkpoint row".into());
    }
    schema
        .fields()
        .iter()
        .enumerate()
        .map(|(i, field)| stored_array(rows.iter().map(|row| &row.cells[i]), field))
        .collect()
}

fn rows_to_change_batches(
    rows: &[&StoredRow],
    schema: &SchemaRef,
    max_bytes: usize,
) -> Result<Vec<ChangeBatch>, String> {
    if rows.is_empty() {
        return Ok(Vec::new());
    }
    preflight_fixed_binary(schema, rows.len(), max_bytes, false)?;
    let mut batches = Vec::with_capacity(rows.len().div_ceil(OUTPUT_BATCH_CHUNK_ROWS));
    let mut total_bytes = 0usize;
    for chunk in rows.chunks(OUTPUT_BATCH_CHUNK_ROWS) {
        if schema
            .fields()
            .iter()
            .any(|f| matches!(f.data_type(), DataType::List(_)))
        {
            for row in chunk {
                for cell in &row.cells {
                    if matches!(cell, StoredCell::List(_)) {
                        total_bytes = total_bytes
                            .checked_add(estimate_cell_bytes(cell))
                            .filter(|n| *n <= max_bytes)
                            .ok_or("snapshot byte limit")?;
                    }
                }
            }
        }
        let columns = stored_columns(chunk, schema)?;
        for array in &columns {
            total_bytes = total_bytes
                .checked_add(array.get_array_memory_size())
                .filter(|n| *n <= max_bytes)
                .ok_or("snapshot byte limit")?;
        }
        let weights: Vec<i64> = chunk.iter().map(|r| r.count).collect();
        let batch = RecordBatch::try_new(schema.clone(), columns).map_err(|e| e.to_string())?;
        batches.push(ChangeBatch::new(batch, Int64Array::from(weights))?);
    }
    Ok(batches)
}

fn row_batch(row: &StoredRow, schema: &SchemaRef) -> Result<RecordBatch, String> {
    let arrays = stored_columns(&[row], schema)?;
    RecordBatch::try_new(schema.clone(), arrays).map_err(|e| e.to_string())
}

fn canon_f32_bits(bits: u32) -> u32 {
    let f = f32::from_bits(bits);
    if f.is_nan() {
        f32::NAN.to_bits()
    } else if f == 0.0 {
        0.0f32.to_bits()
    } else {
        bits
    }
}

fn canon_f64_bits(bits: u64) -> u64 {
    let f = f64::from_bits(bits);
    if f.is_nan() {
        f64::NAN.to_bits()
    } else if f == 0.0 {
        0.0f64.to_bits()
    } else {
        bits
    }
}

fn append_cell_key(out: &mut Vec<u8>, cell: &StoredCell, canonical_float: bool) {
    match cell {
        StoredCell::Null => out.push(0),
        StoredCell::Bool(v) => {
            out.push(1);
            out.push(u8::from(*v));
        }
        StoredCell::Signed(v) => {
            out.push(2);
            out.extend_from_slice(&v.to_le_bytes());
        }
        StoredCell::Unsigned(v) => {
            out.push(3);
            out.extend_from_slice(&v.to_le_bytes());
        }
        StoredCell::Float32(v) => {
            out.push(4);
            let bits = if canonical_float {
                canon_f32_bits(*v)
            } else {
                *v
            };
            out.extend_from_slice(&bits.to_le_bytes());
        }
        StoredCell::Float64(v) => {
            out.push(5);
            let bits = if canonical_float {
                canon_f64_bits(*v)
            } else {
                *v
            };
            out.extend_from_slice(&bits.to_le_bytes());
        }
        StoredCell::Decimal(v) => {
            out.push(6);
            out.extend_from_slice(&v.to_le_bytes());
        }
        StoredCell::Text(v) => {
            out.push(7);
            out.extend_from_slice(&(v.len() as u64).to_le_bytes());
            out.extend_from_slice(v.as_bytes());
        }
        StoredCell::Bytes(v) => {
            out.push(9);
            out.extend_from_slice(&(v.len() as u64).to_le_bytes());
            out.extend_from_slice(v);
        }
        StoredCell::List(items) => {
            out.push(8);
            out.extend_from_slice(&(items.len() as u64).to_le_bytes());
            for item in items {
                append_cell_key(out, item, canonical_float);
            }
        }
    }
}

fn row_key_mode(batch: &RecordBatch, row: usize, canonical_float: bool) -> Result<Vec<u8>, String> {
    let mut out = Vec::new();
    for column in batch.columns() {
        let cell = if canonical_float {
            // Group keys remain scalar-only; lists only have exact bag identity.
            store_cell(arrow_scalar(column.as_ref(), row)?)
        } else {
            stored_cell_at(column.as_ref(), row)?
        };
        append_cell_key(&mut out, &cell, canonical_float);
    }
    Ok(out)
}

fn row_key(batch: &RecordBatch, row: usize) -> Result<Vec<u8>, String> {
    row_key_mode(batch, row, false)
}

fn group_row_key(batch: &RecordBatch, row: usize) -> Result<Vec<u8>, String> {
    row_key_mode(batch, row, true)
}

fn apply_bag(
    bag: &mut RowBag,
    batches: &[ChangeBatch],
    limits: super::RuntimeResourceLimits,
) -> Result<(), String> {
    let mut pending = BTreeMap::<Vec<u8>, (i128, Vec<StoredCell>)>::new();
    let mut rows = 0usize;
    let mut bytes = 0usize;
    for batch in batches {
        ChangeBatch::new(batch.rows.clone(), batch.weights.clone())?;
        rows = rows
            .checked_add(batch.rows.num_rows())
            .ok_or("row limit overflow")?;
        for array in batch.rows.columns() {
            let cell_bytes = expanded_cell_bytes(array.as_ref())?;
            bytes = bytes
                .checked_add(array.get_array_memory_size())
                .and_then(|n| n.checked_add(cell_bytes))
                .ok_or("byte limit overflow")?;
        }
        if rows > limits.max_expansion_rows || bytes > limits.max_expansion_bytes {
            return Err("input expansion limit".into());
        }
        for index in 0..batch.rows.num_rows() {
            let cells = stored_cells_at(&batch.rows, index)?;
            let key = encode_stored_cells(&cells);
            let entry = pending.entry(key).or_insert((0, cells));
            entry.0 = entry
                .0
                .checked_add(i128::from(batch.weights.value(index)))
                .ok_or("weight overflow")?;
        }
    }
    for (key, (delta, cells)) in pending {
        let count = i128::from(bag.get(&key).map_or(0, |r| r.count))
            .checked_add(delta)
            .ok_or("weight overflow")?;
        if count < 0 {
            return Err("row retraction has no matching multiplicity".into());
        }
        if count == 0 {
            bag.remove(&key);
        } else {
            bag.insert(
                key,
                StoredRow {
                    cells,
                    count: i64::try_from(count).map_err(|_| "weight overflow")?,
                },
            );
        }
    }
    Ok(())
}

#[derive(Clone, Debug, Default, Eq, PartialEq)]
struct JoinState {
    left_by_key: BTreeMap<Vec<u8>, RowBag>,
    right_by_key: BTreeMap<Vec<u8>, RowBag>,
    null_left: RowBag,
    null_right: RowBag,
    // Derived only for LeftInMark. Cold summaries replace evicted index entries.
    in_mark_unmatched: BTreeSet<Vec<u8>>,
    in_mark_cold: BTreeMap<u16, InMarkCold>,
    in_mark_reads: BTreeMap<u16, Arc<InMarkRead>>,
}

#[derive(Clone, Debug, Default, Eq, PartialEq, serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct StoredJoinState {
    left: Vec<StoredRow>,
    right: Vec<StoredRow>,
}

const BAG_WEIGHT_COLUMN: &str = "__velorix_weight_v1";
const STATE_FORMAT_VERSION_V2: u32 = 2;
pub(super) const STATE_BUCKET_COUNT: u16 = 1024;
const WINDOW_GROUP_SUB_BUCKETS: u16 = 16;
const LEGACY_STATE_BUCKET_COUNT: u16 = 64;
const MAX_SPILL_BUCKETS_PER_EXPORT: usize = 256;
const MAX_COLD_EXPORT_BATCH_BYTES: usize = 16 * 1024 * 1024;
const MAX_COLD_EXPORT_OBJECTS: usize = 256;

#[derive(Clone, Copy, Debug, Eq, PartialEq, Ord, PartialOrd, Hash)]
enum GroupBucketKey {
    Hash(u16),
    Window { window_ns: i64, bucket: u16 },
}

fn default_legacy_state_bucket_count() -> u16 {
    LEGACY_STATE_BUCKET_COUNT
}

/// Newtype wrapper that forces Serde `serialize_bytes` / `visit_bytes` instead
/// of `Vec<u8>`'s default `serialize_seq` (which would create one 48 B ArrowState
/// tree node per byte).
#[derive(Clone, Debug, Default, Eq, PartialEq)]
struct IpcBytes(Vec<u8>);

impl serde::Serialize for IpcBytes {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.serialize_bytes(&self.0)
    }
}

impl<'de> serde::Deserialize<'de> for IpcBytes {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        struct Visitor;
        impl<'de> serde::de::Visitor<'de> for Visitor {
            type Value = IpcBytes;
            fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                f.write_str("raw IPC bytes")
            }
            fn visit_bytes<E: serde::de::Error>(self, v: &[u8]) -> Result<Self::Value, E> {
                Ok(IpcBytes(v.to_vec()))
            }
            fn visit_byte_buf<E: serde::de::Error>(self, v: Vec<u8>) -> Result<Self::Value, E> {
                Ok(IpcBytes(v))
            }
        }
        deserializer.deserialize_byte_buf(Visitor)
    }
}

#[derive(Clone, Debug, Default, Eq, PartialEq, serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct ColumnarBagV2 {
    ipc: IpcBytes,
    rows: u64,
    uncompressed_bytes: u64,
}

#[derive(Clone, Debug, Eq, PartialEq, serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct StoredGroupMetaV2 {
    key: IpcBytes,
    row_count: u64,
    extrema: Vec<BTreeMap<i64, i128>>,
}

#[derive(Clone, Debug, Default, Eq, PartialEq, serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct StoredGroupStateV2 {
    rows: ColumnarBagV2,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    groups: Vec<StoredGroupMetaV2>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    meta_ipc: Option<ColumnarBagV2>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    extrema_ipc: Option<ColumnarBagV2>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    algebraic_ipc: Option<ColumnarBagV2>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    alg_extrema_ipc: Option<ColumnarBagV2>,
}

#[derive(Clone, Debug, Default, Eq, PartialEq, serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct StoredJoinStateV2 {
    left: ColumnarBagV2,
    right: ColumnarBagV2,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    in_mark_cold: BTreeMap<u16, InMarkCold>,
}

#[derive(Clone, Debug, Default, Eq, PartialEq, serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct StoredWatermarkGateStateV2 {
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    held_by_end: BTreeMap<i64, ColumnarBagV2>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    released_by_end: BTreeMap<i64, ColumnarBagV2>,
}

#[derive(Clone, Debug, Eq, PartialEq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "snake_case")]
enum ColdChunkKindV1 {
    WatermarkGateReleased {
        node_id: String,
        window_end_ns: i64,
    },
    GroupBucket {
        node_id: String,
        bucket: u16,
    },
    GroupWindowBucket {
        node_id: String,
        window_ns: i64,
        bucket: u16,
    },
    JoinBucket {
        node_id: String,
        bucket: u16,
    },
}

#[derive(Clone, Debug, Eq, PartialEq, serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct ColdNativeDagChunkV1 {
    schema_version: u32,
    runtime_binding: String,
    window_key: String,
    logical_epoch: LogicalEpoch,
    kind: ColdChunkKindV1,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    watermark_rows: Option<ColumnarBagV2>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    group_bucket: Option<StoredGroupStateV2>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    join_bucket: Option<StoredJoinStateV2>,
}

pub(super) fn state_bucket_for_key_with_count(key: &[u8], bucket_count: u16) -> u16 {
    let digest = velorix_core::view_contract::stable_bytes_sha256(key);
    u16::from_be_bytes([digest[0], digest[1]]) % bucket_count.max(1)
}

fn watermark_gate_cold_key(node_id: &str, window_end_ns: i64) -> String {
    format!("wg:{node_id}:{window_end_ns}")
}

fn group_bucket_cold_key(node_id: &str, bucket: u16) -> String {
    format!("grp:{node_id}:b{bucket:02}")
}

fn group_window_bucket_cold_key(node_id: &str, window_ns: i64, bucket: u16) -> String {
    format!("grpw:{node_id}:{window_ns}:b{bucket:02}")
}

fn group_bucket_key_cold_key(node_id: &str, key: GroupBucketKey) -> String {
    match key {
        GroupBucketKey::Hash(bucket) => group_bucket_cold_key(node_id, bucket),
        GroupBucketKey::Window { window_ns, bucket } => {
            group_window_bucket_cold_key(node_id, window_ns, bucket)
        }
    }
}

fn group_bucket_key_from_batch(
    keys_batch: &RecordBatch,
    row: usize,
    g_key: &[u8],
    window_key_pos: Option<usize>,
    bucket_count: u16,
) -> GroupBucketKey {
    if let Some(pos) = window_key_pos {
        if let Some(col) = keys_batch.columns().get(pos) {
            if let Ok(RuntimeScalarValue::TimestampNanosecond(w))
            | Ok(RuntimeScalarValue::Int64(w)) = arrow_scalar(col.as_ref(), row)
            {
                return GroupBucketKey::Window {
                    window_ns: w,
                    bucket: state_bucket_for_key_with_count(g_key, WINDOW_GROUP_SUB_BUCKETS),
                };
            }
        }
    }
    GroupBucketKey::Hash(state_bucket_for_key_with_count(g_key, bucket_count))
}

fn group_bucket_key_from_encoded(
    g_key: &[u8],
    bag: &GroupBag,
    window_key_pos: Option<usize>,
    bucket_count: u16,
) -> GroupBucketKey {
    if let Some(pos) = window_key_pos {
        let cell = bag
            .algebraic
            .as_ref()
            .and_then(|acc| acc.key_cells.get(pos).cloned())
            .or_else(|| {
                decode_stored_cells(g_key)
                    .ok()
                    .and_then(|c| c.into_iter().nth(pos))
            });
        if let Some(StoredCell::Signed(w)) = cell {
            return GroupBucketKey::Window {
                window_ns: w,
                bucket: state_bucket_for_key_with_count(g_key, WINDOW_GROUP_SUB_BUCKETS),
            };
        }
    }
    GroupBucketKey::Hash(state_bucket_for_key_with_count(g_key, bucket_count))
}

fn output_bucket_key_from_cells(
    key: &[u8],
    cells: &[StoredCell],
    window_col: Option<usize>,
    bucket_count: u16,
) -> GroupBucketKey {
    if let Some(col) = window_col {
        if let Some(StoredCell::Signed(w)) = cells.get(col) {
            return GroupBucketKey::Window {
                window_ns: *w,
                bucket: state_bucket_for_key_with_count(key, WINDOW_GROUP_SUB_BUCKETS),
            };
        }
    }
    GroupBucketKey::Hash(state_bucket_for_key_with_count(key, bucket_count))
}

fn join_bucket_cold_key(node_id: &str, bucket: u16) -> String {
    format!("join:{node_id}:b{bucket:02}")
}

fn parse_cold_chunk_key(key: &str, bucket_count: u16) -> Option<ColdChunkKindV1> {
    if let Some(rest) = key.strip_prefix("wg:") {
        let (node_id, end_str) = rest.rsplit_once(':')?;
        let window_end_ns = end_str.parse::<i64>().ok()?;
        return Some(ColdChunkKindV1::WatermarkGateReleased {
            node_id: node_id.to_owned(),
            window_end_ns,
        });
    }
    if let Some(rest) = key.strip_prefix("grpw:") {
        let (node_and_win, bucket_str) = rest.rsplit_once(":b")?;
        let bucket = bucket_str.parse::<u16>().ok()?;
        if bucket < WINDOW_GROUP_SUB_BUCKETS {
            let (node_id, win_str) = node_and_win.rsplit_once(':')?;
            let window_ns = win_str.parse::<i64>().ok()?;
            return Some(ColdChunkKindV1::GroupWindowBucket {
                node_id: node_id.to_owned(),
                window_ns,
                bucket,
            });
        }
    }
    if let Some(rest) = key.strip_prefix("grp:") {
        let (node_id, bucket_str) = rest.rsplit_once(":b")?;
        let bucket = bucket_str.parse::<u16>().ok()?;
        if bucket < bucket_count {
            return Some(ColdChunkKindV1::GroupBucket {
                node_id: node_id.to_owned(),
                bucket,
            });
        }
    }
    if let Some(rest) = key.strip_prefix("join:") {
        let (node_id, bucket_str) = rest.rsplit_once(":b")?;
        let bucket = bucket_str.parse::<u16>().ok()?;
        if bucket < bucket_count {
            return Some(ColdChunkKindV1::JoinBucket {
                node_id: node_id.to_owned(),
                bucket,
            });
        }
    }
    None
}

const OUTPUT_IPC_CHUNK_ROWS: usize = 8_192;

fn encode_rows_ipc(rows: &[&StoredRow], schema: &SchemaRef) -> Result<ColumnarBagV2, String> {
    encode_rows_ipc_with_limit(
        rows,
        schema,
        super::RuntimeResourceLimits::default().max_checkpoint_bytes,
    )
}

fn encode_rows_ipc_with_limit(
    rows: &[&StoredRow],
    schema: &SchemaRef,
    max_bytes: usize,
) -> Result<ColumnarBagV2, String> {
    if rows.is_empty() {
        return Ok(ColumnarBagV2::default());
    }
    let row_count = rows.len();
    preflight_fixed_binary(schema, row_count, max_bytes, true)?;
    let check_decoded = preflight_struct_slots(schema, row_count, max_bytes)?
        || fixed_binary_row_bytes(schema)? != 0;
    let mut remaining = max_bytes;
    let num_cols = schema.fields().len();
    let mut fields = Vec::with_capacity(num_cols + 1);
    for field in schema.fields() {
        fields.push(field.as_ref().clone());
    }
    fields.push(Field::new(BAG_WEIGHT_COLUMN, DataType::Int64, false));
    let ipc_schema = Arc::new(Schema::new(fields));
    let options = IpcWriteOptions::default()
        .try_with_compression(Some(CompressionType::ZSTD))
        .and_then(|o| o.try_with_compression_level(Some(1)))
        .map_err(|e| e.to_string())?;
    let mut bytes = Vec::new();
    let mut uncompressed_bytes = 0u64;
    {
        let mut writer = StreamWriter::try_new_with_options(&mut bytes, &ipc_schema, options)
            .map_err(|e| e.to_string())?;
        for chunk in rows.chunks(OUTPUT_IPC_CHUNK_ROWS) {
            let mut columns = stored_columns(chunk, schema)?;
            for array in &columns {
                uncompressed_bytes = uncompressed_bytes
                    .checked_add(array.get_array_memory_size() as u64)
                    .ok_or("checkpoint IPC byte size overflow")?;
            }
            let weights = Int64Array::from_iter_values(chunk.iter().map(|r| r.count));
            uncompressed_bytes = uncompressed_bytes
                .checked_add(weights.get_array_memory_size() as u64)
                .ok_or("checkpoint IPC byte size overflow")?;
            columns.push(Arc::new(weights));
            let batch =
                RecordBatch::try_new(ipc_schema.clone(), columns).map_err(|e| e.to_string())?;
            if check_decoded {
                // Include the actual Arrow buffers, other columns and weight
                // in the same cumulative budget used by both IPC readers.
                charge_ipc_batch(&batch, &mut remaining)?;
            }
            writer.write(&batch).map_err(|e| e.to_string())?;
        }
        writer.finish().map_err(|e| e.to_string())?;
    }
    Ok(ColumnarBagV2 {
        ipc: IpcBytes(bytes),
        rows: row_count as u64,
        uncompressed_bytes,
    })
}

fn encode_row_bag_ipc(bag: &RowBag, schema: &SchemaRef) -> Result<ColumnarBagV2, String> {
    let rows: Vec<&StoredRow> = bag.values().collect();
    encode_rows_ipc(&rows, schema)
}

fn open_rows_ipc_reader<'a>(
    encoded: &'a ColumnarBagV2,
    schema: &SchemaRef,
    max_bytes: usize,
) -> Result<Option<StreamReader<std::io::Cursor<&'a [u8]>>>, String> {
    if encoded.rows == 0 && encoded.ipc.0.is_empty() && encoded.uncompressed_bytes == 0 {
        return Ok(None);
    }
    if encoded.ipc.0.is_empty() || encoded.rows == 0 {
        return Err("invalid empty columnar IPC bag".into());
    }
    if encoded.uncompressed_bytes > max_bytes as u64 {
        return Err("runtime_checkpoint_bytes: columnar IPC exceeds limit".into());
    }
    let rows = usize::try_from(encoded.rows).map_err(|_| "IPC row count overflow")?;
    preflight_fixed_binary(schema, rows, max_bytes, true)?;
    preflight_struct_slots(schema, rows, max_bytes)?;
    let reader = StreamReader::try_new(std::io::Cursor::new(encoded.ipc.0.as_slice()), None)
        .map_err(|e| format!("invalid columnar IPC stream: {e}"))?;
    let ipc_schema = reader.schema();
    let num_cols = schema.fields().len();
    if ipc_schema.fields().len() != num_cols + 1 {
        return Err("columnar IPC field count mismatch".into());
    }
    for (actual, expected) in ipc_schema.fields().iter().zip(schema.fields().iter()) {
        if actual.name() != expected.name()
            || actual.data_type() != expected.data_type()
            || actual.is_nullable() != expected.is_nullable()
        {
            return Err("columnar IPC schema mismatch".into());
        }
    }
    let weight_field = ipc_schema.field(num_cols);
    if weight_field.name() != BAG_WEIGHT_COLUMN
        || weight_field.data_type() != &DataType::Int64
        || weight_field.is_nullable()
    {
        return Err("columnar IPC weight field mismatch".into());
    }
    Ok(Some(reader))
}

// Both restore paths materialize cells: even the Arrow-only snapshot reader
// builds exact row keys to detect duplicates. Charge the decoded batch, not
// just the writer's buffer estimate, before either path visits its first row.
fn charge_ipc_batch(batch: &RecordBatch, remaining: &mut usize) -> Result<(), String> {
    for column in batch.columns() {
        let cells = expanded_cell_bytes(column.as_ref())?;
        *remaining = remaining
            .checked_sub(column.get_array_memory_size())
            .and_then(|n| n.checked_sub(cells))
            .ok_or("runtime_checkpoint_bytes: decoded columnar IPC exceeds limit")?;
    }
    Ok(())
}

fn decode_rows_ipc(
    encoded: &ColumnarBagV2,
    schema: &SchemaRef,
    mut max_bytes: usize,
) -> Result<Vec<(Vec<u8>, StoredRow)>, String> {
    decode_rows_ipc_budgeted(encoded, schema, &mut max_bytes, false)
}

fn decode_rows_ipc_budgeted(
    encoded: &ColumnarBagV2,
    schema: &SchemaRef,
    remaining: &mut usize,
    temporary_mark_read: bool,
) -> Result<Vec<(Vec<u8>, StoredRow)>, String> {
    let Some(mut reader) = open_rows_ipc_reader(encoded, schema, *remaining)? else {
        return Ok(Vec::new());
    };
    let num_cols = schema.fields().len();
    let mut out = Vec::new();
    let mut total_rows = 0u64;
    let mut seen_batch = false;
    while let Some(batch) = reader
        .next()
        .transpose()
        .map_err(|e| format!("invalid columnar IPC batch: {e}"))?
    {
        seen_batch = true;
        charge_ipc_batch(&batch, remaining)?;
        total_rows = total_rows
            .checked_add(batch.num_rows() as u64)
            .ok_or("columnar IPC row count overflow")?;
        let weights = batch
            .column(num_cols)
            .as_any()
            .downcast_ref::<Int64Array>()
            .ok_or("columnar IPC weight array type mismatch")?;
        if weights.null_count() != 0 {
            return Err("invalid checkpoint row".into());
        }
        let data_columns: Vec<arrow::array::ArrayRef> = batch.columns()[..num_cols].to_vec();
        let data_batch =
            RecordBatch::try_new(schema.clone(), data_columns).map_err(|e| e.to_string())?;
        for row_idx in 0..batch.num_rows() {
            let count = weights.value(row_idx);
            if count <= 0 {
                return Err("invalid checkpoint row".into());
            }
            let cells = stored_cells_at(&data_batch, row_idx)?;
            let key = encode_stored_cells(&cells);
            let row = StoredRow { cells, count };
            if temporary_mark_read {
                // Scalar IPC buffers can be much smaller than the owned bag.
                charge_in_mark_read(remaining, estimate_row_bytes(&row))?;
                charge_in_mark_read(remaining, in_mark_key_bytes(&key))?;
            }
            out.push((key, row));
        }
    }
    if !seen_batch {
        return Err("missing columnar IPC batch".into());
    }
    if total_rows != encoded.rows {
        return Err("columnar IPC row count mismatch".into());
    }
    Ok(out)
}

fn decode_change_batches_ipc(
    encoded: &ColumnarBagV2,
    schema: &SchemaRef,
    max_bytes: usize,
) -> Result<Vec<ChangeBatch>, String> {
    let Some(mut reader) = open_rows_ipc_reader(encoded, schema, max_bytes)? else {
        return Ok(Vec::new());
    };
    let num_cols = schema.fields().len();
    let mut batches = Vec::new();
    let mut seen_keys = std::collections::HashSet::new();
    let mut total_rows = 0u64;
    let mut remaining = max_bytes;
    let mut seen_batch = false;
    while let Some(batch) = reader
        .next()
        .transpose()
        .map_err(|e| format!("invalid columnar IPC batch: {e}"))?
    {
        seen_batch = true;
        charge_ipc_batch(&batch, &mut remaining)?;
        total_rows = total_rows
            .checked_add(batch.num_rows() as u64)
            .ok_or("columnar IPC row count overflow")?;
        let weights = batch
            .column(num_cols)
            .as_any()
            .downcast_ref::<Int64Array>()
            .ok_or("columnar IPC weight array type mismatch")?
            .clone();
        if weights.null_count() != 0 || weights.values().iter().any(|&w| w <= 0) {
            return Err("invalid checkpoint row".into());
        }
        let data_columns: Vec<arrow::array::ArrayRef> = batch.columns()[..num_cols].to_vec();
        let data_batch =
            RecordBatch::try_new(schema.clone(), data_columns).map_err(|e| e.to_string())?;
        for row_idx in 0..data_batch.num_rows() {
            let key = row_key(&data_batch, row_idx)?;
            let digest = velorix_core::view_contract::stable_bytes_sha256(&key);
            if !seen_keys.insert(digest) {
                return Err("duplicate checkpoint output".into());
            }
        }
        batches.push(ChangeBatch::new(data_batch, weights)?);
    }
    if !seen_batch {
        return Err("missing columnar IPC batch".into());
    }
    if total_rows != encoded.rows {
        return Err("columnar IPC row count mismatch".into());
    }
    Ok(batches)
}

fn decode_row_bag_ipc(
    encoded: &ColumnarBagV2,
    schema: &SchemaRef,
    max_bytes: usize,
) -> Result<RowBag, String> {
    let decoded = decode_rows_ipc(encoded, schema, max_bytes)?;
    let mut bag = RowBag::new();
    for (key, row) in decoded {
        if bag.insert(key, row).is_some() {
            return Err("duplicate checkpoint row".into());
        }
    }
    Ok(bag)
}

fn encode_group_state_v2<'a>(
    groups: impl Iterator<Item = (&'a Vec<u8>, &'a GroupBag)>,
    input_schema: &SchemaRef,
) -> Result<StoredGroupStateV2, String> {
    let mut rows: Vec<&'a StoredRow> = Vec::new();
    let mut keys: Vec<&'a [u8]> = Vec::new();
    let mut row_counts: Vec<u64> = Vec::new();
    let mut extrema_lens: Vec<u32> = Vec::new();
    let mut ext_group_idx: Vec<u32> = Vec::new();
    let mut ext_agg_idx: Vec<u32> = Vec::new();
    let mut ext_val: Vec<i64> = Vec::new();
    let mut ext_count_le = BinaryBuilder::new();

    let mut alg_keys: Vec<&'a [u8]> = Vec::new();
    let mut alg_key_cells: Vec<Vec<u8>> = Vec::new();
    let mut alg_totals: Vec<[u8; 16]> = Vec::new();
    let mut alg_nonnull: Vec<Vec<u8>> = Vec::new();
    let mut alg_sums: Vec<Vec<u8>> = Vec::new();
    let mut alg_ext_lens: Vec<u32> = Vec::new();
    let mut alg_ext_g_idx: Vec<u32> = Vec::new();
    let mut alg_ext_a_idx: Vec<u16> = Vec::new();
    let mut alg_ext_val: Vec<i64> = Vec::new();
    let mut alg_ext_count_le = BinaryBuilder::new();

    for (key, bag) in groups {
        if let Some(acc) = &bag.algebraic {
            let g_u32 = u32::try_from(alg_keys.len()).map_err(|_| "group index overflow")?;
            alg_keys.push(key.as_slice());
            alg_key_cells.push(encode_stored_cells(&acc.key_cells));
            alg_totals.push(acc.total_rows.to_le_bytes());
            let mut nn_bytes = Vec::with_capacity(acc.nonnull.len() * 16);
            for &v in &acc.nonnull {
                nn_bytes.extend_from_slice(&v.to_le_bytes());
            }
            alg_nonnull.push(nn_bytes);
            let mut sum_bytes = Vec::with_capacity(acc.sums.len() * 16);
            for &v in &acc.sums {
                sum_bytes.extend_from_slice(&v.to_le_bytes());
            }
            alg_sums.push(sum_bytes);
            let ext_len =
                u32::try_from(acc.extrema.len()).map_err(|_| "group extrema len overflow")?;
            alg_ext_lens.push(ext_len);
            for (a_idx, map) in acc.extrema.iter().enumerate() {
                let a_u16 = u16::try_from(a_idx).map_err(|_| "group agg index overflow")?;
                for (&val, &cnt) in map {
                    alg_ext_g_idx.push(g_u32);
                    alg_ext_a_idx.push(a_u16);
                    alg_ext_val.push(val);
                    alg_ext_count_le.append_value(cnt.to_le_bytes());
                }
            }
            continue;
        }
        let g_u32 = u32::try_from(keys.len()).map_err(|_| "group index overflow")?;
        rows.extend(bag.rows.values());
        keys.push(key.as_slice());
        row_counts.push(bag.rows.len() as u64);
        let ext_len = u32::try_from(bag.extrema.len()).map_err(|_| "group extrema len overflow")?;
        extrema_lens.push(ext_len);
        for (a_idx, map) in bag.extrema.iter().enumerate() {
            let a_u32 = u32::try_from(a_idx).map_err(|_| "group agg index overflow")?;
            for (&val, &cnt) in map {
                ext_group_idx.push(g_u32);
                ext_agg_idx.push(a_u32);
                ext_val.push(val);
                ext_count_le.append_value(cnt.to_le_bytes());
            }
        }
    }

    let encode_batch_zstd = |batch: &RecordBatch| -> Result<ColumnarBagV2, String> {
        let uncompressed_bytes = batch.columns().iter().try_fold(0u64, |acc, col| {
            acc.checked_add(col.get_array_memory_size() as u64)
                .ok_or("checkpoint IPC byte size overflow")
        })?;
        let options = IpcWriteOptions::default()
            .try_with_compression(Some(CompressionType::ZSTD))
            .and_then(|o| o.try_with_compression_level(Some(1)))
            .map_err(|e| e.to_string())?;
        let mut bytes = Vec::new();
        {
            let mut writer =
                StreamWriter::try_new_with_options(&mut bytes, &batch.schema(), options)
                    .map_err(|e| e.to_string())?;
            writer.write(batch).map_err(|e| e.to_string())?;
            writer.finish().map_err(|e| e.to_string())?;
        }
        Ok(ColumnarBagV2 {
            ipc: IpcBytes(bytes),
            rows: batch.num_rows() as u64,
            uncompressed_bytes,
        })
    };

    let meta_ipc = if keys.is_empty() {
        None
    } else {
        let meta_schema = Arc::new(Schema::new(vec![
            Field::new("key", DataType::Binary, false),
            Field::new("row_count", DataType::UInt64, false),
            Field::new("extrema_len", DataType::UInt32, false),
        ]));
        let meta_batch = RecordBatch::try_new(
            meta_schema,
            vec![
                Arc::new(arrow::array::BinaryArray::from_vec(keys)),
                Arc::new(arrow::array::UInt64Array::from(row_counts)),
                Arc::new(arrow::array::UInt32Array::from(extrema_lens)),
            ],
        )
        .map_err(|e| e.to_string())?;
        Some(encode_batch_zstd(&meta_batch)?)
    };

    let extrema_ipc = if ext_group_idx.is_empty() {
        None
    } else {
        let ext_schema = Arc::new(Schema::new(vec![
            Field::new("group_idx", DataType::UInt32, false),
            Field::new("agg_idx", DataType::UInt32, false),
            Field::new("val", DataType::Int64, false),
            Field::new("count_le", DataType::Binary, false),
        ]));
        let ext_batch = RecordBatch::try_new(
            ext_schema,
            vec![
                Arc::new(arrow::array::UInt32Array::from(ext_group_idx)),
                Arc::new(arrow::array::UInt32Array::from(ext_agg_idx)),
                Arc::new(Int64Array::from(ext_val)),
                Arc::new(ext_count_le.finish()),
            ],
        )
        .map_err(|e| e.to_string())?;
        Some(encode_batch_zstd(&ext_batch)?)
    };

    let algebraic_ipc = if alg_keys.is_empty() {
        None
    } else {
        let alg_schema = Arc::new(Schema::new(vec![
            Field::new("key", DataType::Binary, false),
            Field::new("key_cells", DataType::Binary, false),
            Field::new("total_le", DataType::Binary, false),
            Field::new("nonnull_le", DataType::Binary, false),
            Field::new("sums_le", DataType::Binary, false),
            Field::new("extrema_len", DataType::UInt32, false),
        ]));
        let kc_refs: Vec<&[u8]> = alg_key_cells.iter().map(|b| b.as_slice()).collect();
        let tot_refs: Vec<&[u8]> = alg_totals.iter().map(|b| b.as_slice()).collect();
        let nn_refs: Vec<&[u8]> = alg_nonnull.iter().map(|b| b.as_slice()).collect();
        let sum_refs: Vec<&[u8]> = alg_sums.iter().map(|b| b.as_slice()).collect();
        let alg_batch = RecordBatch::try_new(
            alg_schema,
            vec![
                Arc::new(arrow::array::BinaryArray::from_vec(alg_keys)),
                Arc::new(arrow::array::BinaryArray::from_vec(kc_refs)),
                Arc::new(arrow::array::BinaryArray::from_vec(tot_refs)),
                Arc::new(arrow::array::BinaryArray::from_vec(nn_refs)),
                Arc::new(arrow::array::BinaryArray::from_vec(sum_refs)),
                Arc::new(arrow::array::UInt32Array::from(alg_ext_lens)),
            ],
        )
        .map_err(|e| e.to_string())?;
        Some(encode_batch_zstd(&alg_batch)?)
    };

    let alg_extrema_ipc = if alg_ext_g_idx.is_empty() {
        None
    } else {
        let ext_schema = Arc::new(Schema::new(vec![
            Field::new("group_idx", DataType::UInt32, false),
            Field::new("agg_idx", DataType::UInt16, false),
            Field::new("val", DataType::Int64, false),
            Field::new("count_le", DataType::Binary, false),
        ]));
        let ext_batch = RecordBatch::try_new(
            ext_schema,
            vec![
                Arc::new(arrow::array::UInt32Array::from(alg_ext_g_idx)),
                Arc::new(arrow::array::UInt16Array::from(alg_ext_a_idx)),
                Arc::new(Int64Array::from(alg_ext_val)),
                Arc::new(alg_ext_count_le.finish()),
            ],
        )
        .map_err(|e| e.to_string())?;
        Some(encode_batch_zstd(&ext_batch)?)
    };

    Ok(StoredGroupStateV2 {
        rows: encode_rows_ipc(&rows, input_schema)?,
        groups: Vec::new(),
        meta_ipc,
        extrema_ipc,
        algebraic_ipc,
        alg_extrema_ipc,
    })
}

fn decode_extrema_count(counts: &BinaryArray, row: usize) -> Result<i128, String> {
    if counts.is_null(row) {
        return Err("null checkpoint extrema count".into());
    }
    let bytes = counts
        .value(row)
        .try_into()
        .map_err(|_| "group extrema_ipc count_le width mismatch")?;
    let count = i128::from_le_bytes(bytes);
    if count <= 0 {
        return Err("invalid checkpoint extrema multiplicity".into());
    }
    Ok(count)
}

fn decode_group_state_v2(
    encoded: &StoredGroupStateV2,
    plan: &GroupPlan<'_>,
    max_bytes: usize,
) -> Result<GroupState, String> {
    let decoded_rows = decode_rows_ipc(&encoded.rows, plan.input_schema, max_bytes)?;
    let mut groups = GroupState::new();
    let decode_batch_checked = |bag: &ColumnarBagV2, label: &str| -> Result<RecordBatch, String> {
        if bag.uncompressed_bytes > max_bytes as u64 {
            return Err(format!("runtime_checkpoint_bytes: {label} exceeds limit"));
        }
        if bag.ipc.0.is_empty() || bag.rows == 0 {
            return Err(format!("invalid empty {label}"));
        }
        let mut reader = StreamReader::try_new(std::io::Cursor::new(&bag.ipc.0), None)
            .map_err(|e| format!("invalid {label} IPC stream: {e}"))?;
        let batch = reader
            .next()
            .transpose()
            .map_err(|e| format!("invalid {label} IPC batch: {e}"))?
            .ok_or_else(|| format!("missing {label} IPC batch"))?;
        if reader.next().is_some() {
            return Err(format!("extra {label} IPC batch"));
        }
        if batch.num_rows() as u64 != bag.rows {
            return Err(format!("{label} row count mismatch"));
        }
        let actual_bytes = batch.columns().iter().try_fold(0usize, |acc, col| {
            acc.checked_add(col.get_array_memory_size())
                .ok_or("columnar IPC memory size overflow")
        })?;
        if actual_bytes > max_bytes {
            return Err(format!(
                "runtime_checkpoint_bytes: decoded {label} exceeds limit"
            ));
        }
        Ok(batch)
    };

    if let Some(alg_bag) = &encoded.algebraic_ipc {
        let alg_batch = decode_batch_checked(alg_bag, "group algebraic_ipc")?;
        let expected_alg = Schema::new(vec![
            Field::new("key", DataType::Binary, false),
            Field::new("key_cells", DataType::Binary, false),
            Field::new("total_le", DataType::Binary, false),
            Field::new("nonnull_le", DataType::Binary, false),
            Field::new("sums_le", DataType::Binary, false),
            Field::new("extrema_len", DataType::UInt32, false),
        ]);
        if alg_batch.schema().fields() != expected_alg.fields() {
            return Err("group algebraic_ipc schema mismatch".into());
        }
        let key_col = alg_batch
            .column(0)
            .as_any()
            .downcast_ref::<arrow::array::BinaryArray>()
            .ok_or("group algebraic_ipc key type mismatch")?;
        let kc_col = alg_batch
            .column(1)
            .as_any()
            .downcast_ref::<arrow::array::BinaryArray>()
            .ok_or("group algebraic_ipc key_cells type mismatch")?;
        let tot_col = alg_batch
            .column(2)
            .as_any()
            .downcast_ref::<arrow::array::BinaryArray>()
            .ok_or("group algebraic_ipc total_le type mismatch")?;
        let nn_col = alg_batch
            .column(3)
            .as_any()
            .downcast_ref::<arrow::array::BinaryArray>()
            .ok_or("group algebraic_ipc nonnull_le type mismatch")?;
        let sum_col = alg_batch
            .column(4)
            .as_any()
            .downcast_ref::<arrow::array::BinaryArray>()
            .ok_or("group algebraic_ipc sums_le type mismatch")?;
        let ext_len_col = alg_batch
            .column(5)
            .as_any()
            .downcast_ref::<arrow::array::UInt32Array>()
            .ok_or("group algebraic_ipc extrema_len type mismatch")?;
        // Check widths against the bound plan before allocating checkpoint-sized vectors.
        let width = plan.aggregates.len();
        if !is_algebraic_group_plan(plan)
            || (0..alg_batch.num_rows()).any(|i| {
                ext_len_col.value(i) as usize != width
                    || nn_col.value(i).len() != width * std::mem::size_of::<i128>()
                    || sum_col.value(i).len() != width * std::mem::size_of::<i128>()
            })
        {
            return Err("invalid checkpoint algebraic aggregate dimensions".into());
        }
        let mut alg_ext_vecs = vec![vec![BTreeMap::new(); width]; alg_batch.num_rows()];
        if let Some(ext_bag) = &encoded.alg_extrema_ipc {
            let ext_batch = decode_batch_checked(ext_bag, "group alg_extrema_ipc")?;
            let expected_ext = Schema::new(vec![
                Field::new("group_idx", DataType::UInt32, false),
                Field::new("agg_idx", DataType::UInt16, false),
                Field::new("val", DataType::Int64, false),
                Field::new("count_le", DataType::Binary, false),
            ]);
            if ext_batch.schema().fields() != expected_ext.fields() {
                return Err("group alg_extrema_ipc schema mismatch".into());
            }
            let g_col = ext_batch
                .column(0)
                .as_any()
                .downcast_ref::<arrow::array::UInt32Array>()
                .ok_or("group alg_extrema_ipc group_idx type mismatch")?;
            let a_col = ext_batch
                .column(1)
                .as_any()
                .downcast_ref::<arrow::array::UInt16Array>()
                .ok_or("group alg_extrema_ipc agg_idx type mismatch")?;
            let v_col = ext_batch
                .column(2)
                .as_any()
                .downcast_ref::<Int64Array>()
                .ok_or("group alg_extrema_ipc val type mismatch")?;
            let c_col = ext_batch
                .column(3)
                .as_any()
                .downcast_ref::<BinaryArray>()
                .ok_or("group alg_extrema_ipc count_le type mismatch")?;
            for i in 0..ext_batch.num_rows() {
                let g_idx = g_col.value(i) as usize;
                let a_idx = a_col.value(i) as usize;
                let val = v_col.value(i);
                let cnt = decode_extrema_count(c_col, i)?;
                let slot = alg_ext_vecs
                    .get_mut(g_idx)
                    .and_then(|v| v.get_mut(a_idx))
                    .ok_or("group alg_extrema_ipc index out of bounds")?;
                if slot.insert(val, cnt).is_some() {
                    return Err("duplicate group alg_extrema_ipc entry".into());
                }
            }
        }
        let decode_i128_vec = |raw: &[u8]| -> Result<Vec<i128>, String> {
            let (chunks, rem) = raw.as_chunks::<16>();
            if !rem.is_empty() {
                return Err("group algebraic_ipc i128 slice width mismatch".into());
            }
            Ok(chunks.iter().map(|&arr| i128::from_le_bytes(arr)).collect())
        };
        for (idx, extrema) in alg_ext_vecs.into_iter().enumerate() {
            let total_arr: [u8; 16] = tot_col
                .value(idx)
                .try_into()
                .map_err(|_| "group algebraic_ipc total_le width mismatch")?;
            let acc = AlgebraicGroupAcc {
                key_cells: decode_stored_cells(kc_col.value(idx))?,
                total_rows: i128::from_le_bytes(total_arr),
                nonnull: decode_i128_vec(nn_col.value(idx))?,
                sums: decode_i128_vec(sum_col.value(idx))?,
                extrema,
            };
            validate_algebraic_acc(&acc, plan)?;
            if groups
                .insert(
                    key_col.value(idx).to_vec(),
                    GroupBag {
                        rows: RowBag::new(),
                        extrema: Vec::new(),
                        algebraic: Some(acc),
                    },
                )
                .is_some()
            {
                return Err("duplicate checkpoint group key".into());
            }
        }
    } else if encoded.alg_extrema_ipc.is_some() {
        return Err("group alg_extrema_ipc present without algebraic_ipc".into());
    }

    if let Some(meta_bag) = &encoded.meta_ipc {
        if !encoded.groups.is_empty() {
            return Err("mixed legacy and columnar group metadata".into());
        }
        let meta_batch = decode_batch_checked(meta_bag, "group meta_ipc")?;
        let expected_meta = Schema::new(vec![
            Field::new("key", DataType::Binary, false),
            Field::new("row_count", DataType::UInt64, false),
            Field::new("extrema_len", DataType::UInt32, false),
        ]);
        if meta_batch.schema().fields() != expected_meta.fields() {
            return Err("group meta_ipc schema mismatch".into());
        }
        let key_col = meta_batch
            .column(0)
            .as_any()
            .downcast_ref::<arrow::array::BinaryArray>()
            .ok_or("group meta_ipc key type mismatch")?;
        let row_count_col = meta_batch
            .column(1)
            .as_any()
            .downcast_ref::<arrow::array::UInt64Array>()
            .ok_or("group meta_ipc row_count type mismatch")?;
        let ext_len_col = meta_batch
            .column(2)
            .as_any()
            .downcast_ref::<arrow::array::UInt32Array>()
            .ok_or("group meta_ipc extrema_len type mismatch")?;

        let n_groups = meta_batch.num_rows();
        let width = plan.aggregates.len();
        if (0..n_groups).any(|i| ext_len_col.value(i) as usize != width) {
            return Err("invalid checkpoint group extrema dimensions".into());
        }
        let mut extrema_vecs = vec![vec![BTreeMap::new(); width]; n_groups];

        if let Some(ext_bag) = &encoded.extrema_ipc {
            let ext_batch = decode_batch_checked(ext_bag, "group extrema_ipc")?;
            let expected_ext = Schema::new(vec![
                Field::new("group_idx", DataType::UInt32, false),
                Field::new("agg_idx", DataType::UInt32, false),
                Field::new("val", DataType::Int64, false),
                Field::new("count_le", DataType::Binary, false),
            ]);
            if ext_batch.schema().fields() != expected_ext.fields() {
                return Err("group extrema_ipc schema mismatch".into());
            }
            let g_col = ext_batch
                .column(0)
                .as_any()
                .downcast_ref::<arrow::array::UInt32Array>()
                .ok_or("group extrema_ipc group_idx type mismatch")?;
            let a_col = ext_batch
                .column(1)
                .as_any()
                .downcast_ref::<arrow::array::UInt32Array>()
                .ok_or("group extrema_ipc agg_idx type mismatch")?;
            let v_col = ext_batch
                .column(2)
                .as_any()
                .downcast_ref::<Int64Array>()
                .ok_or("group extrema_ipc val type mismatch")?;
            let c_col = ext_batch
                .column(3)
                .as_any()
                .downcast_ref::<BinaryArray>()
                .ok_or("group extrema_ipc count_le type mismatch")?;
            for i in 0..ext_batch.num_rows() {
                let g_idx = g_col.value(i) as usize;
                let a_idx = a_col.value(i) as usize;
                let val = v_col.value(i);
                let cnt = decode_extrema_count(c_col, i)?;
                let slot = extrema_vecs
                    .get_mut(g_idx)
                    .and_then(|v| v.get_mut(a_idx))
                    .ok_or("group extrema_ipc index out of bounds")?;
                if slot.insert(val, cnt).is_some() {
                    return Err("duplicate group extrema_ipc entry".into());
                }
            }
        }

        let mut cursor = 0usize;
        for (idx, extrema) in extrema_vecs.into_iter().enumerate() {
            let count = usize::try_from(row_count_col.value(idx))
                .map_err(|_| "group row count overflow")?;
            let end = cursor
                .checked_add(count)
                .filter(|e| *e <= decoded_rows.len())
                .ok_or("group row slice out of bounds")?;
            let mut bag = RowBag::new();
            for (rk, row) in &decoded_rows[cursor..end] {
                if bag.insert(rk.clone(), row.clone()).is_some() {
                    return Err("duplicate checkpoint group row".into());
                }
            }
            cursor = end;
            if groups
                .insert(
                    key_col.value(idx).to_vec(),
                    GroupBag {
                        rows: bag,
                        extrema,
                        algebraic: None,
                    },
                )
                .is_some()
            {
                return Err("duplicate checkpoint group key".into());
            }
        }
        if cursor != decoded_rows.len() {
            return Err("trailing group rows in checkpoint".into());
        }
        return Ok(groups);
    }

    if encoded.extrema_ipc.is_some() {
        return Err("group extrema_ipc present without meta_ipc".into());
    }
    let mut cursor = 0usize;
    for meta in &encoded.groups {
        let count = usize::try_from(meta.row_count).map_err(|_| "group row count overflow")?;
        let end = cursor
            .checked_add(count)
            .filter(|e| *e <= decoded_rows.len())
            .ok_or("group row slice out of bounds")?;
        let mut bag = RowBag::new();
        for (rk, row) in &decoded_rows[cursor..end] {
            if bag.insert(rk.clone(), row.clone()).is_some() {
                return Err("duplicate checkpoint group row".into());
            }
        }
        cursor = end;
        if groups
            .insert(
                meta.key.0.clone(),
                GroupBag {
                    rows: bag,
                    extrema: meta.extrema.clone(),
                    algebraic: None,
                },
            )
            .is_some()
        {
            return Err("duplicate checkpoint group key".into());
        }
    }
    if cursor != decoded_rows.len() {
        return Err("trailing group rows in checkpoint".into());
    }
    Ok(groups)
}

fn estimate_cell_bytes(cell: &StoredCell) -> usize {
    std::mem::size_of::<StoredCell>().saturating_add(match cell {
        StoredCell::Text(s) => s.len(),
        StoredCell::Bytes(bytes) => bytes.len(),
        StoredCell::List(items) => items.iter().fold(0usize, |n, item| {
            n.saturating_add(estimate_cell_bytes(item))
        }),
        _ => 0,
    })
}

fn estimate_row_bytes(row: &StoredRow) -> usize {
    std::mem::size_of::<StoredRow>()
        .saturating_add(row.cells.iter().map(estimate_cell_bytes).sum::<usize>())
}

fn estimate_bag_bytes(bag: &RowBag) -> usize {
    bag.iter()
        .map(|(k, r)| k.len().saturating_add(estimate_row_bytes(r)))
        .sum()
}

fn group_state_has_non_empty_payload(encoded: &StoredGroupStateV2) -> bool {
    !encoded.groups.is_empty()
        || encoded.meta_ipc.as_ref().is_some_and(|m| m.rows > 0)
        || encoded.algebraic_ipc.as_ref().is_some_and(|m| m.rows > 0)
}

fn estimate_group_bag_bytes(bag: &GroupBag) -> usize {
    if let Some(acc) = &bag.algebraic {
        let key_bytes: usize = acc.key_cells.iter().map(estimate_cell_bytes).sum();
        let vec_bytes =
            (acc.nonnull.len() + acc.sums.len() + 1).saturating_mul(std::mem::size_of::<i128>());
        let ext_bytes: usize = acc
            .extrema
            .iter()
            .map(|m| m.len().saturating_mul(std::mem::size_of::<(i64, i128)>()))
            .sum();
        return std::mem::size_of::<AlgebraicGroupAcc>()
            .saturating_add(key_bytes)
            .saturating_add(vec_bytes)
            .saturating_add(ext_bytes);
    }
    let extrema_bytes: usize = bag
        .extrema
        .iter()
        .map(|m| m.len().saturating_mul(std::mem::size_of::<(i64, i128)>()))
        .sum();
    estimate_bag_bytes(&bag.rows).saturating_add(extrema_bytes)
}

#[derive(Clone)]
pub(super) struct EngineState {
    epoch: u64,
    bucket_count: u16,
    applied: BTreeMap<String, u64>,
    sources: BTreeMap<SourceId, RowBag>,
    counts: BTreeMap<String, i64>,
    groups: BTreeMap<String, BucketedGroupState>,
    joins: BTreeMap<String, JoinState>,
    analytic_windows: BTreeMap<String, RowBag>,
    watermark_gates: BTreeMap<String, WatermarkGateState>,
    output: BucketedRowBag,
    frontiers: Vec<RelationFrontier>,
    event_frontiers: Vec<InputEventTimeFrontier>,
    cold_state_refs: BTreeMap<String, EventTimeStateRef>,
    bucket_last_epoch: BTreeMap<String, u64>,
    hydrated_cold_keys: BTreeSet<String>,
    // Transient only: all LeftInMark nodes share one cold-read allowance.
    in_mark_read_bytes: usize,
}

fn apply_bucketed_bag(
    output: &mut BucketedRowBag,
    batches: &[ChangeBatch],
    bucket_count: u16,
    output_window_col: Option<usize>,
    limits: super::RuntimeResourceLimits,
) -> Result<(), String> {
    type BucketDeltas = BTreeMap<GroupBucketKey, BTreeMap<Vec<u8>, (i128, Vec<StoredCell>)>>;
    let mut by_bucket: BucketDeltas = BTreeMap::new();
    let mut rows = 0usize;
    let mut bytes = 0usize;
    for batch in batches {
        ChangeBatch::new(batch.rows.clone(), batch.weights.clone())?;
        rows = rows
            .checked_add(batch.rows.num_rows())
            .ok_or("row limit overflow")?;
        for array in batch.rows.columns() {
            let cell_bytes = expanded_cell_bytes(array.as_ref())?;
            bytes = bytes
                .checked_add(array.get_array_memory_size())
                .and_then(|n| n.checked_add(cell_bytes))
                .ok_or("byte limit overflow")?;
        }
        if rows > limits.max_expansion_rows || bytes > limits.max_expansion_bytes {
            return Err("expansion limit exceeded".into());
        }
        for row in 0..batch.rows.num_rows() {
            let cells = stored_cells_at(&batch.rows, row)?;
            let key = encode_stored_cells(&cells);
            let bucket = if let Some(col) = output_window_col {
                if let Some(array) = batch.rows.columns().get(col) {
                    if let Ok(RuntimeScalarValue::TimestampNanosecond(w))
                    | Ok(RuntimeScalarValue::Int64(w)) = arrow_scalar(array.as_ref(), row)
                    {
                        GroupBucketKey::Window {
                            window_ns: w,
                            bucket: state_bucket_for_key_with_count(&key, WINDOW_GROUP_SUB_BUCKETS),
                        }
                    } else {
                        GroupBucketKey::Hash(state_bucket_for_key_with_count(&key, bucket_count))
                    }
                } else {
                    GroupBucketKey::Hash(state_bucket_for_key_with_count(&key, bucket_count))
                }
            } else {
                GroupBucketKey::Hash(state_bucket_for_key_with_count(&key, bucket_count))
            };
            let delta = i128::from(batch.weights.value(row));
            let pending = by_bucket.entry(bucket).or_default();
            if let Some(entry) = pending.get_mut(&key) {
                entry.0 = entry.0.checked_add(delta).ok_or("weight overflow")?;
            } else {
                pending.insert(key, (delta, cells));
            }
        }
    }
    for (bucket, pending) in by_bucket {
        let arc_bag = output.entry(bucket).or_default();
        let bag = Arc::make_mut(arc_bag);
        for (key, (delta, cells)) in pending {
            let current = i128::from(bag.get(&key).map_or(0, |row| row.count));
            let next = current.checked_add(delta).ok_or("weight overflow")?;
            if next < 0 {
                return Err("negative output multiplicity".into());
            }
            if next == 0 {
                bag.remove(&key);
            } else {
                let count = i64::try_from(next).map_err(|_| "weight overflow")?;
                bag.insert(key, StoredRow { cells, count });
            }
        }
        if bag.is_empty() {
            output.remove(&bucket);
        }
    }
    Ok(())
}

impl EngineState {
    pub(super) fn logical_epoch(&self) -> u64 {
        self.epoch
    }
    pub(super) fn input_frontiers(&self) -> &[RelationFrontier] {
        &self.frontiers
    }
    pub(super) fn input_event_time_frontiers(&self) -> &[InputEventTimeFrontier] {
        &self.event_frontiers
    }
    #[cfg(test)]
    #[allow(dead_code)]
    pub(super) fn cold_state_ref_count(&self) -> usize {
        self.cold_state_refs.len()
    }
    pub(super) fn hot_resident_state_bytes(&self) -> usize {
        let mut total = 0usize;
        for (id, buckets) in &self.groups {
            for (&bucket, gs) in buckets {
                let bkey = group_bucket_key_cold_key(id, bucket);
                if !self.cold_state_refs.contains_key(&bkey) {
                    for (g_key, bag) in gs.iter() {
                        total = total
                            .saturating_add(g_key.len())
                            .saturating_add(estimate_group_bag_bytes(bag));
                    }
                }
            }
        }
        for (id, js) in &self.joins {
            total = total.saturating_add(
                js.in_mark_cold
                    .len()
                    .saturating_mul(std::mem::size_of::<(u16, InMarkCold)>()),
            );
            for (jk, bag) in &js.left_by_key {
                let bkey = join_bucket_cold_key(
                    id,
                    state_bucket_for_key_with_count(jk, self.bucket_count),
                );
                if !self.cold_state_refs.contains_key(&bkey) {
                    total = total
                        .saturating_add(jk.len())
                        .saturating_add(js.in_mark_index_bytes(jk))
                        .saturating_add(estimate_bag_bytes(bag));
                }
            }
            for (jk, bag) in &js.right_by_key {
                let bkey = join_bucket_cold_key(
                    id,
                    state_bucket_for_key_with_count(jk, self.bucket_count),
                );
                if !self.cold_state_refs.contains_key(&bkey) {
                    total = total
                        .saturating_add(jk.len())
                        .saturating_add(estimate_bag_bytes(bag));
                }
            }
            let b0 = join_bucket_cold_key(id, 0);
            if !self.cold_state_refs.contains_key(&b0) {
                total = total
                    .saturating_add(estimate_bag_bytes(&js.null_left))
                    .saturating_add(estimate_bag_bytes(&js.null_right));
            }
        }
        total
    }
}

pub(super) struct EngineCandidate {
    state: EngineState,
    output: Vec<ChangeBatch>,
    encoded: Option<ArrowState>,
}
impl EngineCandidate {
    pub(super) fn into_precommit_parts(
        self,
    ) -> (EngineState, Vec<ChangeBatch>, Option<ArrowState>) {
        (self.state, self.output, self.encoded)
    }

    #[cfg(test)]
    fn into_parts(self) -> (EngineState, Vec<ChangeBatch>) {
        (self.state, self.output)
    }
}
#[allow(clippy::large_enum_variant)]
pub(super) enum PreparedEpoch {
    Replay,
    Candidate(EngineCandidate),
}

#[derive(serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct StoredState {
    codec: String,
    plan_hash: String,
    physical_hash: String,
    epoch: u64,
    applied: BTreeMap<String, u64>,
    sources: Vec<(SourceId, Vec<StoredRow>)>,
    counts: BTreeMap<String, i64>,
    groups: BTreeMap<String, GroupState>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    joins: BTreeMap<String, StoredJoinState>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    analytic_windows: BTreeMap<String, Vec<StoredRow>>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    watermark_gates: BTreeMap<String, StoredWatermarkGateState>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    output: Vec<StoredRow>,
    frontiers: Vec<RelationFrontier>,
    event_frontiers: Vec<InputEventTimeFrontier>,
    #[serde(default)]
    state_format_version: u32,
    #[serde(default)]
    sources_omitted: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    output_ipc: Option<ColumnarBagV2>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    sources_ipc: Vec<(SourceId, ColumnarBagV2)>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    groups_ipc: BTreeMap<String, StoredGroupStateV2>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    joins_ipc: BTreeMap<String, StoredJoinStateV2>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    analytic_windows_ipc: BTreeMap<String, ColumnarBagV2>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    watermark_gates_ipc: BTreeMap<String, StoredWatermarkGateStateV2>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    cold_state_refs: BTreeMap<String, EventTimeStateRef>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    bucket_last_epoch: BTreeMap<String, u64>,
    #[serde(default = "default_legacy_state_bucket_count")]
    state_bucket_count: u16,
}

pub(super) struct ArrowDag {
    schedule: ArrowSchedule,
    catalogs: Vec<VelorixRelationCatalogV1>,
    plan_hash: String,
    physical_hash: String,
    limits: super::RuntimeResourceLimits,
}

fn engine_error(
    error: impl std::fmt::Display,
) -> velorix_core::standing_program::StandingProgramRuntimeError {
    velorix_core::standing_program::StandingProgramRuntimeError::ExternalRuntime {
        reason: error.to_string(),
    }
}

impl ArrowDag {
    pub(super) fn from_attested_logical_plan(
        logical: &velorix_core::view_plan::VelorixLogicalViewPlanV1,
        catalogs: &[VelorixRelationCatalogV1],
        output_schema: &velorix_core::view_contract::RelationSchema,
        limits: super::RuntimeResourceLimits,
    ) -> Result<Self, velorix_core::standing_program::StandingProgramRuntimeError> {
        limits.validate()?;
        if let velorix_core::view_plan::VelorixLogicalViewExecutionV1::NativeDag { plan, .. } =
            &logical.execution
        {
            if plan.nodes.iter().any(|node| {
                matches!(
                    &node.kind,
                    velorix_core::view_plan::generic_dag::GenericDagNodeKindV1::Values { .. }
                )
            }) {
                limits.validate_checkpoint_value(logical)?;
            }
        }
        let schedule =
            ArrowSchedule::from_attested_logical_plan(logical, catalogs, output_schema, limits)
                .map_err(engine_error)?;
        let implementation = logical
            .execution_implementation
            .as_ref()
            .ok_or_else(|| engine_error("missing implementation"))?;
        if implementation.state_codec_id != velorix_core::view_plan::NATIVE_DAG_STATE_CODEC_V1 {
            return Err(engine_error("native DAG codec mismatch"));
        }
        Ok(Self {
            schedule,
            catalogs: catalogs.to_vec(),
            plan_hash: logical
                .plan_hash
                .clone()
                .ok_or_else(|| engine_error("missing plan hash"))?,
            physical_hash: implementation.physical_operator_dag_hash.clone(),
            limits,
        })
    }

    pub(super) fn retains_sources(&self) -> bool {
        !self.schedule.nodes.values().any(|node| {
            matches!(
                node.op,
                NodeOp::GroupAggregate { .. }
                    | NodeOp::Join { .. }
                    | NodeOp::WatermarkGate { .. }
                    | NodeOp::AnalyticWindow { .. }
            )
        })
    }

    pub(super) fn initial_state(
        &self,
    ) -> Result<EngineState, velorix_core::standing_program::StandingProgramRuntimeError> {
        let mut groups = BTreeMap::new();
        let mut joins = BTreeMap::new();
        let mut analytic_windows = BTreeMap::new();
        let mut watermark_gates = BTreeMap::new();
        let (delta, counts) = self
            .schedule
            .stage_counts_with_values(
                &BTreeMap::new(),
                &BTreeMap::new(),
                &mut groups,
                &mut joins,
                &mut analytic_windows,
                &mut watermark_gates,
                &[],
                STATE_BUCKET_COUNT,
                self.limits,
                false,
            )
            .map_err(engine_error)?;
        let mut output = BucketedRowBag::new();
        apply_bucketed_bag(
            &mut output,
            &delta,
            STATE_BUCKET_COUNT,
            self.schedule.output_window_column(),
            self.limits,
        )
        .map_err(engine_error)?;
        let state = EngineState {
            epoch: 0,
            bucket_count: STATE_BUCKET_COUNT,
            applied: BTreeMap::new(),
            sources: BTreeMap::new(),
            counts,
            groups,
            joins,
            analytic_windows,
            watermark_gates,
            output,
            frontiers: Vec::new(),
            event_frontiers: Vec::new(),
            cold_state_refs: BTreeMap::new(),
            bucket_last_epoch: BTreeMap::new(),
            hydrated_cold_keys: BTreeSet::new(),
            in_mark_read_bytes: 0,
        };
        self.encode_state(&state)?;
        Ok(state)
    }

    pub(super) fn prepare_epoch(
        &self,
        state: &EngineState,
        epoch: u64,
        key: &EpochIdempotencyKey,
        inputs: &[RelationInputBatch],
    ) -> Result<PreparedEpoch, velorix_core::standing_program::StandingProgramRuntimeError> {
        use velorix_core::standing_program::StandingProgramRuntimeError as E;
        if let Some(first) = state.applied.get(key.as_str()) {
            return if *first == epoch {
                Ok(PreparedEpoch::Replay)
            } else {
                Err(E::IdempotencyKeyConflict {
                    idempotency_key: key.as_str().to_owned(),
                    first_epoch: *first,
                    attempted_epoch: epoch,
                })
            };
        }
        if epoch <= state.epoch {
            return Err(E::NonMonotonicLogicalEpoch {
                current: state.epoch,
                attempted: epoch,
            });
        }
        let roots = stage_real_roots(
            &self.catalogs,
            inputs,
            &state.frontiers,
            &state.event_frontiers,
            self.limits,
        )
        .map_err(engine_error)?;
        let mut work = BTreeMap::<String, usize>::new();
        let mut total = 0usize;
        for id in &self.schedule.order {
            let count = match &self.schedule.nodes[id].op {
                NodeOp::Values { rows } => {
                    if state.epoch == 0 {
                        rows.len()
                    } else {
                        0
                    }
                }
                NodeOp::Scan(source) => roots
                    .inputs
                    .get(source)
                    .into_iter()
                    .flatten()
                    .try_fold(0usize, |n, batch| n.checked_add(batch.rows.num_rows()))
                    .ok_or_else(|| engine_error("work overflow"))?,
                // The static lower bound for UNNEST and its identity output is zero:
                // even a nonempty batch can contain only empty or NULL lists.
                // transform_batch bounds expansion and charges both nodes at actual size.
                NodeOp::DataFusionProject { projection, .. } if projection.expands_rows() => 0,
                NodeOp::Project { input, .. }
                | NodeOp::TypedFilter { input, .. }
                | NodeOp::TypedProject { input, .. }
                | NodeOp::DataFusionFilter { input, .. }
                | NodeOp::DataFusionProject { input, .. } => work[input],
                NodeOp::UnionAll { left, right } | NodeOp::Join { left, right, .. } => work[left]
                    .checked_add(work[right])
                    .ok_or_else(|| engine_error("work overflow"))?,
                NodeOp::GlobalCount { .. } => 2,
                NodeOp::GroupAggregate {
                    input,
                    group_ordinals,
                    ..
                } => work[input]
                    .checked_mul(2)
                    .ok_or_else(|| engine_error("work overflow"))?
                    .max(usize::from(group_ordinals.is_empty())),
                NodeOp::AnalyticWindow { input, .. } => work[input]
                    .checked_mul(2)
                    .ok_or_else(|| engine_error("work overflow"))?,
                NodeOp::EventTimeWindowAssign { input, kind, .. } => {
                    let mult = match kind {
                        velorix_core::view_plan::generic_dag::GenericDagWindowKindV1::Tumble {
                            ..
                        } => 1usize,
                        velorix_core::view_plan::generic_dag::GenericDagWindowKindV1::Hop {
                            slide_ns,
                            size_ns,
                        } => (((i128::from(*size_ns) - 1) / i128::from(*slide_ns)) + 1) as usize,
                        velorix_core::view_plan::generic_dag::GenericDagWindowKindV1::Cumulate {
                            step_ns,
                            size_ns,
                        } => (((i128::from(*size_ns) - 1) / i128::from(*step_ns)) + 1) as usize,
                    };
                    work[input]
                        .checked_mul(mult)
                        .ok_or_else(|| engine_error("work overflow"))?
                }
                NodeOp::WatermarkGate { input, .. } => work[input]
                    .checked_mul(2)
                    .ok_or_else(|| engine_error("work overflow"))?,
            };
            total = total
                .checked_add(count)
                .filter(|n| *n <= self.limits.max_expansion_rows)
                .ok_or_else(|| engine_error("DAG work row limit"))?;
            work.insert(id.clone(), count);
        }
        let mut next = state.clone();
        if self.retains_sources() {
            for (source, batches) in &roots.inputs {
                if !self.schedule.sources.contains_key(source) {
                    return Err(engine_error("unknown source"));
                }
                apply_bag(
                    next.sources.entry(source.clone()).or_default(),
                    batches,
                    self.limits,
                )
                .map_err(engine_error)?;
            }
        } else {
            for source in roots.inputs.keys() {
                if !self.schedule.sources.contains_key(source) {
                    return Err(engine_error("unknown source"));
                }
            }
        }
        let mut touched_cold_keys = BTreeSet::new();
        let mut pruned_cold_keys = BTreeSet::new();
        let (delta, counts) = self
            .schedule
            .stage_counts_with_values_tracking(
                &roots.inputs,
                &state.counts,
                &mut next.groups,
                &mut next.joins,
                &mut next.analytic_windows,
                &mut next.watermark_gates,
                &roots.event_frontiers,
                next.bucket_count,
                self.limits,
                state.epoch == 0,
                &mut touched_cold_keys,
                &mut pruned_cold_keys,
            )
            .map_err(engine_error)?;
        // Also prune any cold-only WatermarkGate keys that aged past the correction horizon.
        for (id, node) in &self.schedule.nodes {
            if let NodeOp::WatermarkGate {
                watermark_sources,
                lateness_allowance_ns,
                correction_horizon_ns: Some(horizon),
                ..
            } = &node.op
            {
                if let Some(wm) = effective_gate_watermark(
                    &roots.event_frontiers,
                    watermark_sources,
                    *lateness_allowance_ns,
                ) {
                    let cutoff = wm.saturating_sub((*horizon).max(0));
                    for key in next.cold_state_refs.keys() {
                        if let Some(ColdChunkKindV1::WatermarkGateReleased {
                            node_id,
                            window_end_ns,
                        }) = parse_cold_chunk_key(key, next.bucket_count)
                        {
                            if node_id == *id && window_end_ns <= cutoff {
                                pruned_cold_keys.insert(key.clone());
                            }
                        }
                    }
                }
            }
        }
        for key in touched_cold_keys {
            next.bucket_last_epoch.insert(key.clone(), epoch);
            next.cold_state_refs.remove(&key);
            next.hydrated_cold_keys.remove(&key);
        }
        next.release_in_mark_reads();
        for key in pruned_cold_keys {
            next.cold_state_refs.remove(&key);
            next.bucket_last_epoch.remove(&key);
            next.hydrated_cold_keys.remove(&key);
        }
        apply_bucketed_bag(
            &mut next.output,
            &delta,
            next.bucket_count,
            self.schedule.output_window_column(),
            self.limits,
        )
        .map_err(engine_error)?;
        next.counts = counts;
        next.epoch = epoch;
        next.applied.insert(key.as_str().to_owned(), epoch);
        super::checkpoint_common::retain_recent_applied_epochs(&mut next.applied);
        next.frontiers = roots.frontiers;
        next.event_frontiers = roots.event_frontiers;
        // Struct child buffers and exact keys can exceed the restore ceiling
        // even when the compressed input is small. Check before committing.
        let encoded = if self.limits.max_checkpoint_bytes <= 1_048_576 || self.has_struct_input() {
            Some(self.encode_state(&next)?)
        } else {
            None
        };
        Ok(PreparedEpoch::Candidate(EngineCandidate {
            state: next,
            output: delta,
            encoded,
        }))
    }

    pub(super) fn output_schema(&self) -> &SchemaRef {
        &self.schedule.nodes[&self.schedule.output].schema
    }

    pub(super) fn has_struct_input(&self) -> bool {
        self.schedule.sources.values().any(|schema| {
            schema
                .fields()
                .iter()
                .any(|field| matches!(field.data_type(), DataType::Struct(_)))
        })
    }

    pub(super) fn has_fixed_binary(&self) -> bool {
        self.schedule
            .sources
            .values()
            .chain(std::iter::once(self.output_schema()))
            .any(|schema| {
                schema
                    .fields()
                    .iter()
                    .any(|field| matches!(field.data_type(), DataType::FixedSizeBinary(_)))
            })
    }

    pub(super) fn output_bag(
        &self,
        state: &EngineState,
    ) -> Result<Vec<ChangeBatch>, velorix_core::standing_program::StandingProgramRuntimeError> {
        let schema = &self.schedule.nodes[&self.schedule.output].schema;
        let mut entries: Vec<(&[u8], &StoredRow)> = Vec::new();
        for bag in state.output.values() {
            for (k, r) in bag.iter() {
                entries.push((k.as_slice(), r));
            }
        }
        if entries.is_empty() {
            return Ok(Vec::new());
        }
        entries.sort_unstable_by_key(|(k, _)| *k);
        let rows: Vec<&StoredRow> = entries.into_iter().map(|(_, r)| r).collect();
        rows_to_change_batches(&rows, schema, self.limits.max_snapshot_bytes).map_err(engine_error)
    }

    #[cfg(test)]
    pub(super) fn clear_sources_for_test(
        payload: &velorix_core::arrow_state::ArrowState,
    ) -> velorix_core::arrow_state::ArrowState {
        let mut body: StoredState = velorix_core::arrow_state::from_state(payload).unwrap();
        body.sources.clear();
        body.sources_ipc.clear();
        velorix_core::arrow_state::to_state(&body).unwrap()
    }
    /// Extract checkpoint-bound output without reconstructing source state.
    pub(super) fn checkpoint_output(
        &self,
        payload: &velorix_core::arrow_state::ArrowState,
        checkpoint: &velorix_core::standing_program::RuntimeCheckpoint,
    ) -> Result<Vec<ChangeBatch>, velorix_core::standing_program::StandingProgramRuntimeError> {
        let schema = &self.schedule.nodes[&self.schedule.output].schema;
        checkpoint_output_with_schema(
            &self.plan_hash,
            &self.physical_hash,
            schema,
            self.limits,
            payload,
            checkpoint,
        )
    }

    /// Materialize output ChangeBatches directly from in-memory EngineState,
    /// avoiding ArrowDag reconstruction and ZSTD decompression on checkpoint publish.
    pub(super) fn live_output_change_batches(
        &self,
        state: &EngineState,
    ) -> Result<Vec<ChangeBatch>, velorix_core::standing_program::StandingProgramRuntimeError> {
        let output_schema = &self.schedule.nodes[&self.schedule.output].schema;
        let mut out_rows: Vec<&StoredRow> = Vec::new();
        for bag in state.output.values() {
            out_rows.extend(bag.values());
        }
        rows_to_change_batches(&out_rows, output_schema, self.limits.max_snapshot_bytes)
            .map_err(engine_error)
    }
}

pub(super) fn checkpoint_output_with_schema(
    expected_plan_hash: &str,
    expected_physical_hash: &str,
    schema: &SchemaRef,
    limits: super::RuntimeResourceLimits,
    payload: &velorix_core::arrow_state::ArrowState,
    checkpoint: &velorix_core::standing_program::RuntimeCheckpoint,
) -> Result<Vec<ChangeBatch>, velorix_core::standing_program::StandingProgramRuntimeError> {
    limits.validate_checkpoint(payload)?;
    if ["sources", "counts", "applied", "groups"]
        .iter()
        .any(|name| !payload.has_non_null_field(name))
    {
        return Err(engine_error("missing native DAG checkpoint body"));
    }
    let field = |name| engine_error(format!("missing or invalid engine field {name}"));
    let codec: String = payload
        .field("codec")
        .map_err(|_| field("codec"))?
        .ok_or_else(|| field("codec"))?;
    let plan: String = payload
        .field("plan_hash")
        .map_err(|_| field("plan_hash"))?
        .ok_or_else(|| field("plan_hash"))?;
    let physical: String = payload
        .field("physical_hash")
        .map_err(|_| field("physical_hash"))?
        .ok_or_else(|| field("physical_hash"))?;
    let epoch: u64 = payload
        .field("epoch")
        .map_err(|_| field("epoch"))?
        .ok_or_else(|| field("epoch"))?;
    let frontiers: Vec<RelationFrontier> = payload
        .field("frontiers")
        .map_err(|_| field("frontiers"))?
        .ok_or_else(|| field("frontiers"))?;
    let event_frontiers: Vec<InputEventTimeFrontier> = payload
        .field("event_frontiers")
        .map_err(|_| field("event_frontiers"))?
        .ok_or_else(|| field("event_frontiers"))?;
    if codec != velorix_core::view_plan::NATIVE_DAG_STATE_CODEC_V1
        || plan != expected_plan_hash
        || physical != expected_physical_hash
        || epoch != checkpoint.logical_epoch
        || frontiers != checkpoint.input_frontiers
        || event_frontiers != checkpoint.input_event_time_frontiers
    {
        return Err(engine_error("native DAG checkpoint identity mismatch"));
    }
    let state_format_version: u32 = payload
        .field("state_format_version")
        .map_err(|_| field("state_format_version"))?
        .unwrap_or(0);
    if state_format_version != 0 && state_format_version != STATE_FORMAT_VERSION_V2 {
        return Err(engine_error("unsupported native DAG state format version"));
    }
    if payload.has_non_null_field("output_ipc") {
        let encoded: ColumnarBagV2 = payload
            .field_bounded("output_ipc", limits.max_snapshot_bytes.saturating_add(4096))
            .map_err(|_| field("output_ipc"))?
            .ok_or_else(|| field("output_ipc"))?;
        return decode_change_batches_ipc(&encoded, schema, limits.max_snapshot_bytes)
            .map_err(engine_error);
    }
    let mut output = BTreeMap::new();
    let rows: Vec<StoredRow> = payload
        .field_bounded("output", limits.max_snapshot_bytes)
        .map_err(|_| field("output"))?
        .ok_or_else(|| field("output"))?;
    preflight_fixed_binary(schema, rows.len(), limits.max_snapshot_bytes, false)
        .map_err(engine_error)?;
    for row in rows {
        let batch = row_batch(&row, schema).map_err(engine_error)?;
        let key = row_key(&batch, 0).map_err(engine_error)?;
        if output.insert(key, row).is_some() {
            return Err(engine_error("duplicate checkpoint output"));
        }
    }
    let row_refs: Vec<&StoredRow> = output.values().collect();
    rows_to_change_batches(&row_refs, schema, limits.max_snapshot_bytes).map_err(engine_error)
}

impl ArrowDag {
    pub(super) fn encode_state(
        &self,
        state: &EngineState,
    ) -> Result<
        velorix_core::arrow_state::ArrowState,
        velorix_core::standing_program::StandingProgramRuntimeError,
    > {
        let retains_sources = self.retains_sources();
        let output_schema = &self.schedule.nodes[&self.schedule.output].schema;
        let mut out_rows: Vec<&StoredRow> = Vec::new();
        for bag in state.output.values() {
            out_rows.extend(bag.values());
        }
        // The detached publication reader has a separate snapshot ceiling.
        let output_limit = self
            .limits
            .max_checkpoint_bytes
            .min(self.limits.max_snapshot_bytes);
        let output_ipc = Some(
            encode_rows_ipc_with_limit(&out_rows, output_schema, output_limit)
                .map_err(engine_error)?,
        );
        let mut sources_ipc = Vec::new();
        if retains_sources {
            for (source, bag) in &state.sources {
                let schema = self
                    .schedule
                    .sources
                    .get(source)
                    .ok_or_else(|| engine_error("unknown source schema in encode_state"))?;
                let rows = bag.values().collect::<Vec<_>>();
                sources_ipc.push((
                    source.clone(),
                    encode_rows_ipc_with_limit(&rows, schema, self.limits.max_checkpoint_bytes)
                        .map_err(engine_error)?,
                ));
            }
        }
        let mut groups_ipc = BTreeMap::new();
        for (id, buckets) in &state.groups {
            let input_schema = match &self
                .schedule
                .nodes
                .get(id)
                .ok_or_else(|| engine_error("unknown group node in encode_state"))?
                .op
            {
                NodeOp::GroupAggregate { input, .. } => &self.schedule.nodes[input].schema,
                _ => return Err(engine_error("group state node kind mismatch")),
            };
            let encoded = encode_group_state_v2(
                buckets
                    .iter()
                    .filter(|(&bucket, _)| {
                        !state
                            .cold_state_refs
                            .contains_key(&group_bucket_key_cold_key(id, bucket))
                    })
                    .flat_map(|(_, gs)| gs.iter()),
                input_schema,
            )
            .map_err(engine_error)?;
            if group_state_has_non_empty_payload(&encoded) {
                groups_ipc.insert(id.clone(), encoded);
            }
        }
        let mut joins_ipc = BTreeMap::new();
        for (id, js) in &state.joins {
            let NodeOp::Join {
                left_schema,
                right_schema,
                ..
            } = &self
                .schedule
                .nodes
                .get(id)
                .ok_or_else(|| engine_error("unknown join node in encode_state"))?
                .op
            else {
                return Err(engine_error("join state node kind mismatch"));
            };
            // Staged exports and hydrated read-only buckets are still resident
            // but serialize by reference, just like fully evicted buckets.
            let mut in_mark_cold = js.in_mark_cold.clone();
            let in_mark = self.schedule.nodes[id].op.is_left_in_mark();
            let mut left_rows: Vec<&StoredRow> = Vec::new();
            for (jk, bag) in &js.left_by_key {
                let bucket = state_bucket_for_key_with_count(jk, state.bucket_count);
                if !state
                    .cold_state_refs
                    .contains_key(&join_bucket_cold_key(id, bucket))
                {
                    left_rows.extend(bag.values());
                } else if in_mark {
                    in_mark_cold.entry(bucket).or_default().has_unmatched |=
                        js.in_mark_unmatched.contains(jk);
                }
            }
            if !state
                .cold_state_refs
                .contains_key(&join_bucket_cold_key(id, 0))
            {
                left_rows.extend(js.null_left.values());
            } else if in_mark && (!js.null_left.is_empty() || !js.null_right.is_empty()) {
                in_mark_cold.entry(0).or_default().has_null = !js.null_right.is_empty();
            }
            let mut right_rows: Vec<&StoredRow> = Vec::new();
            for (jk, bag) in &js.right_by_key {
                let bucket = state_bucket_for_key_with_count(jk, state.bucket_count);
                if !state
                    .cold_state_refs
                    .contains_key(&join_bucket_cold_key(id, bucket))
                {
                    right_rows.extend(bag.values());
                } else if in_mark {
                    in_mark_cold.entry(bucket).or_default().has_right = true;
                }
            }
            if !state
                .cold_state_refs
                .contains_key(&join_bucket_cold_key(id, 0))
            {
                right_rows.extend(js.null_right.values());
            }
            if !left_rows.is_empty() || !right_rows.is_empty() || !in_mark_cold.is_empty() {
                joins_ipc.insert(
                    id.clone(),
                    StoredJoinStateV2 {
                        left: encode_rows_ipc(&left_rows, left_schema).map_err(engine_error)?,
                        right: encode_rows_ipc(&right_rows, right_schema).map_err(engine_error)?,
                        in_mark_cold,
                    },
                );
            }
        }
        let mut analytic_windows_ipc = BTreeMap::new();
        for (id, bag) in &state.analytic_windows {
            if bag.is_empty() {
                continue;
            }
            let NodeOp::AnalyticWindow { input_schema, .. } = &self
                .schedule
                .nodes
                .get(id)
                .ok_or_else(|| engine_error("unknown analytic window node in encode_state"))?
                .op
            else {
                return Err(engine_error("analytic window state node kind mismatch"));
            };
            analytic_windows_ipc.insert(
                id.clone(),
                encode_row_bag_ipc(bag, input_schema).map_err(engine_error)?,
            );
        }
        let mut watermark_gates_ipc = BTreeMap::new();
        for (id, ws) in &state.watermark_gates {
            let schema = &self
                .schedule
                .nodes
                .get(id)
                .ok_or_else(|| engine_error("unknown watermark gate node in encode_state"))?
                .schema;
            let mut held_by_end = BTreeMap::new();
            for (&end, bag) in &ws.held_by_end {
                if !bag.is_empty() {
                    held_by_end.insert(end, encode_row_bag_ipc(bag, schema).map_err(engine_error)?);
                }
            }
            let mut released_by_end = BTreeMap::new();
            for (&end, bag) in &ws.released_by_end {
                if !bag.is_empty()
                    && !state
                        .cold_state_refs
                        .contains_key(&watermark_gate_cold_key(id, end))
                {
                    released_by_end
                        .insert(end, encode_row_bag_ipc(bag, schema).map_err(engine_error)?);
                }
            }
            if !held_by_end.is_empty() || !released_by_end.is_empty() {
                watermark_gates_ipc.insert(
                    id.clone(),
                    StoredWatermarkGateStateV2 {
                        held_by_end,
                        released_by_end,
                    },
                );
            }
        }
        let body = StoredState {
            codec: velorix_core::view_plan::NATIVE_DAG_STATE_CODEC_V1.to_owned(),
            plan_hash: self.plan_hash.clone(),
            physical_hash: self.physical_hash.clone(),
            epoch: state.epoch,
            applied: state.applied.clone(),
            sources: Vec::new(),
            counts: state.counts.clone(),
            groups: BTreeMap::new(),
            joins: BTreeMap::new(),
            analytic_windows: BTreeMap::new(),
            watermark_gates: BTreeMap::new(),
            output: Vec::new(),
            frontiers: state.frontiers.clone(),
            event_frontiers: state.event_frontiers.clone(),
            state_format_version: STATE_FORMAT_VERSION_V2,
            sources_omitted: !retains_sources,
            output_ipc,
            sources_ipc,
            groups_ipc,
            joins_ipc,
            analytic_windows_ipc,
            watermark_gates_ipc,
            cold_state_refs: state.cold_state_refs.clone(),
            bucket_last_epoch: state.bucket_last_epoch.clone(),
            state_bucket_count: state.bucket_count,
        };
        self.limits.checkpoint_arrow(&body)
    }

    pub(super) fn restore_state(
        &self,
        payload: &velorix_core::arrow_state::ArrowState,
    ) -> Result<EngineState, velorix_core::standing_program::StandingProgramRuntimeError> {
        self.limits.validate_checkpoint(payload)?;
        let body: StoredState =
            velorix_core::arrow_state::from_state(payload).map_err(engine_error)?;
        if body.codec != velorix_core::view_plan::NATIVE_DAG_STATE_CODEC_V1
            || body.plan_hash != self.plan_hash
            || body.physical_hash != self.physical_hash
        {
            return Err(engine_error("native DAG checkpoint identity mismatch"));
        }
        if body.state_format_version != 0 && body.state_format_version != STATE_FORMAT_VERSION_V2 {
            return Err(engine_error("unsupported native DAG state format version"));
        }
        let is_v2 = body.state_format_version == STATE_FORMAT_VERSION_V2;
        if is_v2 {
            if !body.sources.is_empty()
                || !body.groups.is_empty()
                || !body.joins.is_empty()
                || !body.analytic_windows.is_empty()
                || !body.watermark_gates.is_empty()
                || !body.output.is_empty()
            {
                return Err(engine_error("mixed v1/v2 checkpoint state fields"));
            }
        } else if body.sources_omitted
            || body.output_ipc.is_some()
            || !body.sources_ipc.is_empty()
            || !body.groups_ipc.is_empty()
            || !body.joins_ipc.is_empty()
            || !body.analytic_windows_ipc.is_empty()
            || !body.watermark_gates_ipc.is_empty()
        {
            return Err(engine_error("mixed v1/v2 checkpoint state fields"));
        }
        if body.sources_omitted && self.retains_sources() {
            return Err(engine_error("checkpoint omits required replay sources"));
        }
        if body.sources_omitted && (!body.sources.is_empty() || !body.sources_ipc.is_empty()) {
            return Err(engine_error("sources present when sources_omitted is true"));
        }
        let max_bytes = self.limits.max_checkpoint_bytes;
        let mut sources = BTreeMap::new();
        if is_v2 {
            for (id, encoded) in body.sources_ipc {
                let schema = self
                    .schedule
                    .sources
                    .get(&id)
                    .ok_or_else(|| engine_error("checkpoint source mismatch"))?;
                let bag = decode_row_bag_ipc(&encoded, schema, max_bytes).map_err(engine_error)?;
                if sources.insert(id, bag).is_some() {
                    return Err(engine_error("duplicate checkpoint source"));
                }
            }
        } else {
            for (id, rows) in body.sources {
                let schema = self
                    .schedule
                    .sources
                    .get(&id)
                    .ok_or_else(|| engine_error("checkpoint source mismatch"))?;
                let mut bag = RowBag::new();
                preflight_fixed_binary(schema, rows.len(), max_bytes, true)
                    .map_err(engine_error)?;
                preflight_struct_slots(schema, rows.len(), max_bytes).map_err(engine_error)?;
                for row in rows {
                    let batch = row_batch(&row, schema).map_err(engine_error)?;
                    let key = row_key(&batch, 0).map_err(engine_error)?;
                    if bag.insert(key, row).is_some() {
                        return Err(engine_error("duplicate checkpoint row"));
                    }
                }
                if sources.insert(id, bag).is_some() {
                    return Err(engine_error("duplicate checkpoint source"));
                }
            }
        }
        let schema = &self.schedule.nodes[&self.schedule.output].schema;
        let bucket_count = if is_v2 {
            body.state_bucket_count.max(1)
        } else {
            LEGACY_STATE_BUCKET_COUNT
        };
        let output_window_col = self.schedule.output_window_column();
        let mut output = BucketedRowBag::new();
        if is_v2 {
            let encoded = body
                .output_ipc
                .as_ref()
                .ok_or_else(|| engine_error("missing v2 output_ipc"))?;
            let decoded = decode_rows_ipc(encoded, schema, max_bytes).map_err(engine_error)?;
            for (key, row) in decoded {
                let bucket =
                    output_bucket_key_from_cells(&key, &row.cells, output_window_col, bucket_count);
                let bag = Arc::make_mut(output.entry(bucket).or_default());
                if bag.insert(key, row).is_some() {
                    return Err(engine_error("duplicate checkpoint output"));
                }
            }
        } else {
            preflight_fixed_binary(schema, body.output.len(), max_bytes, true)
                .map_err(engine_error)?;
            for row in body.output {
                let batch = row_batch(&row, schema).map_err(engine_error)?;
                let key = row_key(&batch, 0).map_err(engine_error)?;
                let bucket =
                    output_bucket_key_from_cells(&key, &row.cells, output_window_col, bucket_count);
                let bag = Arc::make_mut(output.entry(bucket).or_default());
                if bag.insert(key, row).is_some() {
                    return Err(engine_error("duplicate checkpoint output"));
                }
            }
        }
        let mut applied_epochs = BTreeSet::new();
        if body.applied.len() > 1024
            || body.applied.iter().any(|(key, epoch)| {
                key.trim().is_empty()
                    || key.len() > EpochIdempotencyKey::MAX_BYTES
                    || !applied_epochs.insert(*epoch)
            })
            || (body.epoch == 0
                && (!body.applied.is_empty()
                    || !body.frontiers.is_empty()
                    || !body.event_frontiers.is_empty()
                    || sources.values().any(|bag| !bag.is_empty())))
            || (body.epoch > 0 && !applied_epochs.contains(&body.epoch))
            || body
                .applied
                .values()
                .any(|epoch| *epoch == 0 || *epoch > body.epoch)
            || body.counts.iter().any(|(id, count)| {
                *count < 0
                    || !matches!(
                        self.schedule.nodes.get(id).map(|n| &n.op),
                        Some(NodeOp::GlobalCount { .. })
                    )
            })
            || self.schedule.nodes.iter().any(|(id, node)| {
                matches!(&node.op, NodeOp::GlobalCount { .. }) && !body.counts.contains_key(id)
            })
        {
            return Err(engine_error("invalid checkpoint epoch or counts"));
        }
        let mut seen = BTreeSet::new();
        for frontier in &body.frontiers {
            if frontier.stream_id.trim().is_empty()
                || !self.schedule.sources.keys().any(|s| {
                    s.relation_id == frontier.relation_id
                        && s.relation_version == frontier.relation_version
                })
                || !seen.insert((
                    &frontier.relation_id,
                    &frontier.relation_version,
                    &frontier.stream_id,
                    frontier.partition_id,
                ))
            {
                return Err(engine_error("invalid checkpoint frontier"));
            }
        }
        let mut seen_events = BTreeSet::new();
        for frontier in &body.event_frontiers {
            let valid_catalog = self.catalogs.iter().any(|catalog| {
                catalog.relation_schema.relation_id == frontier.relation_id
                    && catalog.relation_schema.relation_version == frontier.relation_version
                    && catalog.schema_fingerprint.to_string() == frontier.schema_fingerprint
                    && catalog.relation_schema.event_time_column_id.as_deref()
                        == Some(frontier.event_time_column_id.as_str())
            });
            if !valid_catalog
                || frontier.stream_id.trim().is_empty()
                || frontier.watermark_ns > frontier.max_observed_event_time_ns
                || !seen_events.insert((
                    &frontier.relation_id,
                    &frontier.relation_version,
                    &frontier.schema_fingerprint,
                    &frontier.stream_id,
                    frontier.partition_id,
                ))
                || !body.frontiers.iter().any(|f| {
                    f.relation_id == frontier.relation_id
                        && f.relation_version == frontier.relation_version
                        && f.stream_id == frontier.stream_id
                        && f.partition_id == frontier.partition_id
                })
            {
                return Err(engine_error("invalid checkpoint event frontier"));
            }
        }
        for (source, bag) in &sources {
            if !bag.is_empty()
                && !body.frontiers.iter().any(|frontier| {
                    frontier.relation_id == source.relation_id
                        && frontier.relation_version == source.relation_version
                })
            {
                return Err(engine_error("checkpoint source has no frontier"));
            }
        }
        let mut groups: BTreeMap<String, BucketedGroupState> = BTreeMap::new();
        let insert_flat_groups = |id: &str, flat: GroupState| -> BucketedGroupState {
            let has_legacy_cold_ref = body.cold_state_refs.keys().any(|k| {
                matches!(
                    parse_cold_chunk_key(k, bucket_count),
                    Some(ColdChunkKindV1::GroupBucket { node_id, .. }) if node_id == id
                )
            });
            let window_key_pos = if has_legacy_cold_ref {
                None
            } else {
                self.schedule.nodes.get(id).and_then(|node| match &node.op {
                    NodeOp::GroupAggregate {
                        input,
                        group_ordinals,
                        ..
                    } => self
                        .schedule
                        .group_window_key_position(input, group_ordinals),
                    _ => None,
                })
            };
            let mut buckets: BucketedGroupState = BTreeMap::new();
            for (g_key, bag) in flat {
                let b = group_bucket_key_from_encoded(&g_key, &bag, window_key_pos, bucket_count);
                Arc::make_mut(buckets.entry(b).or_default()).insert(g_key, bag);
            }
            buckets
        };
        if is_v2 {
            for (id, encoded) in body.groups_ipc {
                let plan = self
                    .schedule
                    .checkpoint_group_plan(&id)
                    .map_err(engine_error)?;
                let decoded =
                    decode_group_state_v2(&encoded, &plan, max_bytes).map_err(engine_error)?;
                groups.insert(id.clone(), insert_flat_groups(&id, decoded));
            }
        } else {
            for (id, flat) in body.groups {
                groups.insert(id.clone(), insert_flat_groups(&id, flat));
            }
        }
        let mut joins = BTreeMap::new();
        if is_v2 {
            for (id, stored_join) in body.joins_ipc {
                let Some(node) = self.schedule.nodes.get(&id) else {
                    return Err(engine_error("unknown join node in checkpoint"));
                };
                let NodeOp::Join {
                    left_keys,
                    right_keys,
                    left_schema,
                    right_schema,
                    ..
                } = &node.op
                else {
                    return Err(engine_error("checkpoint join state node kind mismatch"));
                };
                let mut js = JoinState::default();
                for (rk, row) in decode_rows_ipc(&stored_join.left, left_schema, max_bytes)
                    .map_err(engine_error)?
                {
                    if let Some(jk) = join_key_from_cells(&row.cells, left_keys) {
                        if js
                            .left_by_key
                            .entry(jk)
                            .or_default()
                            .insert(rk, row)
                            .is_some()
                        {
                            return Err(engine_error("duplicate checkpoint join left row"));
                        }
                    } else if js.null_left.insert(rk, row).is_some() {
                        return Err(engine_error("duplicate checkpoint join null left row"));
                    }
                }
                for (rk, row) in decode_rows_ipc(&stored_join.right, right_schema, max_bytes)
                    .map_err(engine_error)?
                {
                    if let Some(jk) = join_key_from_cells(&row.cells, right_keys) {
                        if js
                            .right_by_key
                            .entry(jk)
                            .or_default()
                            .insert(rk, row)
                            .is_some()
                        {
                            return Err(engine_error("duplicate checkpoint join right row"));
                        }
                    } else if js.null_right.insert(rk, row).is_some() {
                        return Err(engine_error("duplicate checkpoint join null right row"));
                    }
                }
                if node.op.is_left_in_mark() {
                    for (&bucket, summary) in &stored_join.in_mark_cold {
                        if bucket >= bucket_count
                            || (bucket != 0 && summary.has_null)
                            || !body
                                .cold_state_refs
                                .contains_key(&join_bucket_cold_key(&id, bucket))
                        {
                            return Err(engine_error("invalid LeftInMark cold summary"));
                        }
                    }
                    js.in_mark_cold = stored_join.in_mark_cold;
                    js.index_in_mark();
                } else if !stored_join.in_mark_cold.is_empty() {
                    return Err(engine_error("unexpected LeftInMark cold summary"));
                }
                joins.insert(id, js);
            }
        } else {
            for (id, stored_join) in body.joins {
                let Some(node) = self.schedule.nodes.get(&id) else {
                    return Err(engine_error("unknown join node in checkpoint"));
                };
                let NodeOp::Join {
                    left_keys,
                    right_keys,
                    left_schema,
                    right_schema,
                    ..
                } = &node.op
                else {
                    return Err(engine_error("checkpoint join state node kind mismatch"));
                };
                let mut js = JoinState::default();
                for row in stored_join.left {
                    let batch = row_batch(&row, left_schema).map_err(engine_error)?;
                    let rk = row_key(&batch, 0).map_err(engine_error)?;
                    if let Some(jk) = join_key_from_cells(&row.cells, left_keys) {
                        if js
                            .left_by_key
                            .entry(jk)
                            .or_default()
                            .insert(rk, row)
                            .is_some()
                        {
                            return Err(engine_error("duplicate checkpoint join left row"));
                        }
                    } else if js.null_left.insert(rk, row).is_some() {
                        return Err(engine_error("duplicate checkpoint join null left row"));
                    }
                }
                for row in stored_join.right {
                    let batch = row_batch(&row, right_schema).map_err(engine_error)?;
                    let rk = row_key(&batch, 0).map_err(engine_error)?;
                    if let Some(jk) = join_key_from_cells(&row.cells, right_keys) {
                        if js
                            .right_by_key
                            .entry(jk)
                            .or_default()
                            .insert(rk, row)
                            .is_some()
                        {
                            return Err(engine_error("duplicate checkpoint join right row"));
                        }
                    } else if js.null_right.insert(rk, row).is_some() {
                        return Err(engine_error("duplicate checkpoint join null right row"));
                    }
                }
                if node.op.is_left_in_mark() {
                    js.index_in_mark();
                }
                joins.insert(id, js);
            }
        }
        let mut analytic_windows = BTreeMap::new();
        if is_v2 {
            for (id, encoded) in body.analytic_windows_ipc {
                let Some(node) = self.schedule.nodes.get(&id) else {
                    return Err(engine_error("unknown analytic window node in checkpoint"));
                };
                let NodeOp::AnalyticWindow { input_schema, .. } = &node.op else {
                    return Err(engine_error(
                        "checkpoint analytic window state node kind mismatch",
                    ));
                };
                let bag =
                    decode_row_bag_ipc(&encoded, input_schema, max_bytes).map_err(engine_error)?;
                analytic_windows.insert(id, bag);
            }
        } else {
            for (id, rows) in body.analytic_windows {
                let Some(node) = self.schedule.nodes.get(&id) else {
                    return Err(engine_error("unknown analytic window node in checkpoint"));
                };
                let NodeOp::AnalyticWindow { input_schema, .. } = &node.op else {
                    return Err(engine_error(
                        "checkpoint analytic window state node kind mismatch",
                    ));
                };
                let mut bag = RowBag::new();
                for row in rows {
                    let batch = row_batch(&row, input_schema).map_err(engine_error)?;
                    let rk = row_key(&batch, 0).map_err(engine_error)?;
                    if bag.insert(rk, row).is_some() {
                        return Err(engine_error("duplicate checkpoint analytic window row"));
                    }
                }
                analytic_windows.insert(id, bag);
            }
        }
        let mut watermark_gates = BTreeMap::new();
        if is_v2 {
            for (id, stored) in body.watermark_gates_ipc {
                let Some(node) = self.schedule.nodes.get(&id) else {
                    return Err(engine_error("unknown watermark gate node in checkpoint"));
                };
                if !matches!(&node.op, NodeOp::WatermarkGate { .. }) {
                    return Err(engine_error(
                        "checkpoint watermark gate state node kind mismatch",
                    ));
                }
                let decode_map = |m: BTreeMap<i64, ColumnarBagV2>| -> Result<
                    BTreeMap<i64, RowBag>,
                    velorix_core::standing_program::StandingProgramRuntimeError,
                > {
                    let mut out = BTreeMap::new();
                    for (end, encoded) in m {
                        let bag = decode_row_bag_ipc(&encoded, &node.schema, max_bytes)
                            .map_err(engine_error)?;
                        if !bag.is_empty() {
                            out.insert(end, bag);
                        }
                    }
                    Ok(out)
                };
                watermark_gates.insert(
                    id,
                    WatermarkGateState {
                        held_by_end: decode_map(stored.held_by_end)?,
                        released_by_end: decode_map(stored.released_by_end)?,
                    },
                );
            }
        } else {
            for (id, stored) in body.watermark_gates {
                let Some(node) = self.schedule.nodes.get(&id) else {
                    return Err(engine_error("unknown watermark gate node in checkpoint"));
                };
                if !matches!(&node.op, NodeOp::WatermarkGate { .. }) {
                    return Err(engine_error(
                        "checkpoint watermark gate state node kind mismatch",
                    ));
                }
                let decode_map = |m: BTreeMap<i64, Vec<StoredRow>>| -> Result<
                    BTreeMap<i64, RowBag>,
                    velorix_core::standing_program::StandingProgramRuntimeError,
                > {
                    let mut out = BTreeMap::new();
                    for (end, rows) in m {
                        let mut bag = RowBag::new();
                        for row in rows {
                            let batch = row_batch(&row, &node.schema).map_err(engine_error)?;
                            let rk = row_key(&batch, 0).map_err(engine_error)?;
                            if bag.insert(rk, row).is_some() {
                                return Err(engine_error(
                                    "duplicate checkpoint watermark gate row",
                                ));
                            }
                        }
                        if !bag.is_empty() {
                            out.insert(end, bag);
                        }
                    }
                    Ok(out)
                };
                watermark_gates.insert(
                    id,
                    WatermarkGateState {
                        held_by_end: decode_map(stored.held_by_end)?,
                        released_by_end: decode_map(stored.released_by_end)?,
                    },
                );
            }
        }
        // Validate cold_state_refs integrity and ensure no hot/cold overlap.
        for (key, reference) in &body.cold_state_refs {
            if reference.window_key != *key
                || !reference.state_root.object_key.ends_with(".arrow")
                || !reference
                    .state_root
                    .content_hash
                    .strip_prefix("sha256:")
                    .is_some_and(|h| h.len() == 64 && h.bytes().all(|b| b.is_ascii_hexdigit()))
            {
                return Err(engine_error("invalid cold_state_ref in checkpoint"));
            }
            match parse_cold_chunk_key(key, bucket_count) {
                Some(ColdChunkKindV1::WatermarkGateReleased {
                    node_id,
                    window_end_ns,
                }) => {
                    if !matches!(
                        self.schedule.nodes.get(&node_id).map(|n| &n.op),
                        Some(NodeOp::WatermarkGate { .. })
                    ) {
                        return Err(engine_error("cold watermark ref node mismatch"));
                    }
                    if watermark_gates
                        .get(&node_id)
                        .and_then(|ws| ws.released_by_end.get(&window_end_ns))
                        .is_some_and(|bag| !bag.is_empty())
                    {
                        return Err(engine_error("overlapping hot and cold watermark window"));
                    }
                }
                Some(ColdChunkKindV1::GroupBucket { node_id, bucket }) => {
                    if !matches!(
                        self.schedule.nodes.get(&node_id).map(|n| &n.op),
                        Some(NodeOp::GroupAggregate { .. })
                    ) {
                        return Err(engine_error("cold group ref node mismatch"));
                    }
                    if groups
                        .get(&node_id)
                        .and_then(|buckets| buckets.get(&GroupBucketKey::Hash(bucket)))
                        .is_some_and(|gs| !gs.is_empty())
                    {
                        return Err(engine_error("overlapping hot and cold group bucket"));
                    }
                }
                Some(ColdChunkKindV1::GroupWindowBucket {
                    node_id,
                    window_ns,
                    bucket,
                }) => {
                    if !matches!(
                        self.schedule.nodes.get(&node_id).map(|n| &n.op),
                        Some(NodeOp::GroupAggregate { .. })
                    ) {
                        return Err(engine_error("cold group ref node mismatch"));
                    }
                    if groups
                        .get(&node_id)
                        .and_then(|buckets| {
                            buckets.get(&GroupBucketKey::Window { window_ns, bucket })
                        })
                        .is_some_and(|gs| !gs.is_empty())
                    {
                        return Err(engine_error("overlapping hot and cold group bucket"));
                    }
                }
                Some(ColdChunkKindV1::JoinBucket { node_id, bucket }) => {
                    if !matches!(
                        self.schedule.nodes.get(&node_id).map(|n| &n.op),
                        Some(NodeOp::Join { .. })
                    ) {
                        return Err(engine_error("cold join ref node mismatch"));
                    }
                    if self.schedule.nodes[&node_id].op.is_left_in_mark()
                        && !joins
                            .get(&node_id)
                            .is_some_and(|js| js.in_mark_cold.contains_key(&bucket))
                    {
                        return Err(engine_error("missing LeftInMark cold summary"));
                    }
                    if joins.get(&node_id).is_some_and(|js| {
                        js.left_by_key
                            .keys()
                            .chain(js.right_by_key.keys())
                            .any(|k| state_bucket_for_key_with_count(k, bucket_count) == bucket)
                            || (bucket == 0
                                && (!js.null_left.is_empty() || !js.null_right.is_empty()))
                    }) {
                        return Err(engine_error("overlapping hot and cold join bucket"));
                    }
                }
                None => return Err(engine_error("unrecognized cold_state_ref key")),
            }
        }
        if body.sources_omitted {
            self.validate_restored_structural(&groups, &watermark_gates)?;
        } else {
            self.validate_restored_bags(
                &sources,
                &body.counts,
                &groups,
                &analytic_windows,
                &watermark_gates,
                &body.event_frontiers,
                &output,
                body.epoch > 0,
            )?;
        }
        Ok(EngineState {
            epoch: body.epoch,
            bucket_count,
            applied: body.applied,
            sources,
            counts: body.counts,
            groups,
            joins,
            analytic_windows,
            watermark_gates,
            output,
            frontiers: body.frontiers,
            event_frontiers: body.event_frontiers,
            cold_state_refs: body.cold_state_refs,
            bucket_last_epoch: body.bucket_last_epoch,
            hydrated_cold_keys: BTreeSet::new(),
            in_mark_read_bytes: 0,
        })
    }

    // Validate only the incoming bucket. Source-backed restore instead compares
    // the complete groups reconstructed by SnapshotReplay.
    fn validate_restored_group_bucket(
        &self,
        groups: &GroupState,
        plan: &GroupPlan<'_>,
    ) -> Result<(), String> {
        // Match group_row_key, not exact row identity (signed zero and NaNs).
        let mut derived = Vec::new();
        for (key, bag) in groups {
            let mut total_rows = 0;
            let mut remaining_bytes = self.limits.max_expansion_bytes;
            let mut budget = GroupBudget {
                total_rows: &mut total_rows,
                remaining_bytes: &mut remaining_bytes,
                limits: self.limits,
                snapshot: true,
            };
            if let Some(acc) = &bag.algebraic {
                derived.clear();
                for cell in &acc.key_cells {
                    append_cell_key(&mut derived, cell, true);
                }
                if derived != *key {
                    return Err("checkpoint group key mismatch".into());
                }
                let cells = algebraic_group_output_cells(acc, plan)?;
                reserve_algebraic_group_row(&cells, plan, &mut budget)?;
                continue;
            }
            if plan.group_ordinals.is_empty() {
                // A global group has an empty key even when it has no rows.
                if !key.is_empty() {
                    return Err("checkpoint group key mismatch".into());
                }
            } else {
                if bag.rows.is_empty() {
                    return Err("checkpoint source, aggregate, or output mismatch".into());
                }
                for row in bag.rows.values() {
                    derived.clear();
                    for &ordinal in plan.group_ordinals {
                        let cell = row
                            .cells
                            .get(ordinal)
                            .ok_or("missing checkpoint group key")?;
                        append_cell_key(&mut derived, cell, true);
                    }
                    if derived != *key {
                        return Err("checkpoint group key mismatch".into());
                    }
                }
            }
            let (_, extrema) = integer_group_row(&bag.rows, plan, &mut budget)?;
            if extrema != bag.extrema {
                return Err("checkpoint source, aggregate, or output mismatch".into());
            }
        }
        Ok(())
    }

    /// Structural integrity validation used when raw `sources` are omitted
    /// (stateful DAGs with compact columnar IPC checkpoints).
    fn validate_restored_structural(
        &self,
        groups: &BTreeMap<String, BucketedGroupState>,
        watermark_gates: &BTreeMap<String, WatermarkGateState>,
    ) -> Result<(), velorix_core::standing_program::StandingProgramRuntimeError> {
        for (id, buckets) in groups {
            let plan = self
                .schedule
                .checkpoint_group_plan(id)
                .map_err(engine_error)?;
            for gs in buckets.values() {
                self.validate_restored_group_bucket(gs, &plan)
                    .map_err(engine_error)?;
            }
        }
        for (id, ws) in watermark_gates {
            let Some(node) = self.schedule.nodes.get(id) else {
                return Err(engine_error("unknown watermark gate node in checkpoint"));
            };
            let NodeOp::WatermarkGate {
                window_end_ordinal, ..
            } = &node.op
            else {
                return Err(engine_error(
                    "checkpoint watermark gate state node kind mismatch",
                ));
            };
            for (end, bag) in ws.held_by_end.iter().chain(ws.released_by_end.iter()) {
                for row in bag.values() {
                    if row.cells.get(*window_end_ordinal) != Some(&StoredCell::Signed(*end)) {
                        return Err(engine_error(
                            "checkpoint watermark gate window_end mismatch",
                        ));
                    }
                }
            }
        }
        Ok(())
    }

    pub(super) fn cold_chunk_object_key(binding: &str, reference: &EventTimeStateRef) -> String {
        format!(
            "v1/state/materialized-view-runtime/{binding}/native-dag/{}/{}/{}.arrow",
            super::stable_bytes_hash(reference.window_key.as_bytes()),
            reference.logical_epoch,
            reference.state_root.content_hash,
        )
    }

    fn build_cold_chunk_object(
        &self,
        binding: &str,
        state: &EngineState,
        kind: ColdChunkKindV1,
        logical_epoch: LogicalEpoch,
    ) -> Result<EventTimeStateObject, velorix_core::standing_program::StandingProgramRuntimeError>
    {
        let (window_key, watermark_rows, group_bucket, join_bucket) = match &kind {
            ColdChunkKindV1::WatermarkGateReleased {
                node_id,
                window_end_ns,
            } => {
                let node = self
                    .schedule
                    .nodes
                    .get(node_id)
                    .ok_or_else(|| engine_error("unknown watermark gate node"))?;
                let bag = state
                    .watermark_gates
                    .get(node_id)
                    .and_then(|ws| ws.released_by_end.get(window_end_ns))
                    .ok_or_else(|| engine_error("missing released watermark window"))?;
                (
                    watermark_gate_cold_key(node_id, *window_end_ns),
                    Some(encode_row_bag_ipc(bag, &node.schema).map_err(engine_error)?),
                    None,
                    None,
                )
            }
            ColdChunkKindV1::GroupBucket { node_id, bucket } => {
                let node = self
                    .schedule
                    .nodes
                    .get(node_id)
                    .ok_or_else(|| engine_error("unknown group node"))?;
                let NodeOp::GroupAggregate { input, .. } = &node.op else {
                    return Err(engine_error("cold group chunk node kind mismatch"));
                };
                let gs = state
                    .groups
                    .get(node_id)
                    .and_then(|buckets| buckets.get(&GroupBucketKey::Hash(*bucket)))
                    .ok_or_else(|| engine_error("missing group state"))?;
                let encoded = encode_group_state_v2(gs.iter(), &self.schedule.nodes[input].schema)
                    .map_err(engine_error)?;
                if !group_state_has_non_empty_payload(&encoded) {
                    return Err(engine_error("empty group bucket export"));
                }
                (
                    group_bucket_cold_key(node_id, *bucket),
                    None,
                    Some(encoded),
                    None,
                )
            }
            ColdChunkKindV1::GroupWindowBucket {
                node_id,
                window_ns,
                bucket,
            } => {
                let node = self
                    .schedule
                    .nodes
                    .get(node_id)
                    .ok_or_else(|| engine_error("unknown group node"))?;
                let NodeOp::GroupAggregate { input, .. } = &node.op else {
                    return Err(engine_error("cold group chunk node kind mismatch"));
                };
                let key = GroupBucketKey::Window {
                    window_ns: *window_ns,
                    bucket: *bucket,
                };
                let gs = state
                    .groups
                    .get(node_id)
                    .and_then(|buckets| buckets.get(&key))
                    .ok_or_else(|| engine_error("missing group state"))?;
                let encoded = encode_group_state_v2(gs.iter(), &self.schedule.nodes[input].schema)
                    .map_err(engine_error)?;
                if !group_state_has_non_empty_payload(&encoded) {
                    return Err(engine_error("empty group bucket export"));
                }
                (
                    group_bucket_key_cold_key(node_id, key),
                    None,
                    Some(encoded),
                    None,
                )
            }
            ColdChunkKindV1::JoinBucket { node_id, bucket } => {
                let node = self
                    .schedule
                    .nodes
                    .get(node_id)
                    .ok_or_else(|| engine_error("unknown join node"))?;
                let NodeOp::Join {
                    left_schema,
                    right_schema,
                    ..
                } = &node.op
                else {
                    return Err(engine_error("cold join chunk node kind mismatch"));
                };
                let js = state
                    .joins
                    .get(node_id)
                    .ok_or_else(|| engine_error("missing join state"))?;
                let mut left_rows: Vec<&StoredRow> = Vec::new();
                for (jk, bag) in &js.left_by_key {
                    if state_bucket_for_key_with_count(jk, state.bucket_count) == *bucket {
                        left_rows.extend(bag.values());
                    }
                }
                if *bucket == 0 {
                    left_rows.extend(js.null_left.values());
                }
                let mut right_rows: Vec<&StoredRow> = Vec::new();
                for (jk, bag) in &js.right_by_key {
                    if state_bucket_for_key_with_count(jk, state.bucket_count) == *bucket {
                        right_rows.extend(bag.values());
                    }
                }
                if *bucket == 0 {
                    right_rows.extend(js.null_right.values());
                }
                if left_rows.is_empty() && right_rows.is_empty() {
                    return Err(engine_error("empty join bucket export"));
                }
                (
                    join_bucket_cold_key(node_id, *bucket),
                    None,
                    None,
                    Some(StoredJoinStateV2 {
                        left: encode_rows_ipc(&left_rows, left_schema).map_err(engine_error)?,
                        right: encode_rows_ipc(&right_rows, right_schema).map_err(engine_error)?,
                        in_mark_cold: BTreeMap::new(),
                    }),
                )
            }
        };
        let chunk = ColdNativeDagChunkV1 {
            schema_version: 1,
            runtime_binding: binding.to_owned(),
            window_key: window_key.clone(),
            logical_epoch,
            kind,
            watermark_rows,
            group_bucket,
            join_bucket,
        };
        let payload = self.limits.checkpoint_arrow(&chunk)?;
        let content_hash = super::stable_bytes_hash(payload.as_bytes());
        let mut reference = EventTimeStateRef {
            window_key,
            logical_epoch,
            state_root: DurableStateRoot {
                object_key: String::new(),
                content_hash,
            },
        };
        reference.state_root.object_key = Self::cold_chunk_object_key(binding, &reference);
        Ok(EventTimeStateObject { reference, payload })
    }

    pub(super) fn export_cold_chunks(
        &self,
        binding: &str,
        state: &EngineState,
    ) -> Result<
        Vec<EventTimeStateObject>,
        velorix_core::standing_program::StandingProgramRuntimeError,
    > {
        let mut objects = Vec::new();
        let mut batch_bytes = 0usize;
        // Phase 2: offload closed WatermarkGate released windows.
        for (id, node) in &self.schedule.nodes {
            let NodeOp::WatermarkGate {
                watermark_sources,
                lateness_allowance_ns,
                ..
            } = &node.op
            else {
                continue;
            };
            let Some(wm) = effective_gate_watermark(
                &state.event_frontiers,
                watermark_sources,
                *lateness_allowance_ns,
            ) else {
                continue;
            };
            let Some(ws) = state.watermark_gates.get(id) else {
                continue;
            };
            for (&end, bag) in ws.released_by_end.range(..=wm) {
                if bag.is_empty() {
                    continue;
                }
                let key = watermark_gate_cold_key(id, end);
                if state.cold_state_refs.contains_key(&key) {
                    continue;
                }
                let object = self.build_cold_chunk_object(
                    binding,
                    state,
                    ColdChunkKindV1::WatermarkGateReleased {
                        node_id: id.clone(),
                        window_end_ns: end,
                    },
                    state.epoch,
                )?;
                if !objects.is_empty()
                    && batch_bytes.saturating_add(object.payload.len())
                        > MAX_COLD_EXPORT_BATCH_BYTES
                {
                    return Ok(objects);
                }
                batch_bytes = batch_bytes.saturating_add(object.payload.len());
                objects.push(object);
                if objects.len() >= MAX_COLD_EXPORT_OBJECTS {
                    return Ok(objects);
                }
            }
        }
        // Phase 3: spill coldest GroupBucket / JoinBucket chunks when hot bytes exceed budget.
        let mut hot_bytes = state.hot_resident_state_bytes();
        if hot_bytes > self.limits.max_hot_state_bytes {
            let mut bucket_bytes: BTreeMap<String, (usize, ColdChunkKindV1)> = BTreeMap::new();
            for (id, buckets) in &state.groups {
                for (&bucket, gs) in buckets {
                    if gs.is_empty() {
                        continue;
                    }
                    let key = group_bucket_key_cold_key(id, bucket);
                    if state.cold_state_refs.contains_key(&key) {
                        continue;
                    }
                    let sz: usize = gs
                        .iter()
                        .map(|(g_key, bag)| {
                            g_key.len().saturating_add(estimate_group_bag_bytes(bag))
                        })
                        .sum();
                    let kind = match bucket {
                        GroupBucketKey::Hash(b) => ColdChunkKindV1::GroupBucket {
                            node_id: id.clone(),
                            bucket: b,
                        },
                        GroupBucketKey::Window {
                            window_ns,
                            bucket: b,
                        } => ColdChunkKindV1::GroupWindowBucket {
                            node_id: id.clone(),
                            window_ns,
                            bucket: b,
                        },
                    };
                    bucket_bytes.insert(key, (sz, kind));
                }
            }
            for (id, js) in &state.joins {
                for (jk, bag) in &js.left_by_key {
                    let bucket = state_bucket_for_key_with_count(jk, state.bucket_count);
                    let key = join_bucket_cold_key(id, bucket);
                    if state.cold_state_refs.contains_key(&key) {
                        continue;
                    }
                    let entry = bucket_bytes.entry(key).or_insert_with(|| {
                        (
                            0,
                            ColdChunkKindV1::JoinBucket {
                                node_id: id.clone(),
                                bucket,
                            },
                        )
                    });
                    entry.0 = entry
                        .0
                        .saturating_add(jk.len())
                        .saturating_add(js.in_mark_index_bytes(jk))
                        .saturating_add(estimate_bag_bytes(bag));
                }
                for (jk, bag) in &js.right_by_key {
                    let bucket = state_bucket_for_key_with_count(jk, state.bucket_count);
                    let key = join_bucket_cold_key(id, bucket);
                    if state.cold_state_refs.contains_key(&key) {
                        continue;
                    }
                    let entry = bucket_bytes.entry(key).or_insert_with(|| {
                        (
                            0,
                            ColdChunkKindV1::JoinBucket {
                                node_id: id.clone(),
                                bucket,
                            },
                        )
                    });
                    entry.0 = entry
                        .0
                        .saturating_add(jk.len())
                        .saturating_add(estimate_bag_bytes(bag));
                }
                if !js.null_left.is_empty() || !js.null_right.is_empty() {
                    let key = join_bucket_cold_key(id, 0);
                    if !state.cold_state_refs.contains_key(&key) {
                        let entry = bucket_bytes.entry(key).or_insert_with(|| {
                            (
                                0,
                                ColdChunkKindV1::JoinBucket {
                                    node_id: id.clone(),
                                    bucket: 0,
                                },
                            )
                        });
                        entry.0 = entry
                            .0
                            .saturating_add(estimate_bag_bytes(&js.null_left))
                            .saturating_add(estimate_bag_bytes(&js.null_right));
                    }
                }
            }
            let mut ranked: Vec<(u64, String, usize, ColdChunkKindV1)> = bucket_bytes
                .into_iter()
                .map(|(key, (sz, kind))| {
                    let last_epoch = state.bucket_last_epoch.get(&key).copied().unwrap_or(0);
                    (last_epoch, key, sz, kind)
                })
                .collect();
            ranked.sort_by(|a, b| a.0.cmp(&b.0).then_with(|| a.1.cmp(&b.1)));
            for (spilled, (_, _, sz, kind)) in ranked.into_iter().enumerate() {
                if hot_bytes <= self.limits.max_hot_state_bytes
                    || spilled >= MAX_SPILL_BUCKETS_PER_EXPORT
                    || objects.len() >= MAX_COLD_EXPORT_OBJECTS
                {
                    break;
                }
                let object = self.build_cold_chunk_object(binding, state, kind, state.epoch)?;
                if !objects.is_empty()
                    && batch_bytes.saturating_add(object.payload.len())
                        > MAX_COLD_EXPORT_BATCH_BYTES
                {
                    break;
                }
                batch_bytes = batch_bytes.saturating_add(object.payload.len());
                hot_bytes = hot_bytes.saturating_sub(sz);
                objects.push(object);
            }
        }
        Ok(objects)
    }

    pub(super) fn stage_cold_chunks(
        &self,
        binding: &str,
        state: &mut EngineState,
        references: &[EventTimeStateRef],
    ) -> Result<(), velorix_core::standing_program::StandingProgramRuntimeError> {
        let mut seen = BTreeSet::new();
        for reference in references {
            if !seen.insert(&reference.window_key)
                || state.cold_state_refs.contains_key(&reference.window_key)
            {
                return Err(engine_error("event_time_state_stale_export"));
            }
            let kind = parse_cold_chunk_key(&reference.window_key, state.bucket_count)
                .ok_or_else(|| engine_error("event_time_state_stale_export"))?;
            let expected = self.build_cold_chunk_object(binding, state, kind, state.epoch)?;
            if expected.reference != *reference {
                return Err(engine_error("event_time_state_stale_export"));
            }
        }
        for reference in references {
            state
                .cold_state_refs
                .insert(reference.window_key.clone(), reference.clone());
        }
        Ok(())
    }

    pub(super) fn acknowledge_cold_chunks(
        &self,
        state: &mut EngineState,
        references: &[EventTimeStateRef],
    ) -> Result<(), velorix_core::standing_program::StandingProgramRuntimeError> {
        let mut seen = BTreeSet::new();
        for reference in references {
            if !seen.insert(&reference.window_key)
                || state.cold_state_refs.get(&reference.window_key) != Some(reference)
            {
                return Err(engine_error("event_time_state_stale_export"));
            }
        }
        for reference in references {
            state.hydrated_cold_keys.remove(&reference.window_key);
            if let Some(kind) = parse_cold_chunk_key(&reference.window_key, state.bucket_count) {
                match kind {
                    ColdChunkKindV1::WatermarkGateReleased {
                        node_id,
                        window_end_ns,
                    } => {
                        if let Some(ws) = state.watermark_gates.get_mut(&node_id) {
                            ws.released_by_end.remove(&window_end_ns);
                        }
                    }
                    ColdChunkKindV1::GroupBucket { node_id, bucket } => {
                        if let Some(buckets) = state.groups.get_mut(&node_id) {
                            buckets.remove(&GroupBucketKey::Hash(bucket));
                        }
                    }
                    ColdChunkKindV1::GroupWindowBucket {
                        node_id,
                        window_ns,
                        bucket,
                    } => {
                        if let Some(buckets) = state.groups.get_mut(&node_id) {
                            buckets.remove(&GroupBucketKey::Window { window_ns, bucket });
                        }
                    }
                    ColdChunkKindV1::JoinBucket { node_id, bucket } => {
                        if let Some(js) = state.joins.get_mut(&node_id) {
                            let mut summary = InMarkCold::default();
                            js.left_by_key.retain(|jk, _| {
                                let keep = state_bucket_for_key_with_count(jk, state.bucket_count)
                                    != bucket;
                                if !keep {
                                    summary.has_unmatched |= js.in_mark_unmatched.remove(jk);
                                }
                                keep
                            });
                            js.right_by_key.retain(|jk, _| {
                                let keep = state_bucket_for_key_with_count(jk, state.bucket_count)
                                    != bucket;
                                summary.has_right |= !keep;
                                keep
                            });
                            if bucket == 0 {
                                summary.has_null = !js.null_right.is_empty();
                                js.null_left.clear();
                                js.null_right.clear();
                            }
                            if self.schedule.nodes[&node_id].op.is_left_in_mark() {
                                js.in_mark_cold.entry(bucket).or_insert(summary);
                            }
                        }
                    }
                }
            }
        }
        Ok(())
    }

    fn resolve_direct_scan_ordinals(
        &self,
        node_id: &str,
        ordinals: &[usize],
    ) -> Option<(SourceId, Vec<usize>)> {
        self.resolve_scan_ordinals(node_id, ordinals, true)
    }

    fn resolve_scan_ordinals(
        &self,
        node_id: &str,
        ordinals: &[usize],
        through_gate: bool,
    ) -> Option<(SourceId, Vec<usize>)> {
        let mut current = node_id;
        let mut mapped = ordinals.to_vec();
        loop {
            let node = self.schedule.nodes.get(current)?;
            match &node.op {
                NodeOp::Scan(source_id) => return Some((source_id.clone(), mapped)),
                NodeOp::Project { input, columns } => {
                    mapped = mapped
                        .into_iter()
                        .map(|o| columns.get(o).copied())
                        .collect::<Option<Vec<_>>>()?;
                    current = input;
                }
                NodeOp::DataFusionProject { input, projection } if !through_gate => {
                    mapped = mapped
                        .into_iter()
                        .map(|index| projection.direct_input_column(index))
                        .collect::<Option<Vec<_>>>()?;
                    current = input;
                }
                NodeOp::WatermarkGate { .. } if !through_gate => return None,
                NodeOp::TypedFilter { input, .. }
                | NodeOp::DataFusionFilter { input, .. }
                | NodeOp::WatermarkGate { input, .. } => {
                    current = input;
                }
                NodeOp::EventTimeWindowAssign { input, .. } => {
                    let in_cols = self.schedule.nodes.get(input)?.schema.fields().len();
                    if mapped.iter().any(|&o| o >= in_cols) {
                        return None;
                    }
                    current = input;
                }
                _ => return None,
            }
        }
    }

    fn resolve_direct_window_assign(
        &self,
        node_id: &str,
    ) -> Option<(
        SourceId,
        usize,
        velorix_core::view_plan::generic_dag::GenericDagWindowKindV1,
    )> {
        let node = self.schedule.nodes.get(node_id)?;
        let NodeOp::WatermarkGate { input, .. } = &node.op else {
            return None;
        };
        let mut current = input.as_str();
        loop {
            let cur_node = self.schedule.nodes.get(current)?;
            match &cur_node.op {
                NodeOp::EventTimeWindowAssign {
                    input: assign_input,
                    time_ordinal,
                    kind,
                } => {
                    let (source_id, mapped) =
                        self.resolve_direct_scan_ordinals(assign_input, &[*time_ordinal])?;
                    return Some((source_id, mapped[0], *kind));
                }
                NodeOp::GroupAggregate { input, .. }
                | NodeOp::Project { input, .. }
                | NodeOp::TypedFilter { input, .. }
                | NodeOp::DataFusionFilter { input, .. }
                | NodeOp::TypedProject { input, .. }
                | NodeOp::DataFusionProject { input, .. } => {
                    current = input.as_str();
                }
                _ => return None,
            }
        }
    }

    #[allow(clippy::type_complexity)]
    fn resolve_windowed_group_ordinals(
        &self,
        node_id: &str,
        ordinals: &[usize],
    ) -> Option<(
        SourceId,
        usize,
        velorix_core::view_plan::generic_dag::GenericDagWindowKindV1,
        Vec<Option<usize>>,
        Vec<Option<bool>>,
    )> {
        // Maps each group ordinal to either a direct scan column (`scan_ords[i] = Some(col)`)
        // or a synthesized window boundary (`win_is_end[i] = Some(false=start | true=end)`).
        let mut current = node_id;
        let mut cur_ords: Vec<Option<usize>> = ordinals.iter().copied().map(Some).collect();
        let mut win_is_end: Vec<Option<bool>> = vec![None; ordinals.len()];
        let mut found_win: Option<(
            usize,
            velorix_core::view_plan::generic_dag::GenericDagWindowKindV1,
        )> = None;
        loop {
            let node = self.schedule.nodes.get(current)?;
            match &node.op {
                NodeOp::Scan(source_id) => {
                    let (ts_scan_ord, kind) = found_win?;
                    let scan_ords = cur_ords;
                    return Some((source_id.clone(), ts_scan_ord, kind, scan_ords, win_is_end));
                }
                NodeOp::Project { input, columns } => {
                    for slot in &mut cur_ords {
                        if let Some(o) = *slot {
                            *slot = Some(*columns.get(o)?);
                        }
                    }
                    current = input;
                }
                NodeOp::TypedFilter { input, .. }
                | NodeOp::DataFusionFilter { input, .. }
                | NodeOp::WatermarkGate { input, .. } => {
                    current = input;
                }
                NodeOp::EventTimeWindowAssign {
                    input,
                    time_ordinal,
                    kind,
                } => {
                    if found_win.is_some() {
                        return None;
                    }
                    let in_cols = self.schedule.nodes.get(input)?.schema.fields().len();
                    for (i, slot) in cur_ords.iter_mut().enumerate() {
                        if let Some(o) = *slot {
                            if o == in_cols {
                                *slot = None;
                                win_is_end[i] = Some(false);
                            } else if o == in_cols + 1 {
                                *slot = None;
                                win_is_end[i] = Some(true);
                            } else if o > in_cols + 1 {
                                return None;
                            }
                        }
                    }
                    let (_, mapped_ts) =
                        self.resolve_direct_scan_ordinals(input, &[*time_ordinal])?;
                    found_win = Some((mapped_ts[0], *kind));
                    current = input;
                }
                _ => return None,
            }
        }
    }

    pub(super) fn cold_state_requests(
        &self,
        state: &EngineState,
        inputs: &[RelationInputBatch],
    ) -> Result<
        Vec<EventTimeStateRequest>,
        velorix_core::standing_program::StandingProgramRuntimeError,
    > {
        if state.cold_state_refs.is_empty() {
            return Ok(Vec::new());
        }
        let staged = stage_real_roots(
            &self.catalogs,
            inputs,
            &state.frontiers,
            &state.event_frontiers,
            self.limits,
        )
        .map_err(engine_error)?;
        // Pre-compute touched group buckets ONCE per node (O(input_rows) instead
        // of O(cold_buckets * input_rows)).
        let mut group_touched: BTreeMap<String, Option<BTreeSet<GroupBucketKey>>> = BTreeMap::new();
        let mut legacy_group_nodes: BTreeSet<String> = BTreeSet::new();
        for key in state.cold_state_refs.keys() {
            if let Some(ColdChunkKindV1::GroupBucket { node_id, .. }) =
                parse_cold_chunk_key(key, state.bucket_count)
            {
                legacy_group_nodes.insert(node_id);
            }
        }
        for key in state.cold_state_refs.keys() {
            if state.hydrated_cold_keys.contains(key) {
                continue;
            }
            let node_id = match parse_cold_chunk_key(key, state.bucket_count) {
                Some(ColdChunkKindV1::GroupBucket { node_id, .. })
                | Some(ColdChunkKindV1::GroupWindowBucket { node_id, .. }) => node_id,
                _ => continue,
            };
            if group_touched.contains_key(&node_id) {
                continue;
            }
            let Some(NodeOp::GroupAggregate {
                input,
                group_ordinals,
                ..
            }) = self.schedule.nodes.get(&node_id).map(|n| &n.op)
            else {
                group_touched.insert(node_id, None);
                continue;
            };
            let has_legacy = legacy_group_nodes.contains(&node_id);
            let window_key_pos = self
                .schedule
                .group_window_key_position(input, group_ordinals);
            let touched = if group_ordinals.is_empty() {
                if staged.inputs.is_empty() {
                    Some(BTreeSet::new())
                } else {
                    Some(BTreeSet::from([GroupBucketKey::Hash(
                        state_bucket_for_key_with_count(&[], state.bucket_count),
                    )]))
                }
            } else if let Some((source_id, mapped)) =
                self.resolve_direct_scan_ordinals(input, group_ordinals)
            {
                let mut set = BTreeSet::new();
                if let Some(batches) = staged.inputs.get(&source_id) {
                    for batch in batches {
                        if let Ok(proj) = batch.rows.project(&mapped) {
                            for r in 0..proj.num_rows() {
                                if let Ok(g_key) = group_row_key(&proj, r) {
                                    set.insert(GroupBucketKey::Hash(
                                        state_bucket_for_key_with_count(&g_key, state.bucket_count),
                                    ));
                                }
                            }
                        }
                    }
                }
                Some(set)
            } else if let Some((source_id, ts_ord, win_kind, scan_ords, win_is_end)) =
                self.resolve_windowed_group_ordinals(input, group_ordinals)
            {
                use velorix_core::view_plan::generic_dag::GenericDagWindowKindV1 as K;
                let mut set = BTreeSet::new();
                if let Some(batches) = staged.inputs.get(&source_id) {
                    for batch in batches {
                        for r in 0..batch.rows.num_rows() {
                            let ts = match arrow_scalar(batch.rows.column(ts_ord).as_ref(), r) {
                                Ok(RuntimeScalarValue::TimestampNanosecond(v))
                                | Ok(RuntimeScalarValue::Int64(v)) => i128::from(v),
                                _ => continue,
                            };
                            let windows: Vec<(i64, i64)> = match win_kind {
                                K::Tumble { size_ns } => {
                                    let size = i128::from(size_ns);
                                    if size <= 0 {
                                        continue;
                                    }
                                    let start = ts.div_euclid(size) * size;
                                    vec![(start as i64, (start + size) as i64)]
                                }
                                K::Hop { slide_ns, size_ns } => {
                                    let slide = i128::from(slide_ns);
                                    let size = i128::from(size_ns);
                                    if slide <= 0 || size <= 0 {
                                        continue;
                                    }
                                    let last_start = ts.div_euclid(slide) * slide;
                                    let mut ws = Vec::new();
                                    let mut st = last_start;
                                    while st + size > ts {
                                        ws.push((st as i64, (st + size) as i64));
                                        st -= slide;
                                    }
                                    ws
                                }
                                K::Cumulate { step_ns, size_ns } => {
                                    let step = i128::from(step_ns);
                                    let size = i128::from(size_ns);
                                    if step <= 0 || size <= 0 || size < step {
                                        continue;
                                    }
                                    let win_start = ts.div_euclid(size) * size;
                                    let max_end = win_start + size;
                                    let first_off = (ts - win_start).div_euclid(step) + 1;
                                    let mut cur_end = win_start + first_off * step;
                                    let mut ws = Vec::new();
                                    while cur_end <= max_end {
                                        ws.push((win_start as i64, cur_end as i64));
                                        cur_end += step;
                                    }
                                    if ws.last().is_none_or(|&(_, e)| i128::from(e) < max_end) {
                                        ws.push((win_start as i64, max_end as i64));
                                    }
                                    ws
                                }
                            };
                            for (w_start, w_end) in windows {
                                let mut cells = Vec::with_capacity(group_ordinals.len());
                                let mut ok = true;
                                for (i, sc) in scan_ords.iter().enumerate() {
                                    if let Some(ord) = sc {
                                        match arrow_scalar(batch.rows.column(*ord).as_ref(), r) {
                                            Ok(v) => cells.push(store_cell(v)),
                                            Err(_) => {
                                                ok = false;
                                                break;
                                            }
                                        }
                                    } else if let Some(is_end) = win_is_end[i] {
                                        cells.push(StoredCell::Signed(if is_end {
                                            w_end
                                        } else {
                                            w_start
                                        }));
                                    } else {
                                        ok = false;
                                        break;
                                    }
                                }
                                if ok {
                                    let g_key = encode_stored_cells(&cells);
                                    if let Some(pos) = window_key_pos {
                                        let window_ns = if win_is_end[pos] == Some(true) {
                                            w_end
                                        } else {
                                            w_start
                                        };
                                        set.insert(GroupBucketKey::Window {
                                            window_ns,
                                            bucket: state_bucket_for_key_with_count(
                                                &g_key,
                                                WINDOW_GROUP_SUB_BUCKETS,
                                            ),
                                        });
                                        if has_legacy {
                                            set.insert(GroupBucketKey::Hash(
                                                state_bucket_for_key_with_count(
                                                    &g_key,
                                                    state.bucket_count,
                                                ),
                                            ));
                                        }
                                    } else {
                                        set.insert(GroupBucketKey::Hash(
                                            state_bucket_for_key_with_count(
                                                &g_key,
                                                state.bucket_count,
                                            ),
                                        ));
                                    }
                                }
                            }
                        }
                    }
                }
                Some(set)
            } else {
                None
            };
            group_touched.insert(node_id, touched);
        }
        let mut in_mark_needed = BTreeMap::new();
        for (id, js) in &state.joins {
            if !js.in_mark_cold.is_empty() {
                let buckets = self
                    .in_mark_requests(
                        &self.schedule.nodes[id].op,
                        js,
                        &staged,
                        state.bucket_count,
                        !inputs.is_empty(),
                    )
                    .map_err(engine_error)?;
                in_mark_needed.insert(id.clone(), buckets);
            }
        }
        let mut needed: BTreeMap<String, EventTimeStateRef> = BTreeMap::new();
        for (key, reference) in &state.cold_state_refs {
            if state.hydrated_cold_keys.contains(key) {
                continue;
            }
            let Some(kind) = parse_cold_chunk_key(key, state.bucket_count) else {
                continue;
            };
            let include = match kind {
                ColdChunkKindV1::WatermarkGateReleased {
                    node_id,
                    window_end_ns,
                } => {
                    let mut hit = false;
                    let mut past_horizon = false;
                    if let Some(NodeOp::WatermarkGate {
                        watermark_sources,
                        lateness_allowance_ns,
                        correction_horizon_ns,
                        ..
                    }) = self.schedule.nodes.get(&node_id).map(|n| &n.op)
                    {
                        if let Some(wm) = effective_gate_watermark(
                            &staged.event_frontiers,
                            watermark_sources,
                            *lateness_allowance_ns,
                        ) {
                            if correction_horizon_ns
                                .is_some_and(|h| window_end_ns <= wm.saturating_sub(h.max(0)))
                            {
                                past_horizon = true;
                            } else if window_end_ns <= wm
                                && state
                                    .watermark_gates
                                    .get(&node_id)
                                    .is_some_and(|ws| ws.held_by_end.contains_key(&window_end_ns))
                            {
                                hit = true;
                            }
                        }
                    }
                    if past_horizon {
                        false
                    } else {
                        if !hit {
                            if let Some((source_id, ts_ord, win_kind)) =
                                self.resolve_direct_window_assign(&node_id)
                            {
                                if let Some(batches) = staged.inputs.get(&source_id) {
                                    let size_ns = match win_kind {
                                        velorix_core::view_plan::generic_dag::GenericDagWindowKindV1::Tumble { size_ns }
                                        | velorix_core::view_plan::generic_dag::GenericDagWindowKindV1::Hop { size_ns, .. }
                                        | velorix_core::view_plan::generic_dag::GenericDagWindowKindV1::Cumulate { size_ns, .. } => i128::from(size_ns),
                                    };
                                    let slide_ns = match win_kind {
                                        velorix_core::view_plan::generic_dag::GenericDagWindowKindV1::Tumble { size_ns } => i128::from(size_ns),
                                        velorix_core::view_plan::generic_dag::GenericDagWindowKindV1::Hop { slide_ns, .. } => i128::from(slide_ns),
                                        velorix_core::view_plan::generic_dag::GenericDagWindowKindV1::Cumulate { step_ns, .. } => i128::from(step_ns),
                                    };
                                    let end_i128 = i128::from(window_end_ns);
                                    'outer: for batch in batches {
                                        for r in 0..batch.rows.num_rows() {
                                            if let Ok(RuntimeScalarValue::TimestampNanosecond(ts))
                                            | Ok(RuntimeScalarValue::Int64(ts)) =
                                                arrow_scalar(batch.rows.column(ts_ord).as_ref(), r)
                                            {
                                                let ts_i = i128::from(ts);
                                                if ts_i >= end_i128 - size_ns
                                                    && ts_i < end_i128
                                                    && end_i128.rem_euclid(slide_ns) == 0
                                                {
                                                    hit = true;
                                                    break 'outer;
                                                }
                                            }
                                        }
                                    }
                                }
                            } else {
                                hit = !staged.inputs.is_empty();
                            }
                        }
                        hit
                    }
                }
                ColdChunkKindV1::GroupBucket { node_id, bucket } => {
                    match group_touched.get(&node_id) {
                        Some(Some(set)) => set.contains(&GroupBucketKey::Hash(bucket)),
                        _ => !staged.inputs.is_empty(),
                    }
                }
                ColdChunkKindV1::GroupWindowBucket {
                    node_id,
                    window_ns,
                    bucket,
                } => match group_touched.get(&node_id) {
                    Some(Some(set)) => set.contains(&GroupBucketKey::Window { window_ns, bucket }),
                    _ => !staged.inputs.is_empty(),
                },
                ColdChunkKindV1::JoinBucket { node_id, bucket }
                    if in_mark_needed.contains_key(&node_id) =>
                {
                    in_mark_needed[&node_id].contains(&bucket)
                }
                ColdChunkKindV1::JoinBucket { node_id, bucket } => {
                    let Some(NodeOp::Join {
                        left,
                        right,
                        left_keys,
                        right_keys,
                        ..
                    }) = self.schedule.nodes.get(&node_id).map(|n| &n.op)
                    else {
                        continue;
                    };
                    let check_side = |side_node: &str, keys: &[usize]| -> bool {
                        if let Some((source_id, mapped)) =
                            self.resolve_direct_scan_ordinals(side_node, keys)
                        {
                            if let Some(batches) = staged.inputs.get(&source_id) {
                                for batch in batches {
                                    for r in 0..batch.rows.num_rows() {
                                        let cells: Result<Vec<StoredCell>, String> = mapped
                                            .iter()
                                            .map(|&ord| {
                                                arrow_scalar(batch.rows.column(ord).as_ref(), r)
                                                    .map(store_cell)
                                            })
                                            .collect();
                                        if let Ok(cells) = cells {
                                            let key_ords: Vec<usize> = (0..cells.len()).collect();
                                            let b = join_key_from_cells(&cells, &key_ords).map_or(
                                                0,
                                                |jk| {
                                                    state_bucket_for_key_with_count(
                                                        &jk,
                                                        state.bucket_count,
                                                    )
                                                },
                                            );
                                            if b == bucket {
                                                return true;
                                            }
                                        }
                                    }
                                }
                            }
                            false
                        } else {
                            !staged.inputs.is_empty()
                        }
                    };
                    check_side(left, left_keys) || check_side(right, right_keys)
                }
            };
            if include {
                needed.insert(key.clone(), reference.clone());
            }
        }
        Ok(needed
            .into_iter()
            .map(|(window_key, reference)| EventTimeStateRequest {
                window_key,
                logical_epoch: state.epoch,
                reference: Some(reference),
            })
            .collect())
    }

    pub(super) fn hydrate_cold_chunk(
        &self,
        binding: &str,
        state: &mut EngineState,
        request: &EventTimeStateRequest,
        payload: &velorix_core::arrow_state::ArrowState,
    ) -> Result<(), velorix_core::standing_program::StandingProgramRuntimeError> {
        let result = self.try_hydrate_cold_chunk(binding, state, request, payload);
        if result.is_err() {
            // A failed read can end a hydration sequence before apply is called.
            state.release_in_mark_reads();
        }
        result
    }

    fn try_hydrate_cold_chunk(
        &self,
        binding: &str,
        state: &mut EngineState,
        request: &EventTimeStateRequest,
        payload: &velorix_core::arrow_state::ArrowState,
    ) -> Result<(), velorix_core::standing_program::StandingProgramRuntimeError> {
        let reference = request
            .reference
            .as_ref()
            .ok_or_else(|| engine_error("event_time_state_requires_source_replay"))?;
        if state.cold_state_refs.get(&request.window_key) != Some(reference) {
            return Err(engine_error("event_time_state_stale_request"));
        }
        if super::stable_bytes_hash(payload.as_bytes()) != reference.state_root.content_hash {
            return Err(engine_error("event_time_state_content_hash"));
        }
        if reference.state_root.object_key != Self::cold_chunk_object_key(binding, reference) {
            return Err(engine_error("event_time_state_identity"));
        }
        let chunk: ColdNativeDagChunkV1 = payload
            .decode_with_nested_limit(self.limits.max_checkpoint_bytes)
            .map_err(engine_error)?;
        if chunk.schema_version != 1
            || chunk.runtime_binding != binding
            || chunk.window_key != request.window_key
            || chunk.logical_epoch != reference.logical_epoch
        {
            return Err(engine_error("event_time_state_identity"));
        }
        let max_bytes = self.limits.max_checkpoint_bytes;
        match chunk.kind {
            ColdChunkKindV1::WatermarkGateReleased {
                node_id,
                window_end_ns,
            } => {
                let node = self
                    .schedule
                    .nodes
                    .get(&node_id)
                    .ok_or_else(|| engine_error("event_time_state_identity"))?;
                let encoded = chunk
                    .watermark_rows
                    .as_ref()
                    .ok_or_else(|| engine_error("missing cold watermark rows"))?;
                let bag =
                    decode_row_bag_ipc(encoded, &node.schema, max_bytes).map_err(engine_error)?;
                let ws = state.watermark_gates.entry(node_id).or_default();
                ws.released_by_end.insert(window_end_ns, bag);
            }
            ColdChunkKindV1::GroupBucket { node_id, bucket } => {
                let plan = self
                    .schedule
                    .checkpoint_group_plan(&node_id)
                    .map_err(engine_error)?;
                let encoded = chunk
                    .group_bucket
                    .as_ref()
                    .ok_or_else(|| engine_error("missing cold group bucket"))?;
                let decoded =
                    decode_group_state_v2(encoded, &plan, max_bytes).map_err(engine_error)?;
                if decoded.keys().any(|g_key| {
                    state_bucket_for_key_with_count(g_key, state.bucket_count) != bucket
                }) {
                    return Err(engine_error("cold group bucket key mismatch"));
                }
                self.validate_restored_group_bucket(&decoded, &plan)
                    .map_err(engine_error)?;
                let gs = Arc::make_mut(
                    state
                        .groups
                        .entry(node_id)
                        .or_default()
                        .entry(GroupBucketKey::Hash(bucket))
                        .or_default(),
                );
                for (g_key, bag) in decoded {
                    gs.insert(g_key, bag);
                }
            }
            ColdChunkKindV1::GroupWindowBucket {
                node_id,
                window_ns,
                bucket,
            } => {
                let plan = self
                    .schedule
                    .checkpoint_group_plan(&node_id)
                    .map_err(engine_error)?;
                let window_key_pos = plan.window_key_pos;
                let expected_key = GroupBucketKey::Window { window_ns, bucket };
                let encoded = chunk
                    .group_bucket
                    .as_ref()
                    .ok_or_else(|| engine_error("missing cold group bucket"))?;
                let decoded =
                    decode_group_state_v2(encoded, &plan, max_bytes).map_err(engine_error)?;
                if decoded.iter().any(|(g_key, bag)| {
                    group_bucket_key_from_encoded(g_key, bag, window_key_pos, state.bucket_count)
                        != expected_key
                }) {
                    return Err(engine_error("cold group bucket key mismatch"));
                }
                self.validate_restored_group_bucket(&decoded, &plan)
                    .map_err(engine_error)?;
                let gs = Arc::make_mut(
                    state
                        .groups
                        .entry(node_id)
                        .or_default()
                        .entry(expected_key)
                        .or_default(),
                );
                for (g_key, bag) in decoded {
                    gs.insert(g_key, bag);
                }
            }
            ColdChunkKindV1::JoinBucket { node_id, bucket } => {
                let node = self
                    .schedule
                    .nodes
                    .get(&node_id)
                    .ok_or_else(|| engine_error("event_time_state_identity"))?;
                let NodeOp::Join {
                    left_keys,
                    right_keys,
                    left_schema,
                    right_schema,
                    ..
                } = &node.op
                else {
                    return Err(engine_error("event_time_state_identity"));
                };
                let encoded = chunk
                    .join_bucket
                    .as_ref()
                    .ok_or_else(|| engine_error("missing cold join bucket"))?;
                if !encoded.in_mark_cold.is_empty() {
                    return Err(engine_error("unexpected nested cold join summary"));
                }
                // max_hot_state_bytes triggers spill; even a single cold object
                // can exceed it. Share the cold IPC decode ceiling across both
                // bags and every temporary IN read, not one ceiling per object.
                let in_mark = node.op.is_left_in_mark();
                let mut remaining = max_bytes.saturating_sub(state.in_mark_read_bytes);
                if in_mark {
                    charge_in_mark_read(&mut remaining, std::mem::size_of::<InMarkRead>())
                        .map_err(engine_error)?;
                }
                let mut decode = |bag: &ColumnarBagV2, schema: &SchemaRef| {
                    if in_mark {
                        decode_rows_ipc_budgeted(bag, schema, &mut remaining, true)
                    } else {
                        decode_rows_ipc(bag, schema, max_bytes)
                    }
                };
                let resident = state.joins.entry(node_id).or_default();
                let mut incoming = JoinState::default();
                let js = if in_mark {
                    &mut incoming
                } else {
                    &mut *resident
                };
                for (rk, row) in decode(&encoded.left, left_schema).map_err(engine_error)? {
                    if let Some(jk) = join_key_from_cells(&row.cells, left_keys) {
                        if state_bucket_for_key_with_count(&jk, state.bucket_count) != bucket {
                            return Err(engine_error("cold join left bucket key mismatch"));
                        }
                        js.left_by_key.entry(jk).or_default().insert(rk, row);
                    } else {
                        if bucket != 0 {
                            return Err(engine_error("cold join null row bucket mismatch"));
                        }
                        js.null_left.insert(rk, row);
                    }
                }
                for (rk, row) in decode(&encoded.right, right_schema).map_err(engine_error)? {
                    if let Some(jk) = join_key_from_cells(&row.cells, right_keys) {
                        if state_bucket_for_key_with_count(&jk, state.bucket_count) != bucket {
                            return Err(engine_error("cold join right bucket key mismatch"));
                        }
                        js.right_by_key.entry(jk).or_default().insert(rk, row);
                    } else {
                        if bucket != 0 {
                            return Err(engine_error("cold join null row bucket mismatch"));
                        }
                        js.null_right.insert(rk, row);
                    }
                }
                if in_mark {
                    // Account for the map keys, read-release key lists and
                    // unmatched index before cloning keys into those indexes.
                    for key in incoming
                        .left_by_key
                        .keys()
                        .chain(incoming.right_by_key.keys())
                    {
                        let bytes =
                            in_mark_key_bytes(key).saturating_add(std::mem::size_of::<RowBag>());
                        charge_in_mark_read(&mut remaining, bytes).map_err(engine_error)?;
                        charge_in_mark_read(&mut remaining, in_mark_key_bytes(key))
                            .map_err(engine_error)?;
                    }
                    for key in incoming.left_by_key.keys() {
                        if !incoming.right_by_key.contains_key(key) {
                            charge_in_mark_read(&mut remaining, in_mark_key_bytes(key))
                                .map_err(engine_error)?;
                        }
                    }
                    incoming.index_in_mark();
                    let summary = InMarkCold {
                        has_right: !incoming.right_by_key.is_empty(),
                        has_null: !incoming.null_right.is_empty(),
                        has_unmatched: !incoming.in_mark_unmatched.is_empty(),
                    };
                    if resident.in_mark_cold.get(&bucket) != Some(&summary) {
                        return Err(engine_error("LeftInMark cold summary mismatch"));
                    }
                    resident.in_mark_cold.remove(&bucket);
                    resident.in_mark_reads.insert(
                        bucket,
                        Arc::new(InMarkRead {
                            summary,
                            left: incoming.left_by_key.keys().cloned().collect(),
                            right: incoming.right_by_key.keys().cloned().collect(),
                        }),
                    );
                    resident.left_by_key.extend(incoming.left_by_key);
                    resident.right_by_key.extend(incoming.right_by_key);
                    resident.null_left.extend(incoming.null_left);
                    resident.null_right.extend(incoming.null_right);
                    resident
                        .in_mark_unmatched
                        .extend(incoming.in_mark_unmatched);
                    state.in_mark_read_bytes = max_bytes - remaining;
                }
            }
        }
        state.hydrated_cold_keys.insert(request.window_key.clone());
        Ok(())
    }

    /// Reconstruct only at restart, one retained typed row at a time.
    #[allow(clippy::too_many_arguments)]
    fn validate_restored_bags(
        &self,
        sources: &BTreeMap<SourceId, RowBag>,
        counts: &BTreeMap<String, i64>,
        groups: &BTreeMap<String, BucketedGroupState>,
        analytic_windows: &BTreeMap<String, RowBag>,
        watermark_gates: &BTreeMap<String, WatermarkGateState>,
        event_frontiers: &[InputEventTimeFrontier],
        output: &BucketedRowBag,
        initialized: bool,
    ) -> Result<(), velorix_core::standing_program::StandingProgramRuntimeError> {
        let rebuilt = SnapshotReplay::new(self, event_frontiers)
            .run(sources, initialized)
            .map_err(engine_error)?;
        let equal_bag = |left: &RowBag, right: &RowBag| {
            left.len() == right.len()
                && left
                    .iter()
                    .all(|(key, row)| right.get(key).is_some_and(|other| row.count == other.count))
        };
        let mut flat_output = RowBag::new();
        for bag in output.values() {
            for (k, r) in bag.iter() {
                flat_output.insert(k.clone(), r.clone());
            }
        }
        let mut flat_groups: BTreeMap<String, GroupState> = BTreeMap::new();
        for (id, buckets) in groups {
            let entry = flat_groups.entry(id.clone()).or_default();
            for gs in buckets.values() {
                for (k, b) in gs.iter() {
                    entry.insert(k.clone(), b.clone());
                }
            }
        }
        let analytic_match = rebuilt.analytic_windows.len()
            == analytic_windows
                .iter()
                .filter(|(_, b)| !b.is_empty())
                .count()
            && rebuilt.analytic_windows.iter().all(|(id, bag)| {
                analytic_windows
                    .get(id)
                    .is_some_and(|other| equal_bag(bag, other))
            });
        let equal_gate = |l: &WatermarkGateState, r: &WatermarkGateState| {
            let eq_map = |lm: &BTreeMap<i64, RowBag>, rm: &BTreeMap<i64, RowBag>| {
                lm.len() == rm.len()
                    && lm
                        .iter()
                        .all(|(end, bag)| rm.get(end).is_some_and(|other| equal_bag(bag, other)))
            };
            eq_map(&l.held_by_end, &r.held_by_end) && eq_map(&l.released_by_end, &r.released_by_end)
        };
        let nonempty_gates = watermark_gates
            .iter()
            .filter(|(_, g)| !g.held_by_end.is_empty() || !g.released_by_end.is_empty())
            .count();
        let rebuilt_nonempty_gates = rebuilt
            .watermark_gates
            .iter()
            .filter(|(_, g)| !g.held_by_end.is_empty() || !g.released_by_end.is_empty())
            .count();
        let gates_match = rebuilt_nonempty_gates == nonempty_gates
            && rebuilt
                .watermark_gates
                .iter()
                .filter(|(_, g)| !g.held_by_end.is_empty() || !g.released_by_end.is_empty())
                .all(|(id, g)| watermark_gates.get(id).is_some_and(|o| equal_gate(g, o)));
        if rebuilt.counts != *counts
            || rebuilt.groups != flat_groups
            || !analytic_match
            || !gates_match
            || !equal_bag(&rebuilt.output, &flat_output)
            || rebuilt.sources.len() != sources.len()
            || sources.iter().any(|(id, bag)| {
                !rebuilt
                    .sources
                    .get(id)
                    .is_some_and(|other| equal_bag(bag, other))
            })
        {
            return Err(engine_error(
                "checkpoint source, aggregate, or output mismatch",
            ));
        }
        Ok(())
    }
}

#[cfg(test)]
mod checkpoint_cell_tests {
    use super::*;
    use arrow::array::{Float64Array, UInt64Array};
    use arrow::datatypes::{Field, Schema};

    #[test]
    fn scan_struct_ipc_preserves_masked_required_children_and_bounds_layout() {
        let fields: Fields = vec![
            Field::new("id", DataType::Int64, false),
            Field::new("label", DataType::Utf8, true),
        ]
        .into();
        let schema = Arc::new(Schema::new(vec![Field::new(
            "aux",
            DataType::Struct(fields.clone()),
            true,
        )]));
        let absent = StoredRow {
            cells: vec![StoredCell::Null],
            count: 2,
        };
        let required = schema.field(0).clone().with_nullable(false);
        assert!(stored_array(absent.cells.iter(), &required).is_err());
        let present = StoredRow {
            cells: vec![StoredCell::List(vec![
                StoredCell::Signed(7),
                StoredCell::Text("abc".into()),
            ])],
            count: 1,
        };
        let rows = [&absent, &present];
        let bytes = 6 * CELL_AND_KEY_BYTES;
        let columns = stored_columns(&rows, &schema).unwrap();
        assert_eq!(expanded_cell_bytes(columns[0].as_ref()).unwrap(), bytes + 6);
        assert!(encode_rows_ipc_with_limit(&rows, &schema, bytes - 1).is_err());
        let encoded = encode_rows_ipc(&rows, &schema).unwrap();
        let bag = decode_row_bag_ipc(&encoded, &schema, 65536).unwrap();
        for row in rows {
            assert_eq!(&bag[&encode_stored_cells(&row.cells)], row);
        }
        let mut understated = encoded.clone();
        understated.uncompressed_bytes = 1;
        assert!(decode_row_bag_ipc(&understated, &schema, bytes - 1).is_err());
        assert!(decode_change_batches_ipc(&understated, &schema, bytes).is_err());
        let changed = Arc::new(Schema::new(vec![Field::new(
            "aux",
            DataType::Struct(
                vec![
                    Field::new("id", DataType::Int64, true),
                    fields[1].as_ref().clone(),
                ]
                .into(),
            ),
            true,
        )]));
        assert!(decode_row_bag_ipc(&encoded, &changed, 65536).is_err());
        for invalid in [
            StoredCell::List(vec![]),
            StoredCell::List(vec![StoredCell::Null, StoredCell::Null]),
            StoredCell::List(vec![StoredCell::Signed(1), StoredCell::Signed(2)]),
        ] {
            assert!(stored_array([&invalid].into_iter(), schema.field(0)).is_err());
        }
        let nested: Fields = vec![Field::new("n", DataType::Struct(fields), true)].into();
        assert!(validate_struct_fields(&nested).is_err());
        assert!(validate_struct_fields(&Fields::default()).is_err());
        let wide: Fields = (0..=velorix_core::view_contract::MAX_SQL_STRUCT_FIELDS)
            .map(|i| Field::new(format!("c{i}"), DataType::Int64, true))
            .collect::<Vec<_>>()
            .into();
        assert!(validate_struct_fields(&wide).is_err());
    }

    #[test]
    fn terminal_list_signed_changes_preserve_null_empty_and_null_element() {
        use StoredCell::{List, Null};
        let lists = ListArray::from_iter_primitive::<arrow::datatypes::Int64Type, _, _>([
            None,
            Some(vec![]),
            Some(vec![None]),
            Some(vec![Some(-7), None]),
            Some(vec![Some(-7), None]),
        ]);
        let schema = Arc::new(Schema::new(vec![Field::new(
            "a",
            lists.data_type().clone(),
            true,
        )]));
        let rows = RecordBatch::try_new(schema.clone(), vec![Arc::new(lists)]).unwrap();
        // A negative change before its matching positive change must cancel
        // within this epoch, not underflow or leave a zero-weight entry.
        let delta = ChangeBatch::new(rows.clone(), Int64Array::from(vec![2, 3, 4, -5, 5])).unwrap();
        let mut output = BucketedRowBag::new();
        let mut replay = RowBag::new();
        apply_bucketed_bag(
            &mut output,
            std::slice::from_ref(&delta),
            1,
            None,
            Default::default(),
        )
        .unwrap();
        apply_bag(&mut replay, &[delta], Default::default()).unwrap();
        assert_eq!(output[&GroupBucketKey::Hash(0)].as_ref(), &replay);
        assert_eq!(replay.len(), 3);
        for (cell, count) in [(Null, 2), (List(vec![]), 3), (List(vec![Null]), 4)] {
            let cells = vec![cell];
            assert_eq!(
                replay[&encode_stored_cells(&cells)],
                StoredRow { cells, count }
            );
        }

        let encoded = encode_row_bag_ipc(&replay, &schema).unwrap();
        let mut restored = decode_row_bag_ipc(&encoded, &schema, 65536).unwrap();
        assert_eq!(restored, replay);
        let snapshot = decode_change_batches_ipc(&encoded, &schema, 65536).unwrap();
        let mut published = RowBag::new();
        apply_bag(&mut published, &snapshot, Default::default()).unwrap();
        assert_eq!(published, replay);

        let retract =
            ChangeBatch::new(rows.slice(0, 3), Int64Array::from(vec![-2, -3, -4])).unwrap();
        let changes = std::slice::from_ref(&retract);
        apply_bucketed_bag(&mut output, changes, 1, None, Default::default()).unwrap();
        apply_bag(&mut restored, changes, Default::default()).unwrap();
        assert!(output.is_empty() && restored.is_empty());
        assert!(apply_bucketed_bag(&mut output, changes, 1, None, Default::default()).is_err());
        assert!(apply_bag(&mut restored, changes, Default::default()).is_err());
    }

    fn wrap_list(values: ArrayRef) -> ArrayRef {
        let item = Arc::new(Field::new("item", values.data_type().clone(), true));
        let offsets = OffsetBuffer::new(vec![0, i32::try_from(values.len()).unwrap()].into());
        Arc::new(ListArray::try_new(item, offsets, values, None).unwrap())
    }

    #[test]
    fn terminal_list_depth_is_bounded_before_cell_expansion() {
        let mut values: ArrayRef = Arc::new(arrow::array::NullArray::new(1));
        for _ in 0..velorix_core::view_contract::MAX_SQL_TYPE_NESTING_DEPTH {
            values = wrap_list(values);
        }
        assert!(expanded_cell_bytes(values.as_ref()).unwrap() > 0);
        let over_deep = wrap_list(values);
        assert!(expanded_cell_bytes(over_deep.as_ref())
            .unwrap_err()
            .contains("over-deep"));
        let field = Field::new("a", over_deep.data_type().clone(), true);
        assert!(stored_array(std::iter::empty(), &field).is_err());
    }

    // Write one row per batch without ever allocating the child cells.
    fn nested_null_ipc(lengths: &[usize]) -> (SchemaRef, ColumnarBagV2) {
        let values = |len| wrap_list(wrap_list(Arc::new(arrow::array::NullArray::new(len))));
        let field = Field::new("a", values(0).data_type().clone(), true);
        let schema = Arc::new(Schema::new(vec![field.clone()]));
        let ipc_schema = Arc::new(Schema::new(vec![
            field,
            Field::new(BAG_WEIGHT_COLUMN, DataType::Int64, false),
        ]));
        let mut uncompressed_bytes = 0;
        let mut bytes = Vec::new();
        {
            let mut writer = StreamWriter::try_new(&mut bytes, &ipc_schema).unwrap();
            for &len in lengths {
                let batch = RecordBatch::try_new(
                    ipc_schema.clone(),
                    vec![values(len), Arc::new(Int64Array::from(vec![1]))],
                )
                .unwrap();
                for column in batch.columns() {
                    uncompressed_bytes += column.get_array_memory_size() as u64;
                }
                writer.write(&batch).unwrap();
            }
            writer.finish().unwrap();
        }
        let encoded = ColumnarBagV2 {
            ipc: IpcBytes(bytes),
            rows: lengths.len() as u64,
            uncompressed_bytes,
        };
        (schema, encoded)
    }

    #[test]
    fn ipc_restore_charges_nested_null_slots_before_materializing_cells_or_keys() {
        let budget = 1536 * CELL_AND_KEY_BYTES;
        let (schema, single) = nested_null_ipc(&[1024]);
        let rows = decode_rows_ipc(&single, &schema, budget).unwrap();
        assert_eq!(
            rows[0].1.cells,
            vec![StoredCell::List(vec![StoredCell::List(
                vec![StoredCell::Null; 1024]
            )])]
        );
        assert_eq!(
            decode_change_batches_ipc(&single, &schema, budget)
                .unwrap()
                .len(),
            1
        );

        // A single huge bufferless child, or two individually affordable
        // batches whose combined cells exceed the stream budget.
        for lengths in [&[1 << 20][..], &[1024, 1025]] {
            let (schema, encoded) = nested_null_ipc(lengths);
            assert!(encoded.uncompressed_bytes < budget as u64);
            for error in [
                decode_rows_ipc(&encoded, &schema, budget).unwrap_err(),
                decode_change_batches_ipc(&encoded, &schema, budget).unwrap_err(),
            ] {
                assert!(
                    error.contains("decoded columnar IPC exceeds limit"),
                    "{error}"
                );
            }
        }
    }

    #[test]
    fn values_preserve_null_and_typed_rows_under_budget() {
        use velorix_core::view_plan::{ScalarLiteralV1, TypedExprKindV1, TypedExprNodeV1};
        let literal = |result_type, nullable, value| TypedExprProgramV1 {
            encoding_version: 1,
            root: TypedExprNodeV1 {
                result_type,
                nullable,
                kind: TypedExprKindV1::Literal { value },
            },
        };
        let row = vec![
            literal(
                RuntimeScalarTypeV1::Int64,
                true,
                ScalarLiteralV1::Null {
                    data_type: RuntimeScalarTypeV1::Int64,
                },
            ),
            literal(
                RuntimeScalarTypeV1::Utf8,
                false,
                ScalarLiteralV1::Utf8 { value: "ok".into() },
            ),
            literal(
                RuntimeScalarTypeV1::Float64,
                false,
                ScalarLiteralV1::Float64 {
                    canonical_bits: 1.5_f64.to_bits(),
                },
            ),
        ];
        let schema = Arc::new(Schema::new(vec![
            Field::new("n", DataType::Int64, true),
            Field::new("s", DataType::Utf8, false),
            Field::new("f", DataType::Float64, false),
        ]));
        let node = Node {
            id: "v".into(),
            schema,
            op: NodeOp::Values {
                rows: vec![row.clone(), row.clone()],
            },
        };
        let mut used = 0;
        let mut bytes = 1024 * 1024;
        let batch = values_batch(
            &node,
            &[row.clone(), row],
            &mut used,
            &mut bytes,
            super::super::RuntimeResourceLimits::default(),
        )
        .unwrap();
        assert_eq!(batch.rows.num_rows(), 2);
        assert_eq!(batch.rows.column(0).null_count(), 2);
        assert_eq!((batch.weights.value(0), batch.weights.value(1)), (1, 1));
        let mut used = 0;
        let mut bytes = 1;
        let NodeOp::Values { rows } = &node.op else {
            unreachable!()
        };
        assert!(values_batch(
            &node,
            rows,
            &mut used,
            &mut bytes,
            super::super::RuntimeResourceLimits::default()
        )
        .is_err());
    }

    #[test]
    fn stored_rows_preserve_float_bits_and_unsigned_max() {
        let schema = Arc::new(Schema::new(vec![
            Field::new("f", DataType::Float64, false),
            Field::new("u", DataType::UInt64, false),
        ]));
        for bits in [0, (-0.0_f64).to_bits(), 0x7ff8_0000_0000_0042] {
            let row = StoredRow {
                cells: vec![StoredCell::Float64(bits), StoredCell::Unsigned(u64::MAX)],
                count: 1,
            };
            let batch = row_batch(&row, &schema).unwrap();
            assert_eq!(
                batch
                    .column(0)
                    .as_any()
                    .downcast_ref::<Float64Array>()
                    .unwrap()
                    .value(0)
                    .to_bits(),
                bits
            );
            assert_eq!(
                batch
                    .column(1)
                    .as_any()
                    .downcast_ref::<UInt64Array>()
                    .unwrap()
                    .value(0),
                u64::MAX
            );
        }
    }

    #[test]
    fn wrong_row_retraction_is_rejected() {
        let schema = Arc::new(Schema::new(vec![Field::new("x", DataType::Int64, false)]));
        let batch =
            RecordBatch::try_new(schema, vec![Arc::new(Int64Array::from(vec![1, 2]))]).unwrap();
        let delta = ChangeBatch::new(batch, Int64Array::from(vec![1, -1])).unwrap();
        assert!(apply_bag(
            &mut RowBag::new(),
            &[delta],
            super::super::RuntimeResourceLimits::default()
        )
        .is_err());
    }

    #[test]
    fn stored_cells_round_trip_through_arrow_state() {
        let original = vec![StoredRow {
            cells: vec![
                StoredCell::Float64(0x7ff8_0000_0000_0042),
                StoredCell::Unsigned(u64::MAX),
            ],
            count: 3,
        }];
        let state = velorix_core::arrow_state::ArrowState::from_serializable(&original).unwrap();
        let restored: Vec<StoredRow> = velorix_core::arrow_state::from_state(&state).unwrap();
        let schema = Arc::new(Schema::new(vec![
            Field::new("f", DataType::Float64, false),
            Field::new("u", DataType::UInt64, false),
        ]));
        let batch = row_batch(&restored[0], &schema).unwrap();
        assert_eq!(
            batch
                .column(0)
                .as_any()
                .downcast_ref::<Float64Array>()
                .unwrap()
                .value(0)
                .to_bits(),
            0x7ff8_0000_0000_0042
        );
        assert_eq!(
            batch
                .column(1)
                .as_any()
                .downcast_ref::<UInt64Array>()
                .unwrap()
                .value(0),
            u64::MAX
        );
        assert_eq!(restored[0].count, 3);
    }
}

#[cfg(test)]
mod restore_consistency_tests {
    use super::*;
    use arrow::datatypes::{Field, Schema};
    use velorix_core::relation::{
        datafusion_schema_from_catalog, ArrowPhysicalTypeV1, RelationColumnV1, RelationOperationV1,
        RelationSemanticRoleV1, VelorixLogicalTypeV1, VelorixRelationSchemaV1,
        CATALOG_GENERIC_INCREMENTAL_ADAPTER_ID,
    };
    use velorix_core::view_plan::{
        BuiltinScalarFunctionV1 as F, ScalarLiteralV1 as L, TypedExprKindV1 as K,
        TypedExprNodeV1 as Expr,
    };

    fn literal(text: &str) -> Expr {
        Expr {
            result_type: RuntimeScalarTypeV1::Utf8,
            nullable: false,
            kind: K::Literal {
                value: L::Utf8 { value: text.into() },
            },
        }
    }

    fn boolean(value: bool) -> Expr {
        Expr {
            result_type: RuntimeScalarTypeV1::Boolean,
            nullable: false,
            kind: K::Literal {
                value: L::Boolean(value),
            },
        }
    }

    fn call(function: F, ty: RuntimeScalarTypeV1, args: Vec<Expr>) -> Expr {
        Expr {
            result_type: ty,
            nullable: false,
            kind: K::Call { function, args },
        }
    }

    fn typed_engine(project: Expr, predicate: Expr) -> (ArrowDag, VelorixRelationCatalogV1) {
        let (mut engine, catalog) = fixture();
        let source = engine.schedule.sources.keys().next().unwrap().clone();
        let input = engine.schedule.sources[&source].clone();
        let output = Arc::new(Schema::new(vec![Field::new(
            "value",
            DataType::Utf8,
            false,
        )]));
        let program = |root| TypedExprProgramV1 {
            encoding_version: 1,
            root,
        };
        engine.schedule = ArrowSchedule::new(
            vec![
                Node {
                    id: "scan".into(),
                    schema: input,
                    op: NodeOp::Scan(source),
                },
                Node {
                    id: "project".into(),
                    schema: output.clone(),
                    op: NodeOp::TypedProject {
                        input: "scan".into(),
                        programs: vec![program(project)],
                        bindings: vec![],
                    },
                },
                Node {
                    id: "filter".into(),
                    schema: output,
                    op: NodeOp::TypedFilter {
                        input: "project".into(),
                        program: program(predicate),
                        bindings: vec![],
                    },
                },
            ],
            "filter".into(),
            3,
        )
        .unwrap();
        (engine, catalog)
    }

    #[test]
    fn dictionary_ingest_checks_all_key_widths_nulls_and_expansion() {
        use arrow::array::{DictionaryArray, PrimitiveArray, StringArray};
        use arrow::datatypes::{
            Int16Type, Int32Type, Int64Type, Int8Type, UInt16Type, UInt32Type, UInt64Type,
            UInt8Type,
        };
        let values = Arc::new(StringArray::from(vec![Some("λ"), None, Some("")]));
        macro_rules! check {
            ($key:ty) => {{
                let keys =
                    PrimitiveArray::<$key>::from(vec![Some(0), None, Some(1), Some(2), Some(0)]);
                let dict = DictionaryArray::try_new(keys, values.clone()).unwrap();
                // Six i32 offsets, one validity byte, two copies of a two-byte value.
                let mut budget = 29;
                assert!(decode_dictionary_utf8(&dict, false, &mut budget).is_err());
                assert_eq!(budget, 29);
                let decoded = decode_dictionary_utf8(&dict, true, &mut budget).unwrap();
                assert_eq!(budget, 0);
                assert_eq!(
                    decoded.as_any().downcast_ref::<StringArray>().unwrap(),
                    &StringArray::from(vec![Some("λ"), None, None, Some(""), Some("λ")])
                );
                let mut short = 28;
                assert!(decode_dictionary_utf8(&dict, true, &mut short).is_err());
            }};
        }
        check!(Int8Type);
        check!(Int16Type);
        check!(Int32Type);
        check!(Int64Type);
        check!(UInt8Type);
        check!(UInt16Type);
        check!(UInt32Type);
        check!(UInt64Type);
        let other = DictionaryArray::try_new(
            PrimitiveArray::<Int32Type>::from(vec![0]),
            Arc::new(Int64Array::from(vec![42])),
        )
        .unwrap();
        let mut budget = 128;
        assert!(decode_dictionary_utf8(&other, true, &mut budget).is_err());
    }

    #[test]
    fn typed_scan_keeps_large_and_view_layouts_while_decoding_dictionary_values() {
        use arrow::array::{
            DictionaryArray, Int32Array, LargeStringArray, StringArray, StringViewArray,
        };
        use velorix_core::relation::DictionaryKeyTypeV1;
        use velorix_core::view_contract::RelationSchema;
        use velorix_core::view_plan::generic_dag::{
            infer_generic_dag_output_columns, plan_generic_dag, validate_generic_dag_binding,
        };

        let mut relation = fixture().1.relation_schema;
        let mut weight = relation.columns.pop().unwrap();
        let dictionary = ArrowPhysicalTypeV1::DictionaryUtf8 {
            key_type: DictionaryKeyTypeV1::Int32,
            ordered: false,
        };
        relation.columns = [
            ("a", ArrowPhysicalTypeV1::Utf8),
            ("b", ArrowPhysicalTypeV1::Utf8),
            ("large_s", ArrowPhysicalTypeV1::LargeUtf8),
            ("view_s", ArrowPhysicalTypeV1::Utf8View),
            ("dict_s", dictionary),
        ]
        .into_iter()
        .enumerate()
        .map(|(i, (name, physical_arrow_type))| RelationColumnV1 {
            column_id: name.into(),
            name: name.into(),
            logical_type: VelorixLogicalTypeV1::Utf8,
            physical_arrow_type,
            nullable: true,
            ordinal: i as u32,
            semantic_role: RelationSemanticRoleV1::Value,
        })
        .collect();
        weight.ordinal = relation.columns.len() as u32;
        relation.columns.push(weight);
        let catalogs = [VelorixRelationCatalogV1::from_relation_schema(
            relation,
            CATALOG_GENERIC_INCREMENTAL_ADAPTER_ID.into(),
        )
        .unwrap()];
        let left = vec![Some("Andrew"), Some("Xiangpeng"), None];
        let plain = Arc::new(StringArray::from(left.clone()));
        let right = Arc::new(StringArray::from(vec!["X", "Xiangpeng", "X"]));
        let dict = DictionaryArray::try_new(
            Int32Array::from(vec![1, 0, 1]),
            Arc::new(StringArray::from(vec!["Xiangpeng", "X"])),
        )
        .unwrap();
        let batch = RecordBatch::try_new(
            datafusion_schema_from_catalog(&catalogs[0]).unwrap(),
            vec![
                plain.clone(),
                right.clone(),
                Arc::new(LargeStringArray::from(left.clone())),
                Arc::new(StringViewArray::from(left)),
                Arc::new(dict),
                Arc::new(Int64Array::from(vec![1; 3])),
            ],
        )
        .unwrap();
        let input = RelationInputBatch::source_relation(
            "source".into(),
            "v1".into(),
            "stream".into(),
            0,
            catalogs[0].schema_fingerprint.to_string(),
            0,
            1,
            None,
            vec![batch],
        );
        let roots = stage_real_roots(&catalogs, &[input], &[], &[], Default::default()).unwrap();
        let sql = "SELECT a, b, view_s = dict_s, dict_s = view_s,
                   view_s <> dict_s, dict_s <> view_s FROM source";
        let output = RelationSchema {
            relation_id: "out".into(),
            relation_name: "out".into(),
            relation_version: "v1".into(),
            schema_fingerprint: "out-schema".into(),
            columns: infer_generic_dag_output_columns(sql, &catalogs).unwrap(),
            primary_key: vec![],
        };
        let limits = super::super::RuntimeResourceLimits {
            max_expansion_rows: 16,
            ..Default::default()
        };
        for query in [sql.to_owned(), format!("{sql} WHERE b IS NOT NULL")] {
            let plan = plan_generic_dag(&query, &catalogs, &output).unwrap();
            let view = Some(ArrowPhysicalTypeV1::Utf8View);
            for (index, layout) in [(2, None), (3, None), (4, view)] {
                let mut forged = plan.clone();
                forged.nodes[0].fields[index].physical_arrow_type = layout;
                assert!(validate_generic_dag_binding(&forged, &query, &catalogs, &output).is_err());
            }
            let schedule =
                ArrowSchedule::from_core_plan(&plan, &query, &catalogs, &output, limits).unwrap();
            let scan = schedule.sources.values().next().unwrap();
            assert_eq!(scan.field(2).data_type(), &DataType::LargeUtf8);
            assert_eq!(scan.field(3).data_type(), &DataType::Utf8View);
            assert_eq!(scan.field(4).data_type(), &DataType::Utf8);
            let changes = schedule.stage(&roots.inputs).unwrap();
            assert_eq!(changes.len(), 1);
            let rows = &changes[0].rows;
            assert_eq!(rows.column(0).to_data(), plain.to_data());
            assert_eq!(rows.column(1).to_data(), right.to_data());
            for i in 2..6 {
                let expected = BooleanArray::from(vec![Some(i >= 4), Some(i < 4), None]);
                assert_eq!(rows.column(i).to_data(), expected.to_data());
            }
        }
    }

    #[test]
    fn dictionary_scan_binds_catalog_and_retracts_by_value_after_restore() {
        use arrow::array::{DictionaryArray, StringArray, UInt32Array};
        use velorix_core::relation::DictionaryKeyTypeV1;
        use velorix_core::view_contract::RelationSchema;
        use velorix_core::view_plan::generic_dag::{
            infer_generic_dag_output_columns, plan_generic_dag,
        };
        let (mut engine, original) = fixture();
        let mut relation = original.relation_schema;
        relation.columns[0].logical_type = VelorixLogicalTypeV1::Utf8;
        relation.columns[0].physical_arrow_type = ArrowPhysicalTypeV1::DictionaryUtf8 {
            key_type: DictionaryKeyTypeV1::UInt32,
            ordered: false,
        };
        relation.columns[0].nullable = true;
        let catalog = VelorixRelationCatalogV1::from_relation_schema(
            relation,
            CATALOG_GENERIC_INCREMENTAL_ADAPTER_ID.into(),
        )
        .unwrap();
        engine.catalogs = vec![catalog.clone()];
        let sql = "SELECT v AS label FROM source";
        let output = RelationSchema {
            relation_id: "out".into(),
            relation_name: "out".into(),
            relation_version: "v1".into(),
            schema_fingerprint: "out-schema".into(),
            columns: infer_generic_dag_output_columns(sql, &engine.catalogs).unwrap(),
            primary_key: vec![],
        };
        let plan = plan_generic_dag(sql, &engine.catalogs, &output).unwrap();
        let limits = super::super::RuntimeResourceLimits {
            max_expansion_rows: 16,
            ..Default::default()
        };
        engine.schedule =
            ArrowSchedule::from_core_plan(&plan, sql, &engine.catalogs, &output, limits).unwrap();
        let change = |start: u64, keys: Vec<u32>, values: Vec<&str>, weight: i64| {
            let dict = DictionaryArray::try_new(
                UInt32Array::from(keys),
                Arc::new(StringArray::from(values)),
            )
            .unwrap();
            let batch = RecordBatch::try_new(
                datafusion_schema_from_catalog(&catalog).unwrap(),
                vec![Arc::new(dict), Arc::new(Int64Array::from(vec![weight; 2]))],
            )
            .unwrap();
            RelationInputBatch::source_relation(
                "source".into(),
                "v1".into(),
                "stream".into(),
                0,
                catalog.schema_fingerprint.to_string(),
                start,
                start + 1,
                None,
                vec![batch],
            )
        };
        let insert = change(0, vec![0, 0], vec!["λ", "other"], 1);
        let mut wrong = insert.clone();
        wrong.batches[0] = RecordBatch::try_from_iter([
            ("v", Arc::new(StringArray::from(vec!["λ", "λ"])) as ArrayRef),
            ("weight", Arc::new(Int64Array::from(vec![1, 1])) as ArrayRef),
        ])
        .unwrap();
        let initial = engine.initial_state().unwrap();
        let key = EpochIdempotencyKey::new("insert").unwrap();
        assert!(engine.prepare_epoch(&initial, 1, &key, &[wrong]).is_err());
        let PreparedEpoch::Candidate(first) =
            engine.prepare_epoch(&initial, 1, &key, &[insert]).unwrap()
        else {
            panic!("expected insert")
        };
        let (state, _) = first.into_parts();
        let restored = engine
            .restore_state(&engine.encode_state(&state).unwrap())
            .unwrap();
        assert_eq!(restored.sources, state.sources);
        let published = engine.output_bag(&restored).unwrap();
        assert_eq!(published.len(), 1);
        assert_eq!(published[0].weights.value(0), 2);
        assert_eq!(
            published[0]
                .rows
                .column(0)
                .as_any()
                .downcast_ref::<StringArray>()
                .unwrap()
                .value(0),
            "λ"
        );
        let key = EpochIdempotencyKey::new("retract").unwrap();
        let wrong = change(1, vec![0, 0], vec!["other", "λ"], -1);
        assert!(engine.prepare_epoch(&restored, 2, &key, &[wrong]).is_err());
        let retract = change(1, vec![1, 1], vec!["other", "λ"], -1);
        let PreparedEpoch::Candidate(next) = engine
            .prepare_epoch(&restored, 2, &key, &[retract])
            .unwrap()
        else {
            panic!("expected retract")
        };
        assert!(engine.output_bag(&next.into_parts().0).unwrap().is_empty());
    }

    #[test]
    fn binary_scan_projection_preserves_exact_bytes_signed_changes_and_ipc() {
        use super::super::datafusion_scalar_expr::{
            CompiledStatelessProjection, DataFusionStatelessRuntime, StatelessExprPolicy,
        };
        for (logical, physical, ty) in [
            (
                VelorixLogicalTypeV1::Binary { length: 2 },
                ArrowPhysicalTypeV1::FixedSizeBinary { length: 2 },
                DataType::FixedSizeBinary(2),
            ),
            (
                VelorixLogicalTypeV1::Varbinary,
                ArrowPhysicalTypeV1::Binary,
                DataType::Binary,
            ),
        ] {
            let (mut engine, original) = fixture();
            let mut relation = original.relation_schema;
            relation.columns[0].logical_type = logical;
            relation.columns[0].physical_arrow_type = physical;
            relation.columns[0].nullable = true;
            let catalog = VelorixRelationCatalogV1::from_relation_schema(
                relation,
                CATALOG_GENERIC_INCREMENTAL_ADAPTER_ID.into(),
            )
            .unwrap();
            let full = datafusion_schema_from_catalog(&catalog).unwrap();
            let visible = Arc::new(full.project(&[0]).unwrap());
            assert_eq!(visible.field(0).data_type(), &ty);
            let source = SourceId {
                relation_id: "source".into(),
                relation_version: "v1".into(),
                schema_fingerprint: catalog.schema_fingerprint.to_string(),
            };
            engine.catalogs = vec![catalog];
            let projection = DataFusionStatelessRuntime::compile_sync(async {
                CompiledStatelessProjection::compile_async(
                    visible.clone(),
                    "v AS payload",
                    StatelessExprPolicy::default(),
                )
                .await
                .map_err(engine_error)
            })
            .unwrap();
            let projected = projection.output_schema().clone();
            assert_eq!(projected.field(0).data_type(), &ty);
            engine.schedule = ArrowSchedule::new(
                vec![
                    Node {
                        id: "scan".into(),
                        schema: visible.clone(),
                        op: NodeOp::Scan(source.clone()),
                    },
                    Node {
                        id: "project".into(),
                        schema: projected.clone(),
                        op: NodeOp::DataFusionProject {
                            input: "scan".into(),
                            projection: Arc::new(projection),
                        },
                    },
                    Node {
                        id: "out".into(),
                        schema: projected,
                        op: NodeOp::Project {
                            input: "project".into(),
                            columns: vec![0],
                        },
                    },
                ],
                "out".into(),
                3,
            )
            .unwrap();
            let change = |start, cells: &[StoredCell], weights: Vec<i64>| {
                let data = stored_array(cells.iter(), visible.field(0)).unwrap();
                let batch = RecordBatch::try_new(
                    full.clone(),
                    vec![data, Arc::new(Int64Array::from(weights))],
                )
                .unwrap();
                RelationInputBatch::source_relation(
                    "source".into(),
                    "v1".into(),
                    "stream".into(),
                    0,
                    source.schema_fingerprint.clone(),
                    start,
                    start + 1,
                    None,
                    vec![batch],
                )
            };
            let a = StoredCell::Bytes(vec![0, 255]);
            let b = StoredCell::Bytes(vec![255, 0]);
            let cells = [a.clone(), b.clone(), StoredCell::Null, a.clone()];
            let PreparedEpoch::Candidate(first) = engine
                .prepare_epoch(
                    &engine.initial_state().unwrap(),
                    1,
                    &EpochIdempotencyKey::new("binary").unwrap(),
                    &[change(0, &cells, vec![3, 1, 1, -1])],
                )
                .unwrap()
            else {
                panic!("expected candidate")
            };
            let (state, _) = first.into_parts();
            let restored = engine
                .restore_state(&engine.encode_state(&state).unwrap())
                .unwrap();
            assert_eq!(restored.sources, state.sources);
            let mut published = RowBag::new();
            apply_bag(
                &mut published,
                &engine.output_bag(&restored).unwrap(),
                engine.limits,
            )
            .unwrap();
            assert_eq!(published.len(), 3);
            assert_eq!(
                published[&encode_stored_cells(std::slice::from_ref(&a))].count,
                2
            );
            assert_eq!(published, restored.sources[&source]);
            let key = EpochIdempotencyKey::new("binary-retract").unwrap();
            let wrong = change(1, &[StoredCell::Bytes(vec![0, 0])], vec![-1]);
            assert!(engine.prepare_epoch(&restored, 2, &key, &[wrong]).is_err());
            let retract = change(1, &[a, b, StoredCell::Null], vec![-2, -1, -1]);
            let PreparedEpoch::Candidate(next) = engine
                .prepare_epoch(&restored, 2, &key, &[retract])
                .unwrap()
            else {
                panic!("expected retraction")
            };
            assert!(engine.output_bag(&next.into_parts().0).unwrap().is_empty());
        }
    }

    #[test]
    fn fixed_binary_checkpoint_charges_null_storage_before_publication() {
        let schema = Arc::new(Schema::new(vec![Field::new(
            "v",
            DataType::FixedSizeBinary(1024),
            true,
        )]));
        let row = StoredRow {
            cells: vec![StoredCell::Null],
            count: 1,
        };
        assert!(encode_rows_ipc_with_limit(&[&row; 8], &schema, 4096).is_err());
        let encoded = encode_rows_ipc_with_limit(&[&row], &schema, 65536).unwrap();
        assert!(decode_row_bag_ipc(&encoded, &schema, 65536).is_ok());
        assert!(decode_change_batches_ipc(&encoded, &schema, 65536).is_ok());
    }

    #[test]
    fn binary_keys_and_restore_reject_ambiguous_or_invalid_cells() {
        let bytes = StoredCell::Bytes(vec![0, 255]);
        let cells = [bytes.clone(), StoredCell::Bytes(vec![]), StoredCell::Null];
        let key = encode_stored_cells(&cells);
        assert_eq!(decode_stored_cells(&key).unwrap(), cells);
        assert!(decode_stored_cells(&key[..9]).is_err());
        assert_ne!(
            encode_stored_cells(&[StoredCell::Text(String::new())]),
            encode_stored_cells(&[StoredCell::Bytes(vec![])])
        );
        let schema = |ty| Arc::new(Schema::new(vec![Field::new("v", ty, false)]));
        let fixed = schema(DataType::FixedSizeBinary(2));
        for invalid in [
            StoredCell::Null,
            StoredCell::Bytes(vec![1]),
            StoredCell::Text("ab".into()),
        ] {
            assert!(stored_array([&invalid].into_iter(), fixed.field(0)).is_err());
        }
        let row = StoredRow {
            cells: vec![bytes],
            count: 2,
        };
        let ipc = encode_rows_ipc(&[&row], &fixed).unwrap();
        for wrong in [DataType::FixedSizeBinary(3), DataType::Binary] {
            let bad = schema(wrong);
            assert!(decode_row_bag_ipc(&ipc, &bad, usize::MAX).is_err());
            assert!(decode_change_batches_ipc(&ipc, &bad, usize::MAX).is_err());
        }
    }

    fn list_scan_catalog(mut relation: VelorixRelationSchemaV1) -> VelorixRelationCatalogV1 {
        relation.columns[0].logical_type = VelorixLogicalTypeV1::Array {
            element_type: Box::new(VelorixLogicalTypeV1::Int64),
        };
        relation.columns[0].physical_arrow_type = ArrowPhysicalTypeV1::List {
            element_type: Box::new(ArrowPhysicalTypeV1::Int64),
        };
        relation.columns[0].nullable = true;
        VelorixRelationCatalogV1::from_relation_schema(
            relation,
            CATALOG_GENERIC_INCREMENTAL_ADAPTER_ID.into(),
        )
        .unwrap()
    }

    fn list_change(
        catalog: &VelorixRelationCatalogV1,
        start: u64,
        lists: Vec<Option<Vec<Option<i64>>>>,
        weights: Vec<i64>,
    ) -> RelationInputBatch {
        let values = ListArray::from_iter_primitive::<arrow::datatypes::Int64Type, _, _>(lists);
        let batch = RecordBatch::try_new(
            datafusion_schema_from_catalog(catalog).unwrap(),
            vec![Arc::new(values), Arc::new(Int64Array::from(weights))],
        )
        .unwrap();
        RelationInputBatch::source_relation(
            "source".into(),
            "v1".into(),
            "stream".into(),
            0,
            catalog.schema_fingerprint.to_string(),
            start,
            start + 1,
            None,
            vec![batch],
        )
    }

    #[tokio::test]
    async fn list_scan_retains_unread_struct_identity_across_signed_replay() {
        use super::super::datafusion_scalar_expr::try_plan_datafusion_generic_dag_view;
        use velorix_core::relation::{ArrowStructFieldV1, VelorixStructFieldV1};
        use velorix_core::view_plan::VelorixLogicalViewExecutionV1;

        let mut relation = fixture().1.relation_schema;
        let names = ["c0", "c1"];
        relation.columns[1].ordinal = 2;
        relation.columns.insert(
            1,
            RelationColumnV1 {
                column_id: "aux".into(),
                name: "aux".into(),
                ordinal: 1,
                logical_type: VelorixLogicalTypeV1::Struct {
                    fields: names
                        .iter()
                        .map(|&name| VelorixStructFieldV1 {
                            name: name.into(),
                            logical_type: VelorixLogicalTypeV1::Int64,
                            nullable: true,
                        })
                        .collect(),
                },
                physical_arrow_type: ArrowPhysicalTypeV1::Struct {
                    fields: names
                        .iter()
                        .map(|&name| ArrowStructFieldV1 {
                            name: name.into(),
                            physical_arrow_type: ArrowPhysicalTypeV1::Int64,
                            nullable: true,
                        })
                        .collect(),
                },
                nullable: true,
                semantic_role: RelationSemanticRoleV1::Value,
            },
        );
        let catalog = list_scan_catalog(relation);
        let catalogs = std::slice::from_ref(&catalog);
        let schema = datafusion_schema_from_catalog(&catalog).unwrap();
        let DataType::Struct(children) = schema.field(1).data_type() else {
            panic!("expected struct sibling");
        };
        let change =
            |start, parents: Vec<bool>, ids: Vec<Option<i64>>, weights: Vec<i64>| {
                let lists = ListArray::from_iter_primitive::<arrow::datatypes::Int64Type, _, _>(
                    vec![Some(vec![Some(7), Some(7)]); weights.len()],
                );
                let aux = StructArray::try_new(
                    children.clone(),
                    vec![
                        Arc::new(Int64Array::from(ids)),
                        Arc::new(Int64Array::from(vec![None::<i64>; weights.len()])),
                    ],
                    Some(NullBuffer::from(parents)),
                )
                .unwrap();
                let batch = RecordBatch::try_new(
                    schema.clone(),
                    vec![
                        Arc::new(lists),
                        Arc::new(aux),
                        Arc::new(Int64Array::from(weights)),
                    ],
                )
                .unwrap();
                RelationInputBatch::source_relation(
                    "source".into(),
                    "v1".into(),
                    "stream".into(),
                    0,
                    catalog.schema_fingerprint.to_string(),
                    start,
                    start + 1,
                    None,
                    vec![batch],
                )
            };
        for sql in [
            "SELECT unnest(v) AS x, aux FROM source",
            "SELECT aux IS NULL AS missing FROM source",
        ] {
            assert!(
                !Box::pin(try_plan_datafusion_generic_dag_view(
                    sql,
                    catalogs,
                    "out",
                    Default::default()
                ))
                .await
                .is_ok_and(|plan| plan.is_some()),
                "{sql}"
            );
        }
        for (sql, expected_weights, remaining) in [
            (
                "SELECT unnest(v) AS x FROM source",
                &[-1i64, -1, -3, -3][..],
                4,
            ),
            (
                "SELECT array_length(v) AS n FROM source",
                &[-1i64, -3][..],
                2,
            ),
        ] {
            let logical = Box::pin(try_plan_datafusion_generic_dag_view(
                sql,
                catalogs,
                "out",
                Default::default(),
            ))
            .await
            .unwrap()
            .unwrap();
            let VelorixLogicalViewExecutionV1::NativeDag { plan, .. } = &logical.execution else {
                panic!("expected list scan DAG");
            };
            let build = || {
                ArrowDag::from_attested_logical_plan(
                    &logical,
                    catalogs,
                    &plan.output_schema,
                    Default::default(),
                )
                .unwrap()
            };
            let writer = build();
            let insert = change(
                0,
                vec![false, true, true],
                vec![Some(99), None, Some(8)],
                vec![1, 2, 3],
            );
            let PreparedEpoch::Candidate(first) = writer
                .prepare_epoch(
                    &writer.initial_state().unwrap(),
                    1,
                    &EpochIdempotencyKey::new("add").unwrap(),
                    &[insert],
                )
                .unwrap()
            else {
                panic!("expected insert")
            };
            let (state, _) = first.into_parts();
            let reader = build();
            let restored = reader
                .restore_state(&writer.encode_state(&state).unwrap())
                .unwrap();
            assert_eq!(state.sources, restored.sources);
            assert_eq!(restored.sources.values().next().unwrap().len(), 3);
            let key = EpochIdempotencyKey::new("remove").unwrap();
            // The projected output has enough copies, but these full rows do not.
            for bad in [
                change(1, vec![false], vec![None], vec![-2]),
                change(1, vec![true], vec![Some(9)], vec![-1]),
            ] {
                let err = reader
                    .prepare_epoch(&restored, 2, &key, &[bad])
                    .err()
                    .unwrap();
                assert!(
                    err.to_string().contains("no matching multiplicity"),
                    "{err}"
                );
            }
            // Different masked bytes do not change a NULL parent's identity.
            let remove = change(1, vec![false, true], vec![Some(55), Some(8)], vec![-1, -3]);
            let PreparedEpoch::Candidate(second) =
                reader.prepare_epoch(&restored, 2, &key, &[remove]).unwrap()
            else {
                panic!("expected retraction")
            };
            let (next, delta) = second.into_parts();
            assert_eq!(delta[0].weights.values().as_ref(), expected_weights);
            let reopened = reader
                .restore_state(&reader.encode_state(&next).unwrap())
                .unwrap();
            let rows = reopened.sources.values().next().unwrap();
            assert_eq!(rows.len(), 1);
            let row = rows.values().next().unwrap();
            assert_eq!(row.count, 2);
            assert_eq!(
                row.cells[1],
                StoredCell::List(vec![StoredCell::Null, StoredCell::Null])
            );
            assert_eq!(
                reader.output_bag(&reopened).unwrap()[0].weights.value(0),
                remaining
            );
        }
    }

    #[tokio::test]
    async fn list_unnest_charges_actual_rows_and_replays_signed_multiplicity() {
        use super::super::datafusion_scalar_expr::try_plan_datafusion_generic_dag_view;
        use velorix_core::view_plan::VelorixLogicalViewExecutionV1;

        let catalog = list_scan_catalog(fixture().1.relation_schema);
        let catalogs = std::slice::from_ref(&catalog);
        let logical = Box::pin(try_plan_datafusion_generic_dag_view(
            "SELECT unnest(v) AS x FROM source",
            catalogs,
            "out",
            Default::default(),
        ))
        .await
        .unwrap()
        .unwrap();
        let VelorixLogicalViewExecutionV1::NativeDag { plan, .. } = &logical.execution else {
            panic!("expected native list expansion");
        };
        let build = |max_expansion_rows| {
            ArrowDag::from_attested_logical_plan(
                &logical,
                catalogs,
                &plan.output_schema,
                super::super::RuntimeResourceLimits {
                    max_expansion_rows,
                    ..Default::default()
                },
            )
            .unwrap()
        };
        let repeated = Some(vec![Some(7), None, Some(7)]);
        let mut lists = vec![None; 9];
        lists[1] = Some(vec![]);
        lists[2] = repeated.clone();
        lists[3] = Some(vec![Some(8)]);
        let changes = [list_change(
            &catalog,
            0,
            lists,
            vec![1, 1, 3, 1, 1, 1, 1, 1, 1],
        )];
        // Nine scan rows + four expanded rows + four identity output rows.
        // The remaining eight rows must not be used as an input length cap.
        let key = EpochIdempotencyKey::new("expand").unwrap();
        let tight = build(16);
        let error = tight
            .prepare_epoch(&tight.initial_state().unwrap(), 1, &key, &changes)
            .err()
            .expect("the identity output must also charge four rows");
        assert!(error.to_string().contains("DAG work row limit"), "{error}");
        let writer = build(17);
        let PreparedEpoch::Candidate(first) = writer
            .prepare_epoch(&writer.initial_state().unwrap(), 1, &key, &changes)
            .unwrap()
        else {
            panic!("expected expanded changes");
        };
        let (state, delta) = first.into_parts();
        assert_eq!(delta[0].weights.values().as_ref(), &[3, 3, 3, 1]);
        let reader = build(17);
        let restored = reader
            .restore_state(&writer.encode_state(&state).unwrap())
            .unwrap();
        assert_eq!(restored.sources, state.sources);
        let retract = list_change(&catalog, 1, vec![repeated], vec![-2]);
        let PreparedEpoch::Candidate(second) = reader
            .prepare_epoch(
                &restored,
                2,
                &EpochIdempotencyKey::new("retract").unwrap(),
                &[retract],
            )
            .unwrap()
        else {
            panic!("expected expanded retraction");
        };
        let (next, delta) = second.into_parts();
        assert_eq!(delta[0].weights.values().as_ref(), &[-2, -2, -2]);
        let recovered = reader
            .restore_state(&reader.encode_state(&next).unwrap())
            .unwrap();
        let mut bag = RowBag::new();
        apply_bag(
            &mut bag,
            &reader.output_bag(&recovered).unwrap(),
            reader.limits,
        )
        .unwrap();
        assert_eq!(bag.len(), 3);
        for (value, count) in [
            (StoredCell::Signed(7), 2),
            (StoredCell::Null, 1),
            (StoredCell::Signed(8), 1),
        ] {
            assert_eq!(bag[&encode_stored_cells(&[value])].count, count);
        }
    }

    #[test]
    fn list_scan_replays_exact_signed_sources_through_scalar_projection() {
        use super::super::datafusion_scalar_expr::{
            CompiledStatelessProjection, DataFusionStatelessRuntime, StatelessExprPolicy,
        };
        let (mut engine, original) = fixture();
        let catalog = list_scan_catalog(original.relation_schema);
        let full = datafusion_schema_from_catalog(&catalog).unwrap();
        let source = SourceId {
            relation_id: "source".into(),
            relation_version: "v1".into(),
            schema_fingerprint: catalog.schema_fingerprint.to_string(),
        };
        engine.catalogs = vec![catalog];
        let scan = Node {
            id: "scan".into(),
            schema: Arc::new(full.project(&[0]).unwrap()),
            op: NodeOp::Scan(source.clone()),
        };
        let projection = DataFusionStatelessRuntime::compile_sync(async {
            CompiledStatelessProjection::compile_async(
                scan.schema.clone(),
                "v IS NULL AS missing",
                StatelessExprPolicy::default(),
            )
            .await
            .map_err(engine_error)
        })
        .unwrap();
        let project = Node {
            id: "project".into(),
            schema: projection.output_schema().clone(),
            op: NodeOp::DataFusionProject {
                input: scan.id.clone(),
                projection: Arc::new(projection),
            },
        };
        let output = Node {
            id: "out".into(),
            schema: project.schema.clone(),
            op: NodeOp::Project {
                input: project.id.clone(),
                columns: vec![0],
            },
        };
        // A scan cannot publish lists directly or feed even an identity
        // intermediate project before the scalar DataFusion expression.
        let identity = Node {
            id: "identity".into(),
            schema: scan.schema.clone(),
            op: NodeOp::Project {
                input: scan.id.clone(),
                columns: vec![0],
            },
        };
        assert!(
            ArrowSchedule::new(vec![scan.clone(), identity.clone()], identity.id.clone(), 2)
                .is_err()
        );
        let mut indirect = project.clone();
        let NodeOp::DataFusionProject { input, .. } = &mut indirect.op else {
            unreachable!()
        };
        *input = identity.id.clone();
        assert!(ArrowSchedule::new(
            vec![scan.clone(), identity, indirect, output.clone()],
            "out".into(),
            4
        )
        .is_err());
        engine.schedule = ArrowSchedule::new(vec![scan, project, output], "out".into(), 3).unwrap();

        let change =
            |start, lists, weights| list_change(&engine.catalogs[0], start, lists, weights);
        let first = change(
            0,
            vec![None, Some(vec![]), Some(vec![None]), Some(vec![None])],
            vec![1, 1, -1, 3],
        );
        let PreparedEpoch::Candidate(first) = engine
            .prepare_epoch(
                &engine.initial_state().unwrap(),
                1,
                &EpochIdempotencyKey::new("lists").unwrap(),
                &[first],
            )
            .unwrap()
        else {
            panic!("expected candidate")
        };
        let (state, _) = first.into_parts();
        let restored = engine
            .restore_state(&engine.encode_state(&state).unwrap())
            .unwrap();
        assert_eq!(restored.sources[&source].len(), 3);
        assert_eq!(restored.sources, state.sources);
        let mut published = RowBag::new();
        apply_bag(
            &mut published,
            &engine.output_bag(&restored).unwrap(),
            engine.limits,
        )
        .unwrap();
        assert_eq!(published.len(), 2);
        assert_eq!(
            published[&encode_stored_cells(&[StoredCell::Bool(true)])].count,
            1
        );
        assert_eq!(
            published[&encode_stored_cells(&[StoredCell::Bool(false)])].count,
            3
        );

        // [7] would also project to false, but was never inserted.
        let key = EpochIdempotencyKey::new("retract").unwrap();
        let wrong = change(1, vec![Some(vec![Some(7)])], vec![-1]);
        assert!(engine.prepare_epoch(&restored, 2, &key, &[wrong]).is_err());
        let retract = change(
            1,
            vec![None, Some(vec![]), Some(vec![None])],
            vec![-1, -1, -2],
        );
        let PreparedEpoch::Candidate(next) = engine
            .prepare_epoch(&restored, 2, &key, &[retract])
            .unwrap()
        else {
            panic!("expected retraction")
        };
        let (next, _) = next.into_parts();
        assert!(next.sources[&source].is_empty());
        assert!(engine.output_bag(&next).unwrap().is_empty());

        let omitted = mutated(&engine, &state, |body| {
            body.sources_omitted = true;
            body.sources_ipc.clear();
        });
        assert!(engine.restore_state(&omitted).is_err());
        engine.limits.max_expansion_bytes = CELL_AND_KEY_BYTES;
        let error = SnapshotReplay::new(&engine, &[])
            .run(&state.sources, true)
            .err()
            .expect("replay must reserve the list cell and weight before rebuilding the row");
        assert_eq!(error, "DAG work byte limit");
    }

    #[test]
    fn arrow_dag_compiles_and_executes_datafusion_filter_and_project_with_retraction() {
        use super::super::datafusion_scalar_expr::{
            CompiledStatelessFilter, CompiledStatelessProjection, DataFusionStatelessRuntime,
            StatelessExprPolicy,
        };
        let (mut engine, catalog) = fixture();
        let source = engine.schedule.sources.keys().next().unwrap().clone();
        let input_schema = engine.schedule.sources[&source].clone();
        let policy = StatelessExprPolicy::default();

        let filter = DataFusionStatelessRuntime::compile_sync(async {
            CompiledStatelessFilter::compile_async(Arc::clone(&input_schema), "v >= 10", policy)
                .await
                .map_err(|e| {
                    velorix_core::standing_program::StandingProgramRuntimeError::ExternalRuntime {
                        reason: e.to_string(),
                    }
                })
        })
        .unwrap();
        let projection = DataFusionStatelessRuntime::compile_sync(async {
            CompiledStatelessProjection::compile_async(
                Arc::clone(&input_schema),
                "v * 2 AS doubled, arrow_cast(v, 'Utf8View') AS v_text",
                policy,
            )
            .await
            .map_err(|e| {
                velorix_core::standing_program::StandingProgramRuntimeError::ExternalRuntime {
                    reason: e.to_string(),
                }
            })
        })
        .unwrap();
        let out_schema = Arc::clone(projection.output_schema());
        assert_eq!(out_schema.field(1).data_type(), &DataType::Utf8View);

        engine.schedule = ArrowSchedule::new(
            vec![
                Node {
                    id: "scan".into(),
                    schema: input_schema.clone(),
                    op: NodeOp::Scan(source),
                },
                Node {
                    id: "df_filter".into(),
                    schema: input_schema,
                    op: NodeOp::DataFusionFilter {
                        input: "scan".into(),
                        filter: Arc::new(filter),
                    },
                },
                Node {
                    id: "df_project".into(),
                    schema: out_schema,
                    op: NodeOp::DataFusionProject {
                        input: "df_filter".into(),
                        projection: Arc::new(projection),
                    },
                },
            ],
            "df_project".into(),
            3,
        )
        .unwrap();

        let empty = engine.initial_state().unwrap();
        let make_batch = |vs: Vec<i64>, ws: Vec<i64>| {
            let batch = RecordBatch::try_new(
                Arc::clone(&engine.schedule.nodes["scan"].schema),
                vec![Arc::new(Int64Array::from(vs))],
            )
            .unwrap();
            let weights = Int64Array::from(ws);
            let mut full_fields = engine.schedule.nodes["scan"]
                .schema
                .fields()
                .iter()
                .map(|f| f.as_ref().clone())
                .collect::<Vec<_>>();
            full_fields.push(Field::new("weight", DataType::Int64, false));
            let full_schema = Arc::new(Schema::new(full_fields));
            let full_batch = RecordBatch::try_new(
                full_schema,
                vec![batch.column(0).clone(), Arc::new(weights)],
            )
            .unwrap();
            RelationInputBatch {
                encoding: RelationInputEncodingV1::SourceRelationV1,
                relation_id: catalog.relation_schema.relation_id.clone(),
                relation_version: catalog.relation_schema.relation_version.clone(),
                stream_id: "s0".into(),
                partition_id: 0,
                schema_fingerprint: catalog.schema_fingerprint.to_string(),
                start_offset_inclusive: 0,
                end_offset_exclusive: 1,
                event_time_watermark: None,
                batches: vec![full_batch],
            }
        };

        // Epoch 1: insert v=5 (filtered), v=10 (+1), v=20 (+2)
        let key1 = EpochIdempotencyKey::new("df-e1").unwrap();
        let PreparedEpoch::Candidate(cand1) = engine
            .prepare_epoch(
                &empty,
                1,
                &key1,
                &[make_batch(vec![5, 10, 20], vec![1, 1, 2])],
            )
            .unwrap()
        else {
            panic!("expected candidate");
        };
        let (state1, _) = cand1.into_parts();
        let out1 = engine.output_bag(&state1).unwrap();
        let rows1: usize = out1.iter().map(|b| b.rows.num_rows()).sum();
        assert_eq!(rows1, 2);

        // Epoch 2: retract v=10 (-1) -> only v=20 (doubled=40, weight=2) remains.
        let mut retract_input = make_batch(vec![10], vec![-1]);
        retract_input.start_offset_inclusive = 1;
        retract_input.end_offset_exclusive = 2;
        let key2 = EpochIdempotencyKey::new("df-e2").unwrap();
        let PreparedEpoch::Candidate(cand2) = engine
            .prepare_epoch(&state1, 2, &key2, &[retract_input])
            .unwrap()
        else {
            panic!("expected candidate");
        };
        let (state2, _) = cand2.into_parts();
        let out2 = engine.output_bag(&state2).unwrap();
        assert_eq!(out2.len(), 1);
        let d = out2[0]
            .rows
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        let vt = out2[0]
            .rows
            .column(1)
            .as_any()
            .downcast_ref::<arrow::array::StringViewArray>()
            .unwrap();
        assert_eq!(d.values(), &[40]);
        assert_eq!(vt.value(0), "20");
        assert_eq!(out2[0].weights.values(), &[2]);
    }

    #[test]
    fn typed_nested_concat_fails_before_false_filter_and_epoch_can_retry() {
        let part = "x".repeat(300);
        let pair = || {
            call(
                F::Concat,
                RuntimeScalarTypeV1::Utf8,
                vec![literal(&part), literal(&part)],
            )
        };
        let expression = call(F::Concat, RuntimeScalarTypeV1::Utf8, vec![pair(), pair()]);
        let (mut engine, catalog) = typed_engine(expression, boolean(false));
        let state0 = engine.initial_state().unwrap();
        let PreparedEpoch::Candidate(first) = engine
            .prepare_epoch(
                &state0,
                1,
                &EpochIdempotencyKey::new("first").unwrap(),
                &[input(&catalog, 0, 1)],
            )
            .unwrap()
        else {
            panic!("candidate")
        };
        let state = first.into_parts().0;
        let old_frontiers = state.frontiers.clone();
        let old_sources = state.sources.clone();
        let old_applied = state.applied.clone();
        engine.limits.max_expansion_bytes = 2048;
        let key = EpochIdempotencyKey::new("retry").unwrap();
        let error = match engine.prepare_epoch(&state, 2, &key, &[input(&catalog, 1, 1)]) {
            Err(error) => error.to_string(),
            Ok(_) => panic!("expected budget failure"),
        };
        assert!(
            error.contains("typed expression string byte budget exceeded"),
            "{error}"
        );
        assert_eq!(state.epoch, 1);
        assert_eq!(state.frontiers, old_frontiers);
        assert_eq!(
            state.sources.keys().collect::<Vec<_>>(),
            old_sources.keys().collect::<Vec<_>>()
        );
        assert_eq!(
            state
                .sources
                .values()
                .map(|b| b.values().map(|r| r.count).sum::<i64>())
                .sum::<i64>(),
            1
        );
        assert_eq!(state.applied, old_applied);
        assert!(state.output.is_empty());
        engine.limits.max_expansion_bytes = 64 * 1024;
        let PreparedEpoch::Candidate(retry) = engine
            .prepare_epoch(&state, 2, &key, &[input(&catalog, 1, 1)])
            .unwrap()
        else {
            panic!("candidate")
        };
        let next = retry.into_parts().0;
        assert_eq!(next.epoch, 2);
        assert_eq!(next.frontiers[0].committed_offset_exclusive, 2);
        assert!(next.output.is_empty());
    }

    #[test]
    fn budgeted_typed_nodes_preserve_lazy_case_and_coalesce() {
        let huge = "x".repeat(4096);
        let project = call(
            F::CoalesceUtf8,
            RuntimeScalarTypeV1::Utf8,
            vec![literal("ok"), literal(&huge)],
        );
        let unused = call(
            F::IsNullScalar,
            RuntimeScalarTypeV1::Boolean,
            vec![literal(&huge)],
        );
        let predicate = call(
            F::CaseBoolean,
            RuntimeScalarTypeV1::Boolean,
            vec![boolean(true), boolean(true), unused],
        );
        let (mut engine, catalog) = typed_engine(project, predicate);
        engine.limits.max_expansion_bytes = 2048;
        let state = engine.initial_state().unwrap();
        let PreparedEpoch::Candidate(candidate) = engine
            .prepare_epoch(
                &state,
                1,
                &EpochIdempotencyKey::new("lazy").unwrap(),
                &[input(&catalog, 0, 1)],
            )
            .unwrap()
        else {
            panic!("candidate")
        };
        let (state, delta) = candidate.into_parts();
        assert_eq!(delta[0].rows.num_rows(), 1);
        assert_eq!(state.frontiers[0].committed_offset_exclusive, 1);
    }

    #[test]
    fn string_budget_is_shared_across_rows_before_false_filter() {
        let (mut engine, catalog) = typed_engine(literal(&"x".repeat(20)), boolean(false));
        engine.limits.max_expansion_bytes = 2048;
        let state = engine.initial_state().unwrap();
        let mut event = input(&catalog, 0, 1);
        event.end_offset_exclusive = 60;
        event.batches = vec![RecordBatch::try_new(
            datafusion_schema_from_catalog(&catalog).unwrap(),
            vec![
                Arc::new(Int64Array::from(vec![7; 60])),
                Arc::new(Int64Array::from(vec![1; 60])),
            ],
        )
        .unwrap()];
        let error = match engine.prepare_epoch(
            &state,
            1,
            &EpochIdempotencyKey::new("many").unwrap(),
            &[event],
        ) {
            Err(error) => error.to_string(),
            Ok(_) => panic!("expected cumulative budget failure"),
        };
        assert!(
            error.contains("typed expression string byte budget exceeded"),
            "{error}"
        );
        assert_eq!(state.epoch, 0);
        assert!(state.frontiers.is_empty());
    }

    #[test]
    fn json_typed_node_is_rejected_at_construction() {
        let input = Arc::new(Schema::new(vec![Field::new("v", DataType::Int64, false)]));
        let source = SourceId {
            relation_id: "s".into(),
            relation_version: "v1".into(),
            schema_fingerprint: "f".into(),
        };
        let program = TypedExprProgramV1 {
            encoding_version: 1,
            root: call(
                F::JsonValid,
                RuntimeScalarTypeV1::Boolean,
                vec![literal("{}")],
            ),
        };
        program.validate().unwrap();
        assert!(ArrowSchedule::new(
            vec![
                Node {
                    id: "scan".into(),
                    schema: input.clone(),
                    op: NodeOp::Scan(source)
                },
                Node {
                    id: "filter".into(),
                    schema: input,
                    op: NodeOp::TypedFilter {
                        input: "scan".into(),
                        program,
                        bindings: vec![]
                    }
                }
            ],
            "filter".into(),
            2
        )
        .is_err());
    }

    #[test]
    fn udf_typed_node_is_rejected_at_construction() {
        let input = Arc::new(Schema::new(vec![Field::new("v", DataType::Int64, false)]));
        let output = Arc::new(Schema::new(vec![Field::new(
            "length",
            DataType::Int64,
            false,
        )]));
        let source = SourceId {
            relation_id: "s".into(),
            relation_version: "v1".into(),
            schema_fingerprint: "f".into(),
        };
        let program = TypedExprProgramV1 {
            encoding_version: 1,
            root: Expr {
                result_type: RuntimeScalarTypeV1::Int64,
                nullable: false,
                kind: K::UdfCall {
                    identity: velorix_core::view_plan::builtin_udf_identity_for_name("vx_strlen")
                        .unwrap(),
                    args: vec![literal("x")],
                },
            },
        };
        program.validate().unwrap();
        assert!(ArrowSchedule::new(
            vec![
                Node {
                    id: "scan".into(),
                    schema: input,
                    op: NodeOp::Scan(source)
                },
                Node {
                    id: "project".into(),
                    schema: output,
                    op: NodeOp::TypedProject {
                        input: "scan".into(),
                        programs: vec![program],
                        bindings: vec![]
                    }
                },
            ],
            "project".into(),
            2
        )
        .is_err());
    }

    fn fixture() -> (ArrowDag, VelorixRelationCatalogV1) {
        let column = |id: &str, ordinal, role| RelationColumnV1 {
            column_id: id.into(),
            name: id.into(),
            logical_type: VelorixLogicalTypeV1::Int64,
            physical_arrow_type: ArrowPhysicalTypeV1::Int64,
            nullable: false,
            ordinal,
            semantic_role: role,
        };
        let catalog = VelorixRelationCatalogV1::from_relation_schema(
            VelorixRelationSchemaV1 {
                relation_id: "source".into(),
                relation_name: "source".into(),
                relation_version: "v1".into(),
                columns: vec![
                    column("v", 0, RelationSemanticRoleV1::Value),
                    column("weight", 1, RelationSemanticRoleV1::Weight),
                ],
                primary_key_column_ids: vec![],
                weight_column_id: "weight".into(),
                allowed_operations: vec![RelationOperationV1::Insert, RelationOperationV1::Delete],
                event_time_column_id: None,
            },
            CATALOG_GENERIC_INCREMENTAL_ADAPTER_ID.into(),
        )
        .unwrap();
        let source = SourceId {
            relation_id: "source".into(),
            relation_version: "v1".into(),
            schema_fingerprint: catalog.schema_fingerprint.to_string(),
        };
        let input = Arc::new(Schema::new(vec![Field::new("v", DataType::Int64, false)]));
        let output = Arc::new(Schema::new(vec![Field::new(
            "count",
            DataType::Int64,
            false,
        )]));
        let schedule = ArrowSchedule::new(
            vec![
                Node {
                    id: "scan".into(),
                    schema: input.clone(),
                    op: NodeOp::Scan(source),
                },
                Node {
                    id: "union".into(),
                    schema: input,
                    op: NodeOp::UnionAll {
                        left: "scan".into(),
                        right: "scan".into(),
                    },
                },
                Node {
                    id: "count".into(),
                    schema: output,
                    op: NodeOp::GlobalCount {
                        input: "union".into(),
                        count_column: None,
                    },
                },
            ],
            "count".into(),
            3,
        )
        .unwrap();
        (
            ArrowDag {
                schedule,
                catalogs: vec![catalog.clone()],
                plan_hash: "plan".into(),
                physical_hash: "physical".into(),
                limits: super::super::RuntimeResourceLimits::default(),
            },
            catalog,
        )
    }

    #[test]
    fn values_and_real_source_emit_once_restore_and_fail_atomically() {
        use velorix_core::view_plan::{ScalarLiteralV1, TypedExprKindV1, TypedExprNodeV1};
        let (mut engine, catalog) = fixture();
        let source = SourceId {
            relation_id: "source".into(),
            relation_version: "v1".into(),
            schema_fingerprint: catalog.schema_fingerprint.to_string(),
        };
        let schema = Arc::new(Schema::new(vec![Field::new("v", DataType::Int64, false)]));
        let literal = TypedExprProgramV1 {
            encoding_version: 1,
            root: TypedExprNodeV1 {
                result_type: RuntimeScalarTypeV1::Int64,
                nullable: false,
                kind: TypedExprKindV1::Literal {
                    value: ScalarLiteralV1::Int64(7),
                },
            },
        };
        engine.schedule = ArrowSchedule::new(
            vec![
                Node {
                    id: "scan".into(),
                    schema: schema.clone(),
                    op: NodeOp::Scan(source),
                },
                Node {
                    id: "values".into(),
                    schema: schema.clone(),
                    op: NodeOp::Values {
                        rows: vec![vec![literal.clone()], vec![literal]],
                    },
                },
                Node {
                    id: "union".into(),
                    schema,
                    op: NodeOp::UnionAll {
                        left: "values".into(),
                        right: "scan".into(),
                    },
                },
            ],
            "union".into(),
            3,
        )
        .unwrap();
        let initial = engine.initial_state().unwrap();
        assert!(initial.output.is_empty());
        let encoded = engine.encode_state(&initial).unwrap();
        assert!(engine.restore_state(&encoded).unwrap().output.is_empty());
        let old_limit = engine.limits.max_expansion_rows;
        engine.limits.max_expansion_rows = 1;
        assert!(engine
            .prepare_epoch(
                &initial,
                1,
                &EpochIdempotencyKey::new("first").unwrap(),
                &[input(&catalog, 0, 1)]
            )
            .is_err());
        assert_eq!(initial.epoch, 0);
        engine.limits.max_expansion_rows = old_limit;
        let PreparedEpoch::Candidate(candidate) = engine
            .prepare_epoch(
                &initial,
                1,
                &EpochIdempotencyKey::new("first").unwrap(),
                &[input(&catalog, 0, 1)],
            )
            .unwrap()
        else {
            panic!("candidate")
        };
        let (first, _) = candidate.into_parts();
        assert_eq!(
            first
                .output
                .values()
                .flat_map(|b| b.values())
                .map(|row| row.count)
                .sum::<i64>(),
            3
        );
        let checkpoint = engine.encode_state(&first).unwrap();
        let restored = engine.restore_state(&checkpoint).unwrap();
        assert_eq!(
            restored
                .output
                .values()
                .flat_map(|b| b.values())
                .map(|row| row.count)
                .sum::<i64>(),
            3
        );
        assert!(matches!(
            engine
                .prepare_epoch(
                    &restored,
                    1,
                    &EpochIdempotencyKey::new("first").unwrap(),
                    &[]
                )
                .unwrap(),
            PreparedEpoch::Replay
        ));
        let PreparedEpoch::Candidate(candidate) = engine
            .prepare_epoch(
                &restored,
                2,
                &EpochIdempotencyKey::new("second").unwrap(),
                &[input(&catalog, 1, 1)],
            )
            .unwrap()
        else {
            panic!("candidate")
        };
        let (next, _) = candidate.into_parts();
        assert_eq!(
            next.output
                .values()
                .flat_map(|b| b.values())
                .map(|row| row.count)
                .sum::<i64>(),
            4
        );
        let mut corrupt: StoredState =
            velorix_core::arrow_state::from_state(&engine.encode_state(&next).unwrap()).unwrap();
        let output_schema = &engine.schedule.nodes[&engine.schedule.output].schema;
        let encoded = corrupt.output_ipc.take().unwrap();
        let mut bag = decode_row_bag_ipc(&encoded, output_schema, usize::MAX).unwrap();
        bag.values_mut().next().unwrap().count += 1;
        corrupt.output_ipc = Some(encode_row_bag_ipc(&bag, output_schema).unwrap());
        assert!(engine
            .restore_state(&engine.limits.checkpoint_arrow(&corrupt).unwrap())
            .is_err());
    }

    #[tokio::test]
    async fn bound_projection_keeps_its_output_policy_and_dag_budget() {
        use super::super::datafusion_scalar_expr::try_plan_datafusion_generic_dag_view;
        use velorix_core::view_plan::VelorixLogicalViewExecutionV1;

        let (_, catalog) = fixture();
        let catalogs = std::slice::from_ref(&catalog);
        let logical = try_plan_datafusion_generic_dag_view(
            "SELECT abs(v) AS magnitude FROM source",
            catalogs,
            "out",
            Default::default(),
        )
        .await
        .unwrap()
        .unwrap();
        let VelorixLogicalViewExecutionV1::NativeDag { plan, .. } = &logical.execution else {
            panic!("expected a bound native DAG");
        };
        let limits = super::super::RuntimeResourceLimits {
            max_expansion_bytes: 1,
            ..Default::default()
        };
        let dag =
            ArrowDag::from_attested_logical_plan(&logical, catalogs, &plan.output_schema, limits)
                .unwrap();
        let projection = dag
            .schedule
            .nodes
            .values()
            .find_map(|node| match &node.op {
                NodeOp::DataFusionProject { projection, .. } => Some(projection),
                _ => None,
            })
            .expect("expected a bound DF projection");
        // Isolate the compiled policy: the full DAG charges the scan first.
        let batch = RecordBatch::try_new(
            Arc::clone(projection.input_schema()),
            vec![Arc::new(Int64Array::from(vec![-7]))],
        )
        .unwrap();
        let result = projection.evaluate_batch(&batch).unwrap();
        let values = result
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        assert_eq!(values, &Int64Array::from(vec![7]));

        let initial = dag.initial_state().unwrap();
        let key = EpochIdempotencyKey::new("bound").unwrap();
        let Err(error) = dag.prepare_epoch(&initial, 1, &key, &[input(&catalog, 0, 1)]) else {
            panic!("the bound scan must still respect the DAG expansion budget");
        };
        assert!(
            error.to_string().contains("input expansion limit"),
            "{error}"
        );
    }

    fn input(catalog: &VelorixRelationCatalogV1, start: u64, weight: i64) -> RelationInputBatch {
        let batch = RecordBatch::try_new(
            datafusion_schema_from_catalog(catalog).unwrap(),
            vec![
                Arc::new(Int64Array::from(vec![7])),
                Arc::new(Int64Array::from(vec![weight])),
            ],
        )
        .unwrap();
        RelationInputBatch::source_relation(
            "source".into(),
            "v1".into(),
            "stream".into(),
            0,
            catalog.schema_fingerprint.to_string(),
            start,
            start + 1,
            None,
            vec![batch],
        )
    }

    fn insert(engine: &ArrowDag, catalog: &VelorixRelationCatalogV1) -> EngineState {
        let state = engine.initial_state().unwrap();
        let PreparedEpoch::Candidate(candidate) = engine
            .prepare_epoch(
                &state,
                1,
                &EpochIdempotencyKey::new("one").unwrap(),
                &[input(catalog, 0, 1)],
            )
            .unwrap()
        else {
            panic!("expected candidate")
        };
        candidate.into_parts().0
    }

    fn mutated(
        engine: &ArrowDag,
        state: &EngineState,
        mutate: impl FnOnce(&mut StoredState),
    ) -> velorix_core::arrow_state::ArrowState {
        let payload = engine.encode_state(state).unwrap();
        let mut body: StoredState = velorix_core::arrow_state::from_state(&payload).unwrap();
        mutate(&mut body);
        engine.limits.checkpoint_arrow(&body).unwrap()
    }

    #[test]
    fn rejects_source_only_corruption() {
        let (engine, catalog) = fixture();
        let state = insert(&engine, &catalog);
        let payload = mutated(&engine, &state, |body| {
            let (source_id, encoded) = &mut body.sources_ipc[0];
            let schema = &engine.schedule.sources[source_id];
            let mut bag = decode_row_bag_ipc(encoded, schema, usize::MAX).unwrap();
            bag.values_mut().next().unwrap().count = 2;
            *encoded = encode_row_bag_ipc(&bag, schema).unwrap();
        });
        let err = engine
            .restore_state(&payload)
            .err()
            .expect("source-only corruption must fail restore");
        assert!(
            matches!(
                err,
                velorix_core::standing_program::StandingProgramRuntimeError::ExternalRuntime { ref reason }
                    if reason.contains("checkpoint source, aggregate, or output mismatch")
            ),
            "unexpected: {err}"
        );
    }

    #[test]
    fn rejects_count_only_corruption() {
        let (engine, catalog) = fixture();
        let state = insert(&engine, &catalog);
        let payload = mutated(&engine, &state, |body| {
            body.counts.insert("count".into(), 3);
        });
        let err = engine
            .restore_state(&payload)
            .err()
            .expect("count-only corruption must fail restore");
        assert!(
            matches!(
                err,
                velorix_core::standing_program::StandingProgramRuntimeError::ExternalRuntime { ref reason }
                    if reason.contains("checkpoint source, aggregate, or output mismatch")
            ),
            "unexpected: {err}"
        );
    }

    #[test]
    fn rejects_output_only_corruption() {
        let (engine, catalog) = fixture();
        let state = insert(&engine, &catalog);
        let payload = mutated(&engine, &state, |body| {
            let output_schema = &engine.schedule.nodes[&engine.schedule.output].schema;
            let encoded = body.output_ipc.take().unwrap();
            let mut rows = decode_rows_ipc(&encoded, output_schema, usize::MAX).unwrap();
            rows[0].1.cells[0] = StoredCell::Signed(3);
            let refs: Vec<&StoredRow> = rows.iter().map(|(_, r)| r).collect();
            body.output_ipc = Some(encode_rows_ipc(&refs, output_schema).unwrap());
        });
        let err = engine
            .restore_state(&payload)
            .err()
            .expect("output-only corruption must fail restore");
        assert!(
            matches!(
                err,
                velorix_core::standing_program::StandingProgramRuntimeError::ExternalRuntime { ref reason }
                    if reason.contains("checkpoint source, aggregate, or output mismatch")
            ),
            "unexpected: {err}"
        );
    }

    #[test]
    fn epoch_zero_and_restored_self_union_retract() {
        let (engine, catalog) = fixture();
        let NodeOp::UnionAll { left, right } = &engine.schedule.nodes["union"].op else {
            panic!("expected UNION")
        };
        assert_eq!(left, right, "both ports must share the same producer node");
        assert!(matches!(&engine.schedule.nodes[left].op, NodeOp::Scan(_)));
        assert_eq!(
            engine
                .schedule
                .nodes
                .values()
                .filter(|node| matches!(&node.op, NodeOp::Scan(_)))
                .count(),
            1
        );
        let zero = engine.initial_state().unwrap();
        let restored_zero = engine
            .restore_state(&engine.encode_state(&zero).unwrap())
            .unwrap();
        assert_eq!(restored_zero.counts["count"], 0);
        let rows = engine.output_bag(&restored_zero).unwrap();
        assert_eq!(
            rows[0]
                .rows
                .column(0)
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap()
                .value(0),
            0
        );
        let state = insert(&engine, &catalog);
        assert_eq!(state.counts["count"], 2);
        let restored = engine
            .restore_state(&engine.encode_state(&state).unwrap())
            .unwrap();
        let PreparedEpoch::Candidate(candidate) = engine
            .prepare_epoch(
                &restored,
                2,
                &EpochIdempotencyKey::new("two").unwrap(),
                &[input(&catalog, 1, -1)],
            )
            .unwrap()
        else {
            panic!("expected candidate")
        };
        let state = candidate.into_parts().0;
        assert_eq!(state.counts["count"], 0);
        assert_eq!(
            engine.output_bag(&state).unwrap()[0]
                .rows
                .column(0)
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap()
                .value(0),
            0
        );
    }

    #[test]
    fn count_net_delta_accepts_intermediate_overflow_but_rejects_final_overflow() {
        let (engine, _) = fixture();
        let source = engine.schedule.sources.keys().next().unwrap().clone();
        let schema = engine.schedule.sources[&source].clone();
        let batch = |weights: Vec<i64>| {
            let rows = RecordBatch::try_new(
                schema.clone(),
                vec![Arc::new(Int64Array::from(vec![7; weights.len()]))],
            )
            .unwrap();
            BTreeMap::from([(
                source.clone(),
                vec![ChangeBatch::new(rows, Int64Array::from(weights)).unwrap()],
            )])
        };
        let counts = BTreeMap::from([("count".into(), i64::MAX)]);
        let (_, result) = engine
            .schedule
            .stage_counts(&batch(vec![1, -1]), &counts)
            .unwrap();
        assert_eq!(result["count"], i64::MAX);
        assert!(engine
            .schedule
            .stage_counts(&batch(vec![1]), &counts)
            .is_err());
    }

    #[test]
    fn restores_many_small_epochs_under_the_same_per_epoch_row_limit() {
        let (mut engine, catalog) = fixture();
        engine.limits.max_expansion_rows = 8;
        let mut state = engine.initial_state().unwrap();
        for epoch in 1_u64..=4 {
            let mut event = input(&catalog, epoch - 1, 1);
            event.batches = vec![RecordBatch::try_new(
                datafusion_schema_from_catalog(&catalog).unwrap(),
                vec![
                    Arc::new(Int64Array::from(vec![epoch as i64])),
                    Arc::new(Int64Array::from(vec![1])),
                ],
            )
            .unwrap()];
            let key = EpochIdempotencyKey::new(format!("epoch-{epoch}")).unwrap();
            let PreparedEpoch::Candidate(candidate) =
                engine.prepare_epoch(&state, epoch, &key, &[event]).unwrap()
            else {
                panic!("expected candidate")
            };
            state = candidate.into_parts().0;
        }
        assert_eq!(state.counts["count"], 8);
        let mut state = engine
            .restore_state(&engine.encode_state(&state).unwrap())
            .unwrap();
        assert_eq!(state.counts["count"], 8);
        let mut event = input(&catalog, 4, 1);
        event.batches = vec![RecordBatch::try_new(
            datafusion_schema_from_catalog(&catalog).unwrap(),
            vec![
                Arc::new(Int64Array::from(vec![5])),
                Arc::new(Int64Array::from(vec![1])),
            ],
        )
        .unwrap()];
        let PreparedEpoch::Candidate(candidate) = engine
            .prepare_epoch(
                &state,
                5,
                &EpochIdempotencyKey::new("epoch-5").unwrap(),
                &[event],
            )
            .unwrap()
        else {
            panic!("expected candidate")
        };
        state = candidate.into_parts().0;
        assert_eq!(state.counts["count"], 10);
    }
}

#[cfg(test)]
mod generic_aggregate_red_tests {
    use super::*;
    use arrow::array::{ArrayRef, Float64Array, Int64Array};
    use velorix_core::relation::{
        datafusion_schema_from_catalog, ArrowPhysicalTypeV1, RelationColumnV1, RelationOperationV1,
        RelationSemanticRoleV1, VelorixLogicalTypeV1, VelorixRelationSchemaV1,
        CATALOG_GENERIC_INCREMENTAL_ADAPTER_ID,
    };
    use velorix_core::view_contract::RelationSchema;
    use velorix_core::view_plan::generic_dag::{
        infer_generic_dag_output_columns, lower_native_dag_to_logical_plan,
    };

    #[derive(Debug, Eq, PartialEq, Ord, PartialOrd)]
    enum Cell {
        Null,
        Int(i64),
        Float(u64),
        Float32(u32),
    }
    fn f(value: f64) -> Cell {
        Cell::Float(value.to_bits())
    }
    fn i(value: i64) -> Cell {
        Cell::Int(value)
    }

    fn catalog(float: bool) -> VelorixRelationCatalogV1 {
        let column = |id: &str,
                      name: &str,
                      ordinal,
                      logical_type,
                      physical_arrow_type,
                      nullable,
                      semantic_role| RelationColumnV1 {
            column_id: id.into(),
            name: name.into(),
            ordinal,
            logical_type,
            physical_arrow_type,
            nullable,
            semantic_role,
        };
        let (logical, physical) = if float {
            (VelorixLogicalTypeV1::Float64, ArrowPhysicalTypeV1::Float64)
        } else {
            (VelorixLogicalTypeV1::Int64, ArrowPhysicalTypeV1::Int64)
        };
        VelorixRelationCatalogV1::from_relation_schema(
            VelorixRelationSchemaV1 {
                relation_id: "aggregate-source".into(),
                relation_name: "measurements".into(),
                relation_version: "v1".into(),
                columns: vec![
                    column(
                        "group-17",
                        "g",
                        0,
                        VelorixLogicalTypeV1::Int64,
                        ArrowPhysicalTypeV1::Int64,
                        true,
                        RelationSemanticRoleV1::Value,
                    ),
                    column(
                        "value-42",
                        "v",
                        1,
                        logical,
                        physical,
                        true,
                        RelationSemanticRoleV1::Value,
                    ),
                    column(
                        "hidden-weight",
                        "weight",
                        2,
                        VelorixLogicalTypeV1::Int64,
                        ArrowPhysicalTypeV1::Int64,
                        false,
                        RelationSemanticRoleV1::Weight,
                    ),
                ],
                primary_key_column_ids: vec![],
                weight_column_id: "hidden-weight".into(),
                allowed_operations: vec![RelationOperationV1::Insert, RelationOperationV1::Delete],
                event_time_column_id: None,
            },
            CATALOG_GENERIC_INCREMENTAL_ADAPTER_ID.into(),
        )
        .expect("catalog must be valid")
    }

    fn engine(sql: &str, catalog: &VelorixRelationCatalogV1) -> ArrowDag {
        engine_with_catalogs(sql, std::slice::from_ref(catalog))
    }

    fn engine_with_catalogs(sql: &str, catalogs: &[VelorixRelationCatalogV1]) -> ArrowDag {
        let columns = infer_generic_dag_output_columns(sql, catalogs)
            .expect("Core must infer the supported SQL");
        let output = RelationSchema {
            relation_id: "aggregate-output".into(),
            relation_name: "aggregate_output".into(),
            relation_version: "v1".into(),
            schema_fingerprint: "aggregate-output-schema".into(),
            columns,
            primary_key: vec![],
        };
        let plan = lower_native_dag_to_logical_plan(sql, catalogs, &output)
            .expect("Core must attest the supported SQL");
        ArrowDag::from_attested_logical_plan(
            &plan,
            catalogs,
            &output,
            super::super::RuntimeResourceLimits::default(),
        )
        .unwrap_or_else(|error| {
            panic!("native aggregate admission failed after Core attestation: {error}")
        })
    }

    #[test]
    fn aggregate_slots_are_checked_even_when_the_project_ignores_them() {
        use velorix_core::view_plan::generic_dag::GenericDagAggregateOutputV1 as O;

        let schedule = engine(
            "SELECT n FROM (SELECT g, COUNT(*) AS n, BIT_XOR(v) AS bits, COUNT(v) AS c \
             FROM measurements GROUP BY g) t",
            &catalog(false),
        )
        .schedule;
        let rebuild = |slot: usize, output: O, ty: DataType, nullable: bool| {
            let mut nodes: Vec<_> = schedule.nodes.values().cloned().collect();
            for node in &mut nodes {
                if let NodeOp::GroupAggregate { outputs, .. } = &mut node.op {
                    outputs[slot] = output;
                    let mut fields = node.schema.fields().to_vec();
                    fields[slot] = Arc::new(Field::new("hidden", ty, nullable));
                    node.schema = Arc::new(Schema::new(fields));
                    break;
                }
            }
            ArrowSchedule::new(nodes, schedule.output.clone(), schedule.nodes.len())
        };
        // Valid hidden slots need no consumer binding.
        rebuild(2, O::Aggregate { index: 1 }, DataType::Int64, true).unwrap();
        // A key need not be published, and slots can repeat a valid aggregate.
        rebuild(0, O::Aggregate { index: 0 }, DataType::Int64, false).unwrap();
        for (slot, output, ty, nullable) in [
            (0, O::Group { index: 1 }, DataType::Int64, true),
            (0, O::Group { index: 0 }, DataType::Int64, false),
            (0, O::Group { index: 0 }, DataType::UInt64, true),
            (2, O::Aggregate { index: 3 }, DataType::Int64, true),
            (2, O::Aggregate { index: 1 }, DataType::Int8, true),
            (2, O::Aggregate { index: 1 }, DataType::Int64, false),
            (3, O::Aggregate { index: 2 }, DataType::Int64, true),
            (3, O::Aggregate { index: 2 }, DataType::Float64, false),
            // Same type as COUNT(v), but this would leave it without a slot.
            (3, O::Aggregate { index: 0 }, DataType::Int64, false),
        ] {
            let error = rebuild(slot, output, ty, nullable)
                .err()
                .expect("invalid slot must fail before any input");
            assert!(error.contains("output"), "{error}");
        }
    }

    #[test]
    fn aggregate_slot_budget_includes_hidden_columns_and_both_signed_rows_once() {
        let catalog = catalog(false);
        let mut engine = engine(
            "SELECT n FROM (SELECT COUNT(*) AS n, COUNT(v) AS c FROM measurements) t",
            &catalog,
        );
        let schedule = &mut engine.schedule;
        let mut limits = engine.limits;
        // Empty global row: two counts and a weight, then one count and a
        // weight at both the typed projection and the terminal output.
        limits.max_expansion_rows = 3;
        limits.max_expansion_bytes = 24 + 16 + 16;
        let empty = BTreeMap::new();
        schedule
            .stage_counts_with_limits(&empty, &BTreeMap::new(), limits)
            .unwrap();
        schedule.append_only_sources = schedule.sources.keys().cloned().collect();
        let mut groups = BTreeMap::new();
        schedule
            .stage_counts_with_groups(
                &empty,
                &BTreeMap::new(),
                &mut groups,
                &mut BTreeMap::new(),
                limits,
            )
            .unwrap();

        let input = input_i64(&catalog, 0, &[(Some(1), Some(7), 1)]);
        let roots = stage_real_roots(&[catalog], &[input], &[], &[], Default::default()).unwrap();
        let stage = |rows, bytes| {
            let mut limits = limits;
            limits.max_expansion_rows = rows;
            limits.max_expansion_bytes = bytes;
            schedule.stage_counts_with_groups(
                &roots.inputs,
                &BTreeMap::new(),
                &mut groups.clone(),
                &mut BTreeMap::new(),
                limits,
            )
        };
        // Scan + aggregate input, then retract/insert through all three outputs.
        let bytes = 24 + 24 + 2 * (24 + 16 + 16);
        assert_eq!(stage(7, bytes).unwrap_err(), "DAG work row limit");
        assert_eq!(stage(8, bytes - 1).unwrap_err(), "DAG work byte limit");
        let (changes, _) = stage(8, bytes).unwrap();
        assert_eq!(changes.len(), 1);
        assert_eq!(changes[0].weights, Int64Array::from(vec![-1, 1]));
    }

    #[test]
    fn algebraic_restore_charges_hidden_slots_and_weight_once() {
        let mut engine = engine(
            "SELECT n FROM (SELECT COUNT(*) AS n, COUNT(v) AS c FROM measurements) t",
            &catalog(false),
        );
        engine.schedule.append_only_sources = engine.schedule.sources.keys().cloned().collect();
        let initial = engine.initial_state().unwrap();
        assert!(initial
            .groups
            .values()
            .flat_map(|buckets| buckets.values())
            .flat_map(|groups| groups.values())
            .any(|group| group.algebraic.is_some()));
        let payload = engine.encode_state(&initial).unwrap();
        let mut body: StoredState = velorix_core::arrow_state::from_state(&payload).unwrap();
        let normal_limits = engine.limits;
        // Replay just the global group. The terminal bag independently charges
        // Arrow allocation and stored cells, not the logical row's 24 bytes.
        let replay_group = |engine: &ArrowDag| {
            let mut replay = SnapshotReplay::new(engine, &[]);
            let node = replay.groups.keys().next().unwrap().clone();
            assert!(replay.edges.remove(&node).is_some());
            replay.push(SnapshotEvent::GroupNext { node, after: None })?;
            replay.drain()?;
            Ok::<_, String>(replay.output_replay_steps)
        };
        engine.limits.max_expansion_rows = 1;
        engine.limits.max_expansion_bytes = 23;
        assert_eq!(replay_group(&engine).unwrap_err(), "DAG work byte limit");
        engine.limits.max_expansion_bytes = 24;
        assert_eq!(replay_group(&engine).unwrap(), 1);

        // At epoch zero the source bag is empty. Exercise both structural
        // validation and snapshot replay without charging any input rows.
        for omitted in [true, false] {
            body.sources_omitted = omitted;
            let checkpoint = engine.limits.checkpoint_arrow(&body).unwrap();
            engine.limits.max_expansion_rows = 1;
            // The project emits only 16 bytes, but its input has two counts.
            engine.limits.max_expansion_bytes = 23;
            let err = engine
                .restore_state(&checkpoint)
                .err()
                .expect("hidden count must be charged");
            assert!(
                matches!(
                    err,
                    velorix_core::standing_program::StandingProgramRuntimeError::ExternalRuntime { ref reason }
                        if reason.contains("DAG work byte limit")
                ),
                "sources_omitted={omitted}: {err}"
            );
            engine.limits.max_expansion_bytes = 24;
            if !omitted {
                // Full replay also materializes the projected output in apply_bag.
                engine.limits = normal_limits;
            }
            let restored = engine.restore_state(&checkpoint).unwrap();
            assert_output(&engine, &restored, vec![(vec![i(0)], 1)]);
        }
    }

    fn input_i64(
        catalog: &VelorixRelationCatalogV1,
        start: u64,
        rows: &[(Option<i64>, Option<i64>, i64)],
    ) -> RelationInputBatch {
        let batch = RecordBatch::try_new(
            datafusion_schema_from_catalog(catalog).unwrap(),
            vec![
                Arc::new(Int64Array::from(
                    rows.iter().map(|row| row.0).collect::<Vec<_>>(),
                )),
                Arc::new(Int64Array::from(
                    rows.iter().map(|row| row.1).collect::<Vec<_>>(),
                )),
                Arc::new(Int64Array::from(
                    rows.iter().map(|row| row.2).collect::<Vec<_>>(),
                )),
            ],
        )
        .unwrap();
        RelationInputBatch::source_relation(
            "aggregate-source".into(),
            "v1".into(),
            "source-stream".into(),
            0,
            catalog.schema_fingerprint.to_string(),
            start,
            start + rows.len() as u64,
            None,
            vec![batch],
        )
    }

    fn advance(
        engine: &ArrowDag,
        state: &EngineState,
        epoch: u64,
        input: RelationInputBatch,
    ) -> EngineState {
        let key = EpochIdempotencyKey::new(format!("epoch-{epoch}")).unwrap();
        match engine
            .prepare_epoch(state, epoch, &key, &[input])
            .expect("valid epoch must succeed")
        {
            PreparedEpoch::Candidate(candidate) => candidate.into_parts().0,
            PreparedEpoch::Replay => panic!("new epoch unexpectedly replayed"),
        }
    }

    fn assert_output(engine: &ArrowDag, state: &EngineState, expected: Vec<(Vec<Cell>, i64)>) {
        let mut actual = BTreeMap::<Vec<Cell>, i64>::new();
        for batch in engine.output_bag(state).expect("output bag") {
            for row in 0..batch.rows.num_rows() {
                let cells = batch
                    .rows
                    .columns()
                    .iter()
                    .map(|column| {
                        if column.is_null(row) {
                            Cell::Null
                        } else {
                            match column.data_type() {
                                DataType::Int64 => i(column
                                    .as_any()
                                    .downcast_ref::<Int64Array>()
                                    .unwrap()
                                    .value(row)),
                                DataType::Float64 => f(column
                                    .as_any()
                                    .downcast_ref::<Float64Array>()
                                    .unwrap()
                                    .value(row)),
                                DataType::Float32 => Cell::Float32(
                                    column
                                        .as_any()
                                        .downcast_ref::<arrow::array::Float32Array>()
                                        .unwrap()
                                        .value(row)
                                        .to_bits(),
                                ),
                                other => panic!("unexpected output type {other:?}"),
                            }
                        }
                    })
                    .collect::<Vec<_>>();
                *actual.entry(cells).or_default() += batch.weights.value(row);
            }
        }
        assert_eq!(actual, expected.into_iter().collect::<BTreeMap<_, _>>());
    }

    #[test]
    fn median_buffer_checks_initial_and_geometric_growth_before_reserving() {
        let unit = std::mem::size_of::<(u64, i128)>();
        let mut values = Vec::new();
        let mut capacity = 0;
        let mut bytes = 0;
        let mut remaining = 12 * unit;
        assert!(reserve_median_slot(
            &mut values,
            &mut capacity,
            &mut bytes,
            4 * unit - 1,
            &mut remaining
        )
        .is_err());
        assert_eq!((values.capacity(), capacity, bytes), (0, 0, 0));
        reserve_median_slot(
            &mut values,
            &mut capacity,
            &mut bytes,
            4 * unit,
            &mut remaining,
        )
        .unwrap();
        assert_eq!((capacity, bytes), (4, 4 * unit));
        for n in 0..4 {
            reserve_median_slot(
                &mut values,
                &mut capacity,
                &mut bytes,
                4 * unit,
                &mut remaining,
            )
            .unwrap();
            values.push((n, 1));
        }
        let allocated = values.capacity();
        assert!(reserve_median_slot(
            &mut values,
            &mut capacity,
            &mut bytes,
            8 * unit - 1,
            &mut remaining
        )
        .is_err());
        assert_eq!(
            (values.len(), values.capacity(), capacity, bytes),
            (4, allocated, 4, 4 * unit)
        );
        reserve_median_slot(
            &mut values,
            &mut capacity,
            &mut bytes,
            8 * unit,
            &mut remaining,
        )
        .unwrap();
        assert_eq!((capacity, bytes), (8, 8 * unit));
        values.push((4, 1));
        assert_eq!(values.len(), 5);
        let mut other = Vec::new();
        let mut other_capacity = 0;
        assert!(reserve_median_slot(
            &mut other,
            &mut other_capacity,
            &mut bytes,
            12 * unit - 1,
            &mut remaining
        )
        .is_err());
        assert_eq!((other.capacity(), other_capacity, bytes), (0, 0, 8 * unit));
        reserve_median_slot(
            &mut other,
            &mut other_capacity,
            &mut bytes,
            12 * unit,
            &mut remaining,
        )
        .unwrap();
        assert_eq!((other_capacity, bytes), (4, 12 * unit));
        assert_eq!(remaining, 0);
        let mut denied = Vec::new();
        let mut denied_capacity = 0;
        let mut charged = 0;
        let mut insufficient = 4 * unit - 1;
        assert!(reserve_median_slot(
            &mut denied,
            &mut denied_capacity,
            &mut charged,
            12 * unit,
            &mut insufficient
        )
        .is_err());
        assert_eq!(
            (denied.capacity(), denied_capacity, charged, insufficient),
            (0, 0, 0, 4 * unit - 1)
        );
    }

    #[test]
    fn float_median_weighted_even_and_signed_zero() {
        let mut values = vec![
            (u64::from((-0.0_f32).to_bits()), 1),
            (u64::from(0.0_f32.to_bits()), 1),
        ];
        assert!(
            matches!(float_median(&mut values, 2, RuntimeScalarTypeV1::Float32).unwrap(), RuntimeScalarValue::Float32(v) if v.to_bits() == 0.0_f32.to_bits())
        );
        let mut values = vec![
            (2.0_f64.to_bits(), i128::from(i64::MAX)),
            (4.0_f64.to_bits(), i128::from(i64::MAX)),
        ];
        assert!(
            matches!(float_median(&mut values, i128::from(i64::MAX) * 2, RuntimeScalarTypeV1::Float64).unwrap(), RuntimeScalarValue::Float64(v) if v == 3.0)
        );
    }

    #[tokio::test]
    async fn float_median_even_matches_datafusion_physical_width() {
        let context = datafusion::prelude::SessionContext::new();
        for (sql, ty) in [
            ("SELECT MEDIAN(v) AS m FROM (VALUES (CAST(0.1 AS REAL)), (CAST(0.2 AS REAL))) AS t(v)", RuntimeScalarTypeV1::Float32),
            ("SELECT MEDIAN(v) AS m FROM (VALUES (CAST(0.1 AS DOUBLE)), (CAST(0.2 AS DOUBLE))) AS t(v)", RuntimeScalarTypeV1::Float64),
        ] {
            let batches = context.sql(sql).await.unwrap().collect().await.unwrap();
            let array = batches[0].column(0).as_ref();
            match ty {
                RuntimeScalarTypeV1::Float32 => {
                    let mut values = vec![(u64::from(0.1_f32.to_bits()), 1), (u64::from(0.2_f32.to_bits()), 1)];
                    let RuntimeScalarValue::Float32(actual) = float_median(&mut values, 2, ty).unwrap() else { panic!("Float32") };
                    let expected = array.as_any().downcast_ref::<arrow::array::Float32Array>().unwrap().value(0);
                    assert_eq!(actual.to_bits(), expected.to_bits());
                }
                RuntimeScalarTypeV1::Float64 => {
                    let mut values = vec![(0.1_f64.to_bits(), 1), (0.2_f64.to_bits(), 1)];
                    let RuntimeScalarValue::Float64(actual) = float_median(&mut values, 2, ty).unwrap() else { panic!("Float64") };
                    let expected = array.as_any().downcast_ref::<Float64Array>().unwrap().value(0);
                    assert_eq!(actual.to_bits(), expected.to_bits());
                }
                _ => unreachable!(),
            }
        }
    }

    #[test]
    fn float_median_admission_retractions_restore_and_atomic_errors() {
        use arrow::array::Float32Array;
        for is32 in [true, false] {
            let mut schema = catalog(true).relation_schema.clone();
            schema.relation_name = "r".into();
            if is32 {
                schema.columns[1].logical_type = VelorixLogicalTypeV1::Float32;
                schema.columns[1].physical_arrow_type = ArrowPhysicalTypeV1::Float32;
            }
            let catalog = VelorixRelationCatalogV1::from_relation_schema(
                schema,
                CATALOG_GENERIC_INCREMENTAL_ADAPTER_ID.into(),
            )
            .unwrap();
            let sql = "SELECT MEDIAN(v) AS m FROM r";
            let columns =
                infer_generic_dag_output_columns(sql, std::slice::from_ref(&catalog)).unwrap();
            let expected_type = if is32 {
                velorix_core::view_contract::SqlDataType::Float32
            } else {
                velorix_core::view_contract::SqlDataType::Float64
            };
            assert_eq!(columns[0].data_type, expected_type);
            assert!(columns[0].nullable);
            assert!(infer_generic_dag_output_columns(
                "SELECT MEDIAN(DISTINCT v) FROM r",
                std::slice::from_ref(&catalog)
            )
            .is_err());
            let int_columns = infer_generic_dag_output_columns(
                "SELECT MEDIAN(g) FROM r",
                std::slice::from_ref(&catalog),
            )
            .unwrap();
            assert_eq!(
                int_columns[0].data_type,
                velorix_core::view_contract::SqlDataType::Float64
            );
            assert!(int_columns[0].nullable);
            let engine = engine(sql, &catalog);
            let batch = |start: u64, rows: &[(Option<f64>, i64)]| {
                let values: ArrayRef = if is32 {
                    Arc::new(Float32Array::from(
                        rows.iter()
                            .map(|r| r.0.map(|v| v as f32))
                            .collect::<Vec<_>>(),
                    ))
                } else {
                    Arc::new(Float64Array::from(
                        rows.iter().map(|r| r.0).collect::<Vec<_>>(),
                    ))
                };
                let batch = RecordBatch::try_new(
                    datafusion_schema_from_catalog(&catalog).unwrap(),
                    vec![
                        Arc::new(Int64Array::from(vec![Some(1_i64); rows.len()])),
                        values,
                        Arc::new(Int64Array::from(
                            rows.iter().map(|r| r.1).collect::<Vec<_>>(),
                        )),
                    ],
                )
                .unwrap();
                RelationInputBatch::source_relation(
                    catalog.relation_schema.relation_id.clone(),
                    "v1".into(),
                    "source-stream".into(),
                    0,
                    catalog.schema_fingerprint.to_string(),
                    start,
                    start + rows.len() as u64,
                    None,
                    vec![batch],
                )
            };
            let output = |v: f64| {
                if is32 {
                    Cell::Float32((v as f32).to_bits())
                } else {
                    f(v)
                }
            };
            let state = engine.initial_state().unwrap();
            assert_output(&engine, &state, vec![(vec![Cell::Null], 1)]);
            let state = advance(
                &engine,
                &state,
                1,
                batch(0, &[(Some(1.0), 2), (Some(4.0), 1), (None, 1)]),
            );
            assert_output(&engine, &state, vec![(vec![output(1.0)], 1)]);
            let state = engine
                .restore_state(&engine.encode_state(&state).unwrap())
                .unwrap();
            assert_output(&engine, &state, vec![(vec![output(1.0)], 1)]);
            let state = advance(&engine, &state, 2, batch(3, &[(Some(1.0), -1)]));
            assert_output(&engine, &state, vec![(vec![output(2.5)], 1)]);
            let grouped = self::engine("SELECT g, MEDIAN(v) AS m FROM r GROUP BY g", &catalog);
            let grouped_state = advance(
                &grouped,
                &grouped.initial_state().unwrap(),
                1,
                batch(0, &[(Some(1.0), 1), (Some(4.0), 1), (None, 1)]),
            );
            assert_output(&grouped, &grouped_state, vec![(vec![i(1), output(2.5)], 1)]);
            let grouped_state = grouped
                .restore_state(&grouped.encode_state(&grouped_state).unwrap())
                .unwrap();
            assert_output(&grouped, &grouped_state, vec![(vec![i(1), output(2.5)], 1)]);
            let weighted = self::engine(sql, &catalog);
            let weighted_state = advance(
                &weighted,
                &weighted.initial_state().unwrap(),
                1,
                batch(0, &[(Some(2.0), i64::MAX), (Some(4.0), i64::MAX)]),
            );
            assert_output(&weighted, &weighted_state, vec![(vec![output(3.0)], 1)]);
            let restored = weighted
                .restore_state(&weighted.encode_state(&weighted_state).unwrap())
                .unwrap();
            assert_output(&weighted, &restored, vec![(vec![output(3.0)], 1)]);

            let mut limited = self::engine(sql, &catalog);
            let entries = (0..100)
                .map(|v| (Some(f64::from(v)), 1))
                .collect::<Vec<_>>();
            let limited_state = advance(
                &limited,
                &limited.initial_state().unwrap(),
                1,
                batch(0, &entries),
            );
            let before = limited.encode_state(&limited_state).unwrap();
            let old_epoch = limited_state.logical_epoch();
            let old_frontiers = limited_state.input_frontiers().to_vec();
            limited.limits.max_expansion_bytes = 2048;
            let key = EpochIdempotencyKey::new("budget").unwrap();
            let error = match limited.prepare_epoch(
                &limited_state,
                2,
                &key,
                &[batch(100, &[(Some(100.0), 1)])],
            ) {
                Ok(_) => panic!("MEDIAN must reject work exceeding the byte budget"),
                Err(error) => error,
            };
            assert!(error.to_string().contains("DAG work byte limit"), "{error}");
            assert_eq!(limited_state.logical_epoch(), old_epoch);
            assert_eq!(limited_state.input_frontiers(), old_frontiers.as_slice());
            assert_eq!(limited.encode_state(&limited_state).unwrap(), before);
            let before = engine.encode_state(&state).unwrap();
            // NaN participates in the same total order as Arrow. A weighted
            // majority survives restore and retracts back to the finite median.
            let nan_state = advance(&engine, &state, 3, batch(4, &[(Some(f64::NAN), 3)]));
            let nan_state = engine
                .restore_state(&engine.encode_state(&nan_state).unwrap())
                .unwrap();
            assert_output(&engine, &nan_state, vec![(vec![output(f64::NAN)], 1)]);
            let finite = advance(&engine, &nan_state, 4, batch(5, &[(Some(f64::NAN), -3)]));
            assert_output(&engine, &finite, vec![(vec![output(2.5)], 1)]);
            for bad in [f64::NEG_INFINITY, f64::INFINITY] {
                let key = EpochIdempotencyKey::new("bad").unwrap();
                assert!(engine
                    .prepare_epoch(&state, 3, &key, &[batch(4, &[(Some(bad), 1)])])
                    .is_err());
                assert_eq!(engine.encode_state(&state).unwrap(), before);
            }
            let huge = if is32 { f32::MAX as f64 } else { f64::MAX };
            let state = advance(
                &engine,
                &engine.initial_state().unwrap(),
                1,
                batch(0, &[(Some(huge), 1)]),
            );
            let before = engine.encode_state(&state).unwrap();
            let key = EpochIdempotencyKey::new("overflow").unwrap();
            assert!(engine
                .prepare_epoch(&state, 2, &key, &[batch(1, &[(Some(huge), 1)])])
                .is_err());
            assert_eq!(engine.encode_state(&state).unwrap(), before);
        }
    }

    #[test]
    fn integer_median_exact_midpoint_restore_and_retraction() {
        let catalog = catalog(false);
        let engine = engine("SELECT MEDIAN(v) AS m FROM measurements", &catalog);
        let state = advance(
            &engine,
            &engine.initial_state().unwrap(),
            1,
            input_i64(
                &catalog,
                0,
                &[(Some(1), Some(i64::MIN), 1), (Some(2), Some(i64::MAX), 1)],
            ),
        );
        assert_output(&engine, &state, vec![(vec![f(-0.5)], 1)]);
        let restored = engine
            .restore_state(&engine.encode_state(&state).unwrap())
            .unwrap();
        let next = advance(
            &engine,
            &restored,
            2,
            input_i64(
                &catalog,
                2,
                &[(Some(1), Some(i64::MIN), -1), (Some(3), Some(3), 2)],
            ),
        );
        assert_output(&engine, &next, vec![(vec![f(3.0)], 1)]);
    }

    #[test]
    fn percentile_weighted_retraction_restore_and_budget_are_atomic() {
        let catalog = catalog(false);
        let sql = "SELECT PERCENTILE_CONT(v, 0.75) AS p FROM measurements";
        let mut engine = engine(sql, &catalog);
        let batch = |start: u64, rows: &[(Option<i64>, i64)]| {
            let batch = RecordBatch::try_new(
                datafusion_schema_from_catalog(&catalog).unwrap(),
                vec![
                    Arc::new(Int64Array::from(vec![Some(1_i64); rows.len()])),
                    Arc::new(Int64Array::from(
                        rows.iter().map(|r| r.0).collect::<Vec<_>>(),
                    )),
                    Arc::new(Int64Array::from(
                        rows.iter().map(|r| r.1).collect::<Vec<_>>(),
                    )),
                ],
            )
            .unwrap();
            RelationInputBatch::source_relation(
                catalog.relation_schema.relation_id.clone(),
                "v1".into(),
                "source-stream".into(),
                0,
                catalog.schema_fingerprint.to_string(),
                start,
                start + rows.len() as u64,
                None,
                vec![batch],
            )
        };
        let initial = engine.initial_state().unwrap();
        assert_output(&engine, &initial, vec![(vec![Cell::Null], 1)]);
        let state = advance(
            &engine,
            &initial,
            1,
            batch(0, &[(Some(1), 1), (Some(2), 1), (Some(3), 1), (None, 1)]),
        );
        assert_output(&engine, &state, vec![(vec![f(2.5)], 1)]);
        let restored = engine
            .restore_state(&engine.encode_state(&state).unwrap())
            .unwrap();
        let next = advance(
            &engine,
            &restored,
            2,
            batch(4, &[(Some(3), -1), (Some(4), 1)]),
        );
        assert_output(&engine, &next, vec![(vec![f(3.0)], 1)]);
        let before = engine.encode_state(&next).unwrap();
        assert!(engine
            .prepare_epoch(
                &next,
                3,
                &EpochIdempotencyKey::new("bad-retract").unwrap(),
                &[batch(6, &[(Some(9), -1)])]
            )
            .is_err());
        assert_eq!(engine.encode_state(&next).unwrap(), before);
        engine.limits.max_expansion_bytes = super::super::exact_percentile::SCRATCH_BYTES - 1;
        assert!(engine
            .prepare_epoch(
                &next,
                3,
                &EpochIdempotencyKey::new("budget").unwrap(),
                &[batch(6, &[(Some(5), 1)])]
            )
            .is_err());
        assert_eq!(engine.encode_state(&next).unwrap(), before);
    }

    #[test]
    fn percentile_restore_charges_retained_capacity_and_scratch_together() {
        let catalog = catalog(false);
        let mut engine = engine(
            "SELECT PERCENTILE_CONT(v, 0.75) AS p FROM measurements",
            &catalog,
        );
        let state = advance(
            &engine,
            &engine.initial_state().unwrap(),
            1,
            input_i64(
                &catalog,
                0,
                &[
                    (Some(1), Some(1), 1),
                    (Some(1), Some(2), 1),
                    (Some(1), Some(3), 1),
                    (Some(1), Some(4), 1),
                    (Some(1), Some(5), 1),
                ],
            ),
        );
        let checkpoint = engine.encode_state(&state).unwrap();
        let (node_id, node) = engine
            .schedule
            .nodes
            .iter()
            .find(|(_, node)| matches!(node.op, NodeOp::GroupAggregate { .. }))
            .unwrap();
        let NodeOp::GroupAggregate {
            input,
            group_ordinals,
            aggregates,
            outputs,
            bindings,
            ..
        } = &node.op
        else {
            unreachable!()
        };
        let group = state.groups[node_id]
            .values()
            .flat_map(|b| b.values())
            .next()
            .unwrap();
        assert_eq!(group.rows.len(), 5);
        let plan = GroupPlan {
            input_schema: &engine.schedule.nodes[input].schema,
            output_schema: &node.schema,
            group_ordinals,
            aggregates,
            outputs,
            bindings,
            allow_algebraic: false,
            window_key_pos: None,
        };
        let scratch = super::super::exact_percentile::SCRATCH_BYTES;
        let capacity_bytes = 8 * std::mem::size_of::<(u64, i128)>();
        let row_bytes = 8 + 2 * 16;
        for (limit, succeeds) in [
            (scratch + capacity_bytes + row_bytes - 1, false),
            (scratch + capacity_bytes + row_bytes, true),
        ] {
            let mut limits = engine.limits;
            limits.max_expansion_bytes = limit;
            let mut used = 0;
            let mut remaining = limit;
            let result = integer_group_row(
                &group.rows,
                &plan,
                &mut GroupBudget {
                    total_rows: &mut used,
                    remaining_bytes: &mut remaining,
                    limits,
                    snapshot: true,
                },
            );
            assert_eq!(result.is_ok(), succeeds, "limit {limit}");
        }
        engine.limits.max_expansion_bytes = scratch + capacity_bytes + row_bytes - 1;
        let err = engine
            .restore_state(&checkpoint)
            .err()
            .expect("tight max_expansion_bytes must reject restore");
        assert!(
            matches!(
                err,
                velorix_core::standing_program::StandingProgramRuntimeError::ExternalRuntime { ref reason }
                    if reason.contains("DAG work byte limit")
            ),
            "unexpected: {err}"
        );
        engine.limits.max_expansion_bytes = 64 * 1024;
        let restored = engine.restore_state(&checkpoint).unwrap();
        assert_output(&engine, &restored, vec![(vec![f(4.0)], 1)]);
    }

    #[test]
    fn percentile_snapshot_output_shares_budget_with_retained_capacity() {
        use arrow::datatypes::Schema;

        let catalog = catalog(false);
        let engine = engine(
            "SELECT PERCENTILE_CONT(v, 0.75) AS p, COUNT(v) AS n FROM measurements",
            &catalog,
        );
        let state = advance(
            &engine,
            &engine.initial_state().unwrap(),
            1,
            input_i64(
                &catalog,
                0,
                &[
                    (Some(1), Some(1), 1),
                    (Some(1), Some(2), 1),
                    (Some(1), Some(3), 1),
                    (Some(1), Some(4), 1),
                    (Some(1), Some(5), 1),
                ],
            ),
        );
        let (node_id, node) = engine
            .schedule
            .nodes
            .iter()
            .find(|(_, node)| matches!(node.op, NodeOp::GroupAggregate { .. }))
            .unwrap();
        let NodeOp::GroupAggregate {
            input,
            group_ordinals,
            aggregates,
            outputs,
            bindings,
            ..
        } = &node.op
        else {
            unreachable!()
        };
        let group = state.groups[node_id]
            .values()
            .flat_map(|b| b.values())
            .next()
            .unwrap();
        assert_eq!(group.rows.len(), 5);

        // Repeat COUNT's output, not percentile's calculation, so output bytes exceed scratch.
        let repeated = 1028;
        let mut output_fields = vec![node.schema.field(0).clone()];
        output_fields.extend(std::iter::repeat_n(node.schema.field(1).clone(), repeated));
        let output_schema = Arc::new(Schema::new(output_fields));
        let mut wide_outputs = vec![outputs[0].clone()];
        wide_outputs.extend(std::iter::repeat_n(outputs[1].clone(), repeated));
        let plan = GroupPlan {
            input_schema: &engine.schedule.nodes[input].schema,
            output_schema: &output_schema,
            group_ordinals,
            aggregates,
            outputs: &wide_outputs,
            bindings,
            allow_algebraic: false,
            window_key_pos: None,
        };
        let capacity_bytes = 8 * std::mem::size_of::<(u64, i128)>();
        let output_bytes = 8 + (1 + repeated) * 8;
        let scratch = super::super::exact_percentile::SCRATCH_BYTES;
        assert!(output_bytes > scratch + 8 + 2 * 16);
        for (limit, succeeds) in [
            (capacity_bytes + output_bytes - 1, false),
            (capacity_bytes + output_bytes, true),
        ] {
            let mut limits = engine.limits;
            limits.max_expansion_bytes = limit;
            let mut used = 0;
            let mut remaining = limit;
            let result = integer_group_row(
                &group.rows,
                &plan,
                &mut GroupBudget {
                    total_rows: &mut used,
                    remaining_bytes: &mut remaining,
                    limits,
                    snapshot: true,
                },
            );
            assert_eq!(result.is_ok(), succeeds, "limit {limit}");
            if let Ok((batch, _)) = result {
                assert_eq!(batch.num_columns(), 1 + repeated);
                let p = batch
                    .column(0)
                    .as_any()
                    .downcast_ref::<Float64Array>()
                    .unwrap();
                assert_eq!(p.value(0), 4.0);
                let n = batch
                    .column(repeated)
                    .as_any()
                    .downcast_ref::<Int64Array>()
                    .unwrap();
                assert_eq!(n.value(0), 5);
                assert_eq!(remaining, 0);
            }
        }
    }

    fn dates_catalog(append_only: bool) -> VelorixRelationCatalogV1 {
        let mut source = catalog(false).relation_schema;
        source.relation_name = "dates".into();
        source.columns.remove(0);
        source.columns[0].ordinal = 0;
        source.columns[0].name = "value".into();
        source.columns[0].logical_type = VelorixLogicalTypeV1::Date;
        source.columns[0].physical_arrow_type = ArrowPhysicalTypeV1::Date32;
        source.columns[1].ordinal = 1;
        if append_only {
            source.allowed_operations = vec![RelationOperationV1::Insert];
        }
        VelorixRelationCatalogV1::from_relation_schema(
            source,
            CATALOG_GENERIC_INCREMENTAL_ADAPTER_ID.into(),
        )
        .unwrap()
    }

    fn date_input(
        catalog: &VelorixRelationCatalogV1,
        start: u64,
        rows: &[(Option<i32>, i64)],
    ) -> RelationInputBatch {
        let batch = RecordBatch::try_new(
            datafusion_schema_from_catalog(catalog).unwrap(),
            vec![
                Arc::new(arrow::array::Date32Array::from_iter(
                    rows.iter().map(|r| r.0),
                )),
                Arc::new(Int64Array::from_iter_values(rows.iter().map(|r| r.1))),
            ],
        )
        .unwrap();
        RelationInputBatch::source_relation(
            catalog.relation_schema.relation_id.clone(),
            "v1".into(),
            "source-stream".into(),
            0,
            catalog.schema_fingerprint.to_string(),
            start,
            start + rows.len() as u64,
            None,
            vec![batch],
        )
    }

    fn assert_dates(engine: &ArrowDag, state: &EngineState, expected: [Option<i32>; 2]) {
        let output = engine.output_bag(state).unwrap();
        assert_eq!(output.len(), 1);
        assert_eq!(output[0].weights, Int64Array::from(vec![1]));
        assert_eq!(output[0].rows.num_columns(), 2);
        for (column, day) in output[0].rows.columns().iter().zip(expected) {
            let dates = column
                .as_any()
                .downcast_ref::<arrow::array::Date32Array>()
                .expect("extrema must retain the Arrow Date32 type");
            assert_eq!(dates, &arrow::array::Date32Array::from(vec![day]));
        }
    }

    #[test]
    fn extrema_checkpoint_preserves_wide_row_and_algebraic_counts() {
        for append_only in [false, true] {
            let mut source = catalog(false).relation_schema;
            if append_only {
                source.allowed_operations = vec![RelationOperationV1::Insert];
            }
            let catalog = VelorixRelationCatalogV1::from_relation_schema(
                source,
                CATALOG_GENERIC_INCREMENTAL_ADAPTER_ID.into(),
            )
            .unwrap();
            let engine = engine("SELECT MIN(v) AS lo FROM measurements", &catalog);
            // Distinct source rows keep each weight in i64, but the tie spans 65 bits.
            let rows = [
                (Some(1), Some(-7), i64::MAX),
                (Some(2), Some(-7), i64::MAX),
                (Some(3), Some(-7), 3),
            ];
            let state = advance(
                &engine,
                &engine.initial_state().unwrap(),
                1,
                input_i64(&catalog, 0, &rows),
            );
            let restored = engine
                .restore_state(&engine.encode_state(&state).unwrap())
                .unwrap();
            let group = restored
                .groups
                .values()
                .flat_map(|buckets| buckets.values())
                .flat_map(|groups| groups.values())
                .next()
                .unwrap();
            assert_eq!(group.algebraic.is_some(), append_only);
            let extrema = match &group.algebraic {
                Some(acc) => &acc.extrema,
                None => &group.extrema,
            };
            assert_eq!(extrema[0][&-7], (1_i128 << 64) + 1);
            assert_output(&engine, &restored, vec![(vec![i(-7)], 1)]);
        }
    }

    #[test]
    fn extrema_checkpoint_rejects_invalid_count_bytes() {
        let mut builder = BinaryBuilder::new();
        builder.append_value(i128::MAX.to_le_bytes());
        builder.append_value([1_u8; 15]);
        builder.append_value([1_u8; 17]);
        builder.append_value(0_i128.to_le_bytes());
        builder.append_value((-1_i128).to_le_bytes());
        builder.append_null();
        let counts = builder.finish();
        assert_eq!(decode_extrema_count(&counts, 0).unwrap(), i128::MAX);
        for row in 1..counts.len() {
            assert!(decode_extrema_count(&counts, row).is_err(), "row {row}");
        }
    }

    #[test]
    fn date32_extrema_empty_null_ties_restore_and_retractions() {
        let catalog = dates_catalog(false);
        let engine = engine("SELECT MIN(value), MAX(value) FROM dates", &catalog);
        assert_eq!(engine.output_schema().field(0).name(), "min(dates.value)");
        assert_eq!(engine.output_schema().field(1).name(), "max(dates.value)");
        let mut state = engine.initial_state().unwrap();
        assert_dates(&engine, &state, [None, None]);
        let days = (1..=5).map(|day| (Some(day), 1)).collect::<Vec<_>>();
        state = advance(&engine, &state, 1, date_input(&catalog, 0, &days));
        assert_dates(&engine, &state, [Some(1), Some(5)]);
        state = advance(
            &engine,
            &state,
            2,
            date_input(&catalog, 5, &[(Some(-2), 2), (Some(5), 1), (None, 1)]),
        );
        state = engine
            .restore_state(&engine.encode_state(&state).unwrap())
            .unwrap();
        assert_dates(&engine, &state, [Some(-2), Some(5)]);
        let retract = [(Some(-2), -1), (Some(5), -1)];
        let key = EpochIdempotencyKey::new("remove-one-copy").unwrap();
        let PreparedEpoch::Candidate(candidate) = engine
            .prepare_epoch(&state, 3, &key, &[date_input(&catalog, 8, &retract)])
            .unwrap()
        else {
            panic!("expected a new epoch");
        };
        let (state, delta) = candidate.into_parts();
        assert!(delta.is_empty(), "ties must not emit an output change");
        let state = advance(&engine, &state, 4, date_input(&catalog, 10, &retract));
        assert_dates(&engine, &state, [Some(1), Some(4)]);
        let missing = date_input(&catalog, 12, &[(Some(5), -1)]);
        let key = EpochIdempotencyKey::new("missing").unwrap();
        assert!(engine.prepare_epoch(&state, 5, &key, &[missing]).is_err());
        let rest = (1..=4).map(|day| (Some(day), -1)).collect::<Vec<_>>();
        let state = advance(&engine, &state, 5, date_input(&catalog, 12, &rest));
        assert_dates(&engine, &state, [None, None]);
        let state = advance(&engine, &state, 6, date_input(&catalog, 16, &[(None, -1)]));
        assert_dates(&engine, &state, [None, None]);
    }

    #[tokio::test]
    async fn date32_distinct_extrema_restore_counts_ties_across_rows() {
        use super::super::datafusion_scalar_expr::try_plan_datafusion_generic_dag_view;
        use arrow::array::Date32Array;
        use velorix_core::view_plan::VelorixLogicalViewExecutionV1;

        let mut source = catalog(false).relation_schema;
        for column in &mut source.columns[..2] {
            column.logical_type = VelorixLogicalTypeV1::Date;
            column.physical_arrow_type = ArrowPhysicalTypeV1::Date32;
        }
        let catalog = VelorixRelationCatalogV1::from_relation_schema(
            source,
            CATALOG_GENERIC_INCREMENTAL_ADAPTER_ID.into(),
        )
        .unwrap();
        let catalogs = std::slice::from_ref(&catalog);
        let limits = super::super::RuntimeResourceLimits::default();
        let logical = try_plan_datafusion_generic_dag_view(
            "SELECT MIN(DISTINCT v) AS lo, MAX(g) AS hi FROM measurements",
            catalogs,
            "date_extrema",
            limits,
        )
        .await
        .unwrap()
        .unwrap();
        let VelorixLogicalViewExecutionV1::NativeDag { plan, .. } = &logical.execution else {
            panic!("expected a native DAG");
        };
        let engine =
            ArrowDag::from_attested_logical_plan(&logical, catalogs, &plan.output_schema, limits)
                .unwrap();
        assert!(engine.schedule.nodes.values().any(|node| {
            matches!(&node.op, NodeOp::GroupAggregate { aggregates, .. }
                if aggregates.iter().any(|agg| agg.is_distinct()))
        }));

        // Equal dates in v belong to different rows because g differs.
        let input = |start: u64, g: Vec<i32>, weights: Vec<i64>| {
            let batch = RecordBatch::try_new(
                datafusion_schema_from_catalog(&catalog).unwrap(),
                vec![
                    Arc::new(Date32Array::from(g)),
                    Arc::new(Date32Array::from(vec![-2; weights.len()])),
                    Arc::new(Int64Array::from(weights)),
                ],
            )
            .unwrap();
            RelationInputBatch::source_relation(
                catalog.relation_schema.relation_id.clone(),
                "v1".into(),
                "source-stream".into(),
                0,
                catalog.schema_fingerprint.to_string(),
                start,
                start + batch.num_rows() as u64,
                None,
                vec![batch],
            )
        };
        let state = advance(
            &engine,
            &engine.initial_state().unwrap(),
            1,
            input(0, vec![3, 5], vec![2, 1]),
        );
        let state = engine
            .restore_state(&engine.encode_state(&state).unwrap())
            .unwrap();
        assert_dates(&engine, &state, [Some(-2), Some(5)]);
        let state = advance(&engine, &state, 2, input(2, vec![5], vec![-1]));
        assert_dates(&engine, &state, [Some(-2), Some(3)]);
        let state = advance(&engine, &state, 3, input(3, vec![3], vec![-2]));
        assert_dates(&engine, &state, [None, None]);
    }

    #[test]
    fn algebraic_extrema_reject_only_net_null_underflow() {
        let catalog = dates_catalog(false);
        let mut engine = engine("SELECT MIN(value), MAX(value) FROM dates", &catalog);
        // Exercise signed updates on the algebraic path without a window fixture.
        engine.schedule.append_only_sources = engine.schedule.sources.keys().cloned().collect();
        let state = advance(
            &engine,
            &engine.initial_state().unwrap(),
            1,
            date_input(&catalog, 0, &[(Some(7), 2), (None, 1)]),
        );
        let before = engine.encode_state(&state).unwrap();
        let key = EpochIdempotencyKey::new("excess-null").unwrap();
        let error = engine
            .prepare_epoch(&state, 2, &key, &[date_input(&catalog, 2, &[(None, -2)])])
            .err()
            .expect("positive total cannot mask a missing NULL");
        assert!(error.to_string().contains("group row retraction underflow"));
        assert_eq!(engine.encode_state(&state).unwrap(), before);

        let state = advance(
            &engine,
            &state,
            2,
            date_input(&catalog, 2, &[(None, -2), (None, 1), (Some(7), -1)]),
        );
        let state = engine
            .restore_state(&engine.encode_state(&state).unwrap())
            .unwrap();
        assert_dates(&engine, &state, [Some(7), Some(7)]);
        let state = advance(
            &engine,
            &state,
            3,
            date_input(&catalog, 5, &[(Some(7), -1)]),
        );
        assert_dates(&engine, &state, [None, None]);
    }

    #[test]
    fn date32_extrema_restore_rejects_inconsistent_algebraic_state() {
        let catalog = dates_catalog(true);
        let engine = engine("SELECT MIN(value), MAX(value) FROM dates", &catalog);
        let state = advance(
            &engine,
            &engine.initial_state().unwrap(),
            1,
            date_input(&catalog, 0, &[(Some(-1), 2), (Some(4), 1), (None, 1)]),
        );
        let restored = engine
            .restore_state(&engine.encode_state(&state).unwrap())
            .unwrap();
        assert_dates(&engine, &restored, [Some(-1), Some(4)]);
        let reject = |corrupt: fn(&mut AlgebraicGroupAcc)| {
            let mut bad = restored.clone();
            let groups = bad.groups.values_mut().next().unwrap();
            let bucket = Arc::make_mut(groups.values_mut().next().unwrap());
            let acc = bucket
                .values_mut()
                .next()
                .unwrap()
                .algebraic
                .as_mut()
                .unwrap();
            corrupt(acc);
            let payload = engine.encode_state(&bad).unwrap();
            assert!(engine.restore_state(&payload).is_err());
        };
        reject(|acc| acc.nonnull.truncate(1));
        reject(|acc| acc.sums.clear());
        reject(|acc| acc.extrema.truncate(1));
        reject(|acc| acc.key_cells.push(StoredCell::Null));
        reject(|acc| acc.total_rows = 2);
        reject(|acc| acc.nonnull[1] = 2);
        reject(|acc| acc.nonnull.fill(2));
        reject(|acc| acc.extrema[1] = BTreeMap::from([(4, 3)]));
        reject(|acc| acc.extrema[0] = BTreeMap::from([(-1, 2), (2, 0), (4, 1)]));
        reject(|acc| acc.extrema[0] = BTreeMap::from([(-1, 3), (2, -1), (4, 1)]));
        reject(|acc| acc.extrema[0] = BTreeMap::from([(-1, 2), (i64::from(i32::MAX) + 1, 1)]));
    }

    #[test]
    fn restore_rejects_group_key_disagreement_in_accumulator_or_later_row() {
        let catalog = catalog(false);
        for algebraic in [false, true] {
            let mut engine = engine(
                "SELECT g, MIN(v) AS lo FROM measurements GROUP BY g",
                &catalog,
            );
            if algebraic {
                engine.schedule.append_only_sources =
                    engine.schedule.sources.keys().cloned().collect();
            }
            let mut state = advance(
                &engine,
                &engine.initial_state().unwrap(),
                1,
                input_i64(&catalog, 0, &[(Some(1), Some(2), 1), (Some(1), Some(4), 1)]),
            );
            let (id, buckets) = state.groups.iter_mut().next().unwrap();
            let plan = engine.schedule.checkpoint_group_plan(id).unwrap();
            let groups = Arc::make_mut(buckets.values_mut().next().unwrap());
            let bag = groups.values_mut().next().unwrap();
            if algebraic {
                bag.algebraic.as_mut().unwrap().key_cells[0] = StoredCell::Signed(2);
            } else {
                // Keep the first row and the extrema valid.
                let later = bag.rows.values_mut().next_back().unwrap();
                later.cells[plan.group_ordinals[0]] = StoredCell::Signed(2);
            }
            let payload = engine.encode_state(&state).unwrap();
            let err = engine
                .restore_state(&payload)
                .err()
                .expect("wrong group key");
            assert!(err.to_string().contains("checkpoint group key mismatch"));
        }
    }

    #[test]
    fn restore_rejects_nonempty_key_for_empty_global_group() {
        for append_only in [false, true] {
            let catalog = dates_catalog(append_only);
            let engine = engine("SELECT MIN(value), MAX(value) FROM dates", &catalog);
            let mut state = engine.initial_state().unwrap();
            let buckets = state.groups.values_mut().next().unwrap();
            let groups = Arc::make_mut(buckets.values_mut().next().unwrap());
            let (key, bag) = groups.pop_first().unwrap();
            assert!(key.is_empty());
            groups.insert(vec![0], bag);
            let payload = engine.encode_state(&state).unwrap();
            let err = engine
                .restore_state(&payload)
                .err()
                .expect("nonempty global key");
            assert!(err.to_string().contains("checkpoint group key mismatch"));
        }
    }

    #[test]
    fn cold_group_rejects_corrupt_row_extrema_before_publication() {
        let catalog = dates_catalog(false);
        let engine = engine("SELECT MIN(value), MAX(value) FROM dates", &catalog);
        let mut state = advance(
            &engine,
            &engine.initial_state().unwrap(),
            1,
            date_input(&catalog, 0, &[(Some(3), 2), (Some(5), 1)]),
        );
        let (id, buckets) = state.groups.iter_mut().next().unwrap();
        let (&key, groups) = buckets.iter_mut().next().unwrap();
        let bag = Arc::make_mut(groups).values_mut().next().unwrap();
        *bag.extrema[0].get_mut(&3).unwrap() += 1;

        // Seal the corrupted index with a valid hash and matching bucket identity.
        let window_key = group_bucket_key_cold_key(id, key);
        let kind = parse_cold_chunk_key(&window_key, state.bucket_count).unwrap();
        let object = engine
            .build_cold_chunk_object("test", &state, kind, state.epoch)
            .unwrap();
        let refs = std::slice::from_ref(&object.reference);
        engine.stage_cold_chunks("test", &mut state, refs).unwrap();
        engine.acknowledge_cold_chunks(&mut state, refs).unwrap();
        let request = EventTimeStateRequest {
            window_key,
            logical_epoch: state.epoch,
            reference: Some(object.reference),
        };
        let before = state.groups.clone();
        let err = engine
            .hydrate_cold_chunk("test", &mut state, &request, &object.payload)
            .unwrap_err();
        assert!(err
            .to_string()
            .contains("checkpoint source, aggregate, or output mismatch"));
        assert_eq!(state.groups, before);
        assert!(!state.hydrated_cold_keys.contains(&request.window_key));
    }

    #[test]
    fn date32_extrema_delta_fits_a_smaller_row_budget_after_restore() {
        for append_only in [false, true] {
            let catalog = dates_catalog(append_only);
            let sql = "SELECT MAX(value) AS hi, MIN(value) AS lo FROM dates";
            let mut engine = engine(sql, &catalog);
            let days = (0..64).map(|day| (Some(day), 1)).collect::<Vec<_>>();
            let state = advance(
                &engine,
                &engine.initial_state().unwrap(),
                1,
                date_input(&catalog, 0, &days),
            );
            let state = engine
                .restore_state(&engine.encode_state(&state).unwrap())
                .unwrap();
            assert!(state.sources.is_empty());
            engine.limits.max_expansion_rows = 16;
            let (change, expected) = if append_only {
                ((Some(-1), 1), [Some(63), Some(-1)])
            } else {
                ((Some(63), -1), [Some(62), Some(0)])
            };
            let state = advance(&engine, &state, 2, date_input(&catalog, 64, &[change]));
            assert_dates(&engine, &state, expected);
        }
    }

    #[test]
    fn global_int64_count_sum_min_max_avg_empty_null_and_last_copy_retractions() {
        let catalog = catalog(false);
        let engine = engine("SELECT COUNT(v) AS c, SUM(v) AS s, MIN(v) AS lo, MAX(v) AS hi, AVG(v) AS mean FROM measurements", &catalog);
        let mut state = engine.initial_state().unwrap();
        assert_output(
            &engine,
            &state,
            vec![(
                vec![i(0), Cell::Null, Cell::Null, Cell::Null, Cell::Null],
                1,
            )],
        );
        state = advance(
            &engine,
            &state,
            1,
            input_i64(
                &catalog,
                0,
                &[
                    (None, Some(2), 1),
                    (None, Some(2), 1),
                    (None, Some(8), 1),
                    (None, None, 1),
                ],
            ),
        );
        assert_output(
            &engine,
            &state,
            vec![(vec![i(3), i(12), i(2), i(8), f(4.0)], 1)],
        );
        state = advance(
            &engine,
            &state,
            2,
            input_i64(&catalog, 4, &[(None, Some(2), -1)]),
        );
        assert_output(
            &engine,
            &state,
            vec![(vec![i(2), i(10), i(2), i(8), f(5.0)], 1)],
        );
        state = advance(
            &engine,
            &state,
            3,
            input_i64(&catalog, 5, &[(None, Some(2), -1)]),
        );
        assert_output(
            &engine,
            &state,
            vec![(vec![i(1), i(8), i(8), i(8), f(8.0)], 1)],
        );
        state = advance(
            &engine,
            &state,
            4,
            input_i64(&catalog, 6, &[(None, Some(8), -1), (None, None, -1)]),
        );
        assert_output(
            &engine,
            &state,
            vec![(
                vec![i(0), Cell::Null, Cell::Null, Cell::Null, Cell::Null],
                1,
            )],
        );
    }

    #[test]
    fn grouped_signed_zeros_project_one_positive_infinity_in_either_order() {
        // DataFusion 56 negative_zero.slt:119, then the same group with -0.0 first.
        for sql in [
            "SELECT a, 1.0 / a AS inv, COUNT(*) \
             FROM (SELECT 0.0 AS a UNION ALL SELECT -0.0 UNION ALL SELECT 0.0) GROUP BY a",
            "SELECT a, 1.0 / a AS inv, COUNT(*) \
             FROM (SELECT -0.0 AS a UNION ALL SELECT 0.0 UNION ALL SELECT 0.0) GROUP BY a",
        ] {
            let engine = engine_with_catalogs(sql, &[]);
            let initial = engine.initial_state().unwrap();
            let key = EpochIdempotencyKey::new("signed-zero").unwrap();
            let PreparedEpoch::Candidate(candidate) =
                engine.prepare_epoch(&initial, 1, &key, &[]).unwrap()
            else {
                panic!("first input must commit");
            };
            let (state, _) = candidate.into_parts();
            assert_output(
                &engine,
                &state,
                vec![(vec![f(0.0), f(f64::INFINITY), i(3)], 1)],
            );
        }
    }

    #[test]
    fn retractable_group_does_not_project_the_first_rows_zero_sign() {
        let catalog = catalog(true);
        let engine = engine(
            "SELECT v, 1.0 / v AS inv, COUNT(*) FROM measurements GROUP BY v",
            &catalog,
        );
        let batch = RecordBatch::try_new(
            datafusion_schema_from_catalog(&catalog).unwrap(),
            vec![
                Arc::new(Int64Array::from(vec![1, 2, 3])),
                Arc::new(Float64Array::from(vec![-0.0, 0.0, 0.0])),
                Arc::new(Int64Array::from(vec![1, 1, 1])),
            ],
        )
        .unwrap();
        let input = RelationInputBatch::source_relation(
            "aggregate-source".into(),
            "v1".into(),
            "source-stream".into(),
            0,
            catalog.schema_fingerprint.to_string(),
            0,
            3,
            None,
            vec![batch],
        );
        let state = advance(&engine, &engine.initial_state().unwrap(), 1, input);
        assert_output(
            &engine,
            &state,
            vec![(vec![f(0.0), f(f64::INFINITY), i(3)], 1)],
        );
    }

    #[test]
    fn grouped_mixed_projection_null_groups_duplicates_and_retractions() {
        let catalog = catalog(false);
        let engine = engine("SELECT SUM(v) AS total, g, COUNT(*) AS n, MAX(v) AS hi, MIN(v) AS lo, AVG(v) AS mean, COUNT(v) AS measured FROM measurements GROUP BY g", &catalog);
        let state = engine.initial_state().unwrap();
        assert_output(&engine, &state, vec![]);
        let state = advance(
            &engine,
            &state,
            1,
            input_i64(
                &catalog,
                0,
                &[
                    (Some(1), Some(4), 1),
                    (Some(1), Some(4), 1),
                    (Some(1), Some(8), 1),
                    (Some(1), Some(8), 1),
                    (None, None, 1),
                    (None, Some(2), 1),
                ],
            ),
        );
        assert_output(
            &engine,
            &state,
            vec![
                (vec![i(24), i(1), i(4), i(8), i(4), f(6.0), i(4)], 1),
                (vec![i(2), Cell::Null, i(2), i(2), i(2), f(2.0), i(1)], 1),
            ],
        );
        let state = advance(
            &engine,
            &state,
            2,
            input_i64(&catalog, 6, &[(Some(1), Some(4), -1), (None, Some(2), -1)]),
        );
        assert_output(
            &engine,
            &state,
            vec![
                (vec![i(20), i(1), i(3), i(8), i(4), f(20.0 / 3.0), i(3)], 1),
                (
                    vec![
                        Cell::Null,
                        Cell::Null,
                        i(1),
                        Cell::Null,
                        Cell::Null,
                        Cell::Null,
                        i(0),
                    ],
                    1,
                ),
            ],
        );
        let state = advance(
            &engine,
            &state,
            3,
            input_i64(&catalog, 8, &[(Some(1), Some(8), -1)]),
        );
        assert_output(
            &engine,
            &state,
            vec![
                (vec![i(12), i(1), i(2), i(8), i(4), f(6.0), i(2)], 1),
                (
                    vec![
                        Cell::Null,
                        Cell::Null,
                        i(1),
                        Cell::Null,
                        Cell::Null,
                        Cell::Null,
                        i(0),
                    ],
                    1,
                ),
            ],
        );
        let state = advance(
            &engine,
            &state,
            4,
            input_i64(&catalog, 9, &[(Some(1), Some(8), -1), (None, None, -1)]),
        );
        assert_output(
            &engine,
            &state,
            vec![(vec![i(4), i(1), i(1), i(4), i(4), f(4.0), i(1)], 1)],
        );
    }

    #[test]
    fn three_groups_restore_replay_retract_and_reject_wrong_row() {
        let catalog = catalog(false);
        let engine = engine("SELECT g, COUNT(*) AS n, COUNT(v) AS measured, SUM(v) AS s, MIN(v) AS lo, MAX(v) AS hi, AVG(v) AS mean FROM measurements GROUP BY g", &catalog);
        let first = input_i64(
            &catalog,
            0,
            &[
                (Some(1), Some(2), 1),
                (Some(1), Some(2), 1),
                (Some(2), Some(5), 1),
                (None, None, 1),
                (None, Some(8), 1),
            ],
        );
        let state = advance(&engine, &engine.initial_state().unwrap(), 1, first.clone());
        assert_output(
            &engine,
            &state,
            vec![
                (vec![i(1), i(2), i(2), i(4), i(2), i(2), f(2.0)], 1),
                (vec![i(2), i(1), i(1), i(5), i(5), i(5), f(5.0)], 1),
                (vec![Cell::Null, i(2), i(1), i(8), i(8), i(8), f(8.0)], 1),
            ],
        );
        let state = engine
            .restore_state(&engine.encode_state(&state).unwrap())
            .unwrap();
        assert!(matches!(
            engine
                .prepare_epoch(
                    &state,
                    1,
                    &EpochIdempotencyKey::new("epoch-1").unwrap(),
                    &[first]
                )
                .unwrap(),
            PreparedEpoch::Replay
        ));
        assert!(engine
            .prepare_epoch(
                &state,
                2,
                &EpochIdempotencyKey::new("wrong").unwrap(),
                &[input_i64(&catalog, 5, &[(Some(1), Some(99), -1)])]
            )
            .is_err());
        assert_eq!(state.logical_epoch(), 1);
        assert_eq!(state.input_frontiers()[0].committed_offset_exclusive, 5);
        let state = advance(
            &engine,
            &state,
            2,
            input_i64(
                &catalog,
                5,
                &[
                    (Some(1), Some(2), -1),
                    (Some(2), Some(5), -1),
                    (None, Some(8), -1),
                ],
            ),
        );
        assert_output(
            &engine,
            &state,
            vec![
                (vec![i(1), i(1), i(1), i(2), i(2), i(2), f(2.0)], 1),
                (
                    vec![
                        Cell::Null,
                        i(1),
                        i(0),
                        Cell::Null,
                        Cell::Null,
                        Cell::Null,
                        Cell::Null,
                    ],
                    1,
                ),
            ],
        );
        let restored = engine
            .restore_state(&engine.encode_state(&state).unwrap())
            .unwrap();
        assert_output(
            &engine,
            &restored,
            vec![
                (vec![i(1), i(1), i(1), i(2), i(2), i(2), f(2.0)], 1),
                (
                    vec![
                        Cell::Null,
                        i(1),
                        i(0),
                        Cell::Null,
                        Cell::Null,
                        Cell::Null,
                        Cell::Null,
                    ],
                    1,
                ),
            ],
        );
    }

    #[test]
    fn grouped_net_deltas_do_not_overflow_before_final_state() {
        let catalog = catalog(false);
        let engine = engine(
            "SELECT g, COUNT(*) AS n, SUM(v) AS s FROM measurements GROUP BY g",
            &catalog,
        );
        let state = advance(
            &engine,
            &engine.initial_state().unwrap(),
            1,
            input_i64(
                &catalog,
                0,
                &[
                    (Some(1), Some(i64::MAX), 1),
                    (Some(1), Some(5), 1),
                    (Some(1), Some(-10), 1),
                ],
            ),
        );
        assert_output(
            &engine,
            &state,
            vec![(vec![i(1), i(3), i(i64::MAX - 5)], 1)],
        );
        let state = advance(
            &engine,
            &state,
            2,
            input_i64(
                &catalog,
                3,
                &[(Some(1), Some(-10), -1), (Some(1), Some(-20), 1)],
            ),
        );
        assert_output(
            &engine,
            &state,
            vec![(vec![i(1), i(3), i(i64::MAX - 15)], 1)],
        );
        let state = engine
            .restore_state(&engine.encode_state(&state).unwrap())
            .unwrap();
        assert_output(
            &engine,
            &state,
            vec![(vec![i(1), i(3), i(i64::MAX - 15)], 1)],
        );
    }

    #[test]
    fn grouped_sum_restore_allows_finally_in_range_replay() {
        let catalog = catalog(false);
        let engine = engine(
            "SELECT g, SUM(v) AS s FROM measurements GROUP BY g",
            &catalog,
        );
        let state = advance(
            &engine,
            &engine.initial_state().unwrap(),
            1,
            input_i64(
                &catalog,
                0,
                &[
                    (Some(1), Some(i64::MAX), 1),
                    (Some(1), Some(1), 1),
                    (Some(1), Some(-1), 1),
                ],
            ),
        );
        assert_output(&engine, &state, vec![(vec![i(1), i(i64::MAX)], 1)]);
        let restored = engine
            .restore_state(&engine.encode_state(&state).unwrap())
            .unwrap();
        assert_output(&engine, &restored, vec![(vec![i(1), i(i64::MAX)], 1)]);
    }

    #[test]
    fn grouped_count_balanced_duplicate_delta_at_max_weight() {
        let catalog = catalog(false);
        let engine = engine(
            "SELECT g, COUNT(*) AS n FROM measurements GROUP BY g",
            &catalog,
        );
        let state = advance(
            &engine,
            &engine.initial_state().unwrap(),
            1,
            input_i64(&catalog, 0, &[(Some(1), Some(0), i64::MAX)]),
        );
        assert_output(&engine, &state, vec![(vec![i(1), i(i64::MAX)], 1)]);
        let state = advance(
            &engine,
            &state,
            2,
            input_i64(
                &catalog,
                1,
                &[(Some(1), Some(0), 1), (Some(1), Some(0), -1)],
            ),
        );
        assert_output(&engine, &state, vec![(vec![i(1), i(i64::MAX)], 1)]);
    }

    #[test]
    fn same_source_union_fanout_feeds_mixed_aggregates() {
        let catalog = catalog(false);
        let engine = engine("SELECT COUNT(v) AS c, SUM(v) AS s, MIN(v) AS lo, MAX(v) AS hi, AVG(v) AS mean FROM (SELECT v FROM measurements UNION ALL SELECT v FROM measurements) u", &catalog);
        let state = engine.initial_state().unwrap();
        let state = advance(
            &engine,
            &state,
            1,
            input_i64(
                &catalog,
                0,
                &[
                    (Some(1), Some(3), 1),
                    (Some(2), Some(7), 1),
                    (None, None, 1),
                ],
            ),
        );
        assert_output(
            &engine,
            &state,
            vec![(vec![i(4), i(20), i(3), i(7), f(5.0)], 1)],
        );
        let state = advance(
            &engine,
            &state,
            2,
            input_i64(&catalog, 3, &[(Some(1), Some(3), -1)]),
        );
        assert_output(
            &engine,
            &state,
            vec![(vec![i(2), i(14), i(7), i(7), f(7.0)], 1)],
        );
    }

    #[test]
    fn corrupted_group_rows_and_extrema_are_rejected() {
        let catalog = catalog(false);
        let engine = engine("SELECT g, COUNT(*) AS n, SUM(v) AS s, MIN(v) AS lo, MAX(v) AS hi FROM measurements GROUP BY g", &catalog);
        let state = advance(
            &engine,
            &engine.initial_state().unwrap(),
            1,
            input_i64(&catalog, 0, &[(Some(1), Some(2), 1), (Some(1), Some(4), 1)]),
        );
        let payload = engine.encode_state(&state).unwrap();
        for corrupt_extrema in [false, true] {
            let mut body: StoredState = velorix_core::arrow_state::from_state(&payload).unwrap();
            let (node_id, encoded) = body.groups_ipc.iter_mut().next().unwrap();
            let plan = engine.schedule.checkpoint_group_plan(node_id).unwrap();
            let input_schema = plan.input_schema;
            let mut gs = decode_group_state_v2(encoded, &plan, usize::MAX).unwrap();
            let group = gs
                .values_mut()
                .find(|group| !group.rows.is_empty())
                .unwrap();
            if corrupt_extrema {
                *group
                    .extrema
                    .iter_mut()
                    .find_map(|values| values.values_mut().next())
                    .unwrap() += 1;
            } else {
                group.rows.values_mut().next().unwrap().count += 1;
            }
            *encoded = encode_group_state_v2(gs.iter(), input_schema).unwrap();
            let corrupt = engine.limits.checkpoint_arrow(&body).unwrap();
            let err = engine
                .restore_state(&corrupt)
                .err()
                .expect("corrupt extrema/row count must fail restore");
            assert!(
                matches!(
                    err,
                    velorix_core::standing_program::StandingProgramRuntimeError::ExternalRuntime { ref reason }
                        if reason.contains("checkpoint source, aggregate, or output mismatch")
                ),
                "unexpected: {err}"
            );
        }
    }

    #[test]
    fn snapshot_rejects_true_final_i64_sum_overflow() {
        let catalog = catalog(false);
        let engine = engine(
            "SELECT g, SUM(v) AS s FROM measurements GROUP BY g",
            &catalog,
        );
        let state = advance(
            &engine,
            &engine.initial_state().unwrap(),
            1,
            input_i64(
                &catalog,
                0,
                &[(Some(1), Some(i64::MAX), 1), (Some(1), Some(-1), 1)],
            ),
        );
        let mut body: StoredState =
            velorix_core::arrow_state::from_state(&engine.encode_state(&state).unwrap()).unwrap();
        let (node_id, encoded) = body.groups_ipc.iter_mut().next().unwrap();
        let plan = engine.schedule.checkpoint_group_plan(node_id).unwrap();
        let input_schema = plan.input_schema;
        let mut gs = decode_group_state_v2(encoded, &plan, usize::MAX).unwrap();
        let mut patched = false;
        for group in gs.values_mut() {
            for row in group.rows.values_mut() {
                if matches!(&row.cells[1], StoredCell::Signed(-1)) {
                    row.cells[1] = StoredCell::Signed(1);
                    patched = true;
                }
            }
        }
        assert!(patched);
        *encoded = encode_group_state_v2(gs.iter(), input_schema).unwrap();
        let corrupt = engine.limits.checkpoint_arrow(&body).unwrap();
        let error = match engine.restore_state(&corrupt) {
            Ok(_) => panic!("final SUM beyond i64 must fail"),
            Err(error) => error,
        };
        assert!(error.to_string().contains("sum overflow"));
        assert_eq!(state.logical_epoch(), 1);
        assert_output(&engine, &state, vec![(vec![i(1), i(i64::MAX - 1)], 1)]);
    }

    #[test]
    fn null_only_weighted_cardinality_above_i64_restores_and_retracts() {
        let catalog = catalog(false);
        let engine = engine("SELECT COUNT(v) AS c, SUM(v) AS s, MIN(v) AS lo, MAX(v) AS hi, AVG(v) AS mean FROM measurements", &catalog);
        let first = input_i64(
            &catalog,
            0,
            &[(Some(1), None, i64::MAX), (Some(2), None, 1)],
        );
        let state = advance(&engine, &engine.initial_state().unwrap(), 1, first.clone());
        let expected = || {
            vec![(
                vec![i(0), Cell::Null, Cell::Null, Cell::Null, Cell::Null],
                1,
            )]
        };
        assert_output(&engine, &state, expected());
        let state = engine
            .restore_state(&engine.encode_state(&state).unwrap())
            .unwrap();
        assert!(matches!(
            engine
                .prepare_epoch(
                    &state,
                    1,
                    &EpochIdempotencyKey::new("epoch-1").unwrap(),
                    &[first]
                )
                .unwrap(),
            PreparedEpoch::Replay
        ));
        let state = advance(
            &engine,
            &state,
            2,
            input_i64(&catalog, 2, &[(Some(1), None, -i64::MAX)]),
        );
        assert_output(&engine, &state, expected());
        let state = engine
            .restore_state(&engine.encode_state(&state).unwrap())
            .unwrap();
        assert_output(&engine, &state, expected());
    }

    #[test]
    fn null_max_plus_one_nonnull_preserves_requested_aggregates() {
        let catalog = catalog(false);
        let engine = engine("SELECT COUNT(v) AS c, SUM(v) AS s, MIN(v) AS lo, MAX(v) AS hi, AVG(v) AS mean FROM measurements", &catalog);
        let state = advance(
            &engine,
            &engine.initial_state().unwrap(),
            1,
            input_i64(
                &catalog,
                0,
                &[(Some(1), None, i64::MAX), (Some(2), Some(7), 1)],
            ),
        );
        let expected = || vec![(vec![i(1), i(7), i(7), i(7), f(7.0)], 1)];
        assert_output(&engine, &state, expected());
        let state = engine
            .restore_state(&engine.encode_state(&state).unwrap())
            .unwrap();
        let state = advance(
            &engine,
            &state,
            2,
            input_i64(&catalog, 2, &[(Some(1), None, -i64::MAX)]),
        );
        assert_output(&engine, &state, expected());
        let state = engine
            .restore_state(&engine.encode_state(&state).unwrap())
            .unwrap();
        assert_output(&engine, &state, expected());
    }

    #[test]
    fn wide_nonnull_and_extrema_multiplicity_do_not_imply_count_output() {
        let catalog = catalog(false);
        let engine = engine(
            "SELECT SUM(v) AS s, MIN(v) AS lo, MAX(v) AS hi, AVG(v) AS mean FROM measurements",
            &catalog,
        );
        let state = advance(
            &engine,
            &engine.initial_state().unwrap(),
            1,
            input_i64(
                &catalog,
                0,
                &[(Some(1), Some(0), i64::MAX), (Some(2), Some(0), 1)],
            ),
        );
        let expected = || vec![(vec![i(0), i(0), i(0), f(0.0)], 1)];
        assert_output(&engine, &state, expected());
        let state = engine
            .restore_state(&engine.encode_state(&state).unwrap())
            .unwrap();
        assert_output(&engine, &state, expected());
        let state = advance(
            &engine,
            &state,
            2,
            input_i64(&catalog, 2, &[(Some(1), Some(0), -i64::MAX)]),
        );
        assert_output(&engine, &state, expected());
    }

    #[test]
    fn requested_count_and_sum_overflow_reject_without_changing_checkpoint() {
        let catalog = catalog(false);
        let cases = [
            (
                "SELECT COUNT(*) AS c FROM measurements",
                vec![(Some(1), None, i64::MAX), (Some(2), None, 1)],
                "count overflow",
            ),
            (
                "SELECT COUNT(v) AS c FROM measurements",
                vec![(Some(1), Some(7), i64::MAX), (Some(2), Some(7), 1)],
                "count overflow",
            ),
            (
                "SELECT SUM(v) AS s FROM measurements",
                vec![(Some(1), Some(i64::MAX), 1), (Some(2), Some(1), 1)],
                "sum overflow",
            ),
        ];
        for (sql, rows, expected_error) in cases {
            let engine = engine(sql, &catalog);
            let state = engine.initial_state().unwrap();
            let before = engine.encode_state(&state).unwrap();
            let error = match engine.prepare_epoch(
                &state,
                1,
                &EpochIdempotencyKey::new("overflow").unwrap(),
                &[input_i64(&catalog, 0, &rows)],
            ) {
                Ok(_) => panic!("requested overflowing output must fail"),
                Err(error) => error,
            };
            assert!(
                error.to_string().contains(expected_error),
                "unexpected error: {error}"
            );
            assert_eq!(state.logical_epoch(), 0);
            assert!(state.input_frontiers().is_empty());
            assert_eq!(engine.encode_state(&state).unwrap(), before);
            let expected = if sql.starts_with("SELECT SUM") {
                Cell::Null
            } else {
                i(0)
            };
            assert_output(&engine, &state, vec![(vec![expected], 1)]);
        }
    }

    #[test]
    fn date_trunc_preserves_values_timestamp_seconds_through_restore() {
        let sql = "SELECT date_trunc('second', to_timestamp_seconds(ts)) \
                   FROM (VALUES (10000000000)) AS timestamps(ts)";
        let output = RelationSchema {
            relation_id: "timestamp-output".into(),
            relation_name: "timestamp_output".into(),
            relation_version: "v1".into(),
            schema_fingerprint: "timestamp-output-schema".into(),
            columns: infer_generic_dag_output_columns(sql, &[]).unwrap(),
            primary_key: vec![],
        };
        let plan = lower_native_dag_to_logical_plan(sql, &[], &output).unwrap();
        let engine = ArrowDag::from_attested_logical_plan(
            &plan,
            &[],
            &output,
            super::super::RuntimeResourceLimits::default(),
        )
        .unwrap();
        let initial = engine.initial_state().unwrap();
        let key = EpochIdempotencyKey::new("timestamp").unwrap();
        let PreparedEpoch::Candidate(candidate) =
            engine.prepare_epoch(&initial, 1, &key, &[]).unwrap()
        else {
            panic!("first input must commit");
        };
        let (state, _) = candidate.into_parts();
        let restored = engine
            .restore_state(&engine.encode_state(&state).unwrap())
            .unwrap();
        for state in [&state, &restored] {
            let batches = engine.output_bag(state).unwrap();
            assert_eq!(batches.len(), 1);
            let values = batches[0].rows.column(0);
            assert_eq!(
                values.data_type(),
                &DataType::Timestamp(TimeUnit::Second, None)
            );
            assert_eq!(
                arrow::util::display::array_value_to_string(values.as_ref(), 0).unwrap(),
                "2286-11-20T17:46:40"
            );
        }
    }

    #[test]
    fn unsupported_float_sum_fails_closed_after_core_attestation() {
        let catalog = catalog(true);
        let sql = "SELECT SUM(v) AS s FROM measurements";
        let catalogs = std::slice::from_ref(&catalog);
        let columns = infer_generic_dag_output_columns(sql, catalogs).unwrap();
        let output = RelationSchema {
            relation_id: "aggregate-output".into(),
            relation_name: "aggregate_output".into(),
            relation_version: "v1".into(),
            schema_fingerprint: "aggregate-output-schema".into(),
            columns,
            primary_key: vec![],
        };
        let plan = lower_native_dag_to_logical_plan(sql, catalogs, &output).unwrap();
        ArrowDag::from_attested_logical_plan(
            &plan,
            catalogs,
            &output,
            super::super::RuntimeResourceLimits::default(),
        )
        .expect("Float64 SUM is supported via deterministic sorted accumulation");
    }

    #[test]
    fn nested_sum_restore_finalizes_each_producer_before_consumers() {
        let catalog = catalog(false);
        let sql = "SELECT SUM(s) AS total FROM (SELECT g, SUM(v) AS s FROM measurements GROUP BY g) t WHERE s != 0";
        let engine = engine(sql, &catalog);
        let state = advance(
            &engine,
            &engine.initial_state().unwrap(),
            1,
            input_i64(
                &catalog,
                0,
                &[
                    (Some(1), Some(i64::MAX), 1),
                    (Some(1), Some(1), 1),
                    (Some(1), Some(-1), 1),
                    (Some(2), Some(1), 1),
                    (Some(3), Some(-1), 1),
                ],
            ),
        );
        assert_output(&engine, &state, vec![(vec![i(i64::MAX)], 1)]);
        let restored = engine
            .restore_state(&engine.encode_state(&state).unwrap())
            .unwrap();
        assert_output(&engine, &restored, vec![(vec![i(i64::MAX)], 1)]);
    }

    #[test]
    fn restore_shared_source_union_delivers_both_ports() {
        let catalog = catalog(false);
        let sql = "SELECT SUM(v) AS s FROM (SELECT v FROM measurements UNION ALL SELECT v FROM measurements) u";
        let engine = engine(sql, &catalog);
        let state = advance(
            &engine,
            &engine.initial_state().unwrap(),
            1,
            input_i64(&catalog, 0, &[(Some(1), Some(3), 1), (Some(2), Some(7), 1)]),
        );
        assert_output(&engine, &state, vec![(vec![i(20)], 1)]);
        let restored = engine
            .restore_state(&engine.encode_state(&state).unwrap())
            .unwrap();
        assert_output(&engine, &restored, vec![(vec![i(20)], 1)]);
    }

    #[test]
    fn restore_many_groups_uses_step_budget_not_history_budget() {
        let catalog = catalog(false);
        let mut engine = engine(
            "SELECT g, SUM(v) AS s FROM measurements GROUP BY g",
            &catalog,
        );
        engine.limits.max_expansion_rows = 32;
        let mut state = engine.initial_state().unwrap();
        for epoch in 1_u64..=12 {
            state = advance(
                &engine,
                &state,
                epoch,
                input_i64(&catalog, epoch - 1, &[(Some(epoch as i64), Some(1), 1)]),
            );
        }
        let restored = engine
            .restore_state(&engine.encode_state(&state).unwrap())
            .unwrap();
        assert_output(
            &engine,
            &restored,
            (1..=12).map(|g| (vec![i(g), i(1)], 1)).collect(),
        );
    }

    #[test]
    fn nested_empty_global_aggregate_has_one_final_row() {
        let catalog = catalog(false);
        let engine = engine(
            "SELECT SUM(c) AS total FROM (SELECT COUNT(v) AS c FROM measurements) t",
            &catalog,
        );
        let state = engine.initial_state().unwrap();
        assert_output(&engine, &state, vec![(vec![i(0)], 1)]);
        let restored = engine
            .restore_state(&engine.encode_state(&state).unwrap())
            .unwrap();
        assert_output(&engine, &restored, vec![(vec![i(0)], 1)]);
    }

    #[test]
    fn restore_replay_invalid_retraction_and_sum_overflow_are_atomic() {
        let catalog = catalog(false);
        let engine = engine("SELECT SUM(v) AS s FROM measurements", &catalog);
        let first = input_i64(&catalog, 0, &[(None, Some(i64::MAX), 1)]);
        let state = advance(&engine, &engine.initial_state().unwrap(), 1, first.clone());
        let restored = engine
            .restore_state(&engine.encode_state(&state).unwrap())
            .unwrap();
        assert!(matches!(
            engine
                .prepare_epoch(
                    &restored,
                    1,
                    &EpochIdempotencyKey::new("epoch-1").unwrap(),
                    &[first]
                )
                .unwrap(),
            PreparedEpoch::Replay
        ));
        assert!(engine
            .prepare_epoch(
                &restored,
                2,
                &EpochIdempotencyKey::new("bad-retract").unwrap(),
                &[input_i64(&catalog, 1, &[(None, Some(123), -1)])]
            )
            .is_err());
        assert!(engine
            .prepare_epoch(
                &restored,
                2,
                &EpochIdempotencyKey::new("overflow").unwrap(),
                &[input_i64(&catalog, 1, &[(None, Some(1), 1)])]
            )
            .is_err());
        assert_eq!(restored.logical_epoch(), 1);
        assert_eq!(restored.input_frontiers()[0].committed_offset_exclusive, 1);
        assert_output(&engine, &restored, vec![(vec![i(i64::MAX)], 1)]);
        let state = advance(
            &engine,
            &restored,
            2,
            input_i64(&catalog, 1, &[(None, Some(-1), 1)]),
        );
        assert_output(&engine, &state, vec![(vec![i(i64::MAX - 1)], 1)]);
        let state = engine
            .restore_state(&engine.encode_state(&state).unwrap())
            .unwrap();
        assert_output(&engine, &state, vec![(vec![i(i64::MAX - 1)], 1)]);
    }
}

struct GroupPlan<'a> {
    input_schema: &'a SchemaRef,
    output_schema: &'a SchemaRef,
    group_ordinals: &'a [usize],
    aggregates: &'a [velorix_core::view_plan::generic_dag::GenericDagAggregateV1],
    outputs: &'a [velorix_core::view_plan::generic_dag::GenericDagAggregateOutputV1],
    bindings: &'a [(String, usize)],
    allow_algebraic: bool,
    window_key_pos: Option<usize>,
}

struct GroupBudget<'a> {
    total_rows: &'a mut usize,
    remaining_bytes: &'a mut usize,
    limits: super::RuntimeResourceLimits,
    snapshot: bool,
}

fn reserve_median_slot(
    values: &mut Vec<(u64, i128)>,
    requested_capacity: &mut usize,
    requested_bytes: &mut usize,
    limit: usize,
    remaining_bytes: &mut usize,
) -> Result<(), String> {
    if values.len() < *requested_capacity {
        return Ok(());
    }
    let next = if *requested_capacity == 0 {
        4
    } else {
        requested_capacity
            .checked_mul(2)
            .ok_or("MEDIAN work byte limit")?
    };
    let delta = (next - *requested_capacity)
        .checked_mul(std::mem::size_of::<(u64, i128)>())
        .ok_or("MEDIAN work byte limit")?;
    requested_bytes
        .checked_add(delta)
        .filter(|bytes| *bytes <= limit)
        .ok_or("MEDIAN work byte limit")?;
    remaining_bytes
        .checked_sub(delta)
        .ok_or("DAG work byte limit")?;
    values
        .try_reserve_exact(next - values.len())
        .map_err(|error| format!("MEDIAN allocation failed: {error}"))?;
    let actual_capacity = values.capacity();
    let actual_delta = actual_capacity
        .checked_sub(*requested_capacity)
        .and_then(|slots| slots.checked_mul(std::mem::size_of::<(u64, i128)>()))
        .ok_or("MEDIAN work byte limit")?;
    let actual_bytes = requested_bytes
        .checked_add(actual_delta)
        .filter(|bytes| *bytes <= limit)
        .ok_or("MEDIAN work byte limit")?;
    let remaining = remaining_bytes
        .checked_sub(actual_delta)
        .ok_or("DAG work byte limit")?;
    *requested_capacity = actual_capacity;
    *requested_bytes = actual_bytes;
    *remaining_bytes = remaining;
    Ok(())
}

fn float_median(
    values: &mut [(u64, i128)],
    count: i128,
    ty: RuntimeScalarTypeV1,
) -> Result<RuntimeScalarValue, String> {
    if count == 0 {
        return Ok(RuntimeScalarValue::Null(ty));
    }
    values.sort_unstable_by(|a, b| match ty {
        RuntimeScalarTypeV1::Float32 => {
            f32::from_bits(a.0 as u32).total_cmp(&f32::from_bits(b.0 as u32))
        }
        RuntimeScalarTypeV1::Float64 => f64::from_bits(a.0).total_cmp(&f64::from_bits(b.0)),
        _ => unreachable!("validated MEDIAN type"),
    });
    let left_rank = (count - 1) / 2;
    let right_rank = count / 2;
    let mut seen = 0_i128;
    let mut left = None;
    let mut right = None;
    for &(bits, weight) in values.iter() {
        seen = seen.checked_add(weight).ok_or("MEDIAN count overflow")?;
        if left.is_none() && seen > left_rank {
            left = Some(bits);
        }
        if seen > right_rank {
            right = Some(bits);
            break;
        }
    }
    let left = left.ok_or("invalid MEDIAN state")?;
    let right = right.ok_or("invalid MEDIAN state")?;
    match ty {
        RuntimeScalarTypeV1::Float32 => {
            let value = if count % 2 == 1 {
                f32::from_bits(right as u32)
            } else {
                (f32::from_bits(left as u32) + f32::from_bits(right as u32)) / 2.0
            };
            if value.is_infinite() {
                return Err("non-finite MEDIAN result".into());
            }
            Ok(RuntimeScalarValue::Float32(value))
        }
        RuntimeScalarTypeV1::Float64 => {
            let value = if count % 2 == 1 {
                f64::from_bits(right)
            } else {
                (f64::from_bits(left) + f64::from_bits(right)) / 2.0
            };
            if value.is_infinite() {
                return Err("non-finite MEDIAN result".into());
            }
            Ok(RuntimeScalarValue::Float64(value))
        }
        _ => Err("invalid MEDIAN type".into()),
    }
}

fn integer_group_row(
    bag: &RowBag,
    plan: &GroupPlan<'_>,
    budget: &mut GroupBudget<'_>,
) -> Result<(RecordBatch, Vec<BTreeMap<i64, i128>>), String> {
    use velorix_core::view_plan::generic_dag::{
        GenericDagAggregateOutputV1 as O, GenericDagAggregateV1 as A,
    };
    let GroupPlan {
        input_schema,
        output_schema,
        group_ordinals,
        aggregates,
        outputs,
        bindings,
        allow_algebraic: _,
        window_key_pos: _,
    } = *plan;
    let total_rows = &mut *budget.total_rows;
    let remaining_bytes = &mut *budget.remaining_bytes;
    let limits = budget.limits;
    let mut total = 0_i128;
    let mut nonnull = vec![0_i128; aggregates.len()];
    let mut sums = vec![0_i128; aggregates.len()];
    let mut float_vals = vec![Vec::<(f64, i128)>::new(); aggregates.len()];
    let mut mins = vec![None::<i64>; aggregates.len()];
    let mut maxs = vec![None::<i64>; aggregates.len()];
    let mut generic_mins = vec![None::<RuntimeScalarValue>; aggregates.len()];
    let mut generic_maxs = vec![None::<RuntimeScalarValue>; aggregates.len()];
    let mut extrema = vec![BTreeMap::<i64, i128>::new(); aggregates.len()];
    let indexed_dates = date_extrema_only(plan);
    let mut medians = vec![Vec::<(u64, i128)>::new(); aggregates.len()];
    let mut median_bytes = 0_usize;
    let mut median_capacities = vec![0_usize; aggregates.len()];
    let mut bool_ands = vec![None::<bool>; aggregates.len()];
    let mut bool_ors = vec![None::<bool>; aggregates.len()];
    let mut bit_ands = vec![None::<i128>; aggregates.len()];
    let mut bit_ors = vec![None::<i128>; aggregates.len()];
    let mut bit_xors = vec![0_i128; aggregates.len()];
    let mut string_aggs = vec![Vec::<(String, i128)>::new(); aggregates.len()];
    let mut any_vals = vec![None::<RuntimeScalarValue>; aggregates.len()];
    let mut distinct_seen: Vec<std::collections::HashSet<Vec<u8>>> =
        vec![std::collections::HashSet::new(); aggregates.len()];
    let programs = compile_group_agg_programs(aggregates)?;
    let encode_distinct_scalar = |v: &RuntimeScalarValue| -> Vec<u8> {
        let mut out = Vec::with_capacity(17);
        append_cell_key(&mut out, &store_cell(v.clone()), true);
        out
    };
    let mut keys = Vec::new();
    for row in bag.values() {
        if budget.snapshot {
            *total_rows = 0;
            *remaining_bytes = limits
                .max_expansion_bytes
                .checked_sub(median_bytes)
                .ok_or("DAG work byte limit")?;
        }
        let scan_bytes = row.cells.iter().try_fold(8usize, |n, cell| {
            n.checked_add(match cell {
                StoredCell::Text(v) => v.len(),
                _ => 16,
            })
            .ok_or("group work overflow")
        })?;
        reserve_work(1, scan_bytes, total_rows, remaining_bytes, limits)?;
        let batch = row_batch(row, input_schema)?;
        if keys.is_empty() && !group_ordinals.is_empty() {
            keys = group_ordinals
                .iter()
                .map(|column| arrow_scalar(batch.column(*column).as_ref(), 0))
                .collect::<Result<Vec<_>, _>>()?;
        }
        total = total
            .checked_add(i128::from(row.count))
            .ok_or("group count overflow")?;
        for (index, aggregate) in aggregates.iter().enumerate() {
            if let Some(program) = &programs[index] {
                let value = program
                    .evaluate_with_string_budget(
                        &|id| arrow_scalar(bound_column(&batch, bindings, id)?, 0).ok(),
                        &|id| column_string_size(bound_column(&batch, bindings, id)?, 0),
                        remaining_bytes,
                    )
                    .map_err(|e| e.to_string())?;
                if matches!(value, RuntimeScalarValue::Null(_)) {
                    continue;
                }
                // DISTINCT cannot change a date extremum. Its index must retain every
                // row weight, including ties from different rows, for later retractions.
                let eff_w = if !indexed_dates && aggregate.is_distinct() {
                    if !distinct_seen[index].insert(encode_distinct_scalar(&value)) {
                        continue;
                    }
                    1_i128
                } else {
                    i128::from(row.count)
                };
                nonnull[index] = nonnull[index].checked_add(eff_w).ok_or("count overflow")?;
                if matches!(aggregate, A::Median { .. } | A::PercentileCont { .. }) {
                    let bits = if matches!(aggregate, A::PercentileCont { .. }) {
                        super::exact_percentile::value_bits(value)?
                    } else {
                        match value {
                            RuntimeScalarValue::Float32(v) if !v.is_infinite() => {
                                u64::from(v.to_bits())
                            }
                            RuntimeScalarValue::Float64(v) if !v.is_infinite() => v.to_bits(),
                            RuntimeScalarValue::Float32(_) | RuntimeScalarValue::Float64(_) => {
                                return Err("non-finite MEDIAN input".into())
                            }
                            _ => return Err("invalid MEDIAN input type".into()),
                        }
                    };
                    reserve_median_slot(
                        &mut medians[index],
                        &mut median_capacities[index],
                        &mut median_bytes,
                        limits.max_expansion_bytes,
                        remaining_bytes,
                    )?;
                    medians[index].push((bits, i128::from(row.count)));
                    continue;
                }
                if matches!(aggregate, A::BoolAnd { .. } | A::BoolOr { .. }) {
                    let RuntimeScalarValue::Boolean(b) = value else {
                        return Err("BOOL_AND/BOOL_OR require Boolean input".into());
                    };
                    if matches!(aggregate, A::BoolAnd { .. }) {
                        bool_ands[index] = Some(bool_ands[index].map_or(b, |old| old && b));
                    } else {
                        bool_ors[index] = Some(bool_ors[index].map_or(b, |old| old || b));
                    }
                    continue;
                }
                if matches!(
                    aggregate,
                    A::BitAnd { .. } | A::BitOr { .. } | A::BitXor { .. }
                ) {
                    let bits: i128 = match value {
                        RuntimeScalarValue::Int8(v) => i128::from(v),
                        RuntimeScalarValue::Int16(v) => i128::from(v),
                        RuntimeScalarValue::Int32(v) => i128::from(v),
                        RuntimeScalarValue::Int64(v) => i128::from(v),
                        RuntimeScalarValue::UInt8(v) => i128::from(v),
                        RuntimeScalarValue::UInt16(v) => i128::from(v),
                        RuntimeScalarValue::UInt32(v) => i128::from(v),
                        RuntimeScalarValue::UInt64(v) => i128::from(v),
                        _ => return Err("BIT_AND/BIT_OR/BIT_XOR require integer input".into()),
                    };
                    match aggregate {
                        A::BitAnd { .. } => {
                            bit_ands[index] = Some(bit_ands[index].map_or(bits, |old| old & bits));
                        }
                        A::BitOr { .. } => {
                            bit_ors[index] = Some(bit_ors[index].map_or(bits, |old| old | bits));
                        }
                        A::BitXor { .. } => {
                            if (eff_w & 1) == 1 {
                                bit_xors[index] ^= bits;
                            }
                        }
                        _ => unreachable!(),
                    }
                    continue;
                }
                if matches!(
                    aggregate,
                    A::VarPop { .. }
                        | A::VarSamp { .. }
                        | A::StddevPop { .. }
                        | A::StddevSamp { .. }
                ) {
                    let f: f64 = match value {
                        RuntimeScalarValue::Int8(v) => f64::from(v),
                        RuntimeScalarValue::Int16(v) => f64::from(v),
                        RuntimeScalarValue::Int32(v) => f64::from(v),
                        RuntimeScalarValue::Int64(v) => v as f64,
                        RuntimeScalarValue::UInt8(v) => f64::from(v),
                        RuntimeScalarValue::UInt16(v) => f64::from(v),
                        RuntimeScalarValue::UInt32(v) => f64::from(v),
                        RuntimeScalarValue::UInt64(v) => v as f64,
                        RuntimeScalarValue::Float32(v) => f64::from(v),
                        RuntimeScalarValue::Float64(v) => v,
                        RuntimeScalarValue::Decimal128 { unscaled, scale } => {
                            (unscaled as f64) / 10_f64.powi(i32::from(scale))
                        }
                        _ => return Err("statistical aggregate requires numeric input".into()),
                    };
                    float_vals[index].push((f, eff_w));
                    continue;
                }
                if matches!(aggregate, A::StringAgg { .. }) {
                    let RuntimeScalarValue::Utf8(s) = value else {
                        return Err("STRING_AGG requires Utf8 input".into());
                    };
                    reserve_work(
                        0,
                        s.len().saturating_add(16),
                        total_rows,
                        remaining_bytes,
                        limits,
                    )?;
                    string_aggs[index].push((s, eff_w));
                    continue;
                }
                if matches!(aggregate, A::AnyValue { .. }) {
                    let mut dummy_max = None;
                    update_generic_extrema(&mut any_vals[index], &mut dummy_max, &value)?;
                    continue;
                }
                if !matches!(aggregate, A::Count { .. }) {
                    match value {
                        RuntimeScalarValue::Int64(v) => {
                            if matches!(aggregate, A::Sum { .. } | A::Avg { .. }) {
                                sums[index] = sums[index]
                                    .checked_add(
                                        i128::from(v).checked_mul(eff_w).ok_or("sum overflow")?,
                                    )
                                    .ok_or("sum overflow")?;
                            }
                            mins[index] = Some(mins[index].map_or(v, |old| old.min(v)));
                            maxs[index] = Some(maxs[index].map_or(v, |old| old.max(v)));
                            if matches!(aggregate, A::Min { .. } | A::Max { .. }) {
                                let count = extrema[index].entry(v).or_default();
                                *count = count
                                    .checked_add(i128::from(row.count))
                                    .ok_or("extrema multiplicity overflow")?;
                            }
                        }
                        RuntimeScalarValue::Int8(v) => {
                            let w = i128::from(v);
                            if matches!(aggregate, A::Sum { .. } | A::Avg { .. }) {
                                sums[index] = sums[index]
                                    .checked_add(w.checked_mul(eff_w).ok_or("sum overflow")?)
                                    .ok_or("sum overflow")?;
                            }
                            update_generic_extrema(
                                &mut generic_mins[index],
                                &mut generic_maxs[index],
                                &value,
                            )?;
                        }
                        RuntimeScalarValue::Int16(v) => {
                            let w = i128::from(v);
                            if matches!(aggregate, A::Sum { .. } | A::Avg { .. }) {
                                sums[index] = sums[index]
                                    .checked_add(w.checked_mul(eff_w).ok_or("sum overflow")?)
                                    .ok_or("sum overflow")?;
                            }
                            update_generic_extrema(
                                &mut generic_mins[index],
                                &mut generic_maxs[index],
                                &value,
                            )?;
                        }
                        RuntimeScalarValue::Int32(v) => {
                            let w = i128::from(v);
                            if matches!(aggregate, A::Sum { .. } | A::Avg { .. }) {
                                sums[index] = sums[index]
                                    .checked_add(w.checked_mul(eff_w).ok_or("sum overflow")?)
                                    .ok_or("sum overflow")?;
                            }
                            update_generic_extrema(
                                &mut generic_mins[index],
                                &mut generic_maxs[index],
                                &value,
                            )?;
                        }
                        RuntimeScalarValue::UInt8(v) => {
                            let w = i128::from(v);
                            if matches!(aggregate, A::Sum { .. } | A::Avg { .. }) {
                                sums[index] = sums[index]
                                    .checked_add(w.checked_mul(eff_w).ok_or("sum overflow")?)
                                    .ok_or("sum overflow")?;
                            }
                            update_generic_extrema(
                                &mut generic_mins[index],
                                &mut generic_maxs[index],
                                &value,
                            )?;
                        }
                        RuntimeScalarValue::UInt16(v) => {
                            let w = i128::from(v);
                            if matches!(aggregate, A::Sum { .. } | A::Avg { .. }) {
                                sums[index] = sums[index]
                                    .checked_add(w.checked_mul(eff_w).ok_or("sum overflow")?)
                                    .ok_or("sum overflow")?;
                            }
                            update_generic_extrema(
                                &mut generic_mins[index],
                                &mut generic_maxs[index],
                                &value,
                            )?;
                        }
                        RuntimeScalarValue::UInt32(v) => {
                            let w = i128::from(v);
                            if matches!(aggregate, A::Sum { .. } | A::Avg { .. }) {
                                sums[index] = sums[index]
                                    .checked_add(w.checked_mul(eff_w).ok_or("sum overflow")?)
                                    .ok_or("sum overflow")?;
                            }
                            update_generic_extrema(
                                &mut generic_mins[index],
                                &mut generic_maxs[index],
                                &value,
                            )?;
                        }
                        RuntimeScalarValue::UInt64(v) => {
                            let w = i128::from(v);
                            if matches!(aggregate, A::Sum { .. } | A::Avg { .. }) {
                                sums[index] = sums[index]
                                    .checked_add(w.checked_mul(eff_w).ok_or("sum overflow")?)
                                    .ok_or("sum overflow")?;
                            }
                            update_generic_extrema(
                                &mut generic_mins[index],
                                &mut generic_maxs[index],
                                &value,
                            )?;
                        }
                        RuntimeScalarValue::Decimal128 { unscaled, .. } => {
                            if matches!(aggregate, A::Sum { .. } | A::Avg { .. }) {
                                sums[index] = sums[index]
                                    .checked_add(
                                        unscaled
                                            .checked_mul(eff_w)
                                            .ok_or("decimal sum overflow")?,
                                    )
                                    .ok_or("decimal sum overflow")?;
                            }
                            update_generic_extrema(
                                &mut generic_mins[index],
                                &mut generic_maxs[index],
                                &value,
                            )?;
                        }
                        RuntimeScalarValue::Float32(v) => {
                            if matches!(aggregate, A::Sum { .. } | A::Avg { .. }) {
                                float_vals[index].push((f64::from(v), eff_w));
                            }
                            update_generic_extrema(
                                &mut generic_mins[index],
                                &mut generic_maxs[index],
                                &value,
                            )?;
                        }
                        RuntimeScalarValue::Float64(v) => {
                            if matches!(aggregate, A::Sum { .. } | A::Avg { .. }) {
                                float_vals[index].push((v, eff_w));
                            }
                            update_generic_extrema(
                                &mut generic_mins[index],
                                &mut generic_maxs[index],
                                &value,
                            )?;
                        }
                        other if matches!(aggregate, A::Min { .. } | A::Max { .. }) => {
                            // Restore independently checks the index against exact row weights.
                            if indexed_dates && canonical_extrema_index(aggregates, index) == index
                            {
                                update_signed_extrema(
                                    &mut extrema[index],
                                    other.clone(),
                                    i128::from(row.count),
                                )?;
                            }
                            update_generic_extrema(
                                &mut generic_mins[index],
                                &mut generic_maxs[index],
                                &other,
                            )?;
                        }
                        _ => return Err("unsupported aggregate input type".into()),
                    }
                }
            }
        }
    }
    let mut values = Vec::new();
    for output in outputs {
        let out_field_dt = output_schema.field(values.len()).data_type().clone();
        values.push(match output {
            // Project the group's zero, not the sign of an arbitrary source row.
            // Keep the source bag bit-exact for retractions and aggregate inputs.
            O::Group { index } => match keys.get(*index).ok_or("invalid group output")? {
                RuntimeScalarValue::Float32(0.0) => RuntimeScalarValue::Float32(0.0),
                RuntimeScalarValue::Float64(0.0) => RuntimeScalarValue::Float64(0.0),
                other => other.clone(),
            },
            O::Aggregate { index } => {
                let aggregate = aggregates.get(*index).ok_or("invalid aggregate output")?;
                let count = nonnull[*index];
                match aggregate {
                    A::Count { input: None, .. } => RuntimeScalarValue::Int64(
                        i64::try_from(total).map_err(|_| "count overflow")?,
                    ),
                    A::Count { input: Some(_), .. } => RuntimeScalarValue::Int64(
                        i64::try_from(count).map_err(|_| "count overflow")?,
                    ),
                    A::Sum { input, .. } if count == 0 => {
                        let rt =
                            scalar_type(&out_field_dt).unwrap_or(input.program.root.result_type);
                        RuntimeScalarValue::Null(rt)
                    }
                    A::Sum { input, .. } => {
                        match scalar_type(&out_field_dt).unwrap_or(input.program.root.result_type) {
                            RuntimeScalarTypeV1::Int64 => RuntimeScalarValue::Int64(
                                i64::try_from(sums[*index]).map_err(|_| "sum overflow")?,
                            ),
                            RuntimeScalarTypeV1::UInt64 => RuntimeScalarValue::UInt64(
                                u64::try_from(sums[*index]).map_err(|_| "sum overflow")?,
                            ),
                            RuntimeScalarTypeV1::Decimal128 { scale, .. } => {
                                RuntimeScalarValue::Decimal128 {
                                    unscaled: sums[*index],
                                    scale,
                                }
                            }
                            RuntimeScalarTypeV1::Float64 => {
                                if matches!(
                                    input.program.root.result_type,
                                    RuntimeScalarTypeV1::Float32 | RuntimeScalarTypeV1::Float64
                                ) {
                                    float_vals[*index].sort_by(|a, b| a.0.total_cmp(&b.0));
                                    let total_f: f64 = float_vals[*index]
                                        .iter()
                                        .map(|&(v, c)| v * (c as f64))
                                        .sum();
                                    RuntimeScalarValue::Float64(total_f)
                                } else {
                                    RuntimeScalarValue::Float64(sums[*index] as f64)
                                }
                            }
                            RuntimeScalarTypeV1::Float32 => {
                                float_vals[*index].sort_by(|a, b| a.0.total_cmp(&b.0));
                                let total_f: f64 = float_vals[*index]
                                    .iter()
                                    .map(|&(v, c)| v * (c as f64))
                                    .sum();
                                RuntimeScalarValue::Float32(total_f as f32)
                            }
                            _ => RuntimeScalarValue::Int64(
                                i64::try_from(sums[*index]).map_err(|_| "sum overflow")?,
                            ),
                        }
                    }
                    A::Min { input, .. } => {
                        if input.program.root.result_type == RuntimeScalarTypeV1::Int64 {
                            mins[*index]
                                .map(RuntimeScalarValue::Int64)
                                .unwrap_or(RuntimeScalarValue::Null(RuntimeScalarTypeV1::Int64))
                        } else {
                            generic_mins[*index]
                                .clone()
                                .unwrap_or(RuntimeScalarValue::Null(input.program.root.result_type))
                        }
                    }
                    A::Max { input, .. } => {
                        if input.program.root.result_type == RuntimeScalarTypeV1::Int64 {
                            maxs[*index]
                                .map(RuntimeScalarValue::Int64)
                                .unwrap_or(RuntimeScalarValue::Null(RuntimeScalarTypeV1::Int64))
                        } else {
                            generic_maxs[*index]
                                .clone()
                                .unwrap_or(RuntimeScalarValue::Null(input.program.root.result_type))
                        }
                    }
                    A::Avg { .. } if count == 0 => RuntimeScalarValue::Null(
                        scalar_type(&out_field_dt).unwrap_or(RuntimeScalarTypeV1::Float64),
                    ),
                    A::Avg { input, .. } => {
                        if matches!(
                            input.program.root.result_type,
                            RuntimeScalarTypeV1::Float32 | RuntimeScalarTypeV1::Float64
                        ) {
                            float_vals[*index].sort_by(|a, b| a.0.total_cmp(&b.0));
                            let total_f: f64 = float_vals[*index]
                                .iter()
                                .map(|&(v, c)| v * (c as f64))
                                .sum();
                            RuntimeScalarValue::Float64(total_f / (count as f64))
                        } else if let RuntimeScalarTypeV1::Decimal128 { scale, .. } =
                            input.program.root.result_type
                        {
                            let out_rt =
                                scalar_type(&out_field_dt).unwrap_or(RuntimeScalarTypeV1::Float64);
                            if let RuntimeScalarTypeV1::Decimal128 {
                                scale: out_scale, ..
                            } = out_rt
                            {
                                use arrow::datatypes::i256;
                                let shift = i32::from(out_scale) - i32::from(scale);
                                let sum_256 = i256::from_i128(sums[*index]);
                                let scaled_256 = if shift >= 0 {
                                    sum_256
                                        .checked_mul(i256::from_i128(10_i128.pow(shift as u32)))
                                        .ok_or("decimal avg overflow")?
                                } else {
                                    sum_256
                                        .checked_div(i256::from_i128(10_i128.pow((-shift) as u32)))
                                        .ok_or("decimal avg overflow")?
                                };
                                let unscaled = scaled_256
                                    .checked_div(i256::from_i128(count))
                                    .and_then(|v| v.to_i128())
                                    .ok_or("decimal avg overflow")?;
                                RuntimeScalarValue::Decimal128 {
                                    unscaled,
                                    scale: out_scale,
                                }
                            } else {
                                let factor = 10_f64.powi(i32::from(scale));
                                RuntimeScalarValue::Float64(
                                    (sums[*index] as f64) / factor / (count as f64),
                                )
                            }
                        } else {
                            RuntimeScalarValue::Float64(
                                super::exact_integer_avg::exact_integer_avg(sums[*index], count),
                            )
                        }
                    }
                    A::Median { input } => {
                        float_median(&mut medians[*index], count, input.program.root.result_type)?
                    }
                    A::PercentileCont {
                        input,
                        percentile_bits,
                        descending,
                    } => {
                        reserve_work(
                            0,
                            super::exact_percentile::SCRATCH_BYTES,
                            total_rows,
                            remaining_bytes,
                            limits,
                        )?;
                        super::exact_percentile::percentile(
                            &mut medians[*index],
                            count,
                            input.program.root.result_type,
                            *percentile_bits,
                            *descending,
                        )?
                    }
                    A::BoolAnd { .. } => bool_ands[*index]
                        .map(RuntimeScalarValue::Boolean)
                        .unwrap_or(RuntimeScalarValue::Null(RuntimeScalarTypeV1::Boolean)),
                    A::BoolOr { .. } => bool_ors[*index]
                        .map(RuntimeScalarValue::Boolean)
                        .unwrap_or(RuntimeScalarValue::Null(RuntimeScalarTypeV1::Boolean)),
                    A::BitAnd { input, .. } | A::BitOr { input, .. } | A::BitXor { input, .. } => {
                        let out_rt =
                            scalar_type(&out_field_dt).unwrap_or(input.program.root.result_type);
                        if count == 0 {
                            RuntimeScalarValue::Null(out_rt)
                        } else {
                            let bits = match aggregate {
                                A::BitAnd { .. } => bit_ands[*index].unwrap_or(0),
                                A::BitOr { .. } => bit_ors[*index].unwrap_or(0),
                                A::BitXor { .. } => bit_xors[*index],
                                _ => unreachable!(),
                            };
                            match out_rt {
                                RuntimeScalarTypeV1::Int8 => RuntimeScalarValue::Int8(bits as i8),
                                RuntimeScalarTypeV1::Int16 => {
                                    RuntimeScalarValue::Int16(bits as i16)
                                }
                                RuntimeScalarTypeV1::Int32 => {
                                    RuntimeScalarValue::Int32(bits as i32)
                                }
                                RuntimeScalarTypeV1::Int64 => {
                                    RuntimeScalarValue::Int64(bits as i64)
                                }
                                RuntimeScalarTypeV1::UInt8 => RuntimeScalarValue::UInt8(bits as u8),
                                RuntimeScalarTypeV1::UInt16 => {
                                    RuntimeScalarValue::UInt16(bits as u16)
                                }
                                RuntimeScalarTypeV1::UInt32 => {
                                    RuntimeScalarValue::UInt32(bits as u32)
                                }
                                RuntimeScalarTypeV1::UInt64 => {
                                    RuntimeScalarValue::UInt64(bits as u64)
                                }
                                _ => return Err("unsupported BIT_* output type".into()),
                            }
                        }
                    }
                    A::VarPop { .. }
                    | A::VarSamp { .. }
                    | A::StddevPop { .. }
                    | A::StddevSamp { .. } => {
                        let is_samp = matches!(aggregate, A::VarSamp { .. } | A::StddevSamp { .. });
                        let is_stddev =
                            matches!(aggregate, A::StddevPop { .. } | A::StddevSamp { .. });
                        if count == 0 || (is_samp && count < 2) {
                            RuntimeScalarValue::Null(RuntimeScalarTypeV1::Float64)
                        } else {
                            float_vals[*index].sort_by(|a, b| a.0.total_cmp(&b.0));
                            let n_f = count as f64;
                            let mean: f64 = float_vals[*index]
                                .iter()
                                .map(|&(v, w)| v * (w as f64))
                                .sum::<f64>()
                                / n_f;
                            let sse: f64 = float_vals[*index]
                                .iter()
                                .map(|&(v, w)| {
                                    let d = v - mean;
                                    (w as f64) * d * d
                                })
                                .sum::<f64>()
                                .max(0.0);
                            let denom = if is_samp { n_f - 1.0 } else { n_f };
                            let var = sse / denom;
                            let res = if is_stddev { var.sqrt() } else { var };
                            RuntimeScalarValue::Float64(res)
                        }
                    }
                    A::StringAgg { delimiter, .. } => {
                        if count == 0 {
                            RuntimeScalarValue::Null(RuntimeScalarTypeV1::Utf8)
                        } else {
                            string_aggs[*index].sort_by(|a, b| a.0.cmp(&b.0));
                            let mut joined = String::new();
                            let mut first = true;
                            for (s, w) in &string_aggs[*index] {
                                for _ in 0..*w {
                                    let need = if first {
                                        s.len()
                                    } else {
                                        delimiter.len().saturating_add(s.len())
                                    };
                                    reserve_work(0, need, total_rows, remaining_bytes, limits)?;
                                    if !first {
                                        joined.push_str(delimiter);
                                    }
                                    joined.push_str(s);
                                    first = false;
                                }
                            }
                            RuntimeScalarValue::Utf8(joined)
                        }
                    }
                    A::AnyValue { input } => any_vals[*index]
                        .clone()
                        .unwrap_or(RuntimeScalarValue::Null(input.program.root.result_type)),
                }
            }
        });
    }
    let bytes = values.iter().try_fold(8usize, |n, v| {
        n.checked_add(scalar_logical_bytes(v))
            .ok_or("group output overflow")
    })?;
    if budget.snapshot {
        *total_rows = 0;
        *remaining_bytes = limits
            .max_expansion_bytes
            .checked_sub(median_bytes)
            .ok_or("DAG work byte limit")?;
    }
    reserve_work(1, bytes, total_rows, remaining_bytes, limits)?;
    let arrays = values
        .iter()
        .zip(output_schema.fields())
        .map(|(value, field)| scalar_array(std::slice::from_ref(value), field))
        .collect::<Result<Vec<_>, _>>()?;
    Ok((
        RecordBatch::try_new(output_schema.clone(), arrays).map_err(|e| e.to_string())?,
        extrema,
    ))
}

fn update_generic_extrema(
    min_slot: &mut Option<RuntimeScalarValue>,
    max_slot: &mut Option<RuntimeScalarValue>,
    value: &RuntimeScalarValue,
) -> Result<(), String> {
    let cmp_scalar =
        |a: &RuntimeScalarValue, b: &RuntimeScalarValue| -> Result<std::cmp::Ordering, String> {
            use RuntimeScalarValue as V;
            Ok(match (a, b) {
                (V::Boolean(x), V::Boolean(y)) => x.cmp(y),
                (V::Int8(x), V::Int8(y)) => x.cmp(y),
                (V::Int16(x), V::Int16(y)) => x.cmp(y),
                (V::Int32(x), V::Int32(y)) => x.cmp(y),
                (V::Int64(x), V::Int64(y)) => x.cmp(y),
                (V::UInt8(x), V::UInt8(y)) => x.cmp(y),
                (V::UInt16(x), V::UInt16(y)) => x.cmp(y),
                (V::UInt32(x), V::UInt32(y)) => x.cmp(y),
                (V::UInt64(x), V::UInt64(y)) => x.cmp(y),
                (V::Float32(x), V::Float32(y)) => x.total_cmp(y),
                (V::Float64(x), V::Float64(y)) => x.total_cmp(y),
                (V::Decimal128 { unscaled: x, .. }, V::Decimal128 { unscaled: y, .. }) => x.cmp(y),
                (V::Utf8(x), V::Utf8(y)) => x.cmp(y),
                (V::Date32(x), V::Date32(y)) => x.cmp(y),
                (V::TimestampNanosecond(x), V::TimestampNanosecond(y)) => x.cmp(y),
                _ => return Err("mismatched scalar types in MIN/MAX comparison".into()),
            })
        };
    match min_slot {
        None => *min_slot = Some(value.clone()),
        Some(old) if cmp_scalar(value, old)?.is_lt() => *min_slot = Some(value.clone()),
        _ => {}
    }
    match max_slot {
        None => *max_slot = Some(value.clone()),
        Some(old) if cmp_scalar(value, old)?.is_gt() => *max_slot = Some(value.clone()),
        _ => {}
    }
    Ok(())
}

// Both ordinary restore and cold group hydration pass through this check.
// MIN and MAX over one program share its first index but retain separate counts.
fn validate_algebraic_acc(acc: &AlgebraicGroupAcc, plan: &GroupPlan<'_>) -> Result<(), String> {
    use velorix_core::view_plan::generic_dag::GenericDagAggregateV1 as A;
    let width = plan.aggregates.len();
    if acc.key_cells.len() != plan.group_ordinals.len()
        || acc.nonnull.len() != width
        || acc.sums.len() != width
        || acc.extrema.len() != width
        || acc.total_rows < 0
        || (acc.total_rows == 0 && !plan.group_ordinals.is_empty())
    {
        return Err("invalid checkpoint algebraic aggregate dimensions".into());
    }
    for (index, agg) in plan.aggregates.iter().enumerate() {
        let count = acc.nonnull[index];
        if !(0..=acc.total_rows).contains(&count) {
            return Err("invalid checkpoint non-null count".into());
        }
        let counts = &acc.extrema[index];
        let (A::Min { input, .. } | A::Max { input, .. }) = agg else {
            if !counts.is_empty() {
                return Err("unexpected checkpoint extrema".into());
            }
            continue;
        };
        let canonical = canonical_extrema_index(plan.aggregates, index);
        if acc.sums[index] != 0 || (!input.program.root.nullable && count != acc.total_rows) {
            return Err("invalid checkpoint extrema accumulator".into());
        }
        if canonical != index {
            if !counts.is_empty() || count != acc.nonnull[canonical] {
                return Err("inconsistent shared checkpoint extrema".into());
            }
            continue;
        }
        let date = input.program.root.result_type == RuntimeScalarTypeV1::Date32;
        let mut total = 0_i128;
        for (&key, &weight) in counts {
            if weight <= 0 || (date && i32::try_from(key).is_err()) {
                return Err("invalid checkpoint extrema key or multiplicity".into());
            }
            total = total.checked_add(weight).ok_or("extrema count overflow")?;
        }
        if total != count {
            return Err("checkpoint extrema multiplicity does not match non-null count".into());
        }
    }
    Ok(())
}

fn is_algebraic_group_plan(plan: &GroupPlan<'_>) -> bool {
    if !plan.allow_algebraic {
        return false;
    }
    use velorix_core::view_plan::generic_dag::GenericDagAggregateV1 as A;
    if plan.aggregates.iter().any(A::is_distinct) {
        return false;
    }
    plan.aggregates.iter().enumerate().all(|(idx, agg)| {
        let out_rt = plan
            .outputs
            .iter()
            .position(|o| {
                matches!(
                    o,
                    velorix_core::view_plan::generic_dag::GenericDagAggregateOutputV1::Aggregate {
                        index
                    } if *index == idx
                )
            })
            .and_then(|pos| scalar_type(plan.output_schema.field(pos).data_type()).ok());
        match agg {
            A::Count { .. } => true,
            A::Sum { input, .. } => {
                let in_rt = input.program.root.result_type;
                matches!(
                    in_rt,
                    RuntimeScalarTypeV1::Int8
                        | RuntimeScalarTypeV1::Int16
                        | RuntimeScalarTypeV1::Int32
                        | RuntimeScalarTypeV1::Int64
                        | RuntimeScalarTypeV1::UInt8
                        | RuntimeScalarTypeV1::UInt16
                        | RuntimeScalarTypeV1::UInt32
                        | RuntimeScalarTypeV1::UInt64
                ) && matches!(
                    out_rt.unwrap_or(in_rt),
                    RuntimeScalarTypeV1::Int64
                        | RuntimeScalarTypeV1::UInt64
                        | RuntimeScalarTypeV1::Float64
                )
            }
            A::Avg { input, .. } => matches!(
                input.program.root.result_type,
                RuntimeScalarTypeV1::Int8
                    | RuntimeScalarTypeV1::Int16
                    | RuntimeScalarTypeV1::Int32
                    | RuntimeScalarTypeV1::Int64
                    | RuntimeScalarTypeV1::UInt8
                    | RuntimeScalarTypeV1::UInt16
                    | RuntimeScalarTypeV1::UInt32
                    | RuntimeScalarTypeV1::UInt64
            ),
            A::Min { input, .. } | A::Max { input, .. } => {
                matches!(
                    input.program.root.result_type,
                    RuntimeScalarTypeV1::Int64 | RuntimeScalarTypeV1::Date32
                )
            }
            A::Median { .. }
            | A::PercentileCont { .. }
            | A::BoolAnd { .. }
            | A::BoolOr { .. }
            | A::BitAnd { .. }
            | A::BitOr { .. }
            | A::BitXor { .. }
            | A::VarPop { .. }
            | A::VarSamp { .. }
            | A::StddevPop { .. }
            | A::StddevSamp { .. }
            | A::StringAgg { .. }
            | A::AnyValue { .. } => false,
        }
    })
}

fn compile_group_agg_programs(
    aggregates: &[velorix_core::view_plan::generic_dag::GenericDagAggregateV1],
) -> Result<Vec<Option<CompiledTypedExpr<'_>>>, String> {
    use velorix_core::view_plan::generic_dag::GenericDagAggregateV1 as A;
    aggregates
        .iter()
        .map(|agg| match agg {
            A::Count { input: None, .. } => Ok(None),
            A::Count { input: Some(e), .. }
            | A::Sum { input: e, .. }
            | A::Min { input: e, .. }
            | A::Max { input: e, .. }
            | A::Avg { input: e, .. }
            | A::Median { input: e }
            | A::PercentileCont { input: e, .. }
            | A::BoolAnd { input: e, .. }
            | A::BoolOr { input: e, .. }
            | A::BitAnd { input: e, .. }
            | A::BitOr { input: e, .. }
            | A::BitXor { input: e, .. }
            | A::VarPop { input: e, .. }
            | A::VarSamp { input: e, .. }
            | A::StddevPop { input: e, .. }
            | A::StddevSamp { input: e, .. }
            | A::StringAgg { input: e, .. }
            | A::AnyValue { input: e } => CompiledTypedExpr::compile(&e.program)
                .map(Some)
                .map_err(|e| e.to_string()),
        })
        .collect()
}

fn canonical_extrema_index(
    aggregates: &[velorix_core::view_plan::generic_dag::GenericDagAggregateV1],
    idx: usize,
) -> usize {
    use velorix_core::view_plan::generic_dag::GenericDagAggregateV1 as A;
    let target = match aggregates.get(idx) {
        Some(A::Min { input, .. } | A::Max { input, .. }) => &input.program,
        _ => return idx,
    };
    for (j, agg) in aggregates.iter().take(idx).enumerate() {
        if let A::Min { input, .. } | A::Max { input, .. } = agg {
            if &input.program == target {
                return j;
            }
        }
    }
    idx
}

// Signed epoch days preserve Date32 order in the same lossless key domain
// as Int64. The bound field, not the index key, determines the Arrow type.
fn update_signed_extrema(
    counts: &mut BTreeMap<i64, i128>,
    value: RuntimeScalarValue,
    delta: i128,
) -> Result<(), String> {
    let key = match value {
        RuntimeScalarValue::Null(_) => return Ok(()),
        RuntimeScalarValue::Date32(days) => i64::from(days),
        RuntimeScalarValue::Int64(v) => v,
        _ => return Err("unsupported algebraic min/max type".into()),
    };
    let count = counts.entry(key).or_default();
    *count = count
        .checked_add(delta)
        .ok_or("extrema multiplicity overflow")?;
    if *count < 0 {
        return Err("group row retraction underflow".into());
    }
    if *count == 0 {
        counts.remove(&key);
    }
    Ok(())
}

fn extrema_cell(
    extrema: &[BTreeMap<i64, i128>],
    plan: &GroupPlan<'_>,
    index: usize,
) -> Result<StoredCell, String> {
    use velorix_core::view_plan::generic_dag::GenericDagAggregateV1 as A;
    let counts = extrema
        .get(canonical_extrema_index(plan.aggregates, index))
        .ok_or("missing extrema index")?;
    let endpoint = match plan.aggregates.get(index) {
        Some(A::Min { .. }) => counts.keys().next(),
        Some(A::Max { .. }) => counts.keys().next_back(),
        _ => return Err("invalid extrema output".into()),
    };
    Ok(endpoint
        .copied()
        .map_or(StoredCell::Null, StoredCell::Signed))
}

fn reserve_algebraic_group_row(
    cells: &[StoredCell],
    plan: &GroupPlan<'_>,
    budget: &mut GroupBudget<'_>,
) -> Result<(), String> {
    let bytes = cells.iter().zip(plan.output_schema.fields()).try_fold(
        std::mem::size_of::<i64>(),
        |sum, (cell, field)| {
            let size = match cell {
                StoredCell::Null => 0,
                StoredCell::Text(text) => text.len(),
                _ => fixed_scalar_bytes(scalar_type(field.data_type())?),
            };
            sum.checked_add(size)
                .ok_or_else(|| "group output overflow".to_owned())
        },
    )?;
    reserve_work(
        1,
        bytes,
        budget.total_rows,
        budget.remaining_bytes,
        budget.limits,
    )
}

fn algebraic_group_output_cells(
    acc: &AlgebraicGroupAcc,
    plan: &GroupPlan<'_>,
) -> Result<Vec<StoredCell>, String> {
    use velorix_core::view_plan::generic_dag::{
        GenericDagAggregateOutputV1 as O, GenericDagAggregateV1 as A,
    };
    let mut out = Vec::with_capacity(plan.outputs.len());
    for output in plan.outputs {
        let out_field = plan.output_schema.field(out.len());
        let val = match output {
            O::Group { index } => {
                let c = acc
                    .key_cells
                    .get(*index)
                    .ok_or("invalid algebraic group output")?;
                // As in integer_group_row, do not expose the first row's zero sign.
                out.push(canonical_stored_cell(c));
                continue;
            }
            O::Aggregate { index } => {
                let agg = plan.aggregates.get(*index).ok_or("invalid agg index")?;
                let count = acc.nonnull[*index];
                match agg {
                    A::Count { input: None, .. } => RuntimeScalarValue::Int64(
                        i64::try_from(acc.total_rows).map_err(|_| "count overflow")?,
                    ),
                    A::Count { input: Some(_), .. } => RuntimeScalarValue::Int64(
                        i64::try_from(count).map_err(|_| "count overflow")?,
                    ),
                    A::Sum { input, .. } if count == 0 => {
                        let rt = scalar_type(out_field.data_type())
                            .unwrap_or(input.program.root.result_type);
                        RuntimeScalarValue::Null(rt)
                    }
                    A::Sum { input, .. } => {
                        match scalar_type(out_field.data_type())
                            .unwrap_or(input.program.root.result_type)
                        {
                            RuntimeScalarTypeV1::Int64 => RuntimeScalarValue::Int64(
                                i64::try_from(acc.sums[*index]).map_err(|_| "sum overflow")?,
                            ),
                            RuntimeScalarTypeV1::UInt64 => RuntimeScalarValue::UInt64(
                                u64::try_from(acc.sums[*index]).map_err(|_| "sum overflow")?,
                            ),
                            RuntimeScalarTypeV1::Float64 => {
                                RuntimeScalarValue::Float64(acc.sums[*index] as f64)
                            }
                            _ => RuntimeScalarValue::Int64(
                                i64::try_from(acc.sums[*index]).map_err(|_| "sum overflow")?,
                            ),
                        }
                    }
                    A::Min { .. } | A::Max { .. } => {
                        let cell = extrema_cell(&acc.extrema, plan, *index)?;
                        load_cell(&cell, out_field)?
                    }
                    A::Avg { .. } if count == 0 => RuntimeScalarValue::Null(
                        scalar_type(out_field.data_type()).unwrap_or(RuntimeScalarTypeV1::Float64),
                    ),
                    A::Avg { .. } => RuntimeScalarValue::Float64(
                        super::exact_integer_avg::exact_integer_avg(acc.sums[*index], count),
                    ),
                    _ => return Err("unsupported algebraic aggregate".into()),
                }
            }
        };
        out.push(store_cell(val));
    }
    Ok(out)
}

fn algebraic_acc_from_row_bag(
    bag: &RowBag,
    plan: &GroupPlan<'_>,
    programs: &[Option<CompiledTypedExpr>],
) -> Result<AlgebraicGroupAcc, String> {
    let mut acc: Option<AlgebraicGroupAcc> = None;
    for row in bag.values() {
        let batch = row_batch(row, plan.input_schema)?;
        let current = match &mut acc {
            Some(existing) => existing,
            None => {
                let key_cells = plan
                    .group_ordinals
                    .iter()
                    .map(|col| arrow_scalar(batch.column(*col).as_ref(), 0).map(store_cell))
                    .collect::<Result<Vec<_>, _>>()?;
                acc.insert(empty_algebraic_acc(key_cells, plan.aggregates.len()))
            }
        };
        apply_algebraic_row_delta(
            current,
            plan.aggregates,
            programs,
            plan.bindings,
            &batch,
            0,
            i128::from(row.count),
        )?;
    }
    Ok(acc.unwrap_or_else(|| empty_algebraic_acc(Vec::new(), plan.aggregates.len())))
}

fn empty_algebraic_acc(key_cells: Vec<StoredCell>, num_aggs: usize) -> AlgebraicGroupAcc {
    AlgebraicGroupAcc {
        key_cells,
        total_rows: 0,
        nonnull: vec![0; num_aggs],
        sums: vec![0; num_aggs],
        extrema: vec![BTreeMap::new(); num_aggs],
    }
}

fn apply_algebraic_row_delta(
    acc: &mut AlgebraicGroupAcc,
    aggregates: &[velorix_core::view_plan::generic_dag::GenericDagAggregateV1],
    programs: &[Option<CompiledTypedExpr>],
    bindings: &[(String, usize)],
    batch: &RecordBatch,
    row: usize,
    delta_w: i128,
) -> Result<(), String> {
    use velorix_core::view_plan::generic_dag::GenericDagAggregateV1 as A;
    acc.total_rows = acc
        .total_rows
        .checked_add(delta_w)
        .ok_or("group multiplicity overflow")?;
    if acc.total_rows < 0 {
        return Err("group row retraction underflow".into());
    }
    for (index, aggregate) in aggregates.iter().enumerate() {
        let Some(prog) = &programs[index] else {
            continue;
        };
        let value = prog
            .evaluate(&|id| arrow_scalar(bound_column(batch, bindings, id)?, row).ok())
            .map_err(|e| e.to_string())?;
        if matches!(value, RuntimeScalarValue::Null(_)) {
            continue;
        }
        acc.nonnull[index] = acc.nonnull[index]
            .checked_add(delta_w)
            .ok_or("nonnull overflow")?;
        if acc.nonnull[index] < 0 {
            return Err("group row retraction underflow".into());
        }
        match aggregate {
            A::Count { .. } => {}
            A::Sum { .. } | A::Avg { .. } => {
                let w: i128 = match value {
                    RuntimeScalarValue::Int8(v) => i128::from(v),
                    RuntimeScalarValue::Int16(v) => i128::from(v),
                    RuntimeScalarValue::Int32(v) => i128::from(v),
                    RuntimeScalarValue::Int64(v) => i128::from(v),
                    RuntimeScalarValue::UInt8(v) => i128::from(v),
                    RuntimeScalarValue::UInt16(v) => i128::from(v),
                    RuntimeScalarValue::UInt32(v) => i128::from(v),
                    RuntimeScalarValue::UInt64(v) => i128::from(v),
                    _ => return Err("unsupported algebraic sum/avg type".into()),
                };
                acc.sums[index] = acc.sums[index]
                    .checked_add(w.checked_mul(delta_w).ok_or("sum overflow")?)
                    .ok_or("sum overflow")?;
            }
            A::Min { .. } | A::Max { .. } => {
                if canonical_extrema_index(aggregates, index) == index {
                    update_signed_extrema(&mut acc.extrema[index], value, delta_w)?;
                }
            }
            _ => return Err("unsupported algebraic aggregate".into()),
        }
    }
    Ok(())
}

fn stage_group_aggregate_algebraic(
    id: &str,
    plan: &GroupPlan<'_>,
    batches: &[ChangeBatch],
    states: &mut BTreeMap<String, BucketedGroupState>,
    bucket_count: u16,
    budget: &mut GroupBudget<'_>,
) -> Result<Vec<ChangeBatch>, String> {
    let existed = states.contains_key(id);
    let buckets = states.entry(id.to_owned()).or_default();
    let group_ordinals = plan.group_ordinals;
    let num_aggs = plan.aggregates.len();
    let programs = compile_group_agg_programs(plan.aggregates)?;
    type TouchedAlgEntry = (Option<Vec<StoredCell>>, AlgebraicGroupAcc, bool);
    let mut touched: std::collections::HashMap<
        GroupBucketKey,
        std::collections::HashMap<Vec<u8>, TouchedAlgEntry>,
    > = std::collections::HashMap::new();

    for batch in batches {
        let (rows, bytes) = batch_work(batch, None, None)?;
        reserve_work(
            rows,
            bytes,
            budget.total_rows,
            budget.remaining_bytes,
            budget.limits,
        )?;
        let projected_keys = if group_ordinals.is_empty() {
            None
        } else {
            Some(
                batch
                    .rows
                    .project(group_ordinals)
                    .map_err(|e| e.to_string())?,
            )
        };
        for row in 0..batch.rows.num_rows() {
            let delta_w = i128::from(batch.weights.value(row));
            if delta_w == 0 {
                continue;
            }
            let g_key = match &projected_keys {
                None => Vec::new(),
                Some(keys_batch) => group_row_key(keys_batch, row)?,
            };
            let bucket = match &projected_keys {
                None => GroupBucketKey::Hash(state_bucket_for_key_with_count(&g_key, bucket_count)),
                Some(keys_batch) => group_bucket_key_from_batch(
                    keys_batch,
                    row,
                    &g_key,
                    plan.window_key_pos,
                    bucket_count,
                ),
            };
            let bmap = touched.entry(bucket).or_default();
            let entry = if let Some(e) = bmap.get_mut(&g_key) {
                e
            } else {
                let existing = buckets.get(&bucket).and_then(|gs| gs.get(&g_key));
                let (old_cells, acc, had_old) = match existing {
                    Some(bag) if bag.algebraic.is_some() => {
                        let prev = bag.algebraic.as_ref().unwrap();
                        (
                            Some(algebraic_group_output_cells(prev, plan)?),
                            prev.clone(),
                            true,
                        )
                    }
                    Some(bag) if !bag.rows.is_empty() => {
                        let migrated = algebraic_acc_from_row_bag(&bag.rows, plan, &programs)?;
                        (
                            Some(algebraic_group_output_cells(&migrated, plan)?),
                            migrated,
                            true,
                        )
                    }
                    _ => {
                        let key_cells = match &projected_keys {
                            None => Vec::new(),
                            Some(kb) => (0..kb.num_columns())
                                .map(|c| arrow_scalar(kb.column(c).as_ref(), row).map(store_cell))
                                .collect::<Result<Vec<_>, _>>()?,
                        };
                        (None, empty_algebraic_acc(key_cells, num_aggs), false)
                    }
                };
                bmap.entry(g_key).or_insert((old_cells, acc, had_old))
            };
            apply_algebraic_row_delta(
                &mut entry.1,
                plan.aggregates,
                &programs,
                plan.bindings,
                &batch.rows,
                row,
                delta_w,
            )?;
        }
    }

    if group_ordinals.is_empty() {
        let g_key = Vec::new();
        let bucket = GroupBucketKey::Hash(state_bucket_for_key_with_count(&g_key, bucket_count));
        let bmap = touched.entry(bucket).or_default();
        if let std::collections::hash_map::Entry::Vacant(e) = bmap.entry(g_key) {
            let existing = buckets.get(&bucket).and_then(|gs| gs.get(e.key()));
            let (old_cells, acc, had_old) = match existing {
                Some(bag) if bag.algebraic.is_some() => {
                    let prev = bag.algebraic.as_ref().unwrap();
                    (
                        Some(algebraic_group_output_cells(prev, plan)?),
                        prev.clone(),
                        true,
                    )
                }
                Some(bag) if !bag.rows.is_empty() => {
                    let migrated = algebraic_acc_from_row_bag(&bag.rows, plan, &programs)?;
                    (
                        Some(algebraic_group_output_cells(&migrated, plan)?),
                        migrated,
                        true,
                    )
                }
                _ => (None, empty_algebraic_acc(Vec::new(), num_aggs), false),
            };
            e.insert((old_cells, acc, had_old));
        }
    }

    let mut emitted_rows: Vec<StoredRow> = Vec::new();
    let mut emitted_weights: Vec<i64> = Vec::new();
    for (bucket, entries) in touched {
        let gs = Arc::make_mut(buckets.entry(bucket).or_default());
        for (g_key, (old_cells, acc, _had_old)) in entries {
            // NULL multiplicity is total minus non-null. Check after cancelling
            // deltas have settled, before dropping a group with zero rows.
            if acc.nonnull.iter().any(|&count| count > acc.total_rows) {
                return Err("group row retraction underflow".into());
            }
            let present = group_ordinals.is_empty() || acc.total_rows > 0;
            let new_cells = if present {
                Some(algebraic_group_output_cells(&acc, plan)?)
            } else {
                None
            };
            let changed = match (&old_cells, &new_cells) {
                (Some(a), Some(b)) => a != b,
                (None, None) => false,
                _ => true,
            };
            if changed {
                // Unlike integer_group_row, the algebraic path has not charged
                // these rows yet. Reserve before buffering or building Arrow
                // columns, including slots a downstream project will discard.
                for (cells, weight) in [(old_cells, -1_i64), (new_cells, 1)] {
                    let Some(cells) = cells else { continue };
                    reserve_algebraic_group_row(&cells, plan, budget)?;
                    emitted_rows.push(StoredRow { cells, count: 1 });
                    emitted_weights.push(weight);
                }
            }
            if present {
                gs.insert(
                    g_key,
                    GroupBag {
                        rows: RowBag::new(),
                        extrema: Vec::new(),
                        algebraic: Some(acc),
                    },
                );
            } else {
                gs.remove(&g_key);
            }
        }
        if gs.is_empty() {
            buckets.remove(&bucket);
        }
    }
    if !existed && group_ordinals.is_empty() && buckets.is_empty() {
        return Err("global group initialization failed".into());
    }
    if emitted_rows.is_empty() {
        return Ok(Vec::new());
    }
    let schema = plan.output_schema;
    let num_cols = schema.fields().len();
    let mut out_batches = Vec::with_capacity(emitted_rows.len().div_ceil(OUTPUT_BATCH_CHUNK_ROWS));
    for (row_chunk, w_chunk) in emitted_rows
        .chunks(OUTPUT_BATCH_CHUNK_ROWS)
        .zip(emitted_weights.chunks(OUTPUT_BATCH_CHUNK_ROWS))
    {
        let mut columns = Vec::with_capacity(num_cols);
        for (col_idx, field) in schema.fields().iter().enumerate() {
            let mut scalars = Vec::with_capacity(row_chunk.len());
            for row in row_chunk {
                scalars.push(load_cell(&row.cells[col_idx], field)?);
            }
            columns.push(scalar_array(&scalars, field)?);
        }
        let rb = RecordBatch::try_new(schema.clone(), columns).map_err(|e| e.to_string())?;
        out_batches.push(ChangeBatch::new(rb, Int64Array::from(w_chunk.to_vec()))?);
    }
    Ok(out_batches)
}

fn date_extrema_only(plan: &GroupPlan<'_>) -> bool {
    use velorix_core::view_plan::generic_dag::GenericDagAggregateV1 as A;
    !plan.aggregates.is_empty()
        && plan.aggregates.iter().all(|agg| {
            matches!(agg, A::Min { input, .. } | A::Max { input, .. }
                if input.program.root.result_type == RuntimeScalarTypeV1::Date32)
        })
}

// Retractable groups retain exact rows to reject deletes of a different row
// with the same date. Only changed rows feed the ordered multiplicity index.
fn indexed_extrema_row(
    bag: &GroupBag,
    plan: &GroupPlan<'_>,
    budget: &mut GroupBudget<'_>,
) -> Result<RecordBatch, String> {
    use velorix_core::view_plan::generic_dag::GenericDagAggregateOutputV1 as O;
    let mut cells = Vec::with_capacity(plan.outputs.len());
    for output in plan.outputs {
        cells.push(match output {
            O::Group { index } => {
                let key = bag
                    .rows
                    .values()
                    .next()
                    .and_then(|row| row.cells.get(plan.group_ordinals[*index]))
                    .ok_or("missing extrema group key")?;
                canonical_stored_cell(key)
            }
            O::Aggregate { index } => extrema_cell(&bag.extrema, plan, *index)?,
        });
    }
    reserve_algebraic_group_row(&cells, plan, budget)?;
    row_batch(&StoredRow { cells, count: 1 }, plan.output_schema)
}

fn stage_group_aggregate(
    id: &str,
    plan: &GroupPlan<'_>,
    batches: &[ChangeBatch],
    states: &mut BTreeMap<String, BucketedGroupState>,
    bucket_count: u16,
    budget: &mut GroupBudget<'_>,
) -> Result<Vec<ChangeBatch>, String> {
    if is_algebraic_group_plan(plan) {
        return stage_group_aggregate_algebraic(id, plan, batches, states, bucket_count, budget);
    }
    let indexed = date_extrema_only(plan)
        .then(|| compile_group_agg_programs(plan.aggregates))
        .transpose()?;
    let group_ordinals = plan.group_ordinals;
    let existed = states.contains_key(id);
    let buckets = states.entry(id.to_owned()).or_default();
    let mut changes = std::collections::HashMap::<
        Vec<u8>,
        (
            GroupBucketKey,
            std::collections::HashMap<Vec<u8>, (i128, Vec<StoredCell>)>,
        ),
    >::new();
    for batch in batches {
        let (rows, bytes) = batch_work(batch, None, None)?;
        reserve_work(
            rows,
            bytes,
            budget.total_rows,
            budget.remaining_bytes,
            budget.limits,
        )?;
        let projected_keys = if group_ordinals.is_empty() {
            None
        } else {
            Some(
                batch
                    .rows
                    .project(group_ordinals)
                    .map_err(|e| e.to_string())?,
            )
        };
        let num_cols = batch.rows.num_columns();
        for row in 0..batch.rows.num_rows() {
            let g_key = match &projected_keys {
                None => Vec::new(),
                Some(keys_batch) => group_row_key(keys_batch, row)?,
            };
            let bkey = match &projected_keys {
                None => GroupBucketKey::Hash(state_bucket_for_key_with_count(&g_key, bucket_count)),
                Some(keys_batch) => group_bucket_key_from_batch(
                    keys_batch,
                    row,
                    &g_key,
                    plan.window_key_pos,
                    bucket_count,
                ),
            };
            let r_key = row_key(&batch.rows, row)?;
            let delta_w = i128::from(batch.weights.value(row));
            let (_, pending) = changes
                .entry(g_key)
                .or_insert_with(|| (bkey, Default::default()));
            if let Some(item) = pending.get_mut(&r_key) {
                item.0 = item.0.checked_add(delta_w).ok_or("group delta overflow")?;
            } else {
                let mut cells = Vec::with_capacity(num_cols);
                for column in batch.rows.columns() {
                    cells.push(store_cell(arrow_scalar(column.as_ref(), row)?));
                }
                pending.insert(r_key, (delta_w, cells));
            }
        }
    }
    if group_ordinals.is_empty() {
        let g_key = Vec::new();
        let bkey = GroupBucketKey::Hash(state_bucket_for_key_with_count(&g_key, bucket_count));
        changes
            .entry(g_key)
            .or_insert_with(|| (bkey, Default::default()));
    }
    let mut result = Vec::new();
    for (key, (bucket, pending)) in changes {
        let old = buckets.get(&bucket).and_then(|gs| gs.get(&key));
        let old_row = if indexed.is_some() {
            old.map(|bag| indexed_extrema_row(bag, plan, budget))
                .transpose()?
        } else if let Some(bag) = old {
            let (row, extrema) = integer_group_row(&bag.rows, plan, budget)?;
            if extrema != bag.extrema {
                return Err("invalid stored extrema".into());
            }
            Some(row)
        } else {
            None
        };
        let mut bag = old.cloned().unwrap_or_default();
        if indexed.is_some() && old.is_none() {
            bag.extrema
                .resize_with(plan.aggregates.len(), BTreeMap::new);
        }
        for (row_key, (delta, cells)) in pending {
            let current = i128::from(bag.rows.get(&row_key).map_or(0, |row| row.count));
            let next = current
                .checked_add(delta)
                .ok_or("group multiplicity overflow")?;
            if next < 0 {
                return Err("group row retraction underflow".into());
            }
            if let Some(programs) = &indexed {
                if delta == 0 {
                    continue;
                }
                let ordinal = |id: &str| {
                    plan.bindings
                        .iter()
                        .find(|(name, _)| name == id)
                        .map(|(_, index)| *index)
                };
                for (index, program) in programs.iter().enumerate() {
                    if canonical_extrema_index(plan.aggregates, index) != index {
                        continue;
                    }
                    let value = program
                        .as_ref()
                        .ok_or("missing extrema input")?
                        .evaluate_with_string_budget(
                            &|id| {
                                let col = ordinal(id)?;
                                load_cell(cells.get(col)?, plan.input_schema.field(col)).ok()
                            },
                            &|id| match cells.get(ordinal(id)?)? {
                                StoredCell::Text(text) => Some(text.len()),
                                _ => Some(0),
                            },
                            budget.remaining_bytes,
                        )
                        .map_err(|e| e.to_string())?;
                    update_signed_extrema(&mut bag.extrema[index], value, delta)?;
                }
            }
            if next == 0 {
                bag.rows.remove(&row_key);
            } else {
                bag.rows.insert(
                    row_key,
                    StoredRow {
                        cells,
                        count: i64::try_from(next).map_err(|_| "group multiplicity overflow")?,
                    },
                );
            }
        }
        let present = group_ordinals.is_empty() || !bag.rows.is_empty();
        let new_row = if present && indexed.is_some() {
            Some(indexed_extrema_row(&bag, plan, budget)?)
        } else if present {
            let (row, extrema) = integer_group_row(&bag.rows, plan, budget)?;
            bag.extrema = extrema;
            Some(row)
        } else {
            None
        };
        let changed = match (&old_row, &new_row) {
            (Some(a), Some(b)) => row_key(a, 0)? != row_key(b, 0)?,
            (None, None) => false,
            _ => true,
        };
        if changed {
            if let Some(row) = old_row {
                result.push(ChangeBatch::new(row, Int64Array::from(vec![-1]))?);
            }
            if let Some(row) = new_row {
                result.push(ChangeBatch::new(row, Int64Array::from(vec![1]))?);
            }
        }
        if present {
            Arc::make_mut(buckets.entry(bucket).or_default()).insert(key, bag);
        } else if let Some(gs_arc) = buckets.get_mut(&bucket) {
            let gs = Arc::make_mut(gs_arc);
            gs.remove(&key);
            if gs.is_empty() {
                buckets.remove(&bucket);
            }
        }
    }
    if !existed && group_ordinals.is_empty() && buckets.is_empty() {
        return Err("global group initialization failed".into());
    }
    Ok(result)
}

fn transform_batch(
    node: &Node,
    batch: &ChangeBatch,
    budget: &mut GroupBudget<'_>,
) -> Result<ChangeBatch, String> {
    let limits = budget.limits;
    let mut rows_used = *budget.total_rows;
    let mut remaining = *budget.remaining_bytes;
    let result = match &node.op {
        NodeOp::Scan(_) | NodeOp::UnionAll { .. } => {
            if matches!(&node.op, NodeOp::Scan(_)) {
                let actual = batch.rows.schema();
                if actual.fields().len() != node.schema.fields().len()
                    || actual
                        .fields()
                        .iter()
                        .zip(node.schema.fields())
                        .any(|(a, b)| {
                            a.data_type() != b.data_type() || a.is_nullable() != b.is_nullable()
                        })
                {
                    return Err("source batch schema mismatch".into());
                }
            }
            let (rows, bytes) = batch_work(batch, None, None)?;
            reserve_work(rows, bytes, &mut rows_used, &mut remaining, limits)?;
            ChangeBatch::new(
                RecordBatch::try_new(node.schema.clone(), batch.rows.columns().to_vec())
                    .map_err(|e| e.to_string())?,
                batch.weights.clone(),
            )
        }
        NodeOp::Project { columns, .. } => {
            let (rows, bytes) = batch_work(batch, Some(columns), None)?;
            reserve_work(rows, bytes, &mut rows_used, &mut remaining, limits)?;
            ChangeBatch::new(
                batch.rows.project(columns).map_err(|e| e.to_string())?,
                batch.weights.clone(),
            )
        }
        NodeOp::TypedFilter {
            program, bindings, ..
        } => {
            let expr = CompiledTypedExpr::compile(program).map_err(|e| e.to_string())?;
            let mut keep = Vec::with_capacity(batch.rows.num_rows());
            for row in 0..batch.rows.num_rows() {
                let value = expr
                    .evaluate_with_string_budget(
                        &|id| arrow_scalar(bound_column(&batch.rows, bindings, id)?, row).ok(),
                        &|id| column_string_size(bound_column(&batch.rows, bindings, id)?, row),
                        &mut remaining,
                    )
                    .map_err(|e| e.to_string())?;
                keep.push(match value {
                    RuntimeScalarValue::Boolean(v) => v,
                    RuntimeScalarValue::Null(RuntimeScalarTypeV1::Boolean) => false,
                    _ => return Err("typed filter produced non-Boolean value".into()),
                });
            }
            let (rows, bytes) = batch_work(batch, None, Some(&keep))?;
            reserve_work(rows, bytes, &mut rows_used, &mut remaining, limits)?;
            filter_changes(batch, &BooleanArray::from(keep))
        }
        NodeOp::DataFusionFilter { filter, .. } => {
            let out = filter
                .filter_change_batch(batch)
                .map_err(|e| e.to_string())?;
            let (rows, bytes) = batch_work(&out, None, None)?;
            reserve_work(rows, bytes, &mut rows_used, &mut remaining, limits)?;
            Ok(out)
        }
        NodeOp::DataFusionProject { projection, .. } => {
            let out = if projection.expands_rows() {
                // Bound allocation before gathering rows and signed weights. Never
                // carry a batch's remaining budget into another epoch or replay.
                let mut bounded = projection.as_ref().clone();
                let available = limits.max_expansion_rows.saturating_sub(rows_used);
                bounded.limit_expansion(available, remaining);
                bounded.evaluate_change_batch(batch)
            } else {
                projection.evaluate_change_batch(batch)
            }
            .map_err(|e| e.to_string())?;
            let (rows, bytes) = batch_work(&out, None, None)?;
            reserve_work(rows, bytes, &mut rows_used, &mut remaining, limits)?;
            Ok(out)
        }
        NodeOp::Join { .. } => unreachable!("join evaluated in stage_join_node"),
        NodeOp::AnalyticWindow { .. } => {
            unreachable!("analytic window evaluated in stage_analytic_window_node")
        }
        NodeOp::EventTimeWindowAssign { .. } => {
            unreachable!("event-time window assign evaluated in eval_event_time_window_assign")
        }
        NodeOp::WatermarkGate { .. } => {
            unreachable!("watermark gate evaluated in stage_watermark_gate_node")
        }
        NodeOp::TypedProject {
            programs, bindings, ..
        } => {
            enum Projection<'a> {
                Scalar(CompiledTypedExpr<'a>),
                Timestamp(TimestampProjection<'a>),
            }
            let compiled = programs
                .iter()
                .zip(node.schema.fields())
                .map(|(program, field)| {
                    if let Some(unit) = coarse_timestamp(field.data_type()) {
                        TimestampProjection::compile(program)
                            .map_err(|e| e.to_string())?
                            .filter(|timestamp| timestamp.unit() == unit)
                            .map(Projection::Timestamp)
                            .ok_or_else(|| "typed timestamp projection unit mismatch".to_owned())
                    } else {
                        CompiledTypedExpr::compile(program)
                            .map(Projection::Scalar)
                            .map_err(|e| e.to_string())
                    }
                })
                .collect::<Result<Vec<_>, _>>()?;
            let reserved = fixed_project_bytes(&node.schema, batch.rows.num_rows())?;
            reserve_work(
                batch.rows.num_rows(),
                reserved,
                &mut rows_used,
                &mut remaining,
                limits,
            )?;
            let mut columns = vec![Vec::with_capacity(batch.rows.num_rows()); programs.len()];
            for row in 0..batch.rows.num_rows() {
                for (index, expr) in compiled.iter().enumerate() {
                    let get =
                        |id: &str| arrow_scalar(bound_column(&batch.rows, bindings, id)?, row).ok();
                    let size = |id: &str| {
                        column_string_size(bound_column(&batch.rows, bindings, id)?, row)
                    };
                    let value = match expr {
                        Projection::Scalar(expr) => {
                            expr.evaluate_with_string_budget(&get, &size, &mut remaining)
                        }
                        Projection::Timestamp(expr) => expr
                            .evaluate_with_string_budget(&get, &size, &mut remaining)
                            .map(|ticks| {
                                ticks.map_or(
                                    RuntimeScalarValue::Null(RuntimeScalarTypeV1::Int64),
                                    RuntimeScalarValue::Int64,
                                )
                            }),
                    };
                    columns[index].push(value.map_err(|e| e.to_string())?);
                }
            }
            let bytes = columns.iter().flatten().try_fold(
                batch
                    .rows
                    .num_rows()
                    .checked_mul(std::mem::size_of::<i64>())
                    .ok_or("DAG work byte overflow")?,
                |n, value| {
                    n.checked_add(scalar_logical_bytes(value))
                        .ok_or("DAG work byte overflow")
                },
            )?;
            if bytes > reserved {
                remaining = remaining
                    .checked_sub(bytes - reserved)
                    .ok_or("DAG work byte limit")?;
            } else {
                remaining = remaining
                    .checked_add(reserved - bytes)
                    .ok_or("DAG work byte overflow")?;
            }
            let arrays = columns
                .iter()
                .zip(node.schema.fields())
                .map(|(values, field)| scalar_array(values, field))
                .collect::<Result<Vec<_>, _>>()?;
            ChangeBatch::new(
                RecordBatch::try_new(node.schema.clone(), arrays).map_err(|e| e.to_string())?,
                batch.weights.clone(),
            )
        }
        _ => Err("snapshot aggregate requires completion".into()),
    };
    *budget.total_rows = rows_used;
    *budget.remaining_bytes = remaining;
    result
}

fn snapshot_transform(
    node: &Node,
    batch: &ChangeBatch,
    limits: super::RuntimeResourceLimits,
) -> Result<ChangeBatch, String> {
    let mut used = 0;
    let mut remaining = limits.max_expansion_bytes;
    transform_batch(
        node,
        batch,
        &mut GroupBudget {
            total_rows: &mut used,
            remaining_bytes: &mut remaining,
            limits,
            snapshot: true,
        },
    )
}

#[derive(Clone)]
enum SnapshotEvent {
    Batch {
        node: String,
        port: usize,
        batch: ChangeBatch,
    },
    Complete {
        node: String,
        port: usize,
    },
    GroupNext {
        node: String,
        after: Option<Vec<u8>>,
    },
}

fn snapshot_event_bytes(event: &SnapshotEvent) -> Result<usize, String> {
    let (id, extra) = match event {
        SnapshotEvent::Batch { node, batch, .. } => (node, batch_work(batch, None, None)?.1),
        SnapshotEvent::Complete { node, .. } => (node, 0),
        SnapshotEvent::GroupNext { node, after } => (node, after.as_ref().map_or(0, Vec::len)),
    };
    std::mem::size_of::<SnapshotEvent>()
        .checked_add(id.len())
        .and_then(|n| n.checked_add(extra))
        .ok_or_else(|| "snapshot queue byte overflow".into())
}

struct SnapshotReplay<'a> {
    engine: &'a ArrowDag,
    edges: BTreeMap<String, Vec<(String, usize)>>,
    complete: BTreeSet<(String, usize)>,
    queue: std::collections::VecDeque<SnapshotEvent>,
    queue_bytes: usize,
    sources: BTreeMap<SourceId, RowBag>,
    counts: BTreeMap<String, i64>,
    wide_counts: BTreeMap<String, i128>,
    groups: BTreeMap<String, GroupState>,
    joins: BTreeMap<String, JoinState>,
    analytic_windows: BTreeMap<String, RowBag>,
    watermark_gates: BTreeMap<String, WatermarkGateState>,
    event_frontiers: Vec<InputEventTimeFrontier>,
    output: RowBag,
    output_replay_steps: usize,
}

impl<'a> SnapshotReplay<'a> {
    fn new(engine: &'a ArrowDag, event_frontiers: &[InputEventTimeFrontier]) -> Self {
        let mut edges = BTreeMap::<String, Vec<(String, usize)>>::new();
        let mut groups = BTreeMap::new();
        let mut wide_counts = BTreeMap::new();
        for (id, node) in &engine.schedule.nodes {
            for (port, input) in node.op.inputs().into_iter().enumerate() {
                edges
                    .entry(input.to_owned())
                    .or_default()
                    .push((id.clone(), port));
            }
            match &node.op {
                NodeOp::GroupAggregate {
                    input,
                    group_ordinals,
                    aggregates,
                    outputs,
                    bindings,
                    ..
                } => {
                    let mut state = GroupState::new();
                    if group_ordinals.is_empty() {
                        let plan = GroupPlan {
                            input_schema: &engine.schedule.nodes[input].schema,
                            output_schema: &node.schema,
                            group_ordinals,
                            aggregates,
                            outputs,
                            bindings,
                            allow_algebraic: engine.schedule.allows_algebraic_group(input),
                            window_key_pos: None,
                        };
                        let bag = if is_algebraic_group_plan(&plan) {
                            let acc = empty_algebraic_acc(Vec::new(), aggregates.len());
                            GroupBag {
                                rows: RowBag::new(),
                                extrema: Vec::new(),
                                algebraic: Some(acc),
                            }
                        } else {
                            GroupBag::default()
                        };
                        state.insert(Vec::new(), bag);
                    }
                    groups.insert(id.clone(), state);
                }
                NodeOp::GlobalCount { .. } => {
                    wide_counts.insert(id.clone(), 0);
                }
                _ => {}
            }
        }
        Self {
            engine,
            edges,
            complete: BTreeSet::new(),
            queue: std::collections::VecDeque::new(),
            queue_bytes: 0,
            sources: BTreeMap::new(),
            counts: BTreeMap::new(),
            wide_counts,
            groups,
            joins: BTreeMap::new(),
            analytic_windows: BTreeMap::new(),
            watermark_gates: BTreeMap::new(),
            event_frontiers: event_frontiers.to_vec(),
            output: RowBag::new(),
            output_replay_steps: 0,
        }
    }

    fn push(&mut self, event: SnapshotEvent) -> Result<(), String> {
        let bytes = snapshot_event_bytes(&event)?;
        self.queue_bytes = self
            .queue_bytes
            .checked_add(bytes)
            .filter(|n| *n <= self.engine.limits.max_checkpoint_bytes)
            .ok_or("snapshot queue byte limit")?;
        self.queue.push_back(event);
        Ok(())
    }

    fn emit(&mut self, id: &str, batch: &ChangeBatch) -> Result<(), String> {
        if id == self.engine.schedule.output {
            apply_bag(
                &mut self.output,
                std::slice::from_ref(batch),
                self.engine.limits,
            )?;
            self.output_replay_steps += 1;
            if self.output_replay_steps.is_multiple_of(256) {
                self.cap_state()?;
            }
        }
        for (node, port) in self.edges.get(id).cloned().unwrap_or_default() {
            self.push(SnapshotEvent::Batch {
                node,
                port,
                batch: batch.clone(),
            })?;
        }
        Ok(())
    }

    fn finish(&mut self, id: &str) -> Result<(), String> {
        for (node, port) in self.edges.get(id).cloned().unwrap_or_default() {
            self.push(SnapshotEvent::Complete { node, port })?;
        }
        Ok(())
    }

    fn cap_state(&self) -> Result<(), String> {
        self.engine
            .limits
            .validate_checkpoint_value(&(&self.groups, &self.counts, &self.output))
            .map_err(|e| e.to_string())
    }

    fn run(
        mut self,
        sources: &BTreeMap<SourceId, RowBag>,
        initialized: bool,
    ) -> Result<Self, String> {
        let values_nodes = self
            .engine
            .schedule
            .order
            .iter()
            .filter(|id| matches!(&self.engine.schedule.nodes[*id].op, NodeOp::Values { .. }))
            .cloned()
            .collect::<Vec<_>>();
        for id in values_nodes {
            let node = &self.engine.schedule.nodes[&id];
            if let NodeOp::Values { rows } = &node.op {
                if initialized && !rows.is_empty() {
                    let mut used = 0;
                    let mut remaining = self.engine.limits.max_expansion_bytes;
                    let batch =
                        values_batch(node, rows, &mut used, &mut remaining, self.engine.limits)?;
                    self.emit(&id, &batch)?;
                    self.drain()?;
                }
            }
            self.finish(&id)?;
            self.drain()?;
        }
        for (source, bag) in sources {
            let schema = self
                .engine
                .schedule
                .sources
                .get(source)
                .ok_or("snapshot source mismatch")?
                .clone();
            self.sources.entry(source.clone()).or_default();
            let scans = self.engine.schedule.order.iter().filter(|id| matches!(&self.engine.schedule.nodes[*id].op, NodeOp::Scan(s) if s == source)).cloned().collect::<Vec<_>>();
            for (key, row) in bag {
                if row.cells.len() != schema.fields().len() {
                    return Err("snapshot source width mismatch".into());
                }
                let bytes = row.cells.iter().zip(schema.fields()).try_fold(
                    8usize,
                    |n, (cell, field)| {
                        let value_bytes = match (field.data_type(), cell) {
                            (DataType::Struct(fields), StoredCell::Null) => {
                                struct_row_bytes(fields)?
                            }
                            (
                                DataType::List(_)
                                | DataType::Struct(_)
                                | DataType::Null
                                | DataType::Binary,
                                _,
                            ) => replay_cell_bytes(cell)?,
                            (DataType::FixedSizeBinary(width), _) if *width > 0 => (*width
                                as usize)
                                .checked_mul(2)
                                .and_then(|n| n.checked_add(CELL_AND_KEY_BYTES))
                                .ok_or("binary storage overflow")?,
                            (_, StoredCell::Null) => 0,
                            (_, StoredCell::Text(v)) => v.len(),
                            (ty, _) => fixed_scalar_bytes(storage_scalar_type(ty)?),
                        };
                        n.checked_add(value_bytes)
                            .ok_or("snapshot source byte overflow".to_owned())
                    },
                )?;
                let mut used = 0;
                let mut remaining = self.engine.limits.max_expansion_bytes;
                reserve_work(1, bytes, &mut used, &mut remaining, self.engine.limits)?;
                let rows = row_batch(row, &schema)?;
                if row_key(&rows, 0)? != *key {
                    return Err("snapshot source key mismatch".into());
                }
                let change = ChangeBatch::new(rows, Int64Array::from(vec![row.count]))?;
                apply_bag(
                    self.sources
                        .get_mut(source)
                        .ok_or("missing snapshot source")?,
                    std::slice::from_ref(&change),
                    self.engine.limits,
                )?;
                for id in &scans {
                    let output = snapshot_transform(
                        &self.engine.schedule.nodes[id],
                        &change,
                        self.engine.limits,
                    )?;
                    self.emit(id, &output)?;
                }
                self.drain()?;
            }
        }
        let scans = self
            .engine
            .schedule
            .order
            .iter()
            .filter(|id| matches!(&self.engine.schedule.nodes[*id].op, NodeOp::Scan(_)))
            .cloned()
            .collect::<Vec<_>>();
        for id in scans {
            self.finish(&id)?;
            self.drain()?;
        }
        if !self.queue.is_empty()
            || self.engine.schedule.nodes.iter().any(|(id, node)| {
                !matches!(&node.op, NodeOp::Scan(_) | NodeOp::Values { .. })
                    && self.complete.iter().filter(|(n, _)| n == id).count()
                        != node.op.inputs().len()
            })
        {
            return Err("incomplete snapshot graph".into());
        }
        self.cap_state()?;
        Ok(self)
    }

    fn drain(&mut self) -> Result<(), String> {
        use std::ops::Bound::{Excluded, Unbounded};
        while let Some(event) = self.queue.pop_front() {
            self.queue_bytes = self
                .queue_bytes
                .checked_sub(snapshot_event_bytes(&event)?)
                .ok_or("snapshot queue accounting")?;
            match event {
                SnapshotEvent::Batch { node, port, batch } => {
                    if self.complete.contains(&(node.clone(), port)) {
                        return Err("batch after port completion".into());
                    }
                    let operator = self
                        .engine
                        .schedule
                        .nodes
                        .get(&node)
                        .ok_or("unknown snapshot node")?
                        .clone();
                    if port >= operator.op.inputs().len() {
                        return Err("invalid snapshot port".into());
                    }
                    match &operator.op {
                        NodeOp::GroupAggregate {
                            input,
                            group_ordinals,
                            aggregates,
                            outputs,
                            bindings,
                            ..
                        } => {
                            let mut used = 0;
                            let mut remaining = self.engine.limits.max_expansion_bytes;
                            let (rows, bytes) = batch_work(&batch, None, None)?;
                            reserve_work(
                                rows,
                                bytes,
                                &mut used,
                                &mut remaining,
                                self.engine.limits,
                            )?;
                            let plan = GroupPlan {
                                input_schema: &self.engine.schedule.nodes[input].schema,
                                output_schema: &operator.schema,
                                group_ordinals,
                                aggregates,
                                outputs,
                                bindings,
                                allow_algebraic: self.engine.schedule.allows_algebraic_group(input),
                                window_key_pos: None,
                            };
                            if is_algebraic_group_plan(&plan) {
                                let programs = compile_group_agg_programs(aggregates)?;
                                let projected_keys = if group_ordinals.is_empty() {
                                    None
                                } else {
                                    Some(
                                        batch
                                            .rows
                                            .project(group_ordinals)
                                            .map_err(|e| e.to_string())?,
                                    )
                                };
                                let groups = self
                                    .groups
                                    .get_mut(&node)
                                    .ok_or("missing snapshot aggregate")?;
                                for row in 0..batch.rows.num_rows() {
                                    let w = i128::from(batch.weights.value(row));
                                    if w == 0 {
                                        continue;
                                    }
                                    let key = match &projected_keys {
                                        None => Vec::new(),
                                        Some(kb) => group_row_key(kb, row)?,
                                    };
                                    let entry = groups.entry(key).or_insert_with(|| {
                                        let key_cells = match &projected_keys {
                                            None => Vec::new(),
                                            Some(kb) => (0..kb.num_columns())
                                                .map(|c| {
                                                    arrow_scalar(kb.column(c).as_ref(), row)
                                                        .map(store_cell)
                                                })
                                                .collect::<Result<Vec<_>, _>>()
                                                .unwrap_or_default(),
                                        };
                                        let acc = empty_algebraic_acc(key_cells, aggregates.len());
                                        GroupBag {
                                            rows: RowBag::new(),
                                            extrema: Vec::new(),
                                            algebraic: Some(acc),
                                        }
                                    });
                                    let acc = entry.algebraic.as_mut().unwrap();
                                    apply_algebraic_row_delta(
                                        acc,
                                        aggregates,
                                        &programs,
                                        bindings,
                                        &batch.rows,
                                        row,
                                        w,
                                    )?;
                                }
                            } else {
                                for row in 0..batch.rows.num_rows() {
                                    let part = batch.rows.slice(row, 1);
                                    let key = if group_ordinals.is_empty() {
                                        Vec::new()
                                    } else {
                                        row_key(
                                            &part
                                                .project(group_ordinals)
                                                .map_err(|e| e.to_string())?,
                                            0,
                                        )?
                                    };
                                    let change = ChangeBatch::new(
                                        part,
                                        Int64Array::from(vec![batch.weights.value(row)]),
                                    )?;
                                    if change.weights.value(0) == 0 {
                                        continue;
                                    }
                                    let groups = self
                                        .groups
                                        .get_mut(&node)
                                        .ok_or("missing snapshot aggregate")?;
                                    apply_bag(
                                        &mut groups.entry(key).or_default().rows,
                                        std::slice::from_ref(&change),
                                        self.engine.limits,
                                    )?;
                                }
                            }
                            self.output_replay_steps += 1;
                            if self.output_replay_steps.is_multiple_of(256) {
                                self.cap_state()?;
                            }
                        }
                        NodeOp::GlobalCount { count_column, .. } => {
                            let (rows, bytes) = batch_work(&batch, None, None)?;
                            let mut used = 0;
                            let mut remaining = self.engine.limits.max_expansion_bytes;
                            reserve_work(
                                rows,
                                bytes,
                                &mut used,
                                &mut remaining,
                                self.engine.limits,
                            )?;
                            let count = self
                                .wide_counts
                                .get_mut(&node)
                                .ok_or("missing snapshot count")?;
                            for row in 0..batch.rows.num_rows() {
                                if batch.weights.value(row) == 0 {
                                    continue;
                                }
                                if count_column
                                    .is_none_or(|column| !batch.rows.column(column).is_null(row))
                                {
                                    *count = count
                                        .checked_add(i128::from(batch.weights.value(row)))
                                        .ok_or("snapshot count overflow")?;
                                }
                            }
                        }
                        NodeOp::Join {
                            join_kind,
                            left_keys,
                            right_keys,
                            left_schema,
                            right_schema,
                            filter,
                            ..
                        } => {
                            let join_state = self.joins.entry(node.clone()).or_default();
                            let mut used = 0usize;
                            let mut remaining = self.engine.limits.max_expansion_bytes;
                            let (left_slice, right_slice): (&[ChangeBatch], &[ChangeBatch]) =
                                if port == 0 {
                                    (std::slice::from_ref(&batch), &[])
                                } else {
                                    (&[], std::slice::from_ref(&batch))
                                };
                            let out = stage_join_node(
                                left_slice,
                                right_slice,
                                *join_kind,
                                left_keys,
                                right_keys,
                                left_schema,
                                right_schema,
                                &operator.schema,
                                filter.as_deref(),
                                join_state,
                                None,
                                &mut GroupBudget {
                                    total_rows: &mut used,
                                    remaining_bytes: &mut remaining,
                                    limits: self.engine.limits,
                                    snapshot: true,
                                },
                            )?;
                            if out.rows.num_rows() != 0 {
                                self.emit(&node, &out)?;
                            }
                        }
                        NodeOp::AnalyticWindow { .. } => {
                            let input_bag = self.analytic_windows.entry(node.clone()).or_default();
                            apply_bag(input_bag, std::slice::from_ref(&batch), self.engine.limits)?;
                        }
                        NodeOp::EventTimeWindowAssign {
                            time_ordinal, kind, ..
                        } => {
                            let out = eval_event_time_window_assign(
                                &batch,
                                *time_ordinal,
                                *kind,
                                &operator.schema,
                                self.engine.limits,
                            )?;
                            if out.rows.num_rows() != 0 {
                                self.emit(&node, &out)?;
                            }
                        }
                        NodeOp::WatermarkGate {
                            window_end_ordinal, ..
                        } => {
                            let ws = self.watermark_gates.entry(node.clone()).or_default();
                            stage_watermark_gate_insert(
                                std::slice::from_ref(&batch),
                                *window_end_ordinal,
                                None,
                                None,
                                ws,
                                self.engine.limits,
                            )?;
                        }
                        NodeOp::Scan(_) | NodeOp::Values { .. } => {
                            return Err("source cannot receive an input event".into())
                        }
                        _ => {
                            let result = snapshot_transform(&operator, &batch, self.engine.limits)?;
                            if result.rows.num_rows() != 0 {
                                self.emit(&node, &result)?;
                            }
                        }
                    }
                }
                SnapshotEvent::Complete { node, port } => {
                    let operator = self
                        .engine
                        .schedule
                        .nodes
                        .get(&node)
                        .ok_or("unknown snapshot node")?
                        .clone();
                    if port >= operator.op.inputs().len()
                        || !self.complete.insert((node.clone(), port))
                    {
                        return Err("duplicate or invalid port completion".into());
                    }
                    if self.complete.iter().filter(|(id, _)| id == &node).count()
                        != operator.op.inputs().len()
                    {
                        continue;
                    }
                    match &operator.op {
                        NodeOp::GroupAggregate { .. } => {
                            self.push(SnapshotEvent::GroupNext { node, after: None })?
                        }
                        NodeOp::GlobalCount { .. } => {
                            let value = i64::try_from(
                                *self
                                    .wide_counts
                                    .get(&node)
                                    .ok_or("missing snapshot count")?,
                            )
                            .map_err(|_| "snapshot count overflow")?;
                            self.counts.insert(node.clone(), value);
                            let mut used = 0;
                            let mut remaining = self.engine.limits.max_expansion_bytes;
                            reserve_work(
                                1,
                                2 * std::mem::size_of::<i64>(),
                                &mut used,
                                &mut remaining,
                                self.engine.limits,
                            )?;
                            let rows = RecordBatch::try_new(
                                operator.schema.clone(),
                                vec![Arc::new(Int64Array::from(vec![value]))],
                            )
                            .map_err(|e| e.to_string())?;
                            self.emit(&node, &ChangeBatch::new(rows, Int64Array::from(vec![1]))?)?;
                            self.finish(&node)?;
                        }
                        NodeOp::WatermarkGate {
                            watermark_sources,
                            lateness_allowance_ns,
                            correction_horizon_ns,
                            ..
                        } => {
                            let effective_wm = effective_gate_watermark(
                                &self.event_frontiers,
                                watermark_sources,
                                *lateness_allowance_ns,
                            );
                            if let Some(ws) = self.watermark_gates.get_mut(&node) {
                                let out = release_watermark_gate_windows(
                                    ws,
                                    effective_wm,
                                    *correction_horizon_ns,
                                    &operator.schema,
                                )?;
                                if out.rows.num_rows() != 0 {
                                    self.emit(&node, &out)?;
                                }
                            }
                            self.finish(&node)?;
                        }
                        NodeOp::Join { .. } => {
                            if self.complete.contains(&(node.clone(), 0))
                                && self.complete.contains(&(node.clone(), 1))
                            {
                                self.finish(&node)?;
                            }
                        }
                        NodeOp::AnalyticWindow {
                            windows,
                            input_schema,
                            ..
                        } => {
                            if let Some(input_bag) = self.analytic_windows.get(&node) {
                                if !input_bag.is_empty() {
                                    let out = eval_analytic_window_bag(
                                        input_bag,
                                        None,
                                        windows,
                                        input_schema,
                                        &operator.schema,
                                        self.engine.limits,
                                    )?;
                                    if out.rows.num_rows() != 0 {
                                        self.emit(&node, &out)?;
                                    }
                                }
                            }
                            self.finish(&node)?;
                        }
                        NodeOp::Scan(_) | NodeOp::Values { .. } => {
                            return Err("source completion is external".into())
                        }
                        _ => self.finish(&node)?,
                    }
                }
                SnapshotEvent::GroupNext { node, after } => {
                    let operator = self
                        .engine
                        .schedule
                        .nodes
                        .get(&node)
                        .ok_or("unknown snapshot aggregate")?
                        .clone();
                    let NodeOp::GroupAggregate {
                        input,
                        group_ordinals,
                        aggregates,
                        outputs,
                        bindings,
                        ..
                    } = &operator.op
                    else {
                        return Err("not a snapshot aggregate".into());
                    };
                    let groups = self.groups.get(&node).ok_or("missing snapshot groups")?;
                    let entry = match &after {
                        Some(key) => groups.range((Excluded(key.clone()), Unbounded)).next(),
                        None => groups.iter().next(),
                    };
                    if let Some((key, group)) = entry {
                        let key = key.clone();
                        let mut used = 0;
                        let mut remaining = self.engine.limits.max_expansion_bytes;
                        let plan = GroupPlan {
                            input_schema: &self.engine.schedule.nodes[input].schema,
                            output_schema: &operator.schema,
                            group_ordinals,
                            aggregates,
                            outputs,
                            bindings,
                            allow_algebraic: self.engine.schedule.allows_algebraic_group(input),
                            window_key_pos: None,
                        };
                        let mut budget = GroupBudget {
                            total_rows: &mut used,
                            remaining_bytes: &mut remaining,
                            limits: self.engine.limits,
                            snapshot: true,
                        };
                        let (row, extrema_update) = if let Some(acc) = &group.algebraic {
                            let cells = algebraic_group_output_cells(acc, &plan)?;
                            reserve_algebraic_group_row(&cells, &plan, &mut budget)?;
                            let arrays = cells
                                .iter()
                                .zip(operator.schema.fields())
                                .map(|(c, f)| scalar_array(&[load_cell(c, f)?], f))
                                .collect::<Result<Vec<_>, _>>()?;
                            (
                                RecordBatch::try_new(operator.schema.clone(), arrays)
                                    .map_err(|e| e.to_string())?,
                                None,
                            )
                        } else {
                            let (row, extrema) =
                                integer_group_row(&group.rows, &plan, &mut budget)?;
                            (row, Some(extrema))
                        };
                        if let Some(extrema) = extrema_update {
                            self.groups
                                .get_mut(&node)
                                .and_then(|g| g.get_mut(&key))
                                .ok_or("snapshot group vanished")?
                                .extrema = extrema;
                        }
                        self.output_replay_steps += 1;
                        if self.output_replay_steps.is_multiple_of(256) {
                            self.cap_state()?;
                        }
                        self.emit(&node, &ChangeBatch::new(row, Int64Array::from(vec![1]))?)?;
                        self.push(SnapshotEvent::GroupNext {
                            node,
                            after: Some(key),
                        })?;
                    } else {
                        self.finish(&node)?;
                    }
                }
            }
        }
        Ok(())
    }
}

fn encode_stored_cells(cells: &[StoredCell]) -> Vec<u8> {
    let mut out = Vec::new();
    for cell in cells {
        append_cell_key(&mut out, cell, false);
    }
    out
}

fn decode_stored_cells(mut bytes: &[u8]) -> Result<Vec<StoredCell>, String> {
    let mut out = Vec::new();
    fn take<'a>(buf: &mut &'a [u8], n: usize) -> Result<&'a [u8], String> {
        if buf.len() < n {
            return Err("truncated stored cells".into());
        }
        let (head, tail) = buf.split_at(n);
        *buf = tail;
        Ok(head)
    }
    while !bytes.is_empty() {
        let tag = take(&mut bytes, 1)?[0];
        let cell = match tag {
            0 => StoredCell::Null,
            1 => StoredCell::Bool(take(&mut bytes, 1)?[0] != 0),
            2 => {
                let b: [u8; 8] = take(&mut bytes, 8)?.try_into().map_err(|_| "cell i64")?;
                StoredCell::Signed(i64::from_le_bytes(b))
            }
            3 => {
                let b: [u8; 8] = take(&mut bytes, 8)?.try_into().map_err(|_| "cell u64")?;
                StoredCell::Unsigned(u64::from_le_bytes(b))
            }
            4 => {
                let b: [u8; 4] = take(&mut bytes, 4)?.try_into().map_err(|_| "cell f32")?;
                StoredCell::Float32(u32::from_le_bytes(b))
            }
            5 => {
                let b: [u8; 8] = take(&mut bytes, 8)?.try_into().map_err(|_| "cell f64")?;
                StoredCell::Float64(u64::from_le_bytes(b))
            }
            6 => {
                let b: [u8; 16] = take(&mut bytes, 16)?.try_into().map_err(|_| "cell i128")?;
                StoredCell::Decimal(i128::from_le_bytes(b))
            }
            7 => {
                let len_b: [u8; 8] = take(&mut bytes, 8)?
                    .try_into()
                    .map_err(|_| "cell str len")?;
                let len = usize::try_from(u64::from_le_bytes(len_b))
                    .map_err(|_| "cell str len overflow")?;
                let s = std::str::from_utf8(take(&mut bytes, len)?)
                    .map_err(|_| "invalid utf8 in stored cell")?;
                StoredCell::Text(s.to_owned())
            }
            9 => {
                let raw = take(&mut bytes, 8)?
                    .try_into()
                    .map_err(|_| "cell binary len")?;
                let len = usize::try_from(u64::from_le_bytes(raw))
                    .map_err(|_| "cell binary len overflow")?;
                StoredCell::Bytes(take(&mut bytes, len)?.to_vec())
            }
            _ => return Err("invalid stored cell tag".into()),
        };
        out.push(cell);
    }
    Ok(out)
}

include!("native_dag_left_in_mark.rs");

fn join_key_from_cells(cells: &[StoredCell], key_indices: &[usize]) -> Option<Vec<u8>> {
    let mut key_cells = Vec::with_capacity(key_indices.len());
    for &idx in key_indices {
        let cell = cells.get(idx)?;
        if matches!(cell, StoredCell::Null) {
            return None;
        }
        key_cells.push(cell.clone());
    }
    Some(encode_stored_cells(&key_cells))
}

fn bag_total_weight(bag: &RowBag) -> Result<i64, String> {
    bag.values()
        .try_fold(0i64, |acc, r| acc.checked_add(r.count))
        .ok_or_else(|| "join key weight overflow".to_string())
}

type ConsolidatedJoinRows = Vec<(Vec<u8>, Vec<StoredCell>, i64)>;

fn consolidate_join_inputs(
    batches: &[ChangeBatch],
    schema: &SchemaRef,
) -> Result<ConsolidatedJoinRows, String> {
    let mut net: BTreeMap<Vec<u8>, (Vec<StoredCell>, i64)> = BTreeMap::new();
    for batch in batches {
        if batch.rows.schema().fields().len() != schema.fields().len() {
            return Err("join input schema mismatch".into());
        }
        for row_idx in 0..batch.rows.num_rows() {
            let rk = row_key(&batch.rows, row_idx)?;
            let w = batch.weights.value(row_idx);
            if w == 0 {
                continue;
            }
            if let Some(existing) = net.get_mut(&rk) {
                existing.1 = existing
                    .1
                    .checked_add(w)
                    .ok_or_else(|| "join input weight overflow".to_string())?;
            } else {
                let cells = batch
                    .rows
                    .columns()
                    .iter()
                    .map(|col| Ok(store_cell(arrow_scalar(col.as_ref(), row_idx)?)))
                    .collect::<Result<Vec<_>, String>>()?;
                net.insert(rk, (cells, w));
            }
        }
    }
    Ok(net
        .into_iter()
        .filter_map(|(rk, (cells, w))| (w != 0).then_some((rk, cells, w)))
        .collect())
}

fn update_join_bag(
    bag: &mut RowBag,
    rk: Vec<u8>,
    cells: &[StoredCell],
    delta: i64,
) -> Result<(), String> {
    let before = bag.get(&rk).map_or(0, |r| r.count);
    let after = before
        .checked_add(delta)
        .ok_or_else(|| "join state weight overflow".to_string())?;
    if after < 0 {
        return Err("join state weight underflow".into());
    }
    if after == 0 {
        bag.remove(&rk);
    } else if let Some(existing) = bag.get_mut(&rk) {
        existing.count = after;
    } else {
        bag.insert(
            rk,
            StoredRow {
                cells: cells.to_vec(),
                count: after,
            },
        );
    }
    Ok(())
}

#[allow(clippy::too_many_arguments)]
fn eval_filtered_join_bucket(
    left_rows: &[(&Vec<StoredCell>, i64)],
    right_rows: &[(&Vec<StoredCell>, i64)],
    join_kind: velorix_core::view_plan::generic_dag::GenericDagJoinKindV1,
    filter: &super::datafusion_scalar_expr::CompiledStatelessFilter,
    left_schema: &SchemaRef,
    right_schema: &SchemaRef,
    limits: super::RuntimeResourceLimits,
) -> Result<Vec<(Vec<StoredCell>, i64)>, String> {
    use velorix_core::view_plan::generic_dag::GenericDagJoinKindV1 as J;
    let left_len = left_schema.fields().len();
    let right_len = right_schema.fields().len();
    let mut out = Vec::new();
    let pairs = left_rows
        .len()
        .checked_mul(right_rows.len())
        .ok_or("join pair count overflow")?;
    if pairs > limits.max_expansion_rows {
        return Err("join filter expansion row limit".into());
    }
    let mut matched_left = vec![false; left_rows.len()];
    let mut matched_right = vec![false; right_rows.len()];
    if pairs > 0 {
        let combined_fields: Vec<Field> = left_schema
            .fields()
            .iter()
            .chain(right_schema.fields().iter())
            .map(|f| f.as_ref().clone())
            .collect();
        let combined_schema = Arc::new(Schema::new(combined_fields));
        let mut columns = Vec::with_capacity(left_len + right_len);
        for c in 0..left_len {
            let field = left_schema.field(c);
            let mut vals = Vec::with_capacity(pairs);
            for (lc, _) in left_rows {
                let s = load_cell(&lc[c], field)?;
                for _ in 0..right_rows.len() {
                    vals.push(s.clone());
                }
            }
            columns.push(scalar_array(&vals, field)?);
        }
        for c in 0..right_len {
            let field = right_schema.field(c);
            let r_vals: Vec<RuntimeScalarValue> = right_rows
                .iter()
                .map(|(rc, _)| load_cell(&rc[c], field))
                .collect::<Result<Vec<_>, _>>()?;
            let mut vals = Vec::with_capacity(pairs);
            for _ in 0..left_rows.len() {
                vals.extend(r_vals.iter().cloned());
            }
            columns.push(scalar_array(&vals, field)?);
        }
        let batch = RecordBatch::try_new(combined_schema, columns).map_err(|e| e.to_string())?;
        let pair_ids = Int64Array::from((0..pairs as i64).collect::<Vec<_>>());
        let (_, kept_ids) = filter
            .filter_weighted(&batch, &pair_ids)
            .map_err(|e| e.to_string())?;
        for i in 0..kept_ids.len() {
            let pid = kept_ids.value(i) as usize;
            let li = pid / right_rows.len();
            let ri = pid % right_rows.len();
            matched_left[li] = true;
            matched_right[ri] = true;
            if matches!(join_kind, J::Inner | J::Left | J::Right | J::Full) {
                let w = left_rows[li]
                    .1
                    .checked_mul(right_rows[ri].1)
                    .ok_or("join pair weight overflow")?;
                let mut combined = Vec::with_capacity(left_len + right_len);
                combined.extend_from_slice(left_rows[li].0);
                combined.extend_from_slice(right_rows[ri].0);
                out.push((combined, w));
            }
        }
    }
    match join_kind {
        J::Inner => {}
        J::Left => {
            for (li, (lc, lw)) in left_rows.iter().enumerate() {
                if !matched_left[li] {
                    let mut combined = Vec::with_capacity(left_len + right_len);
                    combined.extend_from_slice(lc);
                    combined.resize(left_len + right_len, StoredCell::Null);
                    out.push((combined, *lw));
                }
            }
        }
        J::Right => {
            for (ri, (rc, rw)) in right_rows.iter().enumerate() {
                if !matched_right[ri] {
                    let mut combined = vec![StoredCell::Null; left_len + right_len];
                    combined[left_len..].clone_from_slice(rc);
                    out.push((combined, *rw));
                }
            }
        }
        J::Full => {
            for (li, (lc, lw)) in left_rows.iter().enumerate() {
                if !matched_left[li] {
                    let mut combined = Vec::with_capacity(left_len + right_len);
                    combined.extend_from_slice(lc);
                    combined.resize(left_len + right_len, StoredCell::Null);
                    out.push((combined, *lw));
                }
            }
            for (ri, (rc, rw)) in right_rows.iter().enumerate() {
                if !matched_right[ri] {
                    let mut combined = vec![StoredCell::Null; left_len + right_len];
                    combined[left_len..].clone_from_slice(rc);
                    out.push((combined, *rw));
                }
            }
        }
        J::LeftSemi => {
            for (li, (lc, lw)) in left_rows.iter().enumerate() {
                if matched_left[li] {
                    out.push(((*lc).clone(), *lw));
                }
            }
        }
        J::LeftAnti => {
            for (li, (lc, lw)) in left_rows.iter().enumerate() {
                if !matched_left[li] {
                    out.push(((*lc).clone(), *lw));
                }
            }
        }
        J::LeftInMark => return Err("LeftInMark does not admit a residual filter".into()),
        J::LeftMark => {
            for (li, (lc, lw)) in left_rows.iter().enumerate() {
                let mut combined = Vec::with_capacity(left_len + 1);
                combined.extend_from_slice(lc);
                combined.push(StoredCell::Bool(matched_left[li]));
                out.push((combined, *lw));
            }
        }
    }
    Ok(out)
}

#[allow(clippy::too_many_arguments)]
fn stage_join_node(
    left_deltas: &[ChangeBatch],
    right_deltas: &[ChangeBatch],
    join_kind: velorix_core::view_plan::generic_dag::GenericDagJoinKindV1,
    left_keys: &[usize],
    right_keys: &[usize],
    left_schema: &SchemaRef,
    right_schema: &SchemaRef,
    output_schema: &SchemaRef,
    filter: Option<&super::datafusion_scalar_expr::CompiledStatelessFilter>,
    state: &mut JoinState,
    in_mark_touches: Option<InMarkTouches<'_>>,
    budget: &mut GroupBudget<'_>,
) -> Result<ChangeBatch, String> {
    use velorix_core::view_plan::generic_dag::GenericDagJoinKindV1;
    let left_net = consolidate_join_inputs(left_deltas, left_schema)?;
    let right_net = consolidate_join_inputs(right_deltas, right_schema)?;
    if join_kind == GenericDagJoinKindV1::LeftInMark {
        if filter.is_some() || left_keys.len() != 1 || right_keys.len() != 1 {
            return Err("LeftInMark requires one key and no residual filter".into());
        }
        return stage_left_in_mark(
            left_net,
            right_net,
            left_keys,
            right_keys,
            output_schema,
            state,
            in_mark_touches,
            budget,
        );
    }
    let left_len = left_schema.fields().len();
    let right_len = right_schema.fields().len();
    let mut emitted: std::collections::HashMap<Vec<u8>, (Vec<StoredCell>, i64)> =
        std::collections::HashMap::new();

    let mut push_out = |cells: Vec<StoredCell>, weight: i64| -> Result<(), String> {
        if weight == 0 {
            return Ok(());
        }
        let rk = encode_stored_cells(&cells);
        if let Some(existing) = emitted.get_mut(&rk) {
            existing.1 = existing
                .1
                .checked_add(weight)
                .ok_or_else(|| "join output weight overflow".to_string())?;
        } else {
            emitted.insert(rk, (cells, weight));
        }
        Ok(())
    };

    if let Some(compiled_filter) = filter {
        type DirtyJoinUpdates<'a> = BTreeMap<Vec<u8>, Vec<(Vec<u8>, &'a Vec<StoredCell>, i64)>>;
        let mut dirty_keys: BTreeSet<Vec<u8>> = BTreeSet::new();
        let mut left_by_dirty: DirtyJoinUpdates<'_> = BTreeMap::new();
        let mut right_by_dirty: DirtyJoinUpdates<'_> = BTreeMap::new();
        for (l_rk, l_cells, dw_l) in &left_net {
            if let Some(jk) = join_key_from_cells(l_cells, left_keys) {
                dirty_keys.insert(jk.clone());
                left_by_dirty
                    .entry(jk)
                    .or_default()
                    .push((l_rk.clone(), l_cells, *dw_l));
            } else {
                update_join_bag(&mut state.null_left, l_rk.clone(), l_cells, *dw_l)?;
                match join_kind {
                    GenericDagJoinKindV1::Left | GenericDagJoinKindV1::Full => {
                        let mut combined = Vec::with_capacity(left_len + right_len);
                        combined.extend_from_slice(l_cells);
                        combined.resize(left_len + right_len, StoredCell::Null);
                        push_out(combined, *dw_l)?;
                    }
                    GenericDagJoinKindV1::LeftAnti => {
                        push_out(l_cells.clone(), *dw_l)?;
                    }
                    GenericDagJoinKindV1::LeftMark => {
                        let mut combined = Vec::with_capacity(left_len + 1);
                        combined.extend_from_slice(l_cells);
                        combined.push(StoredCell::Bool(false));
                        push_out(combined, *dw_l)?;
                    }
                    _ => {}
                }
            }
        }
        for (r_rk, r_cells, dw_r) in &right_net {
            if let Some(jk) = join_key_from_cells(r_cells, right_keys) {
                dirty_keys.insert(jk.clone());
                right_by_dirty
                    .entry(jk)
                    .or_default()
                    .push((r_rk.clone(), r_cells, *dw_r));
            } else {
                update_join_bag(&mut state.null_right, r_rk.clone(), r_cells, *dw_r)?;
                if matches!(
                    join_kind,
                    GenericDagJoinKindV1::Right | GenericDagJoinKindV1::Full
                ) {
                    let mut combined = vec![StoredCell::Null; left_len + right_len];
                    combined[left_len..].clone_from_slice(r_cells);
                    push_out(combined, *dw_r)?;
                }
            }
        }
        for jk in dirty_keys {
            let old_left: Vec<(&Vec<StoredCell>, i64)> = state
                .left_by_key
                .get(&jk)
                .map(|b| b.values().map(|r| (&r.cells, r.count)).collect())
                .unwrap_or_default();
            let old_right: Vec<(&Vec<StoredCell>, i64)> = state
                .right_by_key
                .get(&jk)
                .map(|b| b.values().map(|r| (&r.cells, r.count)).collect())
                .unwrap_or_default();
            let before = eval_filtered_join_bucket(
                &old_left,
                &old_right,
                join_kind,
                compiled_filter,
                left_schema,
                right_schema,
                budget.limits,
            )?;
            if let Some(updates) = left_by_dirty.get(&jk) {
                let bag = state.left_by_key.entry(jk.clone()).or_default();
                for (rk, cells, dw) in updates {
                    update_join_bag(bag, rk.clone(), cells, *dw)?;
                }
                if bag.is_empty() {
                    state.left_by_key.remove(&jk);
                }
            }
            if let Some(updates) = right_by_dirty.get(&jk) {
                let bag = state.right_by_key.entry(jk.clone()).or_default();
                for (rk, cells, dw) in updates {
                    update_join_bag(bag, rk.clone(), cells, *dw)?;
                }
                if bag.is_empty() {
                    state.right_by_key.remove(&jk);
                }
            }
            let new_left: Vec<(&Vec<StoredCell>, i64)> = state
                .left_by_key
                .get(&jk)
                .map(|b| b.values().map(|r| (&r.cells, r.count)).collect())
                .unwrap_or_default();
            let new_right: Vec<(&Vec<StoredCell>, i64)> = state
                .right_by_key
                .get(&jk)
                .map(|b| b.values().map(|r| (&r.cells, r.count)).collect())
                .unwrap_or_default();
            let after = eval_filtered_join_bucket(
                &new_left,
                &new_right,
                join_kind,
                compiled_filter,
                left_schema,
                right_schema,
                budget.limits,
            )?;
            for (cells, w) in before {
                push_out(cells, w.checked_neg().ok_or("join weight overflow")?)?;
            }
            for (cells, w) in after {
                push_out(cells, w)?;
            }
        }
    } else {
        for (l_rk, l_cells, dw_l) in &left_net {
            if let Some(jk) = join_key_from_cells(l_cells, left_keys) {
                let l_old_total = state.left_by_key.get(&jk).map_or(Ok(0), bag_total_weight)?;
                let bag = state.left_by_key.entry(jk.clone()).or_default();
                update_join_bag(bag, l_rk.clone(), l_cells, *dw_l)?;
                if bag.is_empty() {
                    state.left_by_key.remove(&jk);
                }
                let l_new_total = state.left_by_key.get(&jk).map_or(Ok(0), bag_total_weight)?;
                let r_bag = state.right_by_key.get(&jk);
                let r_total = r_bag.map_or(Ok(0), bag_total_weight)?;
                match join_kind {
                    GenericDagJoinKindV1::Inner
                    | GenericDagJoinKindV1::Left
                    | GenericDagJoinKindV1::Right
                    | GenericDagJoinKindV1::Full => {
                        if let Some(rb) = r_bag {
                            for r_row in rb.values() {
                                let w = dw_l
                                    .checked_mul(r_row.count)
                                    .ok_or_else(|| "join pair weight overflow".to_string())?;
                                let mut combined = Vec::with_capacity(left_len + right_len);
                                combined.extend_from_slice(l_cells);
                                combined.extend_from_slice(&r_row.cells);
                                push_out(combined, w)?;
                            }
                        } else if matches!(
                            join_kind,
                            GenericDagJoinKindV1::Left | GenericDagJoinKindV1::Full
                        ) {
                            let mut combined = Vec::with_capacity(left_len + right_len);
                            combined.extend_from_slice(l_cells);
                            combined.resize(left_len + right_len, StoredCell::Null);
                            push_out(combined, *dw_l)?;
                        }
                        if matches!(
                            join_kind,
                            GenericDagJoinKindV1::Right | GenericDagJoinKindV1::Full
                        ) {
                            if let Some(rb) = r_bag {
                                if l_old_total == 0 && l_new_total > 0 {
                                    for r_row in rb.values() {
                                        let w = r_row
                                            .count
                                            .checked_neg()
                                            .ok_or_else(|| "join weight overflow".to_string())?;
                                        let mut combined =
                                            vec![StoredCell::Null; left_len + right_len];
                                        combined[left_len..].clone_from_slice(&r_row.cells);
                                        push_out(combined, w)?;
                                    }
                                } else if l_old_total > 0 && l_new_total == 0 {
                                    for r_row in rb.values() {
                                        let mut combined =
                                            vec![StoredCell::Null; left_len + right_len];
                                        combined[left_len..].clone_from_slice(&r_row.cells);
                                        push_out(combined, r_row.count)?;
                                    }
                                }
                            }
                        }
                    }
                    GenericDagJoinKindV1::LeftSemi => {
                        if r_total > 0 {
                            push_out(l_cells.clone(), *dw_l)?;
                        }
                    }
                    GenericDagJoinKindV1::LeftAnti => {
                        if r_total == 0 {
                            push_out(l_cells.clone(), *dw_l)?;
                        }
                    }
                    GenericDagJoinKindV1::LeftInMark => unreachable!("handled above"),
                    GenericDagJoinKindV1::LeftMark => {
                        let mut combined = Vec::with_capacity(left_len + 1);
                        combined.extend_from_slice(l_cells);
                        combined.push(StoredCell::Bool(r_total > 0));
                        push_out(combined, *dw_l)?;
                    }
                }
            } else {
                update_join_bag(&mut state.null_left, l_rk.clone(), l_cells, *dw_l)?;
                match join_kind {
                    GenericDagJoinKindV1::Left | GenericDagJoinKindV1::Full => {
                        let mut combined = Vec::with_capacity(left_len + right_len);
                        combined.extend_from_slice(l_cells);
                        combined.resize(left_len + right_len, StoredCell::Null);
                        push_out(combined, *dw_l)?;
                    }
                    GenericDagJoinKindV1::LeftAnti => {
                        push_out(l_cells.clone(), *dw_l)?;
                    }
                    GenericDagJoinKindV1::LeftMark => {
                        let mut combined = Vec::with_capacity(left_len + 1);
                        combined.extend_from_slice(l_cells);
                        combined.push(StoredCell::Bool(false));
                        push_out(combined, *dw_l)?;
                    }
                    _ => {}
                }
            }
        }

        for (r_rk, r_cells, dw_r) in &right_net {
            if let Some(jk) = join_key_from_cells(r_cells, right_keys) {
                let r_old_total = state
                    .right_by_key
                    .get(&jk)
                    .map_or(Ok(0), bag_total_weight)?;
                let bag = state.right_by_key.entry(jk.clone()).or_default();
                update_join_bag(bag, r_rk.clone(), r_cells, *dw_r)?;
                if bag.is_empty() {
                    state.right_by_key.remove(&jk);
                }
                let r_new_total = state
                    .right_by_key
                    .get(&jk)
                    .map_or(Ok(0), bag_total_weight)?;
                let l_bag = state.left_by_key.get(&jk);
                let l_total = l_bag.map_or(Ok(0), bag_total_weight)?;
                match join_kind {
                    GenericDagJoinKindV1::Inner
                    | GenericDagJoinKindV1::Left
                    | GenericDagJoinKindV1::Right
                    | GenericDagJoinKindV1::Full => {
                        if let Some(lb) = l_bag {
                            for l_row in lb.values() {
                                let w = l_row
                                    .count
                                    .checked_mul(*dw_r)
                                    .ok_or_else(|| "join pair weight overflow".to_string())?;
                                let mut combined = Vec::with_capacity(left_len + right_len);
                                combined.extend_from_slice(&l_row.cells);
                                combined.extend_from_slice(r_cells);
                                push_out(combined, w)?;
                            }
                        } else if matches!(
                            join_kind,
                            GenericDagJoinKindV1::Right | GenericDagJoinKindV1::Full
                        ) {
                            let mut combined = vec![StoredCell::Null; left_len + right_len];
                            combined[left_len..].clone_from_slice(r_cells);
                            push_out(combined, *dw_r)?;
                        }
                        if matches!(
                            join_kind,
                            GenericDagJoinKindV1::Left | GenericDagJoinKindV1::Full
                        ) {
                            if let Some(lb) = l_bag {
                                if r_old_total == 0 && r_new_total > 0 {
                                    for l_row in lb.values() {
                                        let w = l_row
                                            .count
                                            .checked_neg()
                                            .ok_or_else(|| "join weight overflow".to_string())?;
                                        let mut combined = Vec::with_capacity(left_len + right_len);
                                        combined.extend_from_slice(&l_row.cells);
                                        combined.resize(left_len + right_len, StoredCell::Null);
                                        push_out(combined, w)?;
                                    }
                                } else if r_old_total > 0 && r_new_total == 0 {
                                    for l_row in lb.values() {
                                        let mut combined = Vec::with_capacity(left_len + right_len);
                                        combined.extend_from_slice(&l_row.cells);
                                        combined.resize(left_len + right_len, StoredCell::Null);
                                        push_out(combined, l_row.count)?;
                                    }
                                }
                            }
                        }
                    }
                    GenericDagJoinKindV1::LeftSemi => {
                        if let Some(lb) = l_bag {
                            if r_old_total == 0 && r_new_total > 0 {
                                for l_row in lb.values() {
                                    push_out(l_row.cells.clone(), l_row.count)?;
                                }
                            } else if r_old_total > 0 && r_new_total == 0 {
                                for l_row in lb.values() {
                                    let w = l_row
                                        .count
                                        .checked_neg()
                                        .ok_or_else(|| "join weight overflow".to_string())?;
                                    push_out(l_row.cells.clone(), w)?;
                                }
                            }
                        }
                    }
                    GenericDagJoinKindV1::LeftAnti => {
                        if let Some(lb) = l_bag {
                            if r_old_total == 0 && r_new_total > 0 {
                                for l_row in lb.values() {
                                    let w = l_row
                                        .count
                                        .checked_neg()
                                        .ok_or_else(|| "join weight overflow".to_string())?;
                                    push_out(l_row.cells.clone(), w)?;
                                }
                            } else if r_old_total > 0 && r_new_total == 0 {
                                for l_row in lb.values() {
                                    push_out(l_row.cells.clone(), l_row.count)?;
                                }
                            }
                        }
                    }
                    GenericDagJoinKindV1::LeftInMark => unreachable!("handled above"),
                    GenericDagJoinKindV1::LeftMark => {
                        if let Some(lb) = l_bag {
                            if r_old_total == 0 && r_new_total > 0 {
                                for l_row in lb.values() {
                                    let mut old_c = Vec::with_capacity(left_len + 1);
                                    old_c.extend_from_slice(&l_row.cells);
                                    old_c.push(StoredCell::Bool(false));
                                    let w = l_row
                                        .count
                                        .checked_neg()
                                        .ok_or_else(|| "join weight overflow".to_string())?;
                                    push_out(old_c, w)?;
                                    let mut new_c = Vec::with_capacity(left_len + 1);
                                    new_c.extend_from_slice(&l_row.cells);
                                    new_c.push(StoredCell::Bool(true));
                                    push_out(new_c, l_row.count)?;
                                }
                            } else if r_old_total > 0 && r_new_total == 0 {
                                for l_row in lb.values() {
                                    let mut old_c = Vec::with_capacity(left_len + 1);
                                    old_c.extend_from_slice(&l_row.cells);
                                    old_c.push(StoredCell::Bool(true));
                                    let w = l_row
                                        .count
                                        .checked_neg()
                                        .ok_or_else(|| "join weight overflow".to_string())?;
                                    push_out(old_c, w)?;
                                    let mut new_c = Vec::with_capacity(left_len + 1);
                                    new_c.extend_from_slice(&l_row.cells);
                                    new_c.push(StoredCell::Bool(false));
                                    push_out(new_c, l_row.count)?;
                                }
                            }
                        }
                    }
                }
                let _ = l_total;
            } else {
                update_join_bag(&mut state.null_right, r_rk.clone(), r_cells, *dw_r)?;
                if matches!(
                    join_kind,
                    GenericDagJoinKindV1::Right | GenericDagJoinKindV1::Full
                ) {
                    let mut combined = vec![StoredCell::Null; left_len + right_len];
                    combined[left_len..].clone_from_slice(r_cells);
                    push_out(combined, *dw_r)?;
                }
            }
        }
    }

    let out_rows: Vec<(Vec<StoredCell>, i64)> =
        emitted.into_values().filter(|(_, w)| *w != 0).collect();
    if out_rows.is_empty() {
        return ChangeBatch::new(
            RecordBatch::new_empty(output_schema.clone()),
            Int64Array::from(Vec::<i64>::new()),
        );
    }
    let mut columns = Vec::with_capacity(output_schema.fields().len());
    for (col_idx, field) in output_schema.fields().iter().enumerate() {
        let mut scalars = Vec::with_capacity(out_rows.len());
        for (cells, _) in &out_rows {
            scalars.push(load_cell(&cells[col_idx], field)?);
        }
        columns.push(scalar_array(&scalars, field)?);
    }
    let weights: Vec<i64> = out_rows.iter().map(|(_, w)| *w).collect();
    let batch = RecordBatch::try_new(output_schema.clone(), columns).map_err(|e| e.to_string())?;
    let change = ChangeBatch::new(batch, Int64Array::from(weights))?;
    let (rows, bytes) = batch_work(&change, None, None)?;
    reserve_work(
        rows,
        bytes,
        budget.total_rows,
        budget.remaining_bytes,
        budget.limits,
    )?;
    Ok(change)
}

fn canonical_stored_cell(cell: &StoredCell) -> StoredCell {
    match cell {
        StoredCell::Float32(bits) if f32::from_bits(*bits) == 0.0 => {
            StoredCell::Float32(0.0_f32.to_bits())
        }
        StoredCell::Float64(bits) if f64::from_bits(*bits) == 0.0 => {
            StoredCell::Float64(0.0_f64.to_bits())
        }
        other => other.clone(),
    }
}

fn encode_partition_key_cells(cells: &[StoredCell], ordinals: &[usize]) -> Vec<u8> {
    encode_cells_key(cells, ordinals, true)
}

fn encode_cells_key(cells: &[StoredCell], ordinals: &[usize], canonical_float: bool) -> Vec<u8> {
    let mut out = Vec::new();
    for &ord in ordinals {
        let cell = if canonical_float {
            canonical_stored_cell(&cells[ord])
        } else {
            cells[ord].clone()
        };
        match cell {
            StoredCell::Null => out.push(0),
            StoredCell::Bool(v) => {
                out.push(1);
                out.push(u8::from(v));
            }
            StoredCell::Signed(v) => {
                out.push(2);
                out.extend_from_slice(&v.to_be_bytes());
            }
            StoredCell::Unsigned(v) => {
                out.push(3);
                out.extend_from_slice(&v.to_be_bytes());
            }
            StoredCell::Float32(v) => {
                out.push(4);
                out.extend_from_slice(&v.to_be_bytes());
            }
            StoredCell::Float64(v) => {
                out.push(5);
                out.extend_from_slice(&v.to_be_bytes());
            }
            StoredCell::Decimal(v) => {
                out.push(6);
                out.extend_from_slice(&v.to_be_bytes());
            }
            StoredCell::Text(s) => {
                out.push(7);
                out.extend_from_slice(&(s.len() as u64).to_be_bytes());
                out.extend_from_slice(s.as_bytes());
            }
            StoredCell::List(_) | StoredCell::Bytes(_) => {
                append_cell_key(&mut out, &cell, canonical_float)
            }
        }
    }
    out
}

fn eq_stored_cell_sql(left: &StoredCell, right: &StoredCell) -> bool {
    match (left, right) {
        (StoredCell::Null, StoredCell::Null) => true,
        (StoredCell::Bool(a), StoredCell::Bool(b)) => a == b,
        (StoredCell::Signed(a), StoredCell::Signed(b)) => a == b,
        (StoredCell::Unsigned(a), StoredCell::Unsigned(b)) => a == b,
        (StoredCell::Float32(a), StoredCell::Float32(b)) => {
            let (fa, fb) = (f32::from_bits(*a), f32::from_bits(*b));
            (fa == 0.0 && fb == 0.0) || fa.to_bits() == fb.to_bits() || (fa.is_nan() && fb.is_nan())
        }
        (StoredCell::Float64(a), StoredCell::Float64(b)) => {
            let (fa, fb) = (f64::from_bits(*a), f64::from_bits(*b));
            (fa == 0.0 && fb == 0.0) || fa.to_bits() == fb.to_bits() || (fa.is_nan() && fb.is_nan())
        }
        (StoredCell::Decimal(a), StoredCell::Decimal(b)) => a == b,
        (StoredCell::Text(a), StoredCell::Text(b)) => a == b,
        _ => false,
    }
}

fn cmp_stored_cell_order(
    left: &StoredCell,
    right: &StoredCell,
    descending: bool,
    nulls_first: bool,
    distinguish_signed_zero: bool,
) -> std::cmp::Ordering {
    use std::cmp::Ordering;
    match (left, right) {
        (StoredCell::Null, StoredCell::Null) => Ordering::Equal,
        (StoredCell::Null, _) => {
            if nulls_first {
                Ordering::Less
            } else {
                Ordering::Greater
            }
        }
        (_, StoredCell::Null) => {
            if nulls_first {
                Ordering::Greater
            } else {
                Ordering::Less
            }
        }
        (a, b) => {
            let ord = match (a, b) {
                (StoredCell::Bool(x), StoredCell::Bool(y)) => x.cmp(y),
                (StoredCell::Signed(x), StoredCell::Signed(y)) => x.cmp(y),
                (StoredCell::Unsigned(x), StoredCell::Unsigned(y)) => x.cmp(y),
                (StoredCell::Float32(x), StoredCell::Float32(y)) => {
                    let (fx, fy) = (f32::from_bits(*x), f32::from_bits(*y));
                    if !distinguish_signed_zero && fx == 0.0 && fy == 0.0 {
                        Ordering::Equal
                    } else {
                        fx.total_cmp(&fy)
                    }
                }
                (StoredCell::Float64(x), StoredCell::Float64(y)) => {
                    let (fx, fy) = (f64::from_bits(*x), f64::from_bits(*y));
                    if !distinguish_signed_zero && fx == 0.0 && fy == 0.0 {
                        Ordering::Equal
                    } else {
                        fx.total_cmp(&fy)
                    }
                }
                (StoredCell::Decimal(x), StoredCell::Decimal(y)) => x.cmp(y),
                (StoredCell::Text(x), StoredCell::Text(y)) => x.cmp(y),
                _ => Ordering::Equal,
            };
            if descending {
                ord.reverse()
            } else {
                ord
            }
        }
    }
}

fn scalar_literal_to_stored_cell(
    lit: &velorix_core::view_plan::ScalarLiteralV1,
    target_type: &DataType,
) -> Result<StoredCell, String> {
    use velorix_core::view_plan::ScalarLiteralV1 as L;
    Ok(match lit {
        L::Null { .. } => StoredCell::Null,
        L::Boolean(v) => StoredCell::Bool(*v),
        L::Int8(v) => match target_type {
            DataType::Int8 | DataType::Int16 | DataType::Int32 | DataType::Int64 => {
                StoredCell::Signed(i64::from(*v))
            }
            _ => return Err("analytic window default literal type mismatch".into()),
        },
        L::Int16(v) => StoredCell::Signed(i64::from(*v)),
        L::Int32(v) => StoredCell::Signed(i64::from(*v)),
        L::Int64(v) => match target_type {
            DataType::Float64 => StoredCell::Float64((*v as f64).to_bits()),
            DataType::Float32 => StoredCell::Float32((*v as f32).to_bits()),
            DataType::UInt64 if *v >= 0 => StoredCell::Unsigned(*v as u64),
            DataType::UInt32 if *v >= 0 => StoredCell::Unsigned(*v as u64),
            DataType::UInt16 if *v >= 0 => StoredCell::Unsigned(*v as u64),
            DataType::UInt8 if *v >= 0 => StoredCell::Unsigned(*v as u64),
            _ => StoredCell::Signed(*v),
        },
        L::UInt8(v) => StoredCell::Unsigned(u64::from(*v)),
        L::UInt16(v) => StoredCell::Unsigned(u64::from(*v)),
        L::UInt32(v) => StoredCell::Unsigned(u64::from(*v)),
        L::UInt64(v) => StoredCell::Unsigned(*v),
        L::Float32 { canonical_bits } => StoredCell::Float32(*canonical_bits),
        L::Float64 { canonical_bits } => StoredCell::Float64(*canonical_bits),
        L::Decimal128 { unscaled, .. } => StoredCell::Decimal(unscaled.value()),
        L::Utf8 { value } => StoredCell::Text(value.clone()),
        L::Date32(v) => StoredCell::Signed(i64::from(*v)),
        L::TimestampNanosecond(v) => StoredCell::Signed(*v),
    })
}

fn stored_cell_as_i128(cell: &StoredCell) -> Option<i128> {
    match cell {
        StoredCell::Signed(v) => Some(i128::from(*v)),
        StoredCell::Unsigned(v) => Some(i128::from(*v)),
        StoredCell::Decimal(v) => Some(*v),
        _ => None,
    }
}

fn stored_cell_as_f64(cell: &StoredCell) -> Option<f64> {
    match cell {
        StoredCell::Signed(v) => Some(*v as f64),
        StoredCell::Unsigned(v) => Some(*v as f64),
        StoredCell::Float32(bits) => Some(f64::from(f32::from_bits(*bits))),
        StoredCell::Float64(bits) => Some(f64::from_bits(*bits)),
        _ => None,
    }
}

fn coerce_rank_cell(rank: u64, target_type: &DataType) -> Result<StoredCell, String> {
    Ok(match target_type {
        DataType::UInt64 => StoredCell::Unsigned(rank),
        DataType::Int64 => StoredCell::Signed(i64::try_from(rank).map_err(|_| "rank overflow")?),
        DataType::Int32 => {
            StoredCell::Signed(i64::from(i32::try_from(rank).map_err(|_| "rank overflow")?))
        }
        DataType::UInt32 => {
            StoredCell::Unsigned(u64::from(u32::try_from(rank).map_err(|_| "rank overflow")?))
        }
        _ => return Err("unsupported analytic rank output type".into()),
    })
}

#[allow(clippy::too_many_arguments)]
fn window_frame_slice(
    idx: usize,
    n: usize,
    frame: &velorix_core::view_plan::generic_dag::GenericDagWindowFrameV1,
    peer_starts: &[usize],
    peer_ends: &[usize],
    peer_groups: &[usize],
    group_ranges: &[(usize, usize)],
    order_by: &[velorix_core::view_plan::generic_dag::GenericDagOrderSpecV1],
    rows: &[(&Vec<u8>, &Vec<StoredCell>)],
) -> Option<(usize, usize)> {
    use velorix_core::view_plan::generic_dag::{
        GenericDagWindowBoundV1 as B, GenericDagWindowFrameUnitsV1 as U,
    };
    if n == 0 {
        return None;
    }
    let last = n - 1;
    let (start_i, end_i): (i128, i128) = match frame.units {
        U::Rows => {
            let s = match frame.start {
                B::UnboundedPreceding => 0,
                B::Preceding { offset } => (idx as i128) - (offset as i128),
                B::CurrentRow => idx as i128,
                B::Following { offset } => (idx as i128) + (offset as i128),
                B::UnboundedFollowing => last as i128,
            };
            let e = match frame.end {
                B::UnboundedPreceding => 0,
                B::Preceding { offset } => (idx as i128) - (offset as i128),
                B::CurrentRow => idx as i128,
                B::Following { offset } => (idx as i128) + (offset as i128),
                B::UnboundedFollowing => last as i128,
            };
            (s, e)
        }
        U::Groups => {
            let g = peer_groups[idx] as i128;
            let last_g = group_ranges.len().saturating_sub(1) as i128;
            let sg = match frame.start {
                B::UnboundedPreceding => 0,
                B::Preceding { offset } => g - (offset as i128),
                B::CurrentRow => g,
                B::Following { offset } => g + (offset as i128),
                B::UnboundedFollowing => last_g,
            };
            let eg = match frame.end {
                B::UnboundedPreceding => 0,
                B::Preceding { offset } => g - (offset as i128),
                B::CurrentRow => g,
                B::Following { offset } => g + (offset as i128),
                B::UnboundedFollowing => last_g,
            };
            let csg = sg.max(0);
            let ceg = eg.min(last_g);
            if csg > ceg || group_ranges.is_empty() {
                return None;
            }
            return Some((group_ranges[csg as usize].0, group_ranges[ceg as usize].1));
        }
        U::Range => {
            let has_offset = matches!(frame.start, B::Preceding { .. } | B::Following { .. })
                || matches!(frame.end, B::Preceding { .. } | B::Following { .. });
            if !has_offset {
                let s = match frame.start {
                    B::UnboundedPreceding => 0,
                    B::CurrentRow => peer_starts[idx] as i128,
                    B::UnboundedFollowing => last as i128,
                    _ => return None,
                };
                let e = match frame.end {
                    B::UnboundedPreceding => 0,
                    B::CurrentRow => peer_ends[idx] as i128,
                    B::UnboundedFollowing => last as i128,
                    _ => return None,
                };
                (s, e)
            } else {
                let [spec] = order_by else {
                    return None;
                };
                let cur_cell = &rows[idx].1[spec.ordinal];
                let Some(cur_val) = stored_cell_as_i128(cur_cell) else {
                    let s = match frame.start {
                        B::UnboundedPreceding => 0,
                        _ => peer_starts[idx] as i128,
                    };
                    let e = match frame.end {
                        B::UnboundedFollowing => last as i128,
                        _ => peer_ends[idx] as i128,
                    };
                    return Some((s as usize, e as usize));
                };
                let lo_val = match frame.start {
                    B::UnboundedPreceding => None,
                    B::CurrentRow => Some(cur_val),
                    B::Preceding { offset } => Some(if spec.descending {
                        cur_val.saturating_add(i128::from(offset))
                    } else {
                        cur_val.saturating_sub(i128::from(offset))
                    }),
                    B::Following { offset } => Some(if spec.descending {
                        cur_val.saturating_sub(i128::from(offset))
                    } else {
                        cur_val.saturating_add(i128::from(offset))
                    }),
                    B::UnboundedFollowing => return None,
                };
                let hi_val = match frame.end {
                    B::UnboundedPreceding => return None,
                    B::CurrentRow => Some(cur_val),
                    B::Preceding { offset } => Some(if spec.descending {
                        cur_val.saturating_add(i128::from(offset))
                    } else {
                        cur_val.saturating_sub(i128::from(offset))
                    }),
                    B::Following { offset } => Some(if spec.descending {
                        cur_val.saturating_sub(i128::from(offset))
                    } else {
                        cur_val.saturating_add(i128::from(offset))
                    }),
                    B::UnboundedFollowing => None,
                };
                let mut first = None;
                let mut last_hit = None;
                for (pos, (_, cells)) in rows.iter().enumerate() {
                    let Some(v) = stored_cell_as_i128(&cells[spec.ordinal]) else {
                        continue;
                    };
                    let ok = if spec.descending {
                        lo_val.is_none_or(|lo| v <= lo) && hi_val.is_none_or(|hi| v >= hi)
                    } else {
                        lo_val.is_none_or(|lo| v >= lo) && hi_val.is_none_or(|hi| v <= hi)
                    };
                    if ok {
                        if first.is_none() {
                            first = Some(pos);
                        }
                        last_hit = Some(pos);
                    }
                }
                return match (first, last_hit) {
                    (Some(s), Some(e)) => Some((s, e)),
                    _ => None,
                };
            }
        }
    };
    let clamped_s = start_i.max(0);
    let clamped_e = end_i.min(last as i128);
    if clamped_s > clamped_e {
        None
    } else {
        Some((clamped_s as usize, clamped_e as usize))
    }
}

fn eval_window_agg_slice(
    func: &velorix_core::view_plan::generic_dag::GenericDagAnalyticFuncV1,
    rows: &[(&Vec<u8>, &Vec<StoredCell>)],
    slice: Option<(usize, usize)>,
    input_schema: &SchemaRef,
    output_type: &DataType,
) -> Result<StoredCell, String> {
    use arrow::datatypes::i256;
    use velorix_core::view_plan::generic_dag::GenericDagAnalyticFuncV1 as F;
    let Some((start, end)) = slice else {
        return Ok(match func {
            F::Count { .. } => coerce_rank_cell(0, output_type)?,
            _ => StoredCell::Null,
        });
    };
    let range = &rows[start..=end];
    match func {
        F::FirstValue {
            input,
            ignore_nulls,
        } => Ok(if *ignore_nulls {
            range
                .iter()
                .map(|(_, cells)| &cells[*input])
                .find(|c| !matches!(c, StoredCell::Null))
                .cloned()
                .unwrap_or(StoredCell::Null)
        } else {
            range
                .first()
                .map_or(StoredCell::Null, |(_, cells)| cells[*input].clone())
        }),
        F::LastValue {
            input,
            ignore_nulls,
        } => Ok(if *ignore_nulls {
            range
                .iter()
                .rev()
                .map(|(_, cells)| &cells[*input])
                .find(|c| !matches!(c, StoredCell::Null))
                .cloned()
                .unwrap_or(StoredCell::Null)
        } else {
            range
                .last()
                .map_or(StoredCell::Null, |(_, cells)| cells[*input].clone())
        }),
        F::NthValue {
            input,
            n,
            ignore_nulls,
        } => {
            let offset = usize::try_from(n.saturating_sub(1)).unwrap_or(usize::MAX);
            Ok(if *ignore_nulls {
                range
                    .iter()
                    .map(|(_, cells)| &cells[*input])
                    .filter(|c| !matches!(c, StoredCell::Null))
                    .nth(offset)
                    .cloned()
                    .unwrap_or(StoredCell::Null)
            } else {
                range
                    .get(offset)
                    .map_or(StoredCell::Null, |(_, cells)| cells[*input].clone())
            })
        }
        F::Count { input } => {
            let count = match input {
                None => range.len() as u64,
                Some(ord) => range
                    .iter()
                    .filter(|(_, cells)| !matches!(cells[*ord], StoredCell::Null))
                    .count() as u64,
            };
            coerce_rank_cell(count, output_type)
        }
        F::Min { input } => {
            let mut best: Option<&StoredCell> = None;
            for (_, cells) in range {
                let c = &cells[*input];
                if matches!(c, StoredCell::Null) {
                    continue;
                }
                if best.is_none_or(|b| {
                    cmp_stored_cell_order(c, b, false, false, false) == std::cmp::Ordering::Less
                }) {
                    best = Some(c);
                }
            }
            Ok(best.cloned().unwrap_or(StoredCell::Null))
        }
        F::Max { input } => {
            let mut best: Option<&StoredCell> = None;
            for (_, cells) in range {
                let c = &cells[*input];
                if matches!(c, StoredCell::Null) {
                    continue;
                }
                if best.is_none_or(|b| {
                    cmp_stored_cell_order(c, b, false, false, false) == std::cmp::Ordering::Greater
                }) {
                    best = Some(c);
                }
            }
            Ok(best.cloned().unwrap_or(StoredCell::Null))
        }
        F::Sum { input } => {
            let mut saw = false;
            match output_type {
                DataType::Float64 => {
                    let mut sum = 0.0_f64;
                    for (_, cells) in range {
                        let c = &cells[*input];
                        if matches!(c, StoredCell::Null) {
                            continue;
                        }
                        sum +=
                            stored_cell_as_f64(c).ok_or("invalid float input for analytic SUM")?;
                        saw = true;
                    }
                    Ok(if saw {
                        StoredCell::Float64(sum.to_bits())
                    } else {
                        StoredCell::Null
                    })
                }
                DataType::Float32 => {
                    let mut sum = 0.0_f32;
                    for (_, cells) in range {
                        let c = &cells[*input];
                        if matches!(c, StoredCell::Null) {
                            continue;
                        }
                        sum += stored_cell_as_f64(c)
                            .ok_or("invalid float input for analytic SUM")?
                            as f32;
                        saw = true;
                    }
                    Ok(if saw {
                        StoredCell::Float32(sum.to_bits())
                    } else {
                        StoredCell::Null
                    })
                }
                DataType::Decimal128(_, _) => {
                    let mut sum = 0_i128;
                    for (_, cells) in range {
                        let c = &cells[*input];
                        if matches!(c, StoredCell::Null) {
                            continue;
                        }
                        let v = stored_cell_as_i128(c)
                            .ok_or("invalid decimal input for analytic SUM")?;
                        sum = sum.checked_add(v).ok_or("analytic decimal SUM overflow")?;
                        saw = true;
                    }
                    Ok(if saw {
                        StoredCell::Decimal(sum)
                    } else {
                        StoredCell::Null
                    })
                }
                DataType::UInt8 | DataType::UInt16 | DataType::UInt32 | DataType::UInt64 => {
                    let mut sum = 0_u128;
                    for (_, cells) in range {
                        let c = &cells[*input];
                        if matches!(c, StoredCell::Null) {
                            continue;
                        }
                        let v =
                            stored_cell_as_i128(c).ok_or("invalid uint input for analytic SUM")?;
                        sum = sum
                            .checked_add(u128::try_from(v).map_err(|_| "analytic uint overflow")?)
                            .ok_or("analytic uint SUM overflow")?;
                        saw = true;
                    }
                    Ok(if saw {
                        StoredCell::Unsigned(
                            u64::try_from(sum).map_err(|_| "analytic uint64 SUM overflow")?,
                        )
                    } else {
                        StoredCell::Null
                    })
                }
                _ => {
                    let mut sum = 0_i128;
                    for (_, cells) in range {
                        let c = &cells[*input];
                        if matches!(c, StoredCell::Null) {
                            continue;
                        }
                        let v =
                            stored_cell_as_i128(c).ok_or("invalid int input for analytic SUM")?;
                        sum = sum.checked_add(v).ok_or("analytic int SUM overflow")?;
                        saw = true;
                    }
                    Ok(if saw {
                        StoredCell::Signed(
                            i64::try_from(sum).map_err(|_| "analytic int64 SUM overflow")?,
                        )
                    } else {
                        StoredCell::Null
                    })
                }
            }
        }
        F::Avg { input } => {
            let mut count = 0_i128;
            let input_type = input_schema.field(*input).data_type();
            match output_type {
                DataType::Decimal128(_, out_scale) => {
                    let in_scale = match input_type {
                        DataType::Decimal128(_, s) => *s,
                        _ => *out_scale,
                    };
                    let mut sum = i256::ZERO;
                    for (_, cells) in range {
                        let c = &cells[*input];
                        if matches!(c, StoredCell::Null) {
                            continue;
                        }
                        let v = stored_cell_as_i128(c)
                            .ok_or("invalid decimal input for analytic AVG")?;
                        sum = sum
                            .checked_add(i256::from_i128(v))
                            .ok_or("analytic decimal AVG overflow")?;
                        count += 1;
                    }
                    if count == 0 {
                        return Ok(StoredCell::Null);
                    }
                    let scale_delta = i32::from(*out_scale) - i32::from(in_scale);
                    let scaled = if scale_delta > 0 {
                        let factor = 10_i128
                            .checked_pow(scale_delta as u32)
                            .ok_or("analytic decimal AVG scale overflow")?;
                        sum.checked_mul(i256::from_i128(factor))
                            .ok_or("analytic decimal AVG scale overflow")?
                    } else if scale_delta < 0 {
                        let factor = 10_i128
                            .checked_pow((-scale_delta) as u32)
                            .ok_or("analytic decimal AVG scale overflow")?;
                        sum.checked_div(i256::from_i128(factor))
                            .ok_or("analytic decimal AVG scale overflow")?
                    } else {
                        sum
                    };
                    let avg = scaled
                        .checked_div(i256::from_i128(count))
                        .and_then(|v| v.to_i128())
                        .ok_or("analytic decimal AVG overflow")?;
                    Ok(StoredCell::Decimal(avg))
                }
                _ if matches!(
                    input_type,
                    DataType::Int8
                        | DataType::Int16
                        | DataType::Int32
                        | DataType::Int64
                        | DataType::UInt8
                        | DataType::UInt16
                        | DataType::UInt32
                        | DataType::UInt64
                ) =>
                {
                    let mut sum = 0_i128;
                    for (_, cells) in range {
                        let c = &cells[*input];
                        if matches!(c, StoredCell::Null) {
                            continue;
                        }
                        let v = stored_cell_as_i128(c)
                            .ok_or("invalid integer input for analytic AVG")?;
                        sum = sum.checked_add(v).ok_or("analytic integer AVG overflow")?;
                        count += 1;
                    }
                    if count == 0 {
                        Ok(StoredCell::Null)
                    } else {
                        Ok(StoredCell::Float64(
                            super::exact_integer_avg::exact_integer_avg(sum, count).to_bits(),
                        ))
                    }
                }
                _ => {
                    let mut sum = 0.0_f64;
                    for (_, cells) in range {
                        let c = &cells[*input];
                        if matches!(c, StoredCell::Null) {
                            continue;
                        }
                        sum += stored_cell_as_f64(c)
                            .ok_or("invalid numeric input for analytic AVG")?;
                        count += 1;
                    }
                    if count == 0 {
                        Ok(StoredCell::Null)
                    } else {
                        Ok(StoredCell::Float64((sum / (count as f64)).to_bits()))
                    }
                }
            }
        }
        F::RowNumber
        | F::Rank
        | F::DenseRank
        | F::Ntile { .. }
        | F::PercentRank
        | F::CumeDist
        | F::Lag { .. }
        | F::Lead { .. } => Err("non-frame analytic function passed to slice evaluator".into()),
    }
}

fn eval_analytic_window_bag(
    input_bag: &RowBag,
    dirty_partitions: Option<&BTreeSet<Vec<u8>>>,
    windows: &[velorix_core::view_plan::generic_dag::GenericDagWindowExprV1],
    input_schema: &SchemaRef,
    output_schema: &SchemaRef,
    limits: super::RuntimeResourceLimits,
) -> Result<ChangeBatch, String> {
    use velorix_core::view_plan::generic_dag::GenericDagAnalyticFuncV1 as F;
    let in_len = input_schema.fields().len();
    let total_expanded: u128 = input_bag.values().try_fold(0_u128, |acc, row| {
        acc.checked_add(u128::try_from(row.count).map_err(|_| "negative bag multiplicity")?)
            .ok_or("analytic window expansion overflow")
    })?;
    if total_expanded > limits.max_expansion_rows as u128 {
        return Err("analytic window expansion row limit".into());
    }
    let total_n = total_expanded as usize;
    let mut expanded: Vec<(&Vec<u8>, &Vec<StoredCell>)> = Vec::with_capacity(total_n);
    for (rk, row) in input_bag {
        for _ in 0..row.count {
            expanded.push((rk, &row.cells));
        }
    }
    // Filter to dirty partitions only when all windows share identical partition_by.
    let shared_pb = windows
        .first()
        .filter(|first| windows.iter().all(|w| w.partition_by == first.partition_by))
        .map(|w| w.partition_by.as_slice());
    if let (Some(pb), Some(dirty)) = (shared_pb, dirty_partitions) {
        expanded.retain(|(_, cells)| dirty.contains(&encode_partition_key_cells(cells, pb)));
    }
    if expanded.is_empty() {
        return ChangeBatch::new(
            RecordBatch::new_empty(output_schema.clone()),
            Int64Array::from(Vec::<i64>::new()),
        );
    }

    // Assign stable row instance indices for combining multiple window specs.
    let n = expanded.len();
    let mut win_outputs: Vec<Vec<StoredCell>> = vec![Vec::with_capacity(n); windows.len()];
    for (w_idx, window) in windows.iter().enumerate() {
        let mut results = vec![StoredCell::Null; n];
        let mut partitions: BTreeMap<Vec<u8>, Vec<usize>> = BTreeMap::new();
        for (inst_idx, (_, cells)) in expanded.iter().enumerate() {
            let pk = encode_partition_key_cells(cells, &window.partition_by);
            partitions.entry(pk).or_default().push(inst_idx);
        }
        let out_field = output_schema.field(in_len + w_idx);
        // LIMIT selects a prefix of the same Arrow total order used by
        // ordered_output_page. SQL peers and aggregate comparisons still
        // treat signed zeros as equal.
        let limit_rank = matches!(window.func, F::RowNumber)
            && window.partition_by.is_empty()
            && out_field.name().starts_with("__velorix_lim_rn_");
        for indices in partitions.into_values() {
            let mut order = indices;
            order.sort_by(|&a, &b| {
                let (ka, ca) = expanded[a];
                let (kb, cb) = expanded[b];
                for spec in &window.order_by {
                    let ord = cmp_stored_cell_order(
                        &ca[spec.ordinal],
                        &cb[spec.ordinal],
                        spec.descending,
                        spec.nulls_first,
                        limit_rank,
                    );
                    if ord != std::cmp::Ordering::Equal {
                        return ord;
                    }
                }
                ka.cmp(kb)
            });
            let p_len = order.len();
            let p_rows: Vec<(&Vec<u8>, &Vec<StoredCell>)> =
                order.iter().map(|&i| expanded[i]).collect();
            let mut peer_starts = vec![0usize; p_len];
            let mut peer_ends = vec![0usize; p_len];
            let mut peer_groups = vec![0usize; p_len];
            let mut group_ranges = Vec::<(usize, usize)>::new();
            let is_peer = |i: usize, j: usize| -> bool {
                window.order_by.iter().all(|spec| {
                    eq_stored_cell_sql(&p_rows[i].1[spec.ordinal], &p_rows[j].1[spec.ordinal])
                })
            };
            let mut g_start = 0usize;
            let mut g_idx = 0usize;
            while g_start < p_len {
                let mut g_end = g_start;
                while g_end + 1 < p_len && is_peer(g_start, g_end + 1) {
                    g_end += 1;
                }
                for pos in g_start..=g_end {
                    peer_starts[pos] = g_start;
                    peer_ends[pos] = g_end;
                    peer_groups[pos] = g_idx;
                }
                group_ranges.push((g_start, g_end));
                g_start = g_end + 1;
                g_idx += 1;
            }
            for pos in 0..p_len {
                let val = match &window.func {
                    F::RowNumber => coerce_rank_cell((pos + 1) as u64, out_field.data_type())?,
                    F::Rank => {
                        coerce_rank_cell((peer_starts[pos] + 1) as u64, out_field.data_type())?
                    }
                    F::DenseRank => {
                        coerce_rank_cell((peer_groups[pos] + 1) as u64, out_field.data_type())?
                    }
                    F::Ntile { buckets } => {
                        let b = (*buckets).max(1) as usize;
                        let q = p_len / b;
                        let r = p_len % b;
                        let bucket = if pos < r * (q + 1) {
                            pos / (q + 1) + 1
                        } else {
                            r + (pos - r * (q + 1)) / q.max(1) + 1
                        };
                        coerce_rank_cell(bucket as u64, out_field.data_type())?
                    }
                    F::PercentRank => {
                        let v = if p_len <= 1 {
                            0.0_f64
                        } else {
                            (peer_starts[pos] as f64) / ((p_len - 1) as f64)
                        };
                        StoredCell::Float64(v.to_bits())
                    }
                    F::CumeDist => {
                        let v = ((peer_ends[pos] + 1) as f64) / (p_len as f64);
                        StoredCell::Float64(v.to_bits())
                    }
                    F::Lag {
                        input,
                        offset,
                        default_value,
                        ignore_nulls,
                    } => {
                        let target = if *offset == 0 {
                            Some(pos)
                        } else if *ignore_nulls {
                            let mut rem = *offset;
                            let mut cur = pos;
                            loop {
                                if cur == 0 {
                                    break None;
                                }
                                cur -= 1;
                                if !matches!(p_rows[cur].1[*input], StoredCell::Null) {
                                    rem -= 1;
                                    if rem == 0 {
                                        break Some(cur);
                                    }
                                }
                            }
                        } else {
                            usize::try_from(*offset)
                                .ok()
                                .and_then(|o| pos.checked_sub(o))
                        };
                        match target {
                            Some(t) => p_rows[t].1[*input].clone(),
                            None => match default_value {
                                Some(lit) => {
                                    scalar_literal_to_stored_cell(lit, out_field.data_type())?
                                }
                                None => StoredCell::Null,
                            },
                        }
                    }
                    F::Lead {
                        input,
                        offset,
                        default_value,
                        ignore_nulls,
                    } => {
                        let target = if *offset == 0 {
                            Some(pos)
                        } else if *ignore_nulls {
                            let mut rem = *offset;
                            let mut cur = pos;
                            loop {
                                if cur + 1 >= p_len {
                                    break None;
                                }
                                cur += 1;
                                if !matches!(p_rows[cur].1[*input], StoredCell::Null) {
                                    rem -= 1;
                                    if rem == 0 {
                                        break Some(cur);
                                    }
                                }
                            }
                        } else {
                            usize::try_from(*offset)
                                .ok()
                                .and_then(|o| pos.checked_add(o))
                                .filter(|&t| t < p_len)
                        };
                        match target {
                            Some(t) => p_rows[t].1[*input].clone(),
                            None => match default_value {
                                Some(lit) => {
                                    scalar_literal_to_stored_cell(lit, out_field.data_type())?
                                }
                                None => StoredCell::Null,
                            },
                        }
                    }
                    _ => {
                        let slice = window_frame_slice(
                            pos,
                            p_len,
                            &window.frame,
                            &peer_starts,
                            &peer_ends,
                            &peer_groups,
                            &group_ranges,
                            &window.order_by,
                            &p_rows,
                        );
                        eval_window_agg_slice(
                            &window.func,
                            &p_rows,
                            slice,
                            input_schema,
                            out_field.data_type(),
                        )?
                    }
                };
                results[order[pos]] = val;
            }
        }
        win_outputs[w_idx] = results;
    }

    let mut folded: BTreeMap<Vec<u8>, (Vec<StoredCell>, i64)> = BTreeMap::new();
    for (inst_idx, (_, base_cells)) in expanded.iter().enumerate() {
        let mut cells = Vec::with_capacity(in_len + windows.len());
        cells.extend(base_cells.iter().cloned());
        for w_out in &win_outputs {
            cells.push(w_out[inst_idx].clone());
        }
        let key = encode_cells_key(&cells, &(0..cells.len()).collect::<Vec<_>>(), false);
        let entry = folded.entry(key).or_insert((cells, 0));
        entry.1 = entry
            .1
            .checked_add(1)
            .ok_or("analytic window output weight overflow")?;
    }
    let out_rows: Vec<(Vec<StoredCell>, i64)> = folded.into_values().collect();
    let mut columns = Vec::with_capacity(output_schema.fields().len());
    for (col_idx, field) in output_schema.fields().iter().enumerate() {
        let mut scalars = Vec::with_capacity(out_rows.len());
        for (cells, _) in &out_rows {
            scalars.push(load_cell(&cells[col_idx], field)?);
        }
        columns.push(scalar_array(&scalars, field)?);
    }
    let weights: Vec<i64> = out_rows.iter().map(|(_, w)| *w).collect();
    let batch = RecordBatch::try_new(output_schema.clone(), columns).map_err(|e| e.to_string())?;
    ChangeBatch::new(batch, Int64Array::from(weights))
}

fn diff_change_batches(
    before: &ChangeBatch,
    after: &ChangeBatch,
    output_schema: &SchemaRef,
) -> Result<ChangeBatch, String> {
    let mut net: BTreeMap<Vec<u8>, (Vec<StoredCell>, i128)> = BTreeMap::new();
    let add_batch = |batch: &ChangeBatch,
                     sign: i128,
                     net: &mut BTreeMap<Vec<u8>, (Vec<StoredCell>, i128)>|
     -> Result<(), String> {
        for r in 0..batch.rows.num_rows() {
            let key = row_key(&batch.rows, r)?;
            let cells = batch
                .rows
                .columns()
                .iter()
                .map(|a| arrow_scalar(a.as_ref(), r).map(store_cell))
                .collect::<Result<Vec<_>, _>>()?;
            let entry = net.entry(key).or_insert((cells, 0));
            let delta = sign
                .checked_mul(i128::from(batch.weights.value(r)))
                .ok_or("analytic window diff overflow")?;
            entry.1 = entry
                .1
                .checked_add(delta)
                .ok_or("analytic window diff overflow")?;
        }
        Ok(())
    };
    add_batch(before, -1, &mut net)?;
    add_batch(after, 1, &mut net)?;
    let out_rows: Vec<(Vec<StoredCell>, i64)> = net
        .into_values()
        .filter(|(_, w)| *w != 0)
        .map(|(cells, w)| {
            Ok((
                cells,
                i64::try_from(w).map_err(|_| "analytic window diff weight overflow")?,
            ))
        })
        .collect::<Result<Vec<_>, String>>()?;
    if out_rows.is_empty() {
        return ChangeBatch::new(
            RecordBatch::new_empty(output_schema.clone()),
            Int64Array::from(Vec::<i64>::new()),
        );
    }
    let mut columns = Vec::with_capacity(output_schema.fields().len());
    for (col_idx, field) in output_schema.fields().iter().enumerate() {
        let mut scalars = Vec::with_capacity(out_rows.len());
        for (cells, _) in &out_rows {
            scalars.push(load_cell(&cells[col_idx], field)?);
        }
        columns.push(scalar_array(&scalars, field)?);
    }
    let weights: Vec<i64> = out_rows.iter().map(|(_, w)| *w).collect();
    let batch = RecordBatch::try_new(output_schema.clone(), columns).map_err(|e| e.to_string())?;
    ChangeBatch::new(batch, Int64Array::from(weights))
}

fn stage_analytic_window_node(
    incoming: &[ChangeBatch],
    windows: &[velorix_core::view_plan::generic_dag::GenericDagWindowExprV1],
    input_schema: &SchemaRef,
    output_schema: &SchemaRef,
    input_bag: &mut RowBag,
    limits: super::RuntimeResourceLimits,
) -> Result<ChangeBatch, String> {
    if incoming.is_empty() {
        return ChangeBatch::new(
            RecordBatch::new_empty(output_schema.clone()),
            Int64Array::from(Vec::<i64>::new()),
        );
    }
    let shared_pb = windows
        .first()
        .filter(|first| windows.iter().all(|w| w.partition_by == first.partition_by))
        .map(|w| w.partition_by.as_slice());
    let dirty_partitions = if let Some(pb) = shared_pb {
        let mut dirty = BTreeSet::new();
        for batch in incoming {
            for r in 0..batch.rows.num_rows() {
                let cells = batch
                    .rows
                    .columns()
                    .iter()
                    .map(|a| arrow_scalar(a.as_ref(), r).map(store_cell))
                    .collect::<Result<Vec<_>, _>>()?;
                dirty.insert(encode_partition_key_cells(&cells, pb));
            }
        }
        Some(dirty)
    } else {
        None
    };
    let before = eval_analytic_window_bag(
        input_bag,
        dirty_partitions.as_ref(),
        windows,
        input_schema,
        output_schema,
        limits,
    )?;
    apply_bag(input_bag, incoming, limits)?;
    let after = eval_analytic_window_bag(
        input_bag,
        dirty_partitions.as_ref(),
        windows,
        input_schema,
        output_schema,
        limits,
    )?;
    diff_change_batches(&before, &after, output_schema)
}

#[derive(Clone, Debug, Default, Eq, PartialEq)]
struct WatermarkGateState {
    held_by_end: BTreeMap<i64, RowBag>,
    released_by_end: BTreeMap<i64, RowBag>,
}

#[derive(Clone, Debug, Default, Eq, PartialEq, serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct StoredWatermarkGateState {
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    held_by_end: BTreeMap<i64, Vec<StoredRow>>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    released_by_end: BTreeMap<i64, Vec<StoredRow>>,
}

fn effective_gate_watermark(
    event_frontiers: &[InputEventTimeFrontier],
    watermark_sources: &[String],
    lateness_allowance_ns: i64,
) -> Option<i64> {
    let mut overall_min: Option<i64> = None;
    for src in watermark_sources {
        let src_min = event_frontiers
            .iter()
            .filter(|f| &f.relation_id == src)
            .map(|f| f.watermark_ns)
            .min()?;
        overall_min = Some(match overall_min {
            Some(prev) => prev.min(src_min),
            None => src_min,
        });
    }
    overall_min.map(|wm| wm.saturating_sub(lateness_allowance_ns.max(0)))
}

fn eval_event_time_window_assign(
    input: &ChangeBatch,
    time_ordinal: usize,
    kind: velorix_core::view_plan::generic_dag::GenericDagWindowKindV1,
    output_schema: &SchemaRef,
    limits: super::RuntimeResourceLimits,
) -> Result<ChangeBatch, String> {
    use velorix_core::view_plan::generic_dag::GenericDagWindowKindV1 as K;
    let mut out_rows: Vec<(Vec<StoredCell>, i64)> = Vec::new();
    let in_cols = input.rows.num_columns();
    for r in 0..input.rows.num_rows() {
        let ts_cell = store_cell(arrow_scalar(input.rows.column(time_ordinal).as_ref(), r)?);
        let ts = match ts_cell {
            StoredCell::Null => continue,
            StoredCell::Signed(v) => i128::from(v),
            _ => return Err("event-time column must be TimestampNanosecond or Int64".into()),
        };
        let weight = input.weights.value(r);
        let base_cells: Vec<StoredCell> = (0..in_cols)
            .map(|c| arrow_scalar(input.rows.column(c).as_ref(), r).map(store_cell))
            .collect::<Result<Vec<_>, _>>()?;
        let windows: Vec<(i64, i64)> = match kind {
            K::Tumble { size_ns } => {
                let size = i128::from(size_ns);
                if size <= 0 {
                    return Err("TUMBLE size must be positive".into());
                }
                let start = ts
                    .div_euclid(size)
                    .checked_mul(size)
                    .ok_or("TUMBLE window start overflow")?;
                let end = start
                    .checked_add(size)
                    .ok_or("TUMBLE window end overflow")?;
                vec![(
                    i64::try_from(start).map_err(|_| "TUMBLE window start out of i64 range")?,
                    i64::try_from(end).map_err(|_| "TUMBLE window end out of i64 range")?,
                )]
            }
            K::Hop { slide_ns, size_ns } => {
                let slide = i128::from(slide_ns);
                let size = i128::from(size_ns);
                if slide <= 0 || size <= 0 {
                    return Err("HOP slide and size must be positive".into());
                }
                let last_start = ts
                    .div_euclid(slide)
                    .checked_mul(slide)
                    .ok_or("HOP window start overflow")?;
                let mut ws = Vec::new();
                let mut cur = last_start;
                loop {
                    let end = cur.checked_add(size).ok_or("HOP window end overflow")?;
                    if end <= ts {
                        break;
                    }
                    ws.push((
                        i64::try_from(cur).map_err(|_| "HOP window start out of i64 range")?,
                        i64::try_from(end).map_err(|_| "HOP window end out of i64 range")?,
                    ));
                    if ws.len() as i128
                        > velorix_core::view_plan::generic_dag::NATIVE_DAG_MAX_HOP_FANOUT
                    {
                        return Err("HOP fanout exceeds maximum of 1024 windows per row".into());
                    }
                    cur = cur.checked_sub(slide).ok_or("HOP window step underflow")?;
                }
                ws.reverse();
                ws
            }
            K::Cumulate { step_ns, size_ns } => {
                let step = i128::from(step_ns);
                let size = i128::from(size_ns);
                if step <= 0 || size <= 0 || size < step {
                    return Err("CUMULATE requires positive step and size >= step".into());
                }
                let win_start = ts
                    .div_euclid(size)
                    .checked_mul(size)
                    .ok_or("CUMULATE window start overflow")?;
                let max_end = win_start
                    .checked_add(size)
                    .ok_or("CUMULATE window end overflow")?;
                let first_offset = (ts - win_start).div_euclid(step) + 1;
                let mut cur_end = win_start
                    .checked_add(first_offset.checked_mul(step).ok_or("CUMULATE overflow")?)
                    .ok_or("CUMULATE window end overflow")?;
                let start_i64 =
                    i64::try_from(win_start).map_err(|_| "CUMULATE window start out of range")?;
                let max_end_i64 =
                    i64::try_from(max_end).map_err(|_| "CUMULATE window end out of range")?;
                let mut ws = Vec::new();
                while cur_end <= max_end {
                    ws.push((
                        start_i64,
                        i64::try_from(cur_end).map_err(|_| "CUMULATE window end out of range")?,
                    ));
                    if ws.len() as i128
                        > velorix_core::view_plan::generic_dag::NATIVE_DAG_MAX_HOP_FANOUT
                    {
                        return Err(
                            "CUMULATE fanout exceeds maximum of 1024 windows per row".into()
                        );
                    }
                    cur_end = cur_end.checked_add(step).ok_or("CUMULATE overflow")?;
                }
                if ws.last().is_none_or(|&(_, e)| e < max_end_i64) {
                    ws.push((start_i64, max_end_i64));
                }
                ws
            }
        };
        if out_rows.len().saturating_add(windows.len()) > limits.max_expansion_rows {
            return Err("event-time window expansion row limit".into());
        }
        for (start, end) in windows {
            let mut cells = Vec::with_capacity(in_cols + 2);
            cells.extend(base_cells.iter().cloned());
            cells.push(StoredCell::Signed(start));
            cells.push(StoredCell::Signed(end));
            out_rows.push((cells, weight));
        }
    }
    if out_rows.is_empty() {
        return ChangeBatch::new(
            RecordBatch::new_empty(output_schema.clone()),
            Int64Array::from(Vec::<i64>::new()),
        );
    }
    let mut columns = Vec::with_capacity(output_schema.fields().len());
    for (col_idx, field) in output_schema.fields().iter().enumerate() {
        let mut scalars = Vec::with_capacity(out_rows.len());
        for (cells, _) in &out_rows {
            scalars.push(load_cell(&cells[col_idx], field)?);
        }
        columns.push(scalar_array(&scalars, field)?);
    }
    let weights: Vec<i64> = out_rows.iter().map(|(_, w)| *w).collect();
    let batch = RecordBatch::try_new(output_schema.clone(), columns).map_err(|e| e.to_string())?;
    ChangeBatch::new(batch, Int64Array::from(weights))
}

fn apply_row_to_bag(
    bag: &mut RowBag,
    key: Vec<u8>,
    cells: Vec<StoredCell>,
    delta: i64,
) -> Result<(), String> {
    let next = i128::from(bag.get(&key).map_or(0, |r| r.count))
        .checked_add(i128::from(delta))
        .ok_or("watermark gate weight overflow")?;
    if next < 0 {
        return Err("watermark gate retraction underflow".into());
    }
    if next == 0 {
        bag.remove(&key);
    } else {
        bag.insert(
            key,
            StoredRow {
                cells,
                count: i64::try_from(next).map_err(|_| "watermark gate weight overflow")?,
            },
        );
    }
    Ok(())
}

fn watermark_gate_row_count(state: &WatermarkGateState) -> usize {
    let held: usize = state.held_by_end.values().map(BTreeMap::len).sum();
    let released: usize = state.released_by_end.values().map(BTreeMap::len).sum();
    held.saturating_add(released)
}

fn prune_watermark_gate_released(
    state: &mut WatermarkGateState,
    effective_wm: Option<i64>,
    correction_horizon_ns: Option<i64>,
) {
    let (Some(wm), Some(horizon)) = (effective_wm, correction_horizon_ns) else {
        return;
    };
    let cutoff = wm.saturating_sub(horizon.max(0));
    state.released_by_end.retain(|&end, _| end > cutoff);
}

fn stage_watermark_gate_insert(
    incoming: &[ChangeBatch],
    window_end_ordinal: usize,
    effective_wm: Option<i64>,
    correction_horizon_ns: Option<i64>,
    state: &mut WatermarkGateState,
    limits: super::RuntimeResourceLimits,
) -> Result<Vec<(Vec<StoredCell>, i64)>, String> {
    let mut emitted = Vec::new();
    for batch in incoming {
        for r in 0..batch.rows.num_rows() {
            let key = row_key(&batch.rows, r)?;
            let cells: Vec<StoredCell> = batch
                .rows
                .columns()
                .iter()
                .map(|a| arrow_scalar(a.as_ref(), r).map(store_cell))
                .collect::<Result<Vec<_>, _>>()?;
            let end = match cells[window_end_ordinal] {
                StoredCell::Signed(v) => v,
                _ => {
                    return Err(
                        "watermark gate window_end must be TimestampNanosecond or Int64".into(),
                    )
                }
            };
            let weight = batch.weights.value(r);
            if effective_wm.is_some_and(|wm| end <= wm) {
                let beyond_horizon = matches!(
                    (effective_wm, correction_horizon_ns),
                    (Some(wm), Some(horizon)) if end <= wm.saturating_sub(horizon.max(0))
                );
                if !beyond_horizon {
                    let bag = state.released_by_end.entry(end).or_default();
                    apply_row_to_bag(bag, key, cells.clone(), weight)?;
                    if bag.is_empty() {
                        state.released_by_end.remove(&end);
                    }
                }
                emitted.push((cells, weight));
            } else {
                let bag = state.held_by_end.entry(end).or_default();
                apply_row_to_bag(bag, key, cells, weight)?;
                if bag.is_empty() {
                    state.held_by_end.remove(&end);
                }
            }
            if watermark_gate_row_count(state) > limits.max_expansion_rows {
                return Err("watermark gate state row limit exceeded".into());
            }
        }
    }
    Ok(emitted)
}

fn release_watermark_gate_windows(
    state: &mut WatermarkGateState,
    effective_wm: Option<i64>,
    correction_horizon_ns: Option<i64>,
    output_schema: &SchemaRef,
) -> Result<ChangeBatch, String> {
    let Some(wm) = effective_wm else {
        return ChangeBatch::new(
            RecordBatch::new_empty(output_schema.clone()),
            Int64Array::from(Vec::<i64>::new()),
        );
    };
    let ready: Vec<i64> = state
        .held_by_end
        .range(..=wm)
        .map(|(&end, _)| end)
        .collect();
    let mut emitted = Vec::new();
    for end in ready {
        if let Some(bag) = state.held_by_end.remove(&end) {
            let released = state.released_by_end.entry(end).or_default();
            for (k, row) in bag {
                apply_row_to_bag(released, k, row.cells.clone(), row.count)?;
                emitted.push((row.cells, row.count));
            }
            if released.is_empty() {
                state.released_by_end.remove(&end);
            }
        }
    }
    prune_watermark_gate_released(state, effective_wm, correction_horizon_ns);
    if emitted.is_empty() {
        return ChangeBatch::new(
            RecordBatch::new_empty(output_schema.clone()),
            Int64Array::from(Vec::<i64>::new()),
        );
    }
    let mut columns = Vec::with_capacity(output_schema.fields().len());
    for (col_idx, field) in output_schema.fields().iter().enumerate() {
        let mut scalars = Vec::with_capacity(emitted.len());
        for (cells, _) in &emitted {
            scalars.push(load_cell(&cells[col_idx], field)?);
        }
        columns.push(scalar_array(&scalars, field)?);
    }
    let weights: Vec<i64> = emitted.iter().map(|(_, w)| *w).collect();
    let batch = RecordBatch::try_new(output_schema.clone(), columns).map_err(|e| e.to_string())?;
    ChangeBatch::new(batch, Int64Array::from(weights))
}

fn stage_watermark_gate_node(
    incoming: &[ChangeBatch],
    window_end_ordinal: usize,
    effective_wm: Option<i64>,
    correction_horizon_ns: Option<i64>,
    output_schema: &SchemaRef,
    state: &mut WatermarkGateState,
    limits: super::RuntimeResourceLimits,
) -> Result<ChangeBatch, String> {
    let mut emitted = Vec::new();
    // Release newly eligible held buckets *before* applying incoming deltas so
    // a retraction arriving in the same epoch that advances the watermark past
    // window_end finds its held positive row in `released_by_end` instead of
    // underflowing.
    if let Some(wm) = effective_wm {
        let ready: Vec<i64> = state
            .held_by_end
            .range(..=wm)
            .map(|(&end, _)| end)
            .collect();
        for end in ready {
            if let Some(bag) = state.held_by_end.remove(&end) {
                let released = state.released_by_end.entry(end).or_default();
                for (k, row) in bag {
                    apply_row_to_bag(released, k, row.cells.clone(), row.count)?;
                    emitted.push((row.cells, row.count));
                }
                if released.is_empty() {
                    state.released_by_end.remove(&end);
                }
            }
        }
    }
    emitted.extend(stage_watermark_gate_insert(
        incoming,
        window_end_ordinal,
        effective_wm,
        correction_horizon_ns,
        state,
        limits,
    )?);
    prune_watermark_gate_released(state, effective_wm, correction_horizon_ns);
    if emitted.is_empty() {
        return ChangeBatch::new(
            RecordBatch::new_empty(output_schema.clone()),
            Int64Array::from(Vec::<i64>::new()),
        );
    }
    let mut columns = Vec::with_capacity(output_schema.fields().len());
    for (col_idx, field) in output_schema.fields().iter().enumerate() {
        let mut scalars = Vec::with_capacity(emitted.len());
        for (cells, _) in &emitted {
            scalars.push(load_cell(&cells[col_idx], field)?);
        }
        columns.push(scalar_array(&scalars, field)?);
    }
    let weights: Vec<i64> = emitted.iter().map(|(_, w)| *w).collect();
    let batch = RecordBatch::try_new(output_schema.clone(), columns).map_err(|e| e.to_string())?;
    ChangeBatch::new(batch, Int64Array::from(weights))
}

#[cfg(test)]
mod watermark_gate_tests {
    use super::*;
    use arrow::datatypes::{Field, Schema};

    fn gate_batch(rows: &[(i64, i64, i64)]) -> ChangeBatch {
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("window_end", DataType::Int64, false),
        ]));
        let batch = RecordBatch::try_new(
            schema,
            vec![
                Arc::new(Int64Array::from(
                    rows.iter().map(|r| r.0).collect::<Vec<_>>(),
                )),
                Arc::new(Int64Array::from(
                    rows.iter().map(|r| r.1).collect::<Vec<_>>(),
                )),
            ],
        )
        .unwrap();
        ChangeBatch::new(
            batch,
            Int64Array::from(rows.iter().map(|r| r.2).collect::<Vec<_>>()),
        )
        .unwrap()
    }

    #[test]
    fn watermark_gate_enforces_max_expansion_rows_limit() {
        let mut state = WatermarkGateState::default();
        let limits = super::super::RuntimeResourceLimits {
            max_expansion_rows: 2,
            ..Default::default()
        };
        let b = gate_batch(&[(1, 60, 1), (2, 120, 1), (3, 180, 1)]);
        let schema = b.rows.schema();
        let err = stage_watermark_gate_node(&[b], 1, None, None, &schema, &mut state, limits)
            .unwrap_err();
        assert!(
            err.contains("watermark gate state row limit exceeded"),
            "unexpected error: {err}"
        );
    }

    #[test]
    fn watermark_gate_prunes_released_buckets_beyond_correction_horizon() {
        let mut state = WatermarkGateState::default();
        let limits = super::super::RuntimeResourceLimits::default();
        let b = gate_batch(&[(1, 60, 1), (2, 120, 1), (3, 240, 1)]);
        let schema = b.rows.schema();

        // Advance watermark to 150 with correction_horizon=60 -> cutoff=90.
        // Bucket 60 is released and pruned; bucket 120 stays in released_by_end; bucket 240 stays held.
        let out =
            stage_watermark_gate_node(&[b], 1, Some(150), Some(60), &schema, &mut state, limits)
                .unwrap();
        assert_eq!(out.rows.num_rows(), 2);
        assert!(
            !state.released_by_end.contains_key(&60),
            "bucket <= wm - horizon must be pruned"
        );
        assert!(
            state.released_by_end.contains_key(&120),
            "bucket > wm - horizon must remain for retractions"
        );
        assert!(
            state.held_by_end.contains_key(&240),
            "bucket > wm must stay held"
        );
    }

    #[test]
    fn watermark_gate_handles_held_and_post_release_retractions() {
        let mut state = WatermarkGateState::default();
        let limits = super::super::RuntimeResourceLimits::default();
        let b1 = gate_batch(&[(1, 60, 1), (2, 120, 1)]);
        let schema = b1.rows.schema();

        // Insert two rows while watermark is below both.
        let out1 =
            stage_watermark_gate_node(&[b1], 1, Some(30), Some(100), &schema, &mut state, limits)
                .unwrap();
        assert_eq!(out1.rows.num_rows(), 0);

        // Retract row 2 while still held -> cancelled before release.
        let r_held = gate_batch(&[(2, 120, -1)]);
        let out_cancel = stage_watermark_gate_node(
            &[r_held],
            1,
            Some(30),
            Some(100),
            &schema,
            &mut state,
            limits,
        )
        .unwrap();
        assert_eq!(out_cancel.rows.num_rows(), 0);
        assert!(!state.held_by_end.contains_key(&120));

        // Insert row 3 held at end=120, then retract it in the SAME epoch that
        // advances watermark to 150 -> must not underflow and nets to zero.
        let b3 = gate_batch(&[(3, 120, 1)]);
        let _ =
            stage_watermark_gate_node(&[b3], 1, Some(30), Some(100), &schema, &mut state, limits)
                .unwrap();
        let r_same_epoch = gate_batch(&[(3, 120, -1)]);
        let out2 = stage_watermark_gate_node(
            &[r_same_epoch],
            1,
            Some(150),
            Some(100),
            &schema,
            &mut state,
            limits,
        )
        .unwrap();
        let mut net_weights: BTreeMap<i64, i64> = BTreeMap::new();
        let ids = out2
            .rows
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        for i in 0..out2.rows.num_rows() {
            *net_weights.entry(ids.value(i)).or_default() += out2.weights.value(i);
        }
        net_weights.retain(|_, w| *w != 0);
        assert_eq!(net_weights, BTreeMap::from([(1, 1)]));
        assert!(!state.released_by_end.contains_key(&120));

        // Retract row 1 after release (still within correction horizon) -> emits -1 delta.
        let r_rel = gate_batch(&[(1, 60, -1)]);
        let out3 = stage_watermark_gate_node(
            &[r_rel],
            1,
            Some(155),
            Some(100),
            &schema,
            &mut state,
            limits,
        )
        .unwrap();
        assert_eq!(out3.rows.num_rows(), 1);
        assert_eq!(out3.weights.value(0), -1);
        assert!(state.released_by_end.is_empty());
        assert!(state.held_by_end.is_empty());
    }

    #[test]
    fn chunked_rows_ipc_roundtrips_and_rejects_duplicate_keys() {
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("v", DataType::Int64, false),
        ]));
        let total = OUTPUT_IPC_CHUNK_ROWS + 808;
        let stored: Vec<StoredRow> = (0..total as i64)
            .map(|i| StoredRow {
                cells: vec![
                    store_cell(RuntimeScalarValue::Int64(i)),
                    store_cell(RuntimeScalarValue::Int64(i * 3)),
                ],
                count: 1,
            })
            .collect();
        let refs: Vec<&StoredRow> = stored.iter().collect();
        let encoded = encode_rows_ipc(&refs, &schema).expect("encode chunked IPC");
        assert_eq!(encoded.rows, total as u64);

        let reader = StreamReader::try_new(std::io::Cursor::new(&encoded.ipc.0), None).unwrap();
        let batch_count = reader.count();
        assert!(
            batch_count >= 2,
            "expected multiple IPC batches, got {batch_count}"
        );

        let rows = decode_rows_ipc(&encoded, &schema, 64 * 1024 * 1024).unwrap();
        assert_eq!(rows.len(), total);

        let batches = decode_change_batches_ipc(&encoded, &schema, 64 * 1024 * 1024).unwrap();
        assert!(batches.len() >= 2);
        let decoded_total: usize = batches.iter().map(|b| b.rows.num_rows()).sum();
        assert_eq!(decoded_total, total);

        let mut dup_refs = refs;
        dup_refs.push(&stored[0]);
        let dup_encoded = encode_rows_ipc(&dup_refs, &schema).unwrap();
        let err = decode_change_batches_ipc(&dup_encoded, &schema, 64 * 1024 * 1024)
            .expect_err("duplicate key must fail closed");
        assert!(err.contains("duplicate checkpoint output"), "{err}");
    }
}
