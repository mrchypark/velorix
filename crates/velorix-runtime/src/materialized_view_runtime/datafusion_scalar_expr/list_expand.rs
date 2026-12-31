//! One physical, non-outer UNNEST level. Keep parent ordinals local to the
//! input slice so the caller can gather signed weights without interpreting them.

use std::collections::BTreeMap;
use std::mem::size_of;
use std::ops::Range;

use arrow::array::{
    new_null_array, Array, ArrayRef, BinaryArray, BinaryViewArray, FixedSizeListArray,
    LargeBinaryArray, LargeListArray, LargeListViewArray, LargeStringArray, ListArray,
    ListViewArray, StringArray, StringViewArray, UInt64Array, UInt64Builder,
};
use arrow::compute::take;
use arrow::datatypes::{DataType, SchemaRef};
use arrow::record_batch::RecordBatch;

use super::{StatelessExprError, StatelessExprPolicy};
use StatelessExprError::{EvaluationFailed, OutputBytesExceeded};

fn physical<T: Array + 'static>(array: &dyn Array) -> Result<&T, StatelessExprError> {
    array.as_any().downcast_ref().ok_or_else(|| {
        EvaluationFailed(format!(
            "UNNEST unexpected physical array for {}",
            array.data_type()
        ))
    })
}

// Offsets into values(), not cumulative lengths: sliced arrays need not
// start at zero and list views may overlap or be out of order.
struct List<'a> {
    values: &'a ArrayRef,
    span: Box<dyn Fn(usize) -> Range<usize> + 'a>,
}

impl<'a> List<'a> {
    fn new(array: &'a dyn Array) -> Result<Self, StatelessExprError> {
        let list = match array.data_type() {
            DataType::List(_) => {
                let a = physical::<ListArray>(array)?;
                Self::with_span(array, a.values(), move |i| {
                    a.value_offsets()[i] as usize..a.value_offsets()[i + 1] as usize
                })
            }
            DataType::LargeList(_) => {
                let a = physical::<LargeListArray>(array)?;
                Self::with_span(array, a.values(), move |i| {
                    a.value_offsets()[i] as usize..a.value_offsets()[i + 1] as usize
                })
            }
            DataType::FixedSizeList(_, n) if *n >= 0 => {
                let a = physical::<FixedSizeListArray>(array)?;
                let width = *n as usize;
                Self::with_span(array, a.values(), move |i| i * width..(i + 1) * width)
            }
            DataType::ListView(_) => {
                let a = physical::<ListViewArray>(array)?;
                Self::with_span(array, a.values(), move |i| {
                    let start = a.value_offsets()[i] as usize;
                    start..start + a.value_sizes()[i] as usize
                })
            }
            DataType::LargeListView(_) => {
                let a = physical::<LargeListViewArray>(array)?;
                Self::with_span(array, a.values(), move |i| {
                    let start = a.value_offsets()[i] as usize;
                    start..start + a.value_sizes()[i] as usize
                })
            }
            other => {
                return Err(EvaluationFailed(format!(
                    "UNNEST requires a list, got {other}"
                )))
            }
        };
        Ok(list)
    }

    fn indices(&self, runs: &[(usize, usize)], rows: usize) -> UInt64Array {
        let mut builder = UInt64Builder::with_capacity(rows);
        for &(row, width) in runs {
            let span = (self.span)(row);
            let padding = width - span.len();
            for element in span {
                builder.append_value(element as u64);
            }
            builder.append_nulls(padding);
        }
        builder.finish()
    }

    fn with_span(
        array: &'a dyn Array,
        values: &'a ArrayRef,
        span: impl Fn(usize) -> Range<usize> + 'a,
    ) -> Self {
        Self {
            values,
            span: Box::new(move |i| if array.is_null(i) { 0..0 } else { span(i) }),
        }
    }
}

struct Budget {
    used: usize,
    limit: usize,
}

impl Budget {
    fn charge(&mut self, bytes: usize) -> Result<(), StatelessExprError> {
        self.used = self
            .used
            .checked_add(bytes)
            .filter(|&n| n <= self.limit)
            .ok_or(OutputBytesExceeded {
                actual: self.used.saturating_add(bytes),
                limit: self.limit,
            })?;
        Ok(())
    }

    // Preflight the actual selection, not just input buffer sizes: a sibling
    // string/list may be copied thousands of times. Include view payloads
    // because the terminal projection can materialize them as ordinary Utf8.
    fn gather(
        &mut self,
        array: &dyn Array,
        range: Range<usize>,
        padding: usize,
        depth: usize,
    ) -> Result<(), StatelessExprError> {
        if depth > velorix_core::view_contract::MAX_SQL_TYPE_NESTING_DEPTH {
            return Err(EvaluationFailed(
                "UNNEST output nesting limit exceeded".into(),
            ));
        }
        let count = range.len().saturating_add(padding);
        // Nested take can allocate a child index per element, even for
        // List<Null> whose leaf values occupy no Arrow data buffer.
        if depth != 0 {
            self.charge(count.saturating_mul(size_of::<u64>()))?;
        }
        macro_rules! variable {
            ($ty:ty, $width:expr) => {{
                let a = physical::<$ty>(array)?;
                self.charge(count.saturating_mul($width))?;
                for i in range {
                    if a.is_valid(i) {
                        self.charge(a.value(i).len())?;
                    }
                }
                Ok(())
            }};
        }
        match array.data_type() {
            DataType::Utf8 => variable!(StringArray, 4),
            DataType::LargeUtf8 => variable!(LargeStringArray, 8),
            DataType::Utf8View => variable!(StringViewArray, 16),
            DataType::Binary => variable!(BinaryArray, 4),
            DataType::LargeBinary => variable!(LargeBinaryArray, 8),
            DataType::BinaryView => variable!(BinaryViewArray, 16),
            DataType::List(_) | DataType::LargeList(_) => {
                let (values, child) = if matches!(array.data_type(), DataType::List(_)) {
                    let a = physical::<ListArray>(array)?;
                    let offsets = a.value_offsets();
                    (
                        a.values(),
                        offsets[range.start] as usize..offsets[range.end] as usize,
                    )
                } else {
                    let a = physical::<LargeListArray>(array)?;
                    let offsets = a.value_offsets();
                    (
                        a.values(),
                        offsets[range.start] as usize..offsets[range.end] as usize,
                    )
                };
                self.charge(count.saturating_mul(8))?;
                self.gather(values.as_ref(), child, 0, depth + 1)
            }
            DataType::FixedSizeList(_, width) if *width > 0 => {
                let a = physical::<FixedSizeListArray>(array)?;
                let n = *width as usize;
                self.gather(
                    a.values().as_ref(),
                    range.start * n..range.end * n,
                    padding.saturating_mul(n),
                    depth + 1,
                )
            }
            DataType::Null => Ok(()),
            DataType::Boolean => self.charge(count.div_ceil(8)),
            DataType::FixedSizeBinary(n) if *n > 0 => {
                self.charge(count.saturating_mul(*n as usize))
            }
            ty => {
                let width = ty.primitive_width().ok_or_else(|| {
                    EvaluationFailed(format!("unsupported UNNEST output type {ty}"))
                })?;
                self.charge(count.saturating_mul(width))
            }
        }
    }
}

pub(super) fn expand(
    batch: &RecordBatch,
    indices: &[usize],
    output_schema: SchemaRef,
    policy: &StatelessExprPolicy,
) -> Result<(RecordBatch, UInt64Array), StatelessExprError> {
    // Here max_batch_rows is a remaining output allowance, not a slice size.
    if policy.max_output_bytes == 0 {
        return Err(StatelessExprError::InvalidPolicy(
            "max_output_bytes must be >= 1".into(),
        ));
    }
    if indices.is_empty() || output_schema.fields().len() != batch.num_columns() {
        return Err(EvaluationFailed("invalid UNNEST projection shape".into()));
    }
    let mut lists = BTreeMap::new();
    for &index in indices {
        let column = batch
            .columns()
            .get(index)
            .ok_or_else(|| EvaluationFailed(format!("UNNEST column index {index} out of range")))?;
        if lists.insert(index, List::new(column.as_ref())?).is_some() {
            return Err(EvaluationFailed(format!("duplicate UNNEST index {index}")));
        }
    }

    let limit = policy.max_output_bytes.min(isize::MAX as usize);
    let mut estimate = Budget { used: 0, limit };
    // Only emitting parents consume space. The pre-projection may have
    // reassembled many scalar slices; the row cap applies to their total fan-out.
    let mut runs = Vec::new();
    let mut rows = 0usize;
    for row in 0..batch.num_rows() {
        let width = lists
            .values()
            .map(|list| (list.span)(row).len())
            .max()
            .unwrap_or(0);
        if width == 0 {
            continue;
        }
        if width > policy.max_batch_rows - rows {
            return Err(EvaluationFailed(format!(
                "UNNEST output exceeds {} rows",
                policy.max_batch_rows
            )));
        }
        estimate.charge(width.saturating_mul(size_of::<u64>()))?;
        rows += width;
        runs.push((row, width));
    }

    // Check every column before allocating any expanded array. In particular,
    // a wide final sibling must not force us to build the preceding columns.
    let inputs = batch.columns().iter().enumerate().map(|(index, column)| {
        let list = lists.get(&index);
        (list.map_or(column, |l| l.values), list)
    });
    for ((source, list), field) in inputs.clone().zip(output_schema.fields().iter()) {
        if field.data_type() != source.data_type() {
            return Err(StatelessExprError::SchemaMismatch {
                expected: format!("UNNEST {}: {}", field.name(), field.data_type()),
                actual: source.data_type().to_string(),
            });
        }
        // Validate unsupported layouts even if the selection is empty.
        estimate.gather(source.as_ref(), 0..0, 0, 0)?;
        for &(row, width) in &runs {
            if let Some(list) = list {
                let span = (list.span)(row);
                let padding = width - span.len();
                estimate.gather(source.as_ref(), span, padding, 0)?;
            } else {
                let mut one = Budget { used: 0, limit };
                one.gather(source.as_ref(), row..row + 1, 0, 0)?;
                estimate.charge(one.used.saturating_mul(width))?;
            }
        }
    }

    let mut parents = UInt64Builder::with_capacity(rows);
    for &(row, width) in &runs {
        for _ in 0..width {
            parents.append_value(row as u64);
        }
    }
    let parents = parents.finish();
    // Also enforce actual retained capacity, including shared view buffers,
    // array overhead, null bitmaps, and the parent map returned to the caller.
    let mut budget = Budget { used: 0, limit };
    budget.charge(parents.get_array_memory_size())?;
    let mut columns = Vec::new();
    for (index, (source, list)) in inputs.enumerate() {
        let output = if rows == 0 || source.is_empty() {
            new_null_array(source.data_type(), rows)
        } else {
            let child_indices = list.map(|l| l.indices(&runs, rows));
            let gather = child_indices.as_ref().unwrap_or(&parents);
            take(source.as_ref(), gather, None)
                .map_err(|e| EvaluationFailed(format!("UNNEST take: {e}")))?
        };
        if !output_schema.field(index).is_nullable() && output.logical_null_count() != 0 {
            return Err(EvaluationFailed(format!(
                "UNNEST NULL in non-nullable column {index}"
            )));
        }
        budget.charge(output.get_array_memory_size())?;
        columns.push(output);
    }
    let output = RecordBatch::try_new(output_schema, columns)
        .map_err(|e| EvaluationFailed(format!("UNNEST output: {e}")))?;
    Ok((output, parents))
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use arrow::array::{Int64Array, NullArray};
    use arrow::datatypes::{Field, Int64Type, Schema};

    use super::*;

    fn lists(rows: Vec<Option<Vec<Option<i64>>>>) -> ArrayRef {
        Arc::new(ListArray::from_iter_primitive::<Int64Type, _, _>(rows))
    }

    fn schema(types: &[DataType]) -> SchemaRef {
        Arc::new(Schema::new(
            types
                .iter()
                .enumerate()
                .map(|(i, ty)| Field::new(format!("out{i}"), ty.clone(), true))
                .collect::<Vec<_>>(),
        ))
    }

    #[test]
    fn sliced_lists_zip_per_parent_and_preserve_signed_weights() {
        let a = lists(vec![
            Some(vec![Some(99)]),
            Some(vec![Some(1), None]),
            None,
            Some(vec![]),
            Some(vec![Some(3)]),
        ]);
        let b = lists(vec![
            None,
            Some(vec![Some(4)]),
            Some(vec![Some(5), Some(6)]),
            None,
            Some(vec![]),
        ]);
        let tags: ArrayRef = Arc::new(StringArray::from(vec!["skip", "x", "y", "z", "w"]));
        let batch = RecordBatch::try_from_iter([("a", a), ("tag", tags), ("b", b)])
            .unwrap()
            .slice(1, 4);
        let output = schema(&[DataType::Int64, DataType::Utf8, DataType::Int64]);
        let (out, parents) = expand(
            &batch,
            &[2, 0],
            output.clone(),
            &StatelessExprPolicy::default(),
        )
        .unwrap();
        assert_eq!(out.schema(), output);
        assert_eq!(parents, UInt64Array::from(vec![0, 0, 1, 1, 3]));
        assert_eq!(
            physical::<Int64Array>(out.column(0).as_ref()).unwrap(),
            &Int64Array::from(vec![Some(1), None, None, None, Some(3)])
        );
        assert_eq!(
            physical::<StringArray>(out.column(1).as_ref()).unwrap(),
            &StringArray::from(vec!["x", "x", "y", "y", "w"])
        );
        assert_eq!(
            physical::<Int64Array>(out.column(2).as_ref()).unwrap(),
            &Int64Array::from(vec![Some(4), None, Some(5), Some(6), None])
        );
        let weights = Int64Array::from(vec![-3, 4, 17, -1]);
        let repeated = take(&weights, &parents, None).unwrap();
        assert_eq!(
            physical::<Int64Array>(repeated.as_ref()).unwrap(),
            &Int64Array::from(vec![-3, -3, 4, 4, -1])
        );
    }

    #[test]
    fn exhausted_row_budget_allows_only_zero_emissions() {
        let batch =
            RecordBatch::try_from_iter([("a", lists(vec![None, Some(vec![]), Some(vec![None])]))])
                .unwrap();
        let output = schema(&[DataType::Int64]);
        let mut policy = StatelessExprPolicy {
            max_batch_rows: 0,
            ..StatelessExprPolicy::default()
        };
        let empty = batch.slice(0, 2);
        let (out, parents) = expand(&empty, &[0], output.clone(), &policy).unwrap();
        assert_eq!(out.num_rows(), 0);
        assert!(parents.is_empty());
        assert!(matches!(
            expand(&batch, &[0], output.clone(), &policy),
            Err(EvaluationFailed(_))
        ));
        policy.max_output_bytes = 1;
        assert!(matches!(
            expand(&empty, &[0], output, &policy),
            Err(OutputBytesExceeded { .. })
        ));
    }

    #[test]
    fn null_and_empty_lists_drop_but_null_elements_emit_and_empty_children_pad() {
        let empty = lists(vec![None, Some(vec![])]);
        let batch = RecordBatch::try_from_iter([("empty", empty.clone())]).unwrap();
        let policy = StatelessExprPolicy::default();
        let (out, parents) = expand(&batch, &[0], schema(&[DataType::Int64]), &policy).unwrap();
        assert_eq!(out.num_rows(), 0);
        assert!(parents.is_empty());

        let other = lists(vec![Some(vec![None]), Some(vec![Some(2)])]);
        let batch = RecordBatch::try_from_iter([("empty", empty), ("other", other)]).unwrap();
        let (out, parents) = expand(
            &batch,
            &[0, 1],
            schema(&[DataType::Int64, DataType::Int64]),
            &policy,
        )
        .unwrap();
        assert_eq!(parents, UInt64Array::from(vec![0, 1]));
        assert_eq!(out.column(0).null_count(), 2);
        assert_eq!(out.column(1).null_count(), 1);
    }

    #[test]
    fn rejects_bad_indices_untyped_null_and_inexact_schema() {
        let batch = RecordBatch::try_from_iter([("a", lists(vec![Some(vec![None])]))]).unwrap();
        let policy = StatelessExprPolicy::default();
        let output = schema(&[DataType::Int64]);
        for indices in [&[][..], &[1], &[0, 0]] {
            assert!(expand(&batch, indices, output.clone(), &policy).is_err());
        }
        assert!(expand(&batch, &[0], schema(&[]), &policy).is_err());
        assert!(matches!(
            expand(&batch, &[0], schema(&[DataType::UInt64]), &policy),
            Err(StatelessExprError::SchemaMismatch { .. })
        ));
        let required = Arc::new(Schema::new(vec![Field::new("x", DataType::Int64, false)]));
        assert!(expand(&batch, &[0], required, &policy).is_err());
        let null: ArrayRef = Arc::new(NullArray::new(1));
        let batch = RecordBatch::try_from_iter([("x", null)]).unwrap();
        assert!(expand(&batch, &[0], schema(&[DataType::Null]), &policy).is_err());
    }

    #[test]
    fn list_sibling_is_repeated_not_flattened_and_charged_before_take() {
        let a = lists(vec![Some(vec![Some(7); 16])]);
        let sibling = lists(vec![Some(vec![Some(42); 128])]);
        let output = schema(&[DataType::Int64, sibling.data_type().clone()]);
        let batch = RecordBatch::try_from_iter([("a", a), ("sibling", sibling)]).unwrap();
        let mut policy = StatelessExprPolicy::default();
        let (out, _) = expand(&batch, &[0], output.clone(), &policy).unwrap();
        let repeated = physical::<ListArray>(out.column(1).as_ref()).unwrap();
        assert_eq!(repeated.len(), 16);
        assert_eq!(repeated.value_length(15), 128);
        policy.max_output_bytes = 4096;
        assert!(matches!(
            expand(&batch, &[0], output, &policy),
            Err(OutputBytesExceeded { .. })
        ));
    }

    #[test]
    fn checks_cumulative_rows_and_repeated_sibling_bytes() {
        let a = lists(vec![Some(vec![Some(1); 3]), Some(vec![Some(2); 2])]);
        let payload = "a".repeat(1024);
        let text: ArrayRef = Arc::new(StringArray::from(vec![payload.as_str(), "b"]));
        let batch = RecordBatch::try_from_iter([("a", a), ("text", text)]).unwrap();
        let output = schema(&[DataType::Int64, DataType::Utf8]);
        let mut policy = StatelessExprPolicy {
            max_batch_rows: 4,
            max_output_bytes: 8192,
        };
        assert!(matches!(
            expand(&batch, &[0], output.clone(), &policy),
            Err(EvaluationFailed(_))
        ));
        policy.max_batch_rows = 5;
        assert!(expand(&batch, &[0], output.clone(), &policy).is_ok());
        policy.max_output_bytes = 2048;
        assert!(matches!(
            expand(&batch, &[0], output, &policy),
            Err(OutputBytesExceeded { .. })
        ));
    }
}
