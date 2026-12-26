//! Compiled typed expression wrapper for Velorix scalar IR.

use crate::materialized_view_runtime::expression_eval::{
    evaluate_node, evaluate_node_with_string_budget, ExpressionEvaluationError, RuntimeScalarValue,
};
use velorix_core::view_plan::{TypedExprNodeV1, TypedExprProgramV1};

/// The typed IR is executable directly: compilation validates its persisted
/// contract once, while evaluation uses the shared scalar semantics.
pub struct CompiledTypedExpr<'a> {
    root: &'a TypedExprNodeV1,
}

impl<'a> CompiledTypedExpr<'a> {
    pub fn compile(program: &'a TypedExprProgramV1) -> Result<Self, ExpressionEvaluationError> {
        program
            .validate()
            .map_err(|error| ExpressionEvaluationError::Failed(error.to_string()))?;
        Ok(Self {
            root: &program.root,
        })
    }

    pub fn evaluate(
        &self,
        get_column: &dyn Fn(&str) -> Option<RuntimeScalarValue>,
    ) -> Result<RuntimeScalarValue, ExpressionEvaluationError> {
        evaluate_node(self.root, get_column)
    }

    /// Charges cumulative logical string expansion/work bytes against `remaining`.
    /// Some operations conservatively charge more than their final UTF-8 length.
    /// This is not a physical allocator or RSS limit. The size callback must
    /// report the exact byte length before the corresponding column is cloned,
    /// zero for non-strings/nulls, and None for missing columns. Both callbacks
    /// must refer to the same unchanged row. Charges are retained on failure;
    /// callers may share `remaining` across evaluations or reset it for a new limit.
    pub(crate) fn evaluate_with_string_budget(
        &self,
        get_column: &dyn Fn(&str) -> Option<RuntimeScalarValue>,
        column_size: &dyn Fn(&str) -> Option<usize>,
        remaining: &mut usize,
    ) -> Result<RuntimeScalarValue, ExpressionEvaluationError> {
        evaluate_node_with_string_budget(self.root, get_column, column_size, remaining)
    }
}
