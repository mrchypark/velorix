use std::io::{self, Write};
use std::process::Command;
use velorix_core::view_plan::{
    validate_supported_constant_sql, TypedExprKindV1, TypedExprNodeV1, ViewPlanError,
};
use velorix_runtime::compiled_expression::CompiledTypedExpr;
use velorix_runtime::materialized_view_runtime::expression_eval::{
    evaluate_typed_expr, RuntimeScalarValue,
};

const CHILD_DEPTH: &str = "VELORIX_TYPED_EXPR_STACK_CHILD_DEPTH";
const TEST_NAME: &str = "constant_expression_on_two_mib_worker_stack";

fn marker(phase: &str, depth: usize) {
    let mut stdout = io::stdout().lock();
    writeln!(stdout, "stack_probe depth={depth} phase={phase}").unwrap();
    stdout.flush().unwrap();
}

fn drain_tree(root: TypedExprNodeV1) {
    let mut pending = vec![root];
    while let Some(node) = pending.pop() {
        match node.kind {
            TypedExprKindV1::Call { args, .. } | TypedExprKindV1::UdfCall { args, .. } => {
                pending.extend(args);
            }
            TypedExprKindV1::Column { .. } | TypedExprKindV1::Literal { .. } => {}
        }
    }
}

fn child(depth: usize) -> bool {
    let worker = std::thread::Builder::new()
        .name("typed-expr-stack-probe".into())
        .stack_size(2 * 1024 * 1024)
        .spawn(move || {
            let sql = format!("SELECT 1{} AS n", " + 1".repeat(depth));
            // This admission API performs SQL parsing and typed lowering together.
            marker("parse_compile_begin", depth);
            let mut plan = match validate_supported_constant_sql(&sql) {
                Ok(plan) => plan,
                Err(ViewPlanError::UnsupportedShape { reason }) => {
                    marker("admission_unsupported", depth);
                    eprintln!("stack_probe depth={depth} unsupported={reason}");
                    return false;
                }
                Err(error) => panic!("stack_probe depth={depth} admission error: {error}"),
            };
            marker("parse_compile_end", depth);
            assert_eq!(plan.rows.len(), 1);
            assert_eq!(plan.rows[0].len(), 1);
            assert!(plan.predicate.is_none());
            let program = &plan.rows[0][0];
            marker("program_validate_begin", depth);
            program.validate().unwrap();
            let _compiled = CompiledTypedExpr::compile(program).unwrap();
            marker("program_validate_end", depth);
            marker("evaluate_begin", depth);
            let actual = evaluate_typed_expr(program, &|_| None).unwrap();
            marker("evaluate_end", depth);
            assert_eq!(actual, RuntimeScalarValue::Int64((depth + 1) as i64));
            marker("drain_begin", depth);
            let program = plan.rows.pop().unwrap().pop().unwrap();
            drain_tree(program.root);
            marker("drain_end", depth);
            true
        })
        .unwrap();
    worker.join().expect("stack probe worker panicked")
}

#[test]
fn constant_expression_on_two_mib_worker_stack() {
    if let Ok(depth) = std::env::var(CHILD_DEPTH) {
        let depth = depth.parse::<usize>().expect("child depth");
        if !child(depth) {
            std::process::exit(77);
        }
        return;
    }
    let executable = std::env::current_exe().unwrap();
    let mut failures = Vec::new();
    for depth in [128_usize, 512, 1024] {
        let result = Command::new(&executable)
            .args(["--exact", TEST_NAME, "--nocapture"])
            .env(CHILD_DEPTH, depth.to_string())
            .output();
        let output = match result {
            Ok(output) => output,
            Err(error) => {
                failures.push(format!("depth={depth} child launch failed: {error}"));
                continue;
            }
        };
        io::stdout().write_all(&output.stdout).unwrap();
        io::stderr().write_all(&output.stderr).unwrap();
        if output.status.code() == Some(77) {
            eprintln!("stack_probe depth={depth} classified=unsupported");
        }
        if !output.status.success() {
            failures.push(format!("depth={depth} child status={}", output.status));
        }
    }
    assert!(
        failures.is_empty(),
        "stack probe failures: {}",
        failures.join(", ")
    );
}
