# DataFusion-first streaming engine boundary

Status: **Implemented PoC boundary** in
[`datafusion_scalar_expr.rs`](../../crates/velorix-runtime/src/materialized_view_runtime/datafusion_scalar_expr.rs)
(kept inside `velorix-runtime`; `velorix-core` remains `datafusion`-free).

## Benchmark Summary: Arroyo, ArkFlow, and Fluvio

| Project | License | Stateless layer | Stateful layer | Reuse for Velorix |
| --- | --- | --- | --- | --- |
| [Arroyo](https://github.com/ArroyoSystems/arroyo) | MIT / Apache-2.0 | DataFusion SQL planner, type inference, vectorized `PhysicalExpr` over Arrow (since 0.10.0) | Custom streaming operators (watermarks, windows, state backend, checkpoints, incremental joins/aggs) | **Primary SQL/expression benchmark** |
| [ArkFlow](https://github.com/arkflow-rs/arkflow) | Apache-2.0 | Embedded DataFusion SQL over Arrow `RecordBatch` | Lightweight pipeline runner, buffers, optional WAL/exactly-once sinks | **Primary embedded-batch benchmark** |
| [Fluvio](https://www.fluvio.io/) | Apache-2.0 | Wasm SmartModules (compiled/loaded from Hub) | Stateful DataFlows (SDF) with declarative YAML, windows, TTL | Reference for SC/SPU separation and state TTL only; **do not** copy Wasm compilation/Hub loading (`AGENTS.md` forbids external compiler/package-loading paths) |

Velorix is dual-licensed MIT/Apache-2.0, compatible with Arroyo and ArkFlow.
`velorix-runtime` already depends on `datafusion = "55.1.0"` with
`features = ["sql", "parquet", "nested_expressions"]`.

## Clear Ownership Boundary

### Delegated to DataFusion (`velorix-runtime/src/materialized_view_runtime/datafusion_scalar_expr.rs`)

- SQL expression parsing, type coercion, and Arrow physical type inference
- Vectorized synchronous `Arc<dyn PhysicalExpr>::evaluate(&RecordBatch)` for:
  - `LargeUtf8`, `Utf8View`, `Dictionary`, `Binary`, `Decimal128`, `Date`/`Timestamp` (including timezones)
  - Arrays/lists (`make_array`, `array_*`), structs, maps
  - Standard string, math, regex, and date/time scalar functions
  - SQL `||` NULL propagation vs `CONCAT(...)` NULL ignoring
- Fail-closed admission validation (`validate_stateless_expr`):
  - Rejects non-immutable functions (`Volatility != Immutable`: `random()`, `now()`, `uuid()`, etc.)
  - Rejects aggregates, window functions, subqueries, bind placeholders, and non-scan input plans

### Owned by Velorix (`velorix-core` + `velorix-runtime`)

- All stateful streaming operators:
  - Signed delta/retraction weights and consolidation
  - Incremental joins (inner/left/full/semi/anti/interval/temporal/cross)
  - Incremental group aggregates and exact math (`exact_integer_avg`, `exact_percentile`)
  - Event-time watermarks, tumbling/session windows, and late-data handling
  - Multi-stage DAG scheduling, published output serving (no read-time source recomputation)
  - Checkpoint serialization, atomic publication, and restart recovery
- Program identity & resource bounds:
  - `DATAFUSION_SCALAR_BACKEND_ID` (`"datafusion-55.1.0-stateless-physical-expr-v1"`) is hashed into `identity_hash` alongside input/output Arrow schemas and canonical expression SQL so DataFusion upgrades cannot silently alter restored checkpoint semantics.
  - `StatelessExprPolicy` enforces `max_batch_rows` deterministic slicing and `max_output_bytes` Arrow buffer memory caps.

## Migration Path from Hand-Written `expression_eval.rs`

1. Keep `velorix-core` `datafusion`-free; add an explicit IR variant for
   DataFusion-backed stateless projections/filters referencing the pinned
   `DATAFUSION_SCALAR_BACKEND_ID` and `identity_hash`.
2. Route new scalar families (`LargeUtf8`, `Utf8View`, `Dictionary`, arrays,
   structs, timezone timestamps, `Decimal128`) through
   `CompiledStatelessProjection` / `CompiledStatelessFilter` instead of adding
   more hand-written `BuiltinScalarFunctionV1` arms to the 179 KB
   `expression_eval.rs`.
3. Verify parity against the pinned 15,173-query DataFusion 55.1.0 SLT corpus
   and public REST API lifecycle recovery tests before deprecating duplicate
   scalar arms.
