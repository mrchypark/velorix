// Included by native_dag_engine.rs. Only the input bags are authoritative;
// resident unmatched keys are reconstructed on restore and on hydration.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq, serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct InMarkCold {
    has_right: bool,
    has_null: bool,
    has_unmatched: bool,
}

// A cold bucket that was read, but received no input deltas, is still
// represented by its original object. Track only its keys until commit.
#[derive(Clone, Debug, Eq, PartialEq)]
struct InMarkRead {
    summary: InMarkCold,
    left: Vec<Vec<u8>>,
    right: Vec<Vec<u8>>,
}

fn charge_in_mark_read(remaining: &mut usize, bytes: usize) -> Result<(), String> {
    *remaining = remaining.checked_sub(bytes)
        .ok_or("runtime_checkpoint_bytes: LeftInMark cold read exceeds limit")?;
    Ok(())
}

fn in_mark_key_bytes(key: &[u8]) -> usize {
    key.len().saturating_add(std::mem::size_of::<Vec<u8>>())
}

impl JoinState {
    fn release_in_mark_read(&mut self, bucket: u16, read: &InMarkRead) {
        for key in &read.left {
            self.left_by_key.remove(key);
            self.in_mark_unmatched.remove(key);
        }
        for key in &read.right {
            self.right_by_key.remove(key);
        }
        if bucket == 0 {
            self.null_left.clear();
            self.null_right.clear();
        }
        self.in_mark_cold.insert(bucket, read.summary);
    }
}

impl EngineState {
    // On a candidate, edited buckets have lost their references and stay hot.
    // On abort/replay every temporary read still has its original reference.
    pub(super) fn release_in_mark_reads(&mut self) {
        if self.in_mark_read_bytes == 0 {
            return;
        }
        for (id, js) in &mut self.joins {
            for (bucket, read) in std::mem::take(&mut js.in_mark_reads) {
                let key = join_bucket_cold_key(id, bucket);
                if self.cold_state_refs.contains_key(&key) {
                    js.release_in_mark_read(bucket, &read);
                    self.hydrated_cold_keys.remove(&key);
                }
            }
        }
        self.in_mark_read_bytes = 0;
    }
}

impl NodeOp {
    fn is_left_in_mark(&self) -> bool {
        matches!(self, Self::Join {
            join_kind: velorix_core::view_plan::generic_dag::GenericDagJoinKindV1::LeftInMark,
            ..
        })
    }
}

impl ArrowDag {
    // A gate can release old rows on a watermark-only epoch. Do not route
    // those rows using just the keys in this epoch's raw scan batches.
    fn in_mark_requests(
        &self,
        op: &NodeOp,
        js: &JoinState,
        staged: &StagedRoots,
        bucket_count: u16,
        has_inputs: bool,
    ) -> Result<BTreeSet<u16>, String> {
        let NodeOp::Join { left, right, left_keys, right_keys, .. } = op else {
            return Err("invalid LeftInMark node".into());
        };
        let mut needed = BTreeSet::new();
        let mut rhs_null = false;
        for (input, keys, rhs) in [(left, left_keys, false), (right, right_keys, true)] {
            let Some((source, mapped)) = self.resolve_scan_ordinals(input, keys, false) else {
                // Computed keys and gate releases have no exact scan mapping.
                if has_inputs {
                    needed.extend(js.in_mark_cold.keys().copied());
                }
                continue;
            };
            for batch in staged.inputs.get(&source).into_iter().flatten() {
                for row in 0..batch.rows.num_rows() {
                    let cell = store_cell(arrow_scalar(batch.rows.column(mapped[0]).as_ref(), row)?);
                    let key = join_key_from_cells(&[cell], &[0]);
                    needed.insert(key.as_ref().map_or(0, |k| state_bucket_for_key_with_count(k, bucket_count)));
                    if rhs {
                        // A change to RHS emptiness can flip null probes.
                        needed.insert(0);
                        rhs_null |= key.is_none();
                    }
                }
            }
        }
        if rhs_null {
            needed.extend(js.in_mark_cold.iter().filter_map(|(&bucket, s)| s.has_unmatched.then_some(bucket)));
        }
        Ok(needed)
    }
}

#[derive(Clone, Copy)]
struct InMarkRhs {
    nonempty: bool,
    has_null: bool,
}

impl InMarkRhs {
    fn mark(self, null_key: bool, matched: bool) -> Option<bool> {
        if matched {
            Some(true)
        } else if !self.nonempty {
            Some(false)
        } else if null_key || self.has_null {
            None
        } else {
            Some(false)
        }
    }
}

impl JoinState {
    fn in_mark_index_bytes(&self, key: &[u8]) -> usize {
        if self.in_mark_unmatched.contains(key) {
            in_mark_key_bytes(key)
        } else {
            0
        }
    }

    fn in_mark_rhs(&self, keys: usize, nulls: usize) -> InMarkRhs {
        let has_null = nulls != 0 || self.in_mark_cold.get(&0).is_some_and(|s| s.has_null);
        InMarkRhs {
            nonempty: has_null || keys != 0 || self.in_mark_cold.values().any(|s| s.has_right),
            has_null,
        }
    }

    fn index_in_mark(&mut self) {
        self.in_mark_unmatched = self.left_by_key.keys()
            .filter(|k| !self.right_by_key.contains_key(*k))
            .cloned()
            .collect();
    }
}

// The edit bags store final row counts (zero denotes removal). Never clone
// a whole key's bag for a one-row update, even for a high-fanout key.
#[derive(Default)]
struct InMarkEdit {
    left: RowBag,
    right: RowBag,
    matched_after: bool,
}

fn in_mark_bag<'a>(
    keyed: &'a BTreeMap<Vec<u8>, RowBag>,
    nulls: &'a RowBag,
    key: Option<&[u8]>,
) -> Option<&'a RowBag> {
    match key {
        Some(k) => keyed.get(k),
        None => Some(nulls),
    }
}

fn plan_in_mark_edits(
    changes: ConsolidatedJoinRows,
    ordinals: &[usize],
    keyed: &BTreeMap<Vec<u8>, RowBag>,
    nulls: &RowBag,
    edits: &mut BTreeMap<Option<Vec<u8>>, InMarkEdit>,
    side: fn(&mut InMarkEdit) -> &mut RowBag,
    touch: &mut impl FnMut(Option<&[u8]>) -> Result<(), String>,
) -> Result<(), String> {
    for (rk, cells, delta) in changes {
        let entry = edits.entry(join_key_from_cells(&cells, ordinals));
        if matches!(entry, std::collections::btree_map::Entry::Vacant(_)) {
            touch(entry.key().as_deref())?;
        }
        let before = in_mark_bag(keyed, nulls, entry.key().as_deref())
            .and_then(|bag| bag.get(&rk))
            .map_or(0, |row| row.count);
        let count = before.checked_add(delta).ok_or("join state weight overflow")?;
        if count < 0 {
            return Err("join state weight underflow".into());
        }
        side(entry.or_default()).insert(rk, StoredRow { cells, count });
    }
    Ok(())
}

fn apply_in_mark_edits(bag: &mut RowBag, edits: RowBag) {
    for (rk, row) in edits {
        if row.count == 0 {
            bag.remove(&rk);
        } else {
            bag.insert(rk, row);
        }
    }
}

// Borrow rows until the output is built. Charge fanout before allocating
// Arrow buffers; only publish budget and bag edits after all checks succeed.
struct InMarkOutput<'a> {
    rows: Vec<(&'a StoredRow, Option<bool>, i64)>,
    total: usize,
    remaining: usize,
    limits: super::RuntimeResourceLimits,
    schema: &'a SchemaRef,
}

impl<'a> InMarkOutput<'a> {
    fn push(&mut self, row: &'a StoredRow, mark: Option<bool>, weight: i64) -> Result<(), String> {
        if weight == 0 {
            return Ok(());
        }
        let mut bytes = std::mem::size_of::<i64>() + usize::from(mark.is_some());
        for (cell, field) in row.cells.iter().zip(self.schema.fields()) {
            let size = match cell {
                _ if field.data_type() == &DataType::Null => CELL_AND_KEY_BYTES,
                StoredCell::Null => 0,
                StoredCell::Text(s) => s.len(),
                _ => fixed_scalar_bytes(storage_scalar_type(field.data_type())?),
            };
            bytes = bytes.checked_add(size).ok_or("DAG work byte overflow")?;
        }
        reserve_work(1, bytes, &mut self.total, &mut self.remaining, self.limits)?;
        self.rows.push((row, mark, weight));
        Ok(())
    }

    fn emit(
        &mut self,
        old: Option<&'a RowBag>,
        changes: Option<&'a RowBag>,
        before: Option<bool>,
        after: Option<bool>,
    ) -> Result<(), String> {
        if before != after {
            for (rk, row) in old.into_iter().flatten() {
                self.push(row, before, -row.count)?;
                if !changes.is_some_and(|bag| bag.contains_key(rk)) {
                    self.push(row, after, row.count)?;
                }
            }
        }
        for (rk, row) in changes.into_iter().flatten() {
            let previous = if before == after {
                old.and_then(|bag| bag.get(rk)).map_or(0, |r| r.count)
            } else {
                0
            };
            self.push(row, after, row.count - previous)?;
        }
        Ok(())
    }

    fn finish(self, budget: &mut GroupBudget<'_>) -> Result<ChangeBatch, String> {
        let mut columns = Vec::with_capacity(self.schema.fields().len());
        for (i, field) in self.schema.fields().iter().enumerate().take(self.schema.fields().len() - 1) {
            columns.push(stored_array(self.rows.iter().map(|(row, _, _)| &row.cells[i]), field)?);
        }
        columns.push(Arc::new(BooleanArray::from_iter(self.rows.iter().map(|r| r.1))));
        let rows = RecordBatch::try_new(self.schema.clone(), columns).map_err(|e| e.to_string())?;
        let weights = Int64Array::from_iter_values(self.rows.iter().map(|r| r.2));
        let change = ChangeBatch::new(rows, weights)?;
        *budget.total_rows = self.total;
        *budget.remaining_bytes = self.remaining;
        Ok(change)
    }
}

struct InMarkTouches<'a> {
    id: &'a str,
    bucket_count: u16,
    touched_cold_keys: &'a mut BTreeSet<String>,
}

#[allow(clippy::too_many_arguments)]
fn stage_left_in_mark(
    left: ConsolidatedJoinRows,
    right: ConsolidatedJoinRows,
    left_keys: &[usize],
    right_keys: &[usize],
    schema: &SchemaRef,
    state: &mut JoinState,
    mut touches: Option<InMarkTouches<'_>>,
    budget: &mut GroupBudget<'_>,
) -> Result<ChangeBatch, String> {
    // Only actual bag edits invalidate references. In particular, don't mark
    // bucket zero dirty for the synthetic empty/nonempty probe below.
    let mut touch = |key: Option<&[u8]>| -> Result<(), String> {
        if let Some(touches) = &mut touches {
            let bucket = key.map_or(0, |k| state_bucket_for_key_with_count(k, touches.bucket_count));
            if state.in_mark_cold.contains_key(&bucket) {
                return Err("LeftInMark missing cold input bucket".into());
            }
            touches.touched_cold_keys.insert(join_bucket_cold_key(touches.id, bucket));
        }
        Ok(())
    };
    let mut edits = BTreeMap::new();
    plan_in_mark_edits(left, left_keys, &state.left_by_key, &state.null_left, &mut edits, |e| &mut e.left, &mut touch)?;
    plan_in_mark_edits(right, right_keys, &state.right_by_key, &state.null_right, &mut edits, |e| &mut e.right, &mut touch)?;

    // Count distinct nonempty RHS keys, not the sum of their multiplicities.
    // A duplicate or a same-epoch replacement does not toggle membership.
    let mut keys = state.right_by_key.len();
    let mut nulls = state.null_right.len();
    let before = state.in_mark_rhs(keys, nulls);
    for (key, edit) in &mut edits {
        let old = in_mark_bag(&state.right_by_key, &state.null_right, key.as_deref());
        let mut len = old.map_or(0, RowBag::len);
        for (rk, row) in &edit.right {
            if row.count == 0 {
                len -= 1;
            } else if !old.is_some_and(|bag| bag.contains_key(rk)) {
                len += 1;
            }
        }
        if key.is_none() {
            nulls = len;
        } else {
            edit.matched_after = len != 0;
            keys = keys - usize::from(old.is_some()) + usize::from(edit.matched_after);
        }
    }
    let after = state.in_mark_rhs(keys, nulls);
    let mut output = InMarkOutput {
        rows: Vec::new(),
        total: *budget.total_rows,
        remaining: *budget.remaining_bytes,
        limits: budget.limits,
        schema,
    };
    if before.nonempty != after.nonempty {
        if state.in_mark_cold.contains_key(&0) {
            return Err("LeftInMark missing cold null bucket".into());
        }
        edits.entry(None).or_default();
    }
    for (key, edit) in &edits {
        let matched = key.as_ref().is_some_and(|k| state.right_by_key.contains_key(k));
        output.emit(
            in_mark_bag(&state.left_by_key, &state.null_left, key.as_deref()),
            Some(&edit.left),
            before.mark(key.is_none(), matched),
            after.mark(key.is_none(), edit.matched_after),
        )?;
    }
    if before.has_null != after.has_null {
        if state.in_mark_cold.values().any(|s| s.has_unmatched) {
            return Err("LeftInMark missing cold unmatched bucket".into());
        }
        // Only unmatched non-null probes observe a global NULL transition.
        // Explicitly edited keys already got their final mark above.
        for key in &state.in_mark_unmatched {
            if !edits.contains_key(&Some(key.clone())) {
                output.emit(
                    state.left_by_key.get(key), None, before.mark(false, false), after.mark(false, false),
                )?;
            }
        }
    }
    let batch = output.finish(budget)?;
    for (key, edit) in edits {
        if let Some(key) = key {
            for (side, changes) in [
                (&mut state.left_by_key, edit.left),
                (&mut state.right_by_key, edit.right),
            ] {
                if !changes.is_empty() {
                    let bag = side.entry(key.clone()).or_default();
                    apply_in_mark_edits(bag, changes);
                    if bag.is_empty() {
                        side.remove(&key);
                    }
                }
            }
            if !edit.matched_after && state.left_by_key.contains_key(&key) {
                state.in_mark_unmatched.insert(key);
            } else {
                state.in_mark_unmatched.remove(&key);
            }
        } else {
            apply_in_mark_edits(&mut state.null_left, edit.left);
            apply_in_mark_edits(&mut state.null_right, edit.right);
        }
    }
    Ok(batch)
}

#[cfg(test)]
mod left_in_mark_tests {
    use super::*;
    use super::super::RuntimeResourceLimits;
    use velorix_core::view_plan::generic_dag::GenericDagJoinKindV1::LeftInMark;

    type Input = (Option<i64>, i64);
    type Delta = (Option<i64>, Option<bool>, i64);

    fn schema(mark: bool) -> SchemaRef {
        let mut fields = vec![Field::new("k", DataType::Int64, true)];
        if mark {
            fields.push(Field::new("mark", DataType::Boolean, true));
        }
        Arc::new(Schema::new(fields))
    }

    fn input(rows: &[Input]) -> ChangeBatch {
        let keys = Int64Array::from_iter(rows.iter().map(|r| r.0));
        let weights = Int64Array::from_iter_values(rows.iter().map(|r| r.1));
        ChangeBatch::new(
            RecordBatch::try_new(schema(false), vec![Arc::new(keys)]).unwrap(),
            weights,
        ).unwrap()
    }

    fn step(
        js: &mut JoinState,
        left: &[Input],
        right: &[Input],
        limits: RuntimeResourceLimits,
    ) -> Result<Vec<Delta>, String> {
        let mut total = 0;
        let mut remaining = limits.max_expansion_bytes;
        let out = stage_join_node(
            &[input(left)], &[input(right)], LeftInMark, &[0], &[0],
            &schema(false), &schema(false), &schema(true), None, js, None,
            &mut GroupBudget {
                total_rows: &mut total, remaining_bytes: &mut remaining, limits, snapshot: false,
            },
        )?;
        assert_eq!(batch_work(&out, None, None)?, (total, limits.max_expansion_bytes - remaining));
        let keys = out.rows.column(0).as_any().downcast_ref::<Int64Array>().unwrap();
        let marks = out.rows.column(1).as_any().downcast_ref::<BooleanArray>().unwrap();
        let mut delta: Vec<_> = keys.iter().zip(marks.iter()).zip(out.weights.values().iter())
            .map(|((key, mark), &weight)| (key, mark, weight)).collect();
        delta.sort_unstable();
        Ok(delta)
    }

    fn check(js: &mut JoinState, left: &[Input], right: &[Input], expected: &[Delta]) {
        let mut expected = expected.to_vec();
        expected.sort_unstable();
        assert_eq!(step(js, left, right, Default::default()).unwrap(), expected);
    }

    #[test]
    fn null_and_empty_transitions_preserve_weights_and_skip_matches() {
        let mut js = JoinState::default();
        let (a, b, t, f) = (Some(1), Some(2), Some(true), Some(false));
        check(&mut js, &[(a, 3), (b, 1), (None, 2)], &[],
            &[(a, f, 3), (b, f, 1), (None, f, 2)]);
        check(&mut js, &[], &[(a, 2)],
            &[(a, f, -3), (a, t, 3), (None, f, -2), (None, None, 2)]);
        check(&mut js, &[], &[(None, 1), (None, 1)], &[(b, f, -1), (b, None, 1)]);
        check(&mut js, &[], &[(None, -1), (a, -1)], &[]);
        check(&mut js, &[], &[(a, -1)], &[(a, t, -3), (a, None, 3)]);
        check(&mut js, &[], &[(None, -1)], &[
            (a, None, -3), (a, f, 3), (b, None, -1), (b, f, 1),
            (None, None, -2), (None, f, 2),
        ]);
        check(&mut js, &[(a, -3), (b, -1), (None, -2)], &[],
            &[(a, f, -3), (b, f, -1), (None, f, -2)]);
        assert_eq!(js, JoinState::default());
    }

    #[test]
    fn simultaneous_changes_emit_only_net_before_and_after() {
        let mut js = JoinState::default();
        let (a, b, t, f) = (Some(1), Some(2), Some(true), Some(false));
        check(&mut js, &[(a, 2), (b, 1)], &[(a, 1), (None, 1)],
            &[(a, t, 2), (b, None, 1)]);
        check(&mut js, &[(a, -1), (b, 3), (None, 1)], &[(a, -1), (b, 1), (None, -1)],
            &[(a, t, -2), (a, f, 1), (b, None, -1), (b, t, 4), (None, None, 1)]);
        check(&mut js, &[(a, -1), (b, -2)], &[(None, 1), (b, -1), (b, 1)],
            &[(a, f, -1), (b, t, -2)]);
        check(&mut js, &[(None, -1)], &[(b, -1), (None, -1)],
            &[(b, t, -2), (b, f, 2), (None, None, -1)]);
    }

    #[test]
    fn rejected_mark_updates_are_atomic() {
        let mut js = JoinState::default();
        let (a, b) = (Some(1), Some(2));
        check(&mut js, &[(a, i64::MAX), (b, 1)], &[], &[(a, Some(false), i64::MAX), (b, Some(false), 1)]);
        let before = js.clone();
        for limits in [
            RuntimeResourceLimits { max_expansion_rows: 3, ..Default::default() },
            RuntimeResourceLimits { max_expansion_bytes: 32, ..Default::default() },
        ] {
            assert!(step(&mut js, &[], &[(None, 1)], limits).unwrap_err().contains("limit"));
            assert_eq!(js, before);
        }
        assert!(step(&mut js, &[(a, 1)], &[], Default::default()).unwrap_err().contains("overflow"));
        assert!(step(&mut js, &[(a, -1)], &[(b, -1)], Default::default()).unwrap_err().contains("underflow"));
        assert_eq!(js, before);
    }

    fn mark_engine() -> ArrowDag {
        let scan = |id: &str| Node {
            id: id.into(),
            schema: schema(false),
            op: NodeOp::Scan(SourceId {
                relation_id: id.into(), relation_version: "1".into(), schema_fingerprint: "test".into(),
            }),
        };
        let join = Node {
            id: "j".into(),
            schema: schema(true),
            op: NodeOp::Join {
                left: "l".into(), right: "r".into(), join_kind: LeftInMark,
                left_keys: vec![0], right_keys: vec![0],
                left_schema: schema(false), right_schema: schema(false), filter: None,
            },
        };
        ArrowDag {
            schedule: ArrowSchedule::new(vec![scan("l"), scan("r"), join], "j".into(), 3).unwrap(),
            catalogs: vec![], plan_hash: "test".into(), physical_hash: "test".into(),
            limits: Default::default(),
        }
    }

    #[test]
    fn cold_checkpoint_keeps_global_rhs_and_rebuilds_unmatched_keys() {
        let engine = mark_engine();
        let mut state = engine.initial_state().unwrap();
        let a = Some(1);
        check(state.joins.get_mut("j").unwrap(), &[(a, 2)], &[(None, 1)], &[(a, None, 2)]);
        let object = engine.build_cold_chunk_object(
            "test", &state, ColdChunkKindV1::JoinBucket { node_id: "j".into(), bucket: 0 }, state.epoch,
        ).unwrap();
        let refs = std::slice::from_ref(&object.reference);
        engine.stage_cold_chunks("test", &mut state, refs).unwrap();
        let checkpoint = engine.encode_state(&state).unwrap();
        engine.acknowledge_cold_chunks(&mut state, refs).unwrap();
        let mut restored = engine.restore_state(&checkpoint).unwrap();
        assert_eq!(restored.joins, state.joins);
        let js = restored.joins.get_mut("j").unwrap();
        assert!(js.in_mark_rhs(0, 0).has_null);
        let request = EventTimeStateRequest {
            window_key: object.reference.window_key.clone(),
            logical_epoch: restored.epoch, reference: Some(object.reference),
        };
        engine.hydrate_cold_chunk("test", &mut restored, &request, &object.payload).unwrap();
        let js = restored.joins.get_mut("j").unwrap();
        check(js, &[], &[(None, -1)], &[(a, None, -2), (a, Some(false), 2)]);
    }

    fn spilled() -> (ArrowDag, EngineState, Vec<EventTimeStateObject>) {
        let mut engine = mark_engine();
        engine.limits.max_hot_state_bytes = 1;
        let mut state = engine.initial_state().unwrap();
        let probes: Vec<_> = (0..32).map(|i| (Some(i), 1)).collect();
        step(state.joins.get_mut("j").unwrap(), &probes, &[(None, 1)], engine.limits).unwrap();
        let objects = engine.export_cold_chunks("test", &state).unwrap();
        assert!(objects.len() > 2);
        let refs: Vec<_> = objects.iter().map(|o| o.reference.clone()).collect();
        engine.stage_cold_chunks("test", &mut state, &refs).unwrap();
        engine.acknowledge_cold_chunks(&mut state, &refs).unwrap();
        (engine, state, objects)
    }

    fn hydrate(engine: &ArrowDag, state: &mut EngineState, object: &EventTimeStateObject) -> Result<(), String> {
        let request = EventTimeStateRequest {
            window_key: object.reference.window_key.clone(),
            logical_epoch: state.epoch,
            reference: Some(object.reference.clone()),
        };
        engine.hydrate_cold_chunk("test", state, &request, &object.payload).map_err(|e| e.to_string())
    }

    #[test]
    fn temporary_reads_share_one_limit_and_abort_releases_earlier_buckets() {
        let (mut engine, mut state, objects) = spilled();
        let before = state.clone();
        for object in &objects {
            hydrate(&engine, &mut state, object).unwrap();
        }
        let total = state.in_mark_read_bytes;
        state.release_in_mark_reads();
        assert_eq!(state.joins, before.joins);

        // Each chunk fits alone. Only the last one exceeds the combined limit.
        engine.limits.max_checkpoint_bytes = total - 1;
        let (last, earlier) = objects.split_last().unwrap();
        hydrate(&engine, &mut state, last).unwrap();
        state.release_in_mark_reads();
        for object in earlier {
            hydrate(&engine, &mut state, object).unwrap();
        }
        let error = hydrate(&engine, &mut state, last).unwrap_err();
        assert!(error.contains("runtime_checkpoint_bytes"), "{error}");
        assert_eq!(state.in_mark_read_bytes, 0);
        assert_eq!(state.joins, before.joins);
        assert_eq!(state.hydrated_cold_keys, before.hydrated_cold_keys);
        assert_eq!(state.cold_state_refs, before.cold_state_refs);
        assert_eq!(state.bucket_last_epoch, before.bucket_last_epoch);
        engine.limits.max_checkpoint_bytes = total;
        for object in &objects {
            hydrate(&engine, &mut state, object).unwrap();
        }
        assert_eq!(state.in_mark_read_bytes, total);
    }

    #[test]
    fn net_zero_edits_keep_cold_references_even_with_a_global_null_change() {
        let (engine, mut state, objects) = spilled();
        let before = state.clone();
        for object in &objects {
            hydrate(&engine, &mut state, object).unwrap();
        }
        let source = |id: &str| match &engine.schedule.nodes[id].op {
            NodeOp::Scan(source) => source.clone(),
            _ => unreachable!(),
        };
        let inputs = BTreeMap::from([
            (source("l"), vec![input(&[(Some(1), -1)]), input(&[(Some(1), 1)])]),
            (source("r"), vec![input(&[(Some(2), 1), (Some(2), -1), (None, -1)])]),
        ]);
        let mut touched = BTreeSet::new();
        let (delta, _) = engine.schedule.stage_counts_with_values_tracking(
            &inputs, &state.counts, &mut state.groups, &mut state.joins,
            &mut state.analytic_windows, &mut state.watermark_gates, &state.event_frontiers,
            state.bucket_count, engine.limits, false, &mut touched, &mut BTreeSet::new(),
        ).unwrap();
        assert_eq!(delta.iter().map(|b| b.rows.num_rows()).sum::<usize>(), 64);
        assert_eq!(touched, BTreeSet::from([join_bucket_cold_key("j", 0)]));
        for key in touched {
            state.cold_state_refs.remove(&key);
            state.hydrated_cold_keys.remove(&key);
        }
        state.release_in_mark_reads();
        let mut expected = before.cold_state_refs;
        expected.remove(&join_bucket_cold_key("j", 0));
        assert_eq!(state.cold_state_refs, expected);
        assert!(state.hydrated_cold_keys.is_empty());
        assert!(!state.joins["j"].in_mark_rhs(0, 0).has_null);
    }
}
