# Finding kinds: confirm, fix, traps

## single-partition
- **Confirm:** a stage with 1 task doing most of the work; the plan shows `Exchange SinglePartition` under a `Window`, `Sort` (global orderBy), `GlobalLimit`, or a `coalesce(1)` / `repartition(1)`.
- **Fix:** Window → add `partitionBy(<entity key>)`. A global `lag/lead` ordered by `(key, ts, ...)` that only compares rows of the same key equals `partitionBy(key).orderBy(ts, ...)`. A global `row_number` used for dedup → `partitionBy(dedup key)`. A global sort before write → usually unnecessary; use `sortWithinPartitions`.
- **Traps:** a genuinely global ranking (top N overall) can't be partitioned; use a two-step top-N (per partition, then global) instead. After partitioning, the hottest key becomes the new bottleneck (see skew).

## skew
- **Confirm:** max task time ≥ 3x median in one stage; shuffle records per task max ≫ median. Find the key: `df.groupBy(key).count().orderBy(desc("count")).show()`.
- **Fix (join):** broadcast the small side; AQE skew join handles it automatically only above `spark.sql.adaptive.skewJoin.skewedPartitionThresholdInBytes` (256MB default), so it won't trigger on small local data; salt the key (explode the small side × N salts); or split the hot key into its own join and union.
- **Fix (window / groupBy):** a hot key inside a window can't be split without changing semantics; pre-aggregate if possible, or accept it and say so. For aggregations, a two-phase (salted partial then final) aggregate works for associative functions.
- **Traps:** salting changes nothing semantically for equi-joins but breaks `countDistinct` / non-associative aggregates if applied naively.

## python-udf
- **Confirm:** `BatchEvalPython` (row UDF) or `ArrowEvalPython` (pandas UDF) node; "data sent to Python workers".
- **Fix:** rewrite with built-ins: `when/otherwise`, `regexp_extract`, `date_trunc`, `element_at`, higher-order `transform/filter`. Keep pandas_udf only for logic with no SQL equivalent.
- **Traps:** boundary conditions (`<` vs `<=`), null handling (UDF returned None for None; `when` without `otherwise` also returns null, OK), type coercion (UDF did `float(decimal)`; compare against the decimal directly, with decimal literals if precision matters).

## broadcast-candidate
- **Confirm:** `SortMergeJoin` where one input `ShuffleQueryStage` is small (≤ tens of MB). Look for `autoBroadcastJoinThreshold` set to -1 in code or job config.
- **Fix:** `F.broadcast(small_df)` on the join, or restore the threshold. Prefer the hint for a known-small dimension, so a global config isn't changed for other joins.
- **Traps:** broadcasting the preserved side of an outer join is not allowed (left join → only the right side can be broadcast); Spark silently falls back to a shuffle join. Very large broadcasts cause driver OOM; that's usually why someone set -1. If a later operator (window / groupBy) shuffles on the **same key**, the sort-merge join's shuffle was being reused, and broadcasting just moves that shuffle downstream: expect little or no gain locally. It can still pay off on a cluster (no shuffle of the dimension, no sort for the join), so report it as a cluster-scale candidate, not a local win.

## spill
- **Confirm:** disk spill > 0 in the stage; often together with skew or too few partitions.
- **Fix:** fix skew first; then `spark.sql.shuffle.partitions` / `spark.sql.adaptive.advisoryPartitionSizeInBytes`; select fewer columns before wide operations.

## join-explosion
- **Confirm:** join output rows ≫ both inputs.
- **Fix:** dedupe the dimension (`dropDuplicates([key])` or a window keeping the latest row), or add the missing join key (often a date/effective-range condition).
- **Traps:** this usually changes the output; it's a bug fix, not a tuning change. Ask before updating the baseline.
