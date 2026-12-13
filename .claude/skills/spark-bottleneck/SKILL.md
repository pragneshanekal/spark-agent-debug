---
name: spark-bottleneck
description: Find and fix performance bottlenecks in a Spark / PySpark pipeline with a measured loop (run bench, read the compact bottleneck report, change code, re-run, verify output is identical). Use when a Spark job is slow, when asked to optimize/tune a pipeline, or when given a Spark plan, stage metrics, or a Spark UI / History Server link.
---

# Spark bottleneck loop

You are tuning a pipeline whose **output is a contract**. Speed only counts if the output is identical.

## Tools in this repo

| Command | What it gives you |
|---|---|
| `make bench LABEL="..."` | Runs the pipeline once, checks the output against `baseline/expected_output.json`, writes `runs/<id>/report.md` (read this), `raw.json` (drill-down), `result.json`. Exit 1 = output changed. |
| `make baseline` | Records the expected output. Only on the original, unmodified code, or when the user approves a semantic change. |
| `make report RUN=runs/<id>` | Re-renders a report from a saved run. |
| `make compare A=runs/<a> B=runs/<b>` | Before/after summary. |
| `cat runs/history.jsonl` | Every run: label, wall secs, correctness, top finding. |
| spark-history MCP (optional) | `make history-server`, then the `spark-history` MCP tools for interactive drill-down into any past app (event logs in `eventlogs/`). |

## The loop

1. **Measure first.** If there is no run for the current code, `make bench LABEL="baseline"` (add `make baseline` first if `baseline/` is empty). Never optimize from reading code alone.
2. **Read `report.md`**, not raw.json. Start with Findings; they are ranked by estimated impact. Confirm a finding against the plan and hot-stage table before acting on it.
3. **Map the finding to code.** Plan nodes have no line numbers. Map them through what they reference: column names in Window / join keys / UDF names in `Arguments:`, the operator type, and the step comments (`# step: ...`) in the pipeline. If a mapping is ambiguous, `jq -r '.sql[0].planDescription' runs/<id>/raw.json` gives every node's details.
4. **Change one thing per iteration.** One finding → one minimal edit, so the timing delta is attributable.
5. **Re-run** `make bench LABEL="<what you changed>"`.
   - exit 1 (output mismatch): your change altered semantics. Revert or fix; never update the baseline to make it pass.
   - slower or no change: revert and note it.
6. **Re-read the new report.** Fixing one bottleneck usually exposes the next (e.g. a global window fixed with `partitionBy(key)` reveals that key's skew).
7. **Stop** when the top finding's impact is small (< ~10% of task time), wall time stops improving across two iterations, or after ~6 iterations. Then summarize: table of runs (label, wall, correctness) and the remaining findings you did not fix and why.

## Reading the report

See `references/patterns.md` for each finding kind: how to confirm it in the plan, the usual fixes, and the semantic traps of each fix. Read it the first time a finding kind appears.

## Rules

- Local timings are noisy (±10%). Treat a change under ~10% as noise unless repeated.
- Local mode hides some problems (no network shuffle, one machine's memory). Say so when a fix's benefit depends on cluster scale.
- Don't change Spark configs globally to win a benchmark (e.g. raising memory); prefer code / plan changes. Config changes are fine when the config is itself the bug (e.g. a stale `autoBroadcastJoinThreshold=-1`), and say why in a code comment.
- Floating point aggregates are not order-stable; if a correct rewrite breaks the hash only because of float summation order, tell the user instead of fudging the check.
