# spark-agent-debug

A closed loop for finding and fixing Spark bottlenecks with a coding agent (Claude Code), with no copying plans out of the Spark UI.

```
make bench ──▶ runs/<id>/report.md ──▶ agent reads findings ──▶ edits pipeline ──┐
     ▲                                                                            │
     └────────── output must match baseline (row count + schema + row-hash) ◀─────┘
```

## How it works

| Piece | File | Role |
|---|---|---|
| Bench harness | `tools/bench.py` | Runs the pipeline, times it, fingerprints the output (count + schema + `sum(xxhash64(*))`), and compares it to `baseline/expected_output.json`. Collects metrics from the **live driver UI REST API before the session stops**, so no History Server is needed. |
| Report | `tools/diag.py` | Turns stages + SQL plan + node metrics into a ~100-line `report.md`: ranked findings, hot stages, hot plan nodes, the final AQE plan. Maps plan operators to stages, including single-task stages Spark doesn't tag. Also works against any History Server (`--url`). |
| Skill | `.claude/skills/spark-bottleneck/` | The loop protocol (measure → one change → re-run → verify → stop rules) and a reference of finding kinds, their fixes and semantic traps. |
| MCP (optional) | `.mcp.json` | Kubeflow `mcp-apache-spark-history-server` for interactive drill-down into past apps. Run `make history-server` first. |
| Demo pipeline | `pipeline/orders_pipeline.py` | Deliberately slow: global window (no `partitionBy`), row-at-a-time Python UDF, broadcast disabled on a 10 MiB dimension, 35% hot key. |

Findings it detects: `single-partition`, `skew`, `python-udf`, `broadcast-candidate`, `spill`, `join-explosion`.

## Use

Requires Java 17 (PySpark 3.5 doesn't support newer JDKs; the Makefile selects it), and `uv`.

```bash
make setup && make data      # 4M synthetic orders
make baseline                # record expected output from the original code
claude "make the pipeline faster"   # the skill drives the loop
```

Manual: `make bench LABEL="what I changed"`, `make report RUN=runs/<id>`, `make compare A=runs/<a> B=runs/<b>`, `cat runs/history.jsonl`.

## Example session (local[4], M-series Mac)

| wall | output | change | top finding after the run |
|---|---|---|---|
| 12.1s | OK | baseline | Stage runs on 1 task for 7.0s (35% of task time): Window with no partitionBy |
| 8.6s | OK | `Window.partitionBy("customer_id")` | BatchEvalPython: 3.2M rows sent to Python |
| 5.6s | OK | UDF → `when/otherwise` | SortMergeJoin with a 10 MiB side |
| 5.6s | OK | `F.broadcast(customers)` | none. **No local gain** (the window re-shuffles on the same key), so reverted per the loop rules |
| 6.0s | **FAIL** | guard test: `< 250` → `<= 250` | harness exits 1 (output hash mismatch) |

Overall about 2.1x faster with identical output. The repo ships with the original slow pipeline so the loop can be tried from scratch.

## Porting to a real job

- **Any Spark:** wrap your job like `bench.py` does: `setJobDescription("pipeline: ...")` around the write, then `diag.fetch(sc.uiWebUrl, sc.applicationId, "pipeline")` before `spark.stop()`.
- **Completed apps:** `python tools/diag.py --url http://<history-server>:18080 --app <id>`.
- **Databricks:** the in-process path works on classic compute (the driver can reach its own UI). On serverless there is no Spark UI; that needs an event-log parser or a `QueryExecutionListener` instead (not built yet).
- **Reproducing locally:** sample so the key distribution is kept (stratify by join / partition keys). A uniform sample hides skew.

## Known limits

- Plan nodes carry no source line numbers. The agent maps them by column / UDF names and `# step:` comments.
- Rules are heuristics on one SQL execution (the slowest with the `pipeline` tag). Multi-action jobs need one tag per action.
- Float aggregates aren't order-stable, so the hash guard assumes exact types (decimal / long), as the demo uses.
