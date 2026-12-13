"""Bench harness: run the pipeline once, verify its output, and write a bottleneck report.

    uv run python tools/bench.py --label "baseline" --set-baseline   # first run: record expected output
    uv run python tools/bench.py --label "fix: partition window"     # every later run: must match baseline

Each run writes runs/<run_id>/{report.md, raw.json, result.json} and appends one line to
runs/history.jsonl. Exit code 1 if the output no longer matches the baseline.

The report is collected from the live Spark UI REST API *before* the session stops, so no
History Server is needed. Event logs are still written to eventlogs/ for deeper drill-down
with the History Server / spark-history MCP.
"""
import argparse
import datetime as dt
import importlib
import json
import os
import sys
import time

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)
sys.path.insert(0, os.path.join(ROOT, "tools"))

from pyspark.sql import SparkSession, functions as F  # noqa: E402

import diag  # noqa: E402

PIPELINE_TAG = "pipeline"


def output_fingerprint(spark, path):
    """Order-independent fingerprint of the output: row count, schema, and a sum of row hashes."""
    df = spark.read.parquet(path)
    cols = sorted(df.columns)
    row = df.select(F.count("*").alias("rows"),
                    F.sum(F.xxhash64(*[F.col(c) for c in cols])).alias("hash")).first()
    return {"rows": row["rows"], "hash": str(row["hash"]),
            "schema": ", ".join(f"{f.name}:{f.dataType.simpleString()}"
                                for f in sorted(df.schema.fields, key=lambda f: f.name))}


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--pipeline", default="pipeline.orders_pipeline")
    ap.add_argument("--data", default=os.path.join(ROOT, "data"))
    ap.add_argument("--master", default="local[4]")
    ap.add_argument("--label", default="")
    ap.add_argument("--set-baseline", action="store_true", help="record this run's output as the expected output")
    ap.add_argument("--top", type=int, default=4, help="how many hot stages to detail in the report")
    args = ap.parse_args()

    run_id = dt.datetime.now().strftime("%Y%m%d-%H%M%S")
    run_dir = os.path.join(ROOT, "runs", run_id)
    os.makedirs(run_dir, exist_ok=True)
    os.makedirs(os.path.join(ROOT, "eventlogs"), exist_ok=True)

    spark = (SparkSession.builder.master(args.master).appName(f"bench:{args.pipeline}:{run_id}")
             .config("spark.driver.memory", "4g")
             .config("spark.eventLog.enabled", "true")
             .config("spark.eventLog.dir", "file://" + os.path.join(ROOT, "eventlogs"))
             .config("spark.ui.showConsoleProgress", "false")
             .config("spark.sql.ui.explainMode", "formatted")
             .getOrCreate())
    spark.sparkContext.setLogLevel("ERROR")
    sc = spark.sparkContext

    module = importlib.import_module(args.pipeline)
    out_path = os.path.join(run_dir, "output")

    sc.setJobDescription(f"{PIPELINE_TAG}: {args.pipeline}")
    t0 = time.time()
    module.build(spark, args.data).write.mode("overwrite").parquet(out_path)
    wall = time.time() - t0

    sc.setJobDescription("verify: output fingerprint")
    fp = output_fingerprint(spark, out_path)

    baseline_path = os.path.join(ROOT, "baseline", "expected_output.json")
    if args.set_baseline:
        with open(baseline_path, "w") as f:
            json.dump(fp, f, indent=2)
        correct, why = True, "baseline recorded"
    elif os.path.exists(baseline_path):
        with open(baseline_path) as f:
            expected = json.load(f)
        diffs = [k for k in ("rows", "schema", "hash") if expected[k] != fp[k]]
        correct = not diffs
        why = "output matches baseline" if correct else "MISMATCH in " + ", ".join(diffs)
    else:
        correct, why = False, "no baseline yet: run with --set-baseline first"

    raw = diag.fetch(sc.uiWebUrl, sc.applicationId, description_prefix=PIPELINE_TAG)
    spark.stop()

    raw["bench"] = {"run_id": run_id, "label": args.label, "pipeline": args.pipeline,
                    "wall_secs": round(wall, 2), "correct": correct, "correctness": why,
                    "fingerprint": fp, "master": args.master}
    with open(os.path.join(run_dir, "raw.json"), "w") as f:
        json.dump(raw, f)
    analysis = diag.analyze(raw, top=args.top)
    report = diag.render(raw, analysis)
    with open(os.path.join(run_dir, "report.md"), "w") as f:
        f.write(report)

    summary = {**raw["bench"], "top_finding": analysis["findings"][0]["title"] if analysis["findings"] else None}
    summary.pop("fingerprint")
    with open(os.path.join(run_dir, "result.json"), "w") as f:
        json.dump(summary, f, indent=2)
    with open(os.path.join(ROOT, "runs", "history.jsonl"), "a") as f:
        f.write(json.dumps(summary) + "\n")

    prev = diag.previous_run(os.path.join(ROOT, "runs", "history.jsonl"), run_id)
    delta = f" (prev {prev['wall_secs']}s, {prev['label'] or prev['run_id']})" if prev else ""
    print(f"run {run_id}: {wall:.1f}s{delta} | {why}")
    print(f"report: {os.path.relpath(os.path.join(run_dir, 'report.md'), ROOT)}")
    sys.exit(0 if correct else 1)


if __name__ == "__main__":
    main()
