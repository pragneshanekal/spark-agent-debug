# spark-agent-debug

A closed loop for tuning Spark pipelines: run → measure → read a compact bottleneck report → change code → re-run → verify output is identical.

- Pipeline under test: `pipeline/orders_pipeline.py` (`build(spark, data_dir) -> DataFrame`). Its output is the contract.
- For any "make it faster" / "find the bottleneck" request, follow the `spark-bottleneck` skill (`.claude/skills/spark-bottleneck/SKILL.md`).
- Run everything through `make` (sets JAVA_HOME to Java 17; PySpark 3.5 doesn't support newer JDKs).
- Never edit `baseline/expected_output.json` or run `make baseline` to make a failing correctness check pass. Ask the user.
- `runs/`, `data/`, `eventlogs/` are generated; don't commit them.
