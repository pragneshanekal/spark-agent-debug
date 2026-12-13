"""Turn Spark UI REST data into a compact bottleneck report an agent can read in one go.

Works against a live driver UI (http://localhost:4040) or a History Server (http://localhost:18080):

    uv run python tools/diag.py --url http://localhost:18080 --app <app-id>      # fetch + report
    uv run python tools/diag.py --raw runs/<run_id>/raw.json                       # re-render a saved run
    uv run python tools/diag.py --compare runs/<a> runs/<b>                         # diff two runs

Design rule: never hand the agent the whole plan + all metrics. Rank, filter, summarize; keep
raw.json on disk so the agent can drill in with jq only when the summary is not enough.
"""
import argparse
import json
import os
import re
import sys
import urllib.request
from collections import defaultdict

# ----------------------------------------------------------------------------- fetch


def _get(url):
    with urllib.request.urlopen(url, timeout=60) as r:
        return json.load(r)


def fetch(ui_url, app_id, description_prefix=None):
    """Pull stages (with task-time quantiles), SQL executions (plan + node metrics) and jobs."""
    base = f"{ui_url.rstrip('/')}/api/v1/applications/{app_id}"
    stages = _get(f"{base}/stages?withSummaries=true&quantiles=0.0,0.25,0.5,0.75,0.95,1.0")
    sql = _get(f"{base}/sql?details=true&planDescription=true&length=10000")
    jobs = _get(f"{base}/jobs")
    if description_prefix:
        sql = [e for e in sql if (e.get("description") or "").startswith(description_prefix)]
        stages = [s for s in stages if (s.get("description") or "").startswith(description_prefix)]
    return {"app_id": app_id, "stages": stages, "sql": sql, "jobs": jobs}


# ----------------------------------------------------------------------------- parsing helpers

_UNITS = {"B": 1, "KiB": 1024, "MiB": 1024 ** 2, "GiB": 1024 ** 3, "TiB": 1024 ** 4,
          "ms": 1, "s": 1000, "m": 60_000, "h": 3_600_000}
_NUM = r"([\d,.]+)\s*(B|KiB|MiB|GiB|TiB|ms|s|m|h)?"


def _num(v, unit):
    return float(v.replace(",", "")) * _UNITS.get(unit or "", 1)


def parse_metric(value):
    """Spark SQL metric strings come in two shapes:
         '8.9 s'                                                       (single task / driver)
         'total (min, med, max (stageId: taskId))\\n2.6 s (192 ms, 643 ms, 688 ms (stage 6.0: task 8))'
    Returns dict(total, min, med, max, stage) with ms / bytes / counts as floats."""
    v = value.strip()
    if "\n" in v:
        body = v.split("\n", 1)[1]
        m = re.match(rf"{_NUM}\s*\({_NUM},\s*{_NUM},\s*{_NUM}\s*\((?:stage\s+(\d+)\.\d+|driver)", body)
        if m:
            g = m.groups()
            return {"total": _num(g[0], g[1]), "min": _num(g[2], g[3]), "med": _num(g[4], g[5]),
                    "max": _num(g[6], g[7]), "stage": int(g[8]) if g[8] else None}
        m = re.match(rf"\({_NUM},\s*{_NUM},\s*{_NUM}\s*\(stage\s+(\d+)", body)  # avg hash probes
        if m:
            g = m.groups()
            return {"total": None, "min": _num(g[0], g[1]), "med": _num(g[2], g[3]),
                    "max": _num(g[4], g[5]), "stage": int(g[6])}
        return {"total": None, "stage": None}
    m = re.match(rf"^{_NUM}$", v)
    if m:
        return {"total": _num(m.group(1), m.group(2)), "stage": None, "single": True}
    return {"total": None, "stage": None}


def fmt_ms(ms):
    if ms is None:
        return "-"
    return f"{ms / 1000:.1f}s" if ms >= 1000 else f"{ms:.0f}ms"


def fmt_bytes(b):
    if not b:
        return "0"
    for u in ("B", "KiB", "MiB", "GiB", "TiB"):
        if b < 1024 or u == "TiB":
            return f"{b:.0f}{u}" if u == "B" else f"{b:.1f}{u}"
        b /= 1024


def fmt_rows(n):
    if n is None:
        return "-"
    return f"{n / 1e6:.2f}M" if n >= 1e6 else (f"{n / 1e3:.1f}K" if n >= 1e3 else f"{n:.0f}")


def _q(stage, metric, q, group=None):
    d = stage.get("taskMetricsDistributions") or {}
    qs = d.get("quantiles") or []
    vals = (d.get(group) or {}).get(metric) if group else d.get(metric)
    return vals[qs.index(q)] if q in qs and vals else None


# ----------------------------------------------------------------------------- plan helpers

def split_plan(desc):
    """Return (final_plan_tree, {plan_number: details_block}) from a 'formatted' plan description."""
    tree, details = desc, {}
    if "== Final Plan ==" in desc:
        start = desc.index("== Final Plan ==")
        end = desc.find("+- == Initial Plan ==", start)
        tree = desc[start:end if end > 0 else None]
    else:
        tree = desc.split("\n\n", 1)[0]
    for block in re.split(r"\n\n+", desc):
        m = re.match(r"^\((\d+)\) (.+)", block.strip())
        if m:
            details[int(m.group(1))] = block.strip()
    return tree.rstrip(), details


def node_rows(node):
    for m in node["metrics"]:
        if m["name"] == "number of output rows":
            return parse_metric(m["value"]).get("total")
    return None


def node_time(node):
    """Best available 'time spent in this node' metric, in ms."""
    best = None
    for m in node["metrics"]:
        if m["name"] in ("duration", "time in aggregation build", "sort time", "scan time", "shuffle write time"):
            p = parse_metric(m["value"])
            if p.get("total") is not None and (best is None or p["total"] > best["total"]):
                best = {**p, "metric": m["name"]}
    return best


def node_stages(node):
    return {p["stage"] for m in node["metrics"] if (p := parse_metric(m["value"])).get("stage") is not None}


def assign_stages(execution, stages):
    """Map every plan node to stage ids. Nodes between two Exchanges run in the same stage, so
    split the plan graph at Exchange edges and let each segment inherit any stage id one of its
    metrics mentions. Segments with no id (single-task stages print no 'stage X: task Y') are
    matched to leftover 1-task stages by elimination, slowest first."""
    nodes = {n["nodeId"]: n for n in execution["nodes"]}
    parent_of = defaultdict(list)
    adj = defaultdict(set)
    for e in execution.get("edges", []):
        parent_of[e["fromId"]].append(e["toId"])
        child, par = nodes.get(e["fromId"]), nodes.get(e["toId"])
        if not child or not par or "Exchange" in (child["nodeName"], par["nodeName"]):
            continue  # an Exchange spans two stages (write side + read side): keep it out of both segments
        adj[e["fromId"]].add(e["toId"])
        adj[e["toId"]].add(e["fromId"])
    # "WholeStageCodegen (N)" cluster nodes have no edges; tie them to operators with wholeStageCodegenId N
    clusters = {int(m.group(1)): nid for nid, n in nodes.items()
                if (m := re.match(r"WholeStageCodegen \((\d+)\)", n["nodeName"]))}
    for nid, n in nodes.items():
        cid = n.get("wholeStageCodegenId")
        if cid is not None and cid in clusters:
            adj[nid].add(clusters[cid])
            adj[clusters[cid]].add(nid)
    seen, seg_of, segments = set(), {}, []
    for nid in nodes:
        if nid in seen:
            continue
        stack, comp = [nid], []
        seen.add(nid)
        while stack:
            cur = stack.pop()
            comp.append(cur)
            for nb in adj[cur]:
                if nb not in seen:
                    seen.add(nb)
                    stack.append(nb)
        for c in comp:
            seg_of[c] = len(segments)
        segments.append(comp)
    seg_stage = {}
    for i, comp in enumerate(segments):
        ids = set().union(*(node_stages(nodes[c]) for c in comp))
        if ids:
            seg_stage[i] = ids
    claimed = set().union(*seg_stage.values()) if seg_stage else set()
    leftovers = sorted([s for s in stages if s["numTasks"] == 1 and s["stageId"] not in claimed],
                       key=lambda s: -s["executorRunTime"])
    unresolved = [i for i, comp in enumerate(segments) if i not in seg_stage and
                  any(nodes[c]["nodeName"].startswith("WholeStageCodegen") or
                      nodes[c]["nodeName"] in ("Window", "BatchEvalPython", "ArrowEvalPython") for c in comp)]
    unresolved.sort(key=lambda i: -max(((node_time(nodes[c]) or {}).get("total") or 0) for c in segments[i]))
    inferred = set()
    for i, st in zip(unresolved, leftovers):
        seg_stage[i] = {st["stageId"]}
        inferred.add(st["stageId"])
    return {nid: seg_stage.get(seg_of[nid], set()) for nid in nodes}, inferred, nodes, parent_of


# ----------------------------------------------------------------------------- analysis

def analyze(raw, top=4):
    stages = [s for s in raw["stages"] if s["status"] == "COMPLETE" and s["numTasks"] > 0]
    sql = sorted(raw["sql"], key=lambda e: -e.get("duration", 0))
    total_task = sum(s["executorRunTime"] for s in stages) or 1
    findings = []

    execution = sql[0] if sql else None
    stage_nodes = defaultdict(list)
    node_stage, inferred, nodes, parent_of = {}, set(), {}, {}
    tree, details = "", {}
    if execution:
        node_stage, inferred, nodes, parent_of = assign_stages(execution, stages)
        for nid, sids in node_stage.items():
            for sid in sids:
                stage_nodes[sid].append(nodes[nid])
        tree, details = split_plan(execution.get("planDescription", ""))
    final_nums = {int(n) for n in re.findall(r"\((\d+)\)", tree)}
    final_details = {k: v for k, v in details.items() if k in final_nums}
    stage_by_id = {s["stageId"]: s for s in stages}

    def plan_args(name):
        out = []
        for k, v in sorted(final_details.items()):
            head = v.split("\n", 1)[0]
            if re.match(rf"^\(\d+\) (\* )?{re.escape(name)}\b", head):
                args = [ln for ln in v.split("\n") if ln.startswith(
                    ("Arguments:", "Join type:", "Left keys", "Right keys", "Keys", "Functions"))]
                out.append((k, head, args))
        return out

    def stage_label(sid):
        keep = ("Window", "SortMergeJoin", "BroadcastHashJoin", "ShuffledHashJoin", "BatchEvalPython",
                "ArrowEvalPython", "HashAggregate", "SortAggregate", "ObjectHashAggregate", "Scan parquet",
                "Generate", "Expand", "BroadcastNestedLoopJoin", "CartesianProduct", "Sort")
        seen = []
        for n in stage_nodes.get(sid, []):
            if n["nodeName"] in keep and n["nodeName"] not in seen:
                seen.append(n["nodeName"])
        return ", ".join(seen) or "-"

    # 1. a stage doing real work on a single task
    for s in stages:
        if s["numTasks"] == 1 and s["executorRunTime"] >= 0.1 * total_task and s["executorRunTime"] > 1000:
            names = {n["nodeName"] for n in stage_nodes.get(s["stageId"], [])}
            single_ex = [d for d in plan_args("Exchange") if any("SinglePartition" in a for a in d[2])]
            windows = plan_args("Window")
            hint = "Find the operator that needs one partition (global sort/window/limit, coalesce(1), repartition(1))."
            if ("Window" in names or windows) and single_ex:
                hint = ("Window with no partitionBy: every row is shuffled to one task and sorted there. Partition the "
                        "window by the entity it really sequences over. If the logic compares adjacent rows of the same "
                        "key, partitionBy(that key) gives identical results and spreads the work.")
            ev = [f"stage {s['stageId']}{' (operator mapping inferred)' if s['stageId'] in inferred else ''}: "
                  f"{stage_label(s['stageId'])}; shuffle read {fmt_bytes(s['shuffleReadBytes'])} / "
                  f"{fmt_rows(s['shuffleReadRecords'])} rows; peak mem {fmt_bytes(_q(s, 'peakExecutionMemory', 1.0))}"]
            ev += [f"plan ({k}) {h}: {' | '.join(a)[:300]}" for k, h, a in (single_ex + windows)[:3]]
            findings.append({
                "kind": "single-partition", "impact_ms": s["executorRunTime"],
                "title": f"Stage {s['stageId']} runs on 1 task for {fmt_ms(s['executorRunTime'])} "
                         f"({100 * s['executorRunTime'] / total_task:.0f}% of all task time)",
                "evidence": ev, "hint": hint})

    # 2. skewed tasks inside a multi-task stage
    for s in stages:
        if s["numTasks"] < 2:
            continue
        med, mx = _q(s, "executorRunTime", 0.5), _q(s, "executorRunTime", 1.0)
        if not med or not mx or mx < 1000 or mx / max(med, 1) < 3:
            continue
        rmed = _q(s, "readRecords", 0.5, "shuffleReadMetrics")
        rmax = _q(s, "readRecords", 1.0, "shuffleReadMetrics")
        rec = f"; shuffle records per task: median {fmt_rows(rmed)} vs max {fmt_rows(rmax)}" if rmax else ""
        findings.append({
            "kind": "skew", "impact_ms": mx - med,
            "title": f"Stage {s['stageId']} is skewed: slowest task {fmt_ms(mx)} vs median {fmt_ms(med)} ({mx / max(med, 1):.1f}x)",
            "evidence": [f"stage {s['stageId']}: {stage_label(s['stageId'])}{rec}"],
            "hint": "One key (often a null / default / 'guest' id) dominates a join or partition key. Check the key "
                    "distribution. Options: broadcast the other side, AQE skew join (spark.sql.adaptive.skewJoin.*), "
                    "salt the hot key, or process the hot key in its own branch and union."})

    # 3. Python UDFs
    for n in nodes.values():
        if n["nodeName"] in ("BatchEvalPython", "ArrowEvalPython", "FlatMapGroupsInPandas", "MapInPandas"):
            sent_raw = next((m["value"] for m in n["metrics"] if m["name"] == "data sent to Python workers"), None)
            sent = fmt_bytes(parse_metric(sent_raw).get("total")) if sent_raw else "?"
            st_time = max((stage_by_id[sid]["executorRunTime"] for sid in node_stage.get(n["nodeId"], set())
                           if sid in stage_by_id), default=0)
            findings.append({
                "kind": "python-udf", "impact_ms": st_time * 0.3,
                "title": f"{n['nodeName']}: {fmt_rows(node_rows(n))} rows serialized to Python workers ({sent} sent)",
                "evidence": [f"plan ({k}) {h}: {' | '.join(a)[:300]}" for k, h, a in plan_args(n["nodeName"])][:2],
                "hint": "Row-at-a-time Python UDF: every row leaves the JVM and whole-stage codegen breaks here. "
                        "Rewrite with built-ins (when/otherwise, regexp_*, date functions); pandas_udf if it truly needs Python."})

    # 4. shuffle joins where one side is small enough to broadcast
    stats = re.findall(r"ShuffleQueryStage \((\d+)\), Statistics\(sizeInBytes=([\d.]+) (B|KiB|MiB|GiB)", tree)
    small = [(int(k), _num(v, u)) for k, v, u in stats if _num(v, u) <= 64 * 1024 ** 2]
    for k, h, a in plan_args("SortMergeJoin"):
        seg = tree[tree.index(f"({k})"):][:4000]  # the stages feeding this join follow it in the tree
        feeding = [(sk, sz) for sk, sz in small if f"({sk})" in seg]
        if feeding:
            sk, sz = min(feeding, key=lambda x: x[1])
            findings.append({
                "kind": "broadcast-candidate", "impact_ms": 0,
                "title": f"SortMergeJoin ({k}) shuffles and sorts both sides, but one side is only {fmt_bytes(sz)}",
                "evidence": [f"plan ({k}) {h}: {' | '.join(a)[:300]}", f"ShuffleQueryStage ({sk}) sizeInBytes={fmt_bytes(sz)}"],
                "hint": "The small side fits in a broadcast. Check spark.sql.autoBroadcastJoinThreshold (set to -1 "
                        "somewhere?) or use F.broadcast(small_df). Broadcasting also removes join-key skew."})

    # 5. spill
    for s in stages:
        if s["diskBytesSpilled"] > 0:
            findings.append({
                "kind": "spill", "impact_ms": s["executorRunTime"] * 0.2,
                "title": f"Stage {s['stageId']} spilled {fmt_bytes(s['diskBytesSpilled'])} to disk",
                "evidence": [f"stage {s['stageId']}: {stage_label(s['stageId'])}, memory spill {fmt_bytes(s['memoryBytesSpilled'])}"],
                "hint": "Partitions too big for execution memory: more shuffle partitions / AQE advisory size, "
                        "fix skew first, or prune columns earlier."})

    # 6. joins that multiply rows
    children_of = defaultdict(list)
    for c, ps in parent_of.items():
        for p in ps:
            children_of[p].append(c)
    for n in nodes.values():
        if "Join" not in n["nodeName"] or node_rows(n) is None:
            continue
        child_rows = []
        for c in children_of[n["nodeId"]]:
            cur, hops = nodes.get(c), 0
            while cur and node_rows(cur) is None and hops < 8:
                nxt = children_of[cur["nodeId"]]
                cur, hops = (nodes.get(nxt[0]) if nxt else None), hops + 1
            if cur and node_rows(cur):
                child_rows.append(node_rows(cur))
        if child_rows and node_rows(n) > 1.5 * max(child_rows):
            findings.append({
                "kind": "join-explosion", "impact_ms": 0,
                "title": f"{n['nodeName']} outputs {fmt_rows(node_rows(n))} rows from inputs of "
                         f"{', '.join(fmt_rows(c) for c in child_rows)}",
                "evidence": [], "hint": "Duplicate keys on both sides. Dedupe the dimension or tighten the join keys."})

    findings.sort(key=lambda f: -f["impact_ms"])

    hot_stages = []
    for s in sorted(stages, key=lambda s: -s["executorRunTime"])[:top]:
        hot_stages.append({
            "stage": s["stageId"], "tasks": s["numTasks"], "task_time": s["executorRunTime"],
            "share": s["executorRunTime"] / total_task, "med": _q(s, "executorRunTime", 0.5),
            "max": _q(s, "executorRunTime", 1.0), "spill": s["diskBytesSpilled"],
            "shuffle_r": s["shuffleReadBytes"], "shuffle_w": s["shuffleWriteBytes"], "input": s["inputBytes"],
            "ops": stage_label(s["stageId"]), "inferred": s["stageId"] in inferred})

    hot_nodes = sorted(((t["total"], n, t) for n in nodes.values() if (t := node_time(n)) and t.get("total")),
                       key=lambda x: -x[0])[:8]

    return {"findings": findings, "hot_stages": hot_stages, "hot_nodes": hot_nodes, "tree": tree,
            "total_task_ms": total_task, "execution": execution, "node_stage": node_stage}


# ----------------------------------------------------------------------------- render

def render(raw, a):
    b = raw.get("bench", {})
    ex = a["execution"] or {}
    lines = [f"# Spark bottleneck report: {b.get('run_id', raw.get('app_id'))}"
             + (f" ({b['label']})" if b.get("label") else ""), ""]
    if b:
        lines.append(f"- wall: **{b['wall_secs']}s** | correctness: **{'OK' if b['correct'] else 'FAIL'}** "
                     f"({b['correctness']}) | master {b['master']}")
    lines.append(f"- SQL execution {ex.get('id')} '{ex.get('description', '')}' took {fmt_ms(ex.get('duration'))}; "
                 f"total task time {fmt_ms(a['total_task_ms'])} across {len(raw['stages'])} stages")
    lines += ["", "## Findings (ranked by estimated time impact)", ""]
    if not a["findings"]:
        lines.append("No rule fired. Read the hot stages / nodes below.")
    for i, f in enumerate(a["findings"], 1):
        lines.append(f"{i}. **[{f['kind']}] {f['title']}**")
        lines += [f"   - {e}" for e in f["evidence"]]
        lines.append(f"   - fix direction: {f['hint']}")
    lines += ["", "## Hot stages", "",
              "| stage | tasks | task time | share | task med / max | spill | shuffle read / write | input | operators |",
              "|---|---|---|---|---|---|---|---|---|"]
    for h in a["hot_stages"]:
        lines.append(f"| {h['stage']}{'*' if h['inferred'] else ''} | {h['tasks']} | {fmt_ms(h['task_time'])} | "
                     f"{100 * h['share']:.0f}% | {fmt_ms(h['med'])} / {fmt_ms(h['max'])} | {fmt_bytes(h['spill'])} | "
                     f"{fmt_bytes(h['shuffle_r'])} / {fmt_bytes(h['shuffle_w'])} | {fmt_bytes(h['input'])} | {h['ops']} |")
    if any(h["inferred"] for h in a["hot_stages"]):
        lines.append("\n\\* operator mapping inferred: single-task stages don't tag their metrics with a stage id")
    lines += ["", "## Hot plan nodes (by time metric)", "",
              "| node | stage | metric | total | min / med / max | rows out |", "|---|---|---|---|---|---|"]
    for total, n, t in a["hot_nodes"]:
        dist = (f"{fmt_ms(t.get('min'))} / {fmt_ms(t.get('med'))} / {fmt_ms(t.get('max'))}"
                if "max" in t else "single value (1 task)")
        sids = ",".join(str(s) for s in sorted(a["node_stage"].get(n["nodeId"], []))) or "?"
        lines.append(f"| {n['nodeName']} | {sids} | {t['metric']} | {fmt_ms(total)} | {dist} | {fmt_rows(node_rows(n))} |")
    lines += ["", "## Final physical plan (after AQE)", "", "```", a["tree"], "```", "",
              "_Full plan with node details, node metrics and stage quantiles: raw.json in this run folder "
              "(e.g. jq -r '.sql[0].planDescription' raw.json)._", ""]
    return "\n".join(lines)


# ----------------------------------------------------------------------------- compare + history

def previous_run(history_path, run_id):
    if not os.path.exists(history_path):
        return None
    prev = None
    with open(history_path) as f:
        for line in f:
            r = json.loads(line)
            if r["run_id"] == run_id:
                return prev
            prev = r
    return prev


def compare(dir_a, dir_b):
    ra, rb = (json.load(open(os.path.join(d, "raw.json"))) for d in (dir_a, dir_b))
    aa, ab = analyze(ra), analyze(rb)
    return "\n".join([
        f"# {ra['bench']['label'] or dir_a}  ->  {rb['bench']['label'] or dir_b}", "",
        f"- wall {ra['bench']['wall_secs']}s -> {rb['bench']['wall_secs']}s; total task time "
        f"{fmt_ms(aa['total_task_ms'])} -> {fmt_ms(ab['total_task_ms'])}; after-run correctness: {rb['bench']['correctness']}",
        "- findings before: " + ("; ".join(f["title"] for f in aa["findings"]) or "none"),
        "- findings after:  " + ("; ".join(f["title"] for f in ab["findings"]) or "none"), ""])


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--url", help="Spark UI or History Server base URL")
    ap.add_argument("--app", help="application id; default = most recent")
    ap.add_argument("--raw", help="re-render a saved raw.json")
    ap.add_argument("--compare", nargs=2, metavar=("RUN_DIR_A", "RUN_DIR_B"))
    ap.add_argument("--description-prefix", default=None, help="only SQL executions / stages whose description starts with this")
    ap.add_argument("--top", type=int, default=4)
    args = ap.parse_args()
    if args.compare:
        print(compare(*args.compare))
        return
    if args.raw:
        raw = json.load(open(args.raw))
    elif args.url:
        app = args.app or _get(f"{args.url.rstrip('/')}/api/v1/applications?limit=1")[0]["id"]
        raw = fetch(args.url, app, args.description_prefix)
    else:
        ap.error("give --url, --raw or --compare")
    print(render(raw, analyze(raw, top=args.top)))


if __name__ == "__main__":
    main()
