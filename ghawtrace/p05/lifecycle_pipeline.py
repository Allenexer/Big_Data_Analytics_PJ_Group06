"""Build a reproducible P05-T02 lifecycle batch from the P03 weekly panel.

    python -m ghawtrace.p05.lifecycle_pipeline --p03-batch <P03 batch> --output-root <dir>

The batch holds one row per dormancy, recovery or burst interval of every workflow.
"""
import argparse
from collections import Counter
from datetime import date, datetime, timedelta, timezone
import hashlib
from itertools import groupby
import json
from pathlib import Path
import platform
from tempfile import TemporaryDirectory

import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq

from ghawtrace.feature_pipeline import existing_batch, sha256_file, write_json
from ghawtrace.p05.lifecycle import (
    INTERFACE_VERSION, FROZEN_CONFIG, POSITION_KEYS, config_digest, detect_workflow)
from ghawtrace.p05.lifecycle_benchmark import benchmark

WEEK_FILE = "workflow_week.parquet"
INTERVAL_FILE = "lifecycle_intervals.parquet"
OUTPUT_FILES = (INTERVAL_FILE,)
CODE_FILES = ("lifecycle.py", "lifecycle_benchmark.py", "lifecycle_pipeline.py")
ANCHOR = date(1970, 1, 5)  # a Monday; the detector counts weeks from here
STATES = ("before_first_observation", "partial", "complete", "unknown")
PANEL_COLUMNS = ("repo_id", "workflow_path", "week_start_utc", "observation_state", "run_count", "skipped_count")
COUNT_COLUMNS = {"run_count": "all runs created in the week",
                 "effective_runs": "runs created in the week that were not skipped"}

INTERVAL_SCHEMA = pa.schema([
    ("repo_id", pa.int64()), ("workflow_path", pa.string()),
    ("interval_type", pa.string()), ("detection_status", pa.string()),
    ("start_week_utc", pa.date32()), ("end_week_utc", pa.date32()), ("alarm_week_utc", pa.date32()),
    ("detection_delay_weeks", pa.int32()), ("length_weeks", pa.int32()), ("boundary", pa.string()),
    ("n_prior_weeks", pa.int32()), ("n_prior_active_weeks", pa.int32()),
    ("threshold_weeks", pa.int32()), ("baseline_gap_p95_weeks", pa.float64()),
    ("recovery_week_utc", pa.date32()),
    ("dormancy_start_week_utc", pa.date32()), ("dormancy_end_week_utc", pa.date32()),
    ("baseline_weekly_median", pa.float64()), ("threshold_run_count", pa.int32()),
    ("peak_run_count", pa.int32()),
])
# Detector field, Arrow column, and whether the value is a week index.
COLUMNS = (
    ("start", "start_week_utc", "week"), ("end", "end_week_utc", "week"),
    ("alarm", "alarm_week_utc", "week"), ("delay", "detection_delay_weeks", "value"),
    ("length", "length_weeks", "value"), ("boundary", "boundary", "value"),
    ("n_prior_weeks", "n_prior_weeks", "value"), ("n_prior_active_weeks", "n_prior_active_weeks", "value"),
    ("threshold_weeks", "threshold_weeks", "value"), ("gap_p95_weeks", "baseline_gap_p95_weeks", "value"),
    ("recovery", "recovery_week_utc", "week"), ("dormancy_start", "dormancy_start_week_utc", "week"),
    ("dormancy_end", "dormancy_end_week_utc", "week"), ("baseline_weekly_median", "baseline_weekly_median", "value"),
    ("threshold_run_count", "threshold_run_count", "value"), ("peak_run_count", "peak_run_count", "value"),
)


def week_number(day):
    """Calendar Monday -> detector week index."""
    return (day - ANCHOR).days // 7


def week_date(index):
    """Detector week index -> calendar Monday."""
    return ANCHOR + timedelta(weeks=index)


def iso_week(index):
    return None if index is None else week_date(index).isoformat()


def read_panel(source, count_column="run_count"):
    """Read ``workflow_week`` and check the grid the detector relies on.

    Returns ``{(repo_id, workflow_path): [(week index, state, count or None)]}`` sorted by
    week, and the file inventory.
    """
    path = Path(source).resolve()
    week_file = path / WEEK_FILE if path.is_dir() else path
    if not week_file.is_file():
        raise ValueError(f"P03 weekly panel not found: {week_file}")
    if count_column not in COUNT_COLUMNS:
        raise ValueError(f"count_column must be one of {sorted(COUNT_COLUMNS)}")
    table = pq.read_table(week_file, columns=list(PANEL_COLUMNS))
    schema = table.schema
    for name in ("repo_id", "run_count", "skipped_count"):
        if not pa.types.is_integer(schema.field(name).type):
            raise ValueError(f"{name} must be an integer column")
    for name in ("workflow_path", "observation_state"):
        if not (pa.types.is_string(schema.field(name).type)
                or pa.types.is_large_string(schema.field(name).type)):
            raise ValueError(f"{name} must be a string column")
    if not pa.types.is_date32(schema.field("week_start_utc").type):
        raise ValueError("week_start_utc must be a date column")
    states = set(pc.unique(table["observation_state"]).to_pylist())
    if not states <= set(STATES):
        raise ValueError(f"Unknown observation states: {sorted(states - set(STATES))}")
    if any((day - ANCHOR).days % 7 for day in pc.unique(table["week_start_utc"]).to_pylist()):
        raise ValueError("week_start_utc must hold Mondays")
    complete = pc.equal(table["observation_state"], "complete")
    if pc.sum(pc.and_(complete, pc.is_null(table["run_count"]))).as_py():
        raise ValueError("Complete weeks must carry a run count")
    if count_column == "run_count":
        counts = table["run_count"]
    else:
        counts = pc.subtract(table["run_count"], pc.fill_null(table["skipped_count"], 0))
    lowest = pc.min(counts).as_py()
    if lowest is not None and lowest < 0:
        raise ValueError(f"Negative {count_column} in the panel")

    order = pc.sort_indices(table, sort_keys=[(name, "ascending")
                                              for name in ("repo_id", "workflow_path", "week_start_utc")])
    repos, workflows, states = (column.take(order).to_pylist() for column in
                                (table["repo_id"], table["workflow_path"], table["observation_state"]))
    weeks = [week_number(day) for day in table["week_start_utc"].take(order).to_pylist()]
    values = counts.take(order).to_pylist()  # None marks an unobserved week
    # Rows are sorted by workflow and week, so a duplicate key sits next to its twin.
    for index in range(1, len(weeks)):
        if (repos[index], workflows[index], weeks[index]) == (
                repos[index - 1], workflows[index - 1], weeks[index - 1]):
            raise ValueError("Duplicate workflow weeks in the panel")
    rows = zip(repos, workflows, states, weeks, values)
    groups = {}
    for (repo, workflow), chunk in groupby(rows, key=lambda row: row[:2]):
        groups[repo, workflow] = [(week, state, count) for _, _, state, week, count in chunk]
    inventory = [{"path": week_file.name, "bytes": week_file.stat().st_size, "sha256": sha256_file(week_file)}]
    return groups, inventory


def upstream_evidence(source, inventory, expected_report=None):
    """Cross-check the panel against the P03 batch manifest and the accepted report.

    The manifest records status, batch id, rows and bytes. The acceptance report
    records the SHA-256 (and may repeat rows and bytes). When both exist they must
    agree; when only a manifest exists it must carry a digest, and when only a
    report is available it must be successful and carry the digest.
    """
    folder = Path(source).resolve()
    folder = folder if folder.is_dir() else folder.parent
    manifest_path = folder / "manifest.json"
    manifest = None
    if manifest_path.is_file():
        manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
    report_path = None
    report = None
    if expected_report is not None:
        report_path = Path(expected_report).resolve()
        if not report_path.is_file():
            raise ValueError(f"Expected P03 acceptance report not found: {report_path}")
        report = json.loads(report_path.read_text(encoding="utf-8"))
    name = inventory[0]["path"]
    if manifest is not None:
        if manifest.get("status") != "success":
            raise ValueError("P03 batch manifest is not successful")
        if name not in manifest.get("outputs", {}):
            raise ValueError(f"P03 manifest records no digest for {name}")
    if report is not None:
        if report.get("status") != "success":
            raise ValueError("P03 acceptance report is not successful")
        recorded = report.get("outputs", {}).get(name)
        if recorded is None:
            raise ValueError(f"P03 acceptance report records no digest for {name}")
        if "sha256" not in recorded:
            raise ValueError("P03 acceptance report records no SHA-256")
        if recorded["sha256"] != inventory[0]["sha256"] or recorded["bytes"] != inventory[0]["bytes"]:
            raise ValueError(f"{name} differs from the digest recorded in {report_path.name}")
        batch = report.get("p03_batch")
        if not batch:
            raise ValueError("P03 acceptance report records no p03_batch")
        reference = report_path.name
        p02 = report.get("p02_batch")
        if not p02:
            raise ValueError("P03 acceptance report records no p02_batch")
    elif manifest is not None:
        recorded = manifest["outputs"][name]
        if "sha256" not in recorded:
            raise ValueError("P03 manifest records no SHA-256; pass the accepted P03 report with --expect-p03")
        if recorded["sha256"] != inventory[0]["sha256"] or recorded["bytes"] != inventory[0]["bytes"]:
            raise ValueError(f"{name} differs from the digest recorded in manifest.json")
        batch = manifest.get("batch_id")
        if not batch:
            raise ValueError("P03 manifest records no batch_id")
        reference = "manifest.json"
        p02 = manifest.get("p02_batch")
        if not p02:
            raise ValueError("P03 manifest records no p02_batch")
    else:
        return {"p03_batch": None, "verified": False, "reference": None, "p02_batch": None}
    if report is not None and manifest is not None:
        if manifest.get("batch_id") != batch:
            raise ValueError("P03 manifest batch_id differs from the acceptance report p03_batch")
        shared = manifest["outputs"][name]
        if "rows" not in shared or "bytes" not in shared:
            raise ValueError("P03 manifest lacks rows or bytes for the weekly panel")
        if shared["rows"] != recorded["rows"] or shared["bytes"] != recorded["bytes"]:
            raise ValueError("P03 manifest rows or bytes differ from the acceptance report")
        if shared.get("sha256") and shared["sha256"] != recorded["sha256"]:
            raise ValueError("P03 manifest and acceptance report disagree on the weekly panel SHA-256")
        if manifest.get("p02_batch") and p02 and manifest["p02_batch"] != p02:
            raise ValueError("P03 manifest and acceptance report disagree on the P02 batch")
    return {"p03_batch": batch, "verified": True, "reference": reference, "p02_batch": p02}


def intervals_to_table(found):
    """Detector rows -> Arrow table. ``found`` holds (repo_id, workflow_path, row)."""
    columns = {name: [] for name in INTERVAL_SCHEMA.names}
    for repo, workflow, row in found:
        columns["repo_id"].append(repo)
        columns["workflow_path"].append(workflow)
        columns["interval_type"].append(row["interval_type"])
        columns["detection_status"].append(row["detection_status"])
        for key, name, kind in COLUMNS:
            columns[name].append(week_date(row[key]) if kind == "week" and row[key] is not None else row[key])
    arrays = [pa.array(columns[name], INTERVAL_SCHEMA.field(name).type) for name in INTERVAL_SCHEMA.names]
    return pa.Table.from_arrays(arrays, schema=INTERVAL_SCHEMA)


def scan(groups, config=FROZEN_CONFIG):
    """Detect the intervals of every workflow and collect coverage counts."""
    stats = Counter()
    found = []
    for (repo, workflow), rows in groups.items():
        for row in detect_workflow(rows, config, stats):
            found.append((repo, workflow, row))
    return found, stats


def publish(output_root, batch_id, files, build):
    """Run ``build(staging) -> (outputs, manifest fields)`` and publish atomically.

    Returns the batch directory and whether a completed batch was reused.
    """
    output_root = Path(output_root).resolve()
    target = output_root / batch_id
    if existing_batch(target, batch_id, set(files)):
        return target, True
    output_root.mkdir(parents=True, exist_ok=True)
    with TemporaryDirectory(prefix=f".{batch_id}-", dir=output_root) as temp:
        staging = Path(temp)
        outputs, fields = build(staging)
        if set(outputs) != set(files):
            raise ValueError(f"Expected outputs {sorted(files)}, built {sorted(outputs)}")
        write_json(staging / "manifest.json", {
            "batch_id": batch_id, "status": "success", "outputs": outputs,
            "completed_at_utc": datetime.now(timezone.utc).isoformat(), **fields,
        })
        try:
            staging.rename(target)
        except OSError:
            if not existing_batch(target, batch_id, set(files)):
                raise
            return target, True
    return target, False


def timeline(rows, rows_of_workflow):
    """ASCII picture of one workflow: weekly runs, detected intervals and alarm weeks."""
    base = rows[0][0]  # detector week indices start here
    runs, marks, alarms = [], [], []
    for _, state, count in rows:
        if count is None:
            symbol = " "  # unobserved
        elif state != "complete":
            symbol = "~" if count == 0 else "%"  # partial week
        elif count == 0:
            symbol = "_"
        else:
            symbol = str(count) if count < 10 else "+" if count < 100 else "#"
        runs.append(symbol)
        marks.append(" ")
        alarms.append(" ")
    for row in rows_of_workflow:
        if row["detection_status"] != "detected":
            continue
        if row["interval_type"] == "recovery":
            marks[row["start"] - base] = "R"
            continue
        mark = "D" if row["interval_type"] == "dormancy" else "B"
        for week in range(row["start"], row["end"] + 1):
            marks[week - base] = mark
        alarms[row["alarm"] - base] = "^"
    return {"first_week_utc": week_date(rows[0][0]).isoformat(), "weeks": len(rows),
            "runs": "".join(runs), "intervals": "".join(marks), "alarms": "".join(alarms)}


def _checks(groups, found, stats, config):
    """Re-derive the invariants of the interval table from the panel."""
    checks = []

    def record(name, ok, detail):
        checks.append({"name": name, "ok": bool(ok), "detail": detail})

    def count(predicate):
        return sum(1 for _, _, row in found if predicate(row))

    def is_detected(row, kind):
        return row["interval_type"] == kind and row["detection_status"] == "detected"

    silences = sum(stats[key] for key in
                   ("zero_runs_detected", "zero_runs_below_threshold", "zero_runs_low_support"))
    record("complete_weeks", stats["complete_weeks"] == sum(
        state == "complete" for rows in groups.values() for _, state, _ in rows), stats["complete_weeks"])
    record("zero_runs_partition", silences == count(lambda row: row["interval_type"] == "dormancy"), silences)

    zero = inside = rule_broken = 0
    by_workflow = {}
    for repo, workflow, row in found:
        by_workflow.setdefault((repo, workflow), []).append(row)
        rows, base = groups[repo, workflow], groups[repo, workflow][0][0]
        if row["interval_type"] == "dormancy":
            zero += all(rows[week - base][1:] == ("complete", 0)
                        for week in range(row["start"], row["end"] + 1))
        inside += row["alarm"] is not None and row["start"] <= row["alarm"] <= row["end"]
        if is_detected(row, "dormancy"):
            rule_broken += not (row["length"] >= row["threshold_weeks"]
                                and row["alarm"] == row["start"] + row["threshold_weeks"] - 1)
        rule_broken += is_detected(row, "burst") and row["length"] < config["min_burst_weeks"]
    overlaps = recoveries = closed = 0
    for rows_of_workflow in by_workflow.values():
        for kind in ("dormancy", "burst"):
            spans = sorted((row["start"], row["end"]) for row in rows_of_workflow if row["interval_type"] == kind)
            overlaps += any(first[1] >= second[0] for first, second in zip(spans, spans[1:]))
        closed += sum(is_detected(row, "dormancy") and row["boundary"] == "closed" for row in rows_of_workflow)
        for row in rows_of_workflow:
            if row["interval_type"] == "recovery":
                recoveries += any(is_detected(other, "dormancy") and other["boundary"] == "closed"
                                  and other["recovery"] == row["start"] for other in rows_of_workflow)
    dormancies = count(lambda row: row["interval_type"] == "dormancy")
    alarmed = count(lambda row: row["alarm"] is not None)
    record("dormancy_weeks_are_complete_zero", zero == dormancies,
           {"dormancy_intervals": dormancies, "all_zero": zero})
    record("alarm_inside_interval", inside == alarmed, alarmed)
    record("threshold_rule_and_no_overlap", rule_broken == 0 and overlaps == 0,
           {"violations": rule_broken + overlaps})
    record("recovery_pairs_with_closed_dormancy", recoveries == closed,
           {"recoveries": recoveries, "closed_dormancies": closed})
    return checks


def _cases(groups, found, config):
    """Real workflows that show each outcome, chosen by a fixed rule so reruns agree."""
    def of_type(kind, status, boundary=None):
        return [(repo, workflow, row) for repo, workflow, row in found
                if row["interval_type"] == kind and row["detection_status"] == status
                and boundary in (None, row["boundary"])]

    def pick(rows, strongest):
        return min(rows, key=lambda item: (strongest(item), item[0], item[1])) if rows else None

    # The busiest week among the first weeks of each workflow: no earlier week to compare with.
    debut = min(((count, repo, workflow, week)
                 for (repo, workflow), rows in groups.items()
                 for week, state, count in [item for item in rows if item[1] == "complete"][:config["min_history_weeks"]]),
                key=lambda item: (-item[0], item[1], item[2], item[3]), default=None)
    chosen = {
        "dormancy_closed": pick(of_type("dormancy", "detected", "closed"), lambda item: -item[2]["length"]),
        "dormancy_ongoing": pick(of_type("dormancy", "detected", "right_censored"), lambda item: -item[2]["length"]),
        "burst": pick(of_type("burst", "detected"), lambda item: -item[2]["peak_run_count"]),
    }
    cases = {name: _case(groups, found, item[0], item[1]) for name, item in chosen.items() if item is not None}
    if debut is not None:
        count, repo, workflow, week = debut
        cases["unjudged_debut"] = _case(groups, found, repo, workflow)
        cases["unjudged_debut"]["note"] = {
            "week_utc": week_date(week).isoformat(), "run_count": count,
            "reason": f"inside the first {config['min_history_weeks']} complete weeks of its workflow",
        }
    return cases


def _case(groups, found, repo, workflow):
    rows = groups[repo, workflow]
    rows_of_workflow = [row for r, w, row in found if (r, w) == (repo, workflow)]
    first = next(index for index, (_, _, count) in enumerate(rows) if count is not None)
    complete = [week for week, state, _ in rows if state == "complete"]
    return {
        "repo_id": repo, "workflow_path": workflow, "complete_weeks": len(complete),
        "first_observed_week_utc": week_date(rows[first][0]).isoformat(),
        "last_complete_week_utc": week_date(max(complete)).isoformat() if complete else None,
        "counts_from_first_observed_week": [count for _, _, count in rows[first:]],
        "timeline": timeline(rows, rows_of_workflow),
        "intervals": [{key: iso_week(value) if key in POSITION_KEYS else value for key, value in row.items()}
                      for row in rows_of_workflow],
    }


def prepare(source, output_root, count_column="run_count", expected_report=None, config=FROZEN_CONFIG):
    """Detect every workflow and publish ``output_root/p05-lifecycle-<hash>``.

    Returns the batch directory, whether it was reused, the manifest fields, and real cases.
    """
    groups, inventory = read_panel(source, count_column)
    code = {name: sha256_file(Path(__file__).parent / name) for name in CODE_FILES}
    upstream = upstream_evidence(source, inventory, expected_report)
    fingerprint = json.dumps({"inputs": inventory, "count_column": count_column,
                              "config_sha256": config_digest(config), "code": code,
                              "upstream": upstream}, sort_keys=True).encode()
    batch_id = "p05-lifecycle-" + hashlib.sha256(fingerprint).hexdigest()
    found, stats = scan(groups, config)
    if not stats["complete_weeks"]:
        raise ValueError("The panel has no complete weeks to detect on")
    table = intervals_to_table(found)
    checks = _checks(groups, found, stats, config)
    checks.append({"name": "rerun_identical", "ok": table.equals(intervals_to_table(scan(groups, config)[0])),
                   "detail": {"rows": table.num_rows}})
    failed = [check["name"] for check in checks if not check["ok"]]
    if failed:
        raise ValueError(f"Lifecycle checks failed: {failed}")
    by = Counter((row["interval_type"], row["detection_status"]) for _, _, row in found)
    boundary = Counter((row["interval_type"], row["boundary"]) for _, _, row in found if row["boundary"])
    fields = {
        "task": "P05-T02", "interface_version": INTERFACE_VERSION,
        "upstream": upstream,
        "inputs": inventory, "count_column": count_column, "config": config,
        "config_sha256": config_digest(config), "code_sha256": code,
        "workflows": len(groups), "rows": table.num_rows,
        "intervals": {f"{kind}.{status}": count for (kind, status), count in sorted(by.items())},
        "boundaries": {f"{kind}.{name}": count for (kind, name), count in sorted(boundary.items())},
        "coverage": dict(sorted(stats.items())), "checks": checks,
        "environment": {"python": platform.python_version(), "pyarrow": pa.__version__,
                        "platform": platform.platform()},
    }

    def build(staging):
        pq.write_table(table, staging / INTERVAL_FILE)
        return {INTERVAL_FILE: {"rows": table.num_rows, "bytes": (staging / INTERVAL_FILE).stat().st_size}}, fields

    target, reused = publish(output_root, batch_id, OUTPUT_FILES, build)
    if reused:
        stored_manifest = json.loads((target / "manifest.json").read_text(encoding="utf-8"))
        if stored_manifest.get("upstream") != upstream:
            raise ValueError("Stored lifecycle batch records different P03 upstream evidence")
        try:
            stored = pq.read_table(target / INTERVAL_FILE)
        except pa.ArrowInvalid as exc:
            raise ValueError("Stored lifecycle batch is unreadable") from exc
        if not stored.equals(table):
            raise ValueError("Stored lifecycle batch differs from a fresh run of the same inputs")
    return target, reused, fields, _cases(groups, found, config)


def report(fields, cases, config):
    """Acceptance evidence without timestamps or local paths, so reruns are byte-identical."""
    return {
        "status": "success", "task": "P05-T02", "interface_version": fields["interface_version"],
        "upstream": fields["upstream"], "inputs": fields["inputs"], "count_column": fields["count_column"],
        "config": fields["config"], "config_sha256": fields["config_sha256"], "code_sha256": fields["code_sha256"],
        "workflows": fields["workflows"], "rows": fields["rows"], "intervals": fields["intervals"],
        "boundaries": fields["boundaries"], "coverage": fields["coverage"], "checks": fields["checks"],
        "synthetic": benchmark(config), "cases": cases, "environment": fields["environment"],
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__,
                                     formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--p03-batch", required=True, type=Path,
                        help="P03 batch directory or its workflow_week.parquet")
    parser.add_argument("--output-root", required=True, type=Path)
    parser.add_argument("--count-column", choices=sorted(COUNT_COLUMNS), default="run_count",
                        help="weekly count to detect on (default: run_count)")
    parser.add_argument("--expect-p03", type=Path,
                        help="accepted P03 report JSON whose output digests the panel must match")
    parser.add_argument("--report", type=Path, help="write the acceptance JSON here")
    args = parser.parse_args()
    try:
        target, reused, fields, cases = prepare(args.p03_batch, args.output_root, args.count_column,
                                                args.expect_p03)
        result = report(fields, cases, fields["config"])
    except (OSError, ValueError, KeyError) as exc:
        parser.exit(1, f"P05-T02: {exc}\n")
    if args.report:
        args.report.parent.mkdir(parents=True, exist_ok=True)
        write_json(args.report, result)
    # ASCII-only JSON: a path with non-ASCII characters must survive any shell and console encoding.
    print(json.dumps({"batch_id": target.name, "output_root": str(args.output_root.resolve()),
                      "batch_dir": str(target), "reused": reused, "rows": result["rows"]}))


if __name__ == "__main__":
    main()
