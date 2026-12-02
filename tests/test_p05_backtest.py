import copy
import csv
from datetime import date, datetime, timedelta, timezone
import json
from pathlib import Path
import random
import tempfile
import unittest
from unittest import mock

import pyarrow as pa
import pyarrow.parquet as pq

from ghawtrace.feature_pipeline import sha256_file
from ghawtrace.p05 import backtest
from ghawtrace.p05.lifecycle import FROZEN_CONFIG
from ghawtrace.p05.lifecycle_pipeline import (
    INTERVAL_FILE, WEEK_FILE, prepare as deliver, read_panel, scan, week_number)

FIRST_MONDAY = date(2025, 8, 11)  # the P03 grid runs 59 Mondays from here
BASE = week_number(FIRST_MONDAY)
EVALUATION = week_number(date(2026, 6, 29))  # week 46 of the grid
PANEL_TYPES = {"repo_id": pa.int64(), "workflow_path": pa.string(), "week_start_utc": pa.date32(),
               "observation_state": pa.string(), "run_count": pa.int64(), "skipped_count": pa.int64()}


def write_panel(folder, workflows):
    """Write a P03 panel and its manifest: {key: {week index: (state, run_count, skipped_count)}}."""
    columns = {name: [] for name in PANEL_TYPES}
    for (repo, path), weeks in workflows.items():
        for week in range(59):
            state, runs, skipped = weeks.get(week, ("before_first_observation", None, None))
            columns["repo_id"].append(repo)
            columns["workflow_path"].append(path)
            columns["week_start_utc"].append(FIRST_MONDAY + timedelta(weeks=week))
            columns["observation_state"].append(state)
            columns["run_count"].append(runs)
            columns["skipped_count"].append(skipped)
    table = pa.table({name: pa.array(values, PANEL_TYPES[name]) for name, values in columns.items()})
    folder = Path(folder)
    folder.mkdir(parents=True, exist_ok=True)
    path = folder / WEEK_FILE
    pq.write_table(table, path)
    (folder / "manifest.json").write_text(json.dumps({"batch_id": "p03-unit", "status": "success",
                                                     "p02_batch": "p02-unit", "outputs": {
        path.name: {"rows": table.num_rows, "bytes": path.stat().st_size, "sha256": sha256_file(path)}}}))
    return folder


def write_asof(folder, workflows, corrupt=False, extra_cutoff=False):
    """A P03 as-of table at the evaluation start that agrees with the weekly counts."""
    rows = []
    for (repo, path), weeks in workflows.items():
        runs = sum(value[1] for week, value in weeks.items() if week < 46 and value[1] is not None)
        if runs:
            rows.append({"repo_id": repo, "workflow_path": path, "cutoff_id": "2026-06-29",
                         "n_prior_runs": runs + corrupt, "has_prior_runs": True})
    if extra_cutoff:
        rows.append({"repo_id": 999, "workflow_path": "other.yml", "cutoff_id": "2026-09-20",
                     "n_prior_runs": 7, "has_prior_runs": True})
    path = Path(folder) / backtest.ASOF_FILE
    pq.write_table(pa.Table.from_pylist(rows), path)
    manifest_path = Path(folder) / "manifest.json"
    if manifest_path.is_file():
        manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
        manifest["outputs"][path.name] = {"rows": len(rows), "bytes": path.stat().st_size,
                                          "sha256": sha256_file(path)}
        manifest_path.write_text(json.dumps(manifest))
    return len(rows)


def synthetic_panel(seed=5, count=80):
    """Workflows with debuts, runs of heavy weeks and pauses spread over the grid."""
    rng = random.Random(seed)
    workflows = {}
    for index in range(count):
        level, week = rng.choice([1, 4, 7, 40]), rng.randrange(0, 46)
        first, weeks = week, {}
        while week < 58:
            if rng.random() < 0.06:
                for _ in range(rng.randint(1, 3)):  # one to three heavy weeks in a row
                    weeks[week] = ("complete", level * rng.choice([3, 4, 5, 6]), 0)
                    week += 1
            elif rng.random() < 0.12:
                weeks[week] = ("complete", 0, 0)
            else:
                weeks[week] = ("complete", max(1, level + rng.randint(-2, 2)), 0)
            if rng.random() < 0.3 and week > first + 8:
                for _ in range(rng.randint(4, 14)):
                    week += 1
                    if week < 58:
                        weeks[week] = ("complete", 0, 0)
            week += 1
        weeks.pop(58, None)
        weeks[58] = ("partial", 0, 0)
        workflows[index + 1, f".github/workflows/w{index}.yml"] = weeks
    return workflows


SCORER_A = "a" * 64
SCORER_B = "b" * 64


def score_batch(folder, unit="us", zone=None, files=1, manifest=True, scorer=SCORER_A):
    """A P05-T01 style score table: three quarters of the runs are scored inside the window."""
    rng = random.Random(11)
    rows = []
    for index in range(600):
        start = date(2026, 7, 1) if index % 4 else date(2026, 1, 5)
        day = start + timedelta(days=rng.randrange(0, 80 if index % 4 else 60))
        moment = datetime(day.year, day.month, day.day, tzinfo=timezone.utc) if zone else datetime(day.year, day.month, day.day)
        rows.append({"run_id": 10_000 + index, "repo_id": 1, "workflow_path": ".github/workflows/w0.yml",
                     "created_at_utc": moment, "score_at_utc": moment, "elapsed_seconds": 10.0, "run_attempts": 1,
                     "n_history": 9, "median_seconds": 10.0, "mad_seconds": 1.0,
                     "score": None if index % 25 == 0 else round(rng.random(), 6), "score_status": "scored",
                     "reason": "longer_elapsed"})
    times = pa.timestamp(unit, tz=zone) if zone else pa.timestamp(unit)
    types = {name: times for name in ("created_at_utc", "score_at_utc")}
    types.update(score=pa.float64(), elapsed_seconds=pa.float64(), median_seconds=pa.float64(), mad_seconds=pa.float64())
    table = pa.table({name: pa.array([row[name] for row in rows], types.get(name)) for name in backtest.RUN_COLUMNS})
    folder = Path(folder)
    (folder / "run_scores").mkdir(parents=True)
    size = -(-table.num_rows // files)
    for part in range(files):
        pq.write_table(table.slice(part * size, size), folder / "run_scores" / f"part-{part:05d}.parquet")
    if manifest:
        (folder / "manifest.json").write_text(json.dumps({"status": "success", "rows": 600, "unique_runs": 600,
                                                          "time_type": "timestamp", "p02_batch": "p02-unit",
                                                          "scorer_sha256": scorer}))
    return folder


def rows_of(counts, first, tail=0):
    """Detector rows on the real grid, unobserved before week ``first``, partial last week."""
    rows = [(BASE + week, "before_first_observation", None) for week in range(first)]
    rows += [(BASE + first + offset, "complete", runs) for offset, runs in enumerate(counts)]
    return rows + [(BASE + 58, "partial", tail)]


def sheet(target, name):
    with open(target / name, newline="", encoding="utf-8") as source:
        return list(csv.DictReader(source))


INTERVAL_VERDICT_COLUMNS = ("review_id", "sample_key", "repo_id", "workflow_path", "type",
                            "window_start_week_utc", "window_end_week_utc", "verdict", "note")
RUN_VERDICT_COLUMNS = ("review_id", "sample_key", "run_id", "verdict", "note")


def write_verdicts(path, rows, columns):
    with open(path, "w", newline="", encoding="utf-8-sig") as target:
        writer = csv.DictWriter(target, fieldnames=columns)
        writer.writeheader()
        for row in rows:
            writer.writerow({name: row.get(name, "") for name in columns})
    return path


def interval_verdict(review_id, verdict, repo=1, workflow="a.yml", kind="dormancy",
                     start="2026-07-06", end="2026-07-13", note=""):
    identity = {"repo_id": repo, "workflow_path": workflow, "type": kind,
                "window_start_week_utc": start, "window_end_week_utc": end}
    return {**identity, "review_id": review_id, "sample_key": backtest.sample_key(identity, "I"),
            "verdict": verdict, "note": note}


def run_verdict(review_id, verdict, run_id=5, note=""):
    return {"review_id": review_id, "sample_key": f"run:{run_id}", "run_id": run_id,
            "verdict": verdict, "note": note}


def fill_sheet(source, target, verdicts):
    """Copy a generated blind sheet and fill the verdict column by review_id."""
    rows = sheet(source.parent, source.name)
    columns = list(rows[0]) if rows else []
    for row in rows:
        if row["review_id"] in verdicts:
            row["verdict"] = verdicts[row["review_id"]]
    return write_verdicts(target, rows, columns)


class Backtest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.tuning = backtest.tune()  # the grid takes a few seconds, so benchmark it once

    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name)
        patcher = mock.patch.object(backtest, "tune", side_effect=lambda: copy.deepcopy(self.tuning))
        patcher.start()
        self.addCleanup(patcher.stop)
        patcher = mock.patch.object(backtest, "REVIEW_PER_TYPE", 8)
        patcher.start()
        self.addCleanup(patcher.stop)

    def manifest(self, target):
        return json.loads((target / "manifest.json").read_text(encoding="utf-8"))

    def test_windows_are_chronological_mondays(self):
        self.assertEqual([span for span in backtest.resolve_windows(None, None).values()], list(backtest.WINDOWS.values()))
        moved = backtest.resolve_windows("2026-04-06", "2026-07-06")
        self.assertEqual([span[0].isoformat() for span in moved.values()], ["2025-08-11", "2026-04-06", "2026-07-06"])
        for start, evaluation, message in (("2026-04-07", None, "Monday"), (None, "2026-07-07", "Monday"),
                                           ("2026-07-06", "2026-06-29", "baseline"), ("2025-08-11", None, "baseline")):
            with self.assertRaisesRegex(ValueError, message):
                backtest.resolve_windows(start, evaluation)

    def test_review_statistics(self):
        self.assertEqual(backtest.wilson(0, 0), None)
        self.assertEqual(backtest.wilson(0, 10), [0.0, 0.2775])
        self.assertEqual(backtest.wilson(10, 10), [0.7225, 1.0])
        self.assertEqual(backtest.wilson(5, 10), [0.2366, 0.7634])
        key = {"I0001": {"sample_key": "I0001", "group": "flagged", "control_source": None},
               "I0002": {"sample_key": "I0002", "group": "flagged", "control_source": None},
               "I0003": {"sample_key": "I0003", "group": "control", "control_source": "same_workflow"},
               "I0004": {"sample_key": "I0004", "group": "control", "control_source": "other_workflow"}}
        words = backtest.VERDICTS["intervals"]
        self.assertEqual(backtest.reviewed(key, {}, words, backtest.GROUPS["intervals"]), {"status": "awaiting_verdicts"})
        result = backtest.reviewed(key, {"I0001": "real_change", "I0002": "normal_rhythm", "I0003": "real_change"},
                                   words, backtest.GROUPS["intervals"])
        self.assertEqual((result["flagged"]["reviewed"], result["flagged"]["positive"], result["flagged"]["share"],
                          result["control"]["reviewed"], result["difference"], result["control_by_source"]),
                         (2, 1, 0.5, 1, -0.5, {"other_workflow": {"reviewed": 0, "positive": 0},
                                               "same_workflow": {"reviewed": 1, "positive": 1}}))
        self.assertEqual((result["flagged"]["counts"], result["control"]["counts"]),
                         ({"normal_rhythm": 1, "real_change": 1}, {"real_change": 1}))
        self.assertEqual((result["flagged"]["judgeable"], result["control"]["judgeable"]),
                         ({"reviewed": 2, "positive": 1, "share": 0.5, "wilson_95": [0.0945, 0.9055]},
                          {"reviewed": 1, "positive": 1, "share": 1.0, "wilson_95": [0.2065, 1.0]}))
        self.assertEqual(result["judgeable_difference"], -0.5)
        self.assertIsNone(backtest.reviewed(key, {"I0001": "real_change"}, words, backtest.GROUPS["intervals"])["difference"])
        distinct = {"I0001": {"sample_key": "s1", "group": "flagged", "control_source": None},
                    "I0002": {"sample_key": "s2", "group": "control", "control_source": "same_workflow"}}
        by_source = backtest.reviewed(distinct, {"s1": "real_change", "s2": "real_change"}, words,
                                      backtest.GROUPS["intervals"])
        self.assertEqual(by_source["control_by_source"]["same_workflow"], {"reviewed": 1, "positive": 1})
        with self.assertRaisesRegex(ValueError, "samples that are not in the sheet"):
            backtest.reviewed(key, {"I9999": "real_change"}, words, backtest.GROUPS["intervals"])
        self.assertEqual(backtest.reviewed({"R0001": {"sample_key": "run:1", "group": "high_score"}}, {},
                                            backtest.VERDICTS["runs"], backtest.GROUPS["runs"]),
                         {"status": "awaiting_verdicts"})

    def test_verdict_files(self):
        rows = [interval_verdict("I0001", "real_change"),
                interval_verdict("I0002", "", workflow="b.yml"),
                interval_verdict("I0003", "insufficient_evidence", workflow="c.yml")]
        path = write_verdicts(self.root / "v.csv", rows, INTERVAL_VERDICT_COLUMNS)
        self.assertEqual(backtest.read_verdicts(path, backtest.VERDICTS["intervals"], "I"),
                         {rows[0]["sample_key"]: "real_change", rows[2]["sample_key"]: "insufficient_evidence"})
        with self.assertRaisesRegex(ValueError, "Unknown verdict 'maybe' on line 3"):
            backtest.read_verdicts(write_verdicts(path, [interval_verdict("I0001", "real_change"),
                                                         interval_verdict("I0002", "maybe", workflow="b.yml")],
                                                 INTERVAL_VERDICT_COLUMNS),
                                   backtest.VERDICTS["intervals"], "I")
        with self.assertRaisesRegex(ValueError, "Duplicate sample_key"):
            backtest.read_verdicts(write_verdicts(path, [interval_verdict("I0001", "real_change"),
                                                         interval_verdict("I0002", "normal_rhythm")],
                                                 INTERVAL_VERDICT_COLUMNS),
                                   backtest.VERDICTS["intervals"], "I")
        with self.assertRaisesRegex(ValueError, "Duplicate review_id"):
            backtest.read_verdicts(write_verdicts(path, [interval_verdict("I0001", "real_change"),
                                                         interval_verdict("I0001", "normal_rhythm", workflow="b.yml")],
                                                 INTERVAL_VERDICT_COLUMNS),
                                   backtest.VERDICTS["intervals"], "I")
        forged = interval_verdict("I0001", "real_change")
        forged["sample_key"] = backtest.sample_key({**forged, "repo_id": 2}, "I")
        with self.assertRaisesRegex(ValueError, "binds sample_key"):
            backtest.read_verdicts(write_verdicts(path, [forged], INTERVAL_VERDICT_COLUMNS),
                                   backtest.VERDICTS["intervals"], "I")
        run = run_verdict("R0001", "real_anomaly")
        self.assertEqual(backtest.read_verdicts(
            write_verdicts(path, [run], RUN_VERDICT_COLUMNS), backtest.VERDICTS["runs"], "R"),
            {"run:5": "real_anomaly"})
        run["sample_key"] = "run:999"
        with self.assertRaisesRegex(ValueError, "binds sample_key"):
            backtest.read_verdicts(write_verdicts(path, [run], RUN_VERDICT_COLUMNS),
                                   backtest.VERDICTS["runs"], "R")
        self.assertEqual(backtest.read_verdicts(None, backtest.VERDICTS["intervals"], "I"), {})

    def test_high_scores_and_random_controls_from_the_window(self):
        expected = None
        for unit, zone in (("us", None), ("ns", None), ("us", "UTC")):
            folder = score_batch(self.root / f"scores-{unit}-{zone}", unit, zone)
            table, info = backtest.load_run_scores(folder)
            self.assertEqual((info["parquet_files"], info["manifest"]["rows"], info["manifest"]["p02_batch"]),
                             (1, 600, "p02-unit"))
            entries, summary = backtest.sample_runs(table, backtest.WINDOWS["evaluation"], 7, size=20)
            picked = {entry["run_id"]: (entry["group"], entry["created_at_utc"]) for entry in entries}
            self.assertEqual((len(picked), summary["scored_runs_in_window"]), (40, 432))
            if expected is not None:
                self.assertEqual(picked, expected)
            expected = picked
        plain = table.select([name for name in backtest.RUN_COLUMNS
                              if name not in ("created_at_utc", "score_at_utc")]).to_pylist()
        top = [row["run_id"] for row in sorted(
            (row for row in plain if row["score"] is not None and row["run_id"] % 4 != 0),
            key=lambda row: (-row["score"], row["run_id"]))][:20]
        self.assertEqual(sorted(run_id for run_id, (group, _) in picked.items() if group == "high_score"), sorted(top))
        self.assertFalse({run_id for run_id, (group, _) in picked.items() if group == "random"} & set(top))
        self.assertNotIn("score", backtest.RUN_SHEET)

    def test_run_score_input_checks(self):
        folder = score_batch(self.root / "scores", files=2, manifest=False)
        table, info = backtest.load_run_scores(folder)
        self.assertEqual((table.num_rows, info["parquet_files"], info["manifest"]), (600, 2, None))
        with self.assertRaisesRegex(ValueError, "Only"):
            backtest.sample_runs(table, backtest.WINDOWS["baseline"], 1, size=500)
        good = score_batch(self.root / "good")
        self.assertEqual(backtest.load_run_scores(good, "p02-unit")[1]["rows"], 600)
        with self.assertRaisesRegex(ValueError, "differ from the P05-T01 manifest"):
            changed = score_batch(self.root / "changed")
            (changed / "manifest.json").write_text(json.dumps({"status": "success", "rows": 999,
                                                                "unique_runs": 999, "time_type": "timestamp"}))
            backtest.load_run_scores(changed)
        with self.assertRaisesRegex(ValueError, "not built from the expected P02 batch"):
            backtest.load_run_scores(good, "p02-other")
        broken = score_batch(self.root / "broken")
        pq.write_table(table.drop_columns(["mad_seconds"]), broken / "run_scores" / "part-00000.parquet")
        with self.assertRaisesRegex(ValueError, "lack the columns \\['mad_seconds'\\]"):
            backtest.load_run_scores(broken)
        (folder / "manifest.json").write_text(json.dumps({"status": "failed", "rows": 1, "unique_runs": 1,
                                                          "time_type": "timestamp"}))
        with self.assertRaisesRegex(ValueError, "Invalid P05-T01 score manifest"):
            backtest.load_run_scores(folder)
        with self.assertRaisesRegex(ValueError, "No Parquet files"):
            backtest.load_run_scores(self.root / "nowhere")

    def test_every_flagged_interval_gets_a_control(self):
        workflows = synthetic_panel()
        p03 = write_panel(self.root / "p03", workflows)
        groups, _ = read_panel(p03)
        found, _ = scan(groups)
        first, last = EVALUATION, BASE + 57
        entries, summary = backtest.sample_intervals(groups, found, first, last, backtest.SEED, per_type=8)
        self.assertEqual(entries, backtest.sample_intervals(groups, found, first, last, backtest.SEED, per_type=8)[0])
        self.assertEqual(sorted(summary["population_by_type"]), ["burst", "dormancy"])
        flagged = [entry for entry in entries if entry["group"] == "flagged"]
        self.assertEqual(len(flagged), min(16, sum(min(8, count) for count in summary["population_by_type"].values())))
        self.assertTrue(all(kind in ("dormancy", "burst") for kind in summary["control_unavailable"]))
        self.assertGreaterEqual(sum(entry["type"] == "burst" for entry in entries if entry["group"] == "control"), 1)
        for kind in ("dormancy", "burst"):
            self.assertEqual(summary["target_by_type"][kind],
                             summary["matched_by_type"][kind] + summary["unavailable_by_type"].get(kind, 0))
        self.assertEqual(sum(summary["control_source"].values()), sum(summary["matched_by_type"].values()))
        for control in (entry for entry in entries if entry["group"] == "control"):
            self.assertIn(control["control_source"], ("same_workflow", "other_workflow"))
            start_week = week_number(date.fromisoformat(control["window_start_week_utc"]))
            end_week = week_number(date.fromisoformat(control["window_end_week_utc"]))
            self.assertGreaterEqual(start_week, first)
            self.assertLessEqual(end_week, last)
            rows = groups[control["repo_id"], control["workflow_path"]]
            begin = start_week - rows[0][0]
            window = rows[begin:begin + control["length_weeks"]]
            self.assertEqual([count for _, state, count in window], [int(value) for value in control["runs_window"].split(",")])
            self.assertTrue(all(state == "complete" for _, state, _ in window))
            self.assertFalse(any(row["detection_status"] == "detected" and row["interval_type"] in backtest.ALARM_TYPES
                                 and row["start"] <= window[-1][0] and row["end"] >= window[0][0]
                                 for repo, path, row in found if (repo, path) == (control["repo_id"], control["workflow_path"])))

    def test_control_window_rejects_out_of_period_and_pinned_verdicts_survive(self):
        early = [(BASE + week, "complete", 1) for week in range(10)]
        self.assertIsNone(backtest.control_window(early, [], 4, random.Random(1),
                                                  first=EVALUATION, last=BASE + 57))
        straddle = [(BASE + week, "complete", 1) for week in range(40, 49)]
        self.assertIsNone(backtest.control_window(straddle, [], 8, random.Random(1),
                                                  first=EVALUATION, last=BASE + 57))
        workflows = synthetic_panel()
        p03 = write_panel(self.root / "p3", workflows)
        groups, _ = read_panel(p03)
        found, _ = scan(groups)
        first, last = EVALUATION, BASE + 57
        entries, _ = backtest.sample_intervals(groups, found, first, last, backtest.SEED, per_type=3)
        pinned = []
        for entry in entries:
            pinned.append({name: entry[name] for name in
                           ("repo_id", "workflow_path", "group", "type", "control_source",
                            "window_start_week_utc", "window_end_week_utc")}
                          | {"verdict": "real_change" if entry["group"] == "flagged" else "normal_rhythm"})
        # Make one control end before the evaluation period; it must be replaced.
        invalid = next(item for item in pinned if item["group"] == "control")
        invalid["window_start_week_utc"] = FIRST_MONDAY.isoformat()
        invalid["window_end_week_utc"] = (FIRST_MONDAY + timedelta(weeks=5)).isoformat()
        rebuilt, summary = backtest.sample_intervals(groups, found, first, last, backtest.SEED, per_type=3,
                                                    pinned=pinned)
        flagged_new = [entry for entry in rebuilt if entry["group"] == "flagged"]
        controls_new = [entry for entry in rebuilt if entry["group"] == "control"]
        self.assertTrue(all(entry["verdict"] == "real_change" for entry in flagged_new))
        self.assertTrue(any(entry["verdict"] == "normal_rhythm" for entry in controls_new))
        self.assertTrue(any(entry["verdict"] == "" for entry in controls_new))  # replacement is unreviewed
        self.assertGreaterEqual(summary["pinned_replaced"].get("dormancy", 0)
                                + summary["pinned_replaced"].get("burst", 0), 1)
        start = week_number(date.fromisoformat(invalid["window_start_week_utc"]))
        end = week_number(date.fromisoformat(invalid["window_end_week_utc"]))
        self.assertLess(end, first)

    def test_exported_sample_keys_never_contain_the_group(self):
        entries = [{"repo_id": 1, "workflow_path": "a.yml", "group": "flagged", "type": "burst",
                    "window_start_week_utc": "2026-07-06", "window_end_week_utc": "2026-07-20",
                    "length_weeks": 3},
                   {"repo_id": 1, "workflow_path": "a.yml", "group": "control", "type": "burst",
                    "window_start_week_utc": "2026-08-03", "window_end_week_utc": "2026-08-17",
                    "length_weeks": 3}]
        key = backtest.write_review(self.root / "blind.csv", entries, backtest.INTERVAL_SHEET,
                                    backtest.INTERVAL_KEY, "I")
        rows = sheet(self.root, "blind.csv")
        self.assertTrue(all("flagged" not in row["sample_key"] and "control" not in row["sample_key"]
                            for row in rows))
        self.assertEqual((key["I0001"]["group"], key["I0002"]["group"]), ("flagged", "control"))
        self.assertTrue(all("pair_id" in meta for meta in key.values()))

    def test_moved_evaluation_window_drops_old_flags(self):
        workflows = synthetic_panel()
        p03 = write_panel(self.root / "p03", workflows)
        groups, _ = read_panel(p03)
        found, _ = scan(groups)
        first, last = EVALUATION, BASE + 57
        old, _ = backtest.sample_intervals(groups, found, first, last, backtest.SEED, per_type=8)
        pinned = [{"repo_id": entry["repo_id"], "workflow_path": entry["workflow_path"],
                   "group": entry["group"], "type": entry["type"], "control_source": entry["control_source"],
                   "window_start_week_utc": entry["window_start_week_utc"],
                   "window_end_week_utc": entry["window_end_week_utc"],
                   "verdict": "real_change" if entry["group"] == "flagged" else "normal_rhythm"}
                  for entry in old]
        moved = week_number(date(2026, 9, 7))
        new, summary = backtest.sample_intervals(groups, found, moved, last, backtest.SEED, per_type=8, pinned=pinned)
        self.assertGreater(summary["pinned_replaced"].get("burst", 0)
                           + summary["pinned_replaced"].get("dormancy", 0), 0)
        old_flags = {backtest.sample_key(entry, "I") for entry in old if entry["group"] == "flagged"}
        new_flags = {backtest.sample_key(entry, "I") for entry in new if entry["group"] == "flagged"}
        self.assertTrue(old_flags - new_flags)
        self.assertGreaterEqual(len(new_flags), 1)

    def test_review_sheet_hides_the_groups(self):
        entries = [{"review_id": "", "group": "flagged", "run_id": 5, "note": "x"},
                   {"review_id": "", "group": "random", "run_id": 6}]
        key = backtest.write_review(self.root / "runs.csv", entries, backtest.RUN_SHEET, ("group",), "R")
        rows = sheet(self.root, "runs.csv")
        self.assertEqual([row["review_id"] for row in rows], ["R0001", "R0002"])
        self.assertEqual((list(rows[0])[-2:], [row["verdict"] for row in rows], key),
                         (["verdict", "note"], ["", ""], {"R0001": {"group": "flagged"}, "R0002": {"group": "random"}}))
        self.assertNotIn("group", rows[0])

    def test_replay_and_cut_data_agree_unless_tampered(self):
        workflows = synthetic_panel()
        groups, _ = read_panel(write_panel(self.root / "p03", workflows))
        found, _ = scan(groups)
        first, last = EVALUATION, BASE + 57
        week_replay = backtest.replay(groups, found, first, last)
        self.assertEqual((week_replay["weeks"], week_replay["mismatches"]), (12, 0))
        self.assertEqual(week_replay["alarms"], backtest.evaluation_window(found, first, last)["alarms"])
        full = {backtest.key_of(repo, path, row): row for repo, path, row in found if row["alarm"] is not None}
        for cutoff in (BASE + 33, BASE + 46):
            check = backtest.truncated_run(groups, full, cutoff)
            self.assertEqual((check["mismatches"], check["cutoff_week_utc"]), (0, (FIRST_MONDAY + timedelta(weeks=cutoff - BASE)).isoformat()))
            self.assertLessEqual(check["open_alarms_closed_later"], check["open_alarms_at_cutoff"])
        forged = [dict(row, threshold_weeks=(row["threshold_weeks"] or 0) + 1) if row["alarm"] is not None else row
                  for _, _, row in found]
        self.assertGreater(backtest.replay(groups, [(repo, path, row) for (repo, path, _), row in zip(
            [item for item in found], forged)], first, last)["mismatches"], 0)
        self.assertEqual(backtest.differences({1: ("a",), 2: ("b",)}, {1: ("a",), 3: ("c",)}), 2)

    def test_asof_table_must_agree_with_the_weeks(self):
        workflows = synthetic_panel()
        p03 = write_panel(self.root / "p03", workflows)
        groups, _ = read_panel(p03)
        with self.assertRaisesRegex(ValueError, "workflow_asof not found"):
            backtest.asof_check(p03, groups, EVALUATION)
        written = write_asof(p03, workflows)
        result = backtest.asof_check(p03, groups, EVALUATION)
        self.assertEqual((result["status"], result["workflows_with_prior_runs"], result["mismatches"]),
                         ("checked", written, 0))
        self.assertEqual((result["duplicates"], result["missing"], result["extra"]), (0, 0, 0))
        self.assertEqual(written, sum(any(week < 46 and value[1] for week, value in weeks.items())
                                      for weeks in workflows.values()))
        write_asof(p03, workflows, corrupt=True)
        self.assertEqual(backtest.asof_check(p03, groups, EVALUATION)["mismatches"], written)
        table = pq.read_table(p03 / backtest.ASOF_FILE)
        pq.write_table(pa.concat_tables([table, table.slice(0, 1)]), p03 / backtest.ASOF_FILE)
        self.assertEqual(backtest.asof_check(p03, groups, EVALUATION)["duplicates"], 1)
        if table.num_rows > 1:
            pq.write_table(table.slice(0, table.num_rows - 1), p03 / backtest.ASOF_FILE)
            self.assertEqual(backtest.asof_check(p03, groups, EVALUATION)["missing"], 1)

    def test_summaries_on_hand_made_workflows(self):
        groups = {
            (1, "early.yml"): rows_of([7] * 10 + [0] * 48, 0),            # silent from week 10
            (2, "recent.yml"): rows_of([7] * 4 + [0] * 10, 44),           # silent from week 48
            (3, "heavy.yml"): rows_of([7] * 8 + [30, 40] + [7] * 8, 40),  # heavy weeks 48 and 49
            (4, "young.yml"): rows_of([5, 5, 0, 0, 0, 0, 0, 0], 50),      # too little history
            (5, "tail.yml"): rows_of([7] * 8 + [0] * 3, 47),              # three silent weeks at the end
        }
        found, _ = scan(groups)
        first, last = EVALUATION, BASE + 57
        self.assertEqual(backtest.evaluation_window(found, first, last),
                         {"alarms": {"burst": 1, "dormancy": 1},
                          "dormancy": {"boundaries": {"right_censored": 1}, "delay_weeks": {"n": 1, "median": 3, "mean": 3.0, "p90": 3, "max": 3},
                                       "closed_length_weeks": None, "censored_length_weeks_lower_bound": {"n": 1, "median": 10, "mean": 10.0, "p90": 10, "max": 10}},
                          "burst": {"boundaries": {"closed": 1}, "delay_weeks": {"n": 1, "median": 1, "mean": 1.0, "p90": 1, "max": 1},
                                    "peak_run_count": {"n": 1, "median": 40, "mean": 40.0, "p90": 40, "max": 40}}})
        self.assertEqual(backtest.alarms_per_window(found, backtest.WINDOWS),
                         {"baseline.dormancy": 1, "evaluation.burst": 1, "evaluation.dormancy": 1})
        low = backtest.low_support(groups, found, first, last)
        # early.yml and heavy.yml have enough history, recent.yml too few weeks, the other two none yet.
        self.assertEqual((low["at_evaluation_start"]["supported"], low["at_evaluation_start"]["no_history"],
                          low["at_evaluation_start"]["insufficient_history"], low["silences_started_in_window"]),
                         (2, 2, 1, {"below_threshold": 1, "detected": 1, "low_support": 1}))
        cut = backtest.truncation(found, first, last)
        self.assertEqual((cut["alarms_in_window"], cut["alarms_before_excluded_tail"], cut["alarms_still_open_at_data_end"],
                          cut["silences_unjudged_at_data_end"]["count"], cut["silences_unjudged_at_data_end"]["weeks_still_needed"]["median"]),
                         ({"burst": 1, "dormancy": 1}, {"burst": 1, "dormancy": 1}, {"dormancy": 1}, 1, 1))

    def test_end_to_end_with_scores_and_verdicts(self):
        workflows = synthetic_panel()
        p03 = write_panel(self.root / "p03", workflows)
        write_asof(p03, workflows)
        scores = score_batch(self.root / "scores")
        batch = deliver(p03, self.root / "lifecycle")[0]
        target, reused = backtest.prepare(p03, batch, self.root / "backtest", run_scores=scores)
        fields = self.manifest(target)
        self.assertEqual((reused, fields["task"], fields["upstream"]["lifecycle_batch"], fields["windows"]["evaluation"]["weeks"]),
                         (False, "P05-T03", batch.name, 12))
        self.assertEqual([check["name"] for check in fields["checks"] if not check["ok"]], [])
        self.assertEqual((fields["review"]["intervals"]["status"], fields["review"]["intervals"]["primary_comparison"],
                          fields["review"]["runs"]["status"], fields["acceptance_status"]),
                         ("awaiting_verdicts", "judgeable", "awaiting_verdicts", "awaiting_review"))
        self.assertEqual(sorted(item.name for item in target.iterdir()),
                         sorted(["manifest.json", *backtest.BASE_FILES, *backtest.RUN_FILES]))
        intervals_key = json.loads((target / "review_intervals_key.json").read_text(encoding="utf-8"))["review_id"]
        runs_key = json.loads((target / "review_runs_key.json").read_text(encoding="utf-8"))["review_id"]
        for name, key in (("review_intervals.csv", intervals_key), ("review_runs.csv", runs_key)):
            rows = sheet(target, name)
            self.assertEqual(sorted(row["review_id"] for row in rows), sorted(key))
            self.assertNotIn("group", rows[0])
            self.assertTrue(all(row["verdict"] == "" for row in rows))
        flagged = sorted(review_id for review_id, meta in intervals_key.items() if meta["group"] == "flagged")
        controls = sorted(review_id for review_id, meta in intervals_key.items() if meta["group"] == "control")
        interval_verdicts = fill_sheet(target / "review_intervals.csv", self.root / "intervals.csv", {
            **{review_id: ("real_change" if index < len(flagged) // 2 else "normal_rhythm")
               for index, review_id in enumerate(flagged)},
            **{review_id: "normal_rhythm" for review_id in controls[:-2]}})
        high = sorted(review_id for review_id, meta in runs_key.items() if meta["group"] == "high_score")
        rest = sorted(review_id for review_id, meta in runs_key.items() if meta["group"] == "random")
        run_verdicts = fill_sheet(target / "review_runs.csv", self.root / "runs.csv", {
            **{review_id: "real_anomaly" for review_id in high[:-1]},
            high[-1]: "insufficient_evidence",
            rest[0]: "real_anomaly",
            **{review_id: "normal" for review_id in rest[1:]}})
        target, _ = backtest.prepare(p03, batch, self.root / "backtest", run_scores=scores,
                                     interval_verdicts=interval_verdicts, run_verdicts=run_verdicts)
        manifest = self.manifest(target)
        self.assertEqual((manifest["inputs"]["verdicts"]["intervals"]["file"],
                          manifest["inputs"]["verdicts"]["intervals"]["sha256"]),
                         (interval_verdicts.name, sha256_file(interval_verdicts)))
        review = manifest["review"]
        self.assertEqual((review["intervals"]["flagged"]["reviewed"], review["intervals"]["flagged"]["positive"],
                          review["intervals"]["control"]["reviewed"], review["intervals"]["control"]["positive"],
                          review["intervals"]["difference"]),
                         (len(flagged), len(flagged) // 2, len(controls) - 2, 0, round(len(flagged) // 2 / len(flagged), 4)))
        high_share, random_share = (len(high) - 1) / len(high), 1 / len(rest)
        self.assertEqual((review["runs"]["high_score"]["positive"], review["runs"]["high_score"]["reviewed"],
                          review["runs"]["random"]["positive"], review["runs"]["random"]["reviewed"],
                          review["runs"]["difference"]),
                         (len(high) - 1, len(high), 1, len(rest), round(high_share - random_share, 4)))
        self.assertNotIn("control_by_source", review["runs"])
        self.assertEqual((manifest["acceptance_status"], review["intervals"]["status"], review["runs"]["status"]),
                         ("partial", "partial", "reviewed"))
        self.assertEqual((review["intervals"]["limitations"]["pair_length_mismatches"],
                          review["intervals"]["limitations"]["overlapping_control_pairs"]), (0, 0))
        self.assertEqual(backtest.prepare(p03, batch, self.root / "backtest", run_scores=scores,
                                          interval_verdicts=interval_verdicts, run_verdicts=run_verdicts)[1], True)
        full_intervals = fill_sheet(target / "review_intervals.csv", self.root / "intervals-all.csv", {
            **{review_id: ("real_change" if index < len(flagged) // 2 else "normal_rhythm")
               for index, review_id in enumerate(flagged)},
            **{review_id: "normal_rhythm" for review_id in controls}})
        full_runs = fill_sheet(target / "review_runs.csv", self.root / "runs-all.csv", {
            **{review_id: "real_anomaly" for review_id in high},
            **{review_id: "normal" for review_id in rest}})
        completed, _ = backtest.prepare(p03, batch, self.root / "backtest", run_scores=scores,
                                        interval_verdicts=full_intervals, run_verdicts=full_runs)
        completed_manifest = self.manifest(completed)
        self.assertEqual((completed_manifest["acceptance_status"],
                          completed_manifest["review"]["intervals"]["status"],
                          completed_manifest["review"]["runs"]["status"]), ("success", "reviewed", "reviewed"))
        bad = interval_verdict("I9999", "real_change", repo=999, workflow="missing.yml")
        with self.assertRaisesRegex(ValueError, "samples that are not in the sheet"):
            backtest.prepare(p03, batch, self.root / "backtest",
                             interval_verdicts=write_verdicts(self.root / "bad.csv", [bad],
                                                              INTERVAL_VERDICT_COLUMNS))
        with self.assertRaisesRegex(ValueError, "frozen configuration"):
            backtest.prepare(p03, deliver(p03, self.root / "other", config={**FROZEN_CONFIG, "z": 3.5})[0],
                             self.root / "backtest")

    def test_evaluation_coverage_requires_every_workflow_and_week(self):
        full = [(BASE + week, "complete", 1) for week in range(59)]
        early = ([(BASE + week, "complete", 1) for week in range(48)]
                 + [(BASE + week, "unknown", None) for week in range(48, 59)])
        never = [(BASE + week, "before_first_observation", None) for week in range(59)]
        groups = {(1, "full.yml"): full, (2, "early.yml"): early, (3, "never.yml"): never}
        coverage = backtest.evaluation_coverage(groups, EVALUATION, BASE + 57)
        self.assertEqual((coverage["workflows"], coverage["missing_week_cells"], coverage["missing_last_week"],
                          coverage["bad_week_cells"], coverage["bad_last_state"], coverage["complete_at_last_week"]),
                         (3, 0, 0, 10, 1, 1))
        broken = {(1, "full.yml"): full, (2, "gap.yml"): [row for row in full if row[0] != BASE + 50]}
        coverage = backtest.evaluation_coverage(broken, EVALUATION, BASE + 57)
        self.assertEqual((coverage["missing_week_cells"], coverage["missing_last_week"]), (1, 0))
        positive_partial = [(BASE + week, "partial", 3) if week == 50 else (BASE + week, "complete", 1)
                            for week in range(59)]
        coverage = backtest.evaluation_coverage({(4, "partial.yml"): positive_partial}, EVALUATION, BASE + 57)
        self.assertEqual((coverage["bad_week_cells"], coverage["bad_last_state"],
                          coverage["complete_at_last_week"]), (0, 0, 1))
        empty_partial = [(BASE + week, "partial", 0) if week == 50 else (BASE + week, "complete", 1)
                         for week in range(59)]
        coverage = backtest.evaluation_coverage({(5, "empty.yml"): empty_partial}, EVALUATION, BASE + 57)
        self.assertEqual(coverage["bad_week_cells"], 1)
        null_partial = [(BASE + week, "partial", None) if week == 50 else (BASE + week, "complete", 1)
                        for week in range(59)]
        coverage = backtest.evaluation_coverage({(6, "null.yml"): null_partial}, EVALUATION, BASE + 57)
        self.assertEqual(coverage["bad_week_cells"], 1)
        workflows = {(1, "full.yml"): {week: ("complete", 1, 0) for week in range(59)},
                     (2, "early.yml"): {**{week: ("complete", 1, 0) for week in range(48)},
                                        **{week: ("unknown", None, None) for week in range(48, 59)}}}
        p03 = write_panel(self.root / "p03", workflows)
        batch = deliver(p03, self.root / "lifecycle")[0]
        with self.assertRaisesRegex(ValueError, "not fully observed"):
            backtest.prepare(p03, batch, self.root / "backtest")

    def test_truncated_evaluation_window_is_rejected(self):
        workflows = {(1, "w.yml"): {week: ("complete", 5, 0) for week in range(48)}}
        p03 = write_panel(self.root / "p03", workflows)
        batch = deliver(p03, self.root / "lifecycle")[0]
        with self.assertRaisesRegex(ValueError, "not fully observed"):
            backtest.prepare(p03, batch, self.root / "backtest")

    def test_reused_t03_output_is_hash_checked(self):
        workflows = synthetic_panel()
        p03 = write_panel(self.root / "p03", workflows)
        write_asof(p03, workflows)
        scores = score_batch(self.root / "scores")
        batch = deliver(p03, self.root / "lifecycle")[0]
        target, _ = backtest.prepare(p03, batch, self.root / "backtest", run_scores=scores)
        sheet = target / "review_intervals.csv"
        content = sheet.read_bytes()
        sheet.write_bytes(content[:1] + b"X" + content[2:])
        with self.assertRaisesRegex(ValueError, "Stored T03 output"):
            backtest.prepare(p03, batch, self.root / "backtest", run_scores=scores)

    def test_previous_sample_identity_and_review_ids(self):
        start, end = "2026-07-06", "2026-07-13"
        identity = {"repo_id": 7, "workflow_path": "a.yml", "type": "dormancy",
                    "window_start_week_utc": start, "window_end_week_utc": end}
        sample = backtest.sample_key(identity, "I")
        key = {"I0001": {**identity, "group": "control", "control_source": "same_workflow",
                         "sample_key": sample, "pair_id": "flagged-key"}}
        row = {**identity, "review_id": "I0001", "sample_key": sample, "verdict": "normal_rhythm"}
        csv_path = write_verdicts(self.root / "old.csv", [row], INTERVAL_VERDICT_COLUMNS)
        key_path = self.root / "old_key.json"
        key_path.write_text(json.dumps({"review_id": key}))
        loaded = backtest.load_previous_sample(csv_path, key_path)
        self.assertEqual((loaded[0]["sample_key"], loaded[0]["pair_id"]), (sample, "flagged-key"))
        row["repo_id"] = 8
        with self.assertRaisesRegex(ValueError, "does not match its fields"):
            backtest.load_previous_sample(write_verdicts(csv_path, [row], INTERVAL_VERDICT_COLUMNS), key_path)
        key["I0002"] = {**identity, "group": "flagged", "sample_key": "other"}
        key_path.write_text(json.dumps({"review_id": key}))
        with self.assertRaisesRegex(ValueError, "different review_id sets"):
            backtest.load_previous_sample(csv_path, key_path)

    def test_pinned_control_pairs_are_kept_or_replaced(self):
        workflows = synthetic_panel()
        p03 = write_panel(self.root / "p03", workflows)
        groups, _ = read_panel(p03)
        found, _ = scan(groups)
        first, last = EVALUATION, BASE + 57
        entries, _ = backtest.sample_intervals(groups, found, first, last, backtest.SEED, per_type=4)
        rebuilt, summary = backtest.sample_intervals(groups, found, first, last, backtest.SEED, per_type=4,
                                                     pinned=entries)
        old_controls = {backtest.sample_key(entry, "I"): entry for entry in entries if entry["group"] == "control"}
        new_controls = {backtest.sample_key(entry, "I"): entry for entry in rebuilt if entry["group"] == "control"}
        self.assertEqual([key for key in old_controls if key not in new_controls], [])
        self.assertTrue(all(new_controls[key]["pair_id"] == entry["pair_id"]
                            for key, entry in old_controls.items()))
        self.assertEqual(sum(summary["pinned_pair_replaced"].values()), 0)
        control_pairs = {entry["pair_id"] for entry in entries if entry["group"] == "control"}
        paired = {entry["pair_id"]: entry for entry in entries
                  if entry["group"] == "flagged" and entry["pair_id"] in control_pairs}
        broken = min(paired.values(), key=lambda entry: entry["window_start_week_utc"])
        moved = last
        moved_entries, moved_summary = backtest.sample_intervals(
            groups, found, moved, last, backtest.SEED, per_type=4, pinned=entries)
        self.assertGreater(sum(moved_summary["pinned_pair_replaced"].values()), 0)
        self.assertNotIn(broken["pair_id"], {entry["pair_id"] for entry in moved_entries
                                            if entry["group"] == "control"})

    def test_control_validity_rejects_missing_workflow_week_and_overlap(self):
        rows = [(BASE + week, "complete", 1) for week in range(59)]
        groups = {(1, "a.yml"): rows}
        entry = {"repo_id": 1, "workflow_path": "a.yml", "type": "dormancy",
                 "window_start_week_utc": "2026-07-06", "window_end_week_utc": "2026-07-13"}
        self.assertTrue(backtest.control_is_valid(groups, {}, {}, entry, EVALUATION, BASE + 57))
        self.assertFalse(backtest.control_is_valid({}, {}, {}, entry, EVALUATION, BASE + 57))
        self.assertFalse(backtest.control_is_valid(groups, {(1, "a.yml"): [(EVALUATION + 1, EVALUATION + 1)]},
                                                  {}, entry, EVALUATION, BASE + 57))
        start = week_number(date.fromisoformat(entry["window_start_week_utc"]))
        end = week_number(date.fromisoformat(entry["window_end_week_utc"]))
        self.assertFalse(backtest.control_is_valid(groups, {}, {(1, "a.yml"): [(start, end)]},
                                                  entry, EVALUATION, BASE + 57))
        gap = [(BASE + week, "complete", 1) for week in range(59) if week != 47]
        self.assertFalse(backtest.control_is_valid({(1, "a.yml"): gap}, {}, {}, entry, EVALUATION, BASE + 57))

    def test_asof_digest_is_bound_to_the_p03_batch(self):
        workflows = synthetic_panel()
        p03 = write_panel(self.root / "p03", workflows)
        write_asof(p03, workflows)
        groups, inventory = read_panel(p03)
        batch = deliver(p03, self.root / "lifecycle")[0]
        target, _ = backtest.prepare(p03, batch, self.root / "backtest")
        self.assertTrue(self.manifest(target)["checks"][4]["ok"])
        manifest_path = p03 / "manifest.json"
        original = copy.deepcopy(json.loads(manifest_path.read_text(encoding="utf-8")))
        report = {"status": "success", "p03_batch": "p03-unit", "p02_batch": "p02-unit",
                  "outputs": original["outputs"]}
        report_path = self.root / "p03-report.json"
        report_path.write_text(json.dumps(report))
        wrong = copy.deepcopy(original)
        wrong["outputs"][backtest.ASOF_FILE]["sha256"] = "0" * 64
        manifest_path.write_text(json.dumps(wrong))
        with self.assertRaisesRegex(ValueError, "P03 manifest and report disagree on workflow_asof.parquet sha256"):
            backtest.p03_evidence(p03, inventory, report_path)
        write_asof(p03, workflows, extra_cutoff=True)
        manifest_path.write_text(json.dumps(original))
        self.assertEqual(backtest.asof_check(p03, groups, EVALUATION)["mismatches"], 0)
        with self.assertRaisesRegex(ValueError, "workflow_asof differs from the P03 accepted digest"):
            backtest.prepare(p03, batch, self.root / "backtest")
        with self.assertRaisesRegex(ValueError, "workflow_asof differs from the P03 accepted digest"):
            backtest.prepare(p03, batch, self.root / "backtest", expected_p03_report=report_path)

    def test_p03_and_t01_must_use_the_same_p02_batch(self):
        workflows = synthetic_panel()
        p03 = write_panel(self.root / "p03", workflows)
        manifest_path = p03 / "manifest.json"
        manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
        manifest["p02_batch"] = "p02-other"
        manifest_path.write_text(json.dumps(manifest))
        write_asof(p03, workflows)
        scores = score_batch(self.root / "scores")
        batch = deliver(p03, self.root / "lifecycle")[0]
        with self.assertRaisesRegex(ValueError, "different P02 batches"):
            backtest.prepare(p03, batch, self.root / "backtest", run_scores=scores)

    def test_scorer_version_changes_t03_batch_identity(self):
        workflows = synthetic_panel()
        p03 = write_panel(self.root / "p03", workflows)
        write_asof(p03, workflows)
        scores = score_batch(self.root / "scores", scorer=SCORER_A)
        batch = deliver(p03, self.root / "lifecycle")[0]
        first, reused = backtest.prepare(p03, batch, self.root / "backtest", run_scores=scores)
        self.assertFalse(reused)
        self.assertEqual(self.manifest(first)["inputs"]["run_scores"]["manifest"]["scorer_sha256"], SCORER_A)
        changed = json.loads((scores / "manifest.json").read_text(encoding="utf-8"))
        changed["scorer_sha256"] = SCORER_B
        (scores / "manifest.json").write_text(json.dumps(changed))
        second, reused = backtest.prepare(p03, batch, self.root / "backtest", run_scores=scores)
        self.assertNotEqual(first, second)
        self.assertFalse(reused)
        self.assertEqual(self.manifest(second)["inputs"]["run_scores"]["manifest"]["scorer_sha256"], SCORER_B)

    def test_run_score_manifest_requires_a_valid_scorer_sha256(self):
        workflows = synthetic_panel()
        p03 = write_panel(self.root / "p03", workflows)
        write_asof(p03, workflows)
        scores = score_batch(self.root / "scores")
        template = json.loads((scores / "manifest.json").read_text(encoding="utf-8"))
        batch = deliver(p03, self.root / "lifecycle")[0]
        invalid = [("missing", None), ("blank", "   "), ("boolean", True), ("short", "abc"),
                   ("non_hex", "g" * 64), ("too_short", "a" * 63), ("too_long", "a" * 65)]
        for label, value in invalid:
            manifest = dict(template)
            if value is None:
                manifest.pop("scorer_sha256")
            else:
                manifest["scorer_sha256"] = value
            (scores / "manifest.json").write_text(json.dumps(manifest))
            with self.assertRaisesRegex(ValueError, "no valid scorer_sha256", msg=label):
                backtest.prepare(p03, batch, self.root / "backtest", run_scores=scores)
        manifest["scorer_sha256"] = SCORER_A
        (scores / "manifest.json").write_text(json.dumps(manifest))
        self.assertTrue(backtest.valid_sha256(SCORER_A))
        self.assertFalse(backtest.valid_sha256(SCORER_A + " "))
        backtest.prepare(p03, batch, self.root / "backtest", run_scores=scores)

    def test_p03_p02_batch_is_required_downstream_too(self):
        workflows = synthetic_panel()
        p03 = write_panel(self.root / "p03", workflows)
        write_asof(p03, workflows)
        batch = deliver(p03, self.root / "lifecycle")[0]
        manifest_path = p03 / "manifest.json"
        manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
        without_p02 = {key: value for key, value in manifest.items() if key != "p02_batch"}
        manifest_path.write_text(json.dumps(without_p02))
        with self.assertRaisesRegex(ValueError, "P03 upstream records no P02 batch"):
            backtest.prepare(p03, batch, self.root / "backtest")
        report = {"status": "success", "p03_batch": "p03-unit",
                  "outputs": without_p02["outputs"]}
        report_path = self.root / "p03-report.json"
        report_path.write_text(json.dumps(report))
        with self.assertRaisesRegex(ValueError, "P03 acceptance report records no p02_batch"):
            backtest.prepare(p03, batch, self.root / "backtest", expected_p03_report=report_path)

    def test_p03_report_digest_ignores_line_endings(self):
        path = self.root / "report.json"
        path.write_bytes(b'{"status": "success"}\n')
        first = backtest.normalized_sha256_file(path)
        path.write_bytes(b'{"status": "success"}\r\n')
        self.assertEqual(first, backtest.normalized_sha256_file(path))

    def test_retained_control_source_is_recomputed_for_final_pair(self):
        workflows = synthetic_panel()
        p03 = write_panel(self.root / "p03", workflows)
        groups, _ = read_panel(p03)
        found, _ = scan(groups)
        first, last = EVALUATION, BASE + 57
        entries, _ = backtest.sample_intervals(groups, found, first, last, backtest.SEED, per_type=4)
        pinned = []
        for entry in entries:
            item = {name: entry.get(name) for name in
                    ("repo_id", "workflow_path", "group", "type", "control_source",
                     "window_start_week_utc", "window_end_week_utc", "pair_id")}
            if item["group"] == "control":
                item["control_source"] = "same_workflow"  # deliberately stale old metadata
            pinned.append(item)
        rebuilt, _ = backtest.sample_intervals(groups, found, first, last, backtest.SEED, per_type=4,
                                               pinned=pinned)
        flagged = {entry["pair_id"]: (entry["repo_id"], entry["workflow_path"])
                   for entry in rebuilt if entry["group"] == "flagged"}
        controls = [entry for entry in rebuilt if entry["group"] == "control"]
        expected = ["same_workflow" if (entry["repo_id"], entry["workflow_path"]) == flagged[entry["pair_id"]]
                    else "other_workflow" for entry in controls]
        self.assertTrue(any(value == "other_workflow" for value in expected))
        self.assertEqual([entry["control_source"] for entry in controls], expected)

    def test_lifecycle_upstream_must_be_verified_and_same_batch(self):
        workflows = synthetic_panel()
        p03 = write_panel(self.root / "p03", workflows)
        write_asof(p03, workflows)
        batch = deliver(p03, self.root / "lifecycle")[0]
        manifest_path = batch / "manifest.json"
        original = manifest_path.read_text(encoding="utf-8")
        manifest = json.loads(original)
        manifest["upstream"]["verified"] = False
        manifest_path.write_text(json.dumps(manifest))
        with self.assertRaisesRegex(ValueError, "no verified P03 upstream evidence"):
            backtest.prepare(p03, batch, self.root / "backtest")
        manifest["upstream"]["verified"] = True
        manifest["upstream"]["p03_batch"] = "p03-other"
        manifest_path.write_text(json.dumps(manifest))
        with self.assertRaisesRegex(ValueError, "different P03 batches"):
            backtest.prepare(p03, batch, self.root / "backtest")

    def test_acceptance_status_distinguishes_bootstrap_and_partial(self):
        entry = {"repo_id": 1, "workflow_path": "a.yml", "type": "dormancy",
                 "window_start_week_utc": "2026-07-06", "window_end_week_utc": "2026-07-13"}
        run = {"run_id": 1}
        key = backtest.sample_key(entry, "I")
        run_key = backtest.sample_key(run, "R")
        empty = {"intervals": {}, "runs": {}}
        self.assertEqual(backtest.acceptance_status([entry], [run], empty, True), "awaiting_review")
        self.assertEqual(backtest.acceptance_status([entry], [run], {"intervals": {key: "real_change"},
                                                                    "runs": {}}, True), "partial")
        self.assertEqual(backtest.acceptance_status([entry], [run], {"intervals": {key: "real_change"},
                                                                    "runs": {run_key: "normal"}},
                                                    False), "partial")
        self.assertEqual(backtest.acceptance_status([entry], [run], {"intervals": {key: "real_change"},
                                                                    "runs": {run_key: "normal"}},
                                                    True), "success")

    def test_review_limitations_counts_containment(self):
        def control(start, end):
            return {"group": "control", "repo_id": 1, "workflow_path": "a.yml",
                    "window_start_week_utc": start, "window_end_week_utc": end,
                    "length_weeks": (date.fromisoformat(end) - date.fromisoformat(start)).days // 7 + 1}
        entries = [control("2026-06-29", "2026-09-07"), control("2026-07-13", "2026-07-20"),
                   control("2026-08-03", "2026-08-10")]
        limits = backtest.review_limitations(entries, {"control": {"counts": {}}},
                                             {"unavailable_by_type": {"dormancy": 9}})
        self.assertEqual((limits["control_samples"], limits["control_workflows"],
                          limits["repeated_control_workflows"], limits["unmatched_controls"],
                          limits["pair_length_mismatches"], limits["overlapping_control_pairs"]),
                         (3, 1, 2, 9, 0, 2))
        self.assertIn("2 control pairs overlap", limits["note"])

    def test_lifecycle_batch_must_be_the_delivered_one(self):
        p03 = write_panel(self.root / "p03", synthetic_panel())
        batch = deliver(p03, self.root / "lifecycle")[0]
        other = pa.table({"repo_id": pa.array([9], pa.int64())})
        pq.write_table(other, batch / INTERVAL_FILE)
        manifest = self.manifest(batch)
        manifest["outputs"][INTERVAL_FILE]["bytes"] = (batch / INTERVAL_FILE).stat().st_size
        (batch / "manifest.json").write_text(json.dumps(manifest))
        with self.assertRaisesRegex(ValueError, "Stored lifecycle intervals differ"):
            backtest.prepare(p03, batch, self.root / "backtest")
        with self.assertRaises(OSError):
            backtest.prepare(p03, self.root / "nowhere", self.root / "backtest")
