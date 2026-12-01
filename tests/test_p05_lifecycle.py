import json
import tempfile
import unittest
from collections import Counter
from datetime import date, timedelta
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq

from ghawtrace.feature_pipeline import sha256_file
from ghawtrace.p05.lifecycle import (
    FROZEN_CONFIG, POSITION_KEYS, burst_threshold, config_digest, detect_workflow, dormancy_threshold,
    history_support, nearest_rank, validate_config)
from ghawtrace.p05.lifecycle_benchmark import (
    GRID, SCENARIOS, STABLE_SCENARIOS, TARGETS, benchmark, generate, meets_targets, score_series, select, variants)
from ghawtrace.p05.lifecycle_pipeline import (
    INTERVAL_FILE, WEEK_FILE, intervals_to_table, prepare, read_panel, week_number)

MONDAY = date(2026, 1, 5)
FIRST_MONDAY = date(2025, 8, 11)  # the P03 grid runs 59 Mondays from here
PANEL_TYPES = {"repo_id": pa.int64(), "workflow_path": pa.string(), "week_start_utc": pa.date32(),
               "observation_state": pa.string(), "run_count": pa.int64(), "skipped_count": pa.int64()}


def series(counts, first=MONDAY, tail=None, states=None):
    """Complete weeks from a Monday; ``tail`` adds a partial week. None means unobserved."""
    base = week_number(first)
    rows = [(base + i, states[i] if states else "unknown" if count is None else "complete", count)
            for i, count in enumerate(counts)]
    return rows + [(base + len(counts), "partial", tail)] if tail is not None else rows


def detect(counts, config=FROZEN_CONFIG, **kwargs):
    """Detect on ``series`` and report weeks relative to its first week, for readability."""
    rows = series(counts, **kwargs)
    found = detect_workflow(rows, config)
    for row in found:
        for key in POSITION_KEYS:
            if row[key] is not None:
                row[key] -= rows[0][0]
    return found


def one(rows, kind, status="detected"):
    found = [row for row in rows if row["interval_type"] == kind and row["detection_status"] == status]
    assert len(found) == 1, found
    return found[0]


class LifecycleRules(unittest.TestCase):
    def test_toy_twelve_weeks_hand_calculation(self):
        rows = detect([2, 3, 1, 2, 0, 0, 0, 0, 1, 6, 7, 2])
        dormancy, recovery = one(rows, "dormancy"), one(rows, "recovery")
        self.assertEqual((dormancy["start"], dormancy["end"], dormancy["length"]), (4, 7, 4))
        self.assertEqual((dormancy["gap_p95_weeks"], dormancy["threshold_weeks"]), (1, 4))
        self.assertEqual((dormancy["alarm"], dormancy["delay"], dormancy["boundary"]), (7, 3, "closed"))
        self.assertEqual((recovery["start"], recovery["dormancy_start"], recovery["dormancy_end"]), (8, 4, 7))
        # Usual level 2 gives threshold 8, so 6 and 7 are not a burst.
        self.assertEqual([row for row in rows if row["interval_type"] == "burst"], [])
        looser = detect([2, 3, 1, 2, 0, 0, 0, 0, 1, 6, 7, 2], {**FROZEN_CONFIG, "z": 2.0})
        burst = one(looser, "burst")
        self.assertEqual((burst["start"], burst["end"], burst["alarm"], burst["delay"]), (9, 10, 10, 1))
        self.assertEqual((burst["baseline_weekly_median"], burst["threshold_run_count"]), (2.0, 6))

    def test_week_indices_come_from_the_input(self):
        rows = detect_workflow(series([13, 1, 1, 4] + [0] * 34 + [1] * 10, first=date(2025, 10, 20), tail=0))
        dormancy = one(rows, "dormancy")
        self.assertEqual(dormancy["start"], week_number(date(2025, 11, 17)))
        self.assertEqual(dormancy["end"], week_number(date(2026, 7, 6)))
        self.assertEqual(dormancy["alarm"], week_number(date(2025, 12, 8)))
        self.assertEqual(one(rows, "recovery")["start"], week_number(date(2026, 7, 13)))

    def test_weeks_before_first_observation_are_not_silence(self):
        base, first = week_number(date(2025, 8, 11)), week_number(date(2025, 10, 20))
        rows = [(week, "before_first_observation", None) for week in range(base, first)]
        rows += series([13, 1, 1, 4], first=date(2025, 10, 20), tail=0)
        self.assertEqual(detect_workflow(rows), [])
        self.assertEqual(history_support(rows, first, FROZEN_CONFIG), (0, 0, "insufficient_history"))
        self.assertEqual(history_support(rows, first + 3, FROZEN_CONFIG), (3, 3, "insufficient_history"))
        self.assertEqual(history_support(rows, first + 4, FROZEN_CONFIG), (4, 4, None))
        with self.assertRaises(ValueError):
            history_support(rows, first + 99, FROZEN_CONFIG)

    def test_unobserved_week_breaks_a_silence_and_restarts_history(self):
        rows = detect([5, 5, 5, 0, 0, 0, None, 5, 5, 5, 0, 0, 0, 0], tail=5)
        silences = [row for row in rows if row["interval_type"] == "dormancy"]
        self.assertEqual([(row["start"], row["length"], row["detection_status"], row["boundary"]) for row in silences],
                         [(3, 3, "low_support", "right_censored"), (10, 4, "low_support", "closed")])
        self.assertEqual((silences[1]["n_prior_weeks"], silences[1]["n_prior_active_weeks"]), (3, 3))
        split = detect([5, 5, 5, 5, 0, 0, None, 0, 0, 5])
        self.assertEqual([(row["start"], row["length"], row["boundary"]) for row in split], [(4, 2, "right_censored"), (7, 2, "closed")])
        self.assertEqual([row["detection_status"] for row in split], ["below_threshold", "low_support"])

    def test_partial_weeks_bound_the_observation(self):
        censored = detect([5] * 6 + [0] * 4, tail=0)
        dormancy = one(censored, "dormancy")
        self.assertEqual((dormancy["end"], dormancy["boundary"], dormancy["recovery"]), (9, "right_censored", None))
        self.assertEqual([row for row in censored if row["interval_type"] == "recovery"], [])
        recovered = detect([5] * 6 + [0] * 4, tail=3)
        self.assertEqual((one(recovered, "dormancy")["boundary"], one(recovered, "recovery")["start"]), ("closed", 10))
        too_short = detect([5] * 6 + [0] * 3, tail=0)
        self.assertEqual((one(too_short, "dormancy", "below_threshold")["boundary"]), "right_censored")
        # An incomplete week without runs does not join two silences but stays in the history.
        counts, states = [5] * 6 + [0] * 6, ["complete"] * 8 + ["partial"] + ["complete"] * 3
        rows = detect(counts, tail=0, states=states)
        first, second = [row for row in rows if row["interval_type"] == "dormancy"]
        self.assertEqual((first["length"], first["boundary"]), (2, "right_censored"))
        self.assertEqual((second["start"], second["length"], second["n_prior_weeks"]), (9, 3, 9))
        # A partial week with runs ends a silence: activity resumed, whatever the week still holds.
        burst_open = detect([7] * 20 + [30, 40], tail=70)
        self.assertEqual(one(burst_open, "burst")["boundary"], "right_censored")

    def test_support_boundary(self):
        three = detect([9, 38, 9] + [0] * 26, tail=0)
        self.assertEqual(one(three, "dormancy", "low_support")["n_prior_active_weeks"], 3)
        four = detect([29, 38, 9, 7] + [0] * 26, tail=0)
        dormancy = one(four, "dormancy")
        self.assertEqual((dormancy["n_prior_weeks"], dormancy["n_prior_active_weeks"], dormancy["delay"]), (4, 4, 3))
        self.assertEqual(history_support(series([5, 0, 0, 0, 5, 0, 0, 0]), week_number(MONDAY) + 8, FROZEN_CONFIG),
                         (8, 2, "insufficient_active"))
        strict = detect([29, 38, 9, 7] + [0] * 26, {**FROZEN_CONFIG, "min_history_weeks": 8}, tail=0)
        self.assertEqual(one(strict, "dormancy", "low_support")["detection_status"], "low_support")

    def test_threshold_follows_the_earlier_rhythm(self):
        counts = [3, 0, 0, 0] * 4 + [3]
        rows = detect(counts + [0] * 5, tail=0)
        natural = [row for row in rows if row["start"] < 17]
        self.assertEqual([row["detection_status"] for row in natural], ["low_support"] * 3 + ["below_threshold"])
        short = one(rows, "dormancy", "below_threshold") if natural[-1]["detection_status"] != "below_threshold" else rows[-1]
        self.assertEqual((short["start"], short["length"], short["gap_p95_weeks"], short["threshold_weeks"]), (17, 5, 4, 6))
        longer = one(detect(counts + [0] * 6, tail=0), "dormancy")
        self.assertEqual((longer["length"], longer["alarm"], longer["delay"]), (6, 22, 5))

    def test_a_long_silence_raises_the_later_threshold(self):
        rows = detect([1] * 4 + [0] * 9 + [1] * 2 + [0] * 9, tail=0)
        first, second = [row for row in rows if row["interval_type"] == "dormancy"]
        self.assertEqual((first["detection_status"], first["gap_p95_weeks"]), ("detected", 1))
        self.assertEqual((second["detection_status"], second["gap_p95_weeks"], second["threshold_weeks"]),
                         ("below_threshold", 10, 15))

    def test_burst_uses_only_earlier_weeks(self):
        rows = detect([7] * 20 + [1535, 516, 7, 7], tail=7)
        burst = one(rows, "burst")
        self.assertEqual((burst["start"], burst["end"], burst["alarm"], burst["delay"]), (20, 21, 21, 1))
        self.assertEqual((burst["baseline_weekly_median"], burst["threshold_run_count"], burst["peak_run_count"]),
                         (7.0, 16, 1535))
        self.assertEqual((burst["n_prior_weeks"], burst["n_prior_active_weeks"], burst["boundary"]), (20, 20, "closed"))
        self.assertEqual(one(detect([7] * 20 + [1535, 516], tail=7), "burst")["boundary"], "right_censored")

    def test_first_weeks_have_no_baseline(self):
        self.assertEqual(detect([1535, 516, 7, 7, 7, 7, 7, 7]), [])
        spike = one(detect([1535, 516, 7, 7, 7, 7, 7, 7, 7, 16]), "burst", "spike")
        self.assertEqual((spike["start"], spike["alarm"], spike["threshold_run_count"]), (9, None, 16))

    def test_single_week_above_threshold_is_a_spike(self):
        rows = detect([7] * 20 + [30, 7, 30, 30])
        spike, burst = one(rows, "burst", "spike"), one(rows, "burst")
        self.assertEqual((spike["start"], spike["boundary"], spike["delay"]), (20, None, None))
        self.assertEqual((burst["start"], burst["end"], burst["alarm"]), (22, 23, 23))

    def test_returning_to_the_usual_level_is_not_a_burst(self):
        rows = detect([4] * 20 + [0] * 16 + [4] * 20, tail=4)
        self.assertEqual((one(rows, "dormancy")["length"], one(rows, "recovery")["start"]), (16, 36))
        self.assertEqual([row for row in rows if row["interval_type"] == "burst"], [])
        # A recovery week may also be the first week of a burst: both are true at once.
        both = detect([4] * 20 + [0] * 10 + [40, 40, 40], tail=0)
        self.assertEqual((one(both, "recovery")["start"], one(both, "burst")["start"],
                          one(both, "burst")["alarm"], one(both, "burst")["boundary"]), (30, 30, 31, "right_censored"))

    def test_unobserved_week_resets_the_burst_baseline(self):
        counts = [7] * 20 + [None] + [1535, 516]
        self.assertEqual([row for row in detect_workflow(series(counts, tail=0)) if row["interval_type"] == "burst"], [])
        stats = Counter()
        detect_workflow(series(counts, tail=0), FROZEN_CONFIG, stats)
        # The first four weeks and the two weeks after the gap have too short a history.
        self.assertEqual((stats["burst_untested_insufficient_history"], stats["complete_weeks"]), (6, 22))
        later = detect([7] * 20 + [None] + [7, 7, 7, 7, 1535, 516], tail=0)
        self.assertEqual((one(later, "burst")["start"], one(later, "burst")["n_prior_weeks"],
                          one(later, "burst")["n_prior_active_weeks"]), (25, 4, 4))

    def test_future_weeks_do_not_change_earlier_alarms(self):
        counts = [7] * 12 + [0] * 6 + [7] * 6 + [30, 40] + [7] * 10 + [0] * 10 + [7] * 4
        rows = series(counts, tail=7)
        base = rows[0][0]
        full = detect_workflow(rows)
        causal = ("interval_type", "start", "alarm", "delay", "threshold_weeks", "gap_p95_weeks",
                  "baseline_weekly_median", "threshold_run_count", "n_prior_weeks", "n_prior_active_weeks")
        alarms = {(row["interval_type"], row["start"]): tuple(row[k] for k in causal) for row in full if row["alarm"] is not None}
        self.assertEqual(sorted((kind, start - base, values[2] - base) for (kind, start), values in alarms.items()),
                         [("burst", 24, 25), ("dormancy", 12, 15), ("dormancy", 36, 39), ("recovery", 18, 18), ("recovery", 46, 46)])
        for cut in range(1, len(rows)):
            for row in detect_workflow(rows[:cut]):
                if row["alarm"] is not None:
                    self.assertEqual(tuple(row[k] for k in causal), alarms[row["interval_type"], row["start"]])

    def test_input_and_config_validation(self):
        with self.assertRaises(ValueError):
            detect_workflow([(5, "complete", 1), (7, "complete", 1)])
        self.assertEqual(detect_workflow([]), [])
        for bad in ({"l_min_weeks": 0}, {"gap_factor": 0.5}, {"z": 0}, {"min_count": 2.5}, {"extra": 1}):
            with self.assertRaises(ValueError, msg=bad):
                validate_config({**FROZEN_CONFIG, **bad})
        items = list(FROZEN_CONFIG.items())
        self.assertEqual(config_digest(FROZEN_CONFIG), config_digest(dict(reversed(items))))
        self.assertNotEqual(config_digest(FROZEN_CONFIG), config_digest({**FROZEN_CONFIG, "z": 3.5}))

    def test_threshold_arithmetic(self):
        self.assertEqual([nearest_rank(values, 0.95) for values in ([1, 1, 4, 13], [1, 2, 2], [], list(range(1, 41)))],
                         [13, 2, None, 38])
        self.assertEqual(dormancy_threshold([1, 2, 3, 2, 1], FROZEN_CONFIG), (5, 3))
        self.assertEqual(dormancy_threshold([4, 4, 4, 4], FROZEN_CONFIG), (6, 4))
        self.assertEqual(dormancy_threshold([], FROZEN_CONFIG), (4, None))
        self.assertEqual([burst_threshold(level, FROZEN_CONFIG) for level in (0.5, 1, 2, 7, 16, 200)],
                         [5, 6, 8, 16, 29, 243])


class SyntheticBenchmark(unittest.TestCase):
    def test_generation_is_reproducible_and_labelled(self):
        first, truth = generate("dormancy", 7)
        self.assertEqual((first, truth), generate("dormancy", 7))
        self.assertNotEqual(first, generate("dormancy", 8)[0])
        self.assertEqual((len(first), first[-1][1]), (105, "partial"))
        self.assertLessEqual(truth[0][1], 55)
        self.assertEqual(truth[0][2] + 1, truth[1][1])
        self.assertGreater(first[truth[1][1]][2], 0)
        self.assertEqual(generate("stable_dense", 0)[1], [])
        self.assertEqual(generate("dormancy_censored", 0)[1], [["dormancy", 80, 103]])
        self.assertEqual(generate("dormancy_truncated", 0)[1][0][2], 103)

    def test_overlap_matching_and_fragments(self):
        rows = [(i, "complete", 0 if 40 <= i < 56 else 4) for i in range(104)] + [(104, "partial", 4)]
        truth = [["dormancy", 40, 55], ["recovery", 56, 56]]
        scored = score_series(rows, truth, FROZEN_CONFIG)
        self.assertEqual((scored["matched"]["dormancy"], scored["delays"]["dormancy"], scored["false"]),
                         (1, [3], Counter()))
        self.assertEqual(scored["matched"]["recovery"], 1)
        free = score_series(rows, truth, {**FROZEN_CONFIG, "l_min_weeks": 20})
        # Without a confirmed dormancy there is no recovery row to match either.
        self.assertEqual((free["missed"]["dormancy"], free["missed"]["recovery"], dict(free["miss_reasons"])),
                         (1, 1, {"below_threshold": 1, "undetected": 1}))
        # One week above a threshold of 20 is a spike, so the true burst counts as missed.
        burst = [(i, "complete", 25 if i == 52 else 10 if 52 <= i < 60 else 2) for i in range(104)]
        scored = score_series(burst, [["burst", 52, 59]], {**FROZEN_CONFIG, "min_count": 20})
        self.assertEqual((scored["matched"]["burst"], scored["miss_reasons"], scored["statuses"]),
                         (0, Counter({"spike": 1}), Counter({("burst", "spike"): 1})))

    def test_benchmark_measures_delay_and_false_alarms(self):
        result = benchmark(FROZEN_CONFIG, seeds=25)
        self.assertEqual(result["stable"]["workflow_years"], 200.0)
        self.assertEqual(result["dormancy_onset"]["delay_weeks"]["median"], 3)
        self.assertEqual(result["recovery"]["delay_weeks"]["max"], 0)
        self.assertLess(result["scenarios"]["monthly"]["false_alarms"], 3)
        self.assertLess(result["scenarios"]["dormancy_truncated"]["recall"], 0.1)
        self.assertLess(result["scenarios"]["dormancy_early"]["recall"], 1.0)
        self.assertEqual(sum(s["false_alarms"] for name, s in result["scenarios"].items() if name in STABLE_SCENARIOS),
                         result["stable"]["false_alarms"])
        self.assertEqual(benchmark(FROZEN_CONFIG, seeds=25), result)

    def test_tuning_rule(self):
        def fake(rate, delay, recall=1.0):
            return {"stable": {"false_alarms_per_workflow_year": rate},
                    "dormancy_onset": {"recall": recall, "delay_weeks": {"median": delay}}}

        good, slow, bad = ("prior", {}, fake(0.05, 3)), ("a", {}, fake(0.05, 5)), ("b", {}, fake(0.3, 3))
        self.assertEqual(select([good, slow, bad])[0][0], "prior")
        self.assertTrue(meets_targets(good[2]))
        self.assertFalse(meets_targets(slow[2]))
        fixing = ("c", {}, fake(0.05, 3, 0.95))
        cheaper = ("d", {}, fake(0.02, 4, 0.9))
        self.assertEqual(select([bad, fixing, cheaper])[0][0], "d")  # lowest false alarms among those meeting both
        self.assertEqual(select([bad, slow, fake(0.2, 3) and ("e", {}, fake(0.2, 3))]),
                         (bad, "no configuration in the grid meets both targets; prior configuration kept"))
        self.assertEqual(select([bad, fixing])[0][0], "c")

    def test_grid_is_one_change_at_a_time(self):
        table = list(variants(FROZEN_CONFIG))
        self.assertEqual(len(table), 1 + sum(len(values) for values in GRID.values()))
        self.assertEqual(table[0], ("prior", FROZEN_CONFIG))
        for label, config in table[1:]:
            changed = [key for key in config if config[key] != FROZEN_CONFIG[key]]
            self.assertEqual(len(changed), 1, label)
            self.assertEqual(label, f"{changed[0]}={config[changed[0]]}")
        self.assertEqual(len(SCENARIOS), 9)
        self.assertEqual(TARGETS, {"false_alarms_per_workflow_year": 0.1, "dormancy_median_delay_weeks": 4})


def write_panel(folder, workflows, file=WEEK_FILE, skip=()):
    """Write a P03 weekly panel: {key: {week index: (state, run_count, skipped_count)}}.

    Weeks missing from the inner dict precede the first observation. ``skip`` leaves
    calendar weeks out of the file to break the grid.
    """
    columns = {name: [] for name in PANEL_TYPES}
    for (repo, path), weeks in workflows.items():
        for week in range(59):
            if week in skip:
                continue
            state, runs, skipped = weeks.get(week, ("before_first_observation", None, None))
            columns["repo_id"].append(repo)
            columns["workflow_path"].append(path)
            columns["week_start_utc"].append(FIRST_MONDAY + timedelta(weeks=week))
            columns["observation_state"].append(state)
            columns["run_count"].append(runs)
            columns["skipped_count"].append(skipped)
    table = pa.table({name: pa.array(values, PANEL_TYPES[name]) for name, values in columns.items()})
    target = Path(folder) / file
    target.parent.mkdir(parents=True, exist_ok=True)
    pq.write_table(table, target)
    return table, target


def accepted(path, table, batch_id):
    """A P03 manifest for the panel, as the real batch directory holds."""
    (path.parent / "manifest.json").write_text(json.dumps({
        "batch_id": batch_id, "status": "success", "p02_batch": "p02-unit",
        "outputs": {path.name: {"rows": table.num_rows, "bytes": path.stat().st_size,
                                "sha256": sha256_file(path)}}}), encoding="utf-8")


def seen(counts, first, tail=0):
    """A workflow first observed at week ``first``: ``counts``, then a partial last week."""
    weeks = {first + offset: ("complete", runs, 0) for offset, runs in enumerate(counts)}
    weeks[58] = ("partial", tail, 0)
    return weeks


AUDITOR = seen([13, 1, 1, 4] + [0] * 34 + [1] * 10, 10)  # weeks 10-57
DEBUT = seen([1535, 516] + [7] * 36, 20)                 # weeks 20-57
STEADY = seen([5] * 28, 30)                              # weeks 30-57
PANEL = {(1, "a.yml"): AUDITOR, (2, "b.yml"): DEBUT, (3, "a.yml"): STEADY, (2, "a.yml"): STEADY}


class LifecyclePipeline(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name)

    def test_batch_contents_reuse_and_upstream(self):
        table, path = write_panel(self.root / "p03", PANEL)
        accepted(path, table, "p03-unit")
        target, reused, fields, cases = prepare(self.root / "p03", self.root / "out")
        self.assertEqual((reused, fields["upstream"]),
                         (False, {"p03_batch": "p03-unit", "verified": True, "reference": "manifest.json",
                          "p02_batch": "p02-unit"}))
        self.assertEqual((fields["workflows"], fields["rows"], fields["intervals"]),
                         (4, 2, {"dormancy.detected": 1, "recovery.detected": 1}))
        self.assertEqual((fields["coverage"]["complete_weeks"], fields["coverage"]["active_weeks"]), (142, 108))
        self.assertEqual([check["name"] for check in fields["checks"] if not check["ok"]], [])
        dormancy, recovery = pq.read_table(target / INTERVAL_FILE).to_pylist()
        self.assertEqual((dormancy["start_week_utc"], dormancy["end_week_utc"], dormancy["alarm_week_utc"],
                          dormancy["recovery_week_utc"], dormancy["boundary"]),
                         (date(2025, 11, 17), date(2026, 7, 6), date(2025, 12, 8), date(2026, 7, 13), "closed"))
        self.assertEqual((dormancy["threshold_weeks"], dormancy["detection_delay_weeks"],
                          recovery["dormancy_start_week_utc"]), (4, 3, date(2025, 11, 17)))
        # The debut weeks with 1535 and 516 runs are not a burst: nothing earlier to compare with.
        self.assertEqual((sorted(cases), cases["unjudged_debut"]["repo_id"], cases["unjudged_debut"]["note"]["run_count"]),
                         (["dormancy_closed", "unjudged_debut"], 2, 1535))
        manifest = json.loads((target / "manifest.json").read_text(encoding="utf-8"))
        self.assertEqual((manifest["status"], manifest["batch_id"][:14], manifest["outputs"][INTERVAL_FILE]["rows"]),
                         ("success", "p05-lifecycle-", 2))
        self.assertEqual(prepare(self.root / "p03", self.root / "out")[1], True)

    def test_upstream_evidence_changes_batch_identity(self):
        table, path = write_panel(self.root / "p03", PANEL)
        accepted(path, table, "p03-accepted")
        manifest_path = path.parent / "manifest.json"
        manifest_path.unlink()
        first, first_reused, first_fields, _ = prepare(self.root / "p03", self.root / "out")
        self.assertFalse(first_fields["upstream"]["verified"])
        report = self.root / "accepted.json"
        report.write_text(json.dumps({
            "status": "success", "p03_batch": "p03-accepted", "p02_batch": "p02-unit",
            "outputs": {path.name: {"rows": table.num_rows, "bytes": path.stat().st_size,
                                    "sha256": sha256_file(path)}}}))
        second, second_reused, second_fields, _ = prepare(self.root / "p03", self.root / "out",
                                                          expected_report=report)
        self.assertNotEqual(first, second)
        self.assertTrue(second_fields["upstream"]["verified"])
        stored = json.loads((second / "manifest.json").read_text(encoding="utf-8"))
        self.assertEqual(stored["upstream"], second_fields["upstream"])
        self.assertEqual(stored["upstream"]["p02_batch"], "p02-unit")
        self.assertTrue(second_reused is False)

    def test_acceptance_report_cross_checks_the_manifest(self):
        table, path = write_panel(self.root / "p03", PANEL)
        accepted(path, table, "p03-accepted")
        report = self.root / "accepted.json"
        report.write_text(json.dumps({
            "status": "success", "p03_batch": "p03-accepted", "p02_batch": "p02-unit",
            "outputs": {path.name: {"rows": table.num_rows, "bytes": path.stat().st_size,
                                    "sha256": sha256_file(path)}}}))
        fields = prepare(self.root / "p03", self.root / "out", expected_report=report)[2]
        self.assertEqual(fields["upstream"], {"p03_batch": "p03-accepted", "verified": True,
                                              "reference": "accepted.json", "p02_batch": "p02-unit"})
        report.write_text(json.dumps({
            "status": "success", "p03_batch": "p03-other", "p02_batch": "p02-unit",
            "outputs": {path.name: {"rows": table.num_rows, "bytes": path.stat().st_size,
                                    "sha256": sha256_file(path)}}}))
        with self.assertRaisesRegex(ValueError, "batch_id differs"):
            prepare(self.root / "p03", self.root / "out", expected_report=report)
        manifest = json.loads((path.parent / "manifest.json").read_text())
        manifest["status"] = "failed"
        (path.parent / "manifest.json").write_text(json.dumps(manifest))
        report.write_text(json.dumps({
            "status": "success", "p03_batch": "p03-accepted", "p02_batch": "p02-unit",
            "outputs": {path.name: {"rows": table.num_rows, "bytes": path.stat().st_size,
                                    "sha256": sha256_file(path)}}}))
        with self.assertRaisesRegex(ValueError, "manifest is not successful"):
            prepare(self.root / "p03", self.root / "out", expected_report=report)

    def test_manifest_without_a_digest_is_rejected(self):
        table, path = write_panel(self.root / "p03", PANEL, file="nodigest.parquet")
        manifest = {"batch_id": "p03-accepted", "status": "success",
                    "outputs": {path.name: {"rows": table.num_rows, "bytes": path.stat().st_size}}}
        (path.parent / "manifest.json").write_text(json.dumps(manifest))
        with self.assertRaisesRegex(ValueError, "no SHA-256"):
            prepare(path, self.root / "out")
        report = self.root / "accepted.json"
        report.write_text(json.dumps({"status": "success", "p03_batch": "p03-accepted", "p02_batch": "p02-unit", "outputs": {
            path.name: {"rows": table.num_rows, "bytes": path.stat().st_size, "sha256": sha256_file(path)}}}))
        self.assertEqual(prepare(path, self.root / "out", expected_report=report)[2]["upstream"]["p03_batch"],
                         "p03-accepted")

    def test_verified_upstream_requires_a_p02_batch(self):
        table, path = write_panel(self.root / "p03", PANEL)
        accepted(path, table, "p03-accepted")
        manifest_path = path.parent / "manifest.json"
        manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
        manifest.pop("p02_batch")
        manifest_path.write_text(json.dumps(manifest), encoding="utf-8")
        with self.assertRaisesRegex(ValueError, "manifest records no p02_batch"):
            prepare(self.root / "p03", self.root / "out")
        report = self.root / "accepted.json"
        report.write_text(json.dumps({
            "status": "success", "p03_batch": "p03-accepted",
            "outputs": {path.name: {"rows": table.num_rows, "bytes": path.stat().st_size,
                                    "sha256": sha256_file(path)}}}))
        with self.assertRaisesRegex(ValueError, "report records no p02_batch"):
            prepare(self.root / "p03", self.root / "out", expected_report=report)

    def test_reused_batch_must_record_the_same_upstream(self):
        table, path = write_panel(self.root / "p03", PANEL)
        accepted(path, table, "p03-unit")
        target, _, _, _ = prepare(self.root / "p03", self.root / "out")
        manifest = json.loads((target / "manifest.json").read_text(encoding="utf-8"))
        manifest["upstream"]["p02_batch"] = "p02-other"
        (target / "manifest.json").write_text(json.dumps(manifest), encoding="utf-8")
        with self.assertRaisesRegex(ValueError, "different P03 upstream evidence"):
            prepare(self.root / "p03", self.root / "out")

    def test_loose_panel_needs_a_reference_to_be_verified(self):
        table, path = write_panel(self.root / "p03", PANEL, file="loose.parquet")
        self.assertEqual(prepare(path, self.root / "out")[2]["upstream"],
                         {"p03_batch": None, "verified": False, "reference": None, "p02_batch": None})
        report = self.root / "accepted.json"
        meta = {"rows": table.num_rows, "bytes": path.stat().st_size, "sha256": sha256_file(path)}
        report.write_text(json.dumps({"status": "success", "p03_batch": "p03-accepted", "p02_batch": "p02-unit",
                                      "outputs": {path.name: meta}}))
        self.assertEqual(prepare(path, self.root / "out", expected_report=report)[2]["upstream"],
                         {"p03_batch": "p03-accepted", "verified": True, "reference": "accepted.json",
                          "p02_batch": "p02-unit"})
        report.write_text(json.dumps({"status": "success", "p03_batch": "p03-accepted", "p02_batch": "p02-unit",
                                      "outputs": {path.name: {**meta, "sha256": "0" * 64}}}))
        with self.assertRaisesRegex(ValueError, "differs from the digest"):
            prepare(path, self.root / "out", expected_report=report)

    def test_count_column_decides_what_a_silent_week_is(self):
        mixed = seen([5] * 28, 30)
        for week in range(34, 41):
            mixed[week] = ("complete", 5, 5)  # triggered seven weeks, but every run was skipped
        write_panel(self.root / "p03", {(1, "a.yml"): mixed})
        runs = prepare(self.root / "p03", self.root / "out")[2]
        effective = prepare(self.root / "p03", self.root / "out", count_column="effective_runs")[2]
        self.assertEqual((runs["intervals"], effective["count_column"], effective["intervals"]),
                         ({}, "effective_runs", {"dormancy.detected": 1, "recovery.detected": 1}))

    def test_stored_batch_must_match_a_fresh_run(self):
        write_panel(self.root / "p03", PANEL)
        target, _, fields, _ = prepare(self.root / "p03", self.root / "out")
        (target / "manifest.json").unlink()
        with self.assertRaisesRegex(ValueError, "valid completed batch"):
            prepare(self.root / "p03", self.root / "out")
        manifest = {"batch_id": target.name, "status": "success", "upstream": fields["upstream"], "outputs": {}}

        def store(content):
            file = target / INTERVAL_FILE
            if isinstance(content, bytes):
                file.write_bytes(content)
            else:
                pq.write_table(content, file)
            manifest["outputs"][INTERVAL_FILE] = {"bytes": file.stat().st_size}
            (target / "manifest.json").write_text(json.dumps(manifest))

        store(b"not parquet")
        with self.assertRaisesRegex(ValueError, "unreadable"):
            prepare(self.root / "p03", self.root / "out")
        store(pa.table({"repo_id": pa.array([9], pa.int64())}))
        with self.assertRaisesRegex(ValueError, "differs from a fresh run"):
            prepare(self.root / "p03", self.root / "out")

    def test_panel_validation(self):
        partial = {58: ("partial", 0, 0)}
        table, path = write_panel(self.root / "monday", {(1, "a.yml"): partial})
        rows = table.to_pylist()
        rows[0]["week_start_utc"] = FIRST_MONDAY + timedelta(days=1)
        pq.write_table(pa.Table.from_pylist(rows, schema=table.schema), path)
        with self.assertRaisesRegex(ValueError, "Mondays"):
            read_panel(path.parent)
        weekly = {(1, "a.yml"): {week: ("complete", 3, 0) for week in range(58)}}
        table, path = write_panel(self.root / "twice", weekly)
        pq.write_table(pa.concat_tables([table, table]), path)
        with self.assertRaisesRegex(ValueError, "Duplicate"):
            read_panel(path.parent)
        for state, runs, message in (("mystery", 1, "states"), ("complete", None, "run count")):
            table, path = write_panel(self.root / state, {(1, "a.yml"): {57: (state, runs, 0), 58: partial[58]}},
                                      file=f"{state}.parquet")
            with self.assertRaisesRegex(ValueError, message):
                read_panel(path)
        write_panel(self.root / "skipped", {(1, "a.yml"): {57: ("complete", 5, 6), 58: partial[58]}})
        self.assertEqual(len(read_panel(self.root / "skipped")[0]), 1)  # five runs, six skipped: valid for run_count
        with self.assertRaisesRegex(ValueError, "Negative effective_runs"):
            read_panel(self.root / "skipped", count_column="effective_runs")
        write_panel(self.root / "gap", weekly, skip=(30,))
        with self.assertRaisesRegex(ValueError, "consecutive"):
            prepare(self.root / "gap", self.root / "out")
        write_panel(self.root / "empty", {(1, "a.yml"): partial})
        with self.assertRaisesRegex(ValueError, "no complete weeks"):
            prepare(self.root / "empty", self.root / "out")
        with self.assertRaisesRegex(ValueError, "not found"):
            read_panel(self.root / "missing")

    def test_interval_table_types(self):
        rows = series([5] * 6 + [0] * 4, tail=2)
        table = intervals_to_table([(7, "h.yml", row) for row in detect_workflow(rows)])
        dormancy, recovery = table.to_pylist()
        self.assertEqual((dormancy["interval_type"], recovery["interval_type"]), ("dormancy", "recovery"))
        self.assertEqual((table.field("start_week_utc").type, table.field("baseline_gap_p95_weeks").type),
                         (pa.date32(), pa.float64()))
        self.assertEqual((dormancy["start_week_utc"], dormancy["recovery_week_utc"], recovery["start_week_utc"]),
                         (MONDAY + timedelta(weeks=6), MONDAY + timedelta(weeks=10), MONDAY + timedelta(weeks=10)))
        self.assertEqual(intervals_to_table([]).num_rows, 0)
