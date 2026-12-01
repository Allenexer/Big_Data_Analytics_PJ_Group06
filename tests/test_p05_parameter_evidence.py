import unittest
from datetime import date, timedelta

from ghawtrace.p05 import parameter_evidence as pe
from ghawtrace.p05.lifecycle import FROZEN_CONFIG, PRIOR_CONFIG, history_support
from ghawtrace.p05.lifecycle_pipeline import week_number

FIRST_MONDAY = date(2025, 8, 11)
BASE = week_number(FIRST_MONDAY)
EVALUATION = week_number(date(2026, 6, 29))


def rows_of(counts, first=0, tail=0):
    rows = [(BASE + week, "before_first_observation", None) for week in range(first)]
    rows += [(BASE + first + offset, "complete", count) for offset, count in enumerate(counts)]
    return rows + ([(BASE + 58, "partial", tail)] if tail is not None else [])


def metric(**overrides):
    values = dict(stable_fa=0.5, stable_max=0.3, dormancy_recall=1.0, dormancy_delay=3,
                  dormancy_min=0.9, sparse_recall=1.0, sparse_delay=7, sparse_min=0.9,
                  burst_recall=0.95, burst_delay=1, truncated_rate=0.0, supported=1704,
                  scenario_recall={name: 1.0 for name in
                                   ("dormancy", "dormancy_censored", "dormancy_sparse",
                                    "dormancy_monthly", "dormancy_early", "burst")},
                  scenario_delay={name: 3 for name in
                                  ("dormancy", "dormancy_censored", "dormancy_sparse",
                                   "dormancy_monthly", "dormancy_early", "burst")})
    values.update(overrides)
    return values


class Candidates(unittest.TestCase):
    def test_one_change_at_a_time(self):
        table = list(pe.variants(FROZEN_CONFIG))
        self.assertEqual((len(table), table[0]), (37, ("prior", FROZEN_CONFIG)))
        for label, config in table[1:]:
            changed = [key for key in config if config[key] != FROZEN_CONFIG[key]]
            self.assertEqual(len(changed), 1, label)
            self.assertEqual(label, f"{changed[0]}={pe.display(config[changed[0]])}")
        self.assertEqual(pe.candidate_count(), 36)
        self.assertIn(("baseline_active_weeks=all",
                       {**FROZEN_CONFIG, "baseline_active_weeks": pe.UNBOUNDED}), table)
        self.assertNotIn("l_min_weeks=4", [label for label, _ in table[1:]])

    def test_extended_series_are_labelled(self):
        for scenario in pe.SCENARIOS:
            rows, truth = pe.generate(scenario, 0)
            self.assertEqual((len(rows), rows[-1][1]), (pe.WEEKS + 1, "partial"), scenario)
            self.assertTrue(all(state == "complete" for _, state, _ in rows[:-1]))
            self.assertTrue(all(isinstance(count, int) and count >= 0 for _, _, count in rows))
            for kind, start, end in truth:
                self.assertIn(kind, ("dormancy", "recovery", "burst"))
                self.assertTrue(0 <= start <= end <= pe.WEEKS - 1)
            if not truth:
                self.assertNotIn(scenario, pe.TRUTH_SCENARIOS)
        for scenario in pe.STABLE:
            self.assertEqual(pe.generate(scenario, 0)[1], [])
        dormancy, recovery = pe.generate("dormancy", 0)[1]
        self.assertTrue(all(count == 0 for week, _, count in pe.generate("dormancy", 0)[0]
                            if dormancy[1] <= week <= dormancy[2]))
        self.assertGreater(pe.generate("dormancy", 0)[0][recovery[1]][2], 0)
        censored = pe.generate("dormancy_censored", 0)[1]
        self.assertEqual((censored[0][0], censored[0][2]), ("dormancy", pe.WEEKS - 1))
        truncated = pe.generate("dormancy_truncated", 0)[1][0]
        self.assertEqual((truncated[1], truncated[2]), (205, 207))
        early = pe.generate("dormancy_early", 0)[1][0]
        self.assertLessEqual(early[1], 6)
        sparse = pe.generate("dormancy_sparse", 0)[1][0]
        self.assertEqual(sparse[0], "dormancy")

    def test_generation_is_reproducible(self):
        self.assertEqual(pe.generate("dormancy_sparse", 7), pe.generate("dormancy_sparse", 7))
        self.assertNotEqual(pe.generate("dormancy_sparse", 7)[0], pe.generate("dormancy_sparse", 8)[0])
        self.assertEqual(pe.generate("stable_dense", 0)[1], [])


class Synthetic(unittest.TestCase):
    def test_small_run_structure(self):
        result = pe.run_synthetic(FROZEN_CONFIG, seeds=2)
        self.assertEqual((result["series_per_scenario"], result["weeks"]), (2, pe.WEEKS))
        self.assertEqual(result["stable"]["workflow_years"], 7 * 2 * pe.YEARS)
        self.assertEqual(result["dormancy_onset"]["truth_intervals"], 4)   # two dense scenarios
        self.assertEqual(result["dormancy_sparse_onset"]["truth_intervals"], 4)  # two sparse
        self.assertEqual(result["burst"]["truth_intervals"], 2)
        for name in pe.SCENARIOS:
            self.assertIn(name, result["scenarios"])
        self.assertEqual(result, pe.run_synthetic(FROZEN_CONFIG, seeds=2))
        for key in ("stable", "dormancy_onset", "dormancy_sparse_onset", "burst", "recovery", "edge", "regime"):
            self.assertIn(key, result)
        self.assertEqual(result["recovery"]["truth_intervals"], 2)
        self.assertGreaterEqual(result["dormancy_sparse_onset"]["delay_weeks"]["median"], 7)
        self.assertEqual(result["scenarios"]["dormancy_truncated"]["recall"], 0.0)


class SupportAndStrata(unittest.TestCase):
    def test_inline_support_matches_the_detector(self):
        rows = rows_of([5, 0, 0, 0, 5, 0, 0, 0, 5, 5, 0, 0, 5], first=3, tail=0)
        for week in (BASE + 3, BASE + 8, BASE + 10):
            for config in (FROZEN_CONFIG, {**FROZEN_CONFIG, "min_history_weeks": 8},
                           {**FROZEN_CONFIG, "min_active_weeks": 5}):
                self.assertEqual(pe._support(rows, week, config),
                                 history_support(rows, week, config))
        self.assertEqual(pe._support(rows, BASE + 2, FROZEN_CONFIG), (0, 0, "insufficient_history"))

    def test_strata_by_baseline_activity(self):
        start, stop = week_number(date(2025, 8, 11)), week_number(date(2026, 3, 30))
        groups = {
            (index, f"w{index}.yml"): rows_of([1] * active + [0] * (58 - active), first=0, tail=0)
            for index, active in enumerate((0, 3, 5, 10, 30))
        }
        labels = pe.strata(groups, start, stop)
        self.assertEqual([labels[0, "w0.yml"], labels[1, "w1.yml"], labels[2, "w2.yml"],
                          labels[3, "w3.yml"], labels[4, "w4.yml"]],
                         ["below4", "below4", "sparse", "moderate", "dense"])


class Dominance(unittest.TestCase):
    def test_rule_needs_a_real_gain(self):
        prior = metric()
        self.assertEqual(pe.dominates(metric(), prior),
                         {"dominates": False, "failures": ["no meaningful improvement"]})
        self.assertTrue(pe.dominates(metric(stable_fa=0.45), prior)["dominates"])
        self.assertFalse(pe.dominates(metric(stable_fa=0.45, dormancy_recall=0.95), prior)["dominates"])
        self.assertFalse(pe.dominates(metric(stable_fa=0.45, sparse_delay=9), prior)["dominates"])
        self.assertTrue(pe.dominates(metric(stable_fa=0.45, stable_max=0.3), prior)["dominates"])
        worse = pe.dominates(metric(stable_fa=0.45, stable_max=0.35), prior)
        self.assertFalse(worse["dominates"])
        self.assertIn("worst-seed false alarms worse", worse["failures"])
        self.assertFalse(pe.dominates(metric(stable_fa=0.45, sparse_recall=0.9), prior)["dominates"])
        self.assertFalse(pe.dominates(metric(stable_fa=0.45, supported=1600), prior)["dominates"])
        self.assertFalse(pe.dominates(metric(stable_fa=0.45, truncated_rate=0.05), prior)["dominates"])
        self.assertFalse(pe.dominates(metric(stable_fa=0.45, dormancy_min=0.8), prior)["dominates"])
        self.assertFalse(pe.dominates(metric(stable_fa=0.45, burst_recall=0.9), prior)["dominates"])
        self.assertTrue(pe.dominates(metric(stable_fa=0.5, dormancy_min=0.95), prior)["dominates"])
        self.assertTrue(pe.dominates(metric(stable_fa=0.45, scenario_delay={name: 4 for name in
                                                                            metric()["scenario_delay"]}), prior)["dominates"])

    def test_no_evaluation_field_is_read(self):
        # The rule only sees metrics built from synthetic data and tuning-start support.
        self.assertNotIn("evaluation", str(pe._metric.__code__.co_consts).lower())


class RealAndRows(unittest.TestCase):
    def test_real_run_on_a_tiny_panel(self):
        groups = {
            (1, "early.yml"): rows_of([7] * 20 + [0] * 39, first=0, tail=None),
            (2, "late.yml"): rows_of([7] * 6 + [0] * 13, first=40, tail=None),
            (3, "heavy.yml"): rows_of([7] * 20 + [30, 40] + [7] * 17 + [0] * 20, first=0, tail=None),
        }
        labels = pe.strata(groups, week_number(date(2025, 8, 11)), week_number(date(2026, 3, 30)))
        result = pe.run_real(groups, labels, FROZEN_CONFIG, pe.WINDOWS)
        self.assertEqual(list(result["support"]), ["tuning", "evaluation"])
        self.assertEqual(result["support"]["tuning"]["week_utc"], "2026-03-30")
        self.assertIn("supported", result["support"]["tuning"])
        self.assertEqual(set(result["_keys"]), {"baseline", "tuning", "evaluation"})
        self.assertTrue(all(isinstance(key, tuple) and len(key) == 4 for key in result["_keys"]["evaluation"]))
        self.assertIn("baseline.dormancy", result["alarms"])
        self.assertTrue(result["silences_started"])
        self.assertEqual(result["low_support"]["all_period"],
                         result["coverage_counts"].get("zero_runs_low_support", 0))
        self.assertEqual(set(result["low_support"]),
                         {"all_period", "started_at_evaluation_start_week",
                          "covering_evaluation_start_week"})

    def test_selection_row_shape(self):
        groups = {(1, "w.yml"): rows_of([7] * 58, first=0, tail=None)}
        labels = pe.strata(groups, week_number(date(2025, 8, 11)), week_number(date(2026, 3, 30)))
        synthetic = pe.run_synthetic(FROZEN_CONFIG, seeds=2)
        real = pe.run_real(groups, labels, FROZEN_CONFIG, pe.WINDOWS)
        row = pe._selection_row("prior", FROZEN_CONFIG, synthetic, real, synthetic, real)
        self.assertIsNone(row["dominates_frozen"])
        self.assertEqual(row["dominance_failures"], [])
        for key in ("stable_false_alarms_per_workflow_year", "dormancy_recall", "dormancy_sparse_recall",
                    "burst_recall", "dormancy_truncated_detection_rate"):
            self.assertIn(key, row["synthetic"])
        for key in ("supported_workflows_at_tuning_start", "alarms", "churn_vs_frozen",
                    "silences_low_support_all_period",
                    "silences_low_support_started_at_evaluation_start_week",
                    "silences_low_support_covering_evaluation_start_week"):
            self.assertIn(key, row["real"])
        candidate = {**FROZEN_CONFIG, "min_count": 10}
        row = pe._selection_row("min_count=10", candidate, synthetic, real, synthetic, real)
        self.assertIsInstance(row["dominates_frozen"], bool)

    def test_metric_and_report_do_not_use_evaluation(self):
        groups = {(1, "w.yml"): rows_of([7] * 58, first=0, tail=None)}
        labels = pe.strata(groups, week_number(date(2025, 8, 11)), week_number(date(2026, 3, 30)))
        synthetic = pe.run_synthetic(FROZEN_CONFIG, seeds=2)
        real = pe.run_real(groups, labels, FROZEN_CONFIG, pe.WINDOWS)
        metric = pe._metric({"stable": synthetic["stable"], "dormancy_onset": synthetic["dormancy_onset"],
                             "dormancy_sparse_onset": synthetic["dormancy_sparse_onset"],
                             "burst": synthetic["burst"], "scenarios": synthetic["scenarios"], "real": real})
        self.assertEqual(set(metric), {"stable_fa", "stable_max", "dormancy_recall", "dormancy_delay",
                                       "dormancy_min", "sparse_recall", "sparse_delay", "sparse_min",
                                       "burst_recall", "burst_delay", "scenario_recall", "scenario_delay",
                                       "truncated_rate", "supported"})
        self.assertNotIn("evaluation", " ".join(metric))
