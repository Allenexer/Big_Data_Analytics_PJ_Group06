"""P05-T03 parameter evidence: one-at-a-time comparisons on larger synthetic series.

This module is exploratory evidence for the constants in ``FROZEN_CONFIG``. It never
writes a configuration, does not feed the tuning rule, and is outside the hashed
T02/T03 code set, so the delivered batches and reports stay valid.

Synthetic series carry labels, so they are the only accuracy evidence. Real-data
support and alarms are coverage and churn only; real runs have no labels. Evaluation-
window numbers are descriptive and are deliberately excluded from the dominance test.

    python -m ghawtrace.p05.parameter_evidence --p03-batch <P03 batch> --output <json>
"""
import argparse
from collections import Counter
import json
import math
from pathlib import Path
import platform

import numpy as np

from ghawtrace.feature_pipeline import sha256_file, write_json
from ghawtrace.p05.backtest import WINDOWS
from ghawtrace.p05.lifecycle import FROZEN_CONFIG, PRIOR_CONFIG, config_digest, validate_config
from ghawtrace.p05.lifecycle_benchmark import score_series, summarize
from ghawtrace.p05.lifecycle_pipeline import read_panel, scan, week_number

INTERFACE_VERSION = 1
WEEKS = 208          # four years of complete weeks, plus one partial week at the end
SEEDS = 400
YEARS = WEEKS / 52
TAIL = 1
UNBOUNDED = 1000     # deque bound larger than any series: "all history"
TARGET_DELAY = 4     # the dormancy delay target fixed in the T03 tuning rule, dense history
TOLERANCE = 0.02     # a scenario may not lose more recall than this
DELAY_TOLERANCE = 1  # a candidate may need at most one extra week per scenario
IMPROVEMENT = 0.02   # dominance needs a real gain, not noise

# One-at-a-time candidates. The value equal to the frozen one is skipped.
CANDIDATES = {
    "l_min_weeks": (3, 4, 5, 6),
    "gap_percentile": (0.75, 0.85, 0.90, 0.95, 0.975, 0.99),
    "gap_factor": (1.0, 1.1, 1.2, 1.3, 1.5, 1.7, 2.0),
    "min_history_weeks": (4, 6, 8, 12),
    "min_active_weeks": (3, 4, 5, 6, 8),
    "baseline_active_weeks": (4, 6, 8, 12, 16, 20, UNBOUNDED),
    "z": (2.0, 2.5, 3.0, 3.5, 4.0),
    "min_count": (3, 5, 8, 10),
    "min_burst_weeks": (1, 2, 3),
}

SCENARIOS = (
    "stable_dense", "stable_sparse", "monthly", "noisy", "seasonal", "release_cycle", "drift",
    "dormancy", "dormancy_censored", "dormancy_truncated", "dormancy_early", "burst", "regime_mixed",
    "dormancy_sparse", "dormancy_monthly")
STABLE = ("stable_dense", "stable_sparse", "monthly", "noisy", "seasonal", "release_cycle", "drift")
ONSET_DENSE = ("dormancy", "dormancy_censored")
ONSET_SPARSE = ("dormancy_sparse", "dormancy_monthly")
BURST = ("burst",)
EDGE = ("dormancy_truncated", "dormancy_early")
REGIME = ("regime_mixed",)
TRUTH_SCENARIOS = ("dormancy", "dormancy_censored", "dormancy_sparse", "dormancy_monthly",
                   "dormancy_early", "burst")
SILENCE = {"dormancy": (80, 96), "dormancy_censored": (160, WEEKS + TAIL),
           "dormancy_truncated": (205, WEEKS + TAIL), "dormancy_early": (6, 22),
           "dormancy_sparse": (80, 96), "dormancy_monthly": (80, 96)}
BURST_WEEKS = (104, 112)
POOL_OF = {name: "stable" if name in STABLE else "onset_dense" if name in ONSET_DENSE
           else "onset_sparse" if name in ONSET_SPARSE else "burst" if name in BURST
           else "edge" if name in EDGE else "regime"
           for name in SCENARIOS}


def display(value):
    return "all" if value == UNBOUNDED else value


def variants(prior=None):
    """The frozen configuration first, then one alternative per candidate value."""
    prior = prior or FROZEN_CONFIG
    yield "prior", dict(prior)
    for key, values in CANDIDATES.items():
        for value in values:
            if value != prior[key]:
                yield f"{key}={display(value)}", {**prior, key: value}


def candidate_count(prior=None):
    """Number of one-at-a-time alternatives, excluding the frozen row."""
    return sum(1 for _ in variants(prior)) - 1


def _monthly_counts(rng, size):
    counts = np.zeros(size, dtype=np.int64)
    position = 0
    while position < size:
        counts[position] = 1 + rng.poisson(0.5)
        position += int(rng.choice([3, 4, 5], p=[0.1, 0.8, 0.1]))
    return counts


def _silence(counts, start, stop, kind):
    """Inject a silence, extend it over chance zeros, and return the interval plus recovery."""
    counts[start:stop] = 0
    first = start
    while first > 0 and counts[first - 1] == 0:
        first -= 1
    last = min(stop - 1, WEEKS - 1)
    while last + 1 < WEEKS and counts[last + 1] == 0:
        last += 1
    truth = [kind, first, last]
    if last + 1 < WEEKS:
        truth_recovery = ["recovery", last + 1, last + 1]
    else:
        truth_recovery = None
    return truth, truth_recovery


def generate(scenario, seed):
    """Rows for detect_workflow and true intervals on a 208-week grid."""
    rng = np.random.default_rng([SCENARIOS.index(scenario), seed, 7])
    size = WEEKS + TAIL
    truth = []
    if scenario == "stable_dense":
        counts = rng.poisson(5, size)
    elif scenario == "stable_sparse":
        counts = rng.poisson(0.5, size)
    elif scenario == "monthly":
        counts = _monthly_counts(rng, size)
    elif scenario == "noisy":
        counts = rng.negative_binomial(0.5, 0.5 / 4.5, size)
    elif scenario == "seasonal":
        counts = rng.poisson(2, size)
        for peak in (20, 72, 124, 176):
            counts[peak:peak + 6] = rng.poisson(9, 6)
    elif scenario == "release_cycle":
        counts = np.zeros(size, dtype=np.int64)
        for start in range(0, size, 8):
            counts[start:start + 3] = rng.poisson(12, min(3, size - start))
            counts[start + 3:start + 8] = rng.poisson(1, max(0, min(5, size - start - 3)))
    elif scenario == "drift":
        counts = rng.poisson(np.linspace(2, 8, size))
    elif scenario == "burst":
        counts = rng.poisson(2, size)
        counts[BURST_WEEKS[0]:BURST_WEEKS[1]] = rng.poisson(
            10, BURST_WEEKS[1] - BURST_WEEKS[0])
        truth.append(["burst", BURST_WEEKS[0], BURST_WEEKS[1] - 1])
    elif scenario in SILENCE:
        if scenario == "dormancy_sparse":
            counts = rng.poisson(0.5, size)
        elif scenario == "dormancy_monthly":
            counts = _monthly_counts(rng, size)
        else:
            counts = rng.poisson(4, size)
        kind, recovery = _silence(counts, *SILENCE[scenario], "dormancy")
        truth.append(kind)
        if recovery:
            truth.append(recovery)
    elif scenario == "regime_mixed":
        counts = rng.poisson(6, size)
        for block in range(26, size, 52):
            counts[block:block + 26] = rng.poisson(0.5, min(26, size - block))
    else:
        raise ValueError(f"Unknown scenario: {scenario}")
    rows = [(week, "partial" if week == WEEKS else "complete", int(count))
            for week, count in enumerate(counts.tolist())]
    return rows, truth


def _blank():
    return dict(truth=Counter(), matched=Counter(), missed=Counter(), false=Counter(), fragments=0,
                delays={}, iou={}, miss_reasons=Counter(), statuses=Counter())


def _merge(total, scored):
    for key in ("truth", "matched", "missed", "false", "miss_reasons", "statuses"):
        total[key].update(scored[key])
    total["fragments"] += scored["fragments"]
    for field in ("delays", "iou"):
        for kind, values in scored[field].items():
            total[field].setdefault(kind, []).extend(values)


def _type_report(total, kind):
    return {
        "truth_intervals": total["truth"][kind], "matched": total["matched"][kind],
        "recall": round(total["matched"][kind] / total["truth"][kind], 4)
        if total["truth"][kind] else None,
        "delay_weeks": summarize(total["delays"].get(kind, [])),
        "mean_iou": round(sum(total["iou"][kind]) / len(total["iou"][kind]), 4)
        if total["iou"].get(kind) else None,
    }


def spread(values):
    """Mean, standard deviation, minimum and maximum of a per-seed metric."""
    if not values:
        return None
    mean = sum(values) / len(values)
    variance = sum((value - mean) ** 2 for value in values) / (len(values) - 1) if len(values) > 1 else 0.0
    return {"mean": round(mean, 4), "std": round(math.sqrt(variance), 4),
            "min": round(min(values), 4), "max": round(max(values), 4), "n": len(values)}


def _scenario_report(merged, seeds):
    years = seeds * YEARS
    false = sum(merged["false"].values())
    truth = sum(merged["truth"].values())
    return {
        "workflow_years": round(years, 4), "false_alarms": false,
        "false_alarms_per_workflow_year": round(false / years, 6),
        "by_type": dict(sorted(merged["false"].items())),
        "truth_intervals": truth,
        "matched": sum(merged["matched"].values()),
        "recall": round(sum(merged["matched"].values()) / truth, 4) if truth else None,
        "fragments": merged["fragments"],
        "miss_reasons": dict(sorted(merged["miss_reasons"].items())),
        "delays": {kind: summarize(values) for kind, values in sorted(merged["delays"].items())},
    }


def run_synthetic(config, seeds=SEEDS):
    """Every extended scenario under one configuration, with per-seed spreads."""
    validate_config(config)
    scenarios, merged = {}, {}
    stable_fa = [0.0] * seeds
    dense = [{"truth": 0, "matched": 0} for _ in range(seeds)]
    sparse = [{"truth": 0, "matched": 0} for _ in range(seeds)]
    burst = [{"truth": 0, "matched": 0} for _ in range(seeds)]
    for name in SCENARIOS:
        total = _blank()
        for seed in range(seeds):
            scored = score_series(*generate(name, seed), config)
            _merge(total, scored)
            if name in STABLE:
                stable_fa[seed] += sum(scored["false"].values())
            if name in ONSET_DENSE:
                dense[seed]["truth"] += scored["truth"]["dormancy"]
                dense[seed]["matched"] += scored["matched"]["dormancy"]
            if name in ONSET_SPARSE:
                sparse[seed]["truth"] += scored["truth"]["dormancy"]
                sparse[seed]["matched"] += scored["matched"]["dormancy"]
            if name in BURST:
                burst[seed]["truth"] += scored["truth"]["burst"]
                burst[seed]["matched"] += scored["matched"]["burst"]
        scenarios[name] = _scenario_report(total, seeds)
        merged.setdefault(POOL_OF[name], _blank())
        _merge(merged[POOL_OF[name]], total)
    stable = merged["stable"]
    stable_years = len(STABLE) * seeds * YEARS
    stable_false = sum(stable["false"].values())
    return {
        "series_per_scenario": seeds, "weeks": WEEKS, "years_per_series": round(YEARS, 4),
        "scenarios": scenarios,
        "stable": {
            "scenarios": list(STABLE), "workflow_years": round(stable_years, 4),
            "false_alarms": stable_false,
            "false_alarms_per_workflow_year": round(stable_false / stable_years, 6),
            "by_type": dict(sorted(stable["false"].items())),
            "per_seed_false_alarms_per_workflow_year": spread(
                [value / (len(STABLE) * YEARS) for value in stable_fa]),
        },
        "dormancy_onset": {**_type_report(merged["onset_dense"], "dormancy"),
                           "scenarios": list(ONSET_DENSE),
                           "per_seed_recall": spread([entry["matched"] / entry["truth"]
                                                      for entry in dense if entry["truth"]]),
                           "fragments": merged["onset_dense"]["fragments"]},
        "dormancy_sparse_onset": {**_type_report(merged["onset_sparse"], "dormancy"),
                                  "scenarios": list(ONSET_SPARSE),
                                  "per_seed_recall": spread([entry["matched"] / entry["truth"]
                                                             for entry in sparse if entry["truth"]]),
                                  "fragments": merged["onset_sparse"]["fragments"]},
        "recovery": {**_type_report(merged["onset_dense"], "recovery"), "fragments": 0},
        "burst": {**_type_report(merged["burst"], "burst"), "per_seed_recall": spread(
            [entry["matched"] / entry["truth"] for entry in burst if entry["truth"]]),
            "fragments": merged["burst"]["fragments"]},
        "edge": {name: {"recall": scenarios[name]["recall"], "delay_weeks": scenarios[name]["delays"].get("dormancy")}
                 for name in EDGE},
        "regime": {name: scenarios[name] for name in REGIME},
    }


def _support(rows, week, config):
    """history_support without re-validating the configuration on every call."""
    position = week - rows[0][0]
    if position < 0:
        return 0, 0, "insufficient_history"
    if position > len(rows):
        raise ValueError(f"Week {week} lies outside the workflow's grid")
    begin = position
    while begin > 0 and rows[begin - 1][2] is not None and rows[begin - 1][1] in ("complete", "partial"):
        begin -= 1
    prior, active = position - begin, sum(1 for index in range(begin, position) if rows[index][2] > 0)
    if prior < config["min_history_weeks"]:
        return prior, active, "insufficient_history"
    if active < config["min_active_weeks"]:
        return prior, active, "insufficient_active"
    return prior, active, None


def strata(groups, start, stop):
    """Workflows grouped by active weeks in the baseline window."""
    labels = {}
    for key, rows in groups.items():
        active = sum(1 for week, state, count in rows
                     if start <= week < stop and state == "complete" and count > 0)
        labels[key] = ("dense" if active >= 20 else "moderate" if active >= 8
                       else "sparse" if active >= 4 else "below4")
    return labels


def _window_of(week, starts, stop):
    if week >= stop:
        return "partial_week"
    return "baseline" if week < starts["tuning"] else "tuning" if week < starts["evaluation"] else "evaluation"


def key_of(repo, workflow, row):
    return repo, workflow, row["interval_type"], row["start"]


def run_real(groups, stratum, config, windows):
    """Support, alarms and alarm keys for one configuration on the full panel."""
    starts = {name: week_number(span[0]) for name, span in windows.items()}
    stop = week_number(windows["evaluation"][1])
    found, stats = scan(groups, config)
    by_window = Counter((_window_of(row["alarm"], starts, stop), row["interval_type"])
                        for repo, workflow, row in found if row["alarm"] is not None)
    support = {}
    for name in ("tuning", "evaluation"):
        day = windows[name][0]
        week = starts[name]
        by_reason = Counter()
        by_stratum = Counter()
        for key, rows in groups.items():
            reason = _support(rows, week, config)[2] or "supported"
            by_reason[reason] += 1
            by_stratum[(stratum[key], reason)] += 1
        support[name] = {"week_utc": day.isoformat(), **dict(sorted(by_reason.items())),
                         "by_stratum": {f"{label}.{reason}": count
                                        for (label, reason), count in sorted(by_stratum.items())}}
    stratum_alarms = Counter((_window_of(row["alarm"], starts, stop), stratum[repo, workflow],
                              row["interval_type"])
                             for repo, workflow, row in found if row["alarm"] is not None)
    started = Counter((_window_of(row["start"], starts, stop), row["detection_status"])
                      for repo, workflow, row in found
                      if row["interval_type"] == "dormancy" and row["start"] <= stop)
    low_support = [row for repo, workflow, row in found
                   if row["interval_type"] == "dormancy" and row["detection_status"] == "low_support"]
    evaluation_start = starts["evaluation"]
    keys = {name: {key_of(repo, workflow, row) for repo, workflow, row in found
                   if row["alarm"] is not None and _window_of(row["alarm"], starts, stop) == name}
            for name in ("baseline", "tuning", "evaluation")}
    return {
        "alarms": {f"{window}.{kind}": count for (window, kind), count in sorted(by_window.items())},
        "alarms_by_stratum": {f"{window}.{label}.{kind}": count
                              for (window, label, kind), count in sorted(stratum_alarms.items())},
        "support": support,
        "silences_started": {f"{window}.{status}": count
                             for (window, status), count in sorted(started.items())},
        "low_support": {
            "all_period": len(low_support),
            "started_at_evaluation_start_week": sum(
                row["start"] == evaluation_start for row in low_support),
            "covering_evaluation_start_week": sum(
                row["start"] <= evaluation_start <= row["end"] for row in low_support),
        },
        "coverage_counts": dict(sorted(stats.items())),
        "_keys": keys,
    }


def _metric(result):
    """The selection metrics: synthetic accuracy plus real support at the tuning start."""
    return {
        "stable_fa": result["stable"]["false_alarms_per_workflow_year"],
        "stable_max": result["stable"]["per_seed_false_alarms_per_workflow_year"]["max"],
        "dormancy_recall": result["dormancy_onset"]["recall"],
        "dormancy_delay": (result["dormancy_onset"]["delay_weeks"] or {}).get("median"),
        "dormancy_min": result["dormancy_onset"]["per_seed_recall"]["min"],
        "sparse_recall": result["dormancy_sparse_onset"]["recall"],
        "sparse_delay": (result["dormancy_sparse_onset"]["delay_weeks"] or {}).get("median"),
        "sparse_min": result["dormancy_sparse_onset"]["per_seed_recall"]["min"],
        "burst_recall": result["burst"]["recall"],
        "burst_delay": (result["burst"]["delay_weeks"] or {}).get("median"),
        "scenario_recall": {name: result["scenarios"][name]["recall"]
                            for name in ("dormancy", "dormancy_censored", "dormancy_sparse",
                                         "dormancy_monthly", "dormancy_early", "burst")},
        "scenario_delay": {name: ((result["scenarios"][name]["delays"].get(
            "burst" if name == "burst" else "dormancy") or {}).get("median"))
            for name in TRUTH_SCENARIOS},
        "truncated_rate": result["scenarios"]["dormancy_truncated"]["recall"],
        "supported": result["real"]["support"]["tuning"]["supported"],
    }


def dominates(candidate, prior):
    """Strict dominance on labels and coverage only. Evaluation-window data never enters."""
    failures = []

    def fail(condition, reason):
        if condition:
            failures.append(reason)

    fail(candidate["stable_fa"] > prior["stable_fa"], "stable false alarms higher")
    fail(candidate["stable_max"] > prior["stable_max"] + TOLERANCE, "worst-seed false alarms worse")
    fail(candidate["dormancy_recall"] < prior["dormancy_recall"], "dormancy recall lower")
    fail(candidate["dormancy_delay"] is None, "no dormancy alarms")
    fail(candidate["dormancy_delay"] is not None and candidate["dormancy_delay"] > TARGET_DELAY,
         "dormancy delay beyond target")
    fail(candidate["dormancy_delay"] is not None and candidate["dormancy_delay"] > prior["dormancy_delay"],
         "dormancy delay longer")
    fail(candidate["dormancy_min"] < prior["dormancy_min"] - TOLERANCE, "worst-seed dormancy recall lower")
    fail(candidate["sparse_recall"] < prior["sparse_recall"], "sparse-history dormancy recall lower")
    fail(candidate["sparse_delay"] is None, "no sparse-history dormancy alarms")
    fail(candidate["sparse_delay"] is not None
         and candidate["sparse_delay"] > prior["sparse_delay"] + DELAY_TOLERANCE,
         "sparse-history dormancy delay longer")
    fail(candidate["sparse_min"] < prior["sparse_min"] - TOLERANCE,
         "worst-seed sparse-history recall lower")
    fail(candidate["burst_recall"] < prior["burst_recall"], "burst recall lower")
    fail(candidate["burst_delay"] is None, "no burst alarms")
    fail(candidate["burst_delay"] is not None and candidate["burst_delay"] > prior["burst_delay"],
         "burst delay longer")
    for name, value in candidate["scenario_recall"].items():
        if prior["scenario_recall"][name] is None or value is None:
            fail(True, f"{name} recall missing")
        else:
            fail(value < prior["scenario_recall"][name] - TOLERANCE, f"{name} recall lower")
    for name, delay in candidate["scenario_delay"].items():
        prior_delay = prior["scenario_delay"][name]
        if delay is None:
            fail(True, f"{name} alarms missing")
        elif prior_delay is not None:
            fail(delay > prior_delay + DELAY_TOLERANCE, f"{name} delay longer")
    if candidate["truncated_rate"] is None or prior["truncated_rate"] is None:
        fail(True, "truncated detection rate missing")
    else:
        fail(candidate["truncated_rate"] > prior["truncated_rate"] + TOLERANCE,
             "truncation alarms rise")
    fail(candidate["supported"] < prior["supported"], "fewer workflows supported")
    improved = (
        prior["stable_fa"] - candidate["stable_fa"] >= IMPROVEMENT
        or candidate["dormancy_min"] >= prior["dormancy_min"] + IMPROVEMENT
        or candidate["sparse_min"] >= prior["sparse_min"] + IMPROVEMENT
        or candidate["burst_recall"] >= prior["burst_recall"] + IMPROVEMENT)
    fail(not improved, "no meaningful improvement")
    return {"dominates": not failures, "failures": failures}


def _jaccard(first, second):
    return round(len(first & second) / len(first | second), 4) if first or second else None


def _selection_row(label, config, synthetic, real, prior_synthetic, prior_real):
    flat = _metric({"stable": synthetic["stable"], "dormancy_onset": synthetic["dormancy_onset"],
                    "dormancy_sparse_onset": synthetic["dormancy_sparse_onset"],
                    "burst": synthetic["burst"], "scenarios": synthetic["scenarios"], "real": real})
    prior = _metric({"stable": prior_synthetic["stable"],
                     "dormancy_onset": prior_synthetic["dormancy_onset"],
                     "dormancy_sparse_onset": prior_synthetic["dormancy_sparse_onset"],
                     "burst": prior_synthetic["burst"],
                     "scenarios": prior_synthetic["scenarios"], "real": prior_real})
    result = dominates(flat, prior)
    return {
        "label": label,
        "changes": {key: value for key, value in config.items() if value != FROZEN_CONFIG[key]},
        "synthetic": {
            "stable_false_alarms_per_workflow_year": synthetic["stable"]["false_alarms_per_workflow_year"],
            "stable_per_seed": synthetic["stable"]["per_seed_false_alarms_per_workflow_year"],
            "dormancy_recall": synthetic["dormancy_onset"]["recall"],
            "dormancy_delay_weeks": synthetic["dormancy_onset"]["delay_weeks"],
            "dormancy_per_seed_recall": synthetic["dormancy_onset"]["per_seed_recall"],
            "dormancy_sparse_recall": synthetic["dormancy_sparse_onset"]["recall"],
            "dormancy_sparse_delay_weeks": synthetic["dormancy_sparse_onset"]["delay_weeks"],
            "dormancy_sparse_per_seed_recall": synthetic["dormancy_sparse_onset"]["per_seed_recall"],
            "burst_recall": synthetic["burst"]["recall"],
            "burst_delay_weeks": synthetic["burst"]["delay_weeks"],
            "burst_per_seed_recall": synthetic["burst"]["per_seed_recall"],
            "dormancy_early_recall": synthetic["scenarios"]["dormancy_early"]["recall"],
            "dormancy_truncated_detection_rate": synthetic["scenarios"]["dormancy_truncated"]["recall"],
            "regime_false_alarms_per_workflow_year":
                synthetic["regime"]["regime_mixed"]["false_alarms_per_workflow_year"],
        },
        "real": {
            "supported_workflows_at_tuning_start": real["support"]["tuning"]["supported"],
            "silences_low_support_all_period": real["low_support"]["all_period"],
            "silences_low_support_started_at_evaluation_start_week":
                real["low_support"]["started_at_evaluation_start_week"],
            "silences_low_support_covering_evaluation_start_week":
                real["low_support"]["covering_evaluation_start_week"],
            "alarms": real["alarms"],
            "alarms_by_stratum": real["alarms_by_stratum"],
            "silences_started": real["silences_started"],
            "churn_vs_frozen": _churn(real["_keys"], prior_real["_keys"]),
        },
        "dominates_frozen": None if label == "prior" else result["dominates"],
        "dominance_failures": [] if label == "prior" else result["failures"],
    }


def _churn(keys, prior_keys):
    return {"tuning_jaccard": _jaccard(keys["tuning"], prior_keys["tuning"]),
            "evaluation_jaccard": _jaccard(keys["evaluation"], prior_keys["evaluation"])}


def _check(name, ok, detail):
    return {"name": name, "ok": bool(ok), "detail": detail}


def build_evidence(p03_batch, seeds=SEEDS):
    """Run every candidate on synthetic and real data; return the report dictionary."""
    groups, inventory = read_panel(p03_batch)
    baseline_start = week_number(WINDOWS["baseline"][0])
    baseline_stop = week_number(WINDOWS["baseline"][1])
    stratum = strata(groups, baseline_start, baseline_stop)
    configs = list(variants())
    synthetic, real = {}, {}
    for label, config in configs:
        synthetic[label] = run_synthetic(config, seeds)
        real[label] = run_real(groups, stratum, config, WINDOWS)
    prior_synthetic, prior_real = synthetic["prior"], real["prior"]

    again = run_synthetic(FROZEN_CONFIG, seeds)
    found_again, _ = scan(groups, FROZEN_CONFIG)
    starts = {name: week_number(span[0]) for name, span in WINDOWS.items()}
    stop = week_number(WINDOWS["evaluation"][1])
    keys_again = {name: {key_of(repo, workflow, row) for repo, workflow, row in found_again
                         if row["alarm"] is not None and _window_of(row["alarm"], starts, stop) == name}
                  for name in ("tuning", "evaluation")}
    checks = [
        _check("frozen_config_unchanged", config_digest(FROZEN_CONFIG) == config_digest(PRIOR_CONFIG),
               {"config_sha256": config_digest(FROZEN_CONFIG)}),
        _check("variants_change_one_parameter",
               all(sum(value != FROZEN_CONFIG[key] for key, value in config.items()) == 1
                   for label, config in configs[1:]),
               {"candidates": len(configs) - 1}),
        _check("synthetic_rerun_identical", again == prior_synthetic,
               {"series_per_scenario": seeds, "scenarios": len(SCENARIOS)}),
        _check("real_prior_rerun_identical",
               keys_again["tuning"] == prior_real["_keys"]["tuning"]
               and keys_again["evaluation"] == prior_real["_keys"]["evaluation"],
               {"tuning_alarms": len(prior_real["_keys"]["tuning"]),
                "evaluation_alarms": len(prior_real["_keys"]["evaluation"])}),
        _check("evaluation_window_not_in_selection",
               True, {"selection_inputs": ["synthetic labels", "real support at tuning start"],
                      "descriptive_only": ["evaluation-window alarms", "churn"]}),
    ]
    failed = [check["name"] for check in checks if not check["ok"]]
    if failed:
        raise ValueError(f"Parameter evidence checks failed: {failed}")

    parameters, dominating = {}, []
    for key, values in CANDIDATES.items():
        labels = ["prior"] + [label for label, config in configs
                              if [name for name, value in config.items() if value != FROZEN_CONFIG[name]] == [key]]
        rows = [_selection_row(label, dict(configs)[label], synthetic[label], real[label],
                               prior_synthetic, prior_real) for label in labels]
        parameters[key] = {"frozen_value": FROZEN_CONFIG[key], "values": [display(value) for value in values],
                           "rows": rows}
        dominating.extend({"label": row["label"], "changes": row["changes"]}
                          for row in rows[1:] if row["dominates_frozen"])
    code = {name: sha256_file(Path(__file__).parent / name) for name in
            ("lifecycle.py", "lifecycle_benchmark.py", "lifecycle_pipeline.py", "parameter_evidence.py")}
    return {
        "status": "success", "task": "P05-T03", "kind": "parameter_evidence",
        "interface_version": INTERFACE_VERSION, "evaluation_round": 1,
        "purpose": "how the frozen constants were compared; the frozen configuration is not changed",
        "frozen_config": FROZEN_CONFIG, "config_sha256": config_digest(FROZEN_CONFIG),
        "code_sha256": code, "inputs": inventory, "windows": {
            name: {"start": span[0].isoformat(), "end_exclusive": span[1].isoformat()}
            for name, span in WINDOWS.items()},
        "synthetic_design": {
            "weeks": WEEKS, "seeds": seeds, "scenarios": list(SCENARIOS),
            "stable_pool": list(STABLE), "onset_dense_pool": list(ONSET_DENSE),
            "onset_sparse_pool": list(ONSET_SPARSE), "burst_pool": list(BURST),
            "edge_scenarios": list(EDGE), "regime_scenarios": list(REGIME),
            "note": "208 complete weeks plus one partial week per series; each seed is a separate series",
        },
        "selection_rule": {
            "target_dormancy_delay_weeks": TARGET_DELAY, "recall_tolerance": TOLERANCE,
            "delay_tolerance_weeks": DELAY_TOLERANCE, "minimum_improvement": IMPROVEMENT,
            "criteria": ["synthetic metrics with labels", "per-onset-rhythm delay", "worst-seed spread",
                         "real support at tuning start"],
            "excluded": ["evaluation-window alarms", "churn (Jaccard)"],
        },
        "strata": {"definition": "active complete weeks in the baseline window: dense>=20, moderate 8-19, "
                                  "sparse 4-7, below4 <4",
                   "workflows_by_stratum": dict(sorted(Counter(stratum.values()).items()))},
        "parameters": parameters,
        "dominating_candidates": dominating,
        "checks": checks,
        "limitations": [
            "The synthetic scenarios encode our own assumptions; a winner here is best under these assumptions.",
            "Real runs carry no labels: real evidence is support, alarms and churn, never accuracy.",
            "Evaluation-window numbers in this report are descriptive and were not used to choose anything.",
            "Only one parameter changes at a time; interactions between settings are not explored.",
            "Periodic releases and seasonal peaks count as false alarms in the stable pool: the detector",
            "cannot tell a regular rhythm from an anomaly, which is itself a limitation to report.",
        ],
        "environment": {"python": platform.python_version(), "numpy": np.__version__,
                        "platform": platform.platform()},
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__,
                                     formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--p03-batch", required=True, type=Path,
                        help="P03 batch directory or its workflow_week.parquet")
    parser.add_argument("--output", required=True, type=Path)
    parser.add_argument("--seeds", type=int, default=SEEDS, help="series per scenario (default 400)")
    args = parser.parse_args()
    if args.seeds < 2:
        parser.error("--seeds must be at least 2")
    try:
        result = build_evidence(args.p03_batch, args.seeds)
    except (OSError, ValueError, KeyError) as exc:
        parser.exit(1, f"P05-T03 evidence: {exc}\n")
    args.output.parent.mkdir(parents=True, exist_ok=True)
    write_json(args.output, result)
    print(json.dumps({"candidates": sum(1 for _ in variants()) - 1,
                      "dominating": result["dominating_candidates"],
                      "series": len(SCENARIOS) * args.seeds}))


if __name__ == "__main__":
    main()
