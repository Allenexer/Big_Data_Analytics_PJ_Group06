"""Synthetic weekly series with known change points, for calibrating the P05-T02 detector.

Real runs carry no labels, so detection delay and false alarms are measured here first.
Each series has 104 complete weeks and ends with one partial week, like the real grid.
Scenario ``i`` drawn with seed ``s`` uses ``numpy.random.default_rng([i, s])``.
"""
from collections import Counter

import numpy as np

from .lifecycle import detect_workflow, nearest_rank, validate_config

WEEKS = 104
SEEDS = 100
YEARS_PER_SERIES = WEEKS / 52

SCENARIOS = (
    "stable_dense",         # Poisson(5) throughout
    "stable_sparse",        # Poisson(0.5) throughout: intermittent, no change
    "monthly",              # one active week every 3-5 weeks, no change
    "noisy",                # negative binomial, mean 4 and variance 36: overdispersed, no change
    "dormancy",             # Poisson(4), 16 silent weeks, Poisson(4)
    "dormancy_censored",    # Poisson(4), silent to the end
    "dormancy_truncated",   # Poisson(4), silent for the last 3 weeks only
    "dormancy_early",       # silent from week 4, before enough history exists
    "burst",                # Poisson(2), 8 weeks of Poisson(10), Poisson(2)
)
STABLE_SCENARIOS = ("stable_dense", "stable_sparse", "monthly", "noisy")
ONSET_SCENARIOS = ("dormancy", "dormancy_censored")  # silence after a long stable history
assert len(set(SCENARIOS)) == 9

# Injected silences in complete weeks, as (first_week, week_after_last). A silence that
# reaches WEEKS continues through the partial week and is censored by the end of the data.
SILENCE = {"dormancy": (40, 56), "dormancy_censored": (80, WEEKS + 1),
           "dormancy_truncated": (101, WEEKS + 1), "dormancy_early": (4, 20)}
BURST_WEEKS = (52, 60)  # injected Poisson(10) weeks in the burst scenario

GRID = {
    "l_min_weeks": (3, 5, 6),
    "gap_factor": (1.0, 1.25, 2.0),
    "z": (2.5, 3.5, 4.0),
    "min_count": (3, 8),
    "min_history_weeks": (6, 8, 12),
}
TARGETS = {"false_alarms_per_workflow_year": 0.1, "dormancy_median_delay_weeks": 4}


def generate(scenario, seed):
    """Return ``rows`` for detect_workflow and the list of true intervals.

    A silence that chance extends with its own zero weeks is reported at its observed
    bounds, and the recovery is the first active week after it.
    """
    rng = np.random.default_rng([SCENARIOS.index(scenario), seed])
    size = WEEKS + 1
    truth = []
    if scenario == "stable_dense":
        counts = rng.poisson(5, size)
    elif scenario == "stable_sparse":
        counts = rng.poisson(0.5, size)
    elif scenario == "monthly":
        counts = np.zeros(size, dtype=np.int64)
        position = 0
        while position < size:
            counts[position] = 1 + rng.poisson(0.5)
            position += int(rng.choice([3, 4, 5], p=[0.1, 0.8, 0.1]))
    elif scenario == "noisy":
        counts = rng.negative_binomial(0.5, 0.5 / 4.5, size)
    elif scenario == "burst":
        counts = rng.poisson(2, size)
        counts[BURST_WEEKS[0]:BURST_WEEKS[1]] = rng.poisson(10, BURST_WEEKS[1] - BURST_WEEKS[0])
        truth.append(["burst", BURST_WEEKS[0], BURST_WEEKS[1] - 1])
    elif scenario in SILENCE:
        counts = rng.poisson(4, size)
        counts[SILENCE[scenario][0]:SILENCE[scenario][1]] = 0
        start = SILENCE[scenario][0]
        while start > 0 and counts[start - 1] == 0:
            start -= 1
        last = min(SILENCE[scenario][1] - 1, WEEKS - 1)
        while last + 1 < WEEKS and counts[last + 1] == 0:
            last += 1
        truth.append(["dormancy", start, last])
        if last + 1 < WEEKS:
            truth.append(["recovery", last + 1, last + 1])
    else:
        raise ValueError(f"Unknown scenario: {scenario}")
    rows = [(week, "partial" if week == WEEKS else "complete", int(count))
            for week, count in enumerate(counts.tolist())]
    return rows, truth


def _blank():
    return dict(truth=Counter(), matched=Counter(), missed=Counter(), false=Counter(), fragments=0, delays={},
                iou={}, miss_reasons=Counter(), statuses=Counter())


def score_series(rows, truth, config):
    """Match detected intervals to true ones.

    A true interval is matched when a detected interval of the same type overlaps it.
    Delay is the first alarm raised for it, in weeks after its true start. Extra
    detected intervals that overlap a matched truth are fragments, not false alarms.
    A recovery is a consequence of its dormancy and is never counted as an alarm.
    """
    found = detect_workflow(rows, config)
    detected = [row for row in found if row["detection_status"] == "detected"]
    result = _blank()
    taken = set()
    for kind, _, _ in truth:
        result["truth"][kind] += 1
    for t, (kind, start, end) in enumerate(truth):
        overlapping = [(d, row) for d, row in enumerate(detected)
                       if row["interval_type"] == kind and row["start"] <= end and row["end"] >= start]
        if not overlapping:
            result["missed"][kind] += 1
            candidates = [row for row in found if row["interval_type"] == kind
                          and row["start"] <= end and row["end"] >= start]
            for status in ("low_support", "below_threshold", "spike"):
                if any(row["detection_status"] == status for row in candidates):
                    result["miss_reasons"][status] += 1
                    break
            else:
                result["miss_reasons"]["undetected"] += 1
            continue
        overlap = lambda row: min(end, row["end"]) - max(start, row["start"]) + 1  # noqa: E731
        best = max(overlapping, key=lambda item: (overlap(item[1]), -item[0]))[1]
        result["matched"][kind] += 1
        result["delays"].setdefault(kind, []).append(
            min(row["alarm"] for _, row in overlapping) - start)
        result["iou"].setdefault(kind, []).append(overlap(best) / (max(end, best["end"]) - min(start, best["start"]) + 1))
        result["fragments"] += len(overlapping) - 1
        taken.update(d for d, _ in overlapping)
    for d, row in enumerate(detected):
        if d not in taken and row["interval_type"] != "recovery":
            result["false"][row["interval_type"]] += 1
    result["statuses"] = Counter((row["interval_type"], row["detection_status"]) for row in found)
    return result


def _merge(total, scored):
    for key in ("truth", "matched", "missed", "false", "miss_reasons", "statuses"):
        total[key].update(scored[key])
    total["fragments"] += scored["fragments"]
    for field in ("delays", "iou"):
        for kind, values in scored[field].items():
            total[field].setdefault(kind, []).extend(values)


def summarize(values):
    """Median, mean, 90th percentile and maximum of a list of week counts."""
    if not values:
        return None
    return {"n": len(values), "median": nearest_rank(values, 0.5),
            "mean": round(sum(values) / len(values), 4), "p90": nearest_rank(values, 0.9),
            "max": max(values)}


def _rate(matched, truth):
    return round(matched / truth, 4) if truth else None


def _type_report(total, kind):
    return {"truth_intervals": total["truth"][kind], "matched": total["matched"][kind],
            "recall": _rate(total["matched"][kind], total["truth"][kind]),
            "delay_weeks": summarize(total["delays"].get(kind, [])),
            "mean_iou": round(sum(total["iou"][kind]) / len(total["iou"][kind]), 4)
            if total["iou"].get(kind) else None}


def benchmark(config, seeds=SEEDS):
    """Run every scenario and pool the stable and the onset scenarios."""
    validate_config(config)
    scenarios = {}
    pools = {name: _blank() for name in ("stable", "onset", "burst")}
    for name in SCENARIOS:
        merged = _blank()
        for seed in range(seeds):
            scored = score_series(*generate(name, seed), config)
            _merge(merged, scored)
            if name in STABLE_SCENARIOS or name in ONSET_SCENARIOS or name == "burst":
                _merge(pools["stable" if name in STABLE_SCENARIOS
                              else "onset" if name in ONSET_SCENARIOS else "burst"], scored)
        false = sum(merged["false"].values())
        scenarios[name] = {
            "truth_intervals": sum(merged["truth"].values()), "matched": sum(merged["matched"].values()),
            "false_alarms": false, "fragments": merged["fragments"],
            "missed": sum(merged["missed"].values()),
            "recall": _rate(sum(merged["matched"].values()), sum(merged["truth"].values())),
            "delay_weeks": {kind: summarize(values) for kind, values in sorted(merged["delays"].items())},
            "miss_reasons": dict(sorted(merged["miss_reasons"].items())),
            "intervals_by_status": {f"{kind}.{status}": count for (kind, status), count
                                    in sorted(merged["statuses"].items())},
        }
    stable = pools["stable"]
    years = len(STABLE_SCENARIOS) * seeds * YEARS_PER_SERIES
    return {
        "series_per_scenario": seeds,
        "stable": {"scenarios": list(STABLE_SCENARIOS), "workflow_years": round(years, 4),
                   "false_alarms": sum(stable["false"].values()),
                   "false_alarms_per_workflow_year": round(sum(stable["false"].values()) / years, 6),
                   "by_type": dict(sorted(stable["false"].items()))},
        "dormancy_onset": {**_type_report(pools["onset"], "dormancy"), "scenarios": list(ONSET_SCENARIOS),
                           "fragments": pools["onset"]["fragments"]},
        "recovery": _type_report(pools["onset"], "recovery"),
        "burst": {**_type_report(pools["burst"], "burst"), "fragments": pools["burst"]["fragments"]},
        "scenarios": scenarios,
    }


def variants(config):
    """The given configuration, then one alternative per GRID value with the rest unchanged."""
    yield "prior", dict(config)
    for key, values in GRID.items():
        for value in values:
            if value != config[key]:
                yield f"{key}={value}", {**config, key: value}


def median_delay(result):
    return (result["dormancy_onset"]["delay_weeks"] or {"median": 0})["median"]


def meets_targets(result):
    return (result["stable"]["false_alarms_per_workflow_year"] <= TARGETS["false_alarms_per_workflow_year"]
            and median_delay(result) <= TARGETS["dormancy_median_delay_weeks"])


def select(table):
    """Apply the tuning rule.

    ``table`` holds ``(label, config, benchmark)`` rows, the prior configuration first.
    The prior configuration is kept when it meets both targets, and also when nothing in
    the grid does: an alternative that still misses the target would only trade recall
    for a smaller reduction. An alternative replaces the prior configuration only when it
    meets both targets; the one with the lowest false-alarm rate wins, then the higher
    dormancy recall, then the smaller delay.
    """
    prior = table[0]
    if meets_targets(prior[2]):
        return prior, "prior configuration meets both targets"
    passing = [row for row in table[1:] if meets_targets(row[2])]
    if not passing:
        return prior, "no configuration in the grid meets both targets; prior configuration kept"
    best = min(passing, key=lambda row: (row[2]["stable"]["false_alarms_per_workflow_year"],
                                         -row[2]["dormancy_onset"]["recall"], median_delay(row[2])))
    return best, "prior configuration misses a target; alternative meets both targets"
