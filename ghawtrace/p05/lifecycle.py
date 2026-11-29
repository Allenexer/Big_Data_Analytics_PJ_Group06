"""P05-T02. Detect dormancy, recovery and burst intervals from weekly run counts.

Every judgement about a week uses only the weeks before it, so the detector can be
replayed at any past week. Weeks come from the P03 ``workflow_week`` grid:

* ``complete`` with a count is a full week and takes part in detection;
* ``partial`` with a count is observed but incomplete: it may end a silence when it
  has runs, and never extends or starts one;
* anything else (``before_first_observation``, ``unknown``, null count) is unobserved
  and breaks continuity, because a missing week is not a zero week.
"""
from collections import Counter, deque
import hashlib
import json
import math

INTERFACE_VERSION = 1

# Design values chosen before any measurement. backtest.py re-derives the choice.
# ``min_history_weeks`` equals ``min_active_weeks``: four active weeks give three gaps,
# which is the smallest sample the gap percentile is computed from.
PRIOR_CONFIG = {
    "l_min_weeks": 4,             # dormancy: fewest consecutive zero weeks
    "gap_factor": 1.5,            # dormancy: multiplier on the prior active-gap percentile
    "gap_percentile": 0.95,       # dormancy: percentile of the earlier active gaps
    "min_history_weeks": 4,       # support: observed weeks needed before a decision
    "min_active_weeks": 4,        # support: active weeks needed before a decision
    "baseline_active_weeks": 12,  # burst: recent active weeks that form the usual level
    "z": 3.0,                     # burst: one-sided normal multiplier
    "min_count": 5,               # burst: floor of the weekly threshold
    "min_burst_weeks": 2,         # burst: consecutive weeks above the threshold
}
# Values behind every delivered table. Change only through a new evaluation round.
FROZEN_CONFIG = dict(PRIOR_CONFIG)

WHOLE_NUMBER_KEYS = ("l_min_weeks", "min_history_weeks", "min_active_weeks", "baseline_active_weeks",
                     "min_count", "min_burst_weeks")
TYPE_ORDER = {"dormancy": 0, "recovery": 1, "burst": 2}
POSITION_KEYS = ("start", "end", "alarm", "recovery", "dormancy_start", "dormancy_end")


def validate_config(config):
    if set(config) != set(PRIOR_CONFIG):
        raise ValueError(f"Expected exactly the keys {sorted(PRIOR_CONFIG)}")
    checked = dict(config)
    for key in WHOLE_NUMBER_KEYS:
        value = checked[key]
        if isinstance(value, bool) or not isinstance(value, int) or value < 1:
            raise ValueError(f"{key} must be a positive integer, got {value!r}")
    if checked["gap_factor"] < 1:
        raise ValueError("gap_factor must be at least 1")
    if not 0 < checked["gap_percentile"] < 1:
        raise ValueError("gap_percentile must lie strictly between 0 and 1")
    if checked["z"] <= 0:
        raise ValueError("z must be positive")
    return checked


def config_digest(config):
    canonical = json.dumps(config, sort_keys=True, separators=(",", ":"))
    return hashlib.sha256(canonical.encode()).hexdigest()


def median(values):
    ordered = sorted(values)
    mid = len(ordered) // 2
    return (ordered[mid] + ordered[(len(ordered) - 1) // 2]) / 2.0


def nearest_rank(values, percentile):
    """The p-th percentile as an observed value: the ceil(p * n)-th smallest item."""
    ordered = sorted(values)
    if not ordered:
        return None
    return ordered[max(0, math.ceil(round(percentile * len(ordered), 9)) - 1)]


def ceiling(product):
    """ceil() that is not fooled by 4.999999999 for a product that means 5."""
    nearest = round(product)
    return int(nearest) if math.isclose(product, nearest, rel_tol=0, abs_tol=1e-9) else math.ceil(product)


def dormancy_threshold(prior_gaps, config):
    """Weeks of silence that count as unusual for this rhythm."""
    percentile = nearest_rank(prior_gaps, config["gap_percentile"])
    if percentile is None:
        return config["l_min_weeks"], None
    return max(config["l_min_weeks"], ceiling(config["gap_factor"] * percentile)), percentile


def burst_threshold(level, config):
    """Normal approximation of the upper Poisson tail, with a floor for small levels."""
    return max(config["min_count"], ceiling(level + config["z"] * math.sqrt(level + 1.0)))


def _kinds(rows):
    """Classify each week as complete, partial or unobserved."""
    kinds = []
    for _, state, count in rows:
        if count is None:
            kinds.append("unobserved")
        elif state == "complete":
            kinds.append("complete")
        elif state == "partial":
            kinds.append("partial")
        else:
            kinds.append("unobserved")
    return kinds


def history_support(rows, week, config):
    """Support that a zero run starting at ``week`` would have.

    History is the run of observed weeks directly before ``week``. Returns the number
    of observed weeks, active weeks, and None or the reason support is insufficient.
    """
    config = validate_config(config)
    position = week - rows[0][0]
    if position < 0:
        return 0, 0, "insufficient_history"  # the grid starts after this week
    if position > len(rows):
        raise ValueError(f"Week {week} lies outside the workflow's grid")
    begin = position
    while begin > 0 and rows[begin - 1][2] is not None and rows[begin - 1][1] in ("complete", "partial"):
        begin -= 1
    prior_weeks = position - begin
    prior_active = sum(1 for index in range(begin, position) if rows[index][2] > 0)
    reason = None
    if prior_weeks < config["min_history_weeks"]:
        reason = "insufficient_history"
    elif prior_active < config["min_active_weeks"]:
        reason = "insufficient_active"
    return prior_weeks, prior_active, reason


def _dormancy_and_recovery(weeks, kinds, config, stats):
    out = []
    active = []        # positions of active weeks since the last unobserved week
    segment_start = 0  # first observed week of that run
    index = 0
    while index < len(weeks):
        if kinds[index] == "unobserved":
            segment_start, active = index + 1, []
            index += 1
            continue
        count = weeks[index][2]
        if count > 0:
            active.append(index)
            index += 1
            continue
        if kinds[index] != "complete":
            index += 1  # an incomplete week without runs proves nothing
            continue
        end = index  # first week after the run of complete zero weeks
        while end < len(weeks) and kinds[end] == "complete" and weeks[end][2] == 0:
            end += 1
        prior_weeks = index - segment_start
        prior_active = len(active)
        gaps = [b - a for a, b in zip(active, active[1:])]
        threshold, percentile = dormancy_threshold(gaps, config)
        length = end - index
        supported = (prior_weeks >= config["min_history_weeks"]
                     and prior_active >= config["min_active_weeks"])
        status = ("low_support" if not supported
                  else "detected" if length >= threshold else "below_threshold")
        stats["zero_runs_" + status] += 1
        recovered = end < len(weeks) and kinds[end] != "unobserved" and weeks[end][2] > 0
        row = {
            "interval_type": "dormancy", "detection_status": status,
            "start": index, "end": end - 1,
            "alarm": index + threshold - 1 if status == "detected" else None,
            "delay": threshold - 1 if status == "detected" else None,
            "length": length,
            "boundary": "closed" if recovered else "right_censored",
            "n_prior_weeks": prior_weeks, "n_prior_active_weeks": prior_active,
            "threshold_weeks": threshold, "gap_p95_weeks": percentile,
            "recovery": end if recovered else None,
            "dormancy_start": None, "dormancy_end": None,
            "baseline_weekly_median": None, "threshold_run_count": None, "peak_run_count": None,
        }
        out.append(row)
        if recovered and status == "detected":
            # Activity after a confirmed silence is a recovery, whatever its size.
            out.append({
                "interval_type": "recovery", "detection_status": "detected",
                "start": end, "end": end, "alarm": end, "delay": 0, "length": 1,
                "boundary": None, "n_prior_weeks": None, "n_prior_active_weeks": None,
                "threshold_weeks": None, "gap_p95_weeks": None, "recovery": None,
                "dormancy_start": index, "dormancy_end": end - 1,
                "baseline_weekly_median": None, "threshold_run_count": None,
                "peak_run_count": weeks[end][2],
            })
        index = end
    return out


def _bursts(weeks, kinds, config, stats):
    out = []
    levels = deque(maxlen=config["baseline_active_weeks"])  # counts of recent active complete weeks
    complete_before = 0
    active_before = 0
    run = None  # evidence of the above-threshold run that is still open

    def close(last):
        """Finish the open run, if any. ``last`` is the first week that is not above."""
        nonlocal run
        if run is None:
            return
        length = last - run["start"]
        status = "detected" if length >= config["min_burst_weeks"] else "spike"
        stats["burst_runs_" + status] += 1
        out.append({
            "interval_type": "burst", "detection_status": status,
            "start": run["start"], "end": last - 1,
            "alarm": run["start"] + config["min_burst_weeks"] - 1 if status == "detected" else None,
            "delay": config["min_burst_weeks"] - 1 if status == "detected" else None,
            "length": length,
            "boundary": ("closed" if status == "detected" and last < len(weeks) and kinds[last] == "complete"
                         else "right_censored" if status == "detected" else None),
            "n_prior_weeks": run["complete_before"], "n_prior_active_weeks": run["active_before"],
            "threshold_weeks": None, "gap_p95_weeks": None, "recovery": None,
            "dormancy_start": None, "dormancy_end": None,
            "baseline_weekly_median": run["level"], "threshold_run_count": run["threshold"],
            "peak_run_count": run["peak"],
        })
        run = None

    for index, count in enumerate(week[2] for week in weeks):
        if kinds[index] != "complete":
            close(index)
            if kinds[index] == "unobserved":
                levels.clear()
                complete_before = 0
                active_before = 0
            continue
        above = False
        if count > 0:
            if complete_before >= config["min_history_weeks"] and len(levels) >= config["min_active_weeks"]:
                stats["burst_testable_weeks"] += 1
                level = median(levels)
                threshold = burst_threshold(level, config)
                above = count >= threshold
            else:
                stats["burst_untested_" + ("insufficient_history" if complete_before < config["min_history_weeks"]
                                           else "insufficient_active")] += 1
        if above:
            if run is None:
                run = dict(start=index, level=level, threshold=threshold, peak=count,
                           complete_before=complete_before, active_before=active_before)
            else:
                run["peak"] = max(run["peak"], count)
        else:
            close(index)
        if count > 0:
            levels.append(count)
            active_before += 1
        complete_before += 1
    close(len(weeks))
    return out


def detect_workflow(rows, config=FROZEN_CONFIG, stats=None):
    """Detect the intervals of one workflow.

    ``rows`` are ``(week_index, observation_state, run_count)`` in week order, where
    ``week_index`` counts weeks from a fixed Monday. ``stats``, when given, is a
    Counter that collects coverage counts. The result is sorted by start week and
    its ``start``, ``end``, ``alarm`` and ``recovery`` fields are week indices.
    """
    config = validate_config(config)
    rows = list(rows)
    for previous, current in zip(rows, rows[1:]):
        if current[0] != previous[0] + 1:
            raise ValueError(f"Weekly rows must be consecutive: {previous[0]} then {current[0]}")
    if stats is None:
        stats = Counter()
    kinds = _kinds(rows)
    stats["complete_weeks"] += kinds.count("complete")
    stats["active_weeks"] += sum(1 for kind, row in zip(kinds, rows) if kind == "complete" and row[2] > 0)
    found = _dormancy_and_recovery(rows, kinds, config, stats) + _bursts(rows, kinds, config, stats)
    for row in found:  # the passes work with list positions; report the week index of each row
        for key in POSITION_KEYS:
            if row[key] is not None:
                row[key] = rows[row[key]][0]
    found.sort(key=lambda row: (row["start"], TYPE_ORDER[row["interval_type"]]))
    return found
