"""P05-T03. Replay the lifecycle detector over time and evaluate it on the real panel.

    python -m ghawtrace.p05.backtest --p03-batch <P03 batch> --lifecycle-batch <P05-T02 batch> \\
        --output-root <dir> [--run-scores <P05-T01 batch>] [--report <json>]

Stages run in a fixed order. The tuning stage sees synthetic series only and checks
that the rule keeps FROZEN_CONFIG. The real panel is then replayed week by week, and
every reported number about the real data comes from alarms raised inside the
evaluation window. Real data has no labels, so the program draws review samples and
computes reviewed rates only from verdict files that a person fills in.
"""
import argparse
from collections import Counter
import csv
from datetime import date, datetime, timezone
import hashlib
import json
import math
from pathlib import Path
import platform
import random

import numpy as np
import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.dataset as ds
import pyarrow.parquet as pq

from ghawtrace.feature_pipeline import sha256_file, write_json
from ghawtrace.p05.lifecycle import (
    FROZEN_CONFIG, PRIOR_CONFIG, config_digest, detect_workflow, history_support)
from ghawtrace.p05.lifecycle_benchmark import GRID, TARGETS, benchmark, meets_targets, select, summarize, variants
from ghawtrace.p05.lifecycle_pipeline import (
    INTERVAL_FILE, publish, read_panel, scan, intervals_to_table, week_date, week_number)

EVALUATION_ROUND = 1  # start a new round whenever FROZEN_CONFIG changes after an evaluation
SEED = 20261129
TAIL_WEEKS = 4           # weeks removed at the end to measure truncation
REVIEW_PER_TYPE = 20     # flagged week intervals sampled per type, each with one control window
RUN_REVIEW = 50          # high-scoring runs sampled, with as many random runs
ALARM_TYPES = ("dormancy", "burst")
ASOF_FILE = "workflow_asof.parquet"
RUN_COLUMNS = ("run_id", "repo_id", "workflow_path", "created_at_utc", "score_at_utc", "elapsed_seconds",
               "run_attempts", "n_history", "median_seconds", "mad_seconds", "score", "score_status", "reason")
EVIDENCE = ("alarm", "delay", "threshold_weeks", "baseline_weekly_median", "threshold_run_count")
VERDICTS = {"intervals": {"real_change": True, "normal_rhythm": False, "data_problem": False,
                          "insufficient_evidence": False},
            "runs": {"real_anomaly": True, "normal": False, "insufficient_evidence": False}}
GROUPS = {"intervals": ("flagged", "control"), "runs": ("high_score", "random")}

# Half-open UTC week ranges; the evaluation window ends at the last, partial week.
WINDOWS = {"baseline": (date(2025, 8, 11), date(2026, 3, 30)),
           "tuning": (date(2026, 3, 30), date(2026, 6, 29)),
           "evaluation": (date(2026, 6, 29), date(2026, 9, 21))}

INTERVAL_SHEET = ("review_id", "sample_key", "type", "repo_id", "workflow_path", "window_start_week_utc",
                  "window_end_week_utc", "length_weeks", "weeks_observed_before", "active_weeks_before",
                  "runs_before", "runs_window", "runs_after", "reaches_last_complete_week", "verdict", "note")
INTERVAL_KEY = ("sample_key", "group", "type", "control_source", "pair_id",
                "window_start_week_utc", "window_end_week_utc")
RUN_SHEET = ("review_id", "sample_key", "run_id", "repo_id", "workflow_path", "created_at_utc", "elapsed_seconds",
             "run_attempts", "n_history", "median_seconds", "mad_seconds", "verdict", "note")
RUN_KEY = ("sample_key", "group", "score", "reason", "score_at_utc")
BASE_FILES = ("tuning.json", "review_intervals.csv", "review_intervals_key.json")
RUN_FILES = ("review_runs.csv", "review_runs_key.json")


def monday(text):
    day = date.fromisoformat(text)
    if day.weekday() != 0:
        raise ValueError(f"{text} is not a Monday")
    return day


def resolve_windows(baseline_end, evaluation_start):
    """The three chronological windows, with optional Monday overrides."""
    windows = {name: span for name, span in WINDOWS.items()}
    if baseline_end:
        windows["baseline"] = (WINDOWS["baseline"][0], monday(baseline_end))
        windows["tuning"] = (monday(baseline_end), WINDOWS["tuning"][1])
    if evaluation_start:
        windows["tuning"] = (windows["tuning"][0], monday(evaluation_start))
        windows["evaluation"] = (monday(evaluation_start), WINDOWS["evaluation"][1])
    starts = [week_number(span[0]) for span in windows.values()]
    if starts != sorted(set(starts)) or any(span[0] >= span[1] for span in windows.values()):
        raise ValueError("Windows must be baseline, then tuning, then evaluation, each at least one week")
    return windows


def code_digests():
    folder = Path(__file__).parent
    return {name: sha256_file(folder / name) for name in
            ("lifecycle.py", "lifecycle_benchmark.py", "lifecycle_pipeline.py", "backtest.py")}


def normalized_sha256_file(path):
    """Hash text after LF normalization, so a CRLF/LF checkout yields one digest."""
    data = Path(path).read_bytes().replace(b"\r\n", b"\n").replace(b"\r", b"\n")
    return hashlib.sha256(data).hexdigest()


def valid_sha256(value):
    """A recorded digest must be exactly 64 hexadecimal characters, not merely truthy."""
    return (isinstance(value, str) and len(value) == 64
            and all(character in "0123456789abcdefABCDEF" for character in value))


def last_complete_week(groups):
    return max(week for rows in groups.values() for week, state, _ in rows if state == "complete")


# ------------------------------------------------------------------ helpers

def key_of(repo, workflow, row):
    return repo, workflow, row["interval_type"], row["start"]


def evidence(row):
    return tuple(row[field] for field in EVIDENCE)


def alarms(found, inside):
    """``(repo, workflow, row)`` of alarms whose alarm week satisfies ``inside``."""
    return [item for item in found if item[2]["alarm"] is not None and inside(item[2]["alarm"])]


def by_type(items):
    return dict(sorted(Counter(item[2]["interval_type"] for item in items).items()))


def differences(first, second):
    """Number of keys whose alarms differ between two runs, missing ones included."""
    return sum(first.get(key) != value for key, value in second.items()) + len(set(first) - set(second))


# ------------------------------------------------------------------ tuning

def tune():
    """Benchmark the prior configuration and its grid, then apply the rule."""
    table, results = [], []
    for label, config in variants(PRIOR_CONFIG):
        result = benchmark(config)
        results.append((label, config, result))
        table.append({
            "label": label,
            "changes": {key: value for key, value in config.items() if value != PRIOR_CONFIG[key]},
            "false_alarms_per_workflow_year": result["stable"]["false_alarms_per_workflow_year"],
            "dormancy_recall": result["dormancy_onset"]["recall"],
            "dormancy_delay_weeks": result["dormancy_onset"]["delay_weeks"],
            "burst_recall": result["burst"]["recall"],
            "burst_delay_weeks": result["burst"]["delay_weeks"],
            "early_onset_recall": result["scenarios"]["dormancy_early"]["recall"],
            "truncated_onset_recall": result["scenarios"]["dormancy_truncated"]["recall"],
            "meets_targets": meets_targets(result),
        })
    (label, config, _), reason = select(results)
    return {"targets": TARGETS, "grid": {key: list(value) for key, value in GRID.items()},
            "prior_config": PRIOR_CONFIG, "prior_meets_targets": table[0]["meets_targets"],
            "selected_label": label, "selected_config": config, "reason": reason, "table": table}


# ------------------------------------------------------------------- replay

def replay(groups, found, first, last):
    """Replay the evaluation window week by week with the data available at each week.

    At week t the detector sees rows up to and including t. The full run is the
    reference: every alarm raised in the replay must agree with it.
    """
    expected = {key_of(repo, workflow, row): evidence(row)
                for repo, workflow, row in alarms(found, lambda week: first <= week <= last)}
    seen = {}
    for week in range(first, last + 1):
        for (repo, workflow), rows in groups.items():
            if rows[0][0] > week:
                continue
            for row in detect_workflow(rows[:week - rows[0][0] + 1]):
                if row["alarm"] == week:
                    seen[key_of(repo, workflow, row)] = evidence(row)
    return {"first_week_utc": week_date(first).isoformat(), "last_week_utc": week_date(last).isoformat(),
            "weeks": last - first + 1,
            "alarms": dict(sorted(Counter(key[2] for key in seen).items())),
            "mismatches": differences(expected, seen)}


def truncated_run(groups, full, cutoff):
    """Cut the data at ``cutoff`` and compare the alarms raised before it with the full run.

    ``full`` maps the key of every full-run alarm to its row. An interval that is
    still open at the cutoff may close later in the full run.
    """
    expected = {key: evidence(row) for key, row in full.items() if row["alarm"] < cutoff}
    seen, open_keys = {}, set()
    for (repo, workflow), rows in groups.items():
        for row in detect_workflow(rows[:max(cutoff - rows[0][0], 0)]):
            if row["alarm"] is None:
                continue
            key = key_of(repo, workflow, row)
            if row["alarm"] < cutoff:
                seen[key] = evidence(row)
            if row["interval_type"] in ALARM_TYPES and row["boundary"] == "right_censored":
                open_keys.add(key)
    return {"cutoff_week_utc": week_date(cutoff).isoformat(), "alarms_before_cutoff": len(expected),
            "mismatches": differences(expected, seen), "open_alarms_at_cutoff": len(open_keys),
            "open_alarms_closed_later": sum(full[key]["boundary"] == "closed" for key in open_keys if key in full)}


# ----------------------------------------------------------- real-data summary

def evaluation_window(found, first, last):
    in_window = alarms(found, lambda week: first <= week <= last)
    dormancy = [row for _, _, row in in_window if row["interval_type"] == "dormancy"]
    burst = [row for _, _, row in in_window if row["interval_type"] == "burst"]

    def boundaries(rows):
        return dict(sorted(Counter(row["boundary"] for row in rows).items()))

    def stats(rows, field, keep=lambda row: True):
        return summarize([row[field] for row in rows if keep(row)])

    return {
        "alarms": by_type(in_window),
        "dormancy": {
            "boundaries": boundaries(dormancy), "delay_weeks": stats(dormancy, "delay"),
            "closed_length_weeks": stats(dormancy, "length", lambda row: row["boundary"] == "closed"),
            "censored_length_weeks_lower_bound": stats(dormancy, "length", lambda row: row["boundary"] != "closed"),
        },
        "burst": {"boundaries": boundaries(burst), "delay_weeks": stats(burst, "delay"),
                  "peak_run_count": stats(burst, "peak_run_count")},
    }


def alarms_per_window(found, windows):
    """Alarms by the window their alarm week falls in; the last, partial week is kept apart."""
    starts = {name: week_number(span[0]) for name, span in windows.items()}
    stop = week_number(windows["evaluation"][1])

    def window_of(week):
        if week >= stop:
            return "partial_week"
        return ("baseline" if week < starts["tuning"]
                else "tuning" if week < starts["evaluation"] else "evaluation")

    counts = Counter((window_of(row["alarm"]), row["interval_type"])
                     for _, _, row in alarms(found, lambda week: True))
    return {f"{window}.{kind}": count for (window, kind), count in sorted(counts.items())}


def low_support(groups, found, first, last):
    counts = Counter()
    for rows in groups.values():
        prior, _, reason = history_support(rows, first, FROZEN_CONFIG)
        counts["supported" if reason is None else "no_history" if not prior else reason] += 1
    started = Counter(row["detection_status"] for _, _, row in found
                      if row["interval_type"] == "dormancy" and first <= row["start"] <= last)
    total = sum(started.values())
    return {
        "at_evaluation_start": {"week_utc": week_date(first).isoformat(), "workflows": len(groups),
                                **dict(sorted(counts.items()))},
        "silences_started_in_window": dict(sorted(started.items())),
        "silences_started_in_window_share": {status: round(count / total, 4)
                                             for status, count in sorted(started.items())},
    }


def truncation(found, first, last):
    in_window = alarms(found, lambda week: first <= week <= last)
    earlier = [item for item in in_window if item[2]["alarm"] <= last - TAIL_WEEKS]
    pending = [row for _, _, row in found if row["interval_type"] == "dormancy"
               and row["boundary"] == "right_censored" and row["detection_status"] == "below_threshold"]
    return {
        "last_complete_week_utc": week_date(last).isoformat(), "excluded_tail_weeks": TAIL_WEEKS,
        "alarms_in_window": by_type(in_window), "alarms_before_excluded_tail": by_type(earlier),
        "alarms_inside_excluded_tail": {kind: by_type(in_window).get(kind, 0) - by_type(earlier).get(kind, 0)
                                        for kind in ALARM_TYPES},
        "alarms_still_open_at_data_end": dict(sorted(Counter(
            item[2]["interval_type"] for item in in_window if item[2]["boundary"] == "right_censored").items())),
        "silences_unjudged_at_data_end": {
            "count": len(pending), "length_weeks": summarize([row["length"] for row in pending]),
            "weeks_still_needed": summarize([row["threshold_weeks"] - row["length"] for row in pending])},
    }


def sensitivity(groups, frozen, first, last, source):
    """Each parameter changed in turn, and the other count column, on the real panel."""
    def keys(found):
        return {key_of(repo, workflow, row) for repo, workflow, row in
                alarms(found, lambda week: first <= week <= last)}

    reference = keys(frozen)
    settings = [(label, config, groups) for label, config in variants(FROZEN_CONFIG)]
    settings.append(("count_column=effective_runs", FROZEN_CONFIG, read_panel(source, "effective_runs")[0]))
    rows = []
    for label, config, panel in settings:
        found, _ = scan(panel, config)
        in_window = alarms(found, lambda week: first <= week <= last)
        current = {key_of(repo, workflow, row) for repo, workflow, row in in_window}
        rows.append({
            "label": label,
            "changes": {key: value for key, value in config.items() if value != FROZEN_CONFIG[key]},
            "alarms": by_type(in_window),
            "still_open": dict(sorted(Counter(item[2]["interval_type"] for item in in_window
                                              if item[2]["boundary"] == "right_censored").items())),
            "silences_low_support": sum(item[2]["interval_type"] == "dormancy"
                                        and item[2]["detection_status"] == "low_support" for item in found),
            "alarms_shared_with_frozen": len(current & reference),
            "alarm_jaccard": round(len(current & reference) / len(current | reference), 4)
            if current or reference else None,
        })
    return rows


# ------------------------------------------------------------------- review

def week_span(entry):
    """The inclusive detector-week span of a review entry."""
    return (week_number(date.fromisoformat(entry["window_start_week_utc"])),
            week_number(date.fromisoformat(entry["window_end_week_utc"])))


def spans_overlap(left, right):
    return left[0] <= right[1] and right[0] <= left[1]


def control_is_valid(groups, detected, selected, entry, first, last):
    """A retained control must be a contiguous complete stretch inside the window.

    Missing workflows, missing weeks, detected alarms and controls already taken
    all invalidate the old window. ``selected`` is checked dynamically, so two
    retained controls that overlap cannot both survive.
    """
    key = (entry["repo_id"], entry["workflow_path"])
    if key not in groups:
        return False
    start, end = week_span(entry)
    if start < first or end > last:
        return False
    rows = groups[key]
    begin = start - rows[0][0]
    length = end - start + 1
    if begin < 0 or begin + length > len(rows):
        return False
    window = rows[begin:begin + length]
    if [week for week, _, _ in window] != list(range(start, end + 1)):
        return False
    if any(state != "complete" for _, state, _ in window):
        return False
    if any(spans_overlap((start, end), span) for span in detected.get(key, [])):
        return False
    return not any(spans_overlap((start, end), span) for span in selected.get(key, []))


def control_window(rows, detected, length, rng, first=None, last=None, exclude=()):
    """A stretch of ``length`` complete weeks outside detected and selected intervals.

    ``first`` and ``last`` require the entire window inside the evaluation period.
    ``exclude`` prevents a new control from overlapping controls already selected
    for the same workflow.
    """
    candidates = []
    for start in range(len(rows) - length + 1):
        window = rows[start:start + length]
        if len(window) != length or [week for week, _, _ in window] != list(range(window[0][0], window[0][0] + length)):
            continue
        first_day, last_day = window[0][0], window[-1][0]
        if any(state != "complete" for _, state, _ in window):
            continue
        if any(begin <= last_day and first_day <= end for begin, end in detected):
            continue
        if any(begin <= last_day and first_day <= end for begin, end in exclude):
            continue
        if first is not None and first_day < first:
            continue
        if last is not None and last_day > last:
            continue
        candidates.append(first_day)
    return rng.choice(candidates) if candidates else None


def interval_entry(groups, repo, workflow, start, end, group, last_complete):
    rows = groups[repo, workflow]
    first, stop = start - rows[0][0], end - rows[0][0]
    prior_weeks, prior_active, _ = history_support(rows, start, FROZEN_CONFIG)

    def counts(items):
        return ",".join("." if count is None else str(count) for _, _, count in items)

    return {"repo_id": repo, "workflow_path": workflow, "group": group,
            "window_start_week_utc": week_date(start).isoformat(), "window_end_week_utc": week_date(end).isoformat(),
            "length_weeks": end - start + 1, "weeks_observed_before": prior_weeks,
            "active_weeks_before": prior_active,
            "runs_before": counts(rows[max(0, first - 8):first]), "runs_window": counts(rows[first:stop + 1]),
            "runs_after": counts(rows[stop + 1:stop + 5]), "reaches_last_complete_week": end == last_complete}


def load_previous_sample(review_path, key_path):
    """Previous blind review sheet and key; return stable entries for re-review.

    The old CSV supplies repository, path, verdict and visible sample identity; the
    key supplies the hidden group, type, control source, window and pair. Both
    documents must name exactly the same review IDs, and every visible field must
    reproduce the sample key rather than merely sit in the same row.
    """
    with open(review_path, newline="", encoding="utf-8-sig") as source:
        rows = list(csv.DictReader(source))
    key_document = json.loads(Path(key_path).read_text(encoding="utf-8"))
    key = key_document.get("review_id", {})
    review_ids = [(row.get("review_id") or "").strip() for row in rows]
    if any(not review_id for review_id in review_ids):
        raise ValueError("Previous review has a blank review_id")
    if len(set(review_ids)) != len(review_ids):
        raise ValueError("Previous review repeats a review_id")
    csv_ids, key_ids = set(review_ids), set(key)
    if csv_ids != key_ids:
        raise ValueError("Previous review and key name different review_id sets: "
                         f"missing from CSV {sorted(key_ids - csv_ids)[:5]}, extra in CSV "
                         f"{sorted(csv_ids - key_ids)[:5]}")
    entries, seen = [], set()
    for row in rows:
        review_id = (row.get("review_id") or "").strip()
        meta = key[review_id]
        repo = int((row.get("repo_id") or "").strip())
        workflow = (row.get("workflow_path") or "").strip()
        kind = (row.get("type") or "").strip()
        start = (row.get("window_start_week_utc") or "").strip()
        end = (row.get("window_end_week_utc") or "").strip()
        if not workflow or kind not in ALARM_TYPES or not start or not end:
            raise ValueError(f"Previous review row {review_id!r} lacks visible identity fields")
        for value in (start, end):
            if date.fromisoformat(value).weekday() != 0:
                raise ValueError(f"Previous review row {review_id!r} is not on a Monday")
        if meta.get("group") not in GROUPS["intervals"]:
            raise ValueError(f"Previous review row {review_id!r} has an unknown group")
        for name, value in (("type", kind), ("window_start_week_utc", start),
                            ("window_end_week_utc", end)):
            if str(meta.get(name, "")).strip() != value:
                raise ValueError(f"Previous review row {review_id!r} disagrees with its key on {name}")
        identity = {"repo_id": repo, "workflow_path": workflow, "type": kind,
                    "window_start_week_utc": start, "window_end_week_utc": end}
        computed = sample_key(identity, "I")
        visible = (row.get("sample_key") or "").strip()
        if visible and visible != computed:
            raise ValueError(f"Previous review row {review_id!r} has a sample_key that does not match its fields")
        if meta.get("sample_key") and meta["sample_key"] != computed:
            raise ValueError(f"Previous review key {review_id!r} has a sample_key that does not match the CSV")
        pair_id = meta.get("pair_id")
        if meta["group"] == "flagged" and pair_id and pair_id != computed:
            raise ValueError(f"Previous flagged sample {review_id!r} has an inconsistent pair_id")
        if meta["group"] == "control" and meta.get("control_source") not in ("same_workflow", "other_workflow"):
            raise ValueError(f"Previous control {review_id!r} has an unknown control_source")
        entry = {
            "repo_id": repo, "workflow_path": workflow,
            "group": meta["group"], "type": kind, "control_source": meta.get("control_source"),
            "window_start_week_utc": start, "window_end_week_utc": end,
            "verdict": (row.get("verdict") or "").strip(), "pair_id": pair_id,
            "sample_key": computed,
        }
        if computed in seen:
            raise ValueError(f"Duplicate previous review sample: {computed}")
        seen.add(computed)
        entries.append(entry)
    return entries


def sample_intervals_legacy(groups, found, first, last, seed, per_type=REVIEW_PER_TYPE, pinned=None):
    """Flagged intervals alarmed in the window, each next to a control window.

    With ``pinned`` entries from a previous review, flagged intervals and controls
    that still fall inside the evaluation period are kept; only missing or
    out-of-period controls are replaced. This keeps re-review small and comparable.
    """
    def is_alarm(item):
        return item[2]["interval_type"] in ALARM_TYPES and item[2]["detection_status"] == "detected"

    population = sorted((item for item in found if is_alarm(item) and first <= item[2]["alarm"] <= last),
                        key=lambda item: (item[2]["interval_type"], item[0], item[1], item[2]["start"]))
    spans = {}
    for item in found:
        if is_alarm(item):
            spans.setdefault(item[:2], []).append((item[2]["start"], item[2]["end"]))
    last_complete = last_complete_week(groups)
    workflows = sorted(groups)
    rng = random.Random(seed)
    entries, unavailable, sources = [], Counter(), Counter()
    pinned_kept, pinned_replaced = Counter(), Counter()

    def build(item, group, source):
        start = week_number(date.fromisoformat(item["window_start_week_utc"]))
        end = week_number(date.fromisoformat(item["window_end_week_utc"]))
        entry = interval_entry(groups, item["repo_id"], item["workflow_path"],
                               start, end, group, last_complete)
        entry.update(type=item["type"], control_source=source,
                     verdict=item.get("verdict", ""))
        return entry

    def add_control(kind, length, preferred):
        begin = control_window(groups[preferred], spans.get(preferred, []), length, rng, first, last)
        source, owner = "same_workflow", preferred
        if begin is None:
            order = workflows[:]
            rng.shuffle(order)
            begin, source = None, "other_workflow"
            for candidate in order:
                begin = control_window(groups[candidate], spans.get(candidate, []), length, rng, first, last)
                if begin is not None:
                    owner = candidate
                    break
        if begin is None:
            unavailable[kind] += 1
            return None
        sources[source] += 1
        entry = interval_entry(groups, owner[0], owner[1], begin, begin + length - 1,
                               "control", last_complete)
        entry.update(type=kind, control_source=source, verdict="")
        return entry

    pinned_by_kind = {kind: {"flagged": [], "control": []} for kind in ALARM_TYPES}
    for item in pinned or ():
        if item["group"] == "flagged":
            pinned_by_kind[item["type"]]["flagged"].append(item)
        elif item["group"] == "control":
            end = week_number(date.fromisoformat(item["window_end_week_utc"]))
            start = week_number(date.fromisoformat(item["window_start_week_utc"]))
            if start >= first and end <= last:
                pinned_by_kind[item["type"]]["control"].append(item)
            else:
                pinned_replaced[item["type"]] += 1

    pinned_flagged_keys = {sample_key(item, "I") for item in (pinned or ()) if item["group"] == "flagged"}
    seen = set()

    def append_entry(entry):
        key = sample_key(entry, "I")
        if key in seen:
            return False
        seen.add(key)
        entries.append(entry)
        return True

    for kind in ALARM_TYPES:
        flagged = pinned_by_kind[kind]["flagged"][:per_type]
        control_items = pinned_by_kind[kind]["control"]
        extra_flagged = []
        if len(flagged) < per_type:
            pool = [item for item in population if item[2]["interval_type"] == kind
                    and sample_key({"repo_id": item[0], "workflow_path": item[1],
                                    "group": "flagged", "type": kind,
                                    "window_start_week_utc": week_date(item[2]["start"]).isoformat(),
                                    "window_end_week_utc": week_date(item[2]["end"]).isoformat()}, "I")
                    not in pinned_flagged_keys]
            extra_flagged = rng.sample(pool, min(per_type - len(flagged), len(pool)))
        lengths = []
        for item in flagged:
            if append_entry(build(item, "flagged", None)):
                lengths.append((item["repo_id"], item["workflow_path"],
                                week_number(date.fromisoformat(item["window_end_week_utc"]))
                                - week_number(date.fromisoformat(item["window_start_week_utc"])) + 1))
                pinned_kept[kind] += 1
        for repo, workflow, row in extra_flagged:
            entry = {**interval_entry(groups, repo, workflow, row["start"], row["end"], "flagged", last_complete),
                     "type": kind, "control_source": None, "verdict": ""}
            if append_entry(entry):
                lengths.append((repo, workflow, row["length"]))
        allowed_lengths = {length for _, _, length in lengths}
        controls = [item for item in control_items
                    if (week_number(date.fromisoformat(item["window_end_week_utc"]))
                        - week_number(date.fromisoformat(item["window_start_week_utc"])) + 1) in allowed_lengths]
        pinned_replaced[kind] += len(control_items) - len(controls)
        controls = controls[:per_type]
        if pinned is not None:
            for item in controls:
                if append_entry(build(item, "control", item.get("control_source"))):
                    pinned_kept[kind] += 1
        missing = per_type - len(controls)
        for index in range(max(0, missing)):
            if not lengths:
                unavailable[kind] += 1
                continue
            preferred, length = lengths[index % len(lengths)][:2], lengths[index % len(lengths)][2]
            entry = add_control(kind, length, preferred)
            if entry is None or not append_entry(entry):
                unavailable[kind] += 1
    rng.shuffle(entries)
    return entries, {"population_by_type": dict(sorted(Counter(item[2]["interval_type"] for item in population).items())),
                     "control_source": dict(sorted(sources.items())),
                     "control_unavailable": dict(sorted(unavailable.items())),
                     "pinned_kept": dict(sorted(pinned_kept.items())),
                     "pinned_replaced": dict(sorted(pinned_replaced.items()))}


def sample_intervals(groups, found, first, last, seed, per_type=REVIEW_PER_TYPE, pinned=None):
    """Pair every flagged interval with a length-matched control inside the evaluation period.

    The blind sample key contains workflow, type and window but never the group.
    Each control occupies exactly one slot of the same type and length as its
    matched flagged interval. A slot without a valid window is counted once as
    unavailable; matched + unavailable always equals the flagged count.
    """
    def is_alarm(item):
        return item[2]["interval_type"] in ALARM_TYPES and item[2]["detection_status"] == "detected"

    population = sorted((item for item in found if is_alarm(item) and first <= item[2]["alarm"] <= last),
                        key=lambda item: (item[2]["interval_type"], item[0], item[1], item[2]["start"]))
    alarm_index = {(repo, workflow, row["interval_type"], row["start"], row["end"]): row
                   for repo, workflow, row in population}
    spans = {}
    for item in found:
        if is_alarm(item):
            spans.setdefault(item[:2], []).append((item[2]["start"], item[2]["end"]))
    last_complete = last_complete_week(groups)
    workflows = sorted(groups)
    rng = random.Random(seed)
    entries, selected_spans = [], {}
    unavailable, sources = Counter(), Counter()
    pinned_kept, pinned_replaced = Counter(), Counter()
    pinned_pair_replaced = Counter()
    seen = set()

    def append_entry(entry):
        key = sample_key(entry, "I")
        if key in seen:
            return False
        seen.add(key)
        entries.append(entry)
        return True

    def dates(item):
        return (week_number(date.fromisoformat(item["window_start_week_utc"])),
                week_number(date.fromisoformat(item["window_end_week_utc"])))

    def build(item, group, source=None, pair_id=None):
        start, end = dates(item)
        entry = interval_entry(groups, item["repo_id"], item["workflow_path"], start, end, group, last_complete)
        entry.update(type=item["type"], control_source=source, pair_id=pair_id,
                     verdict=item.get("verdict", ""))
        return entry

    def add_control(kind, length, preferred, pair_id):
        owner = preferred
        begin = control_window(groups[owner], spans.get(owner, []), length, rng, first, last,
                               selected_spans.get(owner, []))
        source = "same_workflow"
        if begin is None:
            order = workflows[:]
            rng.shuffle(order)
            begin, source = None, "other_workflow"
            for candidate in order:
                begin = control_window(groups[candidate], spans.get(candidate, []), length, rng, first, last,
                                       selected_spans.get(candidate, []))
                if begin is not None:
                    owner = candidate
                    break
        if begin is None:
            return None
        sources[source] += 1
        selected_spans.setdefault(owner, []).append((begin, begin + length - 1))
        entry = interval_entry(groups, owner[0], owner[1], begin, begin + length - 1, "control", last_complete)
        entry.update(type=kind, control_source=source, pair_id=pair_id, verdict="")
        return entry

    pinned_by_kind = {kind: {"flagged": [], "control": []} for kind in ALARM_TYPES}
    for item in pinned or ():
        if item["type"] not in pinned_by_kind:
            continue
        if item["group"] == "flagged":
            key = (item["repo_id"], item["workflow_path"], item["type"], *dates(item))
            if key in alarm_index:
                pinned_by_kind[item["type"]]["flagged"].append(item)
            else:
                pinned_replaced[item["type"]] += 1
        elif item["group"] == "control":
            pinned_by_kind[item["type"]]["control"].append(item)

    pinned_flagged_keys = {sample_key(item, "I") for items in pinned_by_kind.values() for item in items["flagged"]}
    slot_counts = Counter()
    for kind in ALARM_TYPES:
        flagged = pinned_by_kind[kind]["flagged"][:per_type]
        extra_flagged = []
        if len(flagged) < per_type:
            pool = [item for item in population if item[2]["interval_type"] == kind
                    and sample_key({"repo_id": item[0], "workflow_path": item[1], "type": kind,
                                    "window_start_week_utc": week_date(item[2]["start"]).isoformat(),
                                    "window_end_week_utc": week_date(item[2]["end"]).isoformat()}, "I")
                    not in pinned_flagged_keys]
            extra_flagged = rng.sample(pool, min(per_type - len(flagged), len(pool)))
        slots = []
        for item in flagged:
            entry = build(item, "flagged")
            entry["pair_id"] = sample_key(entry, "I")
            if append_entry(entry):
                slots.append({"key": entry["pair_id"], "length": entry["length_weeks"],
                              "preferred": (entry["repo_id"], entry["workflow_path"]),
                              "flagged": (entry["repo_id"], entry["workflow_path"])})
                pinned_kept[kind] += 1
        for repo, workflow, row in extra_flagged:
            entry = {**interval_entry(groups, repo, workflow, row["start"], row["end"], "flagged", last_complete),
                     "type": kind, "control_source": None, "verdict": ""}
            entry["pair_id"] = sample_key(entry, "I")
            if append_entry(entry):
                slots.append({"key": entry["pair_id"], "length": row["length"],
                              "preferred": (repo, workflow), "flagged": (repo, workflow)})

        slot_counts[kind] = len(slots)
        controls = list(pinned_by_kind[kind]["control"])
        filled = set()
        broken_pairs = 0

        def use_control(item, slot):
            """Retain an old control only if its window and pair are still valid."""
            if not control_is_valid(groups, spans, selected_spans, item, first, last):
                return None
            source = ("same_workflow"
                      if (item["repo_id"], item["workflow_path"]) == slot["flagged"]
                      else "other_workflow")
            entry = build(item, "control", source, slot["key"])
            selected_spans.setdefault((entry["repo_id"], entry["workflow_path"]), []).append(
                (week_number(date.fromisoformat(entry["window_start_week_utc"])),
                 week_number(date.fromisoformat(entry["window_end_week_utc"]))))
            if not append_entry(entry):
                return None
            sources[entry["control_source"]] += 1
            pinned_kept[kind] += 1
            return entry

        # Keep an existing pair only on its original flagged slot.
        for slot in slots:
            control = next((item for item in controls if item.get("pair_id") == slot["key"]), None)
            if control is None:
                continue
            controls.remove(control)
            if (week_span(control)[1] - week_span(control)[0] + 1) != slot["length"]:
                broken_pairs += 1
                continue
            if use_control(control, slot) is None:
                broken_pairs += 1
            else:
                filled.add(slot["key"])

        # An old control without a pair may fill a same-length slot. A paired
        # control is never silently reassigned after its flagged interval disappears.
        for slot in slots:
            if slot["key"] in filled:
                continue
            control = next((item for item in controls
                            if not item.get("pair_id")
                            and (week_span(item)[1] - week_span(item)[0] + 1) == slot["length"]
                            and control_is_valid(groups, spans, selected_spans, item, first, last)), None)
            if control is not None:
                controls.remove(control)
                if use_control(control, slot) is not None:
                    filled.add(slot["key"])
                else:
                    unavailable[kind] += 1
                continue
            entry = add_control(kind, slot["length"], slot["preferred"], slot["key"])
            if entry is None or not append_entry(entry):
                unavailable[kind] += 1
            else:
                filled.add(slot["key"])
        pinned_replaced[kind] += sum(1 for item in controls if not item.get("pair_id"))
        pinned_pair_replaced[kind] = broken_pairs + sum(1 for item in controls if item.get("pair_id"))
        controls = []
        matched = len(filled)
        if matched + unavailable[kind] != len(slots):
            raise ValueError("Control pairing does not balance flagged slots")
    rng.shuffle(entries)
    return entries, {
        "population_by_type": dict(sorted(Counter(item[2]["interval_type"] for item in population).items())),
        "target_by_type": dict(sorted(slot_counts.items())),
        "matched_by_type": {kind: sum(1 for entry in entries if entry["group"] == "control"
                                      and entry["type"] == kind) for kind in ALARM_TYPES},
        "unavailable_by_type": dict(sorted(unavailable.items())),
        "control_unavailable": dict(sorted(unavailable.items())),
        "control_source": dict(sorted(sources.items())),
        "pinned_kept": dict(sorted(pinned_kept.items())),
        "pinned_replaced": dict(sorted(pinned_replaced.items())),
        "pinned_pair_replaced": dict(sorted(pinned_pair_replaced.items())),
    }


def utc_micros(column):
    """Timestamps as microseconds since the epoch, read as UTC with or without a stored zone."""
    return pc.cast(pc.cast(column, pa.timestamp("us")), pa.int64())


def iso(micros):
    return datetime.fromtimestamp(micros / 1_000_000, tz=timezone.utc).strftime("%Y-%m-%d %H:%M:%S")


def load_run_scores(source, expected_p02_batch=None):
    """P05-T01 output: a batch directory with run_scores/ and manifest.json, or a Parquet dataset."""
    path = Path(source).resolve()
    data = path / "run_scores" if (path / "run_scores").is_dir() else path
    files = sorted(item for item in data.rglob("*.parquet") if item.is_file())
    if not files:
        raise ValueError(f"No Parquet files under {data}")
    dataset = ds.dataset(data, format="parquet")
    missing = [name for name in RUN_COLUMNS if name not in dataset.schema.names]
    if missing:
        raise ValueError(f"run scores lack the columns {missing}")
    manifest = None
    if (path / "manifest.json").is_file():
        manifest = json.loads((path / "manifest.json").read_text(encoding="utf-8"))
        if (manifest.get("status") != "success" or manifest.get("rows") != manifest.get("unique_runs")
                or manifest.get("time_type") != "timestamp"):
            raise ValueError("Invalid P05-T01 score manifest")
    table = dataset.to_table(columns=list(RUN_COLUMNS))
    actual_rows = table.num_rows
    if pc.sum(pc.is_null(table["run_id"])).as_py():
        raise ValueError("run scores contain null run IDs")
    unique_runs = pc.count_distinct(table["run_id"]).as_py()
    if manifest is not None:
        if actual_rows != manifest["rows"] or unique_runs != manifest["unique_runs"]:
            raise ValueError("Score rows or unique run IDs differ from the P05-T01 manifest")
        if expected_p02_batch is not None and manifest.get("p02_batch") != expected_p02_batch:
            raise ValueError("P05-T01 scores were not built from the expected P02 batch")
    elif expected_p02_batch is not None:
        raise ValueError("Expected a P05-T01 manifest to check the P02 batch")
    inventory = hashlib.sha256(json.dumps([[item.name, sha256_file(item)] for item in files]).encode()).hexdigest()
    return table, {
        "parquet_files": len(files), "sha256": inventory, "rows": actual_rows, "unique_runs": unique_runs,
        "expected_p02_batch": expected_p02_batch,
        "manifest": None if manifest is None else {"p02_batch": manifest.get("p02_batch"),
                                                   "rows": manifest.get("rows"),
                                                   "unique_runs": manifest.get("unique_runs"),
                                                   "scorer_sha256": manifest.get("scorer_sha256")}}


def sample_runs(table, window, seed, size=RUN_REVIEW):
    """Highest-scoring runs scored inside the window, and as many random scored runs.

    Scores and reasons stay out of the entries' sheet columns so that reviewers
    judge the evidence first; the key keeps them for the summary.
    """
    start = datetime.combine(window[0], datetime.min.time(), tzinfo=timezone.utc)
    end = datetime.combine(window[1], datetime.min.time(), tzinfo=timezone.utc)
    score_at = utc_micros(table["score_at_utc"])
    inside = pc.and_(pc.and_(pc.is_valid(table["score"]),
                             pc.greater_equal(score_at, int(start.timestamp() * 1_000_000))),
                     pc.less(score_at, int(end.timestamp() * 1_000_000)))
    scored = table.filter(inside)
    if scored.num_rows < 2 * size:
        raise ValueError(f"Only {scored.num_rows} scored runs fall inside the evaluation window")
    order = pc.sort_indices(scored, sort_keys=[("score", "descending"), ("run_id", "ascending")])
    ranked = scored.take(order)  # from here on, a position is a rank
    created = utc_micros(ranked["created_at_utc"])
    scored_at = score_at.filter(inside).take(order)
    ranks = list(range(size)) + random.Random(seed).sample(range(size, ranked.num_rows), size)
    entries = []
    for rank, group in zip(ranks, ["high_score"] * size + ["random"] * size):
        row = {name: ranked[name][rank].as_py() for name in RUN_COLUMNS if name not in
               ("created_at_utc", "score_at_utc")}
        row.update(group=group, created_at_utc=iso(created[rank].as_py()),
                   score_at_utc=iso(scored_at[rank].as_py()))
        entries.append(row)
    random.Random(seed).shuffle(entries)
    return entries, {"scored_runs_in_window": ranked.num_rows}


def sample_key(entry, prefix):
    """Stable identity of a review sample; the interval key never encodes the group."""
    if prefix == "R":
        return f"run:{entry['run_id']}"
    return "|".join(str(entry.get(name, "")) for name in
                    ("repo_id", "workflow_path", "type", "window_start_week_utc", "window_end_week_utc"))


def verdict_identity(row, prefix):
    """The sample key implied by the visible columns of a returned verdict row."""
    if prefix == "R":
        return f"run:{(row.get('run_id') or '').strip()}"
    identity = {name: (row.get(name) or "").strip() for name in
                ("repo_id", "workflow_path", "type", "window_start_week_utc", "window_end_week_utc")}
    return sample_key(identity, prefix)


def write_review(path, entries, sheet, hidden, prefix):
    """Write a review sheet with blank verdict columns; return the key kept from reviewers."""
    key = {}
    seen_samples = set()
    for entry in entries:
        entry["sample_key"] = entry.get("sample_key") or sample_key(entry, prefix)
        if entry["sample_key"] in seen_samples:
            raise ValueError(f"Duplicate review sample: {entry['sample_key']}")
        seen_samples.add(entry["sample_key"])
    with open(path, "w", newline="", encoding="utf-8") as target:
        writer = csv.writer(target)
        writer.writerow(sheet)
        for number, entry in enumerate(entries, 1):
            entry["review_id"] = f"{prefix}{number:04d}"
            writer.writerow([entry.get(column, "") for column in sheet])
            key[entry["review_id"]] = {field: entry.get(field, "") for field in hidden}
    return key


def read_verdicts(path, vocabulary, prefix):
    """Import verdicts by stable sample key, rejecting duplicate IDs or samples.

    A returned verdict is bound to the visible row that carries it: the sample key
    must be reproduced from repository, path, type and window (or from run_id for
    a run). This stops a verdict on workflow A from being counted for workflow B.
    """
    if path is None:
        return {}
    verdicts = {}
    review_ids = set()
    fields = ("run_id",) if prefix == "R" else (
        "repo_id", "workflow_path", "type", "window_start_week_utc", "window_end_week_utc")
    with open(path, newline="", encoding="utf-8-sig") as source:  # Excel writes a byte-order mark
        for line, row in enumerate(csv.DictReader(source), 2):
            verdict = (row.get("verdict") or "").strip()
            if not verdict:
                continue
            if verdict not in vocabulary:
                raise ValueError(f"Unknown verdict {verdict!r} on line {line} of {Path(path).name}")
            sample = (row.get("sample_key") or "").strip()
            review_id = (row.get("review_id") or "").strip()
            if not sample:
                raise ValueError(f"Verdict on line {line} of {Path(path).name} lacks sample_key")
            missing = [name for name in fields if not (row.get(name) or "").strip()]
            if missing:
                raise ValueError(f"Verdict on line {line} of {Path(path).name} lacks {missing}")
            identity = verdict_identity(row, prefix)
            if identity != sample:
                raise ValueError(f"Verdict on line {line} of {Path(path).name} binds sample_key "
                                 f"{sample!r} to visible fields {identity!r}")
            if sample in verdicts:
                raise ValueError(f"Duplicate sample_key {sample!r} on line {line} of {Path(path).name}")
            if review_id:
                if review_id in review_ids:
                    raise ValueError(f"Duplicate review_id {review_id!r} on line {line} of {Path(path).name}")
                review_ids.add(review_id)
            verdicts[sample] = verdict
    return verdicts


def wilson(positive, reviewed, z=1.96):
    """95% Wilson score interval of a proportion; it holds for small and extreme samples."""
    if not reviewed:
        return None
    share = positive / reviewed
    scale = z * z / reviewed
    centre = (share + scale / 2) / (1 + scale)
    half = z * math.sqrt(share * (1 - share) / reviewed + scale / (4 * reviewed)) / (1 + scale)
    return [round(max(0.0, centre - half), 4), round(min(1.0, centre + half), 4)]


def reviewed(key, verdicts, vocabulary, groups):
    if not verdicts:
        return {"status": "awaiting_verdicts"}
    by_sample = {meta["sample_key"]: meta for meta in key.values()}
    unknown = sorted(set(verdicts) - set(by_sample))
    if unknown:
        raise ValueError(f"Verdicts name samples that are not in the sheet: {unknown[:5]}")
    result = {"status": "reviewed" if len(verdicts) == len(by_sample) else "partial"}
    for group in groups:
        judged = [verdicts[meta["sample_key"]] for meta in key.values()
                  if meta["group"] == group and meta["sample_key"] in verdicts]
        positive = sum(vocabulary[verdict] for verdict in judged)
        judgeable = [verdict for verdict in judged if verdict != "insufficient_evidence"]
        judgeable_positive = sum(vocabulary[verdict] for verdict in judgeable)
        result[group] = {"sampled": sum(meta["group"] == group for meta in key.values()),
                         "reviewed": len(judged), "positive": positive,
                         "counts": dict(sorted(Counter(judged).items())),
                         "share": round(positive / len(judged), 4) if judged else None,
                         "wilson_95": wilson(positive, len(judged)),
                         "judgeable": {"reviewed": len(judgeable), "positive": judgeable_positive,
                                       "share": round(judgeable_positive / len(judgeable), 4)
                                       if judgeable else None,
                                       "wilson_95": wilson(judgeable_positive, len(judgeable))}}
    shares = [result[group]["share"] for group in groups]
    result["difference"] = round(shares[0] - shares[1], 4) if None not in shares else None
    judgeable_shares = [result[group]["judgeable"]["share"] for group in groups]
    result["judgeable_difference"] = (round(judgeable_shares[0] - judgeable_shares[1], 4)
                                      if None not in judgeable_shares else None)
    controls = [meta for meta in key.values() if meta["group"] == groups[1]]
    if controls and all("control_source" in meta for meta in controls):
        result["control_by_source"] = {
            source: {"reviewed": sum(1 for meta in key.values()
                                     if meta["group"] == groups[1] and meta["control_source"] == source
                                     and meta["sample_key"] in verdicts),
                     "positive": sum(vocabulary[verdicts[meta["sample_key"]]] for meta in key.values()
                                     if meta["group"] == groups[1] and meta["control_source"] == source
                                     and meta["sample_key"] in verdicts)}
            for source in sorted({meta["control_source"] for meta in controls})}
    return result


def acceptance_status(entries, run_entries, verdicts, scores_given):
    """Distinguish a review bootstrap from a fully reviewed formal acceptance."""
    interval_keys = {sample_key(entry, "I") for entry in entries}
    run_keys = {sample_key(entry, "R") for entry in run_entries or ()}
    interval_done = interval_keys & set(verdicts["intervals"])
    run_done = run_keys & set(verdicts["runs"])
    if not interval_done and not run_done:
        return "awaiting_review"
    if (scores_given and run_keys and interval_keys
            and interval_done == interval_keys and run_done == run_keys):
        return "success"
    return "partial"


def review_limitations(entries, review_result, sampling=None):
    """Explicit sampling limitations for the interval review."""
    controls = [entry for entry in entries if entry["group"] == "control"]
    flagged = [entry for entry in entries if entry["group"] == "flagged"]
    flagged_by_key = {sample_key(entry, "I"): entry for entry in flagged}
    spans = {}
    for entry in controls:
        spans.setdefault((entry["repo_id"], entry["workflow_path"]), []).append(
            (week_number(date.fromisoformat(entry["window_start_week_utc"])),
             week_number(date.fromisoformat(entry["window_end_week_utc"]))))
    overlapping_pairs = 0
    for workflow_spans in spans.values():
        for index, left in enumerate(workflow_spans):
            overlapping_pairs += sum(spans_overlap(left, right) for right in workflow_spans[index + 1:])
    flagged_lengths = Counter(entry["length_weeks"] for entry in flagged)
    control_lengths = Counter(entry["length_weeks"] for entry in controls)
    excess = sum(max(0, count - flagged_lengths[length]) for length, count in control_lengths.items())
    pair_length_mismatches = sum(
        entry["length_weeks"] != flagged_by_key[entry["pair_id"]]["length_weeks"]
        for entry in controls if entry.get("pair_id") in flagged_by_key)
    unmatched = sum((sampling or {}).get("unavailable_by_type", {}).values())
    workflow_count = len(spans)
    repeated = len(controls) - workflow_count
    note = ("Wilson intervals assume independent samples; "
            + ("no control windows overlap, " if overlapping_pairs == 0
               else f"{overlapping_pairs} control pairs overlap, ")
            + "but repeated control workflows and unmatched or unequal-length slots remain limitations.")
    return {
        "insufficient_controls": review_result.get("control", {}).get("counts", {}).get("insufficient_evidence", 0),
        "unmatched_controls": unmatched,
        "control_samples": len(controls),
        "control_workflows": workflow_count,
        "repeated_control_workflows": repeated,
        "overlapping_control_pairs": overlapping_pairs,
        "pair_length_mismatches": pair_length_mismatches,
        "control_lengths_exceeding_flagged": excess,
        "note": note,
    }


def evaluation_coverage(groups, first, last):
    """Every expected workflow needs a row for every evaluation week.

    ``complete`` and ``before_first_observation`` always count as covered. A
    ``partial`` week is also covered when it carries at least one run: it is real
    activity for a workflow first appearing mid-window. ``partial`` with no runs,
    ``unknown`` and a missing row do not cover the evaluation.
    """
    def covered(state, count):
        return state in ("complete", "before_first_observation") or (
            state == "partial" and count is not None and count > 0)

    missing_last, bad_last, bad_weeks = [], [], []
    missing_weeks = complete_last = 0
    for key, rows in groups.items():
        states = {week: (state, count) for week, state, count in rows}
        for week in range(first, last + 1):
            state, count = states.get(week, (None, None))
            if state is None:
                missing_weeks += 1
            elif not covered(state, count):
                bad_weeks.append((key, week, state, count))
        state, count = states.get(last, (None, None))
        if state is None:
            missing_last.append(key)
        elif not covered(state, count):
            bad_last.append((key, state, count))
        if state == "complete":
            complete_last += 1
    return {
        "workflows": len(groups), "expected_week_cells": len(groups) * (last - first + 1),
        "missing_week_cells": missing_weeks, "missing_last_week": len(missing_last),
        "bad_week_cells": len(bad_weeks), "bad_last_state": len(bad_last),
        "complete_at_last_week": complete_last,
        "first_missing_last_week": [list(key) for key in missing_last[:5]],
        "first_bad_week": [{"repo_id": key[0], "workflow_path": key[1],
                            "week_utc": week_date(week).isoformat(), "state": state,
                            "run_count": count}
                           for key, week, state, count in bad_weeks[:5]],
        "first_bad_last_state": [{"repo_id": key[0], "workflow_path": key[1],
                                  "state": state, "run_count": count}
                                 for key, state, count in bad_last[:5]],
    }


def panel_bounds(groups):
    return (min(rows[0][0] for rows in groups.values()),
            max(rows[-1][0] for rows in groups.values()))


def p03_evidence(source, inventory, expected_report=None):
    """Bind the P03 weekly panel and as-of table to the accepted P03 batch.

    With an acceptance report, both digests and the batch token are checked against
    it. A manifest alone is enough only when it records both digests. T02 must have
    verified the same batch before T03 may report acceptance.
    """
    path = Path(source).resolve()
    folder = path if path.is_dir() else path.parent
    week = inventory[0]
    manifest_path = folder / "manifest.json"
    manifest = json.loads(manifest_path.read_text(encoding="utf-8")) if manifest_path.is_file() else None
    report = None
    report_path = None
    if expected_report is not None:
        report_path = Path(expected_report).resolve()
        if not report_path.is_file():
            raise ValueError(f"Expected P03 acceptance report not found: {report_path}")
        report = json.loads(report_path.read_text(encoding="utf-8"))
    batch = reference = p02 = None
    if manifest is not None:
        if manifest.get("status") != "success":
            raise ValueError("P03 batch manifest is not successful")
        batch = manifest.get("batch_id")
        if not batch:
            raise ValueError("P03 manifest records no batch_id")
        reference = "manifest.json"
        p02 = manifest.get("p02_batch")
        recorded = manifest.get("outputs", {}).get(week["path"])
        if recorded is not None:
            if recorded.get("bytes") != week["bytes"]:
                raise ValueError(f"{week['path']} differs from its manifest byte count")
            if "sha256" in recorded:
                if recorded["sha256"] != week["sha256"]:
                    raise ValueError(f"{week['path']} differs from its manifest digest")
            elif report is None:
                raise ValueError(f"P03 manifest records no SHA-256 for {week['path']}; pass --expect-p03")
        elif report is None:
            raise ValueError(f"P03 manifest records no output for {week['path']}; pass --expect-p03")
    if report is not None:
        if report.get("status") != "success":
            raise ValueError("P03 acceptance report is not successful")
        reported = report.get("p03_batch")
        if not reported:
            raise ValueError("P03 acceptance report records no p03_batch")
        if batch is not None and batch != reported:
            raise ValueError("P03 manifest batch_id differs from the acceptance report p03_batch")
        batch, reference = reported, report_path.name
        p02 = report.get("p02_batch")
        if not p02:
            raise ValueError("P03 acceptance report records no p02_batch")
        if manifest is not None and manifest.get("p02_batch") and manifest["p02_batch"] != p02:
            raise ValueError("P03 manifest and acceptance report disagree on the P02 batch")
        for name in (week["path"], ASOF_FILE):
            recorded = report.get("outputs", {}).get(name)
            if recorded is None or "sha256" not in recorded:
                raise ValueError(f"P03 acceptance report records no digest for {name}")
            if name == week["path"] and (recorded["sha256"] != week["sha256"]
                                         or "bytes" not in recorded
                                         or recorded["bytes"] != week["bytes"]):
                raise ValueError(f"{week['path']} differs from the acceptance report digest")
        asof_record = report["outputs"][ASOF_FILE]
    elif manifest is not None:
        asof_record = manifest.get("outputs", {}).get(ASOF_FILE)
        if asof_record is None or "sha256" not in asof_record:
            raise ValueError("P03 manifest records no workflow_asof digest; pass --expect-p03")
    else:
        raise ValueError("P03 batch manifest not found; pass --expect-p03 with the accepted report")
    if manifest is not None and report is not None:
        for name in (week["path"], ASOF_FILE):
            shared = manifest.get("outputs", {}).get(name)
            recorded = report["outputs"][name]
            if shared:
                for field in ("rows", "bytes"):
                    if field in shared and shared[field] != recorded.get(field):
                        raise ValueError(f"P03 manifest and report disagree on {name} {field}")
                if shared.get("sha256") and shared["sha256"] != recorded["sha256"]:
                    raise ValueError(f"P03 manifest and report disagree on {name} sha256")
    asof_file = folder / ASOF_FILE
    if not asof_file.is_file():
        raise ValueError(f"workflow_asof not found: {asof_file}")
    actual = {"path": ASOF_FILE, "bytes": asof_file.stat().st_size, "sha256": sha256_file(asof_file)}
    if asof_record["sha256"] != actual["sha256"]:
        raise ValueError("workflow_asof differs from the P03 accepted digest")
    if "bytes" in asof_record and asof_record["bytes"] != actual["bytes"]:
        raise ValueError("workflow_asof differs from the P03 accepted byte count")
    return {"p03_batch": batch, "verified": True, "reference": reference, "p02_batch": p02,
            "workflow_week": {"path": week["path"], "bytes": week["bytes"], "sha256": week["sha256"]},
            "workflow_asof": actual}


def asof_check(source, groups, first):
    """P03's as-of table at the evaluation start must be complete and agree with weeks.

    A missing file is an error for a formal backtest. Keys must be unique, every
    workflow with prior runs must be present, and no unexpected key may appear.
    """
    folder = Path(source).resolve()
    file = folder / ASOF_FILE if folder.is_dir() else folder.parent / ASOF_FILE
    if not file.is_file():
        raise ValueError(f"workflow_asof not found: {file}")
    cutoff = week_date(first).isoformat()
    table = pq.read_table(file, columns=["repo_id", "workflow_path", "cutoff_id", "n_prior_runs", "has_prior_runs"])
    table = table.filter(pc.equal(table["cutoff_id"], cutoff))
    if not table.num_rows:
        raise ValueError(f"workflow_asof has no rows at {cutoff}")
    rows = table.to_pylist()
    keys = [(row["repo_id"], row["workflow_path"]) for row in rows]
    duplicates = len(keys) - len(set(keys))
    actual = set(keys)
    expected = {key for key, weeks in groups.items()
                if any(week < first and count is not None and count > 0 for week, _, count in weeks)}
    missing = len(expected - actual)
    extra = len(actual - expected)
    mismatched = 0
    for row in rows:
        runs = sum(count for week, _, count in groups.get((row["repo_id"], row["workflow_path"]), [])
                   if week < first and count is not None)
        mismatched += runs != row["n_prior_runs"] or (runs > 0) != row["has_prior_runs"]
    return {"status": "checked", "sha256": sha256_file(file), "cutoff_id": cutoff,
            "workflows_with_prior_runs": len(actual), "expected_workflows": len(expected),
            "duplicates": duplicates, "missing": missing, "extra": extra, "mismatches": mismatched}


# -------------------------------------------------------------------- driver

def prepare(p03_batch, lifecycle_batch, output_root, run_scores=None, interval_verdicts=None,
            run_verdicts=None, baseline_end=None, evaluation_start=None, expected_p02_batch=None,
            previous_interval_review=None, previous_interval_key=None, expected_p03_report=None):
    windows = resolve_windows(baseline_end, evaluation_start)
    starts = {name: week_number(span[0]) for name, span in windows.items()}
    stops = {name: week_number(span[1]) for name, span in windows.items()}
    groups, inventory = read_panel(p03_batch)
    delivered = json.loads((Path(lifecycle_batch) / "manifest.json").read_text(encoding="utf-8"))
    if (delivered.get("status") != "success" or delivered.get("task") != "P05-T02"
            or delivered.get("inputs") != inventory or delivered.get("count_column") != "run_count"
            or delivered.get("config_sha256") != config_digest(FROZEN_CONFIG)):
        raise ValueError("Lifecycle batch was not built from this panel with the frozen configuration")
    found, _ = scan(groups)
    if not pq.read_table(Path(lifecycle_batch) / INTERVAL_FILE).equals(intervals_to_table(found)):
        raise ValueError("Stored lifecycle intervals differ from a fresh run")
    first = starts["evaluation"]
    panel_last = last_complete_week(groups)
    panel_first, panel_final = panel_bounds(groups)
    last = stops["evaluation"] - 1  # final complete week of the evaluation window
    coverage = evaluation_coverage(groups, first, last)
    if (coverage["missing_week_cells"] or coverage["missing_last_week"] or coverage["bad_week_cells"]
            or coverage["bad_last_state"] or not coverage["complete_at_last_week"] or last > panel_last):
        raise ValueError("The evaluation period is not fully observed through its last complete week")
    upstream = delivered.get("upstream") or {}
    if upstream.get("verified") is not True:
        raise ValueError("Lifecycle batch has no verified P03 upstream evidence")
    if not upstream.get("p03_batch"):
        raise ValueError("Lifecycle batch records no P03 batch token")
    p03 = p03_evidence(p03_batch, inventory, expected_p03_report)
    if p03["p03_batch"] != upstream["p03_batch"]:
        raise ValueError("Lifecycle batch and this P03 input name different P03 batches")
    if not p03["p02_batch"]:
        raise ValueError("P03 upstream records no P02 batch")
    if upstream.get("p02_batch") != p03["p02_batch"]:
        raise ValueError("Lifecycle batch and this P03 input name different P02 batches")
    if p03["workflow_week"]["sha256"] != inventory[0]["sha256"]:
        raise ValueError("P03 weekly panel digest differs from the verified upstream batch")
    p03_report = None
    if expected_p03_report is not None:
        report_path = Path(expected_p03_report).resolve()
        p03_report = {"file": report_path.name, "sha256": normalized_sha256_file(report_path)}
    full = {key_of(repo, workflow, row): row for repo, workflow, row in found if row["alarm"] is not None}

    tuning = tune()
    week_replay = replay(groups, found, first, last)
    cut_checks = [truncated_run(groups, full, starts[name]) for name in ("tuning", "evaluation")]
    asof = asof_check(p03_batch, groups, first)
    if asof["sha256"] != p03["workflow_asof"]["sha256"]:
        raise ValueError("workflow_asof differs from the verified P03 accepted digest")
    pinned = None
    pinned_evidence = None
    if previous_interval_review is not None or previous_interval_key is not None:
        if previous_interval_review is None or previous_interval_key is None:
            raise ValueError("Previous interval review and key must be given together")
        pinned = load_previous_sample(previous_interval_review, previous_interval_key)
        pinned_evidence = {"review": {"file": Path(previous_interval_review).name,
                                      "sha256": sha256_file(previous_interval_review)},
                           "key": {"file": Path(previous_interval_key).name,
                                   "sha256": sha256_file(previous_interval_key)}}
    entries, sampling = sample_intervals(groups, found, first, last, SEED, per_type=REVIEW_PER_TYPE,
                                         pinned=pinned)
    verdicts = {name: read_verdicts(path, VERDICTS[name], "I" if name == "intervals" else "R")
                for name, path in (("intervals", interval_verdicts), ("runs", run_verdicts))}
    review_runs, scores = None, None
    if run_scores is not None:
        table, scores = load_run_scores(run_scores, expected_p02_batch)
        if scores["manifest"] is None:
            raise ValueError("P05-T01 scores have no manifest; cannot verify their P02 batch")
        if scores["manifest"]["p02_batch"] != p03["p02_batch"]:
            raise ValueError("P05-T01 scores and P03 were built from different P02 batches")
        if not valid_sha256(scores["manifest"].get("scorer_sha256")):
            raise ValueError("P05-T01 score manifest has no valid scorer_sha256")
        review_runs, run_sampling = sample_runs(table, windows["evaluation"], SEED + 1, size=RUN_REVIEW)

    for entry in entries:
        entry["verdict"] = verdicts["intervals"].get(sample_key(entry, "I"), entry.get("verdict", ""))
    if review_runs is not None:
        for entry in review_runs:
            entry["verdict"] = verdicts["runs"].get(sample_key(entry, "R"), entry.get("verdict", ""))
    files = BASE_FILES + (RUN_FILES if review_runs is not None else ())
    verdict_digests = {name: {"file": path.name, "sha256": sha256_file(path)} if path else None
                       for name, path in (("intervals", interval_verdicts), ("runs", run_verdicts))}
    control_rows = [entry for entry in entries if entry["group"] == "control"]
    control_bounds_ok = all(
        week_number(date.fromisoformat(entry["window_start_week_utc"])) >= first
        and week_number(date.fromisoformat(entry["window_end_week_utc"])) <= last
        for entry in control_rows)
    checks = [
        {"name": "evaluation_window_inside_the_panel",
         "ok": panel_first <= first and panel_final >= last and last <= panel_last,
         "detail": {"panel_first": week_date(panel_first).isoformat(),
                    "panel_final": week_date(panel_final).isoformat(),
                    "evaluation_first": week_date(first).isoformat(),
                    "last_complete_week": week_date(last).isoformat(),
                    "panel_last_complete": week_date(panel_last).isoformat()}},
        {"name": "tuning_keeps_frozen_config", "ok": tuning["selected_config"] == FROZEN_CONFIG,
         "detail": {"reason": tuning["reason"]}},
        {"name": "week_by_week_replay", "ok": week_replay["mismatches"] == 0,
         "detail": {"alarms": week_replay["alarms"], "mismatches": week_replay["mismatches"]}},
        {"name": "data_cut_at_window_ends", "ok": all(check["mismatches"] == 0 for check in cut_checks),
         "detail": {check["cutoff_week_utc"]: check["mismatches"] for check in cut_checks}},
        {"name": "p02_batch_consistent",
         "ok": p03["p02_batch"] is not None and (scores is None or
                                                 scores["manifest"]["p02_batch"] == p03["p02_batch"]),
         "detail": {"p03": p03["p02_batch"],
                    "t01": None if scores is None else scores["manifest"]["p02_batch"]}},
        {"name": "p03_upstream_chain",
         "ok": p03["verified"] and p03["p03_batch"] == upstream["p03_batch"]
         and p03["workflow_week"]["sha256"] == inventory[0]["sha256"],
         "detail": {"p03_batch": p03["p03_batch"], "reference": p03["reference"],
                    "workflow_week": p03["workflow_week"]["sha256"],
                    "workflow_asof": p03["workflow_asof"]["sha256"]}},
        {"name": "asof_complete_and_agrees_with_weeks",
         "ok": asof["duplicates"] == 0 and asof["missing"] == 0 and asof["extra"] == 0
         and asof["mismatches"] == 0 and asof["expected_workflows"] == asof["workflows_with_prior_runs"]
         and asof["sha256"] == p03["workflow_asof"]["sha256"],
         "detail": {"status": asof["status"], "sha256": asof["sha256"],
                    "workflows": asof["workflows_with_prior_runs"],
                    "expected": asof["expected_workflows"], "duplicates": asof["duplicates"],
                    "missing": asof["missing"], "extra": asof["extra"], "mismatches": asof["mismatches"]}},
        {"name": "control_windows_inside_evaluation", "ok": control_bounds_ok,
         "detail": {"controls": len(control_rows),
                    "unavailable": sampling.get("control_unavailable", {}),
                    "pair_replaced": sampling.get("pinned_pair_replaced", {})}},
        {"name": "evaluation_window_fully_observed",
         "ok": coverage["missing_week_cells"] == 0 and coverage["missing_last_week"] == 0
         and coverage["bad_week_cells"] == 0 and coverage["bad_last_state"] == 0
         and coverage["complete_at_last_week"] > 0 and last <= panel_last,
         "detail": coverage},
    ]
    failed = [check["name"] for check in checks if not check["ok"]]
    if failed:
        raise ValueError(f"Backtest checks failed: {failed}")

    def build(staging):
        interval_key = write_review(staging / "review_intervals.csv", entries, INTERVAL_SHEET, INTERVAL_KEY, "I")
        write_json(staging / "review_intervals_key.json", {"seed": SEED, "review_id": interval_key})
        interval_review = reviewed(interval_key, verdicts["intervals"], VERDICTS["intervals"],
                                   GROUPS["intervals"])
        interval_review["primary_comparison"] = "judgeable"
        interval_review["limitations"] = review_limitations(entries, interval_review, sampling)
        reviews = {"per_type": REVIEW_PER_TYPE, "runs": RUN_REVIEW, **sampling,
                   "intervals": interval_review}
        if review_runs is not None:
            run_key = write_review(staging / "review_runs.csv", review_runs, RUN_SHEET, RUN_KEY, "R")
            write_json(staging / "review_runs_key.json", {"seed": SEED + 1, "review_id": run_key})
            reviews["runs"] = {**run_sampling, **reviewed(run_key, verdicts["runs"], VERDICTS["runs"],
                                                         GROUPS["runs"])}
        else:
            reviews["runs"] = {"status": "not_run", "reason": "no --run-scores given: P05-T01 scores are required"}
        status = acceptance_status(entries, review_runs, verdicts, scores is not None)
        write_json(staging / "tuning.json", tuning)
        return ({name: {"bytes": (staging / name).stat().st_size,
                        "sha256": sha256_file(staging / name)} for name in files},
                {"task": "P05-T03", "evaluation_round": EVALUATION_ROUND, "seed": SEED,
                 "acceptance_status": status,
                 "upstream": {"p03_batch": delivered["upstream"]["p03_batch"],
                              "p02_batch": p03["p02_batch"],
                              "verified": delivered["upstream"]["verified"],
                              "p03_reference": p03["reference"], "p03_report": p03_report,
                              "lifecycle_batch": delivered["batch_id"]},
                 "inputs": {"workflow_week": inventory[0], "p03": p03,
                            "p02": {"p03": p03["p02_batch"],
                                    "t01": None if scores is None else scores["manifest"]["p02_batch"]},
                            "workflow_asof": {"path": ASOF_FILE, "sha256": p03["workflow_asof"]["sha256"]},
                            "run_scores": scores, "lifecycle_intervals": delivered["outputs"][INTERVAL_FILE],
                            "previous_interval_sample": pinned_evidence, "verdicts": verdict_digests},
                 "config": FROZEN_CONFIG, "config_sha256": config_digest(FROZEN_CONFIG),
                 "code_sha256": code_digests(), "review_sizes": {"intervals_per_type": REVIEW_PER_TYPE,
                                                                 "runs": RUN_REVIEW},
                 "windows": {name: {"start": span[0].isoformat(), "end_exclusive": span[1].isoformat(),
                                    "weeks": stops[name] - starts[name]} for name, span in windows.items()},
                 "tuning": tuning, "synthetic": benchmark(FROZEN_CONFIG),
                 "replay": week_replay, "data_cut_checks": cut_checks,
                 "evaluation_window": evaluation_window(found, first, last),
                 "alarms_per_window": alarms_per_window(found, windows),
                 "low_support": low_support(groups, found, first, last),
                 "truncation": truncation(found, first, last),
                 "sensitivity": sensitivity(groups, found, first, last, p03_batch),
                 "review": reviews, "asof": asof, "checks": checks,
                 "environment": {"python": platform.python_version(), "pyarrow": pa.__version__,
                                 "numpy": np.__version__, "platform": platform.platform()}})

    score_identity = None if scores is None else {"sha256": scores["sha256"], "manifest": scores["manifest"]}
    fingerprint = {"inputs": {"workflow_week": inventory[0]["sha256"], "workflow_asof": p03["workflow_asof"]["sha256"],
                              "run_scores": score_identity, "p03": p03, "p03_report": p03_report},
                   "lifecycle_batch": delivered["batch_id"], "config_sha256": config_digest(FROZEN_CONFIG),
                   "code": code_digests(), "seed": SEED, "windows": {name: list(map(str, span))
                                                                        for name, span in windows.items()},
                   "verdicts": verdict_digests, "previous_sample": pinned_evidence,
                   "evaluation_round": EVALUATION_ROUND}
    batch_id = "p05-backtest-" + hashlib.sha256(json.dumps(fingerprint, sort_keys=True).encode()).hexdigest()
    target, reused = publish(output_root, batch_id, files, build)
    if reused:
        manifest = json.loads((target / "manifest.json").read_text(encoding="utf-8"))
        for name in files:
            recorded = manifest.get("outputs", {}).get(name, {})
            if recorded.get("sha256") != sha256_file(target / name) or recorded.get("bytes") != (target / name).stat().st_size:
                raise ValueError(f"Stored T03 output differs from its manifest: {name}")
        recorded_scores = (manifest.get("inputs") or {}).get("run_scores") or {}
        recorded_identity = {"sha256": recorded_scores.get("sha256"),
                             "manifest": recorded_scores.get("manifest")}
        if (scores is None and recorded_scores) or (scores is not None and recorded_identity != score_identity):
            raise ValueError("Stored T03 batch records a different run-score identity")
    return target, reused


def main():
    parser = argparse.ArgumentParser(description=__doc__,
                                     formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--p03-batch", required=True, type=Path,
                        help="P03 batch directory or its workflow_week.parquet")
    parser.add_argument("--lifecycle-batch", required=True, type=Path, help="batch written by lifecycle_pipeline")
    parser.add_argument("--output-root", required=True, type=Path)
    parser.add_argument("--run-scores", type=Path, help="P05-T01 batch directory or its run_scores Parquet dataset")
    parser.add_argument("--interval-verdicts", type=Path, help="review_intervals.csv with the verdict column filled")
    parser.add_argument("--run-verdicts", type=Path, help="review_runs.csv with the verdict column filled")
    parser.add_argument("--expect-p02-batch", help="expected P02 batch token recorded in the P05-T01 score manifest")
    parser.add_argument("--expect-p03", type=Path,
                        help="accepted P03 report JSON whose week and as-of digests this run must match")
    parser.add_argument("--previous-interval-review", type=Path,
                        help="previous review_intervals.csv, to keep unchanged samples during a revision")
    parser.add_argument("--previous-interval-key", type=Path,
                        help="previous review_intervals_key.json, paired with --previous-interval-review")
    parser.add_argument("--baseline-end", help="first tuning week, a Monday (default 2026-03-30)")
    parser.add_argument("--evaluation-start", help="first evaluation week, a Monday (default 2026-06-29)")
    parser.add_argument("--report", type=Path, help="write the acceptance JSON here")
    args = parser.parse_args()
    try:
        target, reused = prepare(args.p03_batch, args.lifecycle_batch, args.output_root, args.run_scores,
                                 args.interval_verdicts, args.run_verdicts, args.baseline_end,
                                 args.evaluation_start, args.expect_p02_batch,
                                 args.previous_interval_review, args.previous_interval_key,
                                 args.expect_p03)
        fields = json.loads((target / "manifest.json").read_text(encoding="utf-8"))
    except (OSError, ValueError, KeyError) as exc:
        parser.exit(1, f"P05-T03: {exc}\n")
    status = fields["acceptance_status"]
    if args.report and args.report.name == "p05_t03_acceptance.json" and status != "success":
        parser.exit(1, "P05-T03: a formal acceptance report requires completed interval and run reviews\n")
    result = {name: fields[name] for name in fields
              if name not in ("outputs", "completed_at_utc", "status", "acceptance_status")}
    if args.report:
        args.report.parent.mkdir(parents=True, exist_ok=True)
        write_json(args.report, {"status": status, "acceptance_status": status, **result})
    print(json.dumps({"batch_id": target.name, "batch_dir": str(target), "reused": reused,
                      "evaluation_window": result["evaluation_window"]["alarms"]}))


if __name__ == "__main__":
    main()
