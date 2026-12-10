"""Reconcile source-file month against actual local start date."""
import calendar
from collections import Counter, defaultdict
from datetime import date


def summarize_calendar(groups, months):
    days = defaultdict(set)
    actual_months = Counter()
    transitions = Counter()
    rows = invalid_start = mismatch = mismatch_end_in_source = outside = 0
    scope = set(months)
    for group in groups:
        source, start_day, end_month, n = (group[k] for k in
                                          ("source_month", "start_day", "end_month", "count"))
        if n <= 0 or source not in scope:
            raise ValueError("Unexpected calendar group")
        rows += n
        if start_day is None:
            invalid_start += n
            continue
        day = date.fromisoformat(start_day)
        actual = day.strftime("%Y%m")
        days[actual].add(day.day)
        actual_months[actual] += n
        transitions[(source, actual)] += n
        if actual != source:
            mismatch += n
            if end_month == source:
                mismatch_end_in_source += n
        if actual not in scope:
            outside += n
    coverage = []
    for month in months:
        expected = calendar.monthrange(int(month[:4]), int(month[4:]))[1]
        missing = sorted(set(range(1, expected + 1)) - days[month])
        coverage.append({"month": month, "calendar_days": expected,
                         "days_with_observed_starts": expected - len(missing),
                         "missing_days": missing,
                         "observed_trips_started": actual_months[month]})
    return {
        "rows": rows, "invalid_start": invalid_start,
        "start_outside_source_month": mismatch,
        "mismatch_end_in_source_month": mismatch_end_in_source,
        "mismatch_end_not_in_source_or_unknown": mismatch - mismatch_end_in_source,
        "starts_outside_analysis_scope": outside,
        "actual_start_month_counts": dict(sorted(actual_months.items())),
        "source_to_start_month": [
            {"source_month": s, "start_month": a, "rows": n}
            for (s, a), n in sorted(transitions.items())],
        "calendar_months": coverage,
        "all_requested_days_have_observed_starts": bool(coverage) and all(
            not item["missing_days"] for item in coverage),
        "external_completeness_verified": False,
        "note": "Observed starts only; boundary spillover from files outside the scope is not verified."
    }


def audit_calendar(df, months):
    from pyspark.sql import functions as F
    groups = (df.select("source_month",
                       F.to_date(F.expr("try_cast(started_at as timestamp_ntz)"))
                       .cast("string").alias("start_day"),
                       F.date_format(F.expr("try_cast(ended_at as timestamp_ntz)"), "yyyyMM")
                       .alias("end_month"))
              .groupBy("source_month", "start_day", "end_month").count().collect())
    return summarize_calendar((row.asDict() for row in groups), months)
