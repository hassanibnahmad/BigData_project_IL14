"""Build hourly delay and punctuality metrics from observed MBTA arrivals."""

import argparse
import sys
from datetime import date, datetime, timezone
from pathlib import Path

from pyspark.sql import functions as F

if __package__ in (None, ""):
    sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from spark.observed_delays import SILVER_OBSERVED
from spark.storage import read_hudi_snapshot, replace_hudi_scope, session, storage_root

GOLD_OBSERVED_HOURLY = "gold/mbta_observed_route_hourly_v1"


def aggregate_hours(visits, *, early_tolerance_seconds, late_tolerance_seconds, computed_at):
    delay = F.col("delay_seconds")
    early_bound = -early_tolerance_seconds
    hour_group = ("service_date", "route_id", "hour_start")
    hours = (
        visits.withColumn("hour_start", F.date_trunc("hour", "scheduled_arrival_at"))
        .groupBy(*hour_group)
        .agg(
            F.count("*").alias("matched_visit_count"),
            F.count_if(delay < early_bound).alias("early_visit_count"),
            F.count_if(delay.between(early_bound, late_tolerance_seconds)).alias("on_time_visit_count"),
            F.count_if(delay > late_tolerance_seconds).alias("late_visit_count"),
            F.avg(delay).alias("mean_delay_seconds"),
            F.percentile(delay, [0.5, 0.9]).alias("_delay_percentiles"),
            F.max(delay).alias("max_delay_seconds"),
        )
    )
    return hours.select(
        F.sha2(F.to_json(F.struct(*hour_group)), 256).alias("metric_id"),
        *hour_group,
        "matched_visit_count", "early_visit_count", "on_time_visit_count", "late_visit_count",
        (100.0 * F.col("early_visit_count") / F.col("matched_visit_count")).alias("early_pct"),
        (100.0 * F.col("on_time_visit_count") / F.col("matched_visit_count")).alias("on_time_pct"),
        (100.0 * F.col("late_visit_count") / F.col("matched_visit_count")).alias("late_pct"),
        "mean_delay_seconds",
        F.col("_delay_percentiles")[0].alias("median_delay_seconds"),
        F.col("_delay_percentiles")[1].alias("p90_delay_seconds"),
        "max_delay_seconds",
        F.lit(early_tolerance_seconds).alias("early_tolerance_seconds"),
        F.lit(late_tolerance_seconds).alias("late_tolerance_seconds"),
        F.lit(computed_at).alias("computed_at"),
    )


def refresh_hours(spark, root, *, service_date, route_id, early_tolerance_seconds, late_tolerance_seconds):
    scope = (F.col("service_date") == F.lit(service_date)) & (F.col("route_id") == route_id)
    visits = read_hudi_snapshot(spark, f"{root}/{SILVER_OBSERVED}").where(scope)
    computed_at = datetime.now(timezone.utc)
    hours = aggregate_hours(
        visits, early_tolerance_seconds=early_tolerance_seconds,
        late_tolerance_seconds=late_tolerance_seconds, computed_at=computed_at,
    ).persist()
    try:
        return replace_hudi_scope(
            hours, root, GOLD_OBSERVED_HOURLY, key="metric_id", scope=scope, computed_at=computed_at,
        )
    finally:
        hours.unpersist()


def nonnegative_seconds(text):
    value = int(text)
    if value < 0 or value > 2_147_483_647:
        raise argparse.ArgumentTypeError("Use a nonnegative number of seconds within the 32-bit integer range")
    return value


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--service-date", required=True, type=date.fromisoformat, help="MBTA service date (YYYY-MM-DD)")
    parser.add_argument("--route-id", required=True, help="MBTA bus route ID")
    parser.add_argument("--early-tolerance-seconds", type=nonnegative_seconds, default=60)
    parser.add_argument("--late-tolerance-seconds", type=nonnegative_seconds, default=300)
    parser.add_argument("--local-root", required=True, type=Path, help="Directory with the observed Silver Hudi table")
    args = parser.parse_args()

    root = storage_root(args.local_root)
    spark = session("IL14 observed delay Gold route hours", root)
    spark.sparkContext.setLogLevel("WARN")
    try:
        changed = refresh_hours(
            spark, root, service_date=args.service_date, route_id=args.route_id,
            early_tolerance_seconds=args.early_tolerance_seconds, late_tolerance_seconds=args.late_tolerance_seconds,
        )
        print("Updated observed Gold route hours" if changed else "No observed Gold route hours for this route and date")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
