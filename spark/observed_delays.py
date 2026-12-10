"""Batch-match MBTA LAMP bus arrivals to archived GTFS stop times."""

import argparse
import json
import sys
from datetime import date, datetime, timezone
from pathlib import Path

from pyspark.sql import functions as F

if __package__ in (None, ""):
    sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from spark.storage import replace_hudi_scope, session, storage_root, upsert_hudi

SILVER_OBSERVED = "silver/mbta_observed_stop_delays_v1"
GOLD_OBSERVED_COVERAGE = "gold/mbta_observed_coverage_v1"
STOP_VISIT = ["trip_id", "stop_id", "stop_sequence"]
AGENCY_TIMEZONE = "America/New_York"


def select_arrivals(lamp, service_date, route_id):
    return (
        lamp.where((F.col("service_date") == F.lit(service_date)) & (F.col("route_id") == route_id))
        .select(
            "service_date", "route_id", "stop_id",
            F.col("trip_id_gtfs").alias("trip_id"),
            F.col("gtfs_stop_sequence").cast("long").alias("stop_sequence"),
            F.col("tm_actual_arrival_dt").alias("actual_arrival_at"),
        )
        .withColumn(
            "status",
            F.when(F.col("actual_arrival_at").isNull(), "missing_actual_arrival")
            .when(
                F.col("trip_id").isNull() | (F.trim("trip_id") == "")
                | F.col("stop_id").isNull() | (F.trim("stop_id") == "")
                | F.col("stop_sequence").isNull() | (F.col("stop_sequence") < 0),
                "missing_gtfs_identity",
            )
            .otherwise("candidate"),
        )
    )


def match_arrivals(arrivals, archive, service_date):
    """Return one classified row per candidate visit with UTC timestamps."""
    archive_date = int(service_date.strftime("%Y%m%d"))
    clock = F.split("arrival_time", ":")
    schedules = (
        archive.where(F.lit(archive_date).between(F.col("gtfs_active_date"), F.col("gtfs_end_date")))
        .where(F.col("arrival_time").rlike(r"^[0-9]{1,5}:[0-5][0-9]:[0-5][0-9]$"))
        .withColumn(
            "_arrival_seconds",
            clock[0].cast("long") * 3600 + clock[1].cast("long") * 60 + clock[2].cast("long"),
        )
        .groupBy(*STOP_VISIT)
        .agg(
            F.min("_arrival_seconds").alias("_arrival_seconds"),
            F.max("_arrival_seconds").alias("_latest_arrival_seconds"),
        )
    )
    visits = (
        arrivals.where(F.col("status") == "candidate")
        .groupBy("service_date", "route_id", *STOP_VISIT)
        .agg(
            F.min("actual_arrival_at").alias("actual_arrival_at"),
            F.max("actual_arrival_at").alias("_latest_actual_arrival_at"),
        )
        .join(schedules, STOP_VISIT, "left")
    )
    # GTFS times are measured from local noon minus 12 hours on the service day.
    # This preserves both times past midnight and the GTFS DST convention.
    local_noon = F.to_timestamp(F.concat(F.col("service_date"), F.lit(" 12:00:00")))
    noon_utc = F.to_utc_timestamp(local_noon, AGENCY_TIMEZONE)
    return (
        visits.withColumn(
            "status",
            F.when(F.col("actual_arrival_at") != F.col("_latest_actual_arrival_at"), "conflicting_actual_arrival")
            .when(F.col("_arrival_seconds").isNull(), "unmatched_schedule")
            .when(F.col("_arrival_seconds") != F.col("_latest_arrival_seconds"), "conflicting_schedule")
            .otherwise("matched"),
        )
        .withColumn(
            "scheduled_arrival_at",
            F.when(
                F.col("status") == "matched",
                F.timestamp_seconds(F.unix_seconds(noon_utc) - 43200 + F.col("_arrival_seconds")),
            ),
        )
        .withColumn(
            "delay_seconds",
            ((F.unix_micros("actual_arrival_at") - F.unix_micros("scheduled_arrival_at")) / 1_000_000).cast("long"),
        )
    )


def write_coverage(spark, root, service_date, route_id, input_counts, visit_counts, computed_at):
    coverage = spark.range(1).select(
        F.lit(service_date).alias("service_date"),
        F.lit(route_id).alias("route_id"),
        F.lit(sum(input_counts.values())).cast("long").alias("input_arrival_record_count"),
        F.lit(input_counts.get("missing_actual_arrival", 0)).cast("long").alias("missing_actual_arrival_count"),
        F.lit(input_counts.get("missing_gtfs_identity", 0)).cast("long").alias("missing_gtfs_identity_count"),
        F.lit(input_counts.get("candidate", 0)).cast("long").alias("candidate_arrival_record_count"),
        F.lit(sum(visit_counts.values())).cast("long").alias("candidate_visit_count"),
        F.lit(visit_counts.get("matched", 0)).cast("long").alias("matched_visit_count"),
        F.lit(visit_counts.get("unmatched_schedule", 0)).cast("long").alias("unmatched_schedule_count"),
        F.lit(visit_counts.get("conflicting_actual_arrival", 0)).cast("long").alias("conflicting_actual_arrival_count"),
        F.lit(visit_counts.get("conflicting_schedule", 0)).cast("long").alias("conflicting_schedule_count"),
        F.lit(computed_at).alias("computed_at"),
    ).withColumn("coverage_id", F.sha2(F.to_json(F.struct("service_date", "route_id")), 256))
    upsert_hudi(coverage, root, GOLD_OBSERVED_COVERAGE, key="coverage_id", ordering="computed_at")


def run_batch(spark, root, arrivals_path, archive_path, service_date, route_id):
    arrivals = select_arrivals(spark.read.parquet(arrivals_path), service_date, route_id).persist()
    try:
        input_counts = {row.status: row["count"] for row in arrivals.groupBy("status").count().collect()}
        archive = spark.read.parquet(archive_path)
        visits = match_arrivals(arrivals, archive, service_date).persist()
        try:
            visit_counts = {row.status: row["count"] for row in visits.groupBy("status").count().collect()}
            print(json.dumps({
                "service_date": service_date.isoformat(),
                "route_id": route_id,
                "arrival_rows": input_counts,
                "stop_visits": visit_counts,
            }, sort_keys=True), flush=True)
            if not visit_counts.get("matched"):
                raise ValueError("No observed arrivals matched the requested GTFS timetable")

            computed_at = datetime.now(timezone.utc)
            silver = visits.where(F.col("status") == "matched").select(
                F.sha2(F.to_json(F.struct("service_date", "route_id", *STOP_VISIT)), 256).alias("stop_key"),
                "service_date", "route_id", *STOP_VISIT,
                "actual_arrival_at", "scheduled_arrival_at", "delay_seconds",
                F.lit(computed_at).alias("computed_at"),
            )
            scope = (F.col("service_date") == F.lit(service_date)) & (F.col("route_id") == route_id)
            replace_hudi_scope(silver, root, SILVER_OBSERVED, key="stop_key", scope=scope, computed_at=computed_at)
            write_coverage(spark, root, service_date, route_id, input_counts, visit_counts, computed_at)
        finally:
            visits.unpersist()
    finally:
        arrivals.unpersist()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--arrivals", required=True, help="LAMP bus_vehicle_events Parquet path")
    parser.add_argument("--gtfs-stop-times", required=True, help="LAMP GTFS archive stop_times Parquet path")
    parser.add_argument("--service-date", required=True, type=date.fromisoformat, help="MBTA service date (YYYY-MM-DD)")
    parser.add_argument("--route-id", required=True, help="MBTA bus route ID")
    parser.add_argument("--local-root", required=True, type=Path, help="Directory for the local Silver Hudi table")
    args = parser.parse_args()

    root = storage_root(args.local_root)
    spark = session("IL14 historical observed delays", root)
    spark.sparkContext.setLogLevel("WARN")
    try:
        run_batch(spark, root, args.arrivals, args.gtfs_stop_times, args.service_date, args.route_id)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
