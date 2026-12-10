"""Historical MBTA delay rows built from LAMP vehicle events and GTFS stop times."""

import hashlib
import json
import re
from dataclasses import asdict, dataclass, fields
from pathlib import Path

EVENTS_URL = "https://performancedata.mbta.com/lamp/bus_vehicle_events"
STOP_TIMES_URL = "https://performancedata.mbta.com/lamp/gtfs_archive/2026/stop_times.parquet"
HISTORICAL_COLUMNS = (
    "event_id",
    "dataset_id",
    "kind",
    "trip_id",
    "route_id",
    "stop_id",
    "stop_sequence",
    "service_date",
    "stop_key",
    "event_time",
    "arrival_at",
    "scheduled_arrival_at",
    "delay_seconds",
)


@dataclass(frozen=True)
class HistoricalColumnConfig:
    event_trip_id: str = "trip_id_gtfs"
    event_stop_id: str = "stop_id"
    event_route_id: str = "route_id"
    event_service_date: str = "service_date"
    event_stop_sequence: str = "gtfs_stop_sequence"
    observed_arrival: str = "tm_actual_arrival_dt"
    gtfs_trip_id: str = "trip_id"
    gtfs_stop_id: str = "stop_id"
    gtfs_stop_sequence: str = "stop_sequence"
    scheduled_arrival: str = "arrival_time"
    gtfs_active_date: str = "gtfs_active_date"
    gtfs_end_date: str = "gtfs_end_date"

    def __post_init__(self):
        for field in fields(self):
            value = getattr(self, field.name)
            if not isinstance(value, str) or not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", value):
                raise ValueError(f"Historical source column {field.name} must be a simple column name")

    def as_dict(self):
        return asdict(self)


def historical_column_config(path=None):
    """Load one optional JSON mapping for source fields not yet standardized."""
    if path is None:
        return HistoricalColumnConfig()
    with Path(path).open("r", encoding="utf-8") as source:
        values = json.load(source)
    if not isinstance(values, dict):
        raise ValueError("Historical column configuration must be a JSON object")
    allowed = {field.name for field in fields(HistoricalColumnConfig)}
    unknown = sorted(set(values) - allowed)
    if unknown:
        raise ValueError(f"Unknown historical column configuration keys: {', '.join(unknown)}")
    return HistoricalColumnConfig(**values)


def historical_mbta_rows(
    spark, event_files, stop_times_file, dataset_id, column_config=None
):
    """Read the input Parquet files and join arrivals to valid GTFS schedules."""
    if not event_files:
        raise ValueError("MBTA history requires at least one --event-parquet file")
    if not stop_times_file:
        raise ValueError("MBTA history requires --gtfs-stop-times")
    events = spark.read.parquet(*[str(path) for path in event_files])
    schedules = spark.read.parquet(str(stop_times_file))
    return historical_mbta_frames(events, schedules, dataset_id, column_config)


def historical_mbta_frames(events, schedules, dataset_id, column_config=None):
    """Build observed-delay rows from event and GTFS stop-times DataFrames."""
    from pyspark.sql import functions as F
    from pyspark.sql.window import Window

    from ml.common import add_schedule_features, validate_historical_dataset_id

    validate_historical_dataset_id(dataset_id)
    column_config = column_config or HistoricalColumnConfig()
    if not isinstance(column_config, HistoricalColumnConfig):
        raise TypeError("column_config must be a HistoricalColumnConfig")
    start_date, end_date = dataset_id.split(":", 1)[1].split("-")
    spark = events.sparkSession
    required_events = {
        column_config.event_trip_id,
        column_config.event_stop_id,
        column_config.event_route_id,
        column_config.event_service_date,
        column_config.event_stop_sequence,
        column_config.observed_arrival,
    }
    missing = sorted(required_events - set(events.columns))
    if missing:
        raise ValueError(f"MBTA event files are missing columns: {', '.join(missing)}")

    def normalized_date(column):
        value = F.col(column).cast("string")
        return F.when(
            value.rlike(r"^\d{8}$"),
            F.to_date(value, "yyyyMMdd"),
        ).when(
            value.rlike(r"^\d{4}-\d{2}-\d{2}$"),
            F.to_date(value, "yyyy-MM-dd"),
        )

    events = (
        events.where(
            F.col(column_config.event_trip_id).isNotNull()
            & F.col(column_config.event_stop_id).isNotNull()
            & F.col(column_config.event_route_id).isNotNull()
            & F.col(column_config.event_service_date).isNotNull()
            & F.col(column_config.event_stop_sequence).isNotNull()
            & F.col(column_config.observed_arrival).isNotNull()
            & normalized_date(column_config.event_service_date).between(
                F.to_date(F.lit(start_date), "yyyyMMdd"),
                F.to_date(F.lit(end_date), "yyyyMMdd"),
            )
        )
        .select(
            F.col(column_config.event_trip_id).cast("string").alias("trip_id"),
            F.col(column_config.event_stop_id).cast("string").alias("stop_id"),
            F.col(column_config.event_route_id).cast("string").alias("route_id"),
            normalized_date(column_config.event_service_date).alias("service_date"),
            F.col(column_config.event_stop_sequence).cast("int").alias("stop_sequence"),
            F.col(column_config.observed_arrival).cast("timestamp").alias("arrival_at"),
        )
        .withColumn(
            "_service_day",
            F.date_format("service_date", "yyyyMMdd").cast("int"),
        )
    )

    required_schedules = {
        column_config.gtfs_trip_id,
        column_config.gtfs_stop_id,
        column_config.gtfs_stop_sequence,
        column_config.scheduled_arrival,
        column_config.gtfs_active_date,
        column_config.gtfs_end_date,
    }
    missing = sorted(required_schedules - set(schedules.columns))
    if missing:
        raise ValueError(f"GTFS stop_times is missing columns: {', '.join(missing)}")

    event_trips = events.select(F.col("trip_id").alias("_event_trip_id")).distinct()
    schedules = (
        schedules.select(
            F.col(column_config.gtfs_trip_id).cast("string").alias("trip_id"),
            F.col(column_config.gtfs_stop_id).cast("string").alias("stop_id"),
            F.col(column_config.gtfs_stop_sequence).cast("int").alias("stop_sequence"),
            F.col(column_config.scheduled_arrival).cast("string").alias("arrival_time"),
            normalized_date(column_config.gtfs_active_date).alias("_active_date"),
            normalized_date(column_config.gtfs_end_date).alias("_end_date"),
        )
        .where(
            F.col("arrival_time").rlike(r"^\d+:\d{2}:\d{2}$")
            & F.col("_active_date").isNotNull()
            & F.col("_end_date").isNotNull()
        )
        .withColumn("gtfs_active_date", F.date_format("_active_date", "yyyyMMdd").cast("int"))
        .withColumn("gtfs_end_date", F.date_format("_end_date", "yyyyMMdd").cast("int"))
        .drop("_active_date", "_end_date")
        .join(
            F.broadcast(event_trips),
            F.col("trip_id") == F.col("_event_trip_id"),
            "left_semi",
        )
    )
    time_parts = F.split("arrival_time", ":")
    schedules = schedules.withColumn(
        "_gtfs_arrival_seconds",
        time_parts.getItem(0).cast("long") * F.lit(3600)
        + time_parts.getItem(1).cast("long") * F.lit(60)
        + time_parts.getItem(2).cast("long"),
    )

    joined = events.alias("e").join(
        schedules.alias("s"),
        (F.col("e.trip_id") == F.col("s.trip_id"))
        & (F.col("e.stop_id") == F.col("s.stop_id"))
        & (F.col("e.stop_sequence") == F.col("s.stop_sequence"))
        & (F.col("s.gtfs_active_date") <= F.col("e._service_day"))
        & (F.col("e._service_day") <= F.col("s.gtfs_end_date")),
        "inner",
    ).select(
        F.col("e.trip_id").alias("trip_id"),
        F.col("e.stop_id").alias("stop_id"),
        F.col("e.route_id").alias("route_id"),
        F.col("e.service_date").alias("service_date"),
        F.col("e.stop_sequence").alias("stop_sequence"),
        F.col("e.arrival_at").alias("arrival_at"),
        F.col("s._gtfs_arrival_seconds").alias("_gtfs_arrival_seconds"),
    )

    service_noon_local = F.to_timestamp(
        F.concat(F.col("service_date").cast("string"), F.lit(" 12:00:00")),
        "yyyy-MM-dd HH:mm:ss",
    )
    joined = (
        joined.withColumn(
            "_service_noon_utc",
            F.to_utc_timestamp(service_noon_local, "America/New_York"),
        )
        # GTFS times are seconds from local noon minus 12 elapsed hours; doing
        # arithmetic on the UTC timeline preserves the GTFS convention at DST.
        .withColumn(
            "scheduled_arrival_at",
            F.expr("timestampadd(SECOND, _gtfs_arrival_seconds - 43200, _service_noon_utc)"),
        )
        .where(F.col("scheduled_arrival_at").isNotNull())
        .withColumn("dataset_id", F.lit(dataset_id))
        .withColumn("kind", F.lit("observed"))
        .withColumn(
            "stop_key",
            F.sha2(
                F.to_json(F.struct(
                    F.col("dataset_id"),
                    F.col("service_date").cast("string").alias("service_date"),
                    F.col("trip_id"),
                    F.col("stop_id"),
                    F.col("stop_sequence"),
                )),
                256,
            ),
        )
        .withColumn(
            "event_id",
            F.sha2(
                F.to_json(F.struct(
                    F.col("dataset_id"),
                    F.col("service_date").cast("string").alias("service_date"),
                    F.col("trip_id"),
                    F.col("stop_id"),
                    F.col("stop_sequence"),
                    F.unix_micros("arrival_at").alias("arrival_at_micros"),
                )),
                256,
            ),
        )
        .withColumn("event_time", F.col("arrival_at"))
        .withColumn(
            "delay_seconds",
            (
                F.unix_micros("arrival_at") - F.unix_micros("scheduled_arrival_at")
            ).cast("double") / F.lit(1_000_000.0),
        )
    )

    latest = Window.partitionBy("stop_key").orderBy(F.desc("event_time"), F.desc("event_id"))
    latest_rows = (
        joined.withColumn("_latest", F.row_number().over(latest))
        .where(F.col("_latest") == 1)
        .drop("_latest", "_service_noon_utc", "_gtfs_arrival_seconds")
    )
    return (
        add_schedule_features(latest_rows)
        .select(*HISTORICAL_COLUMNS, "scheduled_local_hour", "scheduled_local_day_of_week")
    )


def _file_manifest(path, expected_url):
    local_path = Path(path)
    digest = None
    if local_path.is_file():
        hasher = hashlib.sha256()
        with local_path.open("rb") as source:
            for block in iter(lambda: source.read(1024 * 1024), b""):
                hasher.update(block)
        digest = hasher.hexdigest()
    name = local_path.name
    url = expected_url(name) if expected_url else str(path)
    return {"filename": name, "source_url": url, "sha256": digest}


def historical_source_manifest(event_files, stop_times_file, column_config=None):
    column_config = column_config or HistoricalColumnConfig()
    return {
        "type": "mbta_lamp_historical",
        "columns": column_config.as_dict(),
        "event_files": [
            _file_manifest(
                path,
                lambda name: f"{EVENTS_URL}/{name}"
                if re.fullmatch(r"\d{8}\.parquet", name)
                else str(path),
            )
            for path in event_files
        ],
        "gtfs_stop_times": _file_manifest(
            stop_times_file,
            lambda name: STOP_TIMES_URL if name == "stop_times.parquet" else str(stop_times_file),
        ),
    }
