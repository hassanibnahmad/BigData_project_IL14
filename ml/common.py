"""Shared, contract-level helpers for the v1 delay model."""

import hashlib
import json
import re

FEATURE_COLUMNS = (
    "route_id",
    "stop_sequence",
    "scheduled_local_hour",
    "scheduled_local_day_of_week",
)
PREDICTION_INPUT_COLUMNS = (
    "dataset_id",
    "stop_key",
    "route_id",
    "trip_id",
    "stop_id",
    "stop_sequence",
    "service_date",
    "scheduled_arrival_at",
)
SOURCE_COLUMNS = (
    "event_id", "dataset_id", "kind", "trip_id", "route_id", "stop_id", "stop_sequence",
    "service_date", "stop_key", "event_time", "arrival_at", "ingested_at", "kafka_topic",
    "kafka_partition", "kafka_offset", "kafka_timestamp", "gtfs_snapshot_id",
    "scheduled_arrival_at", "delay_seconds",
)
PREDICTION_COLUMNS = (
    "prediction_id", "model_version", "dataset_id", "stop_key", "route_id", "trip_id",
    "stop_id", "stop_sequence", "service_date", "scheduled_arrival_at", "forecast_at",
    "predicted_delay_seconds", "computed_at",
)


def hash_parts(parts):
    """Return the data-contract SHA-256 for a compact JSON array."""
    payload = json.dumps(parts, ensure_ascii=False, separators=(",", ":"))
    return hashlib.sha256(payload.encode("utf-8")).hexdigest()


def prediction_id(model_version, stop_key):
    return hash_parts([model_version, stop_key])


def add_schedule_features(rows):
    """Derive only schedule-known local-time inputs; never inspect actual arrival."""
    from pyspark.sql import functions as F

    local_schedule = F.from_utc_timestamp(F.col("scheduled_arrival_at"), "America/New_York")
    return (
        rows.withColumn("scheduled_local_hour", F.hour(local_schedule).cast("double"))
        .withColumn(
            "scheduled_local_day_of_week",
            (F.pmod(F.dayofweek(local_schedule) + F.lit(5), F.lit(7)) + F.lit(1)).cast("double"),
        )
    )


def validate_model_version(value):
    if not isinstance(value, str) or not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9._-]{0,127}", value):
        raise ValueError("model version must be 1-128 alphanumeric, dot, underscore or hyphen characters")
    return value


def validate_historical_dataset_id(value):
    """Validate the namespace for an offline MBTA history backtest."""
    match = re.fullmatch(r"mbta-history:(\d{8})-(\d{8})", value or "")
    if not match:
        raise ValueError("--dataset-id for MBTA history must be mbta-history:YYYYMMDD-YYYYMMDD")
    from datetime import datetime

    start = datetime.strptime(match.group(1), "%Y%m%d").date()
    end = datetime.strptime(match.group(2), "%Y%m%d").date()
    if start > end:
        raise ValueError("MBTA history dataset start date must not be after its end date")
    return value


def split_service_dates(service_dates):
    """Split unique ISO service dates chronologically using the contractual 80% floor."""
    dates = sorted({str(value) for value in service_dates})
    if len(dates) < 5:
        raise ValueError("MLlib training requires at least five distinct service dates")
    train_count = len(dates) * 4 // 5
    train_dates, holdout_dates = dates[:train_count], dates[train_count:]
    if not train_dates or not holdout_dates:
        raise ValueError("chronological split must contain training and holdout dates")
    return train_dates, holdout_dates
