import hashlib
import json
import os
import sys
from datetime import datetime
from pathlib import Path

import pytest

from ml.common import (
    FEATURE_COLUMNS,
    PREDICTION_COLUMNS,
    SOURCE_COLUMNS,
    prediction_id,
    split_service_dates,
    validate_historical_dataset_id,
)


def test_logical_columns_come_from_shared_schemas():
    root = Path(__file__).resolve().parents[2]
    source_schema = json.loads(
        (root / "contracts" / "team" / "schemas" / "silver_stop_delay.schema.json")
        .read_text(encoding="utf-8")
    )
    prediction_schema = json.loads(
        (root / "contracts" / "team" / "schemas" / "gold_delay_prediction.schema.json")
        .read_text(encoding="utf-8")
    )
    assert SOURCE_COLUMNS == tuple(source_schema["properties"])
    assert PREDICTION_COLUMNS == tuple(prediction_schema["required"])


def test_service_dates_use_unique_chronological_eighty_twenty_split():
    train_dates, holdout_dates = split_service_dates([
        "2026-01-06", "2026-01-02", "2026-01-05", "2026-01-01",
        "2026-01-04", "2026-01-03", "2026-01-06",
    ])
    assert train_dates == ["2026-01-01", "2026-01-02", "2026-01-03", "2026-01-04"]
    assert holdout_dates == ["2026-01-05", "2026-01-06"]
    assert not set(train_dates) & set(holdout_dates)


def test_service_date_split_requires_five_active_days():
    with pytest.raises(ValueError, match="at least five"):
        split_service_dates(["2026-01-01", "2026-01-02", "2026-01-03", "2026-01-04"])


def test_historical_dataset_id_is_date_scoped():
    assert validate_historical_dataset_id("mbta-history:20261116-20261120") == (
        "mbta-history:20261116-20261120"
    )
    with pytest.raises(ValueError, match="must not be after"):
        validate_historical_dataset_id("mbta-history:20261120-20261116")
    with pytest.raises(ValueError, match="YYYYMMDD"):
        validate_historical_dataset_id("sim:run-001")


def test_prediction_id_hashes_the_compact_contract_array():
    version, stop_key = "rf-v1-20261127", "a" * 64
    expected = hashlib.sha256(
        json.dumps([version, stop_key], separators=(",", ":"), ensure_ascii=False).encode("utf-8")
    ).hexdigest()
    assert prediction_id(version, stop_key) == expected


def test_prediction_id_is_idempotent_for_retries():
    version, stop_key = "rf-v1-20261127", "b" * 64
    first = prediction_id(version, stop_key)
    retry = prediction_id(version, stop_key)
    assert retry == first


def test_spark_prediction_hash_matches_contract_hash(local_spark):
    from pyspark.sql import functions as F

    version, stop_key = "rf-v1-20261127", "a" * 64
    actual = local_spark.createDataFrame([(stop_key,)], ["stop_key"]).select(
        F.sha2(F.to_json(F.array(F.lit(version), F.col("stop_key"))), 256).alias("prediction_id")
    ).first().prediction_id
    assert actual == prediction_id(version, stop_key)


def test_gold_prediction_id_is_stable_across_retries(local_spark):
    from ml.predict import gold_predictions
    from pyspark.sql import types as T

    schema = T.StructType([
        T.StructField("dataset_id", T.StringType()),
        T.StructField("stop_key", T.StringType()),
        T.StructField("route_id", T.StringType()),
        T.StructField("trip_id", T.StringType()),
        T.StructField("stop_id", T.StringType()),
        T.StructField("stop_sequence", T.IntegerType()),
        T.StructField("service_date", T.StringType()),
        T.StructField("scheduled_arrival_at", T.TimestampType()),
        T.StructField("predicted_delay_seconds", T.DoubleType()),
    ])
    scored = local_spark.createDataFrame([(
        "sim:run-1", "c" * 64, "1", "trip-1", "stop-1", 2, "2026-11-16",
        datetime(2026, 11, 16, 15), 60.0,
    )], schema)

    first = gold_predictions(scored, "rf-v1", datetime(2026, 11, 20, 0)).first()
    retry = gold_predictions(scored, "rf-v1", datetime(2026, 11, 20, 1)).first()
    assert first.prediction_id == retry.prediction_id == prediction_id("rf-v1", "c" * 64)
    assert first.forecast_at == datetime(2026, 11, 16, 14, 55)
    assert first.predicted_delay_seconds == 60.0


def test_schedule_features_do_not_leak_observed_arrival(local_spark):
    from ml.common import add_schedule_features
    from pyspark.sql import types as T

    schema = T.StructType([
        T.StructField("route_id", T.StringType()),
        T.StructField("stop_sequence", T.IntegerType()),
        T.StructField("scheduled_arrival_at", T.TimestampType()),
        T.StructField("arrival_at", T.TimestampType()),
        T.StructField("delay_seconds", T.DoubleType()),
    ])
    rows = local_spark.createDataFrame([
        ("1", 4, datetime(2026, 11, 16, 15), datetime(2026, 11, 16, 15, 5), 300.0),
        ("1", 4, datetime(2026, 11, 16, 15), datetime(2026, 11, 16, 15, 20), 1200.0),
    ], schema=schema)

    featured = add_schedule_features(rows).select(*FEATURE_COLUMNS, "delay_seconds").collect()
    assert featured[0][:-1] == featured[1][:-1]
    assert featured[0].delay_seconds != featured[1].delay_seconds


@pytest.fixture(scope="module")
def local_spark():
    pytest.importorskip("pyspark")
    from pyspark.sql import SparkSession

    os.environ.setdefault("SPARK_LOCAL_IP", "127.0.0.1")
    os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
    spark = (
        SparkSession.builder.master("local[1]")
        .appName("il14-unit-tests")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.driver.host", "127.0.0.1")
        .config("spark.driver.bindAddress", "127.0.0.1")
        .getOrCreate()
    )
    yield spark
    spark.stop()


def test_latest_simulated_row_uses_event_time_then_event_id(local_spark, monkeypatch):
    from pyspark.sql import types as T
    import ml.train as train

    schema = T.StructType([
        T.StructField("dataset_id", T.StringType()),
        T.StructField("kind", T.StringType()),
        T.StructField("stop_key", T.StringType()),
        T.StructField("event_time", T.TimestampType()),
        T.StructField("event_id", T.StringType()),
        T.StructField("scheduled_arrival_at", T.TimestampType()),
        T.StructField("delay_seconds", T.LongType()),
    ])
    events = local_spark.createDataFrame([
        ("sim:chosen", "simulated", "stop-1", datetime(2026, 11, 20, 10), "old",
         datetime(2026, 11, 20, 15), 10),
        ("sim:chosen", "simulated", "stop-1", datetime(2026, 11, 20, 11), "aaa",
         datetime(2026, 11, 20, 15), 20),
        ("sim:chosen", "simulated", "stop-1", datetime(2026, 11, 20, 11), "zzz",
         datetime(2026, 11, 20, 15), 30),
        ("sim:other", "simulated", "stop-2", datetime(2026, 11, 20, 12), "other",
         datetime(2026, 11, 20, 15), 40),
        ("sim:chosen", "predicted", "stop-3", datetime(2026, 11, 20, 12), "live",
         datetime(2026, 11, 20, 15), 50),
    ], schema=schema)
    monkeypatch.setattr(train, "SOURCE_COLUMNS", tuple(schema.fieldNames()))
    monkeypatch.setattr(train, "read_hudi_snapshot", lambda spark, path: events)

    rows = train.latest_simulated_rows(local_spark, "unused", "sim:chosen").collect()
    assert [(row.stop_key, row.event_id, row.delay_seconds) for row in rows] == [("stop-1", "zzz", 30.0)]
    assert rows[0].scheduled_local_hour == 10.0
    assert rows[0].scheduled_local_day_of_week == 5.0


def test_historical_mbta_rows_join_gtfs_and_deduplicate_observed_arrivals(local_spark):
    from ml.historical import historical_mbta_frames
    from pyspark.sql import types as T

    event_schema = T.StructType([
        T.StructField("trip_id_gtfs", T.StringType()),
        T.StructField("stop_id", T.StringType()),
        T.StructField("route_id", T.StringType()),
        T.StructField("service_date", T.DateType()),
        T.StructField("gtfs_stop_sequence", T.LongType()),
        T.StructField("tm_actual_arrival_dt", T.TimestampType()),
    ])
    events = local_spark.createDataFrame([
        ("trip-1", "stop-1", "1", datetime(2026, 11, 16).date(), 3,
         datetime(2026, 11, 17, 6, 35)),
        ("trip-1", "stop-1", "1", datetime(2026, 11, 16).date(), 3,
         datetime(2026, 11, 17, 6, 36)),
        ("no-schedule", "stop-2", "1", datetime(2026, 11, 16).date(), 4,
         datetime(2026, 11, 17, 6, 40)),
    ], event_schema)
    schedule_schema = T.StructType([
        T.StructField("trip_id", T.StringType()),
        T.StructField("stop_id", T.StringType()),
        T.StructField("stop_sequence", T.LongType()),
        T.StructField("arrival_time", T.StringType()),
        T.StructField("gtfs_active_date", T.IntegerType()),
        T.StructField("gtfs_end_date", T.IntegerType()),
    ])
    schedules = local_spark.createDataFrame([
        ("trip-1", "stop-1", 3, "25:30:00", 20261116, 20261120),
        ("trip-1", "stop-1", 3, "25:45:00", 20261121, 20261130),
    ], schedule_schema)

    rows = historical_mbta_frames(
        events,
        schedules,
        "mbta-history:20261116-20261120",
    ).collect()

    assert len(rows) == 1
    assert rows[0].kind == "observed"
    assert rows[0].trip_id == "trip-1"
    assert rows[0].scheduled_arrival_at == datetime(2026, 11, 17, 6, 30)
    assert rows[0].arrival_at == datetime(2026, 11, 17, 6, 36)
    assert rows[0].delay_seconds == pytest.approx(360.0)
    assert rows[0].scheduled_local_hour == 1.0
    assert rows[0].scheduled_local_day_of_week == 2.0


def test_historical_source_columns_can_be_overridden_in_one_config(local_spark):
    from ml.historical import HistoricalColumnConfig, historical_mbta_frames
    from pyspark.sql import types as T

    event_schema = T.StructType([
        T.StructField("trip_key", T.StringType()),
        T.StructField("stop_key_src", T.StringType()),
        T.StructField("line_key", T.StringType()),
        T.StructField("service_day", T.DateType()),
        T.StructField("sequence_no", T.LongType()),
        T.StructField("actual_at", T.TimestampType()),
    ])
    events = local_spark.createDataFrame([
        ("trip-1", "stop-1", "1", datetime(2026, 11, 16).date(), 3,
         datetime(2026, 11, 17, 6, 36)),
    ], event_schema)
    schedule_schema = T.StructType([
        T.StructField("trip_key", T.StringType()),
        T.StructField("stop_key_src", T.StringType()),
        T.StructField("sequence_no", T.LongType()),
        T.StructField("scheduled_time", T.StringType()),
        T.StructField("active_from", T.IntegerType()),
        T.StructField("active_until", T.IntegerType()),
    ])
    schedules = local_spark.createDataFrame([
        ("trip-1", "stop-1", 3, "25:30:00", 20261116, 20261120),
    ], schedule_schema)
    columns = HistoricalColumnConfig(
        event_trip_id="trip_key",
        event_stop_id="stop_key_src",
        event_route_id="line_key",
        event_service_date="service_day",
        event_stop_sequence="sequence_no",
        observed_arrival="actual_at",
        gtfs_trip_id="trip_key",
        gtfs_stop_id="stop_key_src",
        gtfs_stop_sequence="sequence_no",
        scheduled_arrival="scheduled_time",
        gtfs_active_date="active_from",
        gtfs_end_date="active_until",
    )

    rows = historical_mbta_frames(
        events, schedules, "mbta-history:20261116-20261120", columns
    ).collect()
    assert len(rows) == 1
    assert rows[0].delay_seconds == pytest.approx(360.0)


def test_mllib_pipeline_handles_routes_not_seen_during_fit(local_spark):
    from ml.train import model_pipeline
    from pyspark.sql import types as T

    schema = T.StructType([
        T.StructField("route_id", T.StringType()),
        T.StructField("stop_sequence", T.IntegerType()),
        T.StructField("scheduled_local_hour", T.DoubleType()),
        T.StructField("scheduled_local_day_of_week", T.DoubleType()),
        T.StructField("delay_seconds", T.DoubleType()),
    ])
    train_rows = local_spark.createDataFrame([
        ("1", 1, 8.0, 1.0, 30.0),
        ("1", 2, 9.0, 2.0, -5.0),
    ], schema=schema)
    unseen_route = local_spark.createDataFrame([
        ("66", 3, 10.0, 3.0, 12.0),
    ], schema=schema)

    pipeline = model_pipeline()
    assert pipeline.getStages()[0].getHandleInvalid() == "keep"
    assert pipeline.getStages()[1].getHandleInvalid() == "keep"
    assert pipeline.getStages()[2].getInputCols() == [
        "route_vector", "stop_sequence", "scheduled_local_hour", "scheduled_local_day_of_week",
    ]
    assert pipeline.getStages()[3].getLabelCol() == "delay_seconds"
    assert pipeline.fit(train_rows).transform(unseen_route).count() == 1


def test_zero_delay_baseline_mae_uses_zero_prediction(local_spark):
    from ml.train import zero_delay_baseline_mae
    from pyspark.sql import types as T

    rows = local_spark.createDataFrame([(5.0,), (-3.0,)], T.StructType([
        T.StructField("delay_seconds", T.DoubleType(), False),
    ]))
    assert zero_delay_baseline_mae(rows) == pytest.approx(4.0)
