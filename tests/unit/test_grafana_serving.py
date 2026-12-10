import json
from pathlib import Path

import pytest

from grafana.serving import SOURCE_PATHS, TABLE_SPECS, refresh_transaction, source_paths


def test_serving_relations_match_shared_schema_columns():
    root = Path(__file__).resolve().parents[2]
    contracts = {
        "il14_latest_vehicle_positions": "silver_vehicle_position.schema.json",
        "il14_route_hourly": "gold_route_hour.schema.json",
        "il14_delay_predictions": "gold_delay_prediction.schema.json",
    }
    for relation, schema_name in contracts.items():
        schema = json.loads(
            (root / "contracts" / "team" / "schemas" / schema_name).read_text(encoding="utf-8")
        )
        assert TABLE_SPECS[relation]["columns"] == tuple(schema["properties"])
    assert SOURCE_PATHS == {
        "il14_latest_vehicle_positions": "silver/vehicle_positions_v1",
        "il14_route_hourly": "gold/route_hourly_v1",
        "il14_delay_predictions": "gold/delay_predictions_v1",
        "il14_stop_delays": "silver/stop_delays_v1",
    }
    assert TABLE_SPECS["il14_stop_delays"]["columns"] == (
        "event_id", "dataset_id", "kind", "route_id", "stop_key", "service_date",
        "event_time", "arrival_at", "scheduled_arrival_at", "delay_seconds",
    )


def test_missing_prediction_hudi_path_is_optional_but_other_sources_are_required():
    present = {
        "s3a://il14/silver/vehicle_positions_v1",
        "s3a://il14/gold/route_hourly_v1",
    }
    paths = source_paths("s3a://il14/", lambda uri: uri in present)
    assert paths == {
        "il14_latest_vehicle_positions": "s3a://il14/silver/vehicle_positions_v1",
        "il14_route_hourly": "s3a://il14/gold/route_hourly_v1",
        "il14_delay_predictions": None,
        "il14_stop_delays": None,
    }
    with pytest.raises(FileNotFoundError, match="Required Hudi source"):
        source_paths("s3a://il14", lambda uri: uri.endswith("route_hourly_v1"))


def test_invalid_existing_hudi_schema_is_rejected():
    pytest.importorskip("pyspark")
    from grafana.refresh_serving import _validate_frame

    class InvalidFrame:
        columns = []

    with pytest.raises(ValueError, match="missing contractual fields"):
        _validate_frame(InvalidFrame(), "il14_delay_predictions")


def test_invalid_existing_stop_delay_rows_are_not_silently_filtered(local_spark):
    from datetime import datetime
    from grafana.refresh_serving import _stop_delay_schema, _validate_frame

    source = local_spark.createDataFrame([(
        "a" * 64, "sim:fixture", "unknown", "trip", "66", "stop", 1,
        "2026-11-20", "b" * 64, datetime(2026, 11, 20, 12),
        "stop_events_v1", 0, 10, datetime(2026, 11, 20, 12),
        "c" * 64, datetime(2026, 11, 20, 12), datetime(2026, 11, 20, 12),
        datetime(2026, 11, 20, 11, 59), 60,
    )], _stop_delay_schema())
    with pytest.raises(ValueError, match="contract-invalid"):
        _validate_frame(source, "il14_stop_delays")


class FakeStatement:
    def __init__(self, fail_on=None):
        self.statements = []
        self.fail_on = fail_on

    def executeUpdate(self, sql):
        self.statements.append(sql)
        if self.fail_on == len(self.statements):
            raise RuntimeError("simulated SQL failure")

    def close(self):
        pass


class FakeConnection:
    def __init__(self, fail_on=None):
        self.statement = FakeStatement(fail_on)
        self.autocommit = True
        self.autocommit_changes = []
        self.commits = 0
        self.rollbacks = 0

    def createStatement(self):
        return self.statement

    def setAutoCommit(self, value):
        self.autocommit = value
        self.autocommit_changes.append(value)

    def commit(self):
        self.commits += 1

    def rollback(self):
        self.rollbacks += 1


def test_refresh_creates_prediction_contract_and_replaces_all_relations_once():
    connection = FakeConnection()
    stages = {
        "il14_latest_vehicle_positions": "il14_stage_0123456789ab_positions",
        "il14_route_hourly": "il14_stage_0123456789ab_route_hours",
        "il14_delay_predictions": None,
        "il14_stop_delays": None,
        "il14_model_evaluation": None,
    }
    refresh_transaction(connection, stages)
    sql = connection.statement.statements
    assert connection.commits == 1
    assert connection.rollbacks == 0
    assert connection.autocommit_changes == [False, True]
    assert len([item for item in sql if item.startswith("DELETE FROM")]) == 5
    assert any("CREATE TABLE IF NOT EXISTS public.il14_delay_predictions" in item for item in sql)
    assert any("vehicle_timestamp\" AT TIME ZONE 'UTC'" in item for item in sql)
    assert not any("INSERT INTO public.\"il14_delay_predictions\"" in item for item in sql)
    assert any("DROP TABLE public.\"il14_stage_0123456789ab_positions\"" in item for item in sql)
    assert "predicted_delay_seconds DOUBLE PRECISION NOT NULL" in TABLE_SPECS["il14_delay_predictions"]["ddl"]


def test_prediction_stage_casts_service_date_and_utc_timestamps():
    from grafana.serving import _insert_sql

    sql = _insert_sql("il14_delay_predictions", "il14_stage_0123456789ab_delay_predictions")
    assert 'CAST("service_date" AS DATE) AS "service_date"' in sql
    assert '"scheduled_arrival_at" AT TIME ZONE \'UTC\'' in sql


def test_model_evaluation_serves_observed_holdout_alongside_model_score(local_spark):
    from grafana.refresh_serving import _join_model_evaluation_rows
    from grafana.refresh_serving import _validate_frame
    from pyspark.sql import functions as F
    from pyspark.sql import types as T
    from datetime import date, datetime

    holdout = local_spark.createDataFrame([(
        "mbta-history:20261116-20261120", "observed", "a" * 64, "66",
        date(2026, 11, 20), datetime(2026, 11, 21, 6), 120.0,
    )], T.StructType([
        T.StructField("dataset_id", T.StringType()),
        T.StructField("kind", T.StringType()),
        T.StructField("stop_key", T.StringType()),
        T.StructField("route_id", T.StringType()),
        T.StructField("service_date", T.DateType()),
        T.StructField("scheduled_arrival_at", T.TimestampType()),
        T.StructField("delay_seconds", T.DoubleType()),
    ]))
    predictions = local_spark.createDataFrame([(
        "b" * 64, "rf-v1", "mbta-history:20261116-20261120", "a" * 64, 90.0,
    )], T.StructType([
        T.StructField("prediction_id", T.StringType()),
        T.StructField("model_version", T.StringType()),
        T.StructField("dataset_id", T.StringType()),
        T.StructField("stop_key", T.StringType()),
        T.StructField("predicted_delay_seconds", T.DoubleType()),
    ]))

    evaluation = _join_model_evaluation_rows(holdout, predictions, "rf-v1", 1)
    rows = evaluation.collect()
    assert len(rows) == 1
    assert rows[0].kind == "observed"
    assert rows[0].actual_delay_seconds == 120.0
    assert rows[0].predicted_delay_seconds == 90.0
    assert _validate_frame(evaluation, "il14_model_evaluation").count() == 1
    with pytest.raises(ValueError, match="contract-invalid"):
        _validate_frame(
            evaluation.withColumn("actual_delay_seconds", F.lit(float("nan"))),
            "il14_model_evaluation",
        )


@pytest.fixture(scope="module")
def local_spark():
    pytest.importorskip("pyspark")
    import os
    import sys
    from pyspark.sql import SparkSession

    os.environ.setdefault("SPARK_LOCAL_IP", "127.0.0.1")
    os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
    spark = (
        SparkSession.builder.master("local[1]")
        .appName("il14-grafana-tests")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.driver.host", "127.0.0.1")
        .config("spark.driver.bindAddress", "127.0.0.1")
        .getOrCreate()
    )
    yield spark
    spark.stop()


def test_refresh_rolls_back_if_any_relation_insert_fails():
    connection = FakeConnection(fail_on=5)
    stages = {
        "il14_latest_vehicle_positions": "il14_stage_0123456789ab_positions",
        "il14_route_hourly": None,
        "il14_delay_predictions": None,
        "il14_stop_delays": None,
        "il14_model_evaluation": None,
    }
    with pytest.raises(RuntimeError, match="simulated SQL failure"):
        refresh_transaction(connection, stages)
    assert connection.commits == 0
    assert connection.rollbacks == 1
