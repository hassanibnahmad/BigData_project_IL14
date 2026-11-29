"""Unit tests for Student D's MLlib training and prediction pipeline."""

import os
import sys
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parents[2]
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

hadoop_home = r"C:\Users\PC\.gemini\antigravity\scratch\hadoop"
os.environ["HADOOP_HOME"] = hadoop_home
os.environ["PATH"] = os.path.join(hadoop_home, "bin") + os.pathsep + os.environ.get("PATH", "")

python_exe = sys.executable.replace("\\", "/")
os.environ["SPARK_LOCAL_IP"] = "127.0.0.1"
os.environ["PYSPARK_PYTHON"] = python_exe
os.environ["PYSPARK_DRIVER_PYTHON"] = python_exe

import hashlib
import json
import shutil
import tempfile
from datetime import datetime, timezone

import pytest
from pyspark.sql import SparkSession, Row, types as T

from ml.common import (
    digest,
    prepare_features,
    build_pipeline,
    GOLD_PREDICTIONS,
    FEATURE_COLUMNS,
)
from ml.train import train_model
from ml.predict import generate_forecasts

hadoop_home = r"C:\Users\PC\.gemini\antigravity\scratch\hadoop"
os.environ["HADOOP_HOME"] = hadoop_home
os.environ["PATH"] = os.path.join(hadoop_home, "bin") + os.pathsep + os.environ.get("PATH", "")

python_exe = sys.executable.replace("\\", "/")
os.environ["SPARK_LOCAL_IP"] = "127.0.0.1"
os.environ["PYSPARK_PYTHON"] = python_exe
os.environ["PYSPARK_DRIVER_PYTHON"] = python_exe

@pytest.fixture(scope="session")
def spark():
    session = (
        SparkSession.builder.master("local[1]")
        .appName("MLlib Unit Tests")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.driver.host", "127.0.0.1")
        .config("spark.driver.bindAddress", "127.0.0.1")
        .config("spark.pyspark.python", python_exe)
        .config("spark.pyspark.driver.python", python_exe)
        .getOrCreate()
    )
    session.sparkContext.setLogLevel("ERROR")
    yield session
    session.stop()


def test_digest_deterministic():
    parts = ["test-v1", "stop_123"]
    expected = hashlib.sha256(json.dumps(parts, separators=(",", ":")).encode("utf-8")).hexdigest()
    assert digest(parts) == expected


def test_prepare_features(spark):
    data = [
        Row(
            scheduled_arrival_at=datetime(2026, 11, 16, 14, 30, 0, tzinfo=timezone.utc),
            route_id="1",
            stop_sequence=5,
        )
    ]
    df = spark.createDataFrame(data)
    feat_df = prepare_features(df).collect()[0]

    # In America/New_York, 14:30 UTC is 09:30 EST (UTC-5)
    assert feat_df.hour == 9
    assert feat_df.stop_sequence == 5
    assert feat_df.route_id == "1"


def test_train_model_rejects_fewer_than_five_dates(spark):
    temp_dir = tempfile.mkdtemp()
    try:
        # Create synthetic data with only 3 dates
        rows = []
        for i, date in enumerate(["2026-11-16", "2026-11-17", "2026-11-18"]):
            rows.append(
                Row(
                    event_id=f"evt_{i}",
                    dataset_id="sim:run-test",
                    kind="simulated",
                    trip_id=f"trip_{i}",
                    route_id="1",
                    stop_id=f"stop_{i}",
                    stop_sequence=1,
                    service_date=date,
                    stop_key=f"stop_key_{i}",
                    event_time=datetime(2026, 11, 16 + i, 12, 0, 0, tzinfo=timezone.utc),
                    arrival_at=datetime(2026, 11, 16 + i, 12, 0, 0, tzinfo=timezone.utc),
                    scheduled_arrival_at=datetime(2026, 11, 16 + i, 11, 55, 0, tzinfo=timezone.utc),
                    delay_seconds=300,
                )
            )
        silver_df = spark.createDataFrame(rows)
        silver_path = Path(temp_dir) / "silver" / "stop_delays_v1"
        silver_path.parent.mkdir(parents=True, exist_ok=True)
        silver_df.write.parquet(str(silver_path))

        with pytest.raises(ValueError, match="Require at least 5 service dates"):
            train_model(spark, temp_dir, dataset_id="sim:run-test", model_version="v-fail")
    finally:
        shutil.rmtree(temp_dir, ignore_errors=True)


def test_train_and_predict_end_to_end(spark):
    temp_dir = tempfile.mkdtemp()
    try:
        # Create synthetic data with 5 distinct service dates
        dates = ["2026-11-16", "2026-11-17", "2026-11-18", "2026-11-19", "2026-11-20"]
        rows = []
        for d_idx, date in enumerate(dates):
            for r_idx in range(4):
                rows.append(
                    Row(
                        event_id=f"evt_{d_idx}_{r_idx}",
                        dataset_id="sim:run-1",
                        kind="simulated",
                        trip_id=f"trip_{r_idx}",
                        route_id=str((r_idx % 2) + 1),
                        stop_id=f"stop_{r_idx}",
                        stop_sequence=r_idx + 1,
                        service_date=date,
                        stop_key=f"stop_key_{d_idx}_{r_idx}",
                        event_time=datetime(2026, 11, 16 + d_idx, 12, 0, 0, tzinfo=timezone.utc),
                        arrival_at=datetime(2026, 11, 16 + d_idx, 12, 0, 0, tzinfo=timezone.utc),
                        scheduled_arrival_at=datetime(2026, 11, 16 + d_idx, 11, 58, 0, tzinfo=timezone.utc),
                        delay_seconds=120 + r_idx * 10,
                    )
                )
        silver_df = spark.createDataFrame(rows)
        silver_path = Path(temp_dir) / "silver" / "stop_delays_v1"
        silver_path.parent.mkdir(parents=True, exist_ok=True)
        silver_df.write.parquet(str(silver_path))

        # Train model
        model_version = "test-v1"
        meta = train_model(spark, temp_dir, dataset_id="sim:run-1", model_version=model_version)
        assert meta["status"] == "COMPLETED"
        assert len(meta["training_dates"]) == 4  # floor(0.8 * 5) = 4
        assert len(meta["holdout_dates"]) == 1   # 1 holdout date
        assert meta["holdout_dates"] == ["2026-11-20"]
        assert meta["mae_seconds"] >= 0

        # Predict holdout
        pred_df = generate_forecasts(spark, temp_dir, model_version=model_version)
        assert pred_df.count() == 4  # 4 rows on holdout date 2026-11-20

        # Verify schema columns
        expected_cols = {
            "prediction_id",
            "model_version",
            "dataset_id",
            "stop_key",
            "route_id",
            "trip_id",
            "stop_id",
            "stop_sequence",
            "service_date",
            "scheduled_arrival_at",
            "forecast_at",
            "predicted_delay_seconds",
            "computed_at",
        }
        assert set(pred_df.columns) == expected_cols
    finally:
        shutil.rmtree(temp_dir, ignore_errors=True)
