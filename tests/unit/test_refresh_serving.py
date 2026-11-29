"""Unit tests for Student D's PostgreSQL serving refresh."""

import os
import sys
from datetime import datetime, timezone
from pathlib import Path
from unittest.mock import MagicMock, patch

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

import pytest
from pyspark.sql import Row, SparkSession

from grafana.refresh_serving import (
    parse_db_credentials,
    get_latest_positions,
    get_route_hourly,
    get_delay_predictions,
)


def test_parse_db_credentials_jdbc():
    with patch.dict(os.environ, {"IL14_GRAFANA_DB_URL": "jdbc:postgresql://postgres:5432/il14"}):
        creds = parse_db_credentials()
        assert creds["host"] == "postgres"
        assert creds["port"] == 5432
        assert creds["dbname"] == "il14"


def test_parse_db_credentials_custom():
    with patch.dict(os.environ, {
        "IL14_GRAFANA_DB_URL": "postgresql://custom_user:custom_pass@myhost:5433/mydb"
    }):
        creds = parse_db_credentials()
        assert creds["host"] == "myhost"
        assert creds["port"] == 5433
        assert creds["dbname"] == "mydb"
        assert creds["user"] == "custom_user"
        assert creds["password"] == "custom_pass"


@pytest.fixture(scope="session")
def spark():
    python_exe = sys.executable.replace("\\", "/")
    session = (
        SparkSession.builder.master("local[1]")
        .appName("Serving Tests")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.driver.host", "127.0.0.1")
        .config("spark.driver.bindAddress", "127.0.0.1")
        .config("spark.pyspark.python", python_exe)
        .config("spark.pyspark.driver.python", python_exe)
        .getOrCreate()
    )
    yield session
    session.stop()


def test_get_latest_positions_deduplication(spark, tmp_path):
    # Two events for same vehicle, different timestamps
    rows = [
        Row(
            event_id="evt_old",
            source="MBTA",
            vehicle_id="bus_1",
            route_id="1",
            trip_id="trip_1",
            latitude=42.35,
            longitude=-71.06,
            vehicle_timestamp=datetime(2026, 11, 16, 12, 0, 0, tzinfo=timezone.utc),
            ingested_at=datetime(2026, 11, 16, 12, 0, 5, tzinfo=timezone.utc),
            kafka_topic="positions_vehicules",
            kafka_partition=0,
            kafka_offset=100,
            kafka_timestamp=datetime(2026, 11, 16, 12, 0, 2, tzinfo=timezone.utc),
        ),
        Row(
            event_id="evt_new",
            source="MBTA",
            vehicle_id="bus_1",
            route_id="1",
            trip_id="trip_1",
            latitude=42.36,
            longitude=-71.07,
            vehicle_timestamp=datetime(2026, 11, 16, 12, 5, 0, tzinfo=timezone.utc),
            ingested_at=datetime(2026, 11, 16, 12, 5, 5, tzinfo=timezone.utc),
            kafka_topic="positions_vehicules",
            kafka_partition=0,
            kafka_offset=101,
            kafka_timestamp=datetime(2026, 11, 16, 12, 5, 2, tzinfo=timezone.utc),
        ),
    ]
    pos_df = spark.createDataFrame(rows)
    pos_dir = tmp_path / "silver" / "vehicle_positions_v1"
    pos_dir.parent.mkdir(parents=True, exist_ok=True)
    pos_df.write.parquet(str(pos_dir))

    latest = get_latest_positions(spark, str(tmp_path))
    assert len(latest) == 1
    # Check that evt_new won
    assert latest[0][0] == "bus_1"
    assert latest[0][1] == "evt_new"
    assert latest[0][5] == 42.36


def test_get_delay_predictions_absent_path_returns_empty(spark, tmp_path):
    # Absent prediction path should gracefully return empty list
    preds = get_delay_predictions(spark, str(tmp_path))
    assert preds == []
