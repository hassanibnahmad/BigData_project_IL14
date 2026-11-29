"""Refresh PostgreSQL serving tables from Silver and Gold Hudi snapshots."""

import argparse
import os
import re
import sys
from datetime import datetime, timezone
from pathlib import Path
from urllib.parse import urlsplit, parse_qs

if __package__ in (None, ""):
    sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

import psycopg2
from psycopg2.extras import execute_values
from pyspark.sql import Window, functions as F

from ml.common import GOLD_PREDICTIONS
from spark.storage import (
    GOLD_HOURLY,
    SILVER_POSITIONS,
    exists,
    read_hudi_snapshot,
    session,
    storage_root,
)

INIT_SQL_PATH = Path(__file__).resolve().parent / "init_db.sql"


def parse_db_credentials():
    """Extract connection parameters from environment or defaults."""
    url = os.environ.get("IL14_GRAFANA_DB_URL", "postgresql://postgres:postgres@localhost:5432/il14")
    # If JDBC URL format jdbc:postgresql://...
    if url.startswith("jdbc:"):
        url = url[5:]
    parsed = urlsplit(url)

    user = os.environ.get("IL14_GRAFANA_DB_USER") or parsed.username or "postgres"
    password = os.environ.get("IL14_GRAFANA_DB_PASSWORD") or parsed.password or "postgres"
    host = parsed.hostname or "localhost"
    port = parsed.port or 5432
    database = parsed.path.lstrip("/") or "il14"

    return {
        "dbname": database,
        "user": user,
        "password": password,
        "host": host,
        "port": port,
    }


def ensure_schema(conn):
    """Ensure database tables and roles exist according to contract."""
    if INIT_SQL_PATH.exists():
        sql = INIT_SQL_PATH.read_text(encoding="utf-8")
        with conn.cursor() as cur:
            cur.execute(sql)
        conn.commit()


def read_table_safe(spark, uri):
    """Read Hudi table or parquet, returning None if not found."""
    if not exists(spark, uri):
        return None
    try:
        return read_hudi_snapshot(spark, uri)
    except Exception:
        return spark.read.parquet(uri)


def get_latest_positions(spark, root):
    """Silver positions, latest per vehicle by vehicle_timestamp, then event_id."""
    uri = f"{root}/{SILVER_POSITIONS}"
    df = read_table_safe(spark, uri)
    if df is None or df.isEmpty():
        return []
    window = Window.partitionBy("vehicle_id").orderBy(
        F.desc("vehicle_timestamp"), F.desc("event_id")
    )
    latest = (
        df.withColumn("_rank", F.row_number().over(window))
        .filter(F.col("_rank") == 1)
        .drop("_rank")
    )
    cols = [
        "vehicle_id", "event_id", "source", "route_id", "trip_id",
        "latitude", "longitude", "vehicle_timestamp", "ingested_at",
        "kafka_topic", "kafka_partition", "kafka_offset", "kafka_timestamp",
    ]
    return [tuple(row[c] for c in cols) for row in latest.select(*cols).collect()]


def get_route_hourly(spark, root):
    """Gold route hours, all rows."""
    uri = f"{root}/{GOLD_HOURLY}"
    df = read_table_safe(spark, uri)
    if df is None or df.isEmpty():
        return []
    cols = [
        "metric_id", "dataset_id", "route_id", "hour_start",
        "predicted_stop_count", "predicted_mean_delay_seconds",
        "simulated_stop_count", "simulated_mean_delay_seconds",
        "computed_at",
    ]
    return [tuple(row[c] for c in cols) for row in df.select(*cols).collect()]


def get_delay_predictions(spark, root):
    """Gold ML predictions, all rows. Empty until an ML run succeeds."""
    uri = f"{root}/{GOLD_PREDICTIONS}"
    df = read_table_safe(spark, uri)
    if df is None or df.isEmpty():
        return []
    cols = [
        "prediction_id", "model_version", "dataset_id", "stop_key",
        "route_id", "trip_id", "stop_id", "stop_sequence",
        "service_date", "scheduled_arrival_at", "forecast_at",
        "predicted_delay_seconds", "computed_at",
    ]
    return [tuple(row[c] for c in cols) for row in df.select(*cols).collect()]


def refresh_serving_database(spark, root):
    """Refresh all serving tables within a single atomic transaction."""
    db_config = parse_db_credentials()
    print(f"Connecting to serving database {db_config['dbname']} on {db_config['host']}:{db_config['port']}...")
    conn = psycopg2.connect(**db_config)

    try:
        ensure_schema(conn)

        print("Reading source snapshots from lakehouse...")
        positions = get_latest_positions(spark, root)
        route_hourly = get_route_hourly(spark, root)
        predictions = get_delay_predictions(spark, root)

        print(f"Extracted {len(positions)} vehicle positions, {len(route_hourly)} route hours, {len(predictions)} ML predictions")

        with conn:
            with conn.cursor() as cur:
                # 1. Staging and atomic swap for il14_latest_vehicle_positions
                cur.execute("CREATE TEMP TABLE tmp_pos (LIKE il14_latest_vehicle_positions INCLUDING ALL) ON COMMIT DROP;")
                if positions:
                    query = """
                        INSERT INTO tmp_pos (
                            vehicle_id, event_id, source, route_id, trip_id,
                            latitude, longitude, vehicle_timestamp, ingested_at,
                            kafka_topic, kafka_partition, kafka_offset, kafka_timestamp
                        ) VALUES %s
                    """
                    execute_values(cur, query, positions)
                cur.execute("TRUNCATE il14_latest_vehicle_positions;")
                cur.execute("INSERT INTO il14_latest_vehicle_positions SELECT * FROM tmp_pos;")

                # 2. Staging and atomic swap for il14_route_hourly
                cur.execute("CREATE TEMP TABLE tmp_hourly (LIKE il14_route_hourly INCLUDING ALL) ON COMMIT DROP;")
                if route_hourly:
                    query = """
                        INSERT INTO tmp_hourly (
                            metric_id, dataset_id, route_id, hour_start,
                            predicted_stop_count, predicted_mean_delay_seconds,
                            simulated_stop_count, simulated_mean_delay_seconds,
                            computed_at
                        ) VALUES %s
                    """
                    execute_values(cur, query, route_hourly)
                cur.execute("TRUNCATE il14_route_hourly;")
                cur.execute("INSERT INTO il14_route_hourly SELECT * FROM tmp_hourly;")

                # 3. Staging and atomic swap for il14_delay_predictions
                cur.execute("CREATE TEMP TABLE tmp_pred (LIKE il14_delay_predictions INCLUDING ALL) ON COMMIT DROP;")
                if predictions:
                    query = """
                        INSERT INTO tmp_pred (
                            prediction_id, model_version, dataset_id, stop_key,
                            route_id, trip_id, stop_id, stop_sequence,
                            service_date, scheduled_arrival_at, forecast_at,
                            predicted_delay_seconds, computed_at
                        ) VALUES %s
                    """
                    execute_values(cur, query, predictions)
                cur.execute("TRUNCATE il14_delay_predictions;")
                cur.execute("INSERT INTO il14_delay_predictions SELECT * FROM tmp_pred;")

        print("Successfully committed transaction. Serving tables are up to date.")
    finally:
        conn.close()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--local-root", type=Path, help="Use a local directory instead of S3A")
    args = parser.parse_args()

    root = storage_root(args.local_root)
    spark = session("IL14 Serving Refresh", root)
    spark.sparkContext.setLogLevel("WARN")
    try:
        refresh_serving_database(spark, root)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
