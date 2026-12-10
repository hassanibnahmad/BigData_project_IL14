"""Refresh PostgreSQL Grafana relations from validated Hudi snapshots."""

import argparse
import os
import sys
import uuid
from functools import reduce
from operator import or_
from pathlib import Path

if __package__ in (None, ""):
    sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from grafana.serving import TABLE_SPECS, refresh_transaction, source_paths
from spark.storage import exists, read_hudi_snapshot, session, storage_root

FRAME_TYPES = {
    "il14_latest_vehicle_positions": {
        "event_id": "string", "source": "string", "vehicle_id": "string", "route_id": "string",
        "trip_id": "string", "latitude": "double", "longitude": "double",
        "vehicle_timestamp": "timestamp", "ingested_at": "timestamp", "kafka_topic": "string",
        "kafka_partition": "integer", "kafka_offset": "long", "kafka_timestamp": "timestamp",
    },
    "il14_route_hourly": {
        "metric_id": "string", "dataset_id": "string", "route_id": "string",
        "hour_start": "timestamp", "predicted_stop_count": "long",
        "predicted_mean_delay_seconds": "double", "simulated_stop_count": "long",
        "simulated_mean_delay_seconds": "double", "computed_at": "timestamp",
    },
    "il14_delay_predictions": {
        "prediction_id": "string", "model_version": "string", "dataset_id": "string",
        "stop_key": "string", "route_id": "string", "trip_id": "string", "stop_id": "string",
        "stop_sequence": "integer", "service_date": "string", "scheduled_arrival_at": "timestamp",
        "forecast_at": "timestamp", "predicted_delay_seconds": "double", "computed_at": "timestamp",
    },
    "il14_stop_delays": {
        "event_id": "string", "dataset_id": "string", "kind": "string", "route_id": "string",
        "stop_key": "string", "service_date": "string", "event_time": "timestamp",
        "arrival_at": "timestamp", "scheduled_arrival_at": "timestamp", "delay_seconds": "long",
    },
    "il14_model_evaluation": {
        "prediction_id": "string", "model_version": "string", "dataset_id": "string",
        "kind": "string", "stop_key": "string", "route_id": "string", "service_date": "string",
        "scheduled_arrival_at": "timestamp", "actual_delay_seconds": "double",
        "predicted_delay_seconds": "double",
    },
}
NULLABLE_COLUMNS = {
    "il14_latest_vehicle_positions": set(),
    "il14_route_hourly": {"predicted_mean_delay_seconds", "simulated_mean_delay_seconds"},
    "il14_delay_predictions": set(),
    "il14_stop_delays": set(),
    "il14_model_evaluation": set(),
}
SILVER_STOP_DELAY_SOURCE_TYPES = {
    "event_id": "string", "dataset_id": "string", "kind": "string", "trip_id": "string",
    "route_id": "string", "stop_id": "string", "stop_sequence": "integer",
    "service_date": "string", "stop_key": "string", "event_time": "timestamp",
    "arrival_at": "timestamp", "ingested_at": "timestamp", "kafka_topic": "string",
    "kafka_partition": "integer", "kafka_offset": "long", "kafka_timestamp": "timestamp",
    "gtfs_snapshot_id": "string", "scheduled_arrival_at": "timestamp",
    "delay_seconds": "long",
}


def _prediction_schema():
    from pyspark.sql import types as T

    return T.StructType([
        T.StructField("prediction_id", T.StringType(), False),
        T.StructField("model_version", T.StringType(), False),
        T.StructField("dataset_id", T.StringType(), False),
        T.StructField("stop_key", T.StringType(), False),
        T.StructField("route_id", T.StringType(), False),
        T.StructField("trip_id", T.StringType(), False),
        T.StructField("stop_id", T.StringType(), False),
        T.StructField("stop_sequence", T.IntegerType(), False),
        T.StructField("service_date", T.StringType(), False),
        T.StructField("scheduled_arrival_at", T.TimestampType(), False),
        T.StructField("forecast_at", T.TimestampType(), False),
        T.StructField("predicted_delay_seconds", T.DoubleType(), False),
        T.StructField("computed_at", T.TimestampType(), False),
    ])


def _stop_delay_schema():
    from pyspark.sql import types as T

    return T.StructType([
        T.StructField("event_id", T.StringType(), False),
        T.StructField("dataset_id", T.StringType(), False),
        T.StructField("kind", T.StringType(), False),
        T.StructField("trip_id", T.StringType(), False),
        T.StructField("route_id", T.StringType(), False),
        T.StructField("stop_id", T.StringType(), False),
        T.StructField("stop_sequence", T.IntegerType(), False),
        T.StructField("service_date", T.StringType(), False),
        T.StructField("stop_key", T.StringType(), False),
        T.StructField("ingested_at", T.TimestampType(), False),
        T.StructField("kafka_topic", T.StringType(), False),
        T.StructField("kafka_partition", T.IntegerType(), False),
        T.StructField("kafka_offset", T.LongType(), False),
        T.StructField("kafka_timestamp", T.TimestampType(), False),
        T.StructField("gtfs_snapshot_id", T.StringType(), False),
        T.StructField("event_time", T.TimestampType(), False),
        T.StructField("arrival_at", T.TimestampType(), False),
        T.StructField("scheduled_arrival_at", T.TimestampType(), False),
        T.StructField("delay_seconds", T.LongType(), False),
    ])


def _evaluation_schema():
    from pyspark.sql import types as T

    return T.StructType([
        T.StructField("prediction_id", T.StringType(), False),
        T.StructField("model_version", T.StringType(), False),
        T.StructField("dataset_id", T.StringType(), False),
        T.StructField("kind", T.StringType(), False),
        T.StructField("stop_key", T.StringType(), False),
        T.StructField("route_id", T.StringType(), False),
        T.StructField("service_date", T.StringType(), False),
        T.StructField("scheduled_arrival_at", T.TimestampType(), False),
        T.StructField("actual_delay_seconds", T.DoubleType(), False),
        T.StructField("predicted_delay_seconds", T.DoubleType(), False),
    ])


def _validate_frame(frame, relation):
    from pyspark.sql import functions as F

    spec = TABLE_SPECS[relation]
    expected = FRAME_TYPES[relation]
    expected_source = (
        SILVER_STOP_DELAY_SOURCE_TYPES if relation == "il14_stop_delays" else {}
    )
    expected_types = {**expected_source, **expected}
    missing = sorted(set(expected_types) - set(frame.columns))
    if missing:
        raise ValueError(f"{relation} source is missing contractual fields: {', '.join(missing)}")
    actual = {field.name: field.dataType.typeName() for field in frame.schema.fields}
    mismatched = [
        f"{name} ({actual[name]} != {kind})"
        for name, kind in expected_types.items() if actual[name] != kind
    ]
    if mismatched:
        raise ValueError(f"{relation} source has invalid field types: {', '.join(mismatched)}")
    rows = frame.select(*spec["columns"])

    required_columns = set(spec["columns"]) | set(expected_source)
    invalid_terms = [F.col(name).isNull() for name in required_columns
                     if name not in NULLABLE_COLUMNS[relation]]
    invalid_terms.extend(
        F.length(F.col(name)) == 0
        for name, kind in expected_types.items() if kind == "string"
    )
    for name in ("latitude", "longitude", "actual_delay_seconds", "predicted_delay_seconds",
                 "predicted_mean_delay_seconds", "simulated_mean_delay_seconds"):
        if name in rows.columns:
            value = F.col(name)
            invalid_terms.extend([
                F.isnan(value),
                F.abs(value) > F.lit(1.7976931348623157e308),
            ])
    if relation == "il14_latest_vehicle_positions":
        invalid_terms.extend([
            ~F.col("source").eqNullSafe(F.lit("MBTA")),
            ~F.col("latitude").between(-90, 90),
            ~F.col("longitude").between(-180, 180),
        ])
    elif relation == "il14_route_hourly":
        invalid_terms.extend([
            ~F.col("metric_id").rlike(r"^[0-9a-f]{64}$"),
            ~F.col("dataset_id").rlike(r"^(live|sim:[a-z0-9]+(?:-[a-z0-9]+)*)$"),
            F.col("predicted_stop_count") < 0,
            F.col("simulated_stop_count") < 0,
            ((F.col("predicted_stop_count") == 0) != F.col("predicted_mean_delay_seconds").isNull()),
            ((F.col("simulated_stop_count") == 0) != F.col("simulated_mean_delay_seconds").isNull()),
        ])
    elif relation == "il14_delay_predictions":
        invalid_terms.extend([
            ~F.col("prediction_id").rlike(r"^[0-9a-f]{64}$"),
            ~F.col("stop_key").rlike(r"^[0-9a-f]{64}$"),
            ~F.col("dataset_id").rlike(r"^(?:sim:[a-z0-9]+(?:-[a-z0-9]+)*|mbta-history:\d{8}-\d{8})$"),
            F.col("stop_sequence") < 0,
            F.to_date("service_date", "yyyy-MM-dd").isNull(),
        ])
    elif relation == "il14_stop_delays":
        invalid_terms.extend([
            ~F.col("event_id").rlike(r"^[0-9a-f]{64}$"),
            ~F.col("stop_key").rlike(r"^[0-9a-f]{64}$"),
            ~F.col("gtfs_snapshot_id").rlike(r"^[0-9a-f]{64}$"),
            ~F.col("dataset_id").rlike(r"^(live|sim:[a-z0-9]+(?:-[a-z0-9]+)*)$"),
            ~F.col("kind").isin("predicted", "simulated"),
            F.col("stop_sequence") < 0,
            F.col("kafka_partition") < 0,
            F.col("kafka_offset") < 0,
            F.to_date("service_date", "yyyy-MM-dd").isNull(),
        ])
    else:
        invalid_terms.extend([
            ~F.col("prediction_id").rlike(r"^[0-9a-f]{64}$"),
            ~F.col("stop_key").rlike(r"^[0-9a-f]{64}$"),
            ~F.col("dataset_id").rlike(r"^(?:sim:[a-z0-9]+(?:-[a-z0-9]+)*|mbta-history:\d{8}-\d{8})$"),
            ~F.col("kind").isin("observed", "simulated"),
            (F.col("kind") == "observed") != F.col("dataset_id").startswith("mbta-history:"),
            F.to_date("service_date", "yyyy-MM-dd").isNull(),
        ])
    invalid = rows.where(reduce(or_, invalid_terms))
    if invalid.limit(1).count():
        raise ValueError(f"{relation} source contains null, non-finite, or contract-invalid rows")
    return rows


def _model_evaluation_rows(spark, root, predictions):
    from pyspark.sql import functions as F

    from ml.common import validate_model_version
    from ml.train import MODEL_ROOT, _read_metadata

    versions = (
        predictions.select("model_version", "dataset_id").distinct()
        .orderBy("model_version").collect()
    )
    if not versions:
        return spark.createDataFrame([], _evaluation_schema())

    evaluations = None
    for version_row in versions:
        version = validate_model_version(version_row.model_version)
        artifact = f"{root.rstrip('/')}/{MODEL_ROOT}/{version}"
        metadata = _read_metadata(spark, f"{artifact}/metadata.json")
        if (
            metadata is None
            or metadata.get("status") != "complete"
            or metadata.get("model_version") != version
            or metadata.get("dataset_id") != version_row.dataset_id
            or metadata.get("test_rows_path") != "test_rows"
        ):
            raise ValueError(f"Missing or inconsistent completed holdout artifact for model {version}")
        test_uri = f"{artifact}/test_rows"
        if not exists(spark, test_uri):
            raise ValueError(f"Completed model {version} is missing its exact holdout rows")
        test_rows = spark.read.parquet(test_uri)
        required = {
            "dataset_id", "kind", "stop_key", "route_id", "service_date",
            "scheduled_arrival_at", "delay_seconds",
        }
        missing = sorted(required - set(test_rows.columns))
        if missing:
            raise ValueError(
                f"Model {version} holdout is missing evaluation fields: {', '.join(missing)}"
            )
        expected_count = metadata.get("holdout_rows")
        scored = predictions.where(F.col("model_version") == version)
        current = _join_model_evaluation_rows(test_rows, scored, version, expected_count)
        evaluations = current if evaluations is None else evaluations.unionByName(current)
    return _validate_frame(evaluations, "il14_model_evaluation")


def _join_model_evaluation_rows(test_rows, predictions, model_version, expected_count):
    from pyspark.sql import functions as F

    actual = test_rows.select(
        F.col("dataset_id"),
        F.col("kind"),
        F.col("stop_key"),
        F.col("route_id"),
        F.col("service_date").cast("string").alias("service_date"),
        F.col("scheduled_arrival_at").cast("timestamp").alias("scheduled_arrival_at"),
        F.col("delay_seconds").cast("double").alias("actual_delay_seconds"),
    )
    scored = predictions.select(
        "prediction_id", "model_version", "dataset_id", "stop_key",
        F.col("predicted_delay_seconds").cast("double").alias("predicted_delay_seconds"),
    )
    if (
        not isinstance(expected_count, int)
        or actual.count() != expected_count
        or scored.count() != expected_count
    ):
        raise ValueError(f"Model {model_version} holdout and Gold prediction counts do not agree")
    joined = actual.join(scored, ["dataset_id", "stop_key"], "inner")
    if joined.count() != expected_count:
        raise ValueError(f"Model {model_version} predictions do not match every retained holdout row")
    return joined.select(
        "prediction_id", "model_version", "dataset_id", "kind", "stop_key", "route_id",
        "service_date", "scheduled_arrival_at", "actual_delay_seconds",
        "predicted_delay_seconds",
    )


def source_frames(spark, root):
    from pyspark.sql import functions as F
    from pyspark.sql.window import Window

    paths = source_paths(root, lambda uri: exists(spark, uri))
    frames = {}
    for relation, path in paths.items():
        if path is None:
            schema = (
                _prediction_schema()
                if relation == "il14_delay_predictions"
                else _stop_delay_schema()
            )
            frames[relation] = spark.createDataFrame([], schema)
            continue
        source = read_hudi_snapshot(spark, path)
        frames[relation] = _validate_frame(source, relation)

    frames["il14_model_evaluation"] = _model_evaluation_rows(
        spark, root, frames["il14_delay_predictions"]
    )
    position = frames["il14_latest_vehicle_positions"]
    latest = Window.partitionBy("vehicle_id").orderBy(
        F.desc("vehicle_timestamp"), F.desc("event_id"),
    )
    frames["il14_latest_vehicle_positions"] = (
        position.withColumn("_latest", F.row_number().over(latest))
        .where(F.col("_latest") == 1)
        .drop("_latest")
    )
    return frames


def _required_env(name):
    value = os.environ.get(name, "").strip()
    if not value:
        raise ValueError(f"Set {name} before refreshing the Grafana serving database")
    return value


def refresh(spark, root, jdbc_url, db_user, db_password):
    frames = source_frames(spark, root)
    stage_tables = {}
    for relation, frame in frames.items():
        if frame.limit(1).count() == 0:
            stage_tables[relation] = None
            continue
        suffix = relation.removeprefix("il14_")
        stage_name = f"il14_stage_{uuid.uuid4().hex[:12]}_{suffix}"
        (
            frame.select(*TABLE_SPECS[relation]["columns"])
            .write.format("jdbc")
            .option("url", jdbc_url)
            .option("dbtable", f"public.{stage_name}")
            .option("driver", "org.postgresql.Driver")
            .option("user", db_user)
            .option("password", db_password)
            .option("batchsize", "1000")
            .mode("overwrite")
            .save()
        )
        stage_tables[relation] = stage_name

    connection = spark._jvm.java.sql.DriverManager.getConnection(jdbc_url, db_user, db_password)
    try:
        refresh_transaction(connection, stage_tables)
    finally:
        connection.close()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--local-root", type=Path, help="Use an isolated local Hudi directory")
    args = parser.parse_args()
    root = storage_root(args.local_root)
    jdbc_url = _required_env("IL14_GRAFANA_DB_URL")
    db_user = _required_env("IL14_GRAFANA_DB_USER")
    db_password = _required_env("IL14_GRAFANA_DB_PASSWORD")
    spark = session("IL14 Grafana serving refresh", root)
    spark.sparkContext.setLogLevel("WARN")
    try:
        refresh(spark, root, jdbc_url, db_user, db_password)
        print("Committed Grafana serving refresh")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
