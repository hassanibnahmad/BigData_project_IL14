"""Apply a completed v1 model to its retained holdout rows and publish Hudi Gold."""

import argparse
import sys
from datetime import datetime, timezone
from pathlib import Path

if __package__ in (None, ""):
    sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from ml.common import FEATURE_COLUMNS, PREDICTION_COLUMNS, PREDICTION_INPUT_COLUMNS, validate_model_version
from ml.train import MODEL_ROOT, _read_metadata
from spark.storage import exists, session, storage_root, upsert_hudi

GOLD_PREDICTIONS = "gold/delay_predictions_v1"


def gold_predictions(scored_rows, model_version, computed_at):
    """Project holdout model scores to the immutable Gold prediction contract."""
    from pyspark.sql import functions as F

    return scored_rows.select(
        F.sha2(
            F.to_json(F.array(F.lit(model_version), F.col("stop_key"))),
            256,
        ).alias("prediction_id"),
        F.lit(model_version).alias("model_version"),
        F.col("dataset_id"),
        F.col("stop_key"),
        F.col("route_id"),
        F.col("trip_id"),
        F.col("stop_id"),
        F.col("stop_sequence").cast("int"),
        F.col("service_date").cast("string"),
        F.col("scheduled_arrival_at").cast("timestamp"),
        F.expr("scheduled_arrival_at - INTERVAL 5 MINUTES").alias("forecast_at"),
        F.col("predicted_delay_seconds").cast("double"),
        F.lit(computed_at).cast("timestamp").alias("computed_at"),
    ).select(*PREDICTION_COLUMNS)


def predict(spark, root, model_version):
    from pyspark.ml import PipelineModel
    from pyspark.sql import functions as F

    model_version = validate_model_version(model_version)
    artifact_uri = f"{root}/{MODEL_ROOT}/{model_version}"
    metadata = _read_metadata(spark, f"{artifact_uri}/metadata.json")
    if metadata is None or metadata.get("status") != "complete":
        raise FileNotFoundError(f"No completed training artifact for model version {model_version}")
    if metadata.get("model_version") != model_version:
        raise ValueError(f"Training artifact metadata does not match model version {model_version}")
    if metadata.get("features") != list(FEATURE_COLUMNS):
        raise ValueError(f"Training artifact {model_version} does not match the v1 feature contract")
    model_relative = metadata.get("model_path")
    test_relative = metadata.get("test_rows_path")
    if model_relative != "model" or test_relative != "test_rows":
        raise ValueError(f"Training artifact {model_version} has invalid model or test-row paths")
    model_uri = f"{artifact_uri}/{model_relative}"
    test_uri = f"{artifact_uri}/{test_relative}"
    if not exists(spark, model_uri) or not exists(spark, test_uri):
        raise ValueError(f"Completed training artifact {model_version} is missing its model or exact test rows")

    model = PipelineModel.load(model_uri)
    holdout = spark.read.parquet(test_uri)
    expected_test_columns = set(PREDICTION_INPUT_COLUMNS) | set(FEATURE_COLUMNS[2:])
    if not expected_test_columns.issubset(holdout.columns):
        missing = sorted(expected_test_columns - set(holdout.columns))
        raise ValueError(f"Retained holdout rows are missing contract fields: {', '.join(missing)}")
    computed_at = datetime.now(timezone.utc).replace(microsecond=0)
    scored = model.transform(holdout)
    invalid = scored.where(
        F.col("predicted_delay_seconds").isNull()
        | F.isnan("predicted_delay_seconds")
        | (F.abs(F.col("predicted_delay_seconds")) > F.lit(1.7976931348623157e308))
    )
    if invalid.limit(1).count():
        raise ValueError("Model produced a null or non-finite predicted delay")

    gold = gold_predictions(scored, model_version, computed_at)
    upsert_hudi(
        gold,
        root,
        GOLD_PREDICTIONS,
        key="prediction_id",
        ordering="computed_at",
    )
    print(f"Published holdout predictions for model {model_version} to {root}/{GOLD_PREDICTIONS}")
    return gold


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--model-version", required=True)
    parser.add_argument("--local-root", type=Path, help="Use an isolated local Hudi directory")
    args = parser.parse_args()
    root = storage_root(args.local_root)
    spark = session("IL14 MLlib delay predictions", root)
    spark.sparkContext.setLogLevel("WARN")
    try:
        predict(spark, root, args.model_version)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
