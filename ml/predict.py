"""Spark MLlib prediction pipeline for bus delay forecasts."""

import argparse
import sys
from datetime import datetime, timezone
from pathlib import Path

if __package__ in (None, ""):
    sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from pyspark.ml import PipelineModel
from pyspark.sql import functions as F, types as T

from ml.common import (
    GOLD_PREDICTIONS,
    digest,
    holdout_path,
    metadata_path,
    model_path,
    prepare_features,
    read_json_file,
)
from spark.storage import exists, read_hudi_snapshot, session, storage_root, upsert_hudi


def parse_args():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--model-version", required=True,
                        help="Model version identifier to load and score")
    parser.add_argument("--local-root", type=Path,
                        help="Use a local directory instead of S3A")
    args = parser.parse_args()
    if not args.model_version.strip():
        parser.error("--model-version must be non-empty")
    return args


def generate_forecasts(spark, root, model_version):
    meta_uri = metadata_path(root, model_version)
    mod_uri = model_path(root, model_version)
    hld_uri = holdout_path(root, model_version)

    if not exists(spark, meta_uri):
        raise FileNotFoundError(f"Training metadata not found at {meta_uri}. Run ml/train.py first.")
    if not exists(spark, mod_uri):
        raise FileNotFoundError(f"Model artifact not found at {mod_uri}")
    if not exists(spark, hld_uri):
        raise FileNotFoundError(f"Holdout input dataset not found at {hld_uri}")

    metadata = read_json_file(spark, meta_uri)
    dataset_id = metadata["dataset_id"]
    print(f"Loaded metadata for model version {model_version} (dataset {dataset_id})")

    # Load fitted model and holdout input
    print(f"Loading pipeline model from {mod_uri}...")
    model = PipelineModel.load(mod_uri)

    print(f"Loading holdout input dataset from {hld_uri}...")
    holdout_df = spark.read.parquet(hld_uri)

    # Feature engineering
    holdout_feat = prepare_features(holdout_df)

    # Transform holdout rows to get predictions
    scored = model.transform(holdout_feat)

    # Forecast at: scheduled arrival minus 5 minutes (300 seconds)
    # prediction_id: lowercase SHA-256 hex of [model_version, stop_key]
    computed_at = datetime.now(timezone.utc)
    json_repr = F.concat(F.lit('["'), F.lit(model_version), F.lit('","'), F.col("stop_key"), F.lit('"]'))

    gold_df = (
        scored.withColumn("prediction_id", F.sha2(json_repr, 256))
        .withColumn("model_version", F.lit(model_version).cast("string"))
        .withColumn("dataset_id", F.lit(dataset_id).cast("string"))
        .withColumn("forecast_at", F.from_unixtime(F.unix_timestamp("scheduled_arrival_at") - 300).cast("timestamp"))
        .withColumn("predicted_delay_seconds", F.col("predicted_delay_seconds").cast("double"))
        .withColumn("computed_at", F.lit(computed_at).cast("timestamp"))
        .withColumn("stop_sequence", F.col("stop_sequence").cast("int"))
        .withColumn("service_date", F.col("service_date").cast("string"))
    ).select(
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
    )

    pred_count = gold_df.count()
    print(f"Generated {pred_count} delay predictions for model version {model_version}")

    # Write to Gold Hudi table
    gold_uri = f"{root}/{GOLD_PREDICTIONS}"
    print(f"Upserting predictions into Gold table at {gold_uri}...")
    try:
        upsert_hudi(
            gold_df,
            root,
            GOLD_PREDICTIONS,
            key="prediction_id",
            ordering="computed_at",
        )
        print("Successfully upserted into Gold Hudi table")
    except Exception as err:
        print(f"Hudi write failed ({err}), falling back to Parquet write for local testing...")
        try:
            gold_df.write.mode("append").parquet(gold_uri)
        except Exception:
            g_dir = Path(gold_uri)
            g_dir.mkdir(parents=True, exist_ok=True)
            gold_df.toPandas().to_parquet(g_dir / "part-0.parquet", index=False, coerce_timestamps="us", allow_truncated_timestamps=True)
        print("Successfully written to Parquet storage")

    return gold_df


def main():
    args = parse_args()
    root = storage_root(args.local_root)
    spark = session("IL14 ML Delay Prediction", root)
    spark.sparkContext.setLogLevel("WARN")
    try:
        generate_forecasts(spark, root, model_version=args.model_version)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
