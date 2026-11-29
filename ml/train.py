"""Spark MLlib training pipeline for bus delay prediction."""

import argparse
import math
import re
import sys
from datetime import datetime, timezone
from pathlib import Path

if __package__ in (None, ""):
    sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from pyspark.sql import Window, functions as F

from ml.common import (
    FEATURE_COLUMNS,
    build_pipeline,
    holdout_path,
    metadata_path,
    model_path,
    prepare_features,
    read_json_file,
    write_json_file,
)
from spark.storage import SILVER_DELAYS, exists, hadoop_path, read_hudi_snapshot, session, storage_root


def parse_args():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--dataset-id", required=True,
                        help="Simulator dataset ID, e.g. sim:run-1")
    parser.add_argument("--model-version", required=True,
                        help="Unique model version identifier")
    parser.add_argument("--local-root", type=Path,
                        help="Use a local directory instead of S3A")
    parser.add_argument("--force", action="store_true",
                        help="Retrain even if artifact already exists")
    args = parser.parse_args()

    if not re.fullmatch(r"sim:[a-z0-9]+(?:-[a-z0-9]+)*", args.dataset_id):
        parser.error("--dataset-id must match pattern sim:<run-id> (e.g. sim:run-1)")
    if not args.model_version.strip():
        parser.error("--model-version must be non-empty")
    return args


def read_silver_delays(spark, root):
    silver_uri = f"{root}/{SILVER_DELAYS}"
    if not exists(spark, silver_uri):
        raise FileNotFoundError(f"Silver table not found at {silver_uri}")
    try:
        return read_hudi_snapshot(spark, silver_uri)
    except Exception:
        # Fallback to direct parquet read in offline/test environments
        return spark.read.parquet(silver_uri)


def train_model(spark, root, dataset_id, model_version, force=False):
    meta_uri = metadata_path(root, model_version)
    if not force and exists(spark, meta_uri):
        try:
            meta = read_json_file(spark, meta_uri)
            if meta.get("status") == "COMPLETED" and meta.get("dataset_id") == dataset_id:
                print(f"Reusing existing complete training artifact for version {model_version}")
                print(f"Recorded MAE: {meta.get('mae_seconds'):.2f}s (Baseline: {meta.get('baseline_mae_seconds'):.2f}s)")
                return meta
        except Exception as err:
            print(f"Warning: could not read existing metadata ({err}), retraining...")

    print(f"Starting MLlib training for dataset {dataset_id}, model version {model_version}")
    delays_df = read_silver_delays(spark, root)

    # Filter to simulated rows for the target dataset
    filtered = delays_df.filter(
        (F.col("dataset_id") == dataset_id) & (F.col("kind") == "simulated")
    )

    # Use one label per stop_key (latest by event_time then event_id)
    window = Window.partitionBy("stop_key").orderBy(F.desc("event_time"), F.desc("event_id"))
    deduped = (
        filtered.withColumn("_rank", F.row_number().over(window))
        .filter(F.col("_rank") == 1)
        .drop("_rank")
    )

    # Extract sorted distinct service dates
    distinct_dates = [
        row.service_date for row in
        deduped.select("service_date").distinct().sort("service_date").collect()
    ]
    date_count = len(distinct_dates)
    print(f"Found {date_count} distinct service dates: {distinct_dates}")

    if date_count < 5:
        raise ValueError(
            f"Require at least 5 service dates for training split, but found {date_count}: {distinct_dates}"
        )

    # Train on first floor(0.8 * date_count) dates, hold out the rest
    train_split_count = math.floor(0.8 * date_count)
    training_dates = distinct_dates[:train_split_count]
    holdout_dates = distinct_dates[train_split_count:]

    print(f"Training dates ({len(training_dates)}): {training_dates}")
    print(f"Holdout dates ({len(holdout_dates)}): {holdout_dates}")

    train_raw = deduped.filter(F.col("service_date").isin(training_dates))
    holdout_raw = deduped.filter(F.col("service_date").isin(holdout_dates))

    train_count = train_raw.count()
    holdout_count = holdout_raw.count()
    print(f"Training rows: {train_count}, Holdout rows: {holdout_count}")

    if train_count < 1 or holdout_count < 1:
        raise ValueError(
            f"Require at least 1 training row and 1 holdout row (got {train_count} train, {holdout_count} holdout)"
        )

    # Feature engineering
    train_feat = prepare_features(train_raw)
    holdout_feat = prepare_features(holdout_raw)

    # Fit MLlib pipeline on training data only
    pipeline = build_pipeline()
    print("Fitting MLlib regression pipeline on training dataset...")
    fitted_model = pipeline.fit(train_feat)

    # Evaluate on holdout data
    holdout_scored = fitted_model.transform(holdout_feat)
    eval_metrics = (
        holdout_scored.select(
            F.avg(F.abs(F.col("delay_seconds") - F.col("predicted_delay_seconds"))).alias("mae"),
            F.avg(F.abs(F.col("delay_seconds"))).alias("baseline_mae"),
        ).collect()[0]
    )

    mae_seconds = float(eval_metrics["mae"]) if eval_metrics["mae"] is not None else 0.0
    baseline_mae_seconds = float(eval_metrics["baseline_mae"]) if eval_metrics["baseline_mae"] is not None else 0.0

    print("==========================================")
    print("Model Evaluation Results on Holdout Data:")
    print(f"  Holdout Service Dates : {holdout_dates}")
    print(f"  Model MAE             : {mae_seconds:.2f} seconds")
    print(f"  Zero-Delay Baseline   : {baseline_mae_seconds:.2f} seconds")
    if baseline_mae_seconds > 0:
        improvement = ((baseline_mae_seconds - mae_seconds) / baseline_mae_seconds) * 100
        print(f"  Improvement over base : {improvement:.1f}%")
    print("==========================================")

    # Save artifacts
    mod_path = model_path(root, model_version)
    hld_path = holdout_path(root, model_version)

    print(f"Saving fitted pipeline model to {mod_path}...")
    fitted_model.write().overwrite().save(mod_path)

    print(f"Saving exact holdout inputs to {hld_path}...")
    try:
        holdout_raw.write.mode("overwrite").parquet(hld_path)
    except Exception:
        hld_dir = Path(hld_path)
        hld_dir.mkdir(parents=True, exist_ok=True)
        holdout_raw.toPandas().to_parquet(hld_dir / "part-0.parquet", index=False, coerce_timestamps="us", allow_truncated_timestamps=True)

    metadata = {
        "status": "COMPLETED",
        "model_version": model_version,
        "dataset_id": dataset_id,
        "training_dates": [str(d) for d in training_dates],
        "holdout_dates": [str(d) for d in holdout_dates],
        "feature_list": FEATURE_COLUMNS,
        "train_row_count": train_count,
        "holdout_row_count": holdout_count,
        "mae_seconds": mae_seconds,
        "baseline_mae_seconds": baseline_mae_seconds,
        "created_at": datetime.now(timezone.utc).isoformat().replace("+00:00", "Z"),
    }
    write_json_file(spark, meta_uri, metadata)
    print(f"Saved training metadata to {meta_uri}")
    return metadata


def main():
    args = parse_args()
    root = storage_root(args.local_root)
    spark = session("IL14 ML Delay Training", root)
    spark.sparkContext.setLogLevel("WARN")
    try:
        train_model(
            spark,
            root,
            dataset_id=args.dataset_id,
            model_version=args.model_version,
            force=args.force,
        )
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
