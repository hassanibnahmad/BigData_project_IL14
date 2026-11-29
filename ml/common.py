"""Shared constants and helpers for MLlib delay prediction."""

import hashlib
import json
import os
import sys
from datetime import datetime, timezone
from pathlib import Path

if __package__ in (None, ""):
    sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from pyspark.ml import Pipeline
from pyspark.ml.feature import OneHotEncoder, StringIndexer, VectorAssembler
from pyspark.ml.regression import RandomForestRegressor
from pyspark.sql import functions as F, types as T

GOLD_PREDICTIONS = "gold/delay_predictions_v1"
MODELS_PREFIX = "models/delay_v1"
FEATURE_COLUMNS = ["route_id", "stop_sequence", "hour", "day_of_week"]


def digest(parts):
    """Compute deterministic SHA-256 hex digest of a JSON array without ASCII escaping."""
    raw = json.dumps(parts, separators=(",", ":"), ensure_ascii=False)
    return hashlib.sha256(raw.encode("utf-8")).hexdigest()


def model_dir(root, version):
    return f"{root}/{MODELS_PREFIX}/{version}"


def model_path(root, version):
    return f"{model_dir(root, version)}/model"


def holdout_path(root, version):
    return f"{model_dir(root, version)}/holdout.parquet"


def metadata_path(root, version):
    return f"{model_dir(root, version)}/metadata.json"


def prepare_features(df):
    """Derive local hour and day of week in MBTA agency timezone (America/New_York)."""
    local_ts = F.from_utc_timestamp(F.col("scheduled_arrival_at"), "America/New_York")
    return (
        df.withColumn("hour", F.hour(local_ts).cast("int"))
        .withColumn("day_of_week", F.dayofweek(local_ts).cast("int"))
        .withColumn("stop_sequence", F.col("stop_sequence").cast("int"))
        .withColumn("route_id", F.col("route_id").cast("string"))
    )


def build_pipeline():
    """Build Spark MLlib regression pipeline handling unseen routes."""
    indexer = StringIndexer(
        inputCol="route_id",
        outputCol="route_index",
        handleInvalid="keep",
    )
    encoder = OneHotEncoder(
        inputCols=["route_index"],
        outputCols=["route_vec"],
        handleInvalid="keep",
    )
    assembler = VectorAssembler(
        inputCols=["route_vec", "stop_sequence", "hour", "day_of_week"],
        outputCol="features",
        handleInvalid="keep",
    )
    regressor = RandomForestRegressor(
        featuresCol="features",
        labelCol="delay_seconds",
        predictionCol="predicted_delay_seconds",
        numTrees=20,
        maxDepth=8,
        seed=42,
    )
    return Pipeline(stages=[indexer, encoder, assembler, regressor])


def write_json_file(spark, uri, data):
    """Write a JSON object to a Hadoop/local URI."""
    context = spark.sparkContext
    jvm = context._jvm
    path = jvm.org.apache.hadoop.fs.Path(uri)
    fs = path.getFileSystem(context._jsc.hadoopConfiguration())
    fs.mkdirs(path.getParent())
    out = fs.create(path, True)
    try:
        content = json.dumps(data, indent=2).encode("utf-8")
        out.write(bytearray(content))
    finally:
        out.close()


def read_json_file(spark, uri):
    """Read a JSON object from a Hadoop/local URI."""
    context = spark.sparkContext
    jvm = context._jvm
    path = jvm.org.apache.hadoop.fs.Path(uri)
    fs = path.getFileSystem(context._jsc.hadoopConfiguration())
    stream = fs.open(path)
    try:
        reader = jvm.java.io.BufferedReader(jvm.java.io.InputStreamReader(stream, "UTF-8"))
        lines = []
        while True:
            line = reader.readLine()
            if line is None:
                break
            lines.append(line)
        return json.loads("\n".join(lines))
    finally:
        stream.close()
