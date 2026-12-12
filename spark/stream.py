"""Run checkpointed Kafka queries for Hudi history and optional live serving."""

import argparse
import os
import signal
import sys
from contextlib import contextmanager
from pathlib import Path
from time import perf_counter

if __package__ in (None, ""):
    sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from pyspark.sql import functions as F

from spark.mbta_live import stage_batch
from spark.position_serving import parse_db_credentials, publish_latest_positions
from spark.processing import process_positions, process_stops, read_gtfs
from spark.storage import (
    SILVER_DELAYS, SILVER_POSITIONS, required_env, session, storage_root, upsert_hudi, write_quarantine,
)

SOURCES = {
    "positions": ("KAFKA_TOPIC", "positions_vehicules", SILVER_POSITIONS),
    "stops": ("KAFKA_STOP_TOPIC", "stop_events_v1", SILVER_DELAYS),
}
MBTA_CHECKPOINT = "silver/mbta_live_v1"
POSITIONS_SERVING_CHECKPOINT = "silver/vehicle_positions_postgres_v1"
POSITIONS_HISTORY_POOL = "positions-history"
POSITIONS_SERVING_POOL = "positions-serving"


def kafka_records(spark, bootstrap, topic, *, starting_offsets="earliest"):
    return (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", bootstrap)
        .option("subscribe", topic)
        .option("startingOffsets", starting_offsets)
        .option("failOnDataLoss", "true")
        .load()
        .select(
            "key", "value",
            F.col("topic").alias("kafka_topic"),
            F.col("partition").alias("kafka_partition"),
            F.col("offset").alias("kafka_offset"),
            F.col("timestamp").alias("kafka_timestamp"),
        )
    )


@contextmanager
def scheduler_pool(spark, name):
    context = spark.sparkContext
    old_pool = context.getLocalProperty("spark.scheduler.pool")
    context.setLocalProperty("spark.scheduler.pool", name)
    try:
        yield
    finally:
        context.setLocalProperty("spark.scheduler.pool", old_pool)


def start_query(records, *, name, checkpoint, process_batch, trigger, interval):
    writer = (
        records.writeStream.queryName(name)
        .option("checkpointLocation", checkpoint)
        .foreachBatch(process_batch)
    )
    if trigger == "available-now":
        return writer.trigger(availableNow=True).start()
    return writer.trigger(processingTime=interval).start()


def start_stream(spark, *, source, trigger, root):
    bootstrap = os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
    if source == "mbta":
        predictions_topic = os.environ.get("KAFKA_PREDICTIONS_TOPIC", "predictions_arrets")
        schedules_topic = os.environ.get("KAFKA_SCHEDULES_TOPIC", "horaires_theoriques")
        if not predictions_topic or not schedules_topic or predictions_topic == schedules_topic:
            raise ValueError("Configure distinct Kafka topics for MBTA predictions and schedules")
        topic = f"{predictions_topic},{schedules_topic}"
        table = MBTA_CHECKPOINT
        gtfs = None
    else:
        variable, default, table = SOURCES[source]
        topic = os.environ.get(variable, default)
        gtfs = read_gtfs(spark, required_env("IL14_GTFS_URI")) if source == "stops" else None

    def write_history(batch, epoch):
        started = perf_counter()
        batch = batch.persist()
        try:
            if source == "mbta":
                stage_batch(spark, batch, root, predictions_topic=predictions_topic,
                            schedules_topic=schedules_topic)
            else:
                silver, rejected = process_stops(batch, gtfs) if gtfs else process_positions(batch)
                prepared = perf_counter()
                upsert_hudi(silver, root, table, key="event_id", ordering="kafka_offset")
                hudi_written = perf_counter()
                write_quarantine(spark, rejected, root)
                if source == "positions":
                    finished = perf_counter()
                    print(
                        f"Position batch timings batch={epoch} "
                        f"prepare_ms={(prepared - started) * 1000:.0f} "
                        f"hudi_ms={(hudi_written - prepared) * 1000:.0f} "
                        f"quarantine_ms={(finished - hudi_written) * 1000:.0f} "
                        f"total_ms={(finished - started) * 1000:.0f}",
                        flush=True,
                    )
            print(f"Completed {source} batch {epoch}", flush=True)
        finally:
            batch.unpersist()

    pool = POSITIONS_HISTORY_POOL if source == "positions" else None

    def process_batch(batch, epoch):
        with scheduler_pool(spark, pool):
            write_history(batch, epoch)

    with scheduler_pool(spark, pool):
        return start_query(
            kafka_records(spark, bootstrap, topic), name=f"il14_{source}",
            checkpoint=f"{root}/checkpoints/{table}", process_batch=process_batch,
            trigger=trigger, interval="10 seconds",
        )


def start_positions_serving_stream(spark, *, trigger, root):
    db_config = parse_db_credentials()
    bootstrap = os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
    variable, default, _ = SOURCES["positions"]
    topic = os.environ.get(variable, default)
    starting_offsets = "earliest" if trigger == "available-now" else "latest"

    def publish_batch(batch, epoch):
        started = perf_counter()
        with scheduler_pool(spark, POSITIONS_SERVING_POOL):
            silver, _ = process_positions(batch)
            published = publish_latest_positions(silver, db_config)

        print(f"Published {published} vehicle positions to PostgreSQL for batch {epoch}", flush=True)
        print(
            f"Position serving batch timings batch={epoch} vehicle_candidates={published} "
            f"total_ms={(perf_counter() - started) * 1000:.0f}",
            flush=True,
        )

    with scheduler_pool(spark, POSITIONS_SERVING_POOL):
        return start_query(
            kafka_records(spark, bootstrap, topic, starting_offsets=starting_offsets),
            name="il14_positions_postgres", checkpoint=f"{root}/checkpoints/{POSITIONS_SERVING_CHECKPOINT}",
            process_batch=publish_batch, trigger=trigger, interval="3 seconds",
        )


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--source", choices=(*SOURCES, "mbta"), required=True)
    parser.add_argument("--trigger", choices=("available-now", "continuous"), default="available-now")
    parser.add_argument("--local-root", type=Path, help="Use an isolated local Hudi and checkpoint directory")
    parser.add_argument("--publish-positions", action="store_true", help="Start a separate live query for PostgreSQL")
    args = parser.parse_args()
    if args.publish_positions and args.source != "positions":
        parser.error("--publish-positions requires --source positions")
    root = storage_root(args.local_root)
    spark_options = {"master": "local[2]", "scheduler_mode": "FAIR"} if args.publish_positions else {}
    spark = session(f"IL14 Silver {args.source}", root, **spark_options)
    spark.sparkContext.setLogLevel("WARN")
    queries = []

    def stop_requested(_signal, _frame):
        raise KeyboardInterrupt

    signal.signal(signal.SIGTERM, stop_requested)
    try:
        queries.append(start_stream(spark, source=args.source, trigger=args.trigger, root=root))
        if args.publish_positions:
            queries.append(start_positions_serving_stream(spark, trigger=args.trigger, root=root))
        if len(queries) > 1 and args.trigger == "continuous":
            spark.streams.awaitAnyTermination()
        else:
            for query in queries:
                query.awaitTermination()
    except KeyboardInterrupt:
        print(f"Stopping {args.source} stream", flush=True)
        if args.trigger == "available-now":
            raise SystemExit(130)
    finally:
        try:
            for query in reversed(queries):
                if query.isActive:
                    query.stop()
        finally:
            spark.stop()


if __name__ == "__main__":
    main()
