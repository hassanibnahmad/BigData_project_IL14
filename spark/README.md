# Student C — Spark processing

## Historical observed delays

The batch job reads a daily MBTA LAMP `bus_vehicle_events` Parquet file and the
matching year's LAMP GTFS archive `stop_times` Parquet file. It uses
`tm_actual_arrival_dt` for the observed time and joins `trip_id_gtfs`, `stop_id`
and `gtfs_stop_sequence` to the archived timetable records valid on the
requested MBTA service date. Both timestamps are retained in UTC.

For Route 1 on November 20, 2026, download the [arrival records](https://performancedata.mbta.com/lamp/bus_vehicle_events/20261120.parquet)
and [GTFS stop times](https://performancedata.mbta.com/lamp/gtfs_archive/2026/stop_times.parquet).
With Java 17 and Spark 3.5.9 for Scala 2.12, run from the repository root:

```bash
spark-submit --packages org.apache.hudi:hudi-spark3.5-bundle_2.12:1.1.1 \
  spark/observed_delays.py \
  --arrivals /tmp/il14-historical-data/20261120.parquet \
  --gtfs-stop-times /tmp/il14-historical-data/stop_times_2026.parquet \
  --service-date 2026-11-20 --route-id 1 \
  --local-root /tmp/il14-observed-route1
```

The separate Copy-on-Write table is `silver/mbta_observed_stop_delays_v1` below
the local root. Each matched visit has a stable `stop_key`, service date, route,
trip, stop, stop sequence, both timestamps, signed delay in seconds and
computation time. A successful run refreshes the full route and service date.
It excludes missing timestamps, missing GTFS identities, unmatched schedules
and visits with conflicting timestamps. Running with zero matches fails.

The same batch also writes `gold/mbta_observed_coverage_v1` for that route and
service date. It keeps source row counts (input records, missing actual time,
missing GTFS identity and candidates) and distinct visit counts (candidates,
matches, unmatched schedules, conflicting actual times and conflicting
schedules). Match counts describe the supplied records and do not measure the
proportion of all scheduled visits that were observed.

After the historical batch succeeds, compute observed hourly Gold from Silver:

```bash
spark-submit --packages org.apache.hudi:hudi-spark3.5-bundle_2.12:1.1.1 \
  spark/observed_route_hours.py \
  --service-date 2026-11-20 --route-id 1 \
  --early-tolerance-seconds 60 --late-tolerance-seconds 300 \
  --local-root /tmp/il14-observed-route1
```

`gold/mbta_observed_route_hourly_v1` contains one row per service date, route
and **scheduled UTC hour** with matched, early, on-time and late counts, the
three percentages on a 0–100 scale, and mean, median, P90 and maximum signed
delay in seconds. Median and P90 use Spark SQL's exact interpolated percentiles.
The default on-time window includes both bounds: 60 seconds early through
300 seconds late. Each row records the tolerances used. To calculate daily
punctuality, divide summed on-time counts by summed matched counts. Recompute
daily percentiles from Silver. Run the historical and hourly jobs sequentially
with one writer per table. These tables are separate from the forecast outputs.

## Offline fixture

This local PySpark job reads the shared Kafka fixture as a batch, validates the JSON payloads, joins stop events to the extracted GTFS files, and computes Silver rows, quarantine records and Gold route-hour metrics. The job checks these results against the contract fixture and exits with an error if they differ.

From the repository root, use an environment with Java 17 and run:

```bash
python3 -m pip install -r spark/requirements-offline.txt
SPARK_LOCAL_IP=127.0.0.1 python3 -B -m spark.offline
```

Add `--output /tmp/il14-offline-results.json` to save the full logical rows in a new file. The output includes the original key and value in Base64 for quarantined records. Use a different path for a repeat export.

The expected hourly results for route 1 are **+300 seconds predicted** and **−120 seconds simulated**. The same run must return one Silver position, four distinct Silver stop delays, and two rejected records. The fixture includes a trip scheduled after midnight, a republished estimate, and an estimate issued after scheduled arrival. See the [fixture details](../contracts/team/fixtures/README.md).

## Kafka and Hudi

Use the same Python dependencies as the offline job and a Spark 3.5.9 / Scala 2.12 runtime. The examples use the matching Spark Kafka connector and Hudi 1.1.1. For MinIO, include `org.apache.hadoop:hadoop-aws` matching the Hadoop version bundled with your runtime (3.3.4 for the pinned PySpark distribution) and its matching AWS SDK dependencies. B supplies the shared runtime. [Deployment contract](../contracts/team/integration.md)

```bash
export KAFKA_BOOTSTRAP_SERVERS=localhost:9092
export IL14_GTFS_URI="$PWD/contracts/team/fixtures/gtfs"
export PYTHONPATH="$PWD${PYTHONPATH:+:$PYTHONPATH}"
export SPARK_LOCAL_IP=127.0.0.1
PACKAGES=org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.9,org.apache.hudi:hudi-spark3.5-bundle_2.12:1.1.1
STATE=/tmp/il14-spark-demo

spark-submit --master 'local[2]' --packages "$PACKAGES" spark/stream.py \
  --source positions --trigger available-now --local-root "$STATE"
spark-submit --master 'local[2]' --packages "$PACKAGES" spark/stream.py \
  --source stops --trigger available-now --local-root "$STATE"
spark-submit --master 'local[2]' --packages "$PACKAGES" spark/route_hours.py \
  --from-hour 2026-11-11T06:00:00Z --to-hour 2026-11-11T07:00:00Z --local-root "$STATE"
```

Use fresh topics and a new state directory for a new fixture run. Publish the fixture records to the broker before running the jobs. Use the same state directory when checking restart behavior. The default topic names are `positions_vehicules` and `stop_events_v1`. Set `KAFKA_TOPIC` and `KAFKA_STOP_TOPIC` if the broker provisions different names. See the [fixture publication instructions](../contracts/team/fixtures/README.md).

- `available-now` processes the current backlog and exits. `continuous` keeps consuming through 10-second microbatches. Run at most one writer for each source and its checkpoint.
- The two streams maintain separate checkpoints under `checkpoints/silver/`. A batch succeeds after the Hudi upsert and quarantine writes finish. A retry uses the same logical record keys and Kafka offset paths.
- Shared deployment omits `--local-root` and sets `IL14_BUCKET`, `IL14_S3_ENDPOINT`, `AWS_ACCESS_KEY_ID`, and `AWS_SECRET_ACCESS_KEY`. Provide the exact GTFS snapshot URI to the stop stream. Make the Python modules and dependencies available to all Spark workers and the contract files available to the driver.
- For the hourly job, use UTC hour boundaries. The start is inclusive and the end is exclusive. In Airflow, use B's agreed hourly window. [Student C contract](../contracts/team/student-c/README.md)

Use `--publish-positions` with `--source positions` to launch a second Spark
query from the same Kafka topic. It validates each position and upserts the
latest GPS report per vehicle to PostgreSQL. It owns its PostgreSQL table,
runs on a three-second trigger in continuous mode, and checkpoints separately
from Hudi at `checkpoints/silver/vehicle_positions_postgres_v1`. An empty
continuous checkpoint begins at the latest Kafka offsets. `available-now`
starts at the earliest offsets when using a fresh checkpoint. Both queries
share one Spark process, so a failed query may restart that process under
the deployment's restart policy.

## Live MBTA input from Student A

A publishes `predictions_arrets` and `horaires_theoriques` alongside the existing position topic. Select `--source mbta` to consume the two new topics. This source uses the published schedules and does not require `IL14_GTFS_URI`. The original `--source stops` remains available for the simulator and its GTFS snapshot.

```bash
# Use the same PACKAGES, STATE, and KAFKA_BOOTSTRAP_SERVERS as above.
spark-submit --master 'local[2]' --packages "$PACKAGES" spark/stream.py \
  --source mbta --trigger available-now --local-root "$STATE"
spark-submit --master 'local[2]' --packages "$PACKAGES" spark/route_hours.py \
  --from-hour 2026-11-21T19:00:00Z --to-hour 2026-11-21T20:00:00Z \
  --stop-input mbta --local-root "$STATE"
```

- Override the topic names with `KAFKA_PREDICTIONS_TOPIC` and `KAFKA_SCHEDULES_TOPIC` only if the broker uses different names. The two topics share their own checkpoint under `checkpoints/silver/mbta_live_v1`.
- Spark stages validated rows in `silver/mbta_predictions_v1` and `silver/mbta_schedules_v1`. Each table retains A's columns, the four Kafka metadata fields and `record_id`, a hash of topic, partition and offset. Hudi upserts by `record_id`, so retries reuse each source observation while prediction revisions and reversions stay visible. Retain staging history for the full pending-match and backfill periods.
- Each microbatch refreshes affected stop matches in `silver/mbta_stop_delays_v1` and removes comparisons made obsolete by schedule changes. A match can appear when either topic advances. The matched row key hashes the prediction record ID and comparison type. The schedule Kafka offset orders updates to the row. [Matched Silver schema](../contracts/team/schemas/silver_mbta_stop_delay.schema.json)
- The join uses `schedule_id`, `service_date`, route, trip, stop and stop sequence. Delay is predicted time minus scheduled time in seconds. The hourly job recomputes the same join as of its computation time from the two staged histories, using the newest eligible schedule revision by Kafka offset.
- Silver keeps arrival and departure comparisons separate. The existing Gold table remains an **arrival-delay** table. Departure-only updates and unresolved predictions do not affect Gold counts. A supplies `ingested_at` as the observation-time proxy. Gold includes only estimates made by scheduled arrival for the existing hourly metric.
- `--stop-input mbta` combines MBTA arrival estimates with the simulated arrivals in the existing Silver table, if that table exists. A recalculation removes live route hours that lose all eligible matches after a schedule correction. Use a fresh storage and checkpoint generation when switching live providers or recreating the Kafka topics.

Run `SPARK_LOCAL_IP=127.0.0.1 python3 -B -m spark.mbta_fixture` without a broker to verify A's matched pair, a departure-only pair, missing dates, delayed schedules, and prediction reversions. [Student A's matched live pair](../docs/STUDENT_A_IMPLEMENTATION_REPORT.md#6-end-to-end-verification)
