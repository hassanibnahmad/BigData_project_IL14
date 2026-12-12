# IL-14 VPS application

This Compose project starts the two MBTA producers, two Spark streams,
PostgreSQL, Grafana and a periodic serving refresh. It connects to the existing
IL-14 Kafka and MinIO projects over their private endpoints. It starts no new
broker or object store.

## Configure

From the repository root on the VPS, copy the template and fill in the private
values. Use the existing IL-14 Kafka listener, an existing MinIO bucket and
credentials authorized to read and write its IL-14 tables and checkpoints.
Use Route 1 for the first run.

```bash
(umask 077 && cp -n deploy/vps/.env.example .env.vps)
```

The PostgreSQL and Grafana passwords are applied when their volumes are first
initialized. The PostgreSQL database has no published port. Grafana listens on
VPS loopback port 3300 by default. Open an SSH tunnel from your workstation to
access it privately:

```bash
ssh -N -L 3300:127.0.0.1:3300 YOUR_SSH_USER@YOUR_VPS_HOST
```

Then open `http://127.0.0.1:3300` and sign in as `admin` with
`GRAFANA_ADMIN_PASSWORD`.

Before launch, confirm the three live Kafka topics exist. If an earlier
Spark process is using the same bucket and checkpoint, stop that process
before starting this one. Reuse a checkpoint only with the same Kafka topics
and offset history. A separate empty bucket can be used for an isolated run.

## Launch

```bash
docker compose -f deploy/vps/compose.yaml --env-file .env.vps config --quiet
docker compose -f deploy/vps/compose.yaml --env-file .env.vps build producer-positions spark-positions
docker compose -f deploy/vps/compose.yaml --env-file .env.vps up -d --no-build
docker compose -f deploy/vps/compose.yaml --env-file .env.vps ps
docker compose -f deploy/vps/compose.yaml --env-file .env.vps logs --tail=60 \
  producer-positions producer-stop-times spark-positions spark-mbta serving-refresh
```

Track the timestamps in PostgreSQL across two live batches while buses are active:

```bash
docker compose -f deploy/vps/compose.yaml --env-file .env.vps exec -T postgres \
  psql -U postgres -d il14 -c \
  "SELECT route_id, count(*) AS vehicles, max(vehicle_timestamp) AS latest_position
   FROM il14_latest_vehicle_positions GROUP BY route_id;"
```

On the VPS, `spark-positions` runs two queries in one Spark process with
two local worker threads and fair scheduling. The Hudi history query keeps
its ten-second trigger and existing checkpoint. The PostgreSQL query uses a
three-second trigger and `checkpoints/silver/vehicle_positions_postgres_v1`.
Both validate the Kafka records independently. The live query starts at the
latest Kafka offsets if its checkpoint is new and resumes that checkpoint
after a restart. A position can reach PostgreSQL before Hudi commits it.

The dashboard refresh skips the position table and continues to refresh the
hourly metrics and ML outputs. Use the following to compare the live and
history batch durations:

```bash
docker logs --since=5m il14-app-spark-positions-1 2>&1 |
  grep -E 'Position (serving )?batch timings'
```

Verify a fresh Route 1 bus on the map, then restart `spark-positions` and check
that the source advances again. The process logs and `docker stats --no-stream`
help diagnose slow microbatches or pressure on the shared host.

To pause the application, run
`docker compose -f deploy/vps/compose.yaml --env-file .env.vps stop`.
The PostgreSQL and Grafana volumes, Kafka logs, and MinIO checkpoints remain
available for the next start.

## Run a closed forecast hour

Pass UTC hour boundaries matching the ingested schedules. A one-off container
uses the same Spark image and credentials as the streaming services.

```bash
docker compose -f deploy/vps/compose.yaml --env-file .env.vps run --rm --no-deps spark-mbta \
  python -m spark.route_hours --stop-input mbta \
  --from-hour YYYY-MM-DDTHH:00:00Z --to-hour YYYY-MM-DDTHH:00:00Z
```

Forecast Gold becomes visible in PostgreSQL after the next serving refresh.
The daily Airflow DAGs can use the same one-off commands once integrated.
The historical observed-arrival jobs currently take local input and output
paths. They and the Grafana panels for observed Gold are separate from the
live startup.

## CI and release images

The [CI workflow](../../.github/workflows/ci.yml) checks pull requests targeting
`main` and pushes to `stream`. It validates Compose, builds both images and
runs the Spark fixtures inside the built Spark image. A successful run on
`main` publishes the same tested images to GitHub Container Registry using
the full commit SHA as the tag.

Compose can select those registry images with `IL14_IMAGE_PREFIX` set to
`ghcr.io/hassanibnahmad/bigdata_project_il14` and `IL14_IMAGE_TAG` set to the
release commit SHA. The existing manual build commands keep their local image
names by default. CI requires no Kafka, MinIO, or VPS credentials.
