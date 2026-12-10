# Student D ML and Grafana serving

For a step-by-step French implementation record, see the [detailed report](IMPLEMENTATION_REPORT.md).

## MLlib jobs

Run from the repository root in the shared Spark 3.5 / Scala 2.12 and Hudi runtime described in [`spark/README.md`](../spark/README.md). Provide `IL14_BUCKET`, `IL14_S3_ENDPOINT`, and the matching AWS environment credentials. The Silver stop-delay Hudi table must already exist and contain at least five active service dates for the selected simulator run.

```bash
spark-submit --packages org.apache.hudi:hudi-spark3.5-bundle_2.12:1.1.1 ml/train.py \
  --dataset-id sim:<run-id> --model-version <unique-version>
spark-submit --packages org.apache.hudi:hudi-spark3.5-bundle_2.12:1.1.1 ml/predict.py \
  --model-version <same-version>
```

Include B's tested `hadoop-aws` and matching AWS SDK dependencies when using S3A. Training selects simulated rows from one dataset, deduplicates by `stop_key` using event time then event ID, splits distinct service dates chronologically (80% floor), and fits the route indexer and Random Forest only on the training rows. The route indexer keeps an unseen-route bucket. The holdout report records model and zero-delay baseline MAE in seconds. A completed artifact at `models/delay_v1/<version>/` contains the model, exact holdout rows, split dates, feature list and metrics. Re-running training with the same version and dataset reuses it; a conflicting or incomplete version fails without replacing it. Choose a new version for each new training run.

`predict.py` uses only the completed artifact's retained holdout rows, forecasts at scheduled arrival minus five minutes, and upserts `gold/delay_predictions_v1` using the contract hash of `[model_version, stop_key]`.

### Historical MBTA backtest

The optional `mbta-history` source uses the five public LAMP bus-event files and archived 2026 GTFS stop times supplied for this run. It is an offline backtest on **observed** arrivals, not simulated data: rows are matched by GTFS trip, stop and sequence, filtered to the GTFS active-date range, and scored as `tm_actual_arrival_dt - stop_times.arrival_time`. GTFS times are interpreted in `America/New_York` using the contract's noon-based elapsed-time rule. Records without an actual arrival or a valid schedule match are excluded. The job writes only the model artifact and Gold holdout predictions; it does not populate `silver/stop_delays_v1`.

Download the source files to local, untracked storage first. In PowerShell, for example:

```powershell
New-Item -ItemType Directory -Force data\mbta | Out-Null
16,17,18,19,20 | ForEach-Object {
  $day = "202611$($_)"
  Invoke-WebRequest "https://performancedata.mbta.com/lamp/bus_vehicle_events/$day.parquet" `
    -OutFile "data\mbta\$day.parquet"
}
Invoke-WebRequest https://performancedata.mbta.com/lamp/gtfs_archive/2026/stop_times.parquet `
  -OutFile data\mbta\stop_times.parquet
```

The historical adapter uses the actual-arrival field `tm_actual_arrival_dt`; it does not read or restore the deprecated `gtfs_arrival_dt` importer. Until the Parquet schemas are confirmed for every source revision, field names are centralized in [`ml/historical-columns.example.json`](../ml/historical-columns.example.json). Copy that file to an untracked local JSON config, edit only the mappings that differ, and pass `--historical-columns <path>` to training. The resolved mappings are recorded with the model artifact.

Train on the first four service dates and hold out the fifth:

```bash
spark-submit --packages org.apache.hudi:hudi-spark3.5-bundle_2.12:1.1.1,org.apache.hadoop:hadoop-aws:3.3.4 \
  ml/train.py --source mbta-history --dataset-id mbta-history:20261116-20261120 \
  --model-version mbta-lamp-20261116-20-v1 \
  --event-parquet data/mbta/20261116.parquet \
  --event-parquet data/mbta/20261117.parquet \
  --event-parquet data/mbta/20261118.parquet \
  --event-parquet data/mbta/20261119.parquet \
  --event-parquet data/mbta/20261120.parquet \
  --gtfs-stop-times data/mbta/stop_times.parquet \
  --historical-columns ml/historical-columns.example.json
spark-submit --packages org.apache.hudi:hudi-spark3.5-bundle_2.12:1.1.1,org.apache.hadoop:hadoop-aws:3.3.4 \
  ml/predict.py --model-version mbta-lamp-20261116-20-v1
```

The completed artifact records the public source URLs, source file SHA-256 digests, resolved source-column mappings, dataset ID, split dates, MAE metrics and exact holdout rows. The model features are route, stop sequence and scheduled local hour/weekday only; actual arrival is retained strictly as the training/evaluation label and never enters preprocessing or the feature vector. Use a new model version for each new training run. Gold predictions keep the `mbta-history:20261116-20261120` dataset ID; the dashboard labels them **Model predictions on historical MBTA**. The default simulated-Silver training command remains unchanged.

## Refresh serving relations

Configure these values in the Spark refresh-job environment; do not put credentials in the repository:

| Variable | Purpose |
|---|---|
| `IL14_GRAFANA_DB_URL` | PostgreSQL JDBC URL, for example `jdbc:postgresql://postgres:5432/il14` |
| `IL14_GRAFANA_DB_USER` / `IL14_GRAFANA_DB_PASSWORD` | Dedicated serving-writer credentials |

Supply a PostgreSQL JDBC driver compatible with the runtime using B's Spark package configuration or `--jars`. Then run:

```bash
spark-submit --packages org.apache.hudi:hudi-spark3.5-bundle_2.12:1.1.1 \
  --jars <postgresql-jdbc-driver.jar> grafana/refresh_serving.py
```

The job requires Silver vehicle positions and Gold route hours. It allows absent stop-delay Silver and ML prediction Hudi paths, initializes their PostgreSQL serving relations empty, and creates a derived `il14_model_evaluation` relation by joining completed model artifacts' exact holdout labels with their Gold predictions. A present but unreadable or invalid Hudi source fails the refresh. Vehicle positions are reduced to the latest observation per vehicle by timestamp and event ID. Non-empty relations are staged, then all serving relations are replaced together in one PostgreSQL transaction; timestamps are converted from UTC Spark timestamps to `timestamptz`. The evaluation relation exposes actual LAMP holdout delays separately from simulated labels and model predictions; it is not an extra Hudi Gold table or a change to the shared prediction schema.

## Grafana database access

Provision a separate PostgreSQL login for Grafana and a writer login for the refresh job. Use a secret manager or an untracked deployment environment file to supply passwords. For a database administrator, the grants can be applied as follows (replace the role/password placeholders using the deployment's secret-management process):

```sql
CREATE ROLE il14_grafana_readonly LOGIN PASSWORD '<set outside the repository>';
GRANT CONNECT ON DATABASE il14 TO il14_grafana_readonly;
GRANT USAGE ON SCHEMA public TO il14_grafana_readonly;
GRANT SELECT ON public.il14_latest_vehicle_positions,
  public.il14_route_hourly, public.il14_delay_predictions,
  public.il14_stop_delays, public.il14_model_evaluation TO il14_grafana_readonly;
```

The serving writer must be able to create the serving and temporary staging tables and replace their rows. If serving tables are created by another database owner, grant the writer the required `INSERT`, `DELETE`, and `CREATE` privileges and grant the read-only role `SELECT` on those relations. Do not grant the Grafana login write privileges.

The root `docker-compose.yml` includes PostgreSQL and Grafana services in addition to the pre-existing Kafka service. Configure these local-only variables in the ignored `.env` before starting them: `IL14_POSTGRES_ADMIN_PASSWORD`, `IL14_GRAFANA_ADMIN_PASSWORD`, and `IL14_GRAFANA_READONLY_DB_PASSWORD`. The read-only role defaults to `il14_grafana_readonly`; optionally set `IL14_GRAFANA_READONLY_DB_USER`, `IL14_POSTGRES_DB`, and `IL14_POSTGRES_ADMIN_USER`. Then run `docker compose up -d postgres grafana`; PostgreSQL health gates Grafana startup. PostgreSQL is exposed only on `127.0.0.1:5432` and Grafana on `127.0.0.1:3000`. Provision the separate Grafana read-only role in PostgreSQL before relying on the datasource; use the grants above and grant `SELECT` on the serving tables after their first refresh. Grafana's datasource points only at PostgreSQL, never directly at Hudi/S3.

Run the serving refresh once to create all five relations before applying the table-level `SELECT` grants.

The provisioned dashboard includes route, dataset and service-date selectors plus the time range; a vehicle map; hourly delay averages and stop counts; punctuality within five minutes; model holdout predictions and actual-versus-predicted evaluation; and source freshness/status indicators. Series distinguish **MBTA realtime predicted delay**, **simulated delay**, **Observed MBTA actual delay (LAMP holdout)**, **Model prediction on historical MBTA**, and **Model prediction on simulation**. The freshness table reports `OK`, `ALERT`, or `NO DATA`; these are visible dashboard status indicators, not externally routed notifications. The historical observed series comes from retained model holdout artifacts and is not mislabeled as live MBTA realtime data.
