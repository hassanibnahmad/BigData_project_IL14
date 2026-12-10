# D — MLlib and Grafana

**Owns Sections 5 and 6.** Work in `ml/`, `grafana/` and Grafana/serving portions of Compose. C produces Silver and operational Gold. B provides the runtime and orchestrates your jobs.

## Your handoff

You use C's Silver simulated arrivals to train and evaluate the model. For Grafana, you serve C's vehicle positions and hourly metrics alongside your own model results. B schedules the jobs and supplies the Spark/Hudi runtime. A supplies the simulator history needed for the chronological split.

Start with the expected Silver and Gold fixture rows to build the dashboard and serving queries. Prepare the ML pipeline in parallel. The fixture has one service date, so the training acceptance run needs at least five active dates from A's simulator. Give B your launch commands and version parameters. Give the team the dashboard access details and model evaluation results. Use the shared [data contract](../data.md), [deployment settings](../integration.md), and [offline fixture](../fixtures/README.md).

## MLlib

V1 trains and evaluates on simulated arrivals. The target is `delay_seconds` from `silver/stop_delays_v1` rows whose kind is `simulated`. Live MBTA estimates remain operational predictions from A's feed. A real observed arrival source and a new validation plan are required for observed-delay model evaluation.

- Use one label per `stop_key` (latest by event time then event ID). Features for v1 are route ID, stop sequence, scheduled local hour and scheduled local day of week. All are known from the static schedule. Fit preprocessing on training data only and handle unseen routes. Use Spark MLlib regression and report MAE in seconds beside the zero-delay baseline.
- Select one simulator dataset with `--dataset-id`. Sort its distinct service dates. Require at least five dates, with at least one training row and one holdout row. Train on the first floor(0.8 × date count) dates and hold out the rest. Keep evaluation dates outside training. The tiny integration fixture verifies wiring, while A's multi-day simulator history drives training.
- Forecasts in v1 are offline simulated predictions. Their `forecast_at` is the scheduled arrival minus five minutes. The forecast is computed retrospectively using schedule features available at that time. Score only the model's holdout service dates. Save the exact holdout input alongside the model so a retry uses the same rows. Document model metrics and save the model with its dataset ID, split and feature list at `s3a://<bucket>/models/delay_v1/<model_version>/`. Assign a unique version per training artifact.
- Write [Gold ML predictions](../schemas/gold_delay_prediction.schema.json). Use `prediction_id = hash([model_version, stop_key])`. Store prediction seconds as a finite DOUBLE. Write `computed_at` at real execution time. Gold recomputes a given model's forecast idempotently.

Provide `spark-submit ml/train.py --dataset-id <sim:run-id> --model-version <version>` and `spark-submit ml/predict.py --model-version <version>`. B supplies the version and passes the same one to both jobs. Reuse an existing complete training artifact for the same version. Stage artifacts until complete and return nonzero on a failed run.

### Historical MBTA backtest

An optional offline mode trains on actual historical MBTA stop arrivals from LAMP Parquet data. It is not simulation data and is never labeled `kind=simulated`. The job joins `bus_vehicle_events.trip_id_gtfs`, `stop_id` and `gtfs_stop_sequence` to the 2026 GTFS `stop_times.trip_id`, `stop_id` and `stop_sequence`, requiring the service date to fall within the GTFS active-date range. Its label is observed `tm_actual_arrival_dt` minus the GTFS scheduled arrival, with GTFS times converted using the agency timezone and noon-based elapsed-time rule. Records without an actual arrival or a valid schedule match are excluded.

Use dataset IDs in the `mbta-history:YYYYMMDD-YYYYMMDD` form. With the five supplied service dates, the chronological split uses November 16–19 for training and November 20 for holdout. The completed model artifact records source filenames, public source URLs, local-file SHA-256 digests, split dates, metrics and exact holdout rows. Predictions retain this historical dataset ID, and the dashboard labels them **Model predictions on historical MBTA**. This mode does not write historical rows into `silver/stop_delays_v1`; the existing simulated-Silver training path remains the default.

```bash
spark-submit --packages org.apache.hudi:hudi-spark3.5-bundle_2.12:1.1.1,org.apache.hadoop:hadoop-aws:3.3.4 \
  ml/train.py --source mbta-history --dataset-id mbta-history:20261116-20261120 \
  --model-version mbta-lamp-20261116-20-v1 \
  --event-parquet data/mbta/20261116.parquet \
  --event-parquet data/mbta/20261117.parquet \
  --event-parquet data/mbta/20261118.parquet \
  --event-parquet data/mbta/20261119.parquet \
  --event-parquet data/mbta/20261120.parquet \
  --gtfs-stop-times data/mbta/stop_times.parquet
spark-submit --packages org.apache.hudi:hudi-spark3.5-bundle_2.12:1.1.1,org.apache.hadoop:hadoop-aws:3.3.4 \
  ml/predict.py --model-version mbta-lamp-20261116-20-v1
```

## Grafana

Provide a PostgreSQL serving database (`il14`), a Grafana PostgreSQL datasource, and `spark-submit grafana/refresh_serving.py`. Refresh the relations below from Hudi snapshots, through staging and one transaction so Grafana sees complete reads. Each relation uses the logical columns of its source schema. Map UTC timestamps to PostgreSQL `timestamptz`.

| PostgreSQL relation | Hudi source / rule |
|---|---|
| `il14_latest_vehicle_positions` | Silver positions, latest per vehicle by `vehicle_timestamp`, then `event_id`. |
| `il14_route_hourly` | Gold route hours, all rows. |
| `il14_delay_predictions` | Gold ML predictions, all rows. Empty until an ML run succeeds. |

Initialize the prediction relation with the contracted columns even if its Hudi table has never been created. Treat an absent prediction path as an empty input on the initial refresh. An unreadable or invalid existing table fails the refresh.

Expose a vehicle map and hourly estimates for live or simulated datasets, with clear labels for **MBTA predicted delay**, **simulated delay**, **model predictions on simulation**, and **Model predictions on historical MBTA**. Show stop counts alongside averages. Let users filter by route, date range and dataset where applicable. Query only the serving database from Grafana. Give Grafana a read-only login and keep write credentials for the refresh job.

**Acceptance:** A refresh exposes the fixture's live estimate and simulated delay separately. Grafana shows a position and both route-hour series. The default training run on at least five simulator service dates saves a model and publishes holdout predictions. The optional historical MBTA run uses matched actual arrivals and five chronological service dates; both modes record split dates and MAE metrics.

## Repository entry points

- `ml/train.py`, `ml/historical.py` and `ml/predict.py` implement the staged, versioned MLlib runs and Hudi Gold upsert. Detailed commands and artifact contents are in [`grafana/README.md`](../../../grafana/README.md#student-d-ml-and-grafana-serving).
- `grafana/refresh_serving.py` refreshes the three PostgreSQL serving relations from Hudi snapshots. It initializes the predictions relation even before the first ML run.
- Grafana datasource, dashboard-provider and dashboard definitions are under `grafana/provisioning/` and `grafana/dashboards/`. Use the separate read-only Grafana database login described in the D handoff guide.
