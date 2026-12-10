# Proposed Student D serving addition

This proposal is intentionally separate from the shared contract. It describes a PostgreSQL serving relation only; it does not add a Hudi table or change the Gold prediction schema.

Add the following row to the Grafana serving-relations table in `contracts/team/student-d/README.md`:

| PostgreSQL relation | Hudi source / rule |
|---|---|
| `il14_model_evaluation` | Derived from completed model `test_rows` artifacts joined to `gold/delay_predictions_v1` on model version, dataset ID and stop key. Retain the holdout label kind to distinguish observed LAMP arrivals from simulated arrivals. |

Add this note after the existing paragraph about initializing the prediction relation:

> The optional `il14_model_evaluation` serving relation compares each completed model's retained holdout labels with its Gold predictions. It is a PostgreSQL serving relation, not a new Hudi Gold table, and does not change `gold_delay_prediction.schema.json`.
