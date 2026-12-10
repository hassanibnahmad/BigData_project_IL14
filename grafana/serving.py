"""Contract columns and PostgreSQL replacement transaction for Grafana serving."""

import re

TABLE_SPECS = {
    "il14_latest_vehicle_positions": {
        "columns": (
            "event_id", "source", "vehicle_id", "route_id", "trip_id", "latitude", "longitude",
            "vehicle_timestamp", "ingested_at", "kafka_topic", "kafka_partition", "kafka_offset",
            "kafka_timestamp",
        ),
        "timestamps": ("vehicle_timestamp", "ingested_at", "kafka_timestamp"),
        "ddl": """CREATE TABLE IF NOT EXISTS public.il14_latest_vehicle_positions (
            event_id TEXT PRIMARY KEY, source TEXT NOT NULL, vehicle_id TEXT NOT NULL,
            route_id TEXT NOT NULL, trip_id TEXT NOT NULL, latitude DOUBLE PRECISION NOT NULL,
            longitude DOUBLE PRECISION NOT NULL, vehicle_timestamp TIMESTAMPTZ NOT NULL,
            ingested_at TIMESTAMPTZ NOT NULL, kafka_topic TEXT NOT NULL,
            kafka_partition INTEGER NOT NULL, kafka_offset BIGINT NOT NULL,
            kafka_timestamp TIMESTAMPTZ NOT NULL)""",
    },
    "il14_route_hourly": {
        "columns": (
            "metric_id", "dataset_id", "route_id", "hour_start", "predicted_stop_count",
            "predicted_mean_delay_seconds", "simulated_stop_count",
            "simulated_mean_delay_seconds", "computed_at",
        ),
        "timestamps": ("hour_start", "computed_at"),
        "ddl": """CREATE TABLE IF NOT EXISTS public.il14_route_hourly (
            metric_id TEXT PRIMARY KEY, dataset_id TEXT NOT NULL, route_id TEXT NOT NULL,
            hour_start TIMESTAMPTZ NOT NULL, predicted_stop_count BIGINT NOT NULL,
            predicted_mean_delay_seconds DOUBLE PRECISION,
            simulated_stop_count BIGINT NOT NULL,
            simulated_mean_delay_seconds DOUBLE PRECISION,
            computed_at TIMESTAMPTZ NOT NULL)""",
    },
    "il14_delay_predictions": {
        "columns": (
            "prediction_id", "model_version", "dataset_id", "stop_key", "route_id", "trip_id",
            "stop_id", "stop_sequence", "service_date", "scheduled_arrival_at", "forecast_at",
            "predicted_delay_seconds", "computed_at",
        ),
        "timestamps": ("scheduled_arrival_at", "forecast_at", "computed_at"),
        "ddl": """CREATE TABLE IF NOT EXISTS public.il14_delay_predictions (
            prediction_id TEXT PRIMARY KEY, model_version TEXT NOT NULL, dataset_id TEXT NOT NULL,
            stop_key TEXT NOT NULL, route_id TEXT NOT NULL, trip_id TEXT NOT NULL,
            stop_id TEXT NOT NULL, stop_sequence INTEGER NOT NULL, service_date DATE NOT NULL,
            scheduled_arrival_at TIMESTAMPTZ NOT NULL, forecast_at TIMESTAMPTZ NOT NULL,
            predicted_delay_seconds DOUBLE PRECISION NOT NULL,
            computed_at TIMESTAMPTZ NOT NULL)""",
    },
    "il14_stop_delays": {
        "columns": (
            "event_id", "dataset_id", "kind", "route_id", "stop_key", "service_date",
            "event_time", "arrival_at", "scheduled_arrival_at", "delay_seconds",
        ),
        "timestamps": ("event_time", "arrival_at", "scheduled_arrival_at"),
        "ddl": """CREATE TABLE IF NOT EXISTS public.il14_stop_delays (
            event_id TEXT PRIMARY KEY, dataset_id TEXT NOT NULL, kind TEXT NOT NULL,
            route_id TEXT NOT NULL, stop_key TEXT NOT NULL, service_date DATE NOT NULL,
            event_time TIMESTAMPTZ NOT NULL, arrival_at TIMESTAMPTZ NOT NULL,
            scheduled_arrival_at TIMESTAMPTZ NOT NULL, delay_seconds BIGINT NOT NULL)""",
    },
    "il14_model_evaluation": {
        "columns": (
            "prediction_id", "model_version", "dataset_id", "kind", "stop_key", "route_id",
            "service_date", "scheduled_arrival_at", "actual_delay_seconds",
            "predicted_delay_seconds",
        ),
        "timestamps": ("scheduled_arrival_at",),
        "ddl": """CREATE TABLE IF NOT EXISTS public.il14_model_evaluation (
            prediction_id TEXT PRIMARY KEY, model_version TEXT NOT NULL, dataset_id TEXT NOT NULL,
            kind TEXT NOT NULL, stop_key TEXT NOT NULL, route_id TEXT NOT NULL,
            service_date DATE NOT NULL, scheduled_arrival_at TIMESTAMPTZ NOT NULL,
            actual_delay_seconds DOUBLE PRECISION NOT NULL,
            predicted_delay_seconds DOUBLE PRECISION NOT NULL)""",
    },
}

SOURCE_PATHS = {
    "il14_latest_vehicle_positions": "silver/vehicle_positions_v1",
    "il14_route_hourly": "gold/route_hourly_v1",
    "il14_delay_predictions": "gold/delay_predictions_v1",
    "il14_stop_delays": "silver/stop_delays_v1",
}
OPTIONAL_SOURCES = {"il14_delay_predictions", "il14_stop_delays"}


def source_paths(root, exists):
    """Require position/hourly sources while allowing absent ML/stop-delay snapshots."""
    paths = {}
    for relation, relative in SOURCE_PATHS.items():
        uri = f"{root.rstrip('/')}/{relative}"
        present = exists(uri)
        if not present and relation not in OPTIONAL_SOURCES:
            raise FileNotFoundError(f"Required Hudi source table is absent: {uri}")
        paths[relation] = uri if present else None
    return paths


def _quoted(name):
    if not re.fullmatch(r"[a-z][a-z0-9_]{0,62}", name):
        raise ValueError(f"Unsafe PostgreSQL identifier: {name}")
    return f'"{name}"'


def _target(relation):
    if relation not in TABLE_SPECS:
        raise ValueError(f"Unknown Grafana serving relation: {relation}")
    return f'public.{_quoted(relation)}'


def _stage_table(name):
    if name is None:
        return None
    if not re.fullmatch(r"il14_stage_[a-f0-9]{12}_[a-z_]+", name):
        raise ValueError(f"Unsafe PostgreSQL staging table name: {name}")
    return f"public.{_quoted(name)}"


def _insert_sql(relation, stage_name):
    spec = TABLE_SPECS[relation]
    target_columns = ", ".join(_quoted(column) for column in spec["columns"])
    projection = []
    for column in spec["columns"]:
        quoted = _quoted(column)
        if column in spec["timestamps"]:
            projection.append(f"{quoted} AT TIME ZONE 'UTC' AS {quoted}")
        elif column == "service_date":
            projection.append(f"CAST({quoted} AS DATE) AS {quoted}")
        else:
            projection.append(quoted)
    return (
        f"INSERT INTO {_target(relation)} ({target_columns}) "
        f"SELECT {', '.join(projection)} FROM {_stage_table(stage_name)}"
    )


def refresh_transaction(connection, stage_tables):
    """Replace all serving relations atomically from completed staging tables."""
    if set(stage_tables) != set(TABLE_SPECS):
        raise ValueError("A refresh must provide a stage entry for each serving relation")
    statement = connection.createStatement()
    connection.setAutoCommit(False)
    try:
        for relation, spec in TABLE_SPECS.items():
            statement.executeUpdate(spec["ddl"])
        for relation in TABLE_SPECS:
            statement.executeUpdate(f"DELETE FROM {_target(relation)}")
            stage_name = stage_tables[relation]
            if stage_name is not None:
                statement.executeUpdate(_insert_sql(relation, stage_name))
                statement.executeUpdate(f"DROP TABLE {_stage_table(stage_name)}")
        connection.commit()
    except Exception:
        connection.rollback()
        raise
    finally:
        statement.close()
        connection.setAutoCommit(True)
