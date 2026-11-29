-- Schema initialization for PostgreSQL serving database (il14)

CREATE TABLE IF NOT EXISTS il14_latest_vehicle_positions (
    vehicle_id VARCHAR(64) PRIMARY KEY,
    event_id VARCHAR(64) NOT NULL,
    source VARCHAR(16) NOT NULL DEFAULT 'MBTA',
    route_id VARCHAR(32) NOT NULL,
    trip_id VARCHAR(128) NOT NULL,
    latitude DOUBLE PRECISION NOT NULL,
    longitude DOUBLE PRECISION NOT NULL,
    vehicle_timestamp TIMESTAMPTZ NOT NULL,
    ingested_at TIMESTAMPTZ NOT NULL,
    kafka_topic VARCHAR(64) NOT NULL,
    kafka_partition INT NOT NULL,
    kafka_offset BIGINT NOT NULL,
    kafka_timestamp TIMESTAMPTZ NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_positions_route ON il14_latest_vehicle_positions (route_id);
CREATE INDEX IF NOT EXISTS idx_positions_ts ON il14_latest_vehicle_positions (vehicle_timestamp);

CREATE TABLE IF NOT EXISTS il14_route_hourly (
    metric_id VARCHAR(64) PRIMARY KEY,
    dataset_id VARCHAR(64) NOT NULL,
    route_id VARCHAR(32) NOT NULL,
    hour_start TIMESTAMPTZ NOT NULL,
    predicted_stop_count INT NOT NULL,
    predicted_mean_delay_seconds DOUBLE PRECISION,
    simulated_stop_count INT NOT NULL,
    simulated_mean_delay_seconds DOUBLE PRECISION,
    computed_at TIMESTAMPTZ NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_hourly_route_dataset ON il14_route_hourly (route_id, dataset_id);
CREATE INDEX IF NOT EXISTS idx_hourly_hour ON il14_route_hourly (hour_start);

CREATE TABLE IF NOT EXISTS il14_delay_predictions (
    prediction_id VARCHAR(64) PRIMARY KEY,
    model_version VARCHAR(64) NOT NULL,
    dataset_id VARCHAR(64) NOT NULL,
    stop_key VARCHAR(64) NOT NULL,
    route_id VARCHAR(32) NOT NULL,
    trip_id VARCHAR(128) NOT NULL,
    stop_id VARCHAR(64) NOT NULL,
    stop_sequence INT NOT NULL,
    service_date DATE NOT NULL,
    scheduled_arrival_at TIMESTAMPTZ NOT NULL,
    forecast_at TIMESTAMPTZ NOT NULL,
    predicted_delay_seconds DOUBLE PRECISION NOT NULL,
    computed_at TIMESTAMPTZ NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_pred_route_date ON il14_delay_predictions (route_id, service_date);
CREATE INDEX IF NOT EXISTS idx_pred_model_dataset ON il14_delay_predictions (model_version, dataset_id);
CREATE INDEX IF NOT EXISTS idx_pred_forecast_at ON il14_delay_predictions (forecast_at);

-- Read-only role for Grafana
DO $$
BEGIN
    IF NOT EXISTS (SELECT FROM pg_catalog.pg_roles WHERE rolname = 'grafana_reader') THEN
        CREATE ROLE grafana_reader WITH LOGIN PASSWORD 'grafana_reader_pass';
    END IF;
END
$$;

GRANT CONNECT ON DATABASE il14 TO grafana_reader;
GRANT USAGE ON SCHEMA public TO grafana_reader;
GRANT SELECT ON ALL TABLES IN SCHEMA public TO grafana_reader;
ALTER DEFAULT PRIVILEGES IN SCHEMA public GRANT SELECT ON TABLES TO grafana_reader;
