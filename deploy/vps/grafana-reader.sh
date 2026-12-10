#!/bin/sh

psql -X --username "$POSTGRES_USER" --dbname "$POSTGRES_DB" \
    --set=ON_ERROR_STOP=1 --set=grafana_password="$GRAFANA_DB_PASSWORD" <<'SQL'
ALTER ROLE grafana_reader PASSWORD :'grafana_password';
SQL
