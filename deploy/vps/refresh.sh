#!/bin/sh
set -eu

if ! [ "$IL14_REFRESH_SECONDS" -gt 0 ] 2>/dev/null; then
    echo "IL14_REFRESH_SECONDS must be a positive integer" >&2
    exit 2
fi

child=
stop() {
    if [ -n "$child" ]; then
        kill -TERM "$child" 2>/dev/null || true
        wait "$child" || true
    fi
    exit 0
}
trap stop TERM INT

while true; do
    python /app/grafana/refresh_serving.py &
    child=$!
    wait "$child"
    sleep "$IL14_REFRESH_SECONDS" &
    child=$!
    wait "$child"
done
