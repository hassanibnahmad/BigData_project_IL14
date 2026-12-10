"""Replay deterministic GTFS bus arrivals to Kafka for offline ML demos."""

import argparse
import csv
import hashlib
import json
import logging
import os
import random
import re
import time
from collections import defaultdict
from datetime import date, datetime, time as datetime_time, timedelta, timezone
from pathlib import Path
from zoneinfo import ZoneInfo

from dotenv import load_dotenv
from jsonschema import Draft202012Validator, FormatChecker

load_dotenv()

ROOT = Path(__file__).resolve().parents[1]
STOP_EVENT_SCHEMA = ROOT / "contracts" / "team" / "schemas" / "stop_event.schema.json"
DEFAULT_ROUTES = "1,66,77"
TIME_PATTERN = re.compile(r"^([0-9]{1,5}):([0-5][0-9]):([0-5][0-9])$")
RUN_ID_PATTERN = re.compile(r"^[a-z0-9]+(?:-[a-z0-9]+)*$")
LOG = logging.getLogger(__name__)
AGENCY_ZONE = ZoneInfo("America/New_York")


def _read_csv(directory, filename, *, required=True):
    path = Path(directory) / filename
    if not path.is_file():
        if required:
            raise ValueError(f"GTFS snapshot is missing {filename}")
        return []
    with path.open("r", encoding="utf-8-sig", newline="") as source:
        return list(csv.DictReader(source))


def _service_dates(values):
    if not values:
        raise ValueError("Provide at least one --service-date")
    parsed = []
    for value in values:
        try:
            parsed.append(date.fromisoformat(value))
        except (TypeError, ValueError) as error:
            raise ValueError(f"Invalid service date {value!r}; expected YYYY-MM-DD") from error
    if len(parsed) != len(set(parsed)):
        raise ValueError("Service dates must be distinct")
    return sorted(parsed)


def _service_active(service_id, service_day, calendar, exceptions):
    override = exceptions.get((service_id, service_day))
    if override is not None:
        return override == "1"
    row = calendar.get(service_id)
    if row is None:
        return False
    try:
        first = datetime.strptime(row["start_date"], "%Y%m%d").date()
        last = datetime.strptime(row["end_date"], "%Y%m%d").date()
    except (KeyError, TypeError, ValueError) as error:
        raise ValueError(f"Invalid GTFS calendar range for service {service_id}") from error
    weekday = (
        "monday", "tuesday", "wednesday", "thursday",
        "friday", "saturday", "sunday",
    )[service_day.weekday()]
    return first <= service_day <= last and row.get(weekday) == "1"


def _arrival_seconds(value):
    match = TIME_PATTERN.fullmatch(value or "")
    if not match:
        raise ValueError(f"Invalid GTFS arrival_time {value!r}")
    hours, minutes, seconds = (int(part) for part in match.groups())
    return hours * 3600 + minutes * 60 + seconds


def _utc_datetime(service_day, arrival_seconds):
    local_noon = datetime.combine(service_day, datetime_time(12), tzinfo=AGENCY_ZONE)
    utc_noon = local_noon.astimezone(timezone.utc)
    return utc_noon + timedelta(seconds=arrival_seconds - 12 * 3600)


def _timestamp(value):
    return value.astimezone(timezone.utc).isoformat(timespec="seconds").replace("+00:00", "Z")


def _hash_parts(parts):
    encoded = json.dumps(parts, ensure_ascii=False, separators=(",", ":"))
    return hashlib.sha256(encoded.encode("utf-8")).hexdigest()


def _load_schedule(gtfs_dir, selected_routes):
    agencies = _read_csv(gtfs_dir, "agency.txt")
    timezones = {row.get("agency_timezone") for row in agencies}
    if timezones != {"America/New_York"}:
        raise ValueError("Expected one GTFS agency timezone: America/New_York")

    bus_routes = {
        row["route_id"] for row in _read_csv(gtfs_dir, "routes.txt")
        if row.get("route_type") == "3" and row.get("route_id")
    }
    if selected_routes:
        bus_routes.intersection_update(selected_routes)
    if not bus_routes:
        raise ValueError("GTFS has no bus routes matching the selected route filter")

    stops = {row["stop_id"] for row in _read_csv(gtfs_dir, "stops.txt") if row.get("stop_id")}
    trips = {}
    for row in _read_csv(gtfs_dir, "trips.txt"):
        if row.get("route_id") in bus_routes and row.get("trip_id") and row.get("service_id"):
            trips[row["trip_id"]] = {
                "route_id": row["route_id"],
                "service_id": row["service_id"],
            }

    frequencies = {
        row["trip_id"] for row in _read_csv(gtfs_dir, "frequencies.txt", required=False)
        if row.get("trip_id")
    }
    for trip_id in frequencies:
        trips.pop(trip_id, None)

    stop_times = defaultdict(list)
    for row in _read_csv(gtfs_dir, "stop_times.txt"):
        trip_id = row.get("trip_id")
        if trip_id not in trips:
            continue
        try:
            sequence = int(row["stop_sequence"])
            seconds = _arrival_seconds(row.get("arrival_time"))
        except (KeyError, TypeError, ValueError) as error:
            raise ValueError(f"Invalid stop time for trip {trip_id}") from error
        stop_id = row.get("stop_id")
        if not stop_id or stop_id not in stops:
            raise ValueError(f"Trip {trip_id} references unknown GTFS stop {stop_id!r}")
        stop_times[trip_id].append({
            "stop_id": stop_id,
            "stop_sequence": sequence,
            "arrival_seconds": seconds,
        })

    for trip_id in list(trips):
        ordered = sorted(stop_times.get(trip_id, []), key=lambda stop: stop["stop_sequence"])
        if len(ordered) < 2:
            trips.pop(trip_id)
            continue
        if len({stop["stop_sequence"] for stop in ordered}) != len(ordered):
            raise ValueError(f"Trip {trip_id} contains duplicate stop_sequence values")
        stop_times[trip_id] = ordered

    calendar_rows = _read_csv(gtfs_dir, "calendar.txt", required=False)
    if not calendar_rows and not (Path(gtfs_dir) / "calendar_dates.txt").is_file():
        raise ValueError("GTFS needs calendar.txt, calendar_dates.txt, or both")
    calendar = {row["service_id"]: row for row in calendar_rows if row.get("service_id")}
    exceptions = {}
    for row in _read_csv(gtfs_dir, "calendar_dates.txt", required=False):
        if not row.get("service_id"):
            continue
        try:
            day = datetime.strptime(row["date"], "%Y%m%d").date()
        except (KeyError, TypeError, ValueError) as error:
            raise ValueError("Invalid date in GTFS calendar_dates.txt") from error
        exception_type = row.get("exception_type")
        if exception_type not in ("1", "2"):
            raise ValueError(f"Invalid GTFS exception_type {exception_type!r}")
        exceptions[(row["service_id"], day)] = exception_type

    return trips, stop_times, calendar, exceptions


def generate_events(
    gtfs_dir,
    run_id,
    seed,
    service_dates,
    *,
    routes=None,
    ingested_at=None,
):
    """Create deterministic simulated stop events from active GTFS service."""
    if not isinstance(run_id, str) or not RUN_ID_PATTERN.fullmatch(run_id):
        raise ValueError("run-id must contain lowercase letters, digits and single hyphens")
    if not isinstance(seed, int) or isinstance(seed, bool):
        raise ValueError("seed must be an integer")
    days = _service_dates(service_dates)
    selected_routes = set(routes or ())
    dataset_id = f"sim:{run_id}"
    trips, stop_times, calendar, exceptions = _load_schedule(gtfs_dir, selected_routes)
    ingested = ingested_at or _timestamp(datetime.now(timezone.utc).replace(microsecond=0))
    if not ingested.endswith("Z"):
        raise ValueError("ingested_at must be a UTC timestamp ending in Z")

    for service_day in days:
        active = [
            trip_id for trip_id, trip in trips.items()
            if _service_active(trip["service_id"], service_day, calendar, exceptions)
        ]
        if not active:
            raise ValueError(f"No active bus trips for service date {service_day.isoformat()}")
        events = []
        for trip_id in sorted(active):
            trip = trips[trip_id]
            rng = random.Random(f"{seed}:{dataset_id}:{service_day.isoformat()}:{trip_id}")
            trip_delay = rng.randint(-120, 360)
            previous_arrival = None
            for stop in stop_times[trip_id]:
                scheduled = _utc_datetime(service_day, stop["arrival_seconds"])
                delay = trip_delay + rng.randint(-45, 90)
                arrival = scheduled + timedelta(seconds=delay)
                if previous_arrival is not None and arrival <= previous_arrival:
                    arrival = previous_arrival + timedelta(seconds=1)
                previous_arrival = arrival

                stop_key = _hash_parts([
                    dataset_id,
                    service_day.isoformat(),
                    trip_id,
                    stop["stop_sequence"],
                ])
                event_timestamp = _timestamp(arrival)
                epoch_seconds = int(arrival.timestamp())
                event_id = _hash_parts([
                    stop_key,
                    "simulated",
                    epoch_seconds,
                    epoch_seconds,
                ])
                events.append({
                    "event_id": event_id,
                    "dataset_id": dataset_id,
                    "kind": "simulated",
                    "trip_id": trip_id,
                    "route_id": trip["route_id"],
                    "stop_id": stop["stop_id"],
                    "stop_sequence": stop["stop_sequence"],
                    "service_date": service_day.isoformat(),
                    "stop_key": stop_key,
                    "event_time": event_timestamp,
                    "arrival_at": event_timestamp,
                    "ingested_at": ingested,
                })
        yield from sorted(events, key=lambda event: (
            event["event_time"], event["route_id"], event["trip_id"], event["stop_sequence"]
        ))


def publish_events(producer, topic, events, *, fast=False, speed=1.0, batch_size=500):
    if speed <= 0:
        raise ValueError("speed must be greater than zero")
    pending = []
    previous_event_time = None
    published = 0
    for event in events:
        event_time = datetime.fromisoformat(event["event_time"].replace("Z", "+00:00"))
        if not fast and previous_event_time is not None:
            delay = (event_time - previous_event_time).total_seconds() / speed
            if delay > 0:
                time.sleep(delay)
        previous_event_time = event_time
        future = producer.send(
            topic,
            key=event["stop_key"].encode("utf-8"),
            value=json.dumps(event, ensure_ascii=False, sort_keys=True, separators=(",", ":")).encode("utf-8"),
        )
        pending.append(future)
        if len(pending) >= batch_size:
            for acknowledgement in pending:
                acknowledgement.get(timeout=30)
                published += 1
            pending.clear()
            if published % 5000 == 0:
                LOG.info("Kafka acknowledged %d simulated stop events", published)
    for acknowledgement in pending:
        acknowledgement.get(timeout=30)
        published += 1
    producer.flush(timeout=30)
    return published


def create_producer(bootstrap_servers):
    from kafka import KafkaProducer

    return KafkaProducer(
        bootstrap_servers=[address.strip() for address in bootstrap_servers.split(",") if address.strip()],
        acks="all",
        retries=5,
        max_in_flight_requests_per_connection=1,
        request_timeout_ms=30000,
    )


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--gtfs-dir", required=True, help="Extracted, immutable MBTA GTFS snapshot")
    parser.add_argument("--run-id", required=True, help="Lowercase simulator run ID")
    parser.add_argument("--seed", required=True, type=int)
    parser.add_argument("--service-date", action="append", required=True, help="Repeat for each active YYYY-MM-DD")
    parser.add_argument(
        "--routes",
        default=os.getenv("MBTA_ROUTES", DEFAULT_ROUTES),
        help="Comma-separated GTFS bus route IDs (default: MBTA_ROUTES or 1,66,77)",
    )
    parser.add_argument("--fast", action="store_true", help="Publish immediately without simulated-clock waits")
    parser.add_argument("--speed", type=float, default=1.0, help="Clock speed multiplier when not using --fast")
    parser.add_argument("--bootstrap-servers", default=os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092"))
    parser.add_argument("--topic", default=os.getenv("KAFKA_STOP_TOPIC", "stop_events_v1"))
    args = parser.parse_args(argv)
    if not args.bootstrap_servers.strip():
        parser.error("--bootstrap-servers must not be empty")
    if not args.topic.strip():
        parser.error("--topic must not be empty")
    if args.speed <= 0:
        parser.error("--speed must be greater than zero")
    routes = {route.strip() for route in args.routes.split(",") if route.strip()}
    schema = json.loads(STOP_EVENT_SCHEMA.read_text(encoding="utf-8"))
    validator = Draft202012Validator(schema, format_checker=FormatChecker())
    service_days = _service_dates(args.service_date)
    events = generate_events(
        args.gtfs_dir,
        args.run_id,
        args.seed,
        [day.isoformat() for day in service_days],
        routes=routes,
    )
    LOG.info(
        "Replaying dates %s for %s on %s using routes %s",
        ",".join(day.isoformat() for day in service_days),
        f"sim:{args.run_id}",
        args.topic,
        ",".join(sorted(routes)) if routes else "all bus routes",
    )

    def validated_events():
        for event in events:
            validator.validate(event)
            yield event

    producer = create_producer(args.bootstrap_servers)
    try:
        count = publish_events(
            producer,
            args.topic,
            validated_events(),
            fast=args.fast,
            speed=args.speed,
        )
        LOG.info(
            "Published %d simulated stop events | dataset=%s | topic=%s",
            count,
            f"sim:{args.run_id}",
            args.topic,
        )
    finally:
        producer.close(timeout=30)


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO, format="%(asctime)s | %(levelname)s | %(message)s")
    main()
