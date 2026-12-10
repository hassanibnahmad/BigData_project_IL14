import csv
import json
from datetime import datetime
from unittest.mock import Mock

import pytest
from jsonschema import Draft202012Validator, FormatChecker

from simulator.replay import STOP_EVENT_SCHEMA, _hash_parts, generate_events, publish_events


def write_csv(directory, name, headers, rows):
    with (directory / name).open("w", encoding="utf-8", newline="") as output:
        writer = csv.DictWriter(output, fieldnames=headers)
        writer.writeheader()
        writer.writerows(rows)


@pytest.fixture
def gtfs_dir(tmp_path):
    write_csv(tmp_path, "agency.txt", ["agency_id", "agency_timezone"], [
        {"agency_id": "MBTA", "agency_timezone": "America/New_York"},
    ])
    write_csv(tmp_path, "routes.txt", ["route_id", "route_type"], [
        {"route_id": "1", "route_type": "3"},
        {"route_id": "rail", "route_type": "2"},
    ])
    write_csv(tmp_path, "trips.txt", ["route_id", "service_id", "trip_id"], [
        {"route_id": "1", "service_id": "WEEKDAY", "trip_id": "trip-1"},
        {"route_id": "1", "service_id": "WEEKDAY", "trip_id": "trip-2"},
        {"route_id": "rail", "service_id": "WEEKDAY", "trip_id": "rail-trip"},
    ])
    write_csv(tmp_path, "stops.txt", ["stop_id"], [
        {"stop_id": "stop-a"},
        {"stop_id": "stop-b"},
        {"stop_id": "stop-c"},
    ])
    write_csv(tmp_path, "stop_times.txt", [
        "trip_id", "arrival_time", "stop_id", "stop_sequence",
    ], [
        {"trip_id": trip, "arrival_time": "23:55:00", "stop_id": "stop-a", "stop_sequence": "1"}
        for trip in ("trip-1", "trip-2", "rail-trip")
    ] + [
        {"trip_id": trip, "arrival_time": "25:15:00", "stop_id": "stop-b", "stop_sequence": "2"}
        for trip in ("trip-1", "trip-2", "rail-trip")
    ])
    write_csv(tmp_path, "calendar.txt", [
        "service_id", "monday", "tuesday", "wednesday", "thursday",
        "friday", "saturday", "sunday", "start_date", "end_date",
    ], [{
        "service_id": "WEEKDAY",
        "monday": "1", "tuesday": "1", "wednesday": "1", "thursday": "1",
        "friday": "1", "saturday": "0", "sunday": "0",
        "start_date": "20261116", "end_date": "20261120",
    }])
    write_csv(tmp_path, "calendar_dates.txt", [
        "service_id", "date", "exception_type",
    ], [])
    write_csv(tmp_path, "frequencies.txt", ["trip_id", "start_time", "end_time", "headway_secs"], [])
    return tmp_path


SERVICE_DATES = [
    "2026-11-16", "2026-11-17", "2026-11-18", "2026-11-19", "2026-11-20",
]


def test_generates_contract_events_repeatably_for_five_active_dates(gtfs_dir):
    options = {
        "run_id": "test-run",
        "seed": 42,
        "service_dates": SERVICE_DATES,
        "routes": {"1"},
        "ingested_at": "2026-11-28T16:00:00Z",
    }
    first = list(generate_events(gtfs_dir, **options))
    repeated = list(generate_events(gtfs_dir, **options))

    schema = json.loads(STOP_EVENT_SCHEMA.read_text(encoding="utf-8"))
    validator = Draft202012Validator(schema, format_checker=FormatChecker())
    assert len(first) == 20
    assert {row["dataset_id"] for row in first} == {"sim:test-run"}
    assert {row["kind"] for row in first} == {"simulated"}
    assert {row["route_id"] for row in first} == {"1"}
    assert {row["service_date"] for row in first} == set(SERVICE_DATES)
    assert all(validator.is_valid(row) for row in first)
    sample = first[0]
    assert sample["stop_key"] == _hash_parts([
        sample["dataset_id"],
        sample["service_date"],
        sample["trip_id"],
        sample["stop_sequence"],
    ])
    event_epoch = int(datetime.fromisoformat(sample["event_time"].replace("Z", "+00:00")).timestamp())
    assert sample["event_id"] == _hash_parts([
        sample["stop_key"], "simulated", event_epoch, event_epoch,
    ])
    assert [
        (row["event_id"], row["stop_key"], row["arrival_at"])
        for row in first
    ] == [
        (row["event_id"], row["stop_key"], row["arrival_at"])
        for row in repeated
    ]

    for service_date in SERVICE_DATES:
        one_day = [row for row in first if row["service_date"] == service_date]
        for trip_id in {row["trip_id"] for row in one_day}:
            arrivals = [
                datetime.fromisoformat(row["arrival_at"].replace("Z", "+00:00"))
                for row in sorted(
                    (row for row in one_day if row["trip_id"] == trip_id),
                    key=lambda row: row["stop_sequence"],
                )
            ]
            assert arrivals[0] < arrivals[1]


def test_gtfs_exception_can_remove_service_and_inactive_date_is_rejected(gtfs_dir):
    write_csv(gtfs_dir, "calendar_dates.txt", [
        "service_id", "date", "exception_type",
    ], [{"service_id": "WEEKDAY", "date": "20261117", "exception_type": "2"}])
    with pytest.raises(ValueError, match="No active bus trips"):
        list(generate_events(
            gtfs_dir,
            "test-run",
            42,
            ["2026-11-17"],
            routes={"1"},
        ))


def test_gtfs_exception_can_add_service_on_weekend(gtfs_dir):
    write_csv(gtfs_dir, "calendar_dates.txt", [
        "service_id", "date", "exception_type",
    ], [{"service_id": "WEEKDAY", "date": "20261121", "exception_type": "1"}])
    events = list(generate_events(
        gtfs_dir,
        "test-run",
        42,
        ["2026-11-21"],
        routes={"1"},
    ))
    assert len(events) == 4
    assert {event["service_date"] for event in events} == {"2026-11-21"}


def test_publish_waits_for_kafka_ack_and_uses_stop_key(monkeypatch):
    producer = Mock()
    monkeypatch.setattr("simulator.replay.time.sleep", Mock())
    events = [{
        "event_id": "event",
        "stop_key": "stop",
        "event_time": "2026-11-16T17:00:00Z",
    }]

    assert publish_events(producer, "stop_events_v1", events, fast=True) == 1
    producer.send.assert_called_once_with(
        "stop_events_v1",
        key=b"stop",
        value=b'{"event_id":"event","event_time":"2026-11-16T17:00:00Z","stop_key":"stop"}',
    )
    producer.send.return_value.get.assert_called_once_with(timeout=30)
    producer.flush.assert_called_once_with(timeout=30)
    assert not producer.close.called


def test_publish_surfaces_kafka_ack_failure():
    producer = Mock()
    producer.send.return_value.get.side_effect = TimeoutError("broker unavailable")
    with pytest.raises(TimeoutError, match="broker unavailable"):
        publish_events(producer, "stop_events_v1", [{
            "stop_key": "stop",
            "event_time": "2026-11-16T17:00:00Z",
        }], fast=True)


def test_rejects_duplicate_dates_and_invalid_run_id(gtfs_dir):
    with pytest.raises(ValueError, match="distinct"):
        list(generate_events(
            gtfs_dir,
            "test-run",
            1,
            ["2026-11-16", "2026-11-16"],
        ))
    with pytest.raises(ValueError, match="run-id"):
        list(generate_events(
            gtfs_dir,
            "Invalid_Run",
            1,
            ["2026-11-16"],
        ))
