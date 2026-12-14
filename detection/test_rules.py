import asyncio
import json
from datetime import timedelta

import pytest

import config
from api import server
from detection import rules
from detection.rules import MaintenanceWindow, Reading
from pipeline import runner

DAY = config.INTERVALS_PER_DAY


def reading(interval, *, seq=1, counter=None, prb=None, avail=300, rrc=10.0, vol=0):
    return Reading(interval, seq, counter, prb, avail, rrc, vol)


def down(*intervals):
    return [reading(i, avail=0) for i in intervals]


def incidents(cells, windows=()):
    return rules.detect_site_incidents("S1", cells, windows)


# R1 / R2

@pytest.mark.parametrize("order", [(1, 2), (2, 1)])
def test_dedup_keeps_highest_ingest_seq(order):
    bucket = {}
    for seq in order:
        rules.keep_latest(bucket, "S1-1", reading(0, seq=seq, counter=seq * 100))
    assert bucket["S1-1"].counter_bytes == 200


def test_late_window_boundary_is_inclusive():
    slots = config.LATE_WINDOW_SECONDS // config.INTERVAL_SECONDS
    assert not rules.is_late(100 - slots, 100)
    assert rules.is_late(100 - slots - 1, 100)


def test_real_kpi_headers_map_counter_and_prb_columns(tmp_path):
    path = tmp_path / "kpi_5min.csv"
    path.write_text(
        "ingest_seq,ts,cell_id,dl_bytes_total,prb_util,rrc_conn,drop_calls,call_attempts,avail_sec\n"
        "10,2026-12-07T00:00:00Z,S1-1,1234,0.42,7,0,9,300\n",
        encoding="utf-8",
    )

    [row] = list(runner.read_table(path, config.KPI_COLUMNS))

    assert row == ["2026-12-07T00:00:00Z", "S1-1", "10", "1234", "0.42", "300", "7"]


# R3

def test_traffic_first_reading_zero_and_counter_restart():
    rows = [reading(i, counter=c) for i, c in enumerate([1000, 1500, 200, 300])]
    result, restarts = rules.compute_cell_traffic(reversed(rows))
    assert [r.vol_bytes for r in result] == [0, 500, 200, 100]
    assert restarts == 1


def test_traffic_blank_counter_keeps_previous_value():
    rows = [reading(0, counter=100), reading(1), reading(2, counter=400)]
    result, restarts = rules.compute_cell_traffic(rows)
    assert [r.vol_bytes for r in result] == [0, 0, 300]
    assert restarts == 0


# R7

def test_prb_scaling_is_charlie_only():
    assert rules.normalize_prb("CHARLIE", "0.42") == pytest.approx(42.0)
    assert rules.normalize_prb("ALPHA", "42") == 42.0
    assert rules.normalize_prb("BRAVO", "0.9") == 0.9  # really is 0.9 %
    assert rules.normalize_prb("CHARLIE", "") is None


# R4 / R5

def test_single_down_interval_is_not_an_incident():
    assert incidents({"S1-1": down(5)}) == []


def test_missing_row_is_not_down_and_breaks_the_run():
    assert incidents({"S1-1": down(5, 7)}) == []
    assert incidents({"S1-1": [reading(5, avail=None), reading(6, avail=None)]}) == []


def test_two_intervals_are_not_an_incident():
    assert incidents({"S1-1": down(12, 13)}) == []


def test_three_intervals_make_an_incident():
    [incident] = incidents({"S1-1": down(12, 13, 14)})
    assert incident["start_utc"] == "2026-12-07T01:00:00Z"
    assert incident["end_utc"] == "2026-12-07T01:15:00Z"
    assert incident["duration_min"] == 15
    assert not incident["planned"]


def test_incident_threshold_override_does_not_mutate_default():
    assert rules.detect_site_incidents(
        "S1",
        {"S1-1": down(12, 13, 14)},
        (),
        min_incident_intervals=4,
    ) == []
    assert config.MIN_INCIDENT_INTERVALS == 3


def test_overlapping_cells_merge_into_one_site_incident():
    [incident] = incidents({"S1-1": down(10, 11, 12), "S1-2": down(12, 13, 14)})
    assert incident["cells"] == ["S1-1", "S1-2"]
    assert incident["duration_min"] == 25


def test_touching_runs_stay_separate():
    assert len(incidents({"S1-1": down(10, 11, 12), "S1-2": down(13, 14, 15)})) == 2


# R6

def test_ist_to_utc():
    assert rules.format_utc(rules.ist_to_utc("2026-12-07 05:30")) == "2026-12-07T00:00:00Z"
    assert rules.format_utc(rules.ist_to_utc("2026-12-08 02:00")) == "2026-12-07T20:30:00Z"


def window(start, end, site="S1"):
    return MaintenanceWindow("CHG1", site, start, end, "upgrade")


@pytest.mark.parametrize(
    "maintenance, planned",
    [
        (window("2026-12-07 06:30", "2026-12-07 06:45"), True),  # exact fit
        (window("2026-12-07 06:35", "2026-12-07 07:00"), False),  # starts too late
        (window("2026-12-07 06:00", "2026-12-07 06:40"), False),  # ends too early
        (window("2026-12-07 01:00", "2026-12-07 01:15"), False),  # IST misread as UTC
        (window("2026-12-07 06:30", "2026-12-07 06:45", "S2"), False),  # other site
    ],
)
def test_planned_requires_full_containment(maintenance, planned):
    [incident] = incidents({"S1-1": down(12, 13, 14)}, [maintenance])  # 01:00-01:15 UTC
    assert incident["planned"] is planned
    assert incident["ticket"] == ("CHG1" if planned else None)


# Sleeping cells

def two_days(d1_mb, d1_rrc, silent_slots, avail=300):
    rows = []
    for slot in range(100):
        rows.append(reading(slot, rrc=d1_rrc, vol=int(d1_mb * config.BYTES_PER_MB)))
        if slot < silent_slots:
            rows.append(reading(DAY + slot, rrc=0.0, avail=avail, prb=0.0))
    return rows


def test_sleeping_cell_is_flagged():
    suspect = rules.detect_sleeping_cells("S1-1", two_days(120, 30, 12))
    assert suspect["streak_intervals"] == 12
    assert suspect["duration_min"] == 60
    assert suspect["start_utc"] == "2026-12-08T00:00:00Z"
    assert suspect["d1_mean_mb_5m"] == 120.0
    assert len(suspect["series"]["slots"]) == DAY


@pytest.mark.parametrize(
    "rows",
    [
        two_days(10, 30, 24),  # naturally quiet: little traffic on Day 1
        two_days(50, 30, 24),  # traffic threshold is strictly greater-than
        two_days(120, 2, 24),  # few users on Day 1
        two_days(120, 30, 11),  # streak too short
        two_days(120, 30, 24, avail=0),  # that is an outage, not sleeping
    ],
    ids=["quiet", "at-threshold", "few-users", "short", "down"],
)
def test_not_sleeping(rows):
    assert rules.detect_sleeping_cells("S1-1", rows) is None


def test_incremental_late_merge_matches_full_rerun(tmp_path):
    header = (
        "ingest_seq,ts,cell_id,dl_bytes_total,prb_util,rrc_conn,"
        "drop_calls,call_attempts,avail_sec\n"
    )

    def row(seq, slot, cell_id, counter, avail):
        timestamp = rules.format_utc(rules.interval_start(slot))
        return f"{seq},{timestamp},{cell_id},{counter},40,10,0,10,{avail}\n"

    initial_rows = [
        row(1, 0, "S1-1", 100, 300),
        row(2, 1, "S1-1", 200, 300),
        row(3, 3, "S1-1", 400, 0),
        row(4, 4, "S1-1", 500, 0),
        row(5, 6, "S1-2", 100, 0),
        row(6, 7, "S1-2", 200, 0),
    ]
    late_rows = [
        row(7, 2, "S1-1", 300, 0),  # fills the gap, creating a 3-slot incident
        row(20, 0, "S1-1", 110, 300),  # replaces the older row by R1
    ]

    incremental_data = tmp_path / "incremental_data"
    full_data = tmp_path / "full_data"
    incremental_output = tmp_path / "incremental_output"
    full_output = tmp_path / "full_output"
    incremental_data.mkdir()
    full_data.mkdir()
    for data_dir in (incremental_data, full_data):
        (data_dir / "cells.csv").write_text(
            "cell_id,site_id,cluster,vendor,band_mhz,status,decommissioned_at\n"
            "S1-1,S1,CL-01,ALPHA,700,active,\n"
            "S1-2,S1,CL-01,ALPHA,1800,active,\n",
            encoding="utf-8",
        )
        (data_dir / "maintenance.csv").write_text(
            "ticket,site_id,activity,start_ist,end_ist\n",
            encoding="utf-8",
        )
    main_feed = incremental_data / "kpi_5min.csv"
    main_feed.write_text(header + "".join(initial_rows), encoding="utf-8")
    late_path = incremental_data / "kpi_late.csv"
    late_path.write_text(header + "".join(late_rows), encoding="utf-8")
    (full_data / "kpi_5min.csv").write_text(
        header + "".join(initial_rows + late_rows),
        encoding="utf-8",
    )

    runner.run_pipeline(incremental_data, incremental_output, workers=1)
    main_feed.rename(incremental_data / "main_feed_removed_before_patch.csv")
    patched_summary = runner.apply_late_change(
        incremental_output,
        late_path,
        min_incident_intervals=3,
    )
    full_summary = runner.run_pipeline(full_data, full_output, workers=1)

    assert patched_summary["clean_readings"] == 7
    assert patched_summary["change_request"]["gaps_filled"] == 1
    assert patched_summary["change_request"]["replaced"] == 1
    assert patched_summary["change_request"]["re_read_main_feed"] is False
    patched_summary.pop("change_request")
    assert patched_summary == full_summary

    patched_incidents = json.loads((incremental_output / "incidents.json").read_text())
    assert len(patched_incidents) == 1
    assert patched_incidents[0]["cells"] == ["S1-1"]
    assert patched_incidents[0]["duration_min"] == 15
    for filename in ("incidents.json", "sleeping_cells.json", "heatmap.json", "cell_series.json"):
        patched = json.loads((incremental_output / filename).read_text())
        full = json.loads((full_output / filename).read_text())
        assert patched == full


def test_incremental_patch_rejects_unknown_clean_state_field_order(tmp_path):
    output_dir = tmp_path / "output"
    output_dir.mkdir()
    (output_dir / "clean_state.json").write_text(
        json.dumps({"schema_version": 2, "reading_fields": ["ingest_seq", "ts_slot"]}),
        encoding="utf-8",
    )

    with pytest.raises(ValueError, match="reading-field order"):
        runner.apply_late_change(output_dir, tmp_path / "kpi_late.csv")


def test_api_json_responses_include_handover_ref(monkeypatch):
    outputs = {
        "summary.json": {"clean_readings": 1},
        "incidents.json": [],
        "sleeping_cells.json": [],
        "heatmap.json": {"cells": [{"cell_id": "S1-1"}], "grid": ["M" * 576]},
        "cell_series.json": {"S1-1": {"slots": [], "traffic_mb": [], "prb_pct": []}},
    }
    monkeypatch.setattr(server, "load_output", lambda name: outputs[name])

    async def get(path):
        path_only, _, query = path.partition("?")
        scope = {
            "type": "http",
            "asgi": {"version": "3.0"},
            "http_version": "1.1",
            "method": "GET",
            "scheme": "http",
            "path": path_only,
            "raw_path": path_only.encode(),
            "query_string": query.encode(),
            "root_path": "",
            "headers": [],
            "server": ("testserver", 80),
            "client": ("testclient", 12345),
        }
        messages = []
        request_sent = False

        async def receive():
            nonlocal request_sent
            if request_sent:
                return {"type": "http.disconnect"}
            request_sent = True
            return {"type": "http.request", "body": b"", "more_body": False}

        async def send(message):
            messages.append(message)

        await server.app(scope, receive, send)
        status = next(message["status"] for message in messages if message["type"] == "http.response.start")
        body = b"".join(
            message.get("body", b"")
            for message in messages
            if message["type"] == "http.response.body"
        )
        return status, json.loads(body)

    paths_and_statuses = [
        ("/api/summary", 200),
        ("/api/incidents", 200),
        ("/api/sleeping-cells", 200),
        ("/api/heatmap", 200),
        ("/api/cells/S1-1", 200),
        ("/api/incidents?planned=invalid", 422),
        ("/api/not-found", 404),
    ]
    for path, expected_status in paths_and_statuses:
        status, payload = asyncio.run(get(path))
        assert status == expected_status
        assert payload["handover_ref"] == "NOC-3910"
