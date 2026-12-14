"""Stream the KPI feed into site-sharded worker processes and write the JSON outputs."""

import argparse
import csv
import json
import multiprocessing as mp
import queue
import sys
import time
import tracemalloc
import traceback
import zlib
from collections.abc import Iterator, Sequence
from datetime import datetime
from pathlib import Path
from typing import Any, NamedTuple

import config
from detection import rules
from detection.rules import MaintenanceWindow, Reading


class Cell(NamedTuple):
    cell_id: str
    site_id: str
    cluster: str
    vendor: str
    band_mhz: str
    status: str
    decommissioned_at: str | None


CLEAN_STATE_READING_FIELDS = (
    "ts_slot",
    "ingest_seq",
    "dl_bytes_total",
    "prb_util",
    "rrc_conn",
    "avail_sec",
    "vol_bytes",
)


def site_of(cell_id: str) -> str:
    return cell_id.split("-")[0]


def shard_for(cell_id: str, workers: int) -> int:
    """Stable across processes (unlike hash()); keeps a site's cells together."""
    return zlib.crc32(site_of(cell_id).encode()) % workers


# --- CSV loading ------------------------------------------------------------

def column_indexes(header: Sequence[str], spec: dict[str, tuple[str, ...]], name: str) -> list[int]:
    """Positions of the logical columns, in the order they are declared in config."""
    positions = {column.strip().lower(): i for i, column in enumerate(header)}
    indexes: list[int] = []
    for logical, accepted in spec.items():
        match = next((positions[a] for a in accepted if a in positions), None)
        if match is None:
            raise ValueError(
                f"{name}: no column for '{logical}' (accepted: {', '.join(accepted)}). "
                f"Header is: {', '.join(header)}. Update the column map in config.py."
            )
        indexes.append(match)
    return indexes


def read_table(path: Path, spec: dict[str, tuple[str, ...]]) -> Iterator[list[str]]:
    """Yield rows one at a time, reordered to match `spec`. Short rows yield []."""
    with path.open(newline="", encoding="utf-8-sig") as handle:
        reader = csv.reader(handle)
        indexes = column_indexes(next(reader), spec, path.name)
        width = max(indexes) + 1
        for row in reader:
            yield [row[i].strip() for i in indexes] if len(row) >= width else []


def load_cells(path: Path) -> dict[str, Cell]:
    cells: dict[str, Cell] = {}
    for row in read_table(path, config.CELL_COLUMNS):
        if row:
            cell_id, site_id, vendor, cluster, band, status, decommissioned = row
            cells[cell_id] = Cell(
                cell_id=cell_id,
                site_id=site_id,
                cluster=cluster,
                vendor=vendor,
                band_mhz=band,
                status=status,
                decommissioned_at=decommissioned or None,
            )
    return cells


def load_maintenance(path: Path) -> dict[str, list[MaintenanceWindow]]:
    windows: dict[str, list[MaintenanceWindow]] = {}
    for row in read_table(path, config.MAINTENANCE_COLUMNS):
        if row:
            window = MaintenanceWindow(*row)
            windows.setdefault(window.site_id, []).append(window)
    return windows


# --- Worker -----------------------------------------------------------------

def _to_int(text: str) -> int | None:
    return int(float(text)) if text else None


class Shard:
    """State for the sites owned by one worker."""

    def __init__(self, cells: dict[str, Cell]) -> None:
        self.cells = cells
        self.buffer: dict[int, dict[str, Reading]] = {}  # still open to duplicates
        self.closed: dict[str, list[Reading]] = {}  # past the watermark
        self.newest = 0
        self.late = 0
        self.invalid = 0
        self.vendor_prb: dict[str, list[float]] = {}  # vendor -> [n, sum_pct, raw_min, raw_max]

    def add(self, row: tuple) -> None:
        interval, newest, cell_id, seq, counter, prb, avail, rrc = row
        cell = self.cells.get(cell_id)
        if cell is None:
            self.invalid += 1
            return
        try:
            reading = Reading(
                interval=interval,
                ingest_seq=int(seq),
                counter_bytes=_to_int(counter),
                prb_pct=rules.normalize_prb(cell.vendor, prb),
                avail_sec=_to_int(avail),
                rrc_conn=float(rrc) if rrc else None,
                raw_prb=float(prb) if prb else None,
            )
        except ValueError:
            self.invalid += 1
            return
        if newest > self.newest:
            self.newest = newest
            self.flush()
        if rules.is_late(interval, self.newest):
            self.late += 1
            return
        rules.keep_latest(self.buffer.setdefault(interval, {}), cell_id, reading)

    def flush(self, everything: bool = False) -> None:
        ready = [i for i in self.buffer if everything or rules.is_late(i, self.newest)]
        for interval in ready:
            for cell_id, reading in self.buffer.pop(interval).items():
                self.closed.setdefault(cell_id, []).append(reading)

    def analyse(
        self,
        owned: Sequence[Cell],
        windows: dict[str, list[MaintenanceWindow]],
    ) -> dict[str, Any]:
        """Run the detection rules for every site this worker owns."""
        result: dict[str, Any] = {
            "clean": 0,
            "bytes": 0,
            "restarts": 0,
            "late": self.late,
            "invalid": self.invalid,
            "incidents": [],
            "sleeping": [],
            "grids": {},
            "series": {},
            "state_readings": {},
            "cell_metrics": {},
            "vendor_prb": self.vendor_prb,
        }
        sites: dict[str, list[Cell]] = {}
        for cell in owned:
            sites.setdefault(cell.site_id, []).append(cell)

        for site_id, site_cells in sites.items():
            active: dict[str, list[Reading]] = {}
            for cell in site_cells:
                readings, restarts = rules.compute_cell_traffic(self.closed.pop(cell.cell_id, []))
                result["clean"] += len(readings)
                result["restarts"] += restarts
                result["bytes"] += sum(r.vol_bytes for r in readings)
                for reading in readings:
                    self._count_prb(cell.vendor, reading.prb_pct)
                prb_readings = [reading for reading in readings if reading.prb_pct is not None]
                raw_prb_values = [reading.raw_prb for reading in prb_readings]
                result["cell_metrics"][cell.cell_id] = {
                    "traffic_bytes": sum(reading.vol_bytes for reading in readings),
                    "restarts": restarts,
                    "prb_samples": len(prb_readings),
                    "prb_sum_pct": sum(reading.prb_pct for reading in prb_readings),
                    "prb_raw_min": min(raw_prb_values) if raw_prb_values else None,
                    "prb_raw_max": max(raw_prb_values) if raw_prb_values else None,
                }
                result["state_readings"][cell.cell_id] = _serialize_readings(readings)
                result["series"][cell.cell_id] = {
                    "slots": [r.interval for r in readings],
                    "traffic_mb": [round(r.vol_bytes / config.BYTES_PER_MB, 3) for r in readings],
                    "prb_pct": [r.prb_pct for r in readings],
                }
                # Nothing after decommissioning can raise an alarm.
                cutoff = _decommission_interval(cell)
                active[cell.cell_id] = [r for r in readings if r.interval < cutoff]

            site_windows = windows.get(site_id, [])
            incidents = rules.detect_site_incidents(site_id, active, site_windows)
            first = site_cells[0]
            for incident in incidents:
                result["incidents"].append(
                    {**incident, "vendor": first.vendor, "cluster": first.cluster}
                )
            for cell in site_cells:
                suspect = rules.detect_sleeping_cells(cell.cell_id, active[cell.cell_id])
                if suspect:
                    result["sleeping"].append(
                        {
                            **suspect,
                            "site_id": site_id,
                            "vendor": cell.vendor,
                            "cluster": cell.cluster,
                        }
                    )
                result["grids"][cell.cell_id] = build_grid(
                    cell, active[cell.cell_id], incidents, site_windows, suspect
                )
        return result

    def _count_prb(self, vendor: str, pct: float | None) -> None:
        if pct is None:
            return
        raw = pct / 100.0 if vendor in config.RATIO_VENDORS else pct
        stats = self.vendor_prb.setdefault(vendor, [0, 0.0, raw, raw])
        stats[0] += 1
        stats[1] += pct
        stats[2] = min(stats[2], raw)
        stats[3] = max(stats[3], raw)


def _slot_of(moment: datetime) -> int:
    return int((moment - rules.FEED_START).total_seconds()) // config.INTERVAL_SECONDS


def _decommission_interval(cell: Cell) -> int:
    if not cell.decommissioned_at:
        return config.TOTAL_INTERVALS
    slot = _slot_of(rules.parse_utc(cell.decommissioned_at))
    return max(0, min(slot, config.TOTAL_INTERVALS))


def build_grid(
    cell: Cell,
    readings: Sequence[Reading],
    incidents: Sequence[rules.Incident],
    windows: Sequence[MaintenanceWindow],
    suspect: rules.Sleeper | None,
) -> str:
    """One status character per interval: U D P S M X."""
    cutoff = _decommission_interval(cell)
    grid = ["M"] * cutoff + ["X"] * (config.TOTAL_INTERVALS - cutoff)
    planned: dict[int, bool] = {}
    for incident in incidents:
        if cell.cell_id in incident["cells"]:
            start = _slot_of(rules.parse_utc(incident["start_utc"]))
            end = _slot_of(rules.parse_utc(incident["end_utc"]))
            planned.update(dict.fromkeys(range(start, end), incident["planned"]))

    for reading in readings:
        slot = reading.interval
        if not rules.is_down(reading):
            grid[slot] = "U"
            continue
        is_planned = planned.get(slot)
        if is_planned is None:  # short blip that never became an incident
            is_planned = rules.covering_window(
                cell.site_id, rules.interval_start(slot), rules.interval_start(slot + 1), windows
            ) is not None
        grid[slot] = "P" if is_planned else "D"

    if suspect:
        start = _slot_of(rules.parse_utc(suspect["start_utc"]))
        grid[start:start + suspect["streak_intervals"]] = "S" * suspect["streak_intervals"]
    return "".join(grid)


def worker_main(
    worker_id: int,
    inbox: Any,
    outbox: Any,
    cells: dict[str, Cell],
    windows: dict[str, list[MaintenanceWindow]],
    workers: int,
    measure_memory: bool = False,
) -> None:
    try:
        if measure_memory:
            tracemalloc.start()
        shard = Shard(cells)
        interval_cache: dict[str, int | None] = {}
        while (batch := inbox.get()) is not None:
            for line in batch:
                try:
                    fields = line.rstrip("\r\n").split(",")
                    seq, ts, cell_id, counter, prb, rrc, _drops, _attempts, avail = fields
                    interval = interval_cache.get(ts)
                    if interval is None and ts not in interval_cache:
                        interval = _parse_interval(ts)
                        interval_cache[ts] = interval
                    if interval is None:
                        shard.invalid += 1
                        continue
                    shard.add((interval, interval, cell_id, seq, counter, prb, avail, rrc))
                except (ValueError, TypeError):
                    shard.invalid += 1
        shard.flush(everything=True)
        owned = [c for c in cells.values() if shard_for(c.cell_id, workers) == worker_id]
        result = shard.analyse(owned, windows)
        if measure_memory:
            _, result["_peak_memory_bytes"] = tracemalloc.get_traced_memory()
            tracemalloc.stop()
        outbox.put(("ok", result))
    except Exception:
        outbox.put(("error", traceback.format_exc()))


# --- Coordinator ------------------------------------------------------------

def _send(inbox: Any, item: Any, process: Any) -> None:
    """Blocking put that gives up if the worker has died."""
    while True:
        try:
            inbox.put(item, timeout=1)
            return
        except queue.Full:
            if not process.is_alive():
                raise RuntimeError(f"worker {process.name} exited early")


def process_feed(
    path: Path,
    cells: dict[str, Cell],
    windows: dict[str, list[MaintenanceWindow]],
    workers: int,
    measure_memory: bool = False,
) -> tuple[int, int, list[dict[str, Any]]]:
    """Returns (raw_rows, malformed_rows, per-worker results)."""
    outbox: Any = mp.Queue()
    inboxes: list[Any] = [mp.Queue(maxsize=config.QUEUE_MAX_BATCHES) for _ in range(workers)]
    processes = [
        mp.Process(
            target=worker_main,
            args=(i, inboxes[i], outbox, cells, windows, workers, measure_memory),
            daemon=True,
        )
        for i in range(workers)
    ]
    for process in processes:
        process.start()

    batches: list[list[str]] = [[] for _ in range(workers)]
    shards = {cell_id: shard_for(cell_id, workers) for cell_id in cells}
    raw_rows = malformed = 0
    try:
        with path.open(encoding="utf-8", newline="") as handle:
            next(handle, None)  # exact known CSV header; raw lines stay unparsed here
            for line in handle:
                raw_rows += 1
                parts = line.split(",", 3)
                if len(parts) < 3:
                    malformed += 1
                    continue
                cell_id = parts[2]
                if not cell_id:
                    malformed += 1
                    continue
                site_id = cell_id.split("-", 1)[0]
                target = shards.get(cell_id)
                if target is None:
                    target = zlib.crc32(site_id.encode()) % workers
                batch = batches[target]
                batch.append(line)
                if len(batch) >= config.BATCH_SIZE:
                    _send(inboxes[target], batch, processes[target])
                    batches[target] = []

        for i in range(workers):
            if batches[i]:
                _send(inboxes[i], batches[i], processes[i])
            _send(inboxes[i], None, processes[i])

        # Drain results before joining, otherwise large payloads can deadlock.
        results: list[dict[str, Any]] = []
        while len(results) < workers:
            try:
                status, payload = outbox.get(timeout=1)
            except queue.Empty:
                if any(p.exitcode not in (None, 0) for p in processes):
                    raise RuntimeError("a worker process crashed")
                continue
            if status == "error":
                raise RuntimeError(f"worker failed:\n{payload}")
            results.append(payload)
        for process in processes:
            process.join()
    finally:
        for process in processes:
            if process.is_alive():
                process.terminate()
    return raw_rows, malformed, results


def _parse_interval(ts: str) -> int | None:
    """Slot number for a timestamp, or None if unparseable, unaligned or out of range."""
    try:
        seconds = (rules.parse_utc(ts) - rules.FEED_START).total_seconds()
    except ValueError:
        return None
    interval, remainder = divmod(int(seconds), config.INTERVAL_SECONDS)
    return interval if not remainder and 0 <= interval < config.TOTAL_INTERVALS else None


def build_outputs(
    raw_rows: int,
    malformed: int,
    results: list[dict[str, Any]],
    cells: dict[str, Cell],
    windows: dict[str, list[MaintenanceWindow]],
) -> dict[str, Any]:
    clean = sum(r["clean"] for r in results)
    late = sum(r["late"] for r in results)
    invalid = malformed + sum(result["invalid"] for result in results)

    vendors: dict[str, list[float]] = {}
    for result in results:
        for vendor, (n, total, low, high) in result["vendor_prb"].items():
            stats = vendors.setdefault(vendor, [0, 0.0, low, high])
            stats[:] = [stats[0] + n, stats[1] + total, min(stats[2], low), max(stats[3], high)]
    prb_n = sum(s[0] for s in vendors.values())

    incidents = sorted(
        (i for r in results for i in r["incidents"]), key=lambda i: (i["start_utc"], i["site_id"])
    )
    sleeping = sorted((s for r in results for s in r["sleeping"]), key=lambda s: s["cell_id"])
    grids = {cell_id: grid for r in results for cell_id, grid in r["grids"].items()}
    series = {cell_id: points for r in results for cell_id, points in r["series"].items()}
    state_readings = {
        cell_id: readings for r in results for cell_id, readings in r["state_readings"].items()
    }
    cell_metrics = {
        cell_id: metrics for r in results for cell_id, metrics in r["cell_metrics"].items()
    }
    ordered = sorted(cells)

    summary = {
        "clean_readings": clean,
        "raw_rows": raw_rows,
        "duplicates_dropped": raw_rows - clean - late - invalid,
        "late_dropped": late,
        "invalid_rows": invalid,
        "total_traffic_gb": round(sum(r["bytes"] for r in results) / config.BYTES_PER_GB, 2),
        "total_restarts": sum(r["restarts"] for r in results),
        "unplanned_incidents": sum(not i["planned"] for i in incidents),
        "planned_incidents": sum(i["planned"] for i in incidents),
        "mean_prb_pct": (
            round(sum(stats[1] for stats in vendors.values()) / prb_n, 2)
            if prb_n
            else None
        ),
        "sleeping_cells": [s["cell_id"] for s in sleeping],
        "vendor_prb_stats": {
            vendor: {
                "samples": n,
                "raw_min": low,
                "raw_max": high,
                "mean_pct": round(total / n, 2),
                "treated_as_ratio": vendor in config.RATIO_VENDORS,
            }
            for vendor, (n, total, low, high) in sorted(vendors.items())
        },
        "benchmark": None,
    }
    heatmap = {
        "cells": [cells[c]._asdict() for c in ordered],
        "grid": [grids[c] for c in ordered],
    }
    sleeping_by_cell = {suspect["cell_id"]: suspect for suspect in sleeping}
    clean_state = {
        "schema_version": 2,
        "reading_fields": list(CLEAN_STATE_READING_FIELDS),
        "cells": {
            cell_id: {
                "metadata": cell._asdict(),
                "readings": state_readings[cell_id],
                "metrics": cell_metrics[cell_id],
                "grid": grids[cell_id],
                "series": series[cell_id],
                "sleeping": sleeping_by_cell.get(cell_id),
            }
            for cell_id, cell in cells.items()
        },
        "maintenance": {
            site_id: [window._asdict() for window in site_windows]
            for site_id, site_windows in windows.items()
        },
        "incidents": incidents,
        "summary": summary,
    }
    return {
        "summary.json": summary,
        "incidents.json": incidents,
        "sleeping_cells.json": sleeping,
        "heatmap.json": heatmap,
        "cell_series.json": series,
        "clean_state.json": clean_state,
    }


def write_outputs(output_dir: Path, documents: dict[str, Any]) -> None:
    output_dir.mkdir(parents=True, exist_ok=True)
    # summary.json goes last: run.py treats its presence as "pipeline finished".
    for name in sorted(documents, key=lambda n: n == "summary.json"):
        temporary = output_dir / f"{name}.tmp"
        temporary.write_text(json.dumps(documents[name], separators=(",", ":")), encoding="utf-8")
        temporary.replace(output_dir / name)


def _clean_state_row_dict(row: dict[str, Any] | Sequence[Any]) -> dict[str, Any]:
    """Decode one compact column-ordered reading row from clean_state.json."""
    if isinstance(row, dict):
        return row
    return dict(zip(CLEAN_STATE_READING_FIELDS, row, strict=True))


def _restore_readings(
    rows: Sequence[dict[str, Any] | Sequence[Any]],
    vendor: str,
) -> list[Reading]:
    """Rebuild rule inputs from persisted cleaned state without touching the KPI feed."""
    restored = []
    for row in rows:
        row_data = _clean_state_row_dict(row)
        restored.append(
            Reading(
                interval=row_data["ts_slot"],
                ingest_seq=row_data["ingest_seq"],
                counter_bytes=row_data["dl_bytes_total"],
                prb_pct=rules.normalize_prb(
                    vendor,
                    "" if row_data["prb_util"] is None else str(row_data["prb_util"]),
                ),
                avail_sec=row_data["avail_sec"],
                rrc_conn=row_data["rrc_conn"],
                vol_bytes=row_data.get("vol_bytes", 0),
                raw_prb=row_data["prb_util"],
            )
        )
    return restored


def _serialize_readings(readings: Sequence[Reading]) -> list[list[Any]]:
    """Serialize readings as compact arrays using CLEAN_STATE_READING_FIELDS order."""
    return [
        [
            reading.interval,
            reading.ingest_seq,
            reading.counter_bytes,
            reading.raw_prb,
            reading.rrc_conn,
            reading.avail_sec,
            reading.vol_bytes,
        ]
        for reading in readings
    ]


def apply_late_change(
    output_dir: Path,
    late_path: Path,
    min_incident_intervals: int = config.MIN_INCIDENT_INTERVALS,
) -> dict[str, Any]:
    """Apply a late KPI file from clean_state.json; never opens the main KPI feed."""
    started = time.perf_counter()
    if late_path.name.lower() == "kpi_5min.csv":
        raise ValueError("--apply-late accepts a supplemental file, not kpi_5min.csv")
    if min_incident_intervals < 1:
        raise ValueError("--min-incident-intervals must be at least 1")

    state_path = output_dir / "clean_state.json"
    state = json.loads(state_path.read_text(encoding="utf-8"))
    if state.get("schema_version") != 2:
        raise ValueError(f"unsupported clean-state schema in {state_path}")

    cell_states: dict[str, dict[str, Any]] = state["cells"]
    cells = {
        cell_id: Cell(**cell_state["metadata"])
        for cell_id, cell_state in cell_states.items()
    }
    windows = {
        site_id: [MaintenanceWindow(**window) for window in site_windows]
        for site_id, site_windows in state["maintenance"].items()
    }
    indexed_readings: dict[str, dict[int, dict[str, Any]]] = {}
    affected_cells: set[str] = set()
    affected_sites: set[str] = set()
    late_rows = gaps_filled = replaced = invalid_late_rows = 0

    with late_path.open(newline="", encoding="utf-8-sig") as handle:
        reader = csv.DictReader(handle)
        required = {
            "ingest_seq", "ts", "cell_id", "dl_bytes_total", "prb_util",
            "rrc_conn", "avail_sec",
        }
        missing = required - set(reader.fieldnames or ())
        if missing:
            raise ValueError(f"{late_path.name}: missing columns: {', '.join(sorted(missing))}")

        for row in reader:
            late_rows += 1
            cell_id = (row.get("cell_id") or "").strip()
            cell_state = cell_states.get(cell_id)
            interval = _parse_interval((row.get("ts") or "").strip())
            try:
                if cell_state is None or interval is None:
                    raise ValueError("unknown cell or invalid timestamp")
                counter_text = (row.get("dl_bytes_total") or "").strip()
                prb_text = (row.get("prb_util") or "").strip()
                rrc_text = (row.get("rrc_conn") or "").strip()
                availability_text = (row.get("avail_sec") or "").strip()
                incoming = {
                    "ts_slot": interval,
                    "ingest_seq": int((row.get("ingest_seq") or "").strip()),
                    "dl_bytes_total": _to_int(counter_text),
                    "prb_util": float(prb_text) if prb_text else None,
                    "rrc_conn": float(rrc_text) if rrc_text else None,
                    "avail_sec": _to_int(availability_text),
                    "vol_bytes": 0,
                }
            except (KeyError, TypeError, ValueError):
                invalid_late_rows += 1
                continue

            if cell_id not in indexed_readings:
                indexed_readings[cell_id] = {
                    row["ts_slot"]: row
                    for row in (
                        _clean_state_row_dict(reading)
                        for reading in cell_state["readings"]
                    )
                }
            readings = indexed_readings[cell_id]
            existing = readings.get(interval)
            if existing is None:
                readings[interval] = incoming
                gaps_filled += 1
            elif incoming["ingest_seq"] > existing["ingest_seq"]:
                readings[interval] = incoming
                replaced += 1
            else:
                continue
            affected_cells.add(cell_id)
            affected_sites.add(cells[cell_id].site_id)

    # Update counters, PRB, traffic deltas, and sleeping detection only for changed cells.
    for cell_id in affected_cells:
        cell_state = cell_states[cell_id]
        cell = cells[cell_id]
        restored = _restore_readings(
            sorted(indexed_readings[cell_id].values(), key=lambda row: row["ts_slot"]),
            cell.vendor,
        )
        traffic_readings, restarts = rules.compute_cell_traffic(restored)
        cell_state["readings"] = _serialize_readings(traffic_readings)
        prb_readings = [reading for reading in traffic_readings if reading.prb_pct is not None]
        raw_values = [reading.raw_prb for reading in prb_readings]
        cell_state["metrics"] = {
            "traffic_bytes": sum(reading.vol_bytes for reading in traffic_readings),
            "restarts": restarts,
            "prb_samples": len(prb_readings),
            "prb_sum_pct": sum(reading.prb_pct for reading in prb_readings),
            "prb_raw_min": min(raw_values) if raw_values else None,
            "prb_raw_max": max(raw_values) if raw_values else None,
        }
        cell_state["series"] = {
            "slots": [reading.interval for reading in traffic_readings],
            "traffic_mb": [
                round(reading.vol_bytes / config.BYTES_PER_MB, 3)
                for reading in traffic_readings
            ],
            "prb_pct": [reading.prb_pct for reading in traffic_readings],
        }
        cutoff = _decommission_interval(cell)
        active = [reading for reading in traffic_readings if reading.interval < cutoff]
        cell_state["sleeping"] = rules.detect_sleeping_cells(cell_id, active)

    # The rule threshold changed globally, so incidents are re-evaluated from saved state.
    previous_threshold = config.MIN_INCIDENT_INTERVALS
    config.MIN_INCIDENT_INTERVALS = min_incident_intervals
    try:
        active_by_cell: dict[str, list[Reading]] = {}
        cells_by_site: dict[str, dict[str, list[Reading]]] = {}
        for cell_id, cell in cells.items():
            readings = _restore_readings(cell_states[cell_id]["readings"], cell.vendor)
            cutoff = _decommission_interval(cell)
            active = [reading for reading in readings if reading.interval < cutoff]
            active_by_cell[cell_id] = active
            cells_by_site.setdefault(cell.site_id, {})[cell_id] = active

        incidents: list[dict[str, Any]] = []
        incidents_by_site: dict[str, list[rules.Incident]] = {}
        for site_id, site_readings in cells_by_site.items():
            site_incidents = rules.detect_site_incidents(
                site_id,
                site_readings,
                windows.get(site_id, []),
            )
            incidents_by_site[site_id] = site_incidents
            site_cells = [cell for cell in cells.values() if cell.site_id == site_id]
            first_cell = site_cells[0]
            incidents.extend(
                {
                    **incident,
                    "vendor": first_cell.vendor,
                    "cluster": first_cell.cluster,
                }
                for incident in site_incidents
            )
    finally:
        config.MIN_INCIDENT_INTERVALS = previous_threshold

    incidents.sort(key=lambda incident: (incident["start_utc"], incident["site_id"]))
    sleeping = sorted(
        (cell_state["sleeping"] for cell_state in cell_states.values() if cell_state["sleeping"]),
        key=lambda suspect: suspect["cell_id"],
    )
    # Grid status includes short down blips; rebuild it from persisted readings and new incidents.
    for cell_id, cell in cells.items():
        cell_states[cell_id]["grid"] = build_grid(
            cell,
            active_by_cell[cell_id],
            incidents_by_site[cell.site_id],
            windows.get(cell.site_id, []),
            cell_states[cell_id]["sleeping"],
        )

    previous_summary = state["summary"]
    raw_rows = previous_summary["raw_rows"] + late_rows
    invalid_rows = previous_summary["invalid_rows"] + invalid_late_rows
    clean_readings = sum(len(cell_state["readings"]) for cell_state in cell_states.values())
    duplicates_dropped = raw_rows - clean_readings - previous_summary["late_dropped"] - invalid_rows
    traffic_bytes = sum(cell_state["metrics"]["traffic_bytes"] for cell_state in cell_states.values())
    total_restarts = sum(cell_state["metrics"]["restarts"] for cell_state in cell_states.values())

    vendor_totals: dict[str, list[float]] = {}
    for cell_id, cell_state in cell_states.items():
        vendor = cells[cell_id].vendor
        metrics = cell_state["metrics"]
        count = metrics["prb_samples"]
        if not count:
            continue
        raw_min = metrics["prb_raw_min"]
        raw_max = metrics["prb_raw_max"]
        totals = vendor_totals.setdefault(vendor, [0, 0.0, raw_min, raw_max])
        totals[0] += count
        totals[1] += metrics["prb_sum_pct"]
        totals[2] = min(totals[2], raw_min)
        totals[3] = max(totals[3], raw_max)

    prb_count = sum(values[0] for values in vendor_totals.values())
    summary = {
        **previous_summary,
        "raw_rows": raw_rows,
        "clean_readings": clean_readings,
        "duplicates_dropped": duplicates_dropped,
        "invalid_rows": invalid_rows,
        "total_traffic_gb": round(traffic_bytes / config.BYTES_PER_GB, 2),
        "total_restarts": total_restarts,
        "unplanned_incidents": sum(not incident["planned"] for incident in incidents),
        "planned_incidents": sum(incident["planned"] for incident in incidents),
        "mean_prb_pct": round(
            sum(values[1] for values in vendor_totals.values()) / prb_count,
            2,
        ) if prb_count else None,
        "sleeping_cells": [suspect["cell_id"] for suspect in sleeping],
        "vendor_prb_stats": {
            vendor: {
                "samples": count,
                "raw_min": raw_min,
                "raw_max": raw_max,
                "mean_pct": round(total / count, 2),
                "treated_as_ratio": vendor in config.RATIO_VENDORS,
            }
            for vendor, (count, total, raw_min, raw_max) in sorted(vendor_totals.items())
        },
        "change_request": {
            "late_file": late_path.name,
            "late_rows": late_rows,
            "gaps_filled": gaps_filled,
            "replaced": replaced,
            "min_incident_intervals": min_incident_intervals,
            "re_read_main_feed": False,
            "elapsed_ms": round((time.perf_counter() - started) * 1000, 2),
            "affected_sites": sorted(affected_sites),
        },
    }
    state["incidents"] = incidents
    state["summary"] = summary
    state["change_request"] = summary["change_request"]
    ordered_cells = sorted(cells)
    heatmap = {
        "cells": [cells[cell_id]._asdict() for cell_id in ordered_cells],
        "grid": [cell_states[cell_id]["grid"] for cell_id in ordered_cells],
    }
    series = {cell_id: cell_states[cell_id]["series"] for cell_id in ordered_cells}
    documents = {
        "summary.json": summary,
        "incidents.json": incidents,
        "sleeping_cells.json": sleeping,
        "heatmap.json": heatmap,
        "cell_series.json": series,
        "clean_state.json": state,
    }
    write_outputs(output_dir, documents)
    return summary


def run_pipeline(
    data_dir: Path,
    output_dir: Path,
    workers: int,
    benchmark: bool = False,
) -> dict[str, Any]:
    if workers < 1:
        raise ValueError("--workers must be at least 1")
    cells = load_cells(data_dir / "cells.csv")
    windows = load_maintenance(data_dir / "maintenance.csv")

    timings: list[dict[str, Any]] = []
    metric_snapshots: list[dict[str, Any]] = []
    for count in (1, 4) if benchmark else (workers,):
        if benchmark:
            tracemalloc.start()
        started = time.perf_counter()
        try:
            raw_rows, malformed, results = process_feed(
                data_dir / "kpi_5min.csv",
                cells,
                windows,
                count,
                measure_memory=benchmark,
            )
            _, coordinator_peak_bytes = tracemalloc.get_traced_memory() if benchmark else (0, 0)
        finally:
            if benchmark:
                tracemalloc.stop()
        seconds = time.perf_counter() - started
        timing = {
            "workers": count,
            "rows": raw_rows,
            "seconds": round(seconds, 3),
            "rows_per_sec": round(raw_rows / seconds),
        }
        if benchmark:
            worker_peak_bytes = sum(result.get("_peak_memory_bytes", 0) for result in results)
            timing["peak_memory_mb"] = round(
                (coordinator_peak_bytes + worker_peak_bytes) / (1024 * 1024),
                2,
            )
            metric_snapshots.append(
                build_outputs(raw_rows, malformed, results, cells, windows)["summary.json"]
            )
        timings.append(timing)

    if benchmark and metric_snapshots[0] != metric_snapshots[1]:
        raise RuntimeError("1-worker and 4-worker pipeline metrics do not match")

    documents = build_outputs(raw_rows, malformed, results, cells, windows)
    if benchmark:
        documents["summary.json"]["benchmark"] = timings
        print(f"{'workers':>8}{'seconds':>10}{'rows/sec':>12}{'peak MB':>12}")
        for t in timings:
            print(
                f"{t['workers']:>8}{t['seconds']:>10.3f}"
                f"{t['rows_per_sec']:>12,}{t['peak_memory_mb']:>12.2f}"
            )
        print("metrics: identical for 1 and 4 workers")
    write_outputs(output_dir, documents)
    return documents["summary.json"]


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--data-dir", type=Path, default=Path("."))
    parser.add_argument("--output-dir", type=Path, default=Path("output"))
    parser.add_argument("--workers", type=int, default=4)
    parser.add_argument("--benchmark", action="store_true", help="time 1 and 4 workers")
    parser.add_argument("--apply-late", type=Path, help="incrementally apply a late KPI CSV")
    parser.add_argument(
        "--min-incident-intervals",
        type=int,
        default=config.MIN_INCIDENT_INTERVALS,
        help="consecutive down intervals required for an incident",
    )
    args = parser.parse_args(argv)
    try:
        if args.apply_late:
            summary = apply_late_change(
                args.output_dir,
                args.apply_late,
                args.min_incident_intervals,
            )
            print(json.dumps(summary, indent=2))
            return 0
        summary = run_pipeline(args.data_dir, args.output_dir, args.workers, args.benchmark)
    except (OSError, ValueError, RuntimeError) as error:
        print(f"pipeline failed: {error}", file=sys.stderr)
        return 1
    print(json.dumps({k: v for k, v in summary.items() if k != "benchmark"}, indent=2))
    return 0


if __name__ == "__main__":
    sys.exit(main())
