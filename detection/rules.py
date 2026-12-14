"""Pure detection rules (R1-R7). No file, process or network access."""

from collections.abc import Iterable, Mapping, Sequence
from datetime import datetime, timedelta, timezone
from typing import NamedTuple, TypedDict

import config


class Reading(NamedTuple):
    """One deduplicated 5-minute KPI sample for one cell."""

    interval: int  # slots since FEED_START_UTC
    ingest_seq: int
    counter_bytes: int | None  # cumulative counter as received
    prb_pct: float | None
    avail_sec: int | None
    rrc_conn: float | None
    vol_bytes: int = 0  # traffic in this interval, set by compute_cell_traffic
    raw_prb: float | None = None  # source value before vendor normalization


class MaintenanceWindow(NamedTuple):
    ticket: str
    site_id: str
    start_ist: str
    end_ist: str
    activity: str


class Incident(TypedDict):
    site_id: str
    cells: list[str]
    start_utc: str
    end_utc: str
    duration_min: int
    planned: bool
    ticket: str | None
    activity: str | None


class Sleeper(TypedDict):
    cell_id: str
    start_utc: str
    end_utc: str
    duration_min: int
    streak_intervals: int
    d1_mean_mb_5m: float
    d1_mean_rrc: float
    d2_mean_prb: float | None
    series: dict[str, list]


# --- time helpers -----------------------------------------------------------

def parse_utc(text: str) -> datetime:
    """Parse an ISO-like timestamp. Values without an offset are taken as UTC."""
    parsed = datetime.fromisoformat(text.strip().replace("Z", "+00:00"))
    if parsed.tzinfo is None:
        return parsed.replace(tzinfo=timezone.utc)
    return parsed.astimezone(timezone.utc)


def ist_to_utc(text: str) -> datetime:
    """R6: convert a naive IST wall-clock string to UTC."""
    naive = datetime.fromisoformat(text.strip())
    utc = naive - timedelta(minutes=config.IST_OFFSET_MINUTES)
    return utc.replace(tzinfo=timezone.utc)


FEED_START: datetime = parse_utc(config.FEED_START_UTC)


def interval_start(interval: int) -> datetime:
    return FEED_START + timedelta(seconds=interval * config.INTERVAL_SECONDS)


def format_utc(moment: datetime) -> str:
    return moment.strftime("%Y-%m-%dT%H:%M:%SZ")


# --- R1 / R2: dedup and lateness -------------------------------------------

def is_late(interval: int, newest_interval: int) -> bool:
    """R2: more than LATE_WINDOW_SECONDS behind the newest timestamp seen."""
    age = (newest_interval - interval) * config.INTERVAL_SECONDS
    return age > config.LATE_WINDOW_SECONDS


def keep_latest(bucket: dict[str, Reading], cell_id: str, reading: Reading) -> None:
    """R1: one reading per (cell, ts); the highest ingest_seq wins."""
    current = bucket.get(cell_id)
    if current is None or reading.ingest_seq > current.ingest_seq:
        bucket[cell_id] = reading


# --- R3 / R7 ----------------------------------------------------------------

def compute_cell_traffic(readings: Iterable[Reading]) -> tuple[list[Reading], int]:
    """R3: turn the cumulative counter into per-interval bytes.

    Returns the readings sorted by time (with vol_bytes set) and the restart count.
    """
    result: list[Reading] = []
    restarts = 0
    previous: int | None = None
    for reading in sorted(readings, key=lambda r: r.interval):
        current = reading.counter_bytes
        volume = 0
        if current is not None:
            if previous is not None:
                if current < previous:  # counter restarted from zero
                    restarts += 1
                    volume = current
                else:
                    volume = current - previous
            previous = current
        result.append(reading._replace(vol_bytes=volume))
    return result, restarts


def normalize_prb(vendor: str, raw_str: str) -> float | None:
    """R7: PRB as a 0-100 percentage, or None when not reported."""
    text = raw_str.strip()
    if not text:
        return None
    value = float(text)
    return value * 100.0 if vendor in config.RATIO_VENDORS else value


# --- R4 / R5 / R6: incidents ------------------------------------------------

def is_down(reading: Reading) -> bool:
    """R4: a missing row or blank avail_sec is not 'down'."""
    return reading.avail_sec is not None and reading.avail_sec <= config.DOWN_AVAIL_THRESHOLD


def _down_runs(
    readings: Sequence[Reading],
    min_incident_intervals: int,
) -> list[tuple[int, int]]:
    """R5: [start, end) interval runs of consecutive down readings, long enough to count."""
    runs: list[tuple[int, int]] = []
    start = end = -1
    for slot in sorted(r.interval for r in readings if is_down(r)):
        if slot != end:
            if end - start >= min_incident_intervals:
                runs.append((start, end))
            start = slot
        end = slot + 1
    if end - start >= min_incident_intervals:
        runs.append((start, end))
    return runs


def covering_window(
    site_id: str, start: datetime, end: datetime, windows: Iterable[MaintenanceWindow]
) -> MaintenanceWindow | None:
    """R6: the window for this site that fully contains [start, end], if any."""
    for window in windows:
        if (
            window.site_id == site_id
            and ist_to_utc(window.start_ist) <= start
            and end <= ist_to_utc(window.end_ist)
        ):
            return window
    return None


def detect_site_incidents(
    site_id: str,
    cell_readings_map: Mapping[str, Sequence[Reading]],
    maint_windows: Iterable[MaintenanceWindow],
    min_incident_intervals: int | None = None,
) -> list[Incident]:
    """R4-R6: merge overlapping cell outages into site-level incidents."""
    threshold = (
        config.MIN_INCIDENT_INTERVALS
        if min_incident_intervals is None
        else min_incident_intervals
    )
    if threshold < 1:
        raise ValueError("min_incident_intervals must be at least 1")
    runs = sorted(
        (start, end, cell_id)
        for cell_id, readings in cell_readings_map.items()
        for start, end in _down_runs(readings, threshold)
    )
    merged: list[tuple[int, int, set[str]]] = []
    for start, end, cell_id in runs:
        if merged and start < merged[-1][1]:  # overlap; touching runs stay separate
            cur_start, cur_end, cells = merged[-1]
            cells.add(cell_id)
            merged[-1] = (cur_start, max(cur_end, end), cells)
        else:
            merged.append((start, end, {cell_id}))

    windows = list(maint_windows)
    incidents: list[Incident] = []
    for start, end, cells in merged:
        start_at, end_at = interval_start(start), interval_start(end)
        window = covering_window(site_id, start_at, end_at, windows)
        incidents.append(
            Incident(
                site_id=site_id,
                cells=sorted(cells),
                start_utc=format_utc(start_at),
                end_utc=format_utc(end_at),
                duration_min=(end - start) * config.INTERVAL_SECONDS // 60,
                planned=window is not None,
                ticket=window.ticket if window else None,
                activity=window.activity if window else None,
            )
        )
    return incidents


# --- Sleeping cells ---------------------------------------------------------

def _is_silent(reading: Reading) -> bool:
    """On air for the whole interval, yet carrying no traffic and no users."""
    return (
        reading.avail_sec == config.INTERVAL_SECONDS
        and reading.vol_bytes == 0
        and reading.rrc_conn == 0
    )


def _mean(values: Sequence[float]) -> float | None:
    return sum(values) / len(values) if values else None


def detect_sleeping_cells(cell_id: str, readings: Sequence[Reading]) -> Sleeper | None:
    """Compare Day 2 silence with the same time of day on Day 1.

    `readings` must already carry vol_bytes. Returns the longest qualifying streak.
    """
    day = config.INTERVALS_PER_DAY
    by_slot = {r.interval: r for r in readings}

    streaks: list[list[int]] = []
    for interval in range(day, config.TOTAL_INTERVALS):
        reading = by_slot.get(interval)
        if reading is None or not _is_silent(reading):
            continue
        if streaks and streaks[-1][-1] == interval - 1:
            streaks[-1].append(interval)
        else:
            streaks.append([interval])

    for streak in sorted(streaks, key=len, reverse=True):
        if len(streak) < config.SLEEP_MIN_STREAK:
            break
        baseline = [by_slot[i - day] for i in streak if i - day in by_slot]
        mean_mb = _mean([r.vol_bytes / config.BYTES_PER_MB for r in baseline])
        mean_rrc = _mean([r.rrc_conn for r in baseline if r.rrc_conn is not None])
        if mean_mb is None or mean_rrc is None:
            continue
        if not (mean_mb > config.SLEEP_MIN_D1_MEAN_MB and mean_rrc >= config.SLEEP_MIN_D1_MEAN_RRC):
            continue  # naturally quiet at this time of day

        d2_prb = _mean([p for i in streak if (p := by_slot[i].prb_pct) is not None])
        return Sleeper(
            cell_id=cell_id,
            start_utc=format_utc(interval_start(streak[0])),
            end_utc=format_utc(interval_start(streak[-1] + 1)),
            duration_min=len(streak) * config.INTERVAL_SECONDS // 60,
            streak_intervals=len(streak),
            d1_mean_mb_5m=round(mean_mb, 2),
            d1_mean_rrc=round(mean_rrc, 2),
            d2_mean_prb=None if d2_prb is None else round(d2_prb, 2),
            series=_day_over_day_series(by_slot),
        )
    return None


def _day_over_day_series(by_slot: Mapping[int, Reading]) -> dict[str, list]:
    """Chart data: both days on one time-of-day axis, None where a row is missing."""
    day = config.INTERVALS_PER_DAY
    series: dict[str, list] = {"slots": [], "d1_mb": [], "d2_mb": [], "d1_rrc": [], "d2_rrc": []}
    for slot in range(day):
        series["slots"].append(interval_start(slot).strftime("%H:%M"))
        for label, offset in (("d1", 0), ("d2", day)):
            reading = by_slot.get(slot + offset)
            series[f"{label}_mb"].append(
                None if reading is None else round(reading.vol_bytes / config.BYTES_PER_MB, 2)
            )
            series[f"{label}_rrc"].append(None if reading is None else reading.rrc_conn)
    return series
