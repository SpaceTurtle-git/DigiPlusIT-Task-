"""All rule parameters live here, so a Change Request should only touch this file."""

from typing import Final

HANDOVER_REF: Final[str] = "NOC-3910"

# Feed shape
FEED_START_UTC: Final[str] = "2026-12-07T00:00:00Z"
INTERVAL_SECONDS: Final[int] = 300
TOTAL_INTERVALS: Final[int] = 576  # 48 hours
INTERVALS_PER_DAY: Final[int] = 288  # Day 2 starts here

# R2: rows older than (newest timestamp seen - this window) are discarded
LATE_WINDOW_SECONDS: Final[int] = 7200

# R3
BYTES_PER_GB: Final[int] = 1_000_000_000
BYTES_PER_MB: Final[int] = 1_000_000

# R4 / R5
DOWN_AVAIL_THRESHOLD: Final[int] = 0  # down when avail_sec <= this
MIN_INCIDENT_INTERVALS: Final[int] = 2

# R6: maintenance.csv is in IST (UTC+05:30)
IST_OFFSET_MINUTES: Final[int] = 330

# R7: vendors that send PRB as a 0-1 ratio. The data dictionary says BRAVO; the data says CHARLIE.
RATIO_VENDORS: Final[frozenset[str]] = frozenset({"CHARLIE"})

# Pipeline
BATCH_SIZE: Final[int] = 500  # rows per multiprocessing queue message
QUEUE_MAX_BATCHES: Final[int] = 40  # back-pressure so memory stays bounded

# Sleeping cell detection
SLEEP_MIN_STREAK: Final[int] = 12  # 60 minutes
SLEEP_MIN_D1_MEAN_MB: Final[float] = 50.0
SLEEP_MIN_D1_MEAN_RRC: Final[float] = 5.0

# CSV headers: logical name -> accepted header names (first match wins)
KPI_COLUMNS: Final[dict[str, tuple[str, ...]]] = {
    "ts": ("ts", "ts_utc", "timestamp", "timestamp_utc"),
    "cell_id": ("cell_id",),
    "ingest_seq": ("ingest_seq",),
    "vol_counter": ("dl_bytes_total",),
    "prb": ("prb_util",),
    "avail_sec": ("avail_sec",),
    "rrc_conn": ("rrc_conn",),
}
CELL_COLUMNS: Final[dict[str, tuple[str, ...]]] = {
    "cell_id": ("cell_id",),
    "site_id": ("site_id",),
    "vendor": ("vendor",),
    "cluster": ("cluster",),
    "band_mhz": ("band_mhz", "band"),
    "status": ("status",),
    "decommissioned_at": ("decommissioned_at",),
}
MAINTENANCE_COLUMNS: Final[dict[str, tuple[str, ...]]] = {
    "ticket": ("ticket",),
    "site_id": ("site_id",),
    "start_ist": ("start_ist",),
    "end_ist": ("end_ist",),
    "activity": ("activity", "description"),
}
