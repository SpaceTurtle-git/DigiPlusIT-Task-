RECEIPT_PLACEHOLDER

# NOC Night Shift Handover (NOC-3910)

## Setup and run

Save `kpi_5min.csv`, `cells.csv`, and `maintenance.csv` in the project root. From that folder:

```bash
pip install -r requirements.txt
python run.py
```

The console runs at `http://localhost:8000`. To rebuild the initial artifacts and compact cleaned
state explicitly, stop the server and run `python -m pipeline.runner --workers 4`. The CSV inputs
and generated `output/` artifacts are gitignored.

## Apply the late-feed change request

After an initial pipeline run has created `output/clean_state.json`, put `kpi_late.csv` in the
project root and run:

```bash
python -m pipeline.runner --apply-late kpi_late.csv --min-incident-intervals 3
```

This streams only `kpi_late.csv` and reads the saved cleaned state; it does not open or re-read
`kpi_5min.csv`. It applies R1 by keeping the highest `ingest_seq` for each cell and interval,
recomputes traffic, PRB, and sleeping status for changed cells, and reapplies the three-interval
incident rule using the persisted readings. The updated output includes a `change_request` record
with row counts, affected sites, elapsed time, and `re_read_main_feed: false`. Run `python run.py`
again to serve the updated dashboard.

## Verified results after the change request

The 94-row late file fills 69 missing readings and replaces 25 existing readings. Final results:

| Metric | Result |
|---|---:|
| Clean readings | 273,790 |
| Total traffic | 62,795.88 GB |
| Unplanned incidents | 17 |
| Planned incidents | 5 |
| Mean PRB | 42.00% |
| Sleeping cells | `MH1262-3`, `MH2793-3`, `MH6295-2`, `MH6903-1`, `MH8107-2` |

## Data dictionary discrepancy

The supplied dictionary incorrectly says BRAVO reports PRB as a 0–1 ratio. In the CSV, **CHARLIE**
uses a 0–1 ratio, while **ALPHA and BRAVO report 0–100%**. For example, CHARLIE's 49,350 clean
samples have a raw maximum of `0.995` and a normalized mean of 42.12%; BRAVO's 105,338 samples
reach `99.5` and average 42.06%. The pipeline scales only CHARLIE values by 100. Maintenance
timestamps are IST and are shifted by 05:30 before comparison with UTC incidents.

## Architecture

The initial reader streams raw KPI lines in bounded batches to multiprocessing workers sharded by
site. Workers deduplicate readings and use a two-hour lateness window; the supplied main feed's
maximum arrival lag is 6,900 seconds, so it loses no valid rows. The pipeline persists the cleaned
per-cell rows, metadata, and maintenance windows in `output/clean_state.json`. Rows are stored as
compact arrays in the field order listed in the state's `reading_fields` entry.

The late-feed command loads that state and streams the supplement. It recomputes traffic, PRB,
series, and sleeping-cell detection only for cells that were inserted or replaced. Since the
incident threshold changes globally, it recalculates site incidents from persisted availability
readings without reopening either CSV. `tracemalloc` measures Python allocations in the coordinator
and workers; reported peak memory is the sum of their process peaks, not operating-system RSS.

## Initial-feed benchmark

Measured on the 279,184-row main feed with tracing enabled. The benchmark verifies all summary
metrics match between one and four workers. Timings include worker startup and analysis.

| Workers | Seconds | Rows/sec | Peak traced memory |
|---:|---:|---:|---:|
| 1 | 20.189 | 13,828 | 225.13 MB |
| 4 | 10.866 | 25,693 | 210.23 MB |

## What was cut / trade-offs

- Results use compact JSON artifacts instead of a database such as Postgres or TimescaleDB.
- The console is one HTML file using Tailwind and Chart.js CDNs instead of a React/Vite build.
- Sleeping-cell detection uses a transparent 60-minute silent streak and a same-time Day 1 baseline
  above 50 MB per five minutes with at least 5 average RRC connections. It is tuned for this
  two-day exercise rather than a general production alarm model.
- The full heatmap and per-cell series are precomputed for quick reads; a production API would page
  and cache time ranges instead of returning the whole 48-hour grid.
