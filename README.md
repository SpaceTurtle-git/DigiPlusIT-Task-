DGP1.eyJ2IjoxLCJyIjoiMjMyMTA0IiwibiI6IkFybWFhbiBNdWtoZXJqZWUiLCJzIjoxNzk3MjI3MzE1OTYzLCJhIjp7ImExIjoiMjczNzIxIiwiYTIiOiI2Mjc5NC45NiIsImEzIjoiMjAiLCJhNCI6IjQyLjAwIiwiYTUiOiJNSDEyNjItMyxNSDI3OTMtMyxNSDYyOTUtMixNSDY5MDMtMSxNSDgxMDctMiIsImE2IjoiNjI3OTUuODgiLCJhNyI6IjE3In0sInQiOnsiYTEiOlszOTg0MDUzLDM5OTIwOTZdLCJhMiI6WzM5OTc4MzMsNDAwMzA2NF0sImEzIjpbNDAwOTE1MSw0MDA5NDIzXSwiYTQiOls0MDEyODQzLDQwMTM3ODVdLCJhNSI6WzQzNTIyNjAsNDM1MjI2MF0sImE2IjpbNTg2OTg1MSw1ODcyNDk0XSwiYTciOls1ODg0ODk3LDU4ODUzMDJdfSwiY3IiOjQ0NDEyNzQsImciOjU5MzA4NzF9.jsed4j

# DigiPlus IT · NOC Night Shift Handover

This project turns a two-day, five-minute mobile-network KPI feed into a cleaned handover summary, site incident list, sleeping-cell review, and interactive operations dashboard. The dashboard is served locally by a small FastAPI application and reads JSON artifacts written by the pipeline.

## What is included

```text
.
├── api/
│   └── server.py             FastAPI routes and JSON handover reference middleware
├── detection/
│   ├── rules.py              Cleaning, traffic, incident, and sleeping-cell rules
│   └── test_rules.py         Unit and integration-style rule/API tests
├── pipeline/
│   └── runner.py             Streaming CSV pipeline, benchmark, incremental patch
├── web/
│   └── index.html            NOC wallboard, styles, charts, filters, and cell drawer
├── config.py                 Column mappings and rule/format constants
├── run.py                    Build missing artifacts and start the web server
├── requirements.txt          Python runtime and test dependencies
├── cells.csv                 Cell inventory (provided input; gitignored)
├── maintenance.csv           Planned work windows (provided input; gitignored)
├── kpi_5min.csv              Main KPI feed (provided input; gitignored)
└── kpi_late.csv              Late-feed change request (provided input; gitignored)
```

Generated JSON files are written to `output/` and are also gitignored. The main feed and supporting CSVs are data inputs, not source code, and are excluded from Git by `*.csv` in `.gitignore`.

## Technology stack

- **Python 3.10+** for parsing, rule evaluation, multiprocessing, and JSON output. The project was verified with Python 3.12.
- **FastAPI + Uvicorn** for the local JSON API and static dashboard route.
- **Python standard library** for CSV streaming, multiprocessing queues, JSON, timing, and `tracemalloc` memory measurement.
- **HTML5, CSS, and vanilla JavaScript** for the dashboard; **Chart.js** is loaded from its existing CDN for the day-over-day and inspection charts.
- **pytest** for the automated rule and API contract tests.

There is no frontend build step or JavaScript package manager. Chart.js requires the browser to be able to load the CDN asset; the API and dashboard files themselves are served locally.

## Setup and run

Place `kpi_5min.csv`, `cells.csv`, and `maintenance.csv` in the project root. To apply the late-feed change request as well, also place `kpi_late.csv` there. In PowerShell, from the project directory:

```powershell
python -m venv .venv
.\.venv\Scripts\Activate.ps1
python -m pip install -r requirements.txt
python run.py
```

Open [http://localhost:8000](http://localhost:8000). On first start, `run.py` builds the output artifacts when required files are missing, then starts Uvicorn on port `8000`. Stop the server with `Ctrl+C`.

To explicitly rebuild all outputs before serving:

```powershell
python run.py --reprocess
```

To build pipeline outputs without starting the web server:

```powershell
python -m pipeline.runner --data-dir . --output-dir output --workers 4
```

Use `python run.py --help` and `python -m pipeline.runner --help` for the supported directory and worker options.

## Data and cleaning rules

The main feed covers 48 hours at five-minute intervals (576 slots per cell). The pipeline maps the supplied CSV headers through `config.py`; the KPI counter and PRB columns in the supplied feed are `dl_bytes_total` and `prb_util`.

- **Duplicate readings (R1):** for each `(cell_id, timestamp)`, keep the row with the highest `ingest_seq`.
- **Late window (R2):** process in event-time order with a two-hour watermark. A reading older than the watermark is counted as late and dropped during the initial feed run. The supplied main feed has a maximum arrival lag of 6,900 seconds, within the configured two-hour window.
- **Traffic (R3):** convert the cumulative download counter into interval bytes. The first reading contributes zero; a counter decrease is treated as a counter restart and the new counter value is counted for that interval. Blank counters do not advance the remembered counter.
- **Incidents (R4/R5):** an interval is down when `avail_sec <= 0`. Missing readings break a down streak. An incident requires at least **three consecutive five-minute intervals** (15 minutes); overlapping cell outages at a site are combined into a site-level event. Planned status is applied only when a matching maintenance window fully contains the incident.
- **Maintenance time (R6):** maintenance timestamps are supplied in IST (UTC+05:30) and converted to UTC before comparison.
- **PRB data correction (R7):** despite the supplied data dictionary’s claim, **CHARLIE** uses a 0–1 PRB ratio; **ALPHA and BRAVO** use 0–100 percent. CHARLIE values are multiplied by 100. For example, CHARLIE has 49,350 samples, raw maximum `0.995`, and normalized mean `42.12%`; BRAVO has 105,338 samples, raw maximum `99.5`, and mean `42.06%`.
- **Sleeping cells:** flag a Day 2 streak of at least 12 silent intervals (60 minutes) when the same Day 1 time window averaged more than 50 MB per five minutes and at least 5 RRC connections. Outages are not classified as sleeping cells.

The specific parameters and accepted input headers are centralized in `config.py`.

## Change request: apply the late feed incrementally

Run the initial pipeline at least once so `output/clean_state.json` exists. Then apply the late file and the three-interval incident threshold:

```powershell
python -m pipeline.runner --apply-late kpi_late.csv --min-incident-intervals 3
```

This command loads the persisted cleaned readings and metadata, then streams the late CSV. It does **not** open or re-read `kpi_5min.csv`. Late readings are inserted when their interval is missing; for an existing `(cell_id, timestamp)`, the row replaces the saved one only if its `ingest_seq` is higher. Traffic, PRB, and sleeping-cell results are recalculated for affected cells. Since the incident rule changed globally, site incidents are recalculated from the persisted availability readings.

The summary’s `change_request` object records the late file and row count, inserted gaps, replacements, affected sites, new incident threshold, elapsed time, and `re_read_main_feed: false`. After applying the patch, start or restart the dashboard so it serves the updated artifacts:

```powershell
python run.py
```

## Pipeline and architecture

1. `pipeline/runner.py` loads the cell inventory and maintenance windows, then streams KPI rows in bounded batches rather than loading the complete CSV into memory.
2. Rows are routed to multiprocessing workers by a stable CRC32 shard of the site ID. Cells from the same site reach the same worker, allowing site-level outages to be merged there. Bounded queues provide back-pressure.
3. Each worker applies the two-hour event-time watermark, keeps the highest ingest sequence for each cell and interval, computes interval traffic, and evaluates the detection rules.
4. The first run persists compact per-cell readings and metadata to `output/clean_state.json`. JSON summaries, incidents, sleeping-cell suspects, heatmap statuses, and chart series are written alongside it.
5. `api/server.py` serves these artifacts without reprocessing the CSVs. Every JSON API response, including errors such as 404, receives the top-level `"handover_ref": "NOC-3910"` field.
6. `web/index.html` fetches the API data to render the live wallboard. It includes KPI cards, a 480-cell by 576-interval health map, incident and sleeping-cell tables/cards, filters, and a cell inspection drawer. Selecting a cell opens its metadata, 48-hour traffic/PRB series, related incidents, and sleep window where available.

The incremental patch must read saved state to avoid reopening the main feed. It writes the refreshed summary, incidents, sleeping-cell list, heatmap, cell series, and clean state back to `output/`.

## API routes

| Route | Purpose |
|---|---|
| `GET /` | Serve the NOC wallboard HTML. |
| `GET /api/summary` | Summary KPIs, benchmark data, vendor PRB statistics, and change-request record. |
| `GET /api/incidents` | Site-level incidents; optional `planned`, `site_id`, `vendor`, and `cluster` filters. |
| `GET /api/sleeping-cells` | Sleeping-cell suspects and their Day 1/Day 2 chart series. |
| `GET /api/heatmap` | Cell metadata and compact status strings for each of the 576 intervals. |
| `GET /api/cells/{cell_id}` | Selected cell details, history, related incidents, and sleeping-cell result. |

Every JSON response has `handover_ref: "NOC-3910"` at its top level. API routes that need generated files return a service error until the pipeline has produced them.

## Verified results

The values below distinguish the original main-feed assessment from the results after the late-feed change request.

### Original assessment (before late backfill)

| Assessment | Result |
|---|---:|
| A1 · Clean readings | 273,721 |
| A2 · Traffic carried | 62,794.96 GB |
| A3 · Unplanned incidents | 20 |
| A4 · Mean PRB | 42.00% |
| A5 · Sleeping cells | `MH1262-3`, `MH2793-3`, `MH6295-2`, `MH6903-1`, `MH8107-2` |

### After the late-feed change request

The supplied late file contains 94 rows: 69 fill gaps and 25 replace existing readings under R1. With the incident minimum set to three consecutive intervals:

| Assessment | Result |
|---|---:|
| A6 · Total traffic after change | 62,795.88 GB |
| A7 · Unplanned incidents after change | 17 |
| Clean readings | 273,790 |
| Planned incidents | 5 (22 total incidents) |
| Mean PRB | 42.00% |
| Sleeping cells | `MH1262-3`, `MH2793-3`, `MH6295-2`, `MH6903-1`, `MH8107-2` |

These are the results for the supplied data files and configuration, not a promise for other feeds.

## Benchmark

The benchmark processes 279,184 rows from the main feed twice, using one and four workers, and checks that both runs produce identical metrics. The recorded run measured:

| Workers | Rows/sec | Peak traced Python memory |
|---:|---:|---:|
| 1 | 13,828 | 225.13 MB |
| 4 | 25,693 | 210.23 MB |

Run it with:

```powershell
python -m pipeline.runner --benchmark
```

Benchmark timing includes process startup and analysis. `tracemalloc` measures traced Python allocations in the coordinator and workers; the reported figure adds their measured peaks and is **not** operating-system resident memory (RSS). Results depend on machine, Python version, and system load.

## Dashboard details

The single-page wallboard shows the NOC reference and Change Request status, UTC/IST clocks, a three-part handover brief, key metrics, and a health map. Operators can filter the map by cluster/vendor/status or search by cell/site; map rows, incident rows, and sleeping-cell cards open the cell inspection drawer. The map hover crosshair and tooltip show the selected cell and interval. Sleeping-cell cards compare Day 1 baseline with Day 2 measurements and shade the detected sleep window. Keyboard shortcuts are `/` for search, `H` for Health Map, `I` for Incidents, `S` for Sleeping Cells, and `Esc` to close the drawer.

The dashboard uses no frontend framework or build process. The chart widgets depend on the Chart.js CDN; other presentation and interaction code is plain HTML, CSS, Canvas, and JavaScript.

## Tests and checks

Install dependencies and run the suite with:

```powershell
python -m pytest -v
```

The 29 tests cover ingest-sequence deduplication, watermark boundaries, actual CSV headers, traffic counter behavior, vendor PRB normalization, incident thresholds and maintenance windows, sleeping-cell rules, incremental late-row equivalence to a full rerun, clean-state schema validation, and the API handover-reference contract (including error responses).

## Screenshots

<img width="1593" height="942" alt="image" src="https://github.com/user-attachments/assets/6a872520-3b57-457a-975d-e5980e3be80c" />

<img width="1599" height="737" alt="image" src="https://github.com/user-attachments/assets/f48eb71a-2fa5-4c99-ae62-ba6fbf7db428" />

<img width="1605" height="601" alt="image" src="https://github.com/user-attachments/assets/b5611ba1-a863-40f3-aa8d-284fa11e1aff" />

<img width="1621" height="754" alt="image" src="https://github.com/user-attachments/assets/ce9b67a5-cc7d-4b20-b8b8-a02594c495b5" />

## What was cut and limitations

- Persistent state and API outputs are JSON files, not a transactional database. The patch writes multiple artifacts locally; this exercise does not provide database transactions, backups, or concurrent-writer coordination.
- The compact clean state retains readings and metadata for incremental processing, so it is substantially larger than the summary files. The supplied generated state is about 18.6 MB.
- Incident and sleeping-cell thresholds are explicit exercise rules. The sleeping-cell heuristic compares two days only and is not a trained or validated production alarm model.
- The API currently returns the complete heatmap and chart data needed by the page. It does not provide pagination, authentication, authorization, or a production deployment configuration.
- The dashboard is designed for the supplied 48-hour, 480-cell exercise. It has no live streaming push channel; data refreshes when the page is loaded.
- No packaging, container, deployment, observability, or load-testing setup is included.
