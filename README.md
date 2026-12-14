RECEIPT_PLACEHOLDER

# NOC Night Shift Handover (NOC-3910)

## Run

Save the three supplied CSVs (`kpi_5min.csv`, `cells.csv`, and `maintenance.csv`) in the project
root. They are ignored by Git. Then run these commands from the project root:

```bash
pip install -r requirements.txt
python run.py
```

The console is served at `http://localhost:8000`. The pipeline streams the KPI file in raw-line
batches into site-sharded worker processes and creates ignored JSON artifacts in `output/`.
To rebuild explicitly, use `python run.py --reprocess`. To run the measured 1-worker and 4-worker
comparison, including traced peak memory, use:

```bash
python -m pipeline.runner --benchmark
```

## Results from the supplied dataset

279,184 source rows become 273,721 clean readings after deduplication; no rows exceed the two-hour
watermark. Total traffic is 62,794.96 GB, mean PRB is 42.00%, and the pipeline finds 20 unplanned
and 5 planned site incidents. The sleeping-cell suspects are `MH1262-3`, `MH2793-3`, `MH6295-2`,
`MH6903-1`, and `MH8107-2`.

## Data dictionary discrepancy

The supplied dictionary says BRAVO reports PRB as a 0–1 ratio. The CSV values show that **CHARLIE**
uses the 0–1 ratio; **ALPHA and BRAVO report 0–100 percentages**. For example, CHARLIE has a raw
maximum of `0.995` across 49,311 samples (42.13% normalized mean), while BRAVO reaches `99.5`
across 105,338 samples (42.06% mean). The pipeline multiplies only CHARLIE values by 100.
Maintenance start and end timestamps are IST; the pipeline subtracts 05:30 before comparing them
with UTC incidents.

## Architecture

The reader streams raw CSV lines in bounded batches and assigns each site's cells to the same
worker. Workers parse rows, deduplicate each cell/interval by the highest `ingest_seq`, and apply a
two-hour lateness window before computing traffic and detections. The input's maximum observed
arrival lag is 6,900 seconds, so the supplied feed loses no valid rows to that window. The benchmark
uses `tracemalloc` in the coordinator and workers; reported memory is the sum of their individual
peak traced Python allocations, not operating-system RSS.

## Benchmark

Measured locally on the supplied 279,184-row feed with `tracemalloc` enabled; wall time includes
worker startup and analysis. Benchmark execution also checks that all summary metrics match between
worker counts.

| Workers | Seconds | Rows/sec | Peak traced memory |
|---:|---:|---:|---:|
| 1 | 14.720 | 18,966 | 99.71 MB |
| 4 | 9.090 | 30,715 | 95.35 MB |

## What was cut / trade-offs

- Results are written as compact JSON artifacts instead of a database such as Postgres or
  TimescaleDB. This keeps the assessment self-contained and makes a fresh run simple.
- The console is one HTML file using Tailwind and Chart.js CDNs instead of a React/Vite build.
- Sleeping-cell detection uses a fixed 60-minute silent streak and a Day 1 same-time baseline
  above 50 MB per 5 minutes with at least 5 average RRC connections. It is a transparent heuristic
  tuned for this two-day exercise, not a general production alarm model.
- The heatmap and per-cell history are precomputed in JSON for quick reads; a production console
  would page and cache time ranges instead of returning the full 48-hour grid at once.

## Layout

| Path | Role |
|---|---|
| `config.py` | CSV headers, thresholds, and feed parameters |
| `pipeline/runner.py` | Bounded streaming reader, worker shards, JSON artifacts |
| `detection/rules.py` | Deduplication, traffic, incident, and sleeping-cell rules |
| `api/server.py` | API and `handover_ref` response contract |
| `web/index.html` | Live operations console |
