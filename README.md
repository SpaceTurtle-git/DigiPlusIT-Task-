RECEIPT_PLACEHOLDER

# NOC Night Shift Handover (NOC-3910)

## Run

Place `kpi_5min.csv`, `cells.csv`, and `maintenance.csv` in this folder, then run:

```bash
pip install -r requirements.txt
python run.py
```

The console is served at `http://localhost:8000`. The pipeline streams the KPI file in raw-line
batches into site-sharded worker processes and creates ignored JSON artifacts in `output/`.
To rebuild explicitly, use `python run.py --reprocess`. To run the measured 1-worker and 4-worker
comparison, use `python -m pipeline.runner --benchmark`.

## Results from the supplied dataset

279,184 source rows become 273,721 clean readings after deduplication; no rows exceed the two-hour
watermark. Total traffic is 62,794.96 GB, mean PRB is 42.00%, and the pipeline finds 20 unplanned
and 5 planned site incidents. The sleeping-cell suspects are `MH1262-3`, `MH2793-3`, `MH6295-2`,
`MH6903-1`, and `MH8107-2`.

## Data dictionary discrepancy

The supplied dictionary says BRAVO reports PRB as a 0–1 ratio. The CSV values show that **CHARLIE**
uses the 0–1 ratio; **ALPHA and BRAVO report 0–100 percentages**. The pipeline multiplies only
CHARLIE values by 100. Maintenance start and end timestamps are IST; the pipeline subtracts
05:30 before comparing them with UTC incidents.

## Benchmark

Measured locally on the supplied 279,184-row feed; wall time includes worker startup and analysis.

| Workers | Seconds | Rows/sec |
|---:|---:|---:|
| 1 | 3.340 | 83,587 |
| 4 | 1.720 | 162,297 |

## What we cut / trade-offs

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
