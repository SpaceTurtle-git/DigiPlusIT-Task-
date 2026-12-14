"""One command: build the outputs if needed, then serve the dashboard on :8000."""

import argparse
import os
import sys
from pathlib import Path

import uvicorn

from pipeline import runner


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--data-dir", default=".")
    parser.add_argument("--output-dir", default="output")
    parser.add_argument("--workers", type=int, default=4)
    parser.add_argument("--reprocess", action="store_true", help="rebuild outputs even if present")
    args = parser.parse_args()

    output_dir = Path(args.output_dir).resolve()
    required_outputs = (
        "summary.json",
        "incidents.json",
        "sleeping_cells.json",
        "heatmap.json",
        "cell_series.json",
        "clean_state.json",
    )
    if args.reprocess or any(not (output_dir / name).exists() for name in required_outputs):
        code = runner.main([
            "--data-dir", args.data_dir,
            "--output-dir", str(output_dir),
            "--workers", str(args.workers),
        ])
        if code:
            return code

    os.environ["NOC_OUTPUT_DIR"] = str(output_dir)
    uvicorn.run("api.server:app", host="0.0.0.0", port=8000, app_dir=str(Path(__file__).parent))
    return 0


if __name__ == "__main__":
    sys.exit(main())
