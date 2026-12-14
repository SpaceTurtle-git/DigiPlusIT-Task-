"""FastAPI app over the pipeline's JSON outputs."""

import json
import logging
import os
from collections.abc import Awaitable, Callable
from pathlib import Path
from typing import Any

from fastapi import FastAPI, HTTPException, Request, Response
from fastapi.responses import FileResponse, JSONResponse

import config

ROOT = Path(__file__).resolve().parent.parent
INDEX_HTML = ROOT / "web" / "index.html"
DEFAULT_OUTPUT_DIR = ROOT / "output"

app = FastAPI(title="NOC Night Shift Handover")


def with_ref(payload: Any) -> dict[str, Any]:
    """Every JSON document carries handover_ref at the top level."""
    body = payload if isinstance(payload, dict) else {"data": payload}
    return {**body, "handover_ref": config.HANDOVER_REF}


@app.middleware("http")
async def inject_handover_ref(
    request: Request, call_next: Callable[[Request], Awaitable[Response]]
) -> Response:
    """Applied to all JSON responses, including 404s, validation errors and crashes."""
    try:
        response = await call_next(request)
    except Exception:
        logging.exception("unhandled error on %s", request.url.path)
        return JSONResponse(with_ref({"detail": "Internal Server Error"}), status_code=500)

    if not response.headers.get("content-type", "").startswith("application/json"):
        return response
    raw = b"".join([chunk async for chunk in response.body_iterator])
    if not raw:  # HEAD requests
        return Response(status_code=response.status_code, headers=dict(response.headers))
    headers = {k: v for k, v in response.headers.items() if k.lower() != "content-length"}
    return JSONResponse(with_ref(json.loads(raw)), status_code=response.status_code, headers=headers)


def load_output(name: str) -> Any:
    output_dir = Path(os.environ.get("NOC_OUTPUT_DIR", DEFAULT_OUTPUT_DIR))
    path = output_dir / name
    try:
        return json.loads(path.read_text(encoding="utf-8"))
    except FileNotFoundError:
        raise HTTPException(503, f"{name} not found: run the pipeline first")


@app.get("/api/summary")
def summary() -> dict[str, Any]:
    return load_output("summary.json")


@app.get("/api/incidents")
def incidents(
    planned: bool | None = None,
    site_id: str | None = None,
    vendor: str | None = None,
    cluster: str | None = None,
) -> dict[str, Any]:
    filters = {"planned": planned, "site_id": site_id, "vendor": vendor, "cluster": cluster}
    rows = [
        row
        for row in load_output("incidents.json")
        if all(value is None or row[key] == value for key, value in filters.items())
    ]
    return {"count": len(rows), "incidents": rows}


@app.get("/api/sleeping-cells")
def sleeping_cells() -> dict[str, Any]:
    rows = load_output("sleeping_cells.json")
    return {"count": len(rows), "sleeping_cells": rows}


@app.get("/api/heatmap")
def heatmap() -> dict[str, Any]:
    return load_output("heatmap.json")


@app.get("/api/cells/{cell_id}")
def cell_detail(cell_id: str) -> dict[str, Any]:
    data = load_output("heatmap.json")
    for cell, grid in zip(data["cells"], data["grid"]):
        if cell["cell_id"] == cell_id:
            return {
                "cell": cell,
                "grid": grid,
                "series": load_output("cell_series.json").get(cell_id, {}),
                "incidents": [
                    incident
                    for incident in load_output("incidents.json")
                    if cell_id in incident["cells"]
                ],
                "sleeping": next(
                    (
                        suspect
                        for suspect in load_output("sleeping_cells.json")
                        if suspect["cell_id"] == cell_id
                    ),
                    None,
                ),
            }
    raise HTTPException(404, f"unknown cell: {cell_id}")


@app.get("/", include_in_schema=False)
def index() -> FileResponse:
    return FileResponse(INDEX_HTML)
