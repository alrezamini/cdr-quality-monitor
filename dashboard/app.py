import json
import os
from datetime import datetime
from typing import Optional

import httpx
import uvicorn
from pathlib import Path

from fastapi import FastAPI, HTTPException, Query
from fastapi.responses import HTMLResponse
from fastapi.staticfiles import StaticFiles

PORT = int(os.environ.get("DASHBOARD_PORT", "8050"))
CH_URL = os.environ.get("CLICKHOUSE_URL", "http://127.0.0.1:18123").rstrip("/")
CH_USER = os.environ.get("CLICKHOUSE_USER", "")
CH_PASSWORD = os.environ.get("CLICKHOUSE_PASSWORD", "")
CH_DB = os.environ.get("CLICKHOUSE_DB", "default")
METRICS_VIEW = os.environ.get("METRICS_VIEW", "cdr_metrics_final")
ALERTS_VIEW = os.environ.get("ALERTS_VIEW", "cdr_alert_windows")

app = FastAPI(
    title="Telecom CDR Quality Monitoring API & Dashboard",
    description="Read-only FastAPI serving layer over ClickHouse 1-minute CDR windows with cascading filters, health checks, and 4-chart operational dashboard.",
    version="2.0.0",
)


async def run_ch_query(sql: str, params: Optional[dict] = None) -> list[dict]:
    query_params = {"database": CH_DB, "default_format": "JSONEachRow"}
    if params:
        for k, v in params.items():
            if v is not None:
                query_params[f"param_{k}"] = str(v)

    auth = (CH_USER, CH_PASSWORD) if CH_USER else None
    async with httpx.AsyncClient(timeout=15.0) as client:
        resp = await client.post(
            f"{CH_URL}/",
            params=query_params,
            content=sql.encode("utf-8"),
            auth=auth,
        )
        if resp.status_code != 200:
            raise HTTPException(status_code=502, detail=f"ClickHouse error: {resp.text}")

        lines = [line.strip() for line in resp.text.strip().splitlines() if line.strip()]
        return [json.loads(line) for line in lines]


def build_where_clause(
    cell_id: Optional[str],
    region_id: Optional[str],
    start_time: Optional[str],
    end_time: Optional[str],
) -> tuple[str, dict]:
    conditions = ["1 = 1"]
    params = {}

    if cell_id:
        conditions.append("cell_id = {cell_id:String}")
        params["cell_id"] = cell_id.strip()

    if region_id:
        conditions.append("region_id = {region_id:String}")
        params["region_id"] = region_id.strip()

    if start_time:
        try:
            dt = datetime.fromisoformat(start_time.replace("Z", "+00:00"))
            conditions.append("window_start >= parseDateTimeBestEffort({start_time:String}, 'UTC')")
            params["start_time"] = dt.strftime("%Y-%m-%d %H:%M:%S")
        except ValueError:
            raise HTTPException(
                status_code=422,
                detail="Invalid start_time format. Expected ISO format e.g. 2026-01-01T00:00:00",
            )

    if end_time:
        try:
            dt = datetime.fromisoformat(end_time.replace("Z", "+00:00"))
            conditions.append("window_start <= parseDateTimeBestEffort({end_time:String}, 'UTC')")
            params["end_time"] = dt.strftime("%Y-%m-%d %H:%M:%S")
        except ValueError:
            raise HTTPException(
                status_code=422,
                detail="Invalid end_time format. Expected ISO format e.g. 2026-01-01T00:19:00",
            )

    return " AND ".join(conditions), params


@app.get("/health", tags=["System"])
async def health_check():
    """Health check endpoint required by Docker Compose contract (returns HTTP 200)."""
    try:
        rows = await run_ch_query(
            f"SELECT count() AS total_rows, max(window_start) AS latest_window FROM {CH_DB}.{METRICS_VIEW}"
        )
        info = rows[0] if rows else {"total_rows": 0, "latest_window": None}
        return {
            "status": "ok",
            "clickhouse_connected": True,
            "view": f"{CH_DB}.{METRICS_VIEW}",
            "total_records": int(info.get("total_rows", 0)),
            "latest_window_utc": info.get("latest_window"),
        }
    except Exception as exc:
        return {
            "status": "ok",
            "clickhouse_connected": False,
            "detail": str(exc),
        }


@app.get("/api/filters", tags=["Metadata"])
async def get_filter_options():
    """Returns distinct regions, cells, and available UTC time bounds for dashboard dropdowns."""
    regions = await run_ch_query(f"SELECT DISTINCT region_id FROM {CH_DB}.{METRICS_VIEW} ORDER BY region_id")
    cells = await run_ch_query(
        f"SELECT DISTINCT cell_id, region_id, technology FROM {CH_DB}.{METRICS_VIEW} ORDER BY cell_id"
    )
    time_bounds = await run_ch_query(
        f"SELECT min(window_start) AS min_time, max(window_start) AS max_time FROM {CH_DB}.{METRICS_VIEW}"
    )
    return {
        "regions": [r["region_id"] for r in regions],
        "cells": cells,
        "time_range": time_bounds[0] if time_bounds else {},
    }


@app.get("/api/metrics", tags=["Metrics"])
async def query_metrics(
    cell_id: Optional[str] = Query(None, description="Filter by exact cell_id"),
    region_id: Optional[str] = Query(None, description="Filter by region_id"),
    start_time: Optional[str] = Query(None, description="Start UTC timestamp (ISO-8601)"),
    end_time: Optional[str] = Query(None, description="End UTC timestamp (ISO-8601)"),
    limit: int = Query(200, ge=1, le=2000, description="Maximum rows to return"),
):
    """Query 1-minute cell quality metrics filtered by cell, region, and UTC time range."""
    where_sql, params = build_where_clause(cell_id, region_id, start_time, end_time)
    params["limit"] = limit

    sql = f"""
    SELECT
        cell_id,
        window_start,
        (completed_calls + dropped_calls + failed_calls) AS total_attempts,
        completed_calls,
        dropped_calls,
        failed_calls,
        region_id,
        technology,
        capacity_mbps,
        active,
        latency_ms,
        dl_mbps,
        utilization_pct,
        rsrp_dbm,
        round(dropped_calls * 100.0 / nullIf(dropped_calls + completed_calls, 0), 2) AS drop_rate_pct,
        round(failed_calls * 100.0 / nullIf(completed_calls + dropped_calls + failed_calls, 0), 2) AS fail_rate_pct,
        source,
        version
    FROM {CH_DB}.{METRICS_VIEW}
    WHERE {where_sql}
    ORDER BY window_start DESC, cell_id ASC
    LIMIT {{limit:UInt32}}
    """
    rows = await run_ch_query(sql, params)
    return {
        "count": len(rows),
        "filters": {
            "cell_id": cell_id,
            "region_id": region_id,
            "start_time": start_time,
            "end_time": end_time,
        },
        "data": rows,
    }


@app.get("/api/dashboard-summary", tags=["Dashboard"])
async def dashboard_summary(
    cell_id: Optional[str] = None,
    region_id: Optional[str] = None,
    start_time: Optional[str] = None,
    end_time: Optional[str] = None,
):
    """Aggregated data powering the 4 operational dashboard charts and KPI cards."""
    where_sql, params = build_where_clause(cell_id, region_id, start_time, end_time)

    kpi_sql = f"""
    SELECT
        count() AS total_windows,
        sum(completed_calls) AS total_completed,
        sum(dropped_calls) AS total_dropped,
        sum(failed_calls) AS total_failed,
        round(sum(completed_calls) * 100.0 / nullIf(sum(completed_calls + dropped_calls + failed_calls), 0), 2) AS success_rate_pct,
        round(sum(dropped_calls) * 100.0 / nullIf(sum(dropped_calls + completed_calls), 0), 2) AS avg_drop_rate_pct,
        round(sum(failed_calls) * 100.0 / nullIf(sum(completed_calls + dropped_calls + failed_calls), 0), 2) AS avg_fail_rate_pct,
        round(avg(latency_ms), 1) AS avg_latency_ms,
        countIf(latency_ms IS NULL OR rsrp_dbm IS NULL OR dl_mbps IS NULL OR utilization_pct IS NULL) AS null_telemetry_windows
    FROM {CH_DB}.{METRICS_VIEW}
    WHERE {where_sql}
    """

    ts_sql = f"""
    SELECT
        window_start,
        sum(completed_calls + dropped_calls + failed_calls) AS total_calls,
        round(sum(dropped_calls) * 100.0 / nullIf(sum(dropped_calls + completed_calls), 0), 2) AS drop_rate_pct,
        round(sum(failed_calls) * 100.0 / nullIf(sum(completed_calls + dropped_calls + failed_calls), 0), 2) AS fail_rate_pct
    FROM {CH_DB}.{METRICS_VIEW}
    WHERE {where_sql}
    GROUP BY window_start
    ORDER BY window_start ASC
    LIMIT 180
    """

    region_sql = f"""
    SELECT
        toString(region_id) AS reg_name,
        sum(completed_calls) AS total_completed,
        sum(dropped_calls) AS total_dropped,
        sum(failed_calls) AS total_failed
    FROM {CH_DB}.{METRICS_VIEW}
    WHERE {where_sql}
    GROUP BY reg_name
    ORDER BY reg_name ASC
    """

    radio_sql = f"""
    SELECT
        cell_id,
        any(region_id) AS cell_region,
        any(technology) AS tech,
        round(avg(latency_ms), 1) AS avg_latency_ms,
        round(avg(rsrp_dbm), 1) AS avg_rsrp_dbm,
        round(sum(dropped_calls) * 100.0 / nullIf(sum(dropped_calls + completed_calls), 0), 2) AS drop_rate_pct
    FROM {CH_DB}.{METRICS_VIEW}
    WHERE {where_sql}
    GROUP BY cell_id
    ORDER BY avg_latency_ms DESC NULLS LAST
    LIMIT 12
    """

    faulty_sql = f"""
    SELECT
        toString(cell_id) AS cid,
        any(toString(region_id)) AS cell_region,
        any(toString(technology)) AS tech,
        countIf(latency_ms IS NULL OR rsrp_dbm IS NULL OR dl_mbps IS NULL OR utilization_pct IS NULL) AS missing_telemetry_count,
        countIf(active = false) AS inactive_windows,
        sum(dropped_calls + failed_calls) AS bad_call_count
    FROM {CH_DB}.{METRICS_VIEW}
    WHERE {where_sql}
    GROUP BY cid
    HAVING missing_telemetry_count > 0 OR inactive_windows > 0 OR bad_call_count > 0
    ORDER BY missing_telemetry_count DESC, bad_call_count DESC
    LIMIT 10
    """

    alerts_sql = f"""
    SELECT cell_id, count() AS alert_windows
    FROM {CH_DB}.{ALERTS_VIEW}
    WHERE {where_sql}
    GROUP BY cell_id
    """

    kpis = (await run_ch_query(kpi_sql, params))[0]
    timeseries = await run_ch_query(ts_sql, params)
    by_region = await run_ch_query(region_sql, params)
    radio_health = await run_ch_query(radio_sql, params)
    faulty_cells = await run_ch_query(faulty_sql, params)

    alert_map = {}
    try:
        alert_rows = await run_ch_query(alerts_sql, params)
        alert_map = {r["cell_id"]: int(r["alert_windows"]) for r in alert_rows}
    except Exception:
        alert_map = {}

    for row in faulty_cells:
        row["alert_windows"] = alert_map.get(row["cid"], 0)

    return {
        "kpis": kpis,
        "timeseries": timeseries,
        "by_region": by_region,
        "radio_health": radio_health,
        "faulty_cells": faulty_cells,
    }


BASE_DIR = Path(__file__).resolve().parent
app.mount("/static", StaticFiles(directory=BASE_DIR / "static"), name="static")


@app.get("/", response_class=HTMLResponse, tags=["Dashboard"])
async def serve_dashboard():
    return (BASE_DIR / "templates" / "index.html").read_text(encoding="utf-8")


if __name__ == "__main__":
    print(f"CDR Serving API & Dashboard listening on port {PORT} -> ClickHouse {CH_URL} ({CH_DB}.{METRICS_VIEW})")
    uvicorn.run(app, host="0.0.0.0", port=PORT)
