# Stateless read-only HTTP API over the ClickHouse FINAL views.
# Endpoints: /health, /metrics, /alerts. Standard library only.
import base64
import json
import os
import re
import urllib.error
import urllib.parse
import urllib.request
from datetime import datetime, timezone
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

CH_URL = os.environ.get("CLICKHOUSE_URL", "http://clickhouse:8123")
CH_USER = os.environ.get("CLICKHOUSE_USER", "cdr_demo_reader")
CH_PASSWORD = os.environ.get("CLICKHOUSE_PASSWORD", "")
CH_DATABASE = os.environ.get("CLICKHOUSE_DATABASE", "default")
PORT = int(os.environ.get("API_PORT", "8000"))
MAX_LIMIT = 10000
ID_RE = re.compile(r"^[A-Za-z0-9_-]{1,32}$")

METRICS_SQL = """
SELECT cell_id, region_id, window_start,
       completed_calls, dropped_calls, failed_calls,
       completed_calls + dropped_calls + failed_calls AS total_calls,
       if(completed_calls + dropped_calls = 0, NULL,
          round(100 * dropped_calls / (completed_calls + dropped_calls), 2)) AS drop_rate_pct,
       technology, latency_ms, dl_mbps, utilization_pct, rsrp_dbm, source
FROM cdr_metrics_final
WHERE {where}
ORDER BY window_start, cell_id
LIMIT {{limit:UInt32}}
"""

ALERTS_SQL = """
SELECT a.cell_id AS cell_id, a.region_id AS region_id, a.window_start AS window_start,
       m.completed_calls + m.dropped_calls AS established_calls, m.dropped_calls AS dropped_calls,
       round(100 * m.dropped_calls / (m.completed_calls + m.dropped_calls), 2) AS drop_rate_pct
FROM cdr_alert_windows AS a
INNER JOIN cdr_metrics_final AS m ON a.cell_id = m.cell_id AND a.window_start = m.window_start
WHERE {where}
ORDER BY window_start, cell_id
LIMIT {{limit:UInt32}}
"""


class BadRequest(Exception):
    pass


def parse_time(value, name):
    """Parse ISO-8601 into a naive UTC string for ClickHouse."""
    try:
        moment = datetime.fromisoformat(value.replace("Z", "+00:00"))
    except ValueError:
        raise BadRequest(f"{name} must be ISO-8601, e.g. 2026-01-01T00:05:00Z")
    if moment.tzinfo is None:
        moment = moment.replace(tzinfo=timezone.utc)
    return moment.astimezone(timezone.utc).strftime("%Y-%m-%d %H:%M:%S")


def build_filter(query, prefix=""):
    """Turn query args into a WHERE clause and ClickHouse params. Values never enter SQL text."""
    args = {k: v[-1] for k, v in urllib.parse.parse_qs(query).items()}
    unknown = set(args) - {"region", "cell", "from", "to", "limit"}
    if unknown:
        raise BadRequest(f"unknown parameter: {sorted(unknown)[0]}")
    where, params = ["1"], {}
    for arg, column in (("region", "region_id"), ("cell", "cell_id")):
        if arg in args:
            values = [v for v in args[arg].split(",") if v]
            if not values or not all(ID_RE.match(v) for v in values):
                raise BadRequest(f"{arg} must be IDs like R1 or CELL0002, comma separated")
            where.append(f"{prefix}{column} IN {{{arg}:Array(String)}}")
            params[arg] = "[" + ",".join(f"'{v}'" for v in values) + "]"
    if "from" in args:
        where.append(f"{prefix}window_start >= {{t_from:DateTime('UTC')}}")
        params["t_from"] = parse_time(args["from"], "from")
    if "to" in args:
        where.append(f"{prefix}window_start < {{t_to:DateTime('UTC')}}")
        params["t_to"] = parse_time(args["to"], "to")
    if "t_from" in params and "t_to" in params and params["t_from"] >= params["t_to"]:
        raise BadRequest("from must be before to")
    try:
        limit = int(args.get("limit", 1000))
    except ValueError:
        raise BadRequest("limit must be an integer")
    if not 1 <= limit <= MAX_LIMIT:
        raise BadRequest(f"limit must be between 1 and {MAX_LIMIT}")
    params["limit"] = str(limit)
    return " AND ".join(where), params


def clickhouse(sql, params=None):
    """Run one read-only query over the ClickHouse HTTP interface and return rows."""
    query = {"database": CH_DATABASE, "default_format": "JSON",
             "date_time_output_format": "iso", "output_format_json_quote_64bit_integers": "0"}
    query.update({f"param_{k}": v for k, v in (params or {}).items()})
    request = urllib.request.Request(
        f"{CH_URL}/?{urllib.parse.urlencode(query)}", data=sql.encode(), method="POST")
    token = base64.b64encode(f"{CH_USER}:{CH_PASSWORD}".encode()).decode()
    request.add_header("Authorization", f"Basic {token}")
    with urllib.request.urlopen(request, timeout=10) as response:
        return json.load(response)["data"]


class Handler(BaseHTTPRequestHandler):
    server_version = "cdr-api"

    def send_json(self, status, body):
        data = json.dumps(body).encode()
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)

    def do_GET(self):
        url = urllib.parse.urlsplit(self.path)
        try:
            if url.path == "/health":
                try:
                    clickhouse("SELECT 1 AS ok")
                except (urllib.error.URLError, OSError) as error:
                    return self.send_json(503, {"status": "error", "clickhouse": str(error)})
                return self.send_json(200, {"status": "ok", "clickhouse": "ok"})
            if url.path in ("/metrics", "/alerts"):
                if url.path == "/metrics":
                    where, params = build_filter(url.query)
                    rows = clickhouse(METRICS_SQL.format(where=where), params)
                else:
                    where, params = build_filter(url.query, prefix="a.")
                    rows = clickhouse(ALERTS_SQL.format(where=where), params)
                return self.send_json(200, {"count": len(rows), "rows": rows})
            return self.send_json(404, {"error": "use /health, /metrics or /alerts"})
        except BadRequest as error:
            return self.send_json(400, {"error": str(error)})
        except (urllib.error.URLError, OSError) as error:
            self.log_error("clickhouse error: %s", error)
            return self.send_json(502, {"error": "clickhouse query failed"})


if __name__ == "__main__":
    print(f"cdr-api listening on :{PORT}, clickhouse {CH_URL}", flush=True)
    ThreadingHTTPServer(("0.0.0.0", PORT), Handler).serve_forever()
