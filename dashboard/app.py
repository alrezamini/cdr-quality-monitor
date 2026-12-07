"""PLACEHOLDER dashboard.

This file shows the contract. The dashboard colleague replaces it.
Contract: listen on DASHBOARD_PORT and answer GET /health with status 200.
"""
import os
from http.server import BaseHTTPRequestHandler, HTTPServer

PORT = int(os.environ.get("DASHBOARD_PORT", "8050"))

PAGE = f"""<!DOCTYPE html>
<html><head><meta charset="utf-8"><title>Telecom dashboard (placeholder)</title></head>
<body>
<h1>Telecom dashboard: placeholder</h1>
<p>HDFS_URL = {os.environ.get("HDFS_URL", "")}</p>
<p>HDFS_CURATED_DIR = {os.environ.get("HDFS_CURATED_DIR", "")}</p>
<p>NameNode web UI = {os.environ.get("NAMENODE_WEB_URL", "")}</p>
</body></html>
"""


class Handler(BaseHTTPRequestHandler):
    def do_GET(self):  # noqa: N802 (name is set by the base class)
        if self.path == "/health":
            body, content_type = b"ok", "text/plain"
        else:
            body, content_type = PAGE.encode("utf-8"), "text/html; charset=utf-8"
        self.send_response(200)
        self.send_header("Content-Type", content_type)
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)


if __name__ == "__main__":
    print(f"PLACEHOLDER dashboard: listening on port {PORT}.")
    HTTPServer(("0.0.0.0", PORT), Handler).serve_forever()
