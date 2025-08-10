#!/usr/bin/env bash
# Simple healthcheck endpoints using Python http.server
# Not used by Airflow, provided for completeness if needed.

set -euo pipefail

PORT=${PORT:-9000}

python - <<'PY'
import http.server, socketserver, os
PORT = int(os.getenv('PORT', '9000'))
class Handler(http.server.SimpleHTTPRequestHandler):
    def do_GET(self):
        if self.path == '/health':
            self.send_response(200)
            self.send_header('Content-Type', 'application/json')
            self.end_headers()
            self.wfile.write(b'{"status":"ok"}')
        else:
            self.send_response(404)
            self.end_headers()
with socketserver.TCPServer(("0.0.0.0", PORT), Handler) as httpd:
    httpd.serve_forever()
PY

