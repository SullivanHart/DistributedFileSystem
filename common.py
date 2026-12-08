import json
import os
import time
import urllib.error
import urllib.request
from http.server import BaseHTTPRequestHandler

MASTER_URL = os.getenv("MASTER_URL", "http://master:8000").rstrip("/")
REP_FACTOR = int(os.getenv("REPLICATION_FACTOR", "2"))
CHUNK_SIZE = int(os.getenv("CHUNK_SIZE", str(1024 * 1024)))
HB_INTERVAL = float(os.getenv("HEARTBEAT_INTERVAL", "2"))
HB_TIMEOUT = float(os.getenv("HEARTBEAT_TIMEOUT", "6"))
LEASE_TTL = float(os.getenv("LEASE_DURATION", "30"))


def req(url, method="GET", body=None, json_data=None, headers=None, timeout=45, retries=2):
    hdrs = dict(headers or {})
    if json_data is not None:
        body = json.dumps(json_data).encode()
        hdrs["Content-Type"] = "application/json"
    
    for attempt in range(retries + 1):
        try:
            r = urllib.request.Request(url, data=body, headers=hdrs, method=method)
            with urllib.request.urlopen(r, timeout=timeout) as resp:
                return resp.status, resp.read()
        except urllib.error.HTTPError:
            raise
        except OSError:
            if attempt >= retries:
                raise
            time.sleep(0.15 * (attempt + 1))

def req_json(url, method="GET", json_data=None, headers=None, timeout=45, retries=2):
    _, raw = req(url, method=method, json_data=json_data, timeout=timeout, retries=retries)
    return json.loads(raw) if raw else {}


class Handler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def read_body(self):
        n = int(self.headers.get("Content-Length", "0"))
        return self.rfile.read(n) if n > 0 else b""

    def read_json(self):
        raw = self.read_body()
        return json.loads(raw) if raw else {}

    def reply(self, code, data, ctype="application/octet-stream"):
        self.send_response(code)
        self.send_header("Content-Type", ctype)
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        if data:
            self.wfile.write(data)

    def reply_json(self, code, obj):
        self.reply(code, json.dumps(obj).encode(), "application/json")

    def __getattr__(self, name):
        if name.startswith("do_") and not name.islower():
            return getattr(self, name.lower())
        raise AttributeError(name)

    def log_message(self, fmt, *args):
        pass
