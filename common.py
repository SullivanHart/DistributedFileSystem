
# Python common utilities for a distributed file system, including HTTP request handling, configuration constants, and helper functions.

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

# Sends an HTTP request to the specified URL with optional method, body, JSON data, headers, timeout, and retries. Returns the response status and raw data.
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

# Parses the JSON response from an HTTP request to the specified URL with optional method, JSON data, headers, timeout, and retries. Returns the parsed JSON object.
def req_json(url, method="GET", json_data=None, headers=None, timeout=45, retries=2):
    _, raw = req(url, method=method, json_data=json_data, timeout=timeout, retries=retries)
    return json.loads(raw) if raw else {}

# Handler class for HTTP requests, providing methods to read request bodies, send responses, and handle JSON data.
class Handler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    # Reads the request body based on the Content-Length header, returning the raw bytes.
    def read_body(self):
        n = int(self.headers.get("Content-Length", "0"))
        return self.rfile.read(n) if n > 0 else b""

    # Reads the request body and parses it as JSON, returning the resulting object or an empty dictionary if no body is present.
    def read_json(self):
        raw = self.read_body()
        return json.loads(raw) if raw else {}

    # Sends an HTTP response with the specified status code, data, and content type. Sets the Content-Length header and writes the data to the response body.
    def reply(self, code, data, ctype="application/octet-stream"):
        self.send_response(code)
        self.send_header("Content-Type", ctype)
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        if data:
            self.wfile.write(data)

    # Sends an HTTP response with the specified status code and a JSON-encoded object. Sets the Content-Type header to application/json and writes the JSON data to the response body.
    def reply_json(self, code, obj):
        self.reply(code, json.dumps(obj).encode(), "application/json")

    # Overrides the default attribute access to allow case-insensitive handling of HTTP method names (e.g., do_GET, do_POST). Raises an AttributeError for unknown attributes.
    def __getattr__(self, name):
        if name.startswith("do_") and not name.islower():
            return getattr(self, name.lower())
        raise AttributeError(name)

    # Overrides the default log_message method to suppress logging of HTTP requests, preventing output to stderr.
    def log_message(self, fmt, *args):
        pass
