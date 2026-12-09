
# Python implemention of a chunk server for a distributed file system.

import hashlib
import os
import threading
import time
import urllib.error
from http.server import ThreadingHTTPServer

from common import CHUNK_SIZE, HB_INTERVAL, MASTER_URL, Handler, req, req_json

NODE_ID = os.getenv("NODE_ID", os.getenv("HOSTNAME", "chunk"))
NODE_HOST = os.getenv("NODE_HOST", NODE_ID)
NODE_PORT = int(os.getenv("NODE_PORT", "8000"))
DATA_DIR = os.getenv("DATA_DIR", "/data")
os.makedirs(DATA_DIR, exist_ok=True)

locks = {}

# Returns the path to the chunk file for a given chunk ID.
def chunk_path(cid):
    return os.path.join(DATA_DIR, os.path.basename(cid))

# Returns the path to the checksum file for a given chunk ID.
def next_hop(hdr):
    peers = [p.strip() for p in (hdr or "").split(",") if p.strip()]
    return (peers[0], ",".join(peers[1:])) if peers else (None, "")

# Writes the SHA-256 checksum to a .sha256 file for a given chunk ID.
def write_checksum(cid, sha_hex):
    with open(chunk_path(f"{cid}.sha256"), "w", encoding="utf-8") as f:
        f.write(sha_hex)

# Heartbeat loop that periodically sends the list of chunk IDs to the master server.
def heartbeat_loop():
    addr = f"{NODE_HOST}:{NODE_PORT}"
    while True:
        try:
            cids = [f for f in os.listdir(DATA_DIR) if not f.startswith(".") and not f.endswith(".sha256")]
            req_json(f"{MASTER_URL}/heartbeat", method="POST", json_data={"node_id": NODE_ID, "addr": addr, "chunks": cids}, timeout=5)
        except Exception as e:
            print(f"[{NODE_ID}] hb error: {e}", flush=True)
        time.sleep(HB_INTERVAL)

# ChunkHandler class that handles HTTP requests for chunk operations.
class ChunkHandler(Handler):

    # Handles GET requests to retrieve a chunk by its ID.
    def do_get(self):
        if not self.path.startswith("/chunk/"):
            self.reply_json(404, {"error": "not found"})
            return
        cid = self.path[7:]
        p = chunk_path(cid)
        if not os.path.exists(p):
            self.reply_json(404, {"error": "missing"})
            return
        with locks.setdefault(cid, threading.Lock()):
            with open(p, "rb") as f:
                data = f.read()
            sha_file = chunk_path(f"{cid}.sha256")
            if os.path.exists(sha_file):
                with open(sha_file, "r", encoding="utf-8") as sf:
                    expected_sha = sf.read().strip()
                if hashlib.sha256(data).hexdigest() != expected_sha:
                    self.reply_json(500, {"error": "checksum_mismatch"})
                    return

        self.reply(200, data)

    # Handles PUT requests to store a chunk by its ID, with optional replication to other nodes.
    def do_put(self):
        if not self.path.startswith("/chunk/"):
            self.reply_json(404, {"error": "not found"})
            return
        cid = self.path[7:]
        data = self.read_body()
        actual_sha = hashlib.sha256(data).hexdigest()
        expected_sha = self.headers.get("X-Checksum")

        if expected_sha and actual_sha != expected_sha:
            self.reply_json(400, {"error": "checksum_mismatch", "expected": expected_sha, "actual": actual_sha})
            return
        
        nxt, rest = next_hop(self.headers.get("X-Replicas"))

        with locks.setdefault(cid, threading.Lock()):
            tmp = chunk_path(f".tmp_{cid}_{threading.get_ident()}")
            with open(tmp, "wb") as f:
                f.write(data)
            os.replace(tmp, chunk_path(cid))
            write_checksum(cid, actual_sha)

        if nxt:
            hdrs = {"X-Checksum": actual_sha}
            if rest:
                hdrs["X-Replicas"] = rest
            try:
                req(f"http://{nxt}/chunk/{cid}", method="PUT", body=data, headers=hdrs)
            except (urllib.error.HTTPError, OSError) as e:
                self.reply_json(502, {"error": str(e)})
                return

        self.reply_json(200, {"ok": True, "size": len(data), "checksum": actual_sha})

    # Handles POST requests for chunk replication and appending data to a chunk.
    def do_post(self):
        if self.path == "/replicate":
            body = self.read_json()
            cid = body["chunk_id"]
            p = chunk_path(cid)
            if not os.path.exists(p):
                self.reply_json(404, {"error": "missing"})
                return
            with locks.setdefault(cid, threading.Lock()):
                with open(p, "rb") as f:
                    data = f.read()
            sha = hashlib.sha256(data).hexdigest()
            req(f"http://{body['target']}/chunk/{cid}", method="PUT", body=data, headers={"X-Checksum": sha})
            self.reply_json(200, {"ok": True})
            return

        if self.path.startswith("/chunk/") and self.path.endswith("/append"):
            cid = self.path[7:-7]
            data = self.read_body()
            nxt, rest = next_hop(self.headers.get("X-Replicas"))
            off_hdr = self.headers.get("X-Offset")
            lease_exp = self.headers.get("X-Lease-Expiry")
            p = chunk_path(cid)

            with locks.setdefault(cid, threading.Lock()):
                if off_hdr is None:
                    if lease_exp is not None and time.time() > float(lease_exp):
                        self.reply_json(403, {"error": "lease_expired"})
                        return
                    offset = os.path.getsize(p) if os.path.exists(p) else 0
                    if offset + len(data) > CHUNK_SIZE:
                        self.reply_json(409, {"error": "chunk_full", "offset": offset})
                        return
                else:
                    offset = int(off_hdr)

                with open(p, "r+b" if os.path.exists(p) else "wb") as f:
                    f.seek(offset)
                    f.write(data)

                with open(p, "rb") as f:
                    write_checksum(cid, hashlib.sha256(f.read()).hexdigest())

            if nxt:
                hdrs = {"X-Offset": str(offset)}
                if rest:
                    hdrs["X-Replicas"] = rest
                try:
                    req(f"http://{nxt}/chunk/{cid}/append", method="POST", body=data, headers=hdrs)
                except (urllib.error.HTTPError, OSError) as e:
                    self.reply_json(502, {"error": str(e)})
                    return

            self.reply_json(200, {"ok": True, "offset": offset, "length": len(data)})
            return

        self.reply_json(404, {"error": "not found"})

    # Handles DELETE requests to remove a chunk by its ID.
    def do_delete(self):
        if not self.path.startswith("/chunk/"):
            self.reply_json(404, {"error": "not found"})
            return
        cid = self.path[7:]
        p = chunk_path(cid)
        with locks.setdefault(cid, threading.Lock()):
            if os.path.exists(p):
                os.remove(p)
            sha_file = chunk_path(f"{cid}.sha256")
            if os.path.exists(sha_file):
                os.remove(sha_file)
        locks.pop(cid, None)
        self.reply_json(200, {"ok": True})


if __name__ == "__main__":
    threading.Thread(target=heartbeat_loop, daemon=True).start()
    ThreadingHTTPServer(("0.0.0.0", NODE_PORT), ChunkHandler).serve_forever()
