
# Python implemention of a master server for a distributed file system that manages metadata, chunk allocation, and replication.

import json
import os
import threading
import time
import urllib.parse
import uuid
from http.server import ThreadingHTTPServer

from common import CHUNK_SIZE, HB_INTERVAL, HB_TIMEOUT, LEASE_TTL, REP_FACTOR, Handler, req, req_json

STATE_FILE = os.getenv("STATE_FILE", "/data/master_state.json")

lock = threading.RLock()
nodes = {}   # node_id -> {addr, last_seen, alive, chunks}
files = {}   # filename -> [chunk_id, ...]
chunks = {}  # chunk_id -> {replicas: set, primary, lease_expiry}

REQUIRED_FIELDS = {
    "/heartbeat": ("node_id", "addr"),
    "/files/create": ("name",),
    "/files/append": ("name",),
}

# Saves the current state of the master server, including files and chunks, to a JSON file specified by STATE_FILE. Creates the directory if it does not exist and writes the state atomically using a temporary file.
def save_state():
    state_dir = os.path.dirname(STATE_FILE)
    if state_dir:
        os.makedirs(state_dir, exist_ok=True)
    snapshot = {
        "files": files,
        "chunks": {
            cid: {
                "replicas": sorted(meta["replicas"]),
                "primary": meta["primary"],
                "lease_expiry": meta["lease_expiry"],
            }
            for cid, meta in chunks.items()
        },
    }
    tmp = f"{STATE_FILE}.tmp_{threading.get_ident()}"
    with open(tmp, "w") as f:
        json.dump(snapshot, f)
    os.replace(tmp, STATE_FILE)

# Loads the state of the master server from a JSON file specified by STATE_FILE. If the file does not exist, it does nothing. If the file exists, it reads the JSON data and updates the in-memory files and chunks dictionaries accordingly. If an error occurs during loading, it prints an error message.
def load_state():
    if not os.path.exists(STATE_FILE):
        return
    try:
        with open(STATE_FILE, "r", encoding="utf-8") as f:
            snapshot = json.load(f)
        with lock:
            files.clear()
            files.update(snapshot.get("files", {}))
            chunks.clear()
            for cid, meta in snapshot.get("chunks", {}).items():
                chunks[cid] = {
                    "replicas": set(meta.get("replicas", [])),
                    "primary": meta.get("primary"),
                    "lease_expiry": meta.get("lease_expiry", 0) or 0,
                }
    except Exception as e:
        print(f"failed to load state: {e}", flush=True)

# Returns a sorted list of alive node IDs, optionally excluding specified node IDs. The nodes are sorted first by the number of chunks they hold and then by their node ID.
def alive_nodes(exclude=()):
    return sorted(
        (nid for nid, n in nodes.items() if n["alive"] and nid not in exclude),
        key=lambda nid: (len(nodes[nid]["chunks"]), nid),
    )

# Allocates a new chunk by selecting a set of alive nodes as replicas, generating a unique chunk ID, and updating the in-memory chunks and nodes dictionaries. Returns a dictionary containing the chunk ID, primary node address, replica addresses, and lease expiry time.
def alloc_chunk():
    reps = alive_nodes()[:REP_FACTOR]
    if not reps:
        raise RuntimeError("no alive chunk servers")
    cid = uuid.uuid4().hex
    primary = reps[0]
    exp = time.time() + LEASE_TTL
    chunks[cid] = {"replicas": set(reps), "primary": primary, "lease_expiry": exp}
    for nid in reps:
        nodes[nid]["chunks"].add(cid)
    return {
        "chunk_id": cid,
        "primary": nodes[primary]["addr"],
        "replicas": [nodes[nid]["addr"] for nid in reps],
        "lease_expiry": exp,
    }

# Deletes the specified chunks by removing their metadata from the in-memory chunks and nodes dictionaries, 
# and then asynchronously sends HTTP DELETE requests to the alive nodes that hold the replicas of those chunks. 
# The deletion is performed in a separate thread to avoid blocking the main execution flow.
def delete_chunk(cids):
    delete_targets = []
    with lock:
        for cid in cids:
            meta = chunks.pop(cid, None)
            if not meta:
                continue
            for nid in meta["replicas"]:
                if nid in nodes:
                    nodes[nid]["chunks"].discard(cid)
                    if nodes[nid]["alive"]:
                        delete_targets.append((nodes[nid]["addr"], cid))
        save_state()

    def _cleanup():
        for addr, cid, in delete_targets:
            try:
                req(f"http://{addr}/chunk/{cid}", method="DELETE", timeout=5)
            except Exception as e:
                print(f"delete error {cid[:8]} on {addr} failed: {e}", flush=True)

    if delete_targets:
        threading.Thread(target=_cleanup, daemon=True).start()

# Heartbeat monitoring loop that periodically checks the status of nodes and chunks, updating their alive status and re-replicating under-replicated chunks as needed. 
# It runs in a separate thread and performs the following tasks:
# 1. Checks for nodes that have not sent a heartbeat within the HB_TIMEOUT period and marks them as dead.
# 2. For each chunk, checks if the primary node is still alive and updates the primary and lease expiry if necessary.
# 3. Identifies under-replicated chunks and initiates replication to additional alive nodes to maintain the desired replication factor (REP_FACTOR).
def monitor_loop():
    while True:
        time.sleep(HB_INTERVAL)
        now = time.time()
        tasks = []
        state_changed = False
        with lock:
            for nid, n in nodes.items():
                if n["alive"] and now - n["last_seen"] > HB_TIMEOUT:
                    n["alive"] = False
                    print(f"node dead: {nid}", flush=True)

            for cid, meta in chunks.items():
                up = [nid for nid in meta["replicas"] if nodes.get(nid, {}).get("alive")]
                if meta["primary"] not in up and meta["lease_expiry"] > 0:
                    meta["primary"] = up[0] if up else None
                    meta["lease_expiry"] = 0
                    state_changed = True
                if 0 < len(up) < REP_FACTOR:
                    targets = alive_nodes(exclude=set(up))[: REP_FACTOR - len(up)]
                    for dst in targets:
                        tasks.append((cid, nodes[up[0]]["addr"], dst, nodes[dst]["addr"]))
            if state_changed:
                save_state()

        for cid, src_addr, dst, dst_addr in tasks:
            try:
                req_json(f"http://{src_addr}/replicate", method="POST", json_data={"chunk_id": cid, "target": dst_addr})
                with lock:
                    if cid in chunks:
                        chunks[cid]["replicas"].add(dst)
                        nodes[dst]["chunks"].add(cid)
                        save_state()
                print(f"re-replicated {cid[:8]} -> {dst}", flush=True)
            except Exception as e:
                print(f"replicate error {cid[:8]}: {e}", flush=True)

# MasterHandler class that handles HTTP requests for the master server, providing methods to retrieve status, list files, get file info, and handle heartbeats and file operations.
class MasterHandler(Handler):

    # Handles GET requests to retrieve the status of the master server, list files, and get information about specific files. It responds with JSON-encoded data containing relevant information.
    def do_get(self):
        parsed = urllib.parse.urlparse(self.path)
        if parsed.path == "/status":
            with lock:
                under_rep = sum(
                    1 for m in chunks.values()
                    if sum(1 for nid in m["replicas"] if nodes.get(nid, {}).get("alive")) < REP_FACTOR
                )
                self.reply_json(200, {
                    "replication_factor": REP_FACTOR,
                    "chunk_size": CHUNK_SIZE,
                    "nodes": {nid: {"addr": n["addr"], "alive": n["alive"], "chunks": len(n["chunks"])} for nid, n in sorted(nodes.items())},
                    "files": {k: len(v) for k, v in sorted(files.items())},
                    "under_replicated": under_rep,
                })
            return

        if parsed.path == "/files/list":
            with lock:
                listing = {
                    fname: {
                        "chunks": len(cids),
                        "alive_replicas": min(
                            (sum(1 for nid in chunks[c]["replicas"] if nodes.get(nid, {}).get("alive")) for c in cids if c in chunks),
                            default=0
                        ),
                    }
                    for fname, cids, in sorted(files.items())
                }
            self.reply_json(200, {"files": listing})
            return
        
        if parsed.path == "/files/info":
            name = urllib.parse.parse_qs(parsed.query).get("name", [""])[0]
            with lock:
                if name not in files:
                    self.reply_json(404, {"error": "not found"})
                    return
                out = []
                for cid in files[name]:
                    addrs = [nodes[nid]["addr"] for nid in sorted(chunks[cid]["replicas"]) if nodes.get(nid, {}).get("alive")]
                    out.append({"chunk_id": cid, "replicas": addrs})
            self.reply_json(200, {"name": name, "chunk_size": CHUNK_SIZE, "chunks": out})
            return

        self.reply_json(404, {"error": "not found"})

    # Handles POST requests for heartbeat messages, file creation, file deletion, and file append operations. It validates the request body, updates the in-memory state, and responds with JSON-encoded data indicating success or failure.
    def do_post(self):
        try:
            body = self.read_json()
        except ValueError:
            self.reply_json(400, {"error": "invalid JSON body"})
            return
        if not isinstance(body, dict):
            self.reply_json(400, {"error": "JSON body must be an object"})
            return
        missing = [k for k in REQUIRED_FIELDS.get(self.path, ()) if k not in body]
        if missing:
            self.reply_json(400, {"error": f"missing field(s): {', '.join(missing)}"})
            return

        if self.path == "/heartbeat":
            nid, addr = body["node_id"], body["addr"]
            reported = set(body.get("chunks", []))
            with lock:
                n = nodes.setdefault(nid, {"addr": addr, "last_seen": 0, "alive": False, "chunks": set()})
                if not n["alive"]:
                    print(f"node alive: {nid}", flush=True)
                n.update({"addr": addr, "last_seen": time.time(), "alive": True, "chunks": reported})
                for cid in reported:
                    if cid in chunks:
                        chunks[cid]["replicas"].add(nid)
            self.reply_json(200, {"ok": True})
            return

        try:
            if self.path == "/files/create":
                old_cids = []
                with lock:
                    name = body["name"]
                    if name in files:
                        old_cids = files[name]
                    allocated = [alloc_chunk() for _ in range(max(1, int(body.get("num_chunks", 1))))]
                    files[name] = [c["chunk_id"] for c in allocated]
                    save_state()
                if old_cids:
                    delete_chunk(old_cids)
                self.reply_json(200, {"name": name, "chunk_size": CHUNK_SIZE, "chunks": allocated})
                return

            if self.path == "/files/delete":
                name = body.get("name", "")
                with lock:
                    if name not in files:
                        self.reply_json(404, {"error": "not found"})
                        return
                    old_cids = files.pop(name)
                delete_chunk(old_cids)
                self.reply_json(200, {"ok": True, "deleted": name, "chunks_removed": len(old_cids)})
                return

            if self.path == "/files/append":
                with lock:
                    cids = files.setdefault(body["name"], [])
                    if body.get("new_chunk") or not cids:
                        alloc = alloc_chunk()
                        cids.append(alloc["chunk_id"])
                        save_state()
                        self.reply_json(200, {"chunk": alloc})
                        return
                    cid = cids[-1]
                    meta = chunks[cid]
                    up = [nid for nid in sorted(meta["replicas"]) if nodes.get(nid, {}).get("alive")]
                    if not up:
                        raise RuntimeError("no alive replicas for last chunk")
                    now = time.time()
                    if meta["primary"] not in up or meta["lease_expiry"] <= now:
                        meta["primary"] = up[0]
                        meta["lease_expiry"] = now + LEASE_TTL
                        save_state()
                    p = meta["primary"]
                    ordered = [p] + [nid for nid in up if nid != p]
                    self.reply_json(200, {"chunk": {
                        "chunk_id": cid,
                        "primary": nodes[p]["addr"],
                        "replicas": [nodes[nid]["addr"] for nid in ordered],
                        "lease_expiry": meta["lease_expiry"],
                    }})
                    return
        except RuntimeError as e:
            self.reply_json(503, {"error": str(e)})
            return
        except (ValueError, TypeError) as e:  # e.g. non-numeric num_chunks or size
            self.reply_json(400, {"error": f"bad request: {e}"})
            return

        self.reply_json(404, {"error": "not found"})


if __name__ == "__main__":
    load_state()
    threading.Thread(target=monitor_loop, daemon=True).start()
    ThreadingHTTPServer(("0.0.0.0", 8000), MasterHandler).serve_forever()
