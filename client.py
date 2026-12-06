import hashlib
import json
import math
import os
import sys
import tempfile
import time
import urllib.error
import urllib.parse
from concurrent.futures import ThreadPoolExecutor

from common import CHUNK_SIZE, MASTER_URL, req, req_json

leases = {}  # dfs_name -> tail chunk lease


def put_file(local_path, dfs_name, workers=4):
    size = os.path.getsize(local_path)
    meta = req_json(
        f"{MASTER_URL}/files/create",
        method="POST",
        json_data={"name": dfs_name, "num_chunks": max(1, math.ceil(size / CHUNK_SIZE))},
    )
    csize = meta["chunk_size"]

    def send_chunk(idx, c):
        with open(local_path, "rb") as f:
            f.seek(idx * csize)
            data = f.read(csize)
        secs = [r for r in c["replicas"] if r != c["primary"]]
        req(f"http://{c['primary']}/chunk/{c['chunk_id']}", method="PUT", body=data, headers={"X-Replicas": ",".join(secs)} if secs else {})

    with ThreadPoolExecutor(max_workers=workers) as pool:
        for fut in [pool.submit(send_chunk, i, c) for i, c in enumerate(meta["chunks"])]:
            fut.result()
    return {"name": dfs_name, "size": size, "chunks": len(meta["chunks"])}


def get_file(dfs_name, local_path, workers=4):
    meta = req_json(f"{MASTER_URL}/files/info?{urllib.parse.urlencode({'name': dfs_name})}")

    def fetch_chunk(c):
        for addr in c["replicas"]:
            try:
                _, data = req(f"http://{addr}/chunk/{c['chunk_id']}")
                return data
            except (urllib.error.HTTPError, OSError):
                continue
        raise RuntimeError(f"all replicas failed for {c['chunk_id']}")

    with ThreadPoolExecutor(max_workers=workers) as pool:
        parts = list(pool.map(fetch_chunk, meta["chunks"]))

    with open(local_path, "wb") as f:
        for p in parts:
            f.write(p)
    return {"name": dfs_name, "size": sum(len(p) for p in parts), "chunks": len(parts)}


def append_bytes(dfs_name, data):
    if len(data) > CHUNK_SIZE:
        raise ValueError(f"append of {len(data)} bytes exceeds chunk size {CHUNK_SIZE}")
    for new_chunk in (False, True):
        lease = leases.get(dfs_name)
        if new_chunk or not lease or time.time() >= lease["lease_expiry"] - 1:
            lease = req_json(f"{MASTER_URL}/files/append", method="POST", json_data={"name": dfs_name, "new_chunk": new_chunk, "size": len(data)})["chunk"]
            leases[dfs_name] = lease

        secs = [r for r in lease["replicas"] if r != lease["primary"]]
        try:
            _, raw = req(
                f"http://{lease['primary']}/chunk/{lease['chunk_id']}/append",
                method="POST",
                body=data,
                headers={"X-Replicas": ",".join(secs)} if secs else {},
            )
            return json.loads(raw)
        except urllib.error.HTTPError as e:
            if e.code == 409 and not new_chunk:
                continue
            raise
        except OSError:
            leases.pop(dfs_name, None)
            if new_chunk:
                raise
    raise RuntimeError("append failed")


def sha256(path):
    h = hashlib.sha256()
    with open(path, "rb") as f:
        while b := f.read(65536):
            h.update(b)
    return h.hexdigest()


def benchmark(size_mb, workers_list):
    with tempfile.TemporaryDirectory() as tmp:
        src, dst = os.path.join(tmp, "src"), os.path.join(tmp, "dst")
        with open(src, "wb") as f:
            f.write(os.urandom(size_mb * 1024 * 1024))
        expected = sha256(src)

        for w in workers_list:
            name = f"bench_{size_mb}m_w{w}_{int(time.time())}"
            t0 = time.perf_counter()
            put_file(src, name, workers=w)
            up = time.perf_counter() - t0

            t0 = time.perf_counter()
            get_file(name, dst, workers=w)
            down = time.perf_counter() - t0

            print(f"w={w}: up={size_mb / up:.2f} MB/s ({up:.3f}s), down={size_mb / down:.2f} MB/s ({down:.3f}s), ok={sha256(dst) == expected}")

        name = f"bench_app_{int(time.time())}"
        t0 = time.perf_counter()
        for _ in range(50):
            append_bytes(name, b"A" * 4096)
        dt = time.perf_counter() - t0
        print(f"append 50x4KiB: {dt:.3f}s ({50 / dt:.1f} ops/s)")


if __name__ == "__main__":
    cmd, args = sys.argv[1], sys.argv[2:]
    if cmd == "status":
        print(json.dumps(req_json(f"{MASTER_URL}/status"), indent=2))
    elif cmd == "put":
        print(json.dumps(put_file(args[0], args[1]), indent=2))
    elif cmd == "get":
        print(json.dumps(get_file(args[0], args[1]), indent=2))
    elif cmd == "append":
        print(json.dumps(append_bytes(args[0], (args[1] + "\n").encode()), indent=2))
    elif cmd == "benchmark":
        benchmark(int(args[0]) if args else 8, [1, 4])
    else:
        sys.exit(f"unknown command: {cmd}")
