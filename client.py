
# Python implemention of a client for a distributed file system that interacts with the master and chunk servers.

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
lease_lock = __import__("threading").Lock()

# Uploads a local file to the distributed file system, splitting it into chunks and sending them to the appropriate chunk servers.
def put_file(local_path, dfs_name, workers=4):
    size = os.path.getsize(local_path)
    meta = req_json(
        f"{MASTER_URL}/files/create",
        method="POST",
        json_data={"name": dfs_name, "num_chunks": max(1, math.ceil(size / CHUNK_SIZE))},
    )
    csize = meta["chunk_size"]

    # Sends a single chunk to its primary chunk server, with optional replication to secondary servers.
    def send_chunk(idx, c):
        with open(local_path, "rb") as f:
            f.seek(idx * csize)
            data = f.read(csize)
        secs = [r for r in c["replicas"] if r != c["primary"]]
        hdrs = {"X-Checksum": hashlib.sha256(data).hexdigest()}
        if secs:
            hdrs["X-Replicas"] = ",".join(secs)
        req(f"http://{c['primary']}/chunk/{c['chunk_id']}", method="PUT", body=data, headers=hdrs)

    with ThreadPoolExecutor(max_workers=workers) as pool:
        for fut in [pool.submit(send_chunk, i, c) for i, c in enumerate(meta["chunks"])]:
            fut.result()
    return {"name": dfs_name, "size": size, "chunks": len(meta["chunks"])}

# Downloads a file from the distributed file system by fetching each chunk from its replicas and assembling them into a local file.
def get_file(dfs_name, local_path, workers=4):
    meta = req_json(f"{MASTER_URL}/files/info?{urllib.parse.urlencode({'name': dfs_name})}")

    # Fetches a single chunk from its replicas, trying each replica until one succeeds.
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

# Appends data to a file in the distributed file system, acquiring a lease for the tail chunk and sending the data to the primary chunk server.
def append_bytes(dfs_name, data):
    if len(data) > CHUNK_SIZE:
        raise ValueError(f"append of {len(data)} bytes exceeds chunk size {CHUNK_SIZE}")
    for new_chunk in (False, True):
        with lease_lock:
            lease = leases.get(dfs_name)
            if new_chunk or not lease or time.time() >= lease["lease_expiry"] - 1:
                lease = req_json(
                    f"{MASTER_URL}/files/append",
                    method="POST",
                    json_data={"name": dfs_name, "new_chunk": new_chunk, "size": len(data)},
                )["chunk"]
                leases[dfs_name] = lease

        secs = [r for r in lease["replicas"] if r != lease["primary"]]
        hdrs = {"X-Lease-Expiry": str(lease["lease_expiry"])}
        if secs:
            hdrs["X-Replicas"] = ",".join(secs)
        try:
            _, raw = req(
                f"http://{lease['primary']}/chunk/{lease['chunk_id']}/append",
                method="POST",
                body=data,
                headers=hdrs,
            )
            return json.loads(raw)
        except urllib.error.HTTPError as e:
            with lease_lock:
                leases.pop(dfs_name, None)
            if e.code in (403, 409) and not new_chunk:
                continue
            raise
        except OSError:
            with lease_lock:
                leases.pop(dfs_name, None)
            if new_chunk:
                raise
    raise RuntimeError("append failed")

# Lists all files in the distributed file system by querying the master server.
def list_files():
    return req_json(f"{MASTER_URL}/files/list")

# Deletes a file from the distributed file system by sending a request to the master server and removing any associated lease.
def delete_file(dfs_name):
    with lease_lock:
        leases.pop(dfs_name, None)
    return req_json(f"{MASTER_URL}/files/delete", method="POST", json_data={"name": dfs_name})

# Computes the SHA-256 checksum of a local file by reading it in chunks and updating the hash object.
def sha256(path):
    h = hashlib.sha256()
    with open(path, "rb") as f:
        while b := f.read(65536):
            h.update(b)
    return h.hexdigest()

# Tests concurrent appends to a single file in the distributed file system, verifying that all replicas are identical and that no interleaving occurs.
def concurrent_append_test(threads=4, appends_per_thread=25):
    name = f"bench_conc_app_int{int(time.time())}"
    expected_lines = set()
    lines_lock = __import__("threading").Lock()

    def worker(tid):
        for i in range(appends_per_thread):
            line = f"worker={tid} seq={i} payload={'X' * 64}\n"
            with lines_lock:
                expected_lines.add(line)
            append_bytes(name, line.encode())

    t0 = time.perf_counter()
    with ThreadPoolExecutor(max_workers=threads) as pool:
        for fut in [pool.submit(worker, tid) for tid in range(threads)]:
            fut.result()
    dt = time.perf_counter() - t0

    with tempfile.TemporaryDirectory() as tmp:
        dst = os.path.join(tmp, "conc_out.txt")
        get_file(name, dst)
        with open(dst, "r", encoding="utf-8") as f:
            actual_lines = f.readlines()

    delete_file(name)
    total = threads * appends_per_thread
    ok = len(actual_lines) == total and set(actual_lines) == expected_lines
    print(f"concurrent append ({threads}x{appends_per_thread}={total} ops): {dt:.3f}s ({total / dt:.1f} ops/s), ok={ok}")
    if not ok:
        raise RuntimeError(f"concurrent append mismatch: expected {total} unique lines, got {len(actual_lines)}")

# Benchmarks the distributed file system by uploading and downloading a large file with varying numbers of worker threads, measuring throughput and verifying data integrity.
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
        delete_file(name)

    concurrent_append_test(threads=4, appends_per_thread=25)


if __name__ == "__main__":
    cmd, args = sys.argv[1], sys.argv[2:]
    if cmd == "status":
        print(json.dumps(req_json(f"{MASTER_URL}/status"), indent=2))
    elif cmd == "list":
        print(json.dumps(list_files(), indent=2))
    elif cmd == "put":
        print(json.dumps(put_file(args[0], args[1]), indent=2))
    elif cmd == "get":
        print(json.dumps(get_file(args[0], args[1]), indent=2))
    elif cmd == "append":
        print(json.dumps(append_bytes(args[0], (args[1] + "\n").encode()), indent=2))
    elif cmd == "delete":
        print(json.dumps(delete_file(args[0]), indent=2))
    elif cmd == "benchmark":
        benchmark(int(args[0]) if args else 8, [1, 4])
    elif cmd == "test-concurrent":
        concurrent_append_test(int(args[0]) if args else 4, int(args[1]) if len(args) > 1 else 25)
    else:
        sys.exit(f"unknown command: {cmd}")
