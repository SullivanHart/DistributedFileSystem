"""Benchmark workloads. Runs INSIDE the client container:
    python /app/.temp/bench/bench_inner.py <mode> [args]
Prints one JSON document on stdout.
"""
import json
import os
import sys
import tempfile
import threading
import time
import urllib.error
import urllib.request

sys.path.insert(0, "/app")
import client  # noqa: E402
from common import MASTER_URL, req_json  # noqa: E402


def tput(size_mb, workers_list, runs, warmup=1):
    """Upload then download a random file; time each phase separately."""
    out = []
    with tempfile.TemporaryDirectory() as tmp:
        src, dst = os.path.join(tmp, "src"), os.path.join(tmp, "dst")
        with open(src, "wb") as f:
            f.write(os.urandom(size_mb * 1024 * 1024))
        expected = client.sha256(src)
        for w in workers_list:
            for i in range(warmup + runs):
                name = f"tput_{size_mb}m_w{w}_{i}_{time.time_ns()}"
                t0 = time.perf_counter()
                client.put_file(src, name, workers=w)
                up = time.perf_counter() - t0
                t0 = time.perf_counter()
                client.get_file(name, dst, workers=w)
                down = time.perf_counter() - t0
                ok = client.sha256(dst) == expected  # outside the timed region
                if i >= warmup:
                    out.append({"workers": w, "run": i - warmup, "up_s": up, "down_s": down,
                                "up_MBps": size_mb / up, "down_MBps": size_mb / down, "ok": ok})
    return out


def append(n, threads, size, runs, warmup=1):
    """n appends of `size` bytes split over `threads` concurrent appenders to one file."""
    out = []
    for i in range(warmup + runs):
        name = f"app_t{threads}_{i}_{time.time_ns()}"
        client.leases.clear()
        per = n // threads
        errors = []

        def worker(t):
            try:
                for k in range(per):
                    client.append_bytes(name, (f"{t:02d}:{k:05d}:".encode()).ljust(size, b"x"))
            except Exception as e:  # recorded, not raised
                errors.append(repr(e))

        ths = [threading.Thread(target=worker, args=(t,)) for t in range(threads)]
        t0 = time.perf_counter()
        for th in ths:
            th.start()
        for th in ths:
            th.join()
        dt = time.perf_counter() - t0
        # verify every record is present exactly once
        with tempfile.NamedTemporaryFile() as f:
            client.get_file(name, f.name)
            data = open(f.name, "rb").read()
        recs = [data[j:j + size] for j in range(0, len(data), size)]
        ok = len(recs) == per * threads and len(set(r[:9] for r in recs)) == per * threads
        if i >= warmup:
            out.append({"threads": threads, "run": i - warmup, "n": per * threads, "s": dt,
                        "ops_per_s": per * threads / dt, "ok": ok and not errors, "errors": errors[:3]})
    return out


def fill(total_mb, file_mb=8):
    """Store total_mb of data as files of file_mb each."""
    with tempfile.TemporaryDirectory() as tmp:
        src = os.path.join(tmp, "src")
        for i in range(total_mb // file_mb):
            with open(src, "wb") as f:
                f.write(os.urandom(file_mb * 1024 * 1024))
            client.put_file(src, f"fill_{i}")
    st = req_json(f"{MASTER_URL}/status")
    return {"files": len(st["files"]), "nodes": st["nodes"]}


def failwatch(target, timeout=180):
    """Poll every 50 ms. Records, on this container's clock:
    t_kill   first time `target` chunk server stops answering,
    t_detect first time the master reports it dead,
    t_recover first time the master reports 0 under-replicated chunks after detection.
    """
    nid = target.split(":")[0]
    t_start = time.perf_counter()
    t_kill = t_detect = t_recover = None
    max_under = 0
    print("ready", file=sys.stderr, flush=True)
    while time.perf_counter() - t_start < timeout:
        now = time.perf_counter()
        if t_kill is None:
            try:
                urllib.request.urlopen(f"http://{target}/chunk/probe", timeout=0.3)
            except urllib.error.HTTPError:
                pass  # 404 means it is alive
            except Exception:
                t_kill = now
        else:
            st = req_json(f"{MASTER_URL}/status", timeout=5)
            max_under = max(max_under, st["under_replicated"])
            if t_detect is None and not st["nodes"][nid]["alive"]:
                t_detect = now
            if t_detect is not None and st["under_replicated"] == 0:
                t_recover = now
                break
        time.sleep(0.05)
    return {
        "detect_s": (t_detect - t_kill) if t_detect and t_kill else None,
        "recover_s": (t_recover - t_kill) if t_recover and t_kill else None,
        "repair_s": (t_recover - t_detect) if t_recover and t_detect else None,
        "under_replicated_peak": max_under,
    }


if __name__ == "__main__":
    mode, a = sys.argv[1], sys.argv[2:]
    if mode == "tput":
        res = tput(int(a[0]), [int(x) for x in a[1].split(",")], int(a[2]))
    elif mode == "append":
        res = append(int(a[0]), int(a[1]), int(a[2]), int(a[3]))
    elif mode == "fill":
        res = fill(int(a[0]))
    elif mode == "failwatch":
        res = failwatch(a[0])
    else:
        sys.exit(f"unknown mode {mode}")
    print(json.dumps(res))
