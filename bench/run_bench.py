"""Host-side benchmark driver. Run from the project root:
    python .temp/bench/run_bench.py [experiment ...]
Experiments: workers rf chunk netem append recovery  (default: all)
Each experiment group starts from a fresh cluster (volumes wiped).
Raw results: .temp/bench/results/<experiment>.json
"""
import json
import pathlib
import statistics
import subprocess
import sys
import threading
import time

ROOT = pathlib.Path(__file__).resolve().parents[2]
BENCH = pathlib.Path(__file__).resolve().parent
OUT = BENCH / "results"
OVR = BENCH / "override.yml"
INNER = "/app/.temp/bench/bench_inner.py"
RUNS = 5
SIZE_MB = 128
NETEM_MB = 32  # smaller: impaired runs are slow and the host was short on memory


def sh(*args, check=True, capture=True):
    r = subprocess.run(args, cwd=ROOT, capture_output=capture, text=True)
    if check and r.returncode:
        raise RuntimeError(f"{args}: {r.stderr}")
    return r.stdout


def dc(*args, **kw):
    return sh("docker", "compose", "-f", "compose.yml", "-f", str(OVR), *args, **kw)


def write_override(rf=2, chunk=1048576):
    env = f'      REPLICATION_FACTOR: "{rf}"\n      CHUNK_SIZE: "{chunk}"\n'
    OVR.write_text("services:\n" + "".join(
        f"  {s}:\n    environment:\n{env}" for s in ("master", "chunk1", "chunk2", "chunk3", "client")))


def fresh_cluster(rf=2, chunk=1048576):
    write_override(rf, chunk)
    dc("down", "-v", "--remove-orphans")
    dc("up", "-d")
    for _ in range(60):
        try:
            st = json.loads(dc("exec", "-T", "client", "python", "client.py", "status"))
            if sum(n["alive"] for n in st["nodes"].values()) == 3:
                assert st["replication_factor"] == rf and st["chunk_size"] == chunk
                return
        except (RuntimeError, json.JSONDecodeError, KeyError):
            pass
        time.sleep(1)
    raise RuntimeError("cluster did not come up")


def inner(*args):
    return json.loads(dc("exec", "-T", "client", "python", INNER, *map(str, args)).strip().splitlines()[-1])


def save(name, meta, rows):
    OUT.mkdir(exist_ok=True)
    (OUT / f"{name}.json").write_text(json.dumps({"meta": meta, "rows": rows}, indent=1))
    print(f"[{name}] saved {len(rows)} rows", flush=True)


def exp_workers():
    fresh_cluster()
    save("workers", {"rf": 2, "chunk": 1048576, "size_mb": SIZE_MB},
         inner("tput", SIZE_MB, "1,2,4,8", RUNS))


def exp_rf():
    rows = []
    for rf in (1, 2, 3):
        fresh_cluster(rf=rf)
        rows += [dict(r, rf=rf) for r in inner("tput", SIZE_MB, "4", RUNS)]
    save("rf", {"chunk": 1048576, "size_mb": SIZE_MB, "workers": 4}, rows)


def exp_chunk():
    rows = []
    for c in (262144, 1048576, 4194304):
        fresh_cluster(chunk=c)
        rows += [dict(r, chunk=c) for r in inner("tput", SIZE_MB, "4", RUNS)]
    save("chunk", {"rf": 2, "size_mb": SIZE_MB, "workers": 4}, rows)


NETEM = [("none", None), ("delay 50ms", "delay 50ms"), ("delay 100ms", "delay 100ms"),
         ("loss 5%", "loss 5%"), ("delay 100ms loss 10%", "delay 100ms loss 10%")]


def exp_netem():
    fresh_cluster()
    rows = []
    try:
        for label, spec in NETEM:
            dc("exec", "-T", "chunk2", "tc", "qdisc", "del", "dev", "eth0", "root", check=False)
            if spec:
                dc("exec", "-T", "chunk2", "tc", "qdisc", "replace", "dev", "eth0", "root", "netem", *spec.split())
            rows += [dict(r, netem=label) for r in inner("tput", NETEM_MB, "4", RUNS)]
    finally:
        dc("exec", "-T", "chunk2", "tc", "qdisc", "del", "dev", "eth0", "root", check=False)
    save("netem", {"rf": 2, "chunk": 1048576, "size_mb": NETEM_MB, "workers": 4, "impaired": "chunk2 egress"}, rows)


def exp_append():
    fresh_cluster()
    rows = []
    for th in (1, 4, 8):
        rows += inner("append", 400, th, 4096, RUNS)
    save("append", {"rf": 2, "chunk": 1048576, "record": 4096, "appends_per_run": 400}, rows)


def exp_recovery():
    rows = []
    for mb in (16, 64, 128):
        for run in range(RUNS):
            fresh_cluster()
            fill = inner("fill", mb)
            on_victim = fill["nodes"]["chunk2"]["chunks"]
            res = {}
            p = subprocess.Popen(["docker", "compose", "-f", "compose.yml", "-f", str(OVR), "exec", "-T",
                                  "client", "python", INNER, "failwatch", "chunk2:8000"],
                                 cwd=ROOT, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
            p.stderr.readline()  # wait for "ready"
            time.sleep(1)
            dc("kill", "chunk2")  # SIGKILL: crash-stop failure
            out, err = p.communicate(timeout=240)
            res = json.loads(out.strip().splitlines()[-1])
            rows.append(dict(res, data_mb=mb, run=run, chunks_on_victim=on_victim))
            print(rows[-1], flush=True)
    save("recovery", {"rf": 2, "chunk": 1048576, "heartbeat_interval": 2, "heartbeat_timeout": 6,
                      "victim": "chunk2", "failure": "docker compose kill (SIGKILL)"}, rows)


EXPS = {"workers": exp_workers, "rf": exp_rf, "chunk": exp_chunk, "netem": exp_netem,
        "append": exp_append, "recovery": exp_recovery}

if __name__ == "__main__":
    for name in sys.argv[1:] or EXPS:
        t0 = time.time()
        EXPS[name]()
        print(f"[{name}] {time.time() - t0:.0f}s", flush=True)
    write_override()
    fresh_cluster()
