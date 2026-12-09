"""Summarize .temp/bench/results/*.json as mean, sample std dev, min, max, n."""
import json
import pathlib
import statistics as st

R = pathlib.Path(__file__).resolve().parent / "results"


def agg(rows, key, field):
    groups = {}
    for r in rows:
        groups.setdefault(r[key], []).append(r)
    for k, rs in groups.items():
        vals = [r[field] for r in rs if r.get(field) is not None]
        ok = all(r.get("ok", True) for r in rs)
        sd = st.stdev(vals) if len(vals) > 1 else 0.0
        yield k, st.mean(vals), sd, min(vals), max(vals), len(vals), ok


def show(name, key, fields):
    p = R / f"{name}.json"
    if not p.exists():
        return
    d = json.loads(p.read_text())
    print(f"\n== {name} {d['meta']}")
    for f in fields:
        for k, m, sd, lo, hi, n, ok in agg(d["rows"], key, f):
            print(f"  {key}={k!s:<22} {f:<10} mean={m:9.2f} sd={sd:8.2f} min={lo:9.2f} max={hi:9.2f} n={n} ok={ok}")


show("workers", "workers", ["up_MBps", "down_MBps"])
show("rf", "rf", ["up_MBps", "down_MBps"])
show("chunk", "chunk", ["up_MBps", "down_MBps"])
show("netem", "netem", ["up_MBps", "down_MBps"])
show("append", "threads", ["ops_per_s"])
show("recovery", "data_mb", ["chunks_on_victim", "detect_s", "repair_s", "recover_s", "under_replicated_peak"])
