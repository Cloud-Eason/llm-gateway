"""Per-phase request statistics of a fault-injection run (DESIGN.md §18.7 scenario 4), from k6's per-request CSV.

    python3 -I loadtest/phases.py RUN_DIR

The per-request CSVs stay out of git (§18.8), so what the report needs from them is computed here and committed as
RUN_DIR/phases.json: for the healthy, fault and recovery phases of the measured window (split at the times in
fault.json, by request start time), the count, the statuses and the latency percentiles overall and per status, plus
the same in 5-second slots over the whole run for the time line.
"""
import csv
import gzip
import json
import sys
from collections import defaultdict

SLOT = 5


def pct(vals, p):
    vals = sorted(vals)
    return round(vals[min(len(vals) - 1, int(len(vals) * p))], 3) if vals else None


def stats(reqs):
    by = defaultdict(list)
    for _, status, v in reqs:
        by[status].append(v)
    lat = [v for _, _, v in reqs]
    return {"n": len(reqs), "status": {s: len(v) for s, v in sorted(by.items())},
            "p50_ms": pct(lat, 0.5), "p95_ms": pct(lat, 0.95), "p99_ms": pct(lat, 0.99), "max_ms": max(lat) if lat else None,
            "by_status": {s: {"n": len(v), "p50_ms": pct(v, 0.5), "p99_ms": pct(v, 0.99)} for s, v in sorted(by.items())}}


def main():
    d = sys.argv[1]
    man = json.load(open(f"{d}/manifest.json"))
    fault = json.load(open(f"{d}/fault.json"))
    m0, m1 = man["time_range"]["measured"]["from_ms"] / 1000, man["time_range"]["measured"]["to_ms"] / 1000
    reqs = []
    with gzip.open(f"{d}/requests.csv.gz", "rt") as f:
        for r in csv.DictReader(f):
            if r["metric_name"] == "http_req_duration":
                v = float(r["metric_value"])
                reqs.append((int(r["timestamp"]) / 1e6 - v / 1000, r["status"], v))
    t0 = min(s for s, _, _ in reqs)
    phases = {
        "healthy": [q for q in reqs if m0 <= q[0] < fault["applied"]],
        "fault": [q for q in reqs if fault["applied"] <= q[0] < fault["removed"]],
        "recovery": [q for q in reqs if fault["removed"] <= q[0] < m1],
    }
    slots = defaultdict(list)
    for q in reqs:
        slots[int((q[0] - t0) // SLOT)].append(q)
    out = {"phases": {k: stats(v) for k, v in phases.items()},
           "slots": {"start": t0, "seconds": SLOT,
                     "rows": [dict(t=round(t0 + i * SLOT, 3), **{k: v for k, v in stats(slots[i]).items() if k != "by_status"})
                              for i in sorted(slots)]},
           "fault": fault}
    json.dump(out, open(f"{d}/phases.json", "w"), indent=1)
    for k, v in out["phases"].items():
        print(f"{k:9s} n={v['n']:6d} p50={v['p50_ms']} p99={v['p99_ms']} status={v['status']}")


if __name__ == "__main__":
    main()
