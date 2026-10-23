"""Knee of a knee-search run (DESIGN.md §18.7 scenario 1).

    python3 -I loadtest/knee.py RUN_DIR STAGES RAMP HOLD

Splits k6's per-request output (CSV with unix_micro timestamps) into the hold of each stage, by request start time, and
writes RUN_DIR/knee.json: per stage the rate, n, P50/P95/P99, dropped iterations and failed requests, and the first
stage that dropped iterations. For unary runs the knee is the last rate before the P99 starts to rise: the highest stage
such that it and every stage below it has a P99 at most twice the lowest stage's, no dropped iterations and no failed
requests. This rule was settled during the measurements (DESIGN.md §18.7 scenario 1); streaming runs get no knee, since
the mock's own limit came first (§12 item 17).
"""
import csv
import gzip
import json
import sys

RISE = 2.0  # a P99 more than twice the lowest stage's has started to rise


def pct(vals, p):
    vals = sorted(vals)
    return vals[min(len(vals) - 1, int(len(vals) * p))] if vals else None


def main():
    d, stages, ramp, hold = sys.argv[1], [float(x) for x in sys.argv[2].split(",")], float(sys.argv[3]), float(sys.argv[4])
    reqs, drops, fails = [], [], []
    with gzip.open(f"{d}/requests.csv.gz", "rt") as f:
        for r in csv.DictReader(f):
            t = int(r["timestamp"]) / 1e6
            if r["metric_name"] == "http_req_duration":
                reqs.append((t - float(r["metric_value"]) / 1000, float(r["metric_value"])))
            elif r["metric_name"] == "dropped_iterations":
                drops.append(t)
            elif r["metric_name"] == "http_req_failed" and float(r["metric_value"]) > 0:
                fails.append(t)
    t0 = min(s for s, _ in reqs)
    out = []
    for i, rate in enumerate(stages):
        a, b = t0 + i * (ramp + hold) + ramp, t0 + (i + 1) * (ramp + hold)
        lat = [v for s, v in reqs if a <= s < b]
        out.append({"rate": rate, "n": len(lat), "p50_ms": pct(lat, 0.5), "p95_ms": pct(lat, 0.95), "p99_ms": pct(lat, 0.99),
                    "dropped": sum(a <= t < b for t in drops), "failed": sum(a <= t < b for t in fails)})
    base = out[0]["p99_ms"]
    stream = json.load(open(f"{d}/manifest.json"))["mode"] == "stream"
    knee = None
    for s in out:
        if stream or s["n"] == 0 or s["p99_ms"] > RISE * base or s["dropped"] or s["failed"]:
            break
        knee = s["rate"]
    rule = (f"highest stage with P99 <= {RISE} x the lowest stage's P99, no dropped iterations, no failures "
            "(settled during the measurements)") if not stream else "none: no streaming knee is claimed (mock limit first)"
    res = {"rule": rule, "lowest_stage_p99_ms": base, "knee_rate": knee,
           "first_dropping_rate": next((s["rate"] for s in out if s["dropped"]), None), "stages": out}
    json.dump(res, open(f"{d}/knee.json", "w"), indent=2)
    for s in out:
        print(f"{s['rate']:7.1f}/s n={s['n']:6d} p50={s['p50_ms'] or 0:9.2f} p99={s['p99_ms'] or 0:9.2f} "
              f"dropped={s['dropped']} failed={s['failed']}")
    print("knee:", knee)


if __name__ == "__main__":
    main()
