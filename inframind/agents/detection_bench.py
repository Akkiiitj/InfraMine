"""
Detection benchmark: InfraMind monitoring subgraph vs "plain Kubernetes + Prometheus" baseline.

Every run is a labelled, seeded synthetic incident (or a healthy/noisy-healthy control). Both detectors see the SAME
snapshots every 5 minutes. We score:
  precision / recall / F1, false-positive rate on healthy runs, and detection delay (minutes after onset).

Detectors
  baseline   : what default k8s + Prometheus gives you: static thresholds with a 10m `for:` (mem>85%, cpu>90%,
               disk>90%) + fleet-AVERAGE error rate >5%. No log baselines, no heartbeats, no absent(), no
               synthetic probe, no per-host comparison.  Edit BASELINE_* below to mirror your real alert rules.
  inframind  : monitoring verdict != "ok"   (needs_human or incident  == it would page a human)
  signal     : any pattern fired            (earlier/noisier; shows what the weak signals see before they page)

Run from repo root:   python -m bench.detection_bench --n 10
Env: INFRAMIND_MON_MODULE (default agents.monitoring.subgraph)
"""
import argparse
import importlib
import json
import os
import random
import sys
from pathlib import Path
from statistics import median

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
os.environ.pop("PROMETHEUS_URL", None)   # offline + deterministic
os.environ.pop("GROQ_API_KEY", None)

T0 = 1_760_000_000.0
STEP_MIN, HORIZON_MIN, ONSET_MIN, WINDOW_MIN = 5, 180, 100, 60
CHECKS = list(range(60, HORIZON_MIN + 1, STEP_MIN))

BASELINE_THRESH = {"memory_pressure": 0.85, "cpu": 90.0, "disk_used_ratio": 0.90}
BASELINE_FOR_SAMPLES = 10          # Prometheus `for: 10m` at 1 sample/min
BASELINE_FLEET_ERR = 0.05          # fleet-average error-rate alert

ANOMALOUS = ["slow_leak", "traffic_oom", "cpu_shift", "disk_fill", "fleet_divergence",
             "gray_failure", "silent_job", "stale_telemetry", "log_burst"]
HEALTHY = ["healthy", "healthy_noisy"]
DETECTORS = ["baseline", "inframind", "signal"]


# ------------------------------------------------------------- scenarios ---
def _ser(f, upto, stop=None):
    lo, hi = max(0, upto - WINDOW_MIN), upto if stop is None else min(upto, stop)
    return [(T0 + m * 60, f(m)) for m in range(lo, hi + 1)]


def make(kind, seed):
    rng = random.Random(f"{kind}:{seed}")
    nz = {k: [rng.gauss(0, 1) for _ in range(HORIZON_MIN + 1)] for k in ("cpu", "mem", "disk", "syn")}
    b_cpu, b_mem, b_disk = rng.uniform(25, 45), rng.uniform(0.40, 0.60), rng.uniform(0.40, 0.60)
    on = ONSET_MIN
    blips = set(rng.sample(range(65, 181, 5), 3)) if kind == "healthy_noisy" else set()

    def cpu(m):
        v = b_cpu + 3 * nz["cpu"][m]
        v += 30 if (kind == "cpu_shift" and m > on) else 0
        v += 25 if m in blips else 0                      # one-sample blip, lands on a checkpoint
        return min(100.0, max(0.0, v))

    def mem(m):
        v = b_mem + 0.004 * nz["mem"][m]
        if kind == "slow_leak" and m > on:
            v += 0.0035 * (m - on)
        if kind == "traffic_oom" and m > on:
            v += min(0.45, 0.03 * (m - on))
        return min(1.0, max(0.0, v))

    def disk(m):
        v = b_disk + 0.001 * nz["disk"][m]
        if kind == "disk_fill" and m > on:
            v += 0.006 * (m - on)
        return min(1.0, v)

    def syn(m):
        return 0.85 + 0.01 * nz["syn"][m] if (kind == "gray_failure" and m > on) else 0.99 + 0.004 * nz["syn"][m]

    def snap(m):
        now = T0 + m * 60
        stop = on if kind == "stale_telemetry" else None
        hist = {"cpu": _ser(cpu, m, stop), "memory_pressure": _ser(mem, m, stop),
                "disk_used_ratio": _ser(disk, m, stop)}
        metrics = {k: v[-1][1] for k, v in hist.items()}
        metrics["synthetic_success_rate"] = min(1.0, syn(m))
        hosts = {f"h{i}": {"error_rate": 0.002} for i in range(16)}
        if kind == "fleet_divergence" and m > on:
            hosts["h7"]["error_rate"] = 0.60
        last_job = (T0 + on * 60 - 26 * 3600) if kind == "silent_job" else now - 2 * 3600
        if kind == "log_burst":
            errs = [T0 + k * 60 for k in range(0, on, 5)] + \
                   [T0 + k * 60 + 15 * j for k in range(on, m + 1) for j in range(4)]
        else:
            errs = [T0 + k * 60 for k in range(0, m + 1, 5)]
        events = []
        if kind == "slow_leak":
            events.append({"ts": T0 + (on - 2) * 60, "type": "deploy", "service": "checkout", "version": "v142"})
        if kind == "healthy_noisy" and m >= 70:
            events.append({"ts": T0 + 70 * 60, "type": "deploy", "service": "web", "version": "v7"})
        return {"now": now, "metrics": metrics, "history": hist, "by_host": hosts,
                "heartbeats": {"pg_backup": last_job}, "events": events,
                "logs": [{"ts": t, "level": "ERROR"} for t in errs if t <= now]}

    return {"kind": kind, "anomalous": kind in ANOMALOUS, "onset": on if kind in ANOMALOUS else None, "snap": snap}


# ------------------------------------------------------------- detectors ---
def baseline_alarm(raw):
    for name, thr in BASELINE_THRESH.items():
        s = raw["history"].get(name, [])[-BASELINE_FOR_SAMPLES:]
        if len(s) == BASELINE_FOR_SAMPLES and all(v > thr for _, v in s):
            return True
    rates = [h["error_rate"] for h in raw["by_host"].values()]
    return sum(rates) / len(rates) > BASELINE_FLEET_ERR


def _app():
    mod = importlib.import_module(os.getenv("INFRAMIND_MON_MODULE", "agents.monitoring.subgraph"))
    return mod.create_monitoring_subgraph()


def run_one(kind, seed, app):
    sc = make(kind, seed)
    r = {"kind": kind, "anomalous": sc["anomalous"], "onset": sc["onset"],
         **{d: {"first": None, "early": False} for d in DETECTORS}}
    for m in CHECKS:
        raw = sc["snap"](m)
        rep = app.invoke({"raw_signals": raw})["raw_signals"]["analysis"]["incident_report"]
        alarms = {"baseline": baseline_alarm(raw), "inframind": rep["verdict"] != "ok", "signal": bool(rep["patterns"])}
        for d, hit in alarms.items():
            if not hit:
                continue
            if sc["onset"] is None or m < sc["onset"]:
                r[d]["early"] = True                       # false alarm
            elif r[d]["first"] is None:
                r[d]["first"] = m
    return r


# --------------------------------------------------------------- scoring ---
def prf(runs, d):
    tp = sum(1 for r in runs if r["anomalous"] and r[d]["first"] is not None)
    fn = sum(1 for r in runs if r["anomalous"] and r[d]["first"] is None)
    fp = sum(1 for r in runs if r[d]["early"])
    healthy = [r for r in runs if not r["anomalous"]]
    p = tp / (tp + fp) if tp + fp else 0.0
    rc = tp / (tp + fn) if tp + fn else 0.0
    return {"tp": tp, "fp": fp, "fn": fn, "precision": round(p, 3), "recall": round(rc, 3),
            "f1": round(2 * p * rc / (p + rc), 3) if p + rc else 0.0,
            "fpr_healthy": round(sum(1 for r in healthy if r[d]["early"]) / max(1, len(healthy)), 3)}


def run_all(n=10):
    app = _app()
    runs = [run_one(k, s, app) for k in ANOMALOUS for s in range(n)] + \
           [run_one(k, s, app) for k in HEALTHY for s in range(2 * n)]
    overall = {d: prf(runs, d) for d in DETECTORS}
    per_kind, delays = {}, {}
    for k in ANOMALOUS:
        rk = [r for r in runs if r["kind"] == k]
        per_kind[k] = {d: round(sum(1 for r in rk if r[d]["first"] is not None) / len(rk), 2) for d in DETECTORS}
        delays[k] = {d: (median([r[d]["first"] - r["onset"] for r in rk if r[d]["first"] is not None])
                         if any(r[d]["first"] is not None for r in rk) else None) for d in DETECTORS}
    return {"overall": overall, "recall_by_kind": per_kind, "delay_min_by_kind": delays, "n": n}


def report(res):
    print("\n=== OVERALL (run-level) ===")
    print(f"{'detector':<11}{'precision':>10}{'recall':>8}{'F1':>7}{'FPR(healthy)':>14}{'TP':>5}{'FP':>5}{'FN':>5}")
    for d, m in res["overall"].items():
        print(f"{d:<11}{m['precision']:>10}{m['recall']:>8}{m['f1']:>7}{m['fpr_healthy']:>14}{m['tp']:>5}{m['fp']:>5}{m['fn']:>5}")
    print("\n=== PER SCENARIO: recall  |  median detection delay (min after onset; never = missed) ===")
    print(f"{'scenario':<18}{'base':>6}{'infra':>7}{'signal':>8}   {'base delay':>11}{'infra delay':>13}{'signal delay':>14}")
    for k in ANOMALOUS:
        rc, dl = res["recall_by_kind"][k], res["delay_min_by_kind"][k]
        f = lambda x: "never" if x is None else f"{x:.0f}m"
        print(f"{k:<18}{rc['baseline']:>6}{rc['inframind']:>7}{rc['signal']:>8}   "
              f"{f(dl['baseline']):>11}{f(dl['inframind']):>13}{f(dl['signal']):>14}")


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--n", type=int, default=10, help="seeds per anomaly type (healthy gets 2n each)")
    res = run_all(ap.parse_args().n)
    report(res)
    out = Path(__file__).parent / "results" / "detection.json"
    out.parent.mkdir(exist_ok=True)
    out.write_text(json.dumps(res, indent=2))
    print(f"\nsaved {out}")