"""
Decision-quality + MODELLED MTTR: on-call human with k8s/Prometheus only  vs  on-call human with InfraMind.

What is MEASURED here:  RCA top-1 correctness, chosen-plan correctness, InfraMind's own diagnosis wall-clock,
                        detection delays (re-used from detection_bench).
What is MODELLED here:  human triage time, page-ack time, rework when the first fix is wrong.
                        All are the constants below - state them out loud when you quote the numbers.

  MTTR_baseline  = detect_b + ACK + TRIAGE + fix + (FIRST_GUESS_WRONG_RATE * REWORK if k8s default is wrong)
  MTTR_inframind = detect_i + diagnose(measured) + ACK(approval click) + fix + (REWORK if plan is wrong)

The fix time is identical in both (same correct action), so the gain comes from detect + triage + avoided rework,
NOT from fixing faster. For real MTTR, run chaos drills and log t_inject / t_alert / t_recovered (see chat notes).

Run from repo root:  python -m bench.mttr_bench --n 10
Env: INFRAMIND_RCA_MODULE (agents.rca.subgraph), INFRAMIND_OPT_MODULE (agents.optimization.subgraph)
"""
import argparse
import importlib
import json
import os
import sys
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
from bench.detection_bench import run_all   # noqa: E402

HUMAN_NOTICE_MIN = 30           # if no alert fires, a customer/on-call notices after this long
TRIAGE_MIN = 30                 # dashboards + kubectl + logs to find the cause
ACK_MIN = 5                     # page acknowledgement / approving the dry-run plan
REWORK_MIN = 40                 # second investigation when the first fix doesn't hold
FIRST_GUESS_WRONG_RATE = 0.5    # a human following the symptoms picks the k8s-default fix this often

# fixtures come from agents.shared.fixtures; edit/add cases here. det = detection_bench scenario used as proxy.
CASES = {
    "slow memory leak after deploy": dict(
        fixture="memory_leak_incident", det="slow_leak", truth="H1", patterns=["Memory Spike Signature"], ttf=90.0,
        required={"rollback_deployment"}, forbidden=set()),
    "traffic surge OOM (looks like leak)": dict(
        fixture="traffic_surge_incident", det="traffic_oom", truth="H2", patterns=["Memory Spike Signature"], ttf=12.0,
        required={"scale_out"}, forbidden={"rollback_deployment"}),
    "dependency down, alert on caller": dict(
        fixture="dependency_outage_incident", det="gray_failure", truth="H4", patterns=["Gray Failure"], ttf=None,
        required={"restore_dependency"}, forbidden={"restart_pods", "rolling_restart", "scale_out"}),
}


def _load(env, default):
    return importlib.import_module(os.getenv(env, default))


def main(n):
    rca_mod = _load("INFRAMIND_RCA_MODULE", "agents.rca.subgraph")
    opt_mod = _load("INFRAMIND_OPT_MODULE", "agents.optimization.subgraph")
    fixtures = importlib.import_module("agents.shared.fixtures")
    rca, opt = rca_mod.create_rca_subgraph(), opt_mod.create_optimization_subgraph()
    det = run_all(n)["delay_min_by_kind"]
    d = lambda x: HUMAN_NOTICE_MIN if x is None else x

    rows = []
    for name, c in CASES.items():
        t = time.perf_counter()
        r_out = rca.invoke({"raw_signals": getattr(fixtures, c["fixture"])(), "active_patterns": c["patterns"],
                            "incident_declared": True, "risk_score": 0.9})
        o_out = opt.invoke({"raw_signals": r_out["raw_signals"], "ttf_estimate": c["ttf"], "incident_declared": True})
        diag_min = (time.perf_counter() - t) / 60
        rr, orp = r_out["raw_signals"]["rca_report"], o_out["raw_signals"]["opt_report"]
        chosen = {s["action"] for s in orp.get("steps", [])} if orp.get("selected") else set()
        rca_ok = rr.get("hypothesis_id") == c["truth"]
        plan_ok = c["required"] <= chosen and not (chosen & c["forbidden"])

        pods, svc = r_out["raw_signals"]["rca"]["pods"], r_out["raw_signals"]["rca"]["scope"]["service"]
        k8s_action = "restart_pods" if sum(p["restarts"] for p in pods if p["app"] == svc) else "scale_out"
        k8s_ok = k8s_action in c["required"]
        fix = float(orp.get("eta_min") or 10.0)

        def mttr(triage):
            b = d(det[c["det"]]["baseline"]) + ACK_MIN + triage + fix + (0 if k8s_ok else FIRST_GUESS_WRONG_RATE * REWORK_MIN)
            i = d(det[c["det"]]["inframind"]) + diag_min + ACK_MIN + fix + (0 if plan_ok else REWORK_MIN)
            return b, i

        b, i = mttr(TRIAGE_MIN)
        rows.append({"case": name, "rca_ok": rca_ok, "plan_ok": plan_ok, "k8s_default": k8s_action, "k8s_ok": k8s_ok,
                     "chosen": sorted(chosen), "diagnose_s": round(diag_min * 60, 2),
                     "mttr_baseline_min": round(b, 1), "mttr_inframind_min": round(i, 1),
                     "sensitivity": {t_: [round(x, 1) for x in mttr(t_)] for t_ in (15, 30, 60)}})

    print(f"\n{'case':<38}{'RCA ok':>7}{'plan ok':>8}{'k8s ok':>7}{'k8s does':>14}{'MTTR base':>11}{'MTTR infra':>11}{'cut':>6}")
    for r in rows:
        cut = 100 * (1 - r["mttr_inframind_min"] / r["mttr_baseline_min"])
        print(f"{r['case']:<38}{str(r['rca_ok']):>7}{str(r['plan_ok']):>8}{str(r['k8s_ok']):>7}{r['k8s_default']:>14}"
              f"{r['mttr_baseline_min']:>10}m{r['mttr_inframind_min']:>10}m{cut:>5.0f}%")
    print("\nsensitivity to human triage time (baseline min / inframind min):")
    for r in rows:
        print(f"  {r['case']:<38}", {k: tuple(v) for k, v in r["sensitivity"].items()})
    print(f"\nASSUMPTIONS: notice={HUMAN_NOTICE_MIN}m triage={TRIAGE_MIN}m ack={ACK_MIN}m rework={REWORK_MIN}m "
          f"first_guess_wrong={FIRST_GUESS_WRONG_RATE}. Diagnosis time excludes LLM latency (LLM is off in the bench).")
    out = Path(__file__).parent / "results" / "mttr.json"
    out.parent.mkdir(exist_ok=True)
    out.write_text(json.dumps(rows, indent=2))
    print(f"saved {out}")


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--n", type=int, default=10)
    main(ap.parse_args().n)