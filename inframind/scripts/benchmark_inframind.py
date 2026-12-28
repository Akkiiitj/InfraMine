#!/usr/bin/env python3
"""Case matrix: many symptoms boil down to 10 causes and 3 outcomes (fix, ask a human, ignore).
Adding a case is one row. Run: python -m scripts.benchmark_inframind"""
import os
import sys
import uuid

from agents.monitoring_agent.monitoring_subgraph import _scenarios
from agents.orchestrator.langgraph_flow import create_cognitive_graph
from agents.shared import fixtures as base
from agents.shared import fixtures_extra as x

NOW = 1781345100.0


def pod(name, app, ready=True, restarts=0, version="v1", died=None, **more):
    return {"name": name, "app": app, "node": "node-1", "ready": ready, "restarts": restarts,
            "version": version, "limits": {"memory": "1Gi"},
            "last_terminated": {"reason": "Error", "exitCode": 1, "ts": NOW - died} if died else None, **more}


def scene(service, pods, events=(), logs=None, deploy=None):
    """events: (pod, reason, message). logs: {pod: line}. deploy: version shipped 15m ago."""
    return lambda: {
        "service": service, "now": NOW, "metrics": {"cpu": 25.0, "memory_pressure": 0.4}, "history": {},
        "events": [{"ts": NOW - 900, "type": "deploy", "service": service, "version": deploy}] if deploy else [],
        "k8s": {"namespace": "prod", "pods": pods,
                "events": [{"ts": NOW - 120, "reason": r, "type": "Warning", "object": f"pod/{p}", "message": m}
                           for p, r, m in events],
                "logs": {p: [{"ts": NOW - 300 + i * 10, "line": line} for i in range(6)]
                         for p, line in (logs or {}).items()}}}


def silent(prefix):
    return lambda: next(v for k, v in _scenarios().items() if k.startswith(prefix))


# (what you see, what it really is, factory, expect cause, action that must be selected, baseline vetoed)
# "-" = not checked
CASES = [
    ("OOMKills, traffic up", "traffic surge", base.traffic_surge_incident, "H2", "-", True),
    ("OOMKills, traffic flat", "memory leak", base.memory_leak_incident, "H1", "rollback_deployment", True),
    ("Checkout failing", "redis is down", base.dependency_outage_incident, "H4", "restore_dependency", "-"),
    ("Crashes after a release", "bad deploy", scene(
        "checkout", [pod("c-new", "checkout", False, 4, "v2", 300), pod("c-old", "checkout")],
        logs={"c-new": 'ERROR KeyError: "discount_code"'}, deploy="v2"), "H3", "rollback_deployment", "-"),
    ("Pod will not start", "missing secret", scene(
        "billing", [pod("b-1", "billing", False, 3)],
        [("b-1", "Failed", 'Error: secret "db-creds" not found')]), "H6", "-", "-"),
    ("Rollout stuck", "bad image tag", scene(
        "web", [pod("w-new", "web", False, version="bad", waiting_reason="ImagePullBackOff"), pod("w-old", "web")],
        [("w-new", "Failed", "Error: ImagePullBackOff")], deploy="bad"), "H6", "rollback_config", "-"),
    ("Pods evicted", "node memory pressure", scene(
        "api", [pod("a-1", "api", False), pod("a-2", "api", False)],
        [(n, "Evicted", "The node was low on resource: memory.") for n in ("a-1", "a-2")]),
     "H5", "cordon_and_drain_node", "-"),
    ("Slow, node CPU fine", "CPU limit too low", x.cpu_throttling_incident, "H7", "raise_or_remove_cpu_limit", True),
    ("Slow and restarting", "CPU limit too low", lambda: x.cpu_throttling_incident(restarts=1),
     "H7", "raise_or_remove_cpu_limit", True),
    ("Pod evicted", "disk full, not node memory", x.disk_full_incident, "H8", "free_disk_or_expand_volume", True),
    ("Users fail, pods green", "expired certificate", x.cert_expiry_incident, "H9", "renew_certificate", "-"),
    ("Restarting, TLS errors", "expired certificate", lambda: x.cert_expiry_incident(restarts=1),
     "H9", "renew_certificate", True),
    ("Pool exhausted, CPU high", "retry storm", x.retry_storm_incident, "H10", "enable_circuit_breaker", True),
    ("No fresh metrics", "monitoring is blind", x.stale_telemetry_incident, None, "-", "-"),
    ("Backup never ran", "dead cron job", x.missed_heartbeat_incident, None, "-", "-"),
    ("Blind and backup dead", "two silent failures", x.stale_and_missed_incident, None, "-", "-"),
    ("One host erroring", "fleet divergence", x.fleet_divergence_incident, None, "-", "-"),
    ("Creeping memory after deploy", "early leak", silent("1."), "-", "-", "-"),
    ("One stale host, bad release", "partial rollout", silent("2."), "-", "-", "-"),
    ("Backup silent for 3 days", "dead cron job", silent("3."), None, "-", "-"),
    ("All green", "healthy", scene("api", [pod("a-1", "api")]), None, "-", "-"),
    ("Restarted 5h ago", "already healed", scene("api", [pod("a-1", "api", True, 1, died=18000)]), None, "-", "-"),
    ("Old BackOff event", "already healed", scene(
        "api", [pod("a-1", "api")], [("a-1", "BackOff", "Back-off restarting failed container")]), None, "-", "-"),
    ("Pod 10s old", "still starting", scene("api", [pod("a-1", "api", False, age_s=10)]), None, "-", "-"),
]


def main():
    os.environ["PIPELINE_MODE"] = "fixture"
    os.environ["REMEDIATION_MODE"] = "auto"
    graph = create_cognitive_graph()
    rows, failures = [], []
    for seen, truth, factory, cause, must_select, veto in CASES:
        out = graph.invoke({"incident_id": str(uuid.uuid4()), "raw_signals": factory(),
                            "active_patterns": [], "escalation_flag": False, "incident_declared": False})
        raw = out.get("raw_signals") or {}
        rca, opt = raw.get("rca_report") or {}, raw.get("opt_report") or {}
        got = rca.get("hypothesis_id")
        steps = [s["action"] for s in opt.get("steps", [])]
        vetoed = [r["id"] for r in opt.get("rejected", []) if "blocked by RCA" in r.get("why", "")]
        status = (raw.get("recovery_report") or {}).get("status")
        outcome = status or ("ASK HUMAN" if out.get("escalation_flag") else "IGNORE")
        if cause != "-" and got != cause:
            failures.append(f"{seen}: cause {got}, expected {cause}")
        if must_select != "-" and must_select not in steps:
            failures.append(f"{seen}: selected {steps}, expected {must_select}")
        if veto != "-" and ("strat-k8s-default" in vetoed) != veto:
            failures.append(f"{seen}: vetoed {vetoed}")
        conf = f"{got} {rca['confidence']:.2f}" if got else "-"
        rows.append(f"| {seen} | {truth} | {', '.join(out.get('active_patterns') or []) or '-'} | {conf} "
                    f"| {' + '.join(steps) or '-'} | {', '.join(vetoed) or '-'} | {outcome} |")
    print("| You see | It really is | Monitoring | Cause | Plan | Vetoed | Outcome |")
    print("|---|---|---|---|---|---|---|")
    print("\n".join(rows))
    print(f"\n{len(CASES)} cases, {len(failures)} expectation failures")
    print("\n".join(failures))
    sys.exit(1 if failures else 0)


if __name__ == "__main__":
    main()