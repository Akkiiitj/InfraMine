import json
import subprocess
import time
from pathlib import Path

import numpy as np

from agents import ops
from agents.recovery_agent import recovery_subgraph as rec
from agents.shared import live_signals
from mlops.retraining.trainer import split_data

PLAN = {"strategy_id": "s", "safety_score": 0.9, "actions": [
    {"action_type": "SCALE_UP", "target": "inference-service", "parameters": {"replicas": 5}},
    {"action_type": "PATCH_HPA", "target": "inference-service", "parameters": {}},
    {"action_type": "RESTART", "target": "inference-service", "parameters": {}}]}


def fake_cluster(calls):
    def run(args, timeout=60):
        calls.append(list(args))
        out = ""
        if args[:2] == ["get", "deployment"]:
            out = json.dumps({"metadata": {"generation": 1}, "spec": {
                "replicas": 3, "selector": {"matchLabels": {"app": "x"}},
                "template": {"spec": {"containers": [{"name": "c"}]}}},
                "status": {"observedGeneration": 1, "replicas": 3, "readyReplicas": 3, "updatedReplicas": 3}})
        elif args[:2] == ["get", "hpa"]:
            out = json.dumps({"items": [{"metadata": {"name": "h"}, "spec": {
                "maxReplicas": 3, "scaleTargetRef": {"name": "inference-service"}}}]})
        elif args[:2] == ["get", "pods"]:
            out = json.dumps({"items": []})
        return subprocess.CompletedProcess(args, 0, out, "")
    return run


def pipeline(state):
    for node in (rec.policy_validation_node, rec.recovery_planner_node,
                 rec.failure_simulator_node, rec.kubernetes_executor_node, rec.recovery_verifier_node):
        state.update(node(state))
    if rec.route_after_verification(state) == "rollback":
        state.update(rec.rollback_node(state))
    state.update(rec.recovery_consensus_node(state))
    return state


def run_live(monkeypatch, mode, approved=False):
    calls = []
    monkeypatch.setenv("PIPELINE_MODE", "live")
    monkeypatch.setenv("REMEDIATION_MODE", mode)
    monkeypatch.setenv("VERIFY_SETTLE_S", "0")
    monkeypatch.setattr(rec, "_run_kubectl", fake_cluster(calls))
    raw = {"approval": {"granted": True}} if approved else {}
    return pipeline({"raw_signals": raw, "selected_plan": PLAN}), calls


def mutations(calls):
    return [c for c in calls if c[0] in ("scale", "patch", "rollout", "set")
            and "--dry-run=server" not in c and c[:2] != ["rollout", "status"]]


def test_approve_mode_waits(monkeypatch):
    state, calls = run_live(monkeypatch, "approve")
    assert state["consensus_state"] == "awaiting_approval" and not mutations(calls)


def test_observe_never_mutates_even_if_approved(monkeypatch):
    _, calls = run_live(monkeypatch, "observe", approved=True)
    assert not mutations(calls)


def test_hpa_raised_before_scale_and_restart_skipped(monkeypatch):
    state, calls = run_live(monkeypatch, "approve", approved=True)
    assert [c[0] for c in mutations(calls)] == ["patch", "scale"]
    report = state["raw_signals"]["recovery_report"]
    assert report["status"] == "SUCCESS_LIVE"
    assert report["executed_actions"][-1]["status"] == "skipped_already_healthy"


def test_allowlist_blocks_and_escalates(monkeypatch):
    monkeypatch.setenv("ALLOWED_DEPLOYMENTS", "something-else")
    state, calls = run_live(monkeypatch, "auto")
    assert not mutations(calls) and state["escalation_flag"]


def test_failed_verification_restores_previous_values(monkeypatch):
    calls = []
    good = fake_cluster(calls)
    monkeypatch.setenv("PIPELINE_MODE", "live")
    monkeypatch.setenv("REMEDIATION_MODE", "auto")

    def run(args, timeout=60):
        result = good(args, timeout)
        if args[:2] == ["rollout", "status"]:
            result.returncode = 1
        return result

    monkeypatch.setattr(rec, "_run_kubectl", run)
    pipeline({"raw_signals": {}, "selected_plan": PLAN})
    assert mutations(calls)[-2:][0][:2] == ["scale", "deployment/inference-service"]
    assert "--replicas=3" in mutations(calls)[-2] and mutations(calls)[-1][0] == "patch"


def test_detectors():
    healed = {"name": "a", "ready": True, "restarts": 2, "last_terminated": {"ts": 0}}
    starting = {"name": "b", "ready": False, "restarts": 0, "age_s": 5}
    broken = {"name": "c", "ready": False, "restarts": 0, "waiting_reason": "ImagePullBackOff", "age_s": 5}
    assert live_signals.bad_pods([healed, starting, broken], 10_000) == ["c"]
    raw = {"k8s": {"logs": {"p": [{"ts": 1, "line": "ERROR boom"}, {"ts": 2, "line": "INFO ok"}]}}}
    assert live_signals.error_timestamps(raw) == [1]


def test_postmortem_and_token(monkeypatch, tmp_path):
    monkeypatch.setenv("REPORTS_DIR", str(tmp_path))
    path, _ = ops.write_postmortem({"incident_id": "../../evil", "raw_signals": {}})
    assert path.startswith(str(tmp_path)) and ".." not in path
    monkeypatch.setenv("PIPELINE_MODE", "live")
    monkeypatch.delenv("APPROVAL_TOKEN", raising=False)
    assert not ops.check_token("anything")


def test_splits_do_not_overlap():
    X = np.arange(100).reshape(-1, 1)
    y = np.array([0, 1] * 50)
    parts = [set(p[0].ravel()) for p in split_data(X, y)]
    assert [len(p) for p in parts] == [60, 20, 20] and len(set.union(*parts)) == 100


def test_mlflow_corroboration(monkeypatch):
    from agents.monitoring_agent.monitoring_subgraph import create_monitoring_subgraph

    mlruns = Path(__file__).resolve().parents[1] / "mlruns"
    monkeypatch.setenv("MLFLOW_ENABLED", "1")
    monkeypatch.setenv("MLFLOW_ALLOW_FILE_STORE", "true")
    monkeypatch.setenv("MLFLOW_TRACKING_URI", str(mlruns))

    now = time.time()
    app = create_monitoring_subgraph()
    anom_metrics = {
        "cpu": 88.7,
        "memory_pressure": 0.512,
        "latency_ms": 390.0,
        "error_rate": 0.406,
        "request_rate": 754.1,
        "pod_restarts": 6,
    }
    solo = {"now": now, "metrics": anom_metrics}
    assert live_signals.mlflow_anomaly(solo) is True
    solo_out = app.invoke({"raw_signals": solo})
    assert solo_out["active_patterns"] == ["MLflow IsolationForest Anomaly"]
    assert solo_out["risk_score"] == 0.30
    assert solo_out["incident_declared"] is False

    paired = {
        **solo,
        "history": {"cpu": [(now - (20 - i) * 60, 40.0) for i in range(21)]},
    }
    out = app.invoke({"raw_signals": paired})
    patterns = out["active_patterns"]
    assert "MLflow IsolationForest Anomaly" in patterns
    assert "Cpu Spike Anomaly" in patterns
    assert out["risk_score"] > solo_out["risk_score"]


def test_patch_limits_cpu_live_and_rollback(monkeypatch):
    calls = []
    monkeypatch.setenv("PIPELINE_MODE", "live")
    monkeypatch.setenv("REMEDIATION_MODE", "auto")
    monkeypatch.setenv("VERIFY_SETTLE_S", "0")

    def run(args, timeout=60):
        calls.append(list(args))
        out = ""
        if args[:2] == ["get", "deployment"]:
            out = json.dumps({"metadata": {"generation": 1}, "spec": {
                "replicas": 2, "selector": {"matchLabels": {"app": "inference-service"}},
                "template": {"spec": {"containers": [{"name": "inference-service",
                                                      "resources": {"limits": {"cpu": "20m"}}}]}}},
                "status": {"observedGeneration": 1, "replicas": 2, "readyReplicas": 2, "updatedReplicas": 2}})
            return subprocess.CompletedProcess(args, 0, out, "")
        if args[:2] == ["get", "pods"]:
            out = json.dumps({"items": []})
            return subprocess.CompletedProcess(args, 0, out, "")
        if args[:2] == ["rollout", "status"]:
            return subprocess.CompletedProcess(args, 1, "", "simulated verify failure")
        return subprocess.CompletedProcess(args, 0, out, "")

    monkeypatch.setattr(rec, "_run_kubectl", run)
    plan = {"strategy_id": "strat-core", "safety_score": 0.85, "actions": [
        {"action_type": "PATCH_LIMITS", "target": "inference-service",
         "parameters": {"action": "raise_or_remove_cpu_limit"}}]}
    state = pipeline({"raw_signals": {}, "selected_plan": plan})
    muts = mutations(calls)
    assert muts[0] == ["set", "resources", "deployment/inference-service", "-n", "prod",
                       "-c", "inference-service", "--limits=cpu=200m"]
    assert muts[1] == ["set", "resources", "deployment/inference-service", "-n", "prod",
                       "-c", "inference-service", "--limits=cpu=20m"]
    assert state["raw_signals"]["recovery"]["rollback_results"][0]["status"] == "restored"    