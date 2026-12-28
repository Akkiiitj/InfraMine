"""
Recovery subgraph: policy gate -> plan -> server-side dry run -> execute -> verify -> restore.

PIPELINE_MODE     fixture (simulate) | live (kubectl)
REMEDIATION_MODE  observe (never mutate) | approve (human first) | auto
                  default: approve when live, auto in fixture mode
"""
import json
import math
import os
import re
import subprocess
import time

from langgraph.graph import StateGraph, END
from agents import ops
from agents.orchestrator.cognitive_state import CognitiveState

NON_CLUSTER_ACTIONS = {"REVIEW", "INVESTIGATE", "ALERT_RULE"}
LIVE_ACTIONS = {"RESTART", "SCALE_UP", "ROLLBACK", "PATCH_HPA", "PATCH_LIMITS"}
ORDER = {"PATCH_HPA": 0, "SCALE_UP": 1}   # raise the HPA ceiling BEFORE scaling
NAME_RE = re.compile(r"^[a-z0-9]([a-z0-9.\-]*[a-z0-9])?$")


def _live():
    return os.getenv("PIPELINE_MODE", "fixture").strip().lower() == "live"


def _remediation_mode():
    mode = os.getenv("REMEDIATION_MODE", "approve" if _live() else "auto").strip().lower()
    return mode if mode in ("observe", "approve", "auto") else "observe"


def _csv(name):
    return {x.strip() for x in os.getenv(name, "").split(",") if x.strip()}


def _extract_plan(plan):
    if plan is None:
        return None
    get = plan.get if isinstance(plan, dict) else lambda k: getattr(plan, k, None)
    return {
        "strategy_id": get("strategy_id"),
        "actions": [a if isinstance(a, dict) else a.model_dump() for a in (get("actions") or [])],
        "safety_score": get("safety_score"),
        "cost_estimate": get("cost_estimate"),
    }


def _recovery_state(raw):
    rec = dict((raw or {}).get("recovery", {}))
    rec["trail"] = list(rec.get("trail", []))
    return rec


def _run_kubectl(args, timeout=60):
    try:
        return subprocess.run(["kubectl", *args], capture_output=True, text=True, timeout=timeout)
    except Exception as e:   # missing binary or timeout must not crash the pipeline
        return subprocess.CompletedProcess(args, 1, "", str(e))


def _kubectl_json(args):
    r = _run_kubectl([*args, "-o", "json"])
    if r.returncode != 0:
        raise RuntimeError(r.stderr.strip() or "kubectl failed")
    return json.loads(r.stdout)


def _target_namespace(raw):
    return ((raw.get("k8s") or {}).get("namespace")
            or os.getenv("TARGET_NAMESPACE", "prod").strip() or "prod")


def _deployment(name, ns):
    d = _kubectl_json(["get", "deployment", name, "-n", ns])
    spec, status = d["spec"], d.get("status", {})
    containers = spec["template"]["spec"]["containers"]
    selector = ",".join(f"{k}={v}" for k, v in spec["selector"].get("matchLabels", {}).items())
    want = spec.get("replicas", 1)
    healthy = (status.get("observedGeneration", 0) >= d["metadata"].get("generation", 0)
               and status.get("readyReplicas", 0) == want
               and status.get("updatedReplicas", 0) == want
               and status.get("replicas", 0) == want)
    return {"replicas": want, "healthy": healthy, "selector": selector,
            "container": containers[0]["name"],
            "memory": containers[0].get("resources", {}).get("limits", {}).get("memory"),
            "cpu": containers[0].get("resources", {}).get("limits", {}).get("cpu")}


def _restart_counts(selector, ns):
    items = _kubectl_json(["get", "pods", "-n", ns, "-l", selector])["items"]
    return {p["metadata"]["name"]: sum(c.get("restartCount", 0)
                                       for c in p.get("status", {}).get("containerStatuses", []))
            for p in items}


def _find_hpa(target, ns):
    for h in _kubectl_json(["get", "hpa", "-n", ns])["items"]:
        if h["spec"]["scaleTargetRef"]["name"] == target:
            return {"name": h["metadata"]["name"], "max": h["spec"]["maxReplicas"]}
    raise RuntimeError(f"no HPA targets deployment/{target}")


def _mem_mi(value):
    for suffix, mul in (("Gi", 1024), ("Mi", 1), ("G", 953.674), ("M", 0.953674)):
        if str(value).endswith(suffix):
            return float(str(value)[:-len(suffix)]) * mul
    raise ValueError(f"cannot parse memory quantity {value!r}")


def _build_command(item, ns, plan_actions):
    """Return (kubectl args, undo args or None). Reads live state so undo restores exact values."""
    atype, target, params = item["action_type"], item["target"], item["parameters"]
    dep = _deployment(target, ns)
    ref = f"deployment/{target}"
    max_cap = int(os.getenv("MAX_REPLICAS", "10"))

    if atype == "RESTART":
        return ["rollout", "restart", ref, "-n", ns], None
    if atype == "ROLLBACK":
        return ["rollout", "undo", ref, "-n", ns], None
    if atype == "SCALE_UP":
        replicas = min(int(params.get("replicas", dep["replicas"] + 2)), max_cap)
        if replicas <= dep["replicas"]:
            return None, None
        return (["scale", ref, f"--replicas={replicas}", "-n", ns],
                ["scale", ref, f"--replicas={dep['replicas']}", "-n", ns])
    if atype == "PATCH_HPA":
        hpa = _find_hpa(target, ns)
        scale = next((a["parameters"].get("replicas") for a in plan_actions
                      if a["action_type"] == "SCALE_UP" and a["target"] == target), None)
        new_max = min(int(params.get("max") or scale or math.ceil(hpa["max"] * 1.5)), max_cap)
        new_max = max(new_max, math.ceil(hpa["max"] * 1.5) if new_max <= hpa["max"] else new_max)
        new_max = min(new_max, max_cap)
        if new_max <= hpa["max"]:
            return None, None
        patch = lambda n: ["patch", "hpa", hpa["name"], "-n", ns, "--type=merge",
                           "-p", json.dumps({"spec": {"maxReplicas": n}})]
        return patch(new_max), patch(hpa["max"])
    if atype == "PATCH_LIMITS":
        action_name = str(params.get("action", ""))
        if "cpu" in action_name:
            setter = lambda v: ["set", "resources", ref, "-n", ns, "-c", dep["container"], f"--limits=cpu={v}"]
            old_cpu = dep.get("cpu") or "20m"
            return setter("200m"), setter(old_cpu)
        if "memory" not in action_name or not dep["memory"]:
            raise RuntimeError("live mode only raises an existing memory limit")
        old = _mem_mi(dep["memory"])
        new = min(math.ceil(old * 1.5), int(os.getenv("MAX_MEMORY_MI", "4096")))
        if new <= old:
            return None, None
        setter = lambda v: ["set", "resources", ref, "-n", ns, "-c", dep["container"], f"--limits=memory={v}"]
        return setter(f"{new}Mi"), setter(dep["memory"])
    raise RuntimeError(f"no live handler for {atype}")


def _blocked_reason(item, ns):
    allowed_actions = _csv("ALLOWED_ACTIONS") or LIVE_ACTIONS
    allowed_targets = _csv("ALLOWED_DEPLOYMENTS") or {os.getenv("TARGET_SERVICE", "inference-service")}
    if item["action_type"] not in LIVE_ACTIONS:
        return "unsupported_in_live"
    if item["action_type"] not in allowed_actions:
        return "action_not_allowlisted"
    if item["target"] not in allowed_targets or not NAME_RE.match(item["target"]):
        return "target_not_allowlisted"
    if not NAME_RE.match(ns):
        return "invalid_namespace"
    return None


def policy_validation_node(state: CognitiveState):
    raw = dict(state.get("raw_signals", {}) or {})
    rec = {"trail": []}
    plan = _extract_plan(state.get("selected_plan"))
    valid = bool(plan and plan.get("strategy_id") and plan.get("actions"))
    mode = _remediation_mode()
    approved = bool((raw.get("approval") or {}).get("granted"))
    gate = None
    if valid and mode == "observe":
        gate = "observe_only"
    elif valid and not approved:
        floor = float(os.getenv("AUTO_MIN_SAFETY", "0.8"))
        needs_human = bool((raw.get("opt_report") or {}).get("approval_required"))
        if mode == "approve" or needs_human or (plan.get("safety_score") or 0) < floor:
            gate = "awaiting_approval"
    msg = f"[policy] valid={valid} mode={mode} approved={approved} gate={gate or 'open'}"
    print(f"[Recovery] {msg}")
    rec["trail"].append(msg)
    rec.update(plan=plan, gate=gate)
    return {"validation_status": valid, "raw_signals": {**raw, "recovery": rec}}


def recovery_planner_node(state: CognitiveState):
    raw = dict(state.get("raw_signals", {}) or {})
    rec = _recovery_state(raw)
    actions = (rec.get("plan") or {}).get("actions", [])
    ordered = sorted(actions, key=lambda a: ORDER.get(a.get("action_type"), 2))
    rec["planned_actions"] = [{
        "step": i, "action_type": a.get("action_type", "UNKNOWN"), "target": a.get("target", "unknown"),
        "parameters": dict(a.get("parameters") or {}),
    } for i, a in enumerate(ordered, 1)]
    rec["trail"].append(f"[planner] {len(rec['planned_actions'])} action(s)")
    return {"raw_signals": {**raw, "recovery": rec}}


def failure_simulator_node(state: CognitiveState):
    """Fixture: structural check. Live: kubectl --dry-run=server (RBAC and admission included)."""
    raw = dict(state.get("raw_signals", {}) or {})
    rec = _recovery_state(raw)
    ns = _target_namespace(raw)
    ok = bool(state.get("validation_status")) and bool(rec.get("planned_actions"))
    if ok and _live() and rec.get("gate") != "observe_only":
        for item in rec["planned_actions"]:
            if item["action_type"] in NON_CLUSTER_ACTIONS or _blocked_reason(item, ns):
                continue
            try:
                cmd, _ = _build_command(item, ns, rec["planned_actions"])
                if cmd and item["action_type"] != "RESTART":   # rollout restart has no dry run
                    r = _run_kubectl([*cmd, "--dry-run=server"])
                    if r.returncode != 0:
                        raise RuntimeError(r.stderr.strip())
            except Exception as e:
                ok = False
                rec["trail"].append(f"[dry-run] {item['action_type']} {item['target']} failed: {e}")
    rec["trail"].append(f"[dry-run] passed={ok} ({'server' if _live() else 'simulated'})")
    return {"dry_run_success": ok, "raw_signals": {**raw, "recovery": rec}}


def kubernetes_executor_node(state: CognitiveState):
    raw = dict(state.get("raw_signals", {}) or {})
    rec = _recovery_state(raw)
    ns = _target_namespace(raw)
    executed, undo = [], []
    rec.update(executed_actions=executed, undo=undo)

    if rec.get("gate") or not state.get("dry_run_success"):
        rec["trail"].append(f"[executor] nothing executed ({rec.get('gate') or 'dry run failed'})")
        return {"execution_success": False, "raw_signals": {**raw, "recovery": rec}}

    seen_restarts = {p["name"]: p.get("restarts", 0) for p in (raw.get("k8s") or {}).get("pods", [])}
    failed = unhandled = handled = 0

    for item in rec.get("planned_actions", []):
        atype = item["action_type"]
        out = dict(item)
        executed.append(out)
        if atype in NON_CLUSTER_ACTIONS:
            out["status"] = "ticket_noted"
            continue
        if not _live():
            out["status"] = "simulated_success"
            handled += 1
            continue
        blocked = _blocked_reason(item, ns)
        if blocked:
            out["status"] = blocked
            unhandled += 1
            continue
        try:
            # Reconciliation guard: only restarts are pointless once K8s has healed.
            # Rollback/limits/scale still matter, because a restart can hide the cause.
            if atype == "RESTART":
                dep = _deployment(item["target"], ns)
                now_counts = _restart_counts(dep["selector"], ns)
                new_restarts = any(n > seen_restarts.get(p, 0) for p, n in now_counts.items())
                if dep["healthy"] and not new_restarts:
                    out["status"] = "skipped_already_healthy"
                    handled += 1
                    continue
            cmd, inverse = _build_command(item, ns, rec["planned_actions"])
            if cmd is None:
                out["status"] = "skipped_no_change"
                handled += 1
                continue
            r = _run_kubectl(cmd)
            out.update(cmd="kubectl " + " ".join(cmd), stdout=r.stdout.strip(), stderr=r.stderr.strip(),
                       status="success" if r.returncode == 0 else "failed", at=time.time())
            rec["trail"].append(f"[executor] {out['cmd']} -> {out['status']}")
            if r.returncode != 0:
                failed += 1
                break   # do not continue a half-applied plan
            handled += 1
            undo.append({"target": item["target"], "action_type": atype, "cmd": inverse})
        except Exception as e:
            out.update(status="error", stderr=str(e))
            rec["trail"].append(f"[executor] {atype} {item['target']}: {e}")
            failed += 1
            break

    ok = failed == 0 and (handled > 0 or unhandled == 0)
    return {"execution_success": ok, "raw_signals": {**raw, "recovery": rec}}


def recovery_verifier_node(state: CognitiveState):
    raw = dict(state.get("raw_signals", {}) or {})
    rec = _recovery_state(raw)
    ns = _target_namespace(raw)
    verified = bool(state.get("execution_success"))
    ran = rec.get("executed_actions", [])
    targets = sorted({a["target"] for a in ran
                      if a.get("status") in ("success", "skipped_already_healthy", "skipped_no_change")})
    if verified and _live():
        verified = bool(targets)   # nothing touched means nothing was proven
        for t in targets:
            r = _run_kubectl(["rollout", "status", f"deployment/{t}", "-n", ns, "--timeout=120s"], timeout=130)
            ok = r.returncode == 0
            if ok:
                try:
                    selector = _deployment(t, ns)["selector"]
                    before = _restart_counts(selector, ns)
                    time.sleep(float(os.getenv("VERIFY_SETTLE_S", "30")))
                    after = _restart_counts(selector, ns)
                    ok = _deployment(t, ns)["healthy"] and all(after[p] <= before.get(p, 0) for p in after)
                except Exception as e:
                    rec["trail"].append(f"[verifier] {e}")
                    ok = False
            rec["trail"].append(f"[verifier] deployment/{t} stable={ok}")
            verified = verified and ok
    rec["success_criteria"] = (raw.get("opt_report") or {}).get("success_criteria", "service metrics stabilize")
    rec["verified_at"] = time.time() if verified else None
    if verified and _live():
        for t in targets:
            ops.record_healthy_rollout(ns, t, rec["verified_at"])
    return {"verification_success": verified, "raw_signals": {**raw, "recovery": rec}}


def rollback_node(state: CognitiveState):
    """Restore the exact previous values of whatever this run changed."""
    raw = dict(state.get("raw_signals", {}) or {})
    rec = _recovery_state(raw)
    results = []
    for u in reversed(rec.get("undo", [])):
        if not u["cmd"]:
            results.append({**u, "status": "manual_review"})   # undoing a rollback would redeploy the bad version
            continue
        r = _run_kubectl(u["cmd"])
        results.append({**u, "status": "restored" if r.returncode == 0 else "restore_failed"})
    rec["rollback_results"] = results
    rec["trail"].append(f"[rollback] {[(x['action_type'], x['status']) for x in results] or 'nothing to restore'}")
    return {"raw_signals": {**raw, "recovery": rec}}


def recovery_consensus_node(state: CognitiveState):
    raw = dict(state.get("raw_signals", {}) or {})
    rec = _recovery_state(raw)
    verified = bool(state.get("verification_success"))
    ran = rec.get("executed_actions", [])
    gate = rec.get("gate")
    reason = None
    if gate == "observe_only":
        status, consensus = "OBSERVED_ONLY", "observed"
    elif gate == "awaiting_approval":
        status, consensus = "AWAITING_APPROVAL", "awaiting_approval"
        reason = "Plan is ready and needs operator approval."
    elif verified:
        cluster = [a for a in ran if a["action_type"] not in NON_CLUSTER_ACTIONS]
        if cluster and all(a.get("status") == "skipped_already_healthy" for a in cluster):
            status = "SKIPPED_ALREADY_HEALTHY"
        else:
            status = "SUCCESS_LIVE" if _live() else "SUCCESS_SIMULATED"
        consensus = "resolved"
    else:
        status, consensus = "NEEDS_HUMAN", "failed_needs_human"
        reason = "Recovery did not verify; see recovery trail."
    print(f"[Recovery] Consensus: {status}")
    rec["trail"].append(f"[consensus] status={status}")
    report = {
        "status": status, "simulated": not _live(), "strategy_id": (rec.get("plan") or {}).get("strategy_id"),
        "planned_actions": rec.get("planned_actions", []), "executed_actions": ran,
        "rollback_results": rec.get("rollback_results", []), "verification_success": verified,
        "verified_at": rec.get("verified_at"), "trail": rec["trail"],
    }
    return {"escalation_flag": reason is not None, "escalation_reason": reason, "consensus_state": consensus,
            "raw_signals": {**raw, "recovery": rec, "recovery_report": report}}


def route_after_verification(state: CognitiveState):
    rec = (state.get("raw_signals") or {}).get("recovery", {})
    return "consensus" if state.get("verification_success") or rec.get("gate") else "rollback"


def create_recovery_subgraph():
    workflow = StateGraph(CognitiveState)
    for name, fn in [("policy_validation", policy_validation_node), ("recovery_planner", recovery_planner_node),
                     ("failure_simulator", failure_simulator_node), ("kubernetes_executor", kubernetes_executor_node),
                     ("recovery_verifier", recovery_verifier_node), ("rollback", rollback_node),
                     ("consensus", recovery_consensus_node)]:
        workflow.add_node(name, fn)
    workflow.set_entry_point("policy_validation")
    workflow.add_edge("policy_validation", "recovery_planner")
    workflow.add_edge("recovery_planner", "failure_simulator")
    workflow.add_edge("failure_simulator", "kubernetes_executor")
    workflow.add_edge("kubernetes_executor", "recovery_verifier")
    workflow.add_conditional_edges("recovery_verifier", route_after_verification,
                                   {"consensus": "consensus", "rollback": "rollback"})
    workflow.add_edge("rollback", "consensus")
    workflow.add_edge("consensus", END)
    return workflow.compile()