"""Postmortem JSON, Slack notice, /metrics, Alertmanager webhook, approval auth."""
import hmac
import json
import os
import re
import threading
import time
import urllib.request
from collections import Counter

_lock = threading.Lock()
_counts = Counter()
_claimed = set()
_started = {}
_healthy_rollouts = {}


def record_healthy_rollout(namespace: str, service: str, ts: float = None) -> float:
    """Record timestamp when a deployment verified healthy after remediation."""
    val = float(ts or time.time())
    key = (namespace, service)
    with _lock:
        _healthy_rollouts[key] = max(_healthy_rollouts.get(key, 0.0), val)
        return _healthy_rollouts[key]


def get_last_healthy_rollout(namespace: str, service: str) -> float:
    """Return latest verified healthy rollout timestamp for (namespace, service)."""
    with _lock:
        return _healthy_rollouts.get((namespace, service), 0.0)


def _plain(o):
    if hasattr(o, "model_dump"):
        return o.model_dump()
    return str(o)


def check_token(supplied, env="APPROVAL_TOKEN"):
    """Live mode fails closed when no token is configured."""
    expected = os.getenv(env, "")
    if not expected:
        return os.getenv("PIPELINE_MODE", "fixture").lower() != "live"
    return hmac.compare_digest((supplied or "").encode(), expected.encode())


def claim(incident_id):
    """False if this incident was already approved (stops double execution)."""
    with _lock:
        if incident_id in _claimed:
            return False
        _claimed.add(incident_id)
        return True


def write_postmortem(state, started=None):
    raw = state.get("raw_signals") or {}
    incident_id = re.sub(r"[^A-Za-z0-9_\-]", "_", str(state.get("incident_id") or "unknown"))[:80]
    with _lock:
        started = started or _started.get(incident_id) or time.time()
        _started[incident_id] = started
    recovery = raw.get("recovery_report") or {}
    verified_at = recovery.get("verified_at")
    pods = (raw.get("k8s") or {}).get("pods", [])
    onsets = [p["last_terminated"]["ts"] for p in pods
              if p.get("last_terminated") and 0 <= started - p["last_terminated"]["ts"] <= 1800]
    report = {
        "incident_id": incident_id,
        "incident_declared": bool(state.get("incident_declared")),
        "risk_score": state.get("risk_score"),
        "root_cause": state.get("root_cause_declared"),
        "escalated": bool(state.get("escalation_flag")),
        "escalation_reason": state.get("escalation_reason"),
        "timestamps": {"first_container_death": min(onsets) if onsets else None,
                       "pipeline_started": started, "report_written": time.time(), "verified": verified_at},
        "seconds_start_to_verified": round(verified_at - started, 1) if verified_at else None,
        "rca_report": raw.get("rca_report"),
        "opt_report": raw.get("opt_report"),
        "recovery_report": recovery or None,
    }
    folder = os.getenv("REPORTS_DIR", "reports")
    os.makedirs(folder, exist_ok=True)
    path = os.path.join(folder, f"{incident_id}.json")
    with open(path, "w") as f:
        json.dump(report, f, indent=2, default=_plain)
    return path, report


def notify_slack(report):
    url = os.getenv("SLACK_WEBHOOK_URL")
    if not url:
        return
    rca = report.get("rca_report") or {}
    status = (report.get("recovery_report") or {}).get("status", "ESCALATED" if report["escalated"] else "OK")
    text = (f"*InfraMind {status}*\nRoot cause: {report['root_cause']}\n"
            f"Confidence: {rca.get('confidence', 'n/a')}\nIncident: `{report['incident_id']}`")
    if report["escalated"]:
        base = os.getenv("PUBLIC_URL", "http://localhost:8080")
        text += (f"\nApprove:\n```curl -X POST {base}/approve/{report['incident_id']} "
                 "-H \"X-Approval-Token: $APPROVAL_TOKEN\" -H 'Content-Type: application/json' "
                 "-d '{\"approved\": true}'```")
    try:
        req = urllib.request.Request(url, data=json.dumps({"text": text}).encode(),
                                     headers={"Content-Type": "application/json"})
        urllib.request.urlopen(req, timeout=5).close()
    except Exception as e:
        print(f"[ops] Slack notification failed: {e}")


def on_run_complete(state, started=None):
    """Never let reporting break the pipeline."""
    try:
        if not (state.get("incident_declared") or state.get("escalation_flag")):
            with _lock:
                _counts["healthy_runs"] += 1
            return None
        path, report = write_postmortem(state, started)
        status = (report["recovery_report"] or {}).get("status")
        rejected = (report["opt_report"] or {}).get("rejected", [])
        with _lock:
            if started is not None:   # an approval re-reports the same incident
                _counts["incidents"] += bool(report["incident_declared"])
                _counts["escalations"] += report["escalated"]
                _counts["vetoes"] += sum("blocked by RCA" in r.get("why", "") for r in rejected)
            if status in ("SUCCESS_LIVE", "SUCCESS_SIMULATED"):
                _counts["recoveries"] += 1
                _counts["recovery_seconds_sum"] += report["seconds_start_to_verified"] or 0
        notify_slack(report)
        return path
    except Exception as e:
        print(f"[ops] postmortem failed: {e}")
        return None


def metrics_text():
    names = ["incidents", "escalations", "vetoes", "recoveries", "healthy_runs", "recovery_seconds_sum"]
    with _lock:
        return "".join(f"# TYPE inframind_{n}_total counter\ninframind_{n}_total {_counts[n]}\n" for n in names)


def build_router(trigger_pipeline, pipeline_status):
    from fastapi import APIRouter, BackgroundTasks, Header, HTTPException
    from fastapi.responses import PlainTextResponse

    router = APIRouter()

    @router.get("/metrics")
    def metrics():
        return PlainTextResponse(metrics_text())

    @router.post("/webhook/alertmanager")
    def alertmanager(payload: dict, background_tasks: BackgroundTasks, authorization: str = Header(default="")):
        if not check_token(authorization.removeprefix("Bearer "), "WEBHOOK_TOKEN"):
            raise HTTPException(401, "bad token")
        if payload.get("status") != "firing":
            return {"ignored": "not firing"}
        res = trigger_pipeline(background_tasks, None)
        if res.get("deduplicated"):
            return {"ignored": res["message"], "incident_id": res["incident_id"], "deduplicated": True}
        return res

    return router