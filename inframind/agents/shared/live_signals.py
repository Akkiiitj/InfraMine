"""Extra live detectors used by the monitoring subgraph."""
import os
import re

RECENT_S = 30 * 60
STARTUP_GRACE_S = 60
BAD_WAITING = {"CrashLoopBackOff", "ImagePullBackOff", "ErrImagePull", "CreateContainerConfigError",
               "InvalidImageName", "RunContainerError"}
WARNING_REASONS = {"OOMKilling", "Evicted", "BackOff", "Unhealthy", "Failed", "CreateContainerConfigError"}
ERR = re.compile(r"\b(ERROR|FATAL|CRITICAL)\b|Traceback|panic:")
FEATURES = ["cpu_usage_pct", "memory_pressure", "latency_ms", "error_rate", "request_rate", "pod_restarts"]


def bad_pods(pods, now):
    """Unready or recently restarted pods. A restart from hours ago is not an incident."""
    bad = []
    for p in pods:
        died = (p.get("last_terminated") or {}).get("ts")
        recent = p.get("restarts", 0) > 0 and (died is None or now - died <= RECENT_S)
        starting = (p.get("waiting_reason") not in BAD_WAITING and not p.get("restarts")
                    and p.get("age_s", STARTUP_GRACE_S) < STARTUP_GRACE_S)
        if recent or (not p.get("ready") and not starting):
            bad.append(p["name"])
    return bad


def _rollout_cutoff(raw):
    return float(raw.get("last_healthy_rollout_ts")
                 or (raw.get("k8s") or {}).get("last_healthy_rollout_ts") or 0.0)


def warning_events(raw, now):
    """Recent Warning events, only for pods that are still unhealthy."""
    k8s = raw.get("k8s") or {}
    sick = set(bad_pods(k8s.get("pods", []), now))
    cutoff = max(now - 900, _rollout_cutoff(raw))
    return sorted({f"{e['reason']}:{e['object']}" for e in k8s.get("events", [])
                   if e.get("reason") in WARNING_REASONS and e.get("ts", 0) >= cutoff
                   and e.get("object", "").removeprefix("pod/") in sick})


def error_timestamps(raw):
    """Accept both the flat fixture shape (raw['logs']) and the live one (raw['k8s']['logs'])."""
    cutoff = _rollout_cutoff(raw)
    flat = [l["ts"] for l in raw.get("logs", []) if l.get("level") == "ERROR" and l.get("ts", 0) >= cutoff]
    pods = ((raw.get("k8s") or {}).get("logs") or {}).values()
    return flat + [l["ts"] for lines in pods for l in lines
                   if l.get("ts", 0) >= cutoff and ERR.search(l.get("line", ""))]


def mlflow_anomaly(raw):
    """True/False from the registered IsolationForest, or None if disabled or unscorable."""
    if os.getenv("MLFLOW_ENABLED") != "1":
        return None
    metrics = dict(raw.get("metrics", {}))
    metrics.setdefault("cpu_usage_pct", metrics.get("cpu"))
    pods = (raw.get("k8s") or {}).get("pods")
    if pods is not None:
        metrics.setdefault("pod_restarts", sum(p.get("restarts", 0) for p in pods))
    row = [metrics.get(f) for f in FEATURES]
    if any(v is None for v in row):   # zero-filling would invent anomalies
        print(f"[Monitoring] MLflow skipped, missing {[f for f, v in zip(FEATURES, row) if v is None]}")
        return None
    try:
        import mlflow
        import mlflow.sklearn
        mlflow.set_tracking_uri(os.getenv("MLFLOW_TRACKING_URI", "http://localhost:5000"))
        name = os.getenv("MLFLOW_MODEL_NAME", "inframind-anomaly-detector")
        model = mlflow.sklearn.load_model(f"models:/{name}/{os.getenv('MLFLOW_STAGE', 'Staging')}")
        return bool(model.predict([row])[0] == -1)
    except Exception as e:
        print(f"[Monitoring] MLflow scoring failed: {e}")
        return None


# Direct symptoms for H7-H10. Without these, those incidents never pass Monitoring.
EXTRA_WEIGHTS = {"CPU Throttling": 0.70, "Severe CPU Throttling": 0.40,
                 "Disk Nearly Full": 0.70, "Certificate Errors": 0.70, "Retry Amplification": 0.85}
CERT = re.compile(r"x509:|certificate (has )?expired|SSL_ERROR_EXPIRED", re.I)


def extra_patterns(raw):
    m = raw.get("metrics", {})
    logs = ((raw.get("k8s") or {}).get("logs") or {}).values()
    found = []
    if m.get("cpu_throttled_ratio", 0) >= 0.25:
        found.append("CPU Throttling")
    if m.get("cpu_throttled_ratio", 0) >= 0.50:
        found.append("Severe CPU Throttling")
    if m.get("disk_used_ratio", 0) >= 0.90:
        found.append("Disk Nearly Full")
    if any(CERT.search(l.get("line", "")) for lines in logs for l in lines):
        found.append("Certificate Errors")
    if m.get("retry_amplification", 0) >= 3:
        found.append("Retry Amplification")
    return found