"""H7-H10: log signatures, causal edges, verifiers and actions, registered into rca_subgraph."""
import re

# These must run FIRST: the generic patterns would otherwise claim the line
# (DiskPressure -> evict, "timed out (cpu throttled)" -> timeout,
#  "SSL_ERROR_EXPIRED connecting to x:443" -> dependency).
SIGS = [
    ("cpu_throttle", re.compile(r"cfs_quota|cpu throttl|throttled_periods", re.I)),
    ("disk_full", re.compile(r"no space left on device|ENOSPC|DiskPressure|ephemeral-storage", re.I)),
    ("cert_expiry", re.compile(r"x509:|certificate has expired|certificate expired|SSL_ERROR_EXPIRED", re.I)),
    ("retry_storm", re.compile(r"retry(?:ing)?\s+(?:attempt\s+)?\d+|max retries exceeded|"
                               r"connection pool exhausted|too many open connections", re.I)),
]
KIND = {"cpu_throttle": "CPU Throttling", "disk_full": "Disk Full",
        "cert_expiry": "Certificate Expired", "retry_storm": "Retry Storm"}
EDGES = {
    "CPU Throttling": ["Timeout", "Probe Failure", "Service Disruption"],
    "Disk Full": ["Evicted", "Pod Restart", "Service Disruption"],
    "Certificate Expired": ["Dependency Error", "Service Disruption"],
    "Retry Storm": ["Dependency Error", "CPU Saturation", "Timeout", "Service Disruption"],
}


def _verify(category, label, metric, limit):
    def check(c):
        pods = [p for p, b in c["findings"]["by_pod"].items() if b["categories"].get(category)]
        if not pods:
            return [(-2.0, f"no {label} evidence")], [], "none"
        checks = [(2.5, f"{label} evidence in {pods}")]
        value = c["metrics"].get(metric) if metric else None
        if value is not None:
            if value >= limit:
                checks.append((1.0, f"{metric}={value} is at or above {limit}"))
            else:
                checks.append((-1.0, f"{metric}={value} is below {limit}"))
        return checks, pods, f"{label} on {pods[0]}"
    return check


_v_cpu_throttle = _verify("cpu_throttle", "CPU throttling", "cpu_throttled_ratio", 0.25)
_v_disk_full = _verify("disk_full", "disk exhaustion", "disk_used_ratio", 0.90)
_v_cert_expiry = _verify("cert_expiry", "expired certificate", None, None)
_v_retry_storm = _verify("retry_storm", "retry storm", "retry_amplification", 3.0)

CATALOG = {
    "H7": ("CPU throttling in {svc}", _v_cpu_throttle, ["Throttled periods high", "Node CPU looks normal"]),
    "H8": ("Disk exhaustion in {svc}", _v_disk_full, ["ENOSPC errors", "Ephemeral-storage eviction"]),
    "H9": ("Certificate expiry in {svc}", _v_cert_expiry, ["x509 errors", "Infra healthy, users failing"]),
    "H10": ("Retry storm from {svc}", _v_retry_storm, ["Downstream call rate amplified", "Pool exhaustion"]),
}
DO_NOT_DO = {
    "H7": ["restart_only (same limit, same throttling)", "scale_out (each new pod has the same CPU limit)"],
    "H8": ["restart_only (the disk fills again)"],
    "H9": ["restart_only (the certificate is still expired)"],
    "H10": ["restart_callers (they reconnect all at once)", "scale_out_callers (more retries downstream)"],
}
K8S_GAP = {
    "H7": "Pods stay Ready while the CPU limit starves them; node CPU looks fine.",
    "H8": "Kubernetes evicts and reschedules, but whatever fills the disk keeps writing.",
    "H9": "Probes can pass while every TLS call fails.",
    "H10": "Autoscaling the callers multiplies the retries.",
}
PLAYBOOK = {
    "H7": ["raise_or_remove_cpu_limit", "right_size_cpu_requests"],
    "H8": ["free_disk_or_expand_volume", "rotate_or_cap_logs", "find_top_disk_writer"],
    "H9": ["renew_certificate", "fix_rotation_job_or_cert_manager", "add_expiry_alert"],
    "H10": ["enable_circuit_breaker", "add_retry_backoff_jitter_and_budget"],
}


def triggers(tl):
    return {"H7": "CPU Throttling" in tl, "H8": "Disk Full" in tl,
            "H9": "Certificate Expired" in tl, "H10": "Retry Storm" in tl}


def register(g):
    """Merge into rca_subgraph's globals."""
    g["SIGS"][0:0] = SIGS
    for name, extra in (("KIND", KIND), ("ONTOLOGY", EDGES), ("CATALOG", CATALOG),
                        ("DO_NOT_DO", DO_NOT_DO), ("K8S_GAP", K8S_GAP)):
        g[name].update(extra)
    base = g["_actions"]

    def actions(hid, svc, blamed, pods, tl):
        if hid not in PLAYBOOK:
            return base(hid, svc, blamed, pods, tl)
        app = next((p["app"] for p in pods if p["name"] in blamed), svc)
        return [{"action": a, "target": app} for a in PLAYBOOK[hid]]

    g["_actions"] = actions
