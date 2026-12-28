"""H7-H10 and silent-failure fixtures. Separate from fixtures.py, whose _pod() has another signature."""
import time


def _pod(name, app, restarts=0, ready=True):
    return {"name": name, "app": app, "node": "node-1", "ready": ready, "restarts": restarts,
            "version": "v1", "limits": {"memory": "512Mi", "cpu": "500m"}, "last_terminated": None}


def _incident(now, service, metrics, pods, logs=(), events=(), history=None):
    """logs: (seconds ago, line), attached to the first pod."""
    return {"now": now, "service": service, "namespace": "prod", "metrics": metrics,
            "history": history or {}, "events": [],
            "k8s": {"namespace": "prod", "pods": pods,
                    "events": [{"ts": now - age, "reason": r, "type": "Warning",
                                "object": f"pod/{pods[0]['name']}", "message": msg} for age, r, msg in events],
                    "logs": {pods[0]["name"]: [{"ts": now - age, "line": line} for age, line in logs]} if logs else {}}}


def cpu_throttling_incident(now=None, restarts=0):
    now = now or time.time()
    return _incident(
        now, "search-api",
        {"cpu": 48.0, "memory_pressure": 0.45, "cpu_throttled_ratio": 0.62, "synthetic_success_rate": 0.91},
        [_pod("search-api-7f9c", "search-api", restarts)],
        [(180, "WARN cfs_quota exceeded: throttled_periods ratio=0.62"),
         (120, "ERROR request timed out after 2000ms (cpu throttled)"),
         (60, "WARN Liveness probe failed: context deadline exceeded")],
        history={"cpu": [(now - (20 - i) * 60, 46.0 + i % 3) for i in range(21)]})


def disk_full_incident(now=None):
    now = now or time.time()
    return _incident(
        now, "analytics-worker",
        {"cpu": 35.0, "memory_pressure": 0.50, "disk_used_ratio": 0.97},
        [_pod("analytics-worker-2b1a", "analytics-worker", restarts=3, ready=False)],
        [(200, "ERROR write /var/log/app/events.log: no space left on device (ENOSPC)"),
         (140, "ERROR ENOSPC flushing buffer to disk")],
        [(90, "Evicted", "The node was low on resource: ephemeral-storage.")],
        {"disk_used_ratio": [(now - (20 - i) * 60, 0.72 + 0.0125 * i) for i in range(21)]})


def cert_expiry_incident(now=None, restarts=0):
    now = now or time.time()
    return _incident(
        now, "payments-gateway",
        {"cpu": 28.0, "memory_pressure": 0.38, "synthetic_success_rate": 0.42},
        [_pod("payments-gateway-4d8e", "payments-gateway", restarts)],
        [(160, "ERROR tls handshake failed: x509: certificate has expired or is not yet valid"),
         (110, "ERROR SSL_ERROR_EXPIRED connecting to bank-api.ext:443"),
         (50, "ERROR x509: certificate has expired on /etc/tls/tls.crt")])


def retry_storm_incident(now=None):
    now = now or time.time()
    return _incident(
        now, "orders-api",
        {"cpu": 82.0, "memory_pressure": 0.62, "retry_amplification": 6.4, "synthetic_success_rate": 0.84},
        [_pod("orders-api-9a3c", "orders-api"), _pod("orders-api-5e2b", "orders-api")],
        [(170, "WARN retrying attempt 4 to inventory-svc:8080"),
         (120, "ERROR max retries exceeded: connection pool exhausted"),
         (60, "ERROR too many open connections; retrying attempt 5")])


def _quiet(now, **extra):
    now = now or time.time()
    return {**_incident(now, "batch", {"cpu": 30.0, "memory_pressure": 0.4}, [_pod("batch-1", "batch")]), **extra}


def stale_telemetry_incident(now=None):
    now = now or time.time()
    return _quiet(now, history={"cpu": [(now - 600, 35.0)]})


def missed_heartbeat_incident(now=None):
    now = now or time.time()
    return _quiet(now, heartbeats={"pg_backup": now - 72 * 3600})


def stale_and_missed_incident(now=None):
    now = now or time.time()
    return _quiet(now, history={"cpu": [(now - 600, 35.0)]}, heartbeats={"pg_backup": now - 72 * 3600})


def fleet_divergence_incident(now=None):
    hosts = {f"h{i}": {"error_rate": 0.002} for i in range(1, 8)} | {"h8": {"error_rate": 0.60}}
    return _quiet(now, by_host=hosts)
