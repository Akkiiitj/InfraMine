"""Live Kubernetes + Prometheus telemetry collector."""
import json
import os
import time
import urllib.parse
import urllib.request
from datetime import datetime, timezone
from typing import Any, Dict, List, Optional, Tuple

from agents import ops

CPU_Q = '100 * (1 - avg(rate(node_cpu_seconds_total{mode="idle"}[2m])))'
MEM_Q = "1 - (node_memory_MemAvailable_bytes / node_memory_MemTotal_bytes)"
RPS_Q = "sum(rate(http_requests_total[1m]))"
P99_Q = "1000 * histogram_quantile(0.99, sum(rate(http_request_duration_seconds_bucket[2m])) by (le))"
ERR_Q = 'sum(rate(http_requests_total{status=~"5.."}[2m])) / clamp_min(sum(rate(http_requests_total[2m])), 1e-6)'


def _epoch(value: Any) -> float:
    if isinstance(value, (int, float)):
        return float(value)
    if not isinstance(value, datetime):
        value = datetime.fromisoformat(str(value).replace("Z", ""))
    return (value if value.tzinfo else value.replace(tzinfo=timezone.utc)).timestamp()


def _tag(image: str) -> str:
    last = (image or "").split("/")[-1]
    return last.split(":")[-1] if ":" in last else "latest"


class ClusterAPI:
    @staticmethod
    def _load_config():
        from kubernetes import client, config
        try:
            config.load_incluster_config()
        except Exception:
            config.load_kube_config()
        return client

    @staticmethod
    def _prom(prom_url: str, path: str, params: dict) -> list:
        if not prom_url:
            return []
        try:
            url = f"{prom_url}/api/v1/{path}?{urllib.parse.urlencode(params)}"
            with urllib.request.urlopen(url, timeout=5) as r:
                return json.load(r).get("data", {}).get("result", [])
        except Exception:
            return []

    @classmethod
    def _prom_query(cls, prom_url: str, query: str) -> Optional[float]:
        res = cls._prom(prom_url, "query", {"query": query})
        value = float(res[0]["value"][1]) if res else None
        return None if value != value else value   # drop NaN

    @classmethod
    def _prom_range(cls, prom_url: str, query: str, now: float) -> List[Tuple[float, float]]:
        res = cls._prom(prom_url, "query_range", {"query": query, "start": now - 3600, "end": now, "step": "60s"})
        return [(float(t), float(v)) for t, v in res[0]["values"] if v != "NaN"] if res else []

    @staticmethod
    def _probe(url: str, tries: int = 3) -> float:
        ok = 0
        for _ in range(tries):
            try:
                with urllib.request.urlopen(url, timeout=2) as r:
                    ok += 200 <= r.status < 400
            except Exception:
                pass
        return ok / tries

    @staticmethod
    def _deploy_events(apps, ns: str, now: float) -> List[Dict[str, Any]]:
        """A ReplicaSet with revision > 1 created in the last 72h is a rollout."""
        out = []
        for rs in apps.list_namespaced_replica_set(namespace=ns).items:
            owners = [o for o in (rs.metadata.owner_references or []) if o.kind == "Deployment"]
            revision = (rs.metadata.annotations or {}).get("deployment.kubernetes.io/revision", "1")
            created = _epoch(rs.metadata.creation_timestamp)
            if owners and int(revision) > 1 and now - created <= 72 * 3600:
                out.append({"ts": created, "type": "deploy", "service": owners[0].name,
                            "version": _tag(rs.spec.template.spec.containers[0].image)})
        return out

    @staticmethod
    def _cgroup_throttle_stats(core, ns: str, pods: List[Dict[str, Any]], service: str) -> Optional[Tuple[float, str, int, int]]:
        """Read kernel CFS cpu.stat from running pods when Prometheus cAdvisor is unavailable."""
        try:
            from kubernetes.stream import stream
        except Exception:
            return None
        targets = [p for p in pods if p.get("ready") and p.get("app") == service and p.get("limits", {}).get("cpu")] or [p for p in pods if p.get("ready")]
        best = None
        for info in targets[:3]:
            try:
                out = stream(
                    core.connect_get_namespaced_pod_exec,
                    info["name"],
                    ns,
                    command=["sh", "-c", "cat /sys/fs/cgroup/cpu.stat 2>/dev/null || cat /sys/fs/cgroup/cpu/cpu.stat 2>/dev/null"],
                    stderr=False,
                    stdin=False,
                    stdout=True,
                    tty=False,
                )
            except Exception:
                continue
            stat = {}
            for line in str(out).splitlines():
                parts = line.split()
                if len(parts) == 2 and parts[1].isdigit():
                    stat[parts[0]] = int(parts[1])
            periods = stat.get("nr_periods", 0)
            throttled = stat.get("nr_throttled", 0)
            if periods >= 20 and throttled >= 10:
                ratio = round(throttled / periods, 3)
                if best is None or ratio > best[0]:
                    best = (ratio, info["name"], throttled, periods)
        return best

    @staticmethod
    def _last_healthy_rollout_ts(apps, ns: str, service: str, now: float) -> float:
        """Clamp stale events from prior revisions using verified recovery + RS rollout history."""
        cutoff = ops.get_last_healthy_rollout(ns, service)
        if not apps:
            return cutoff
        try:
            owned = [
                rs for rs in apps.list_namespaced_replica_set(namespace=ns).items
                if any(o.kind == "Deployment" and o.name == service for o in (rs.metadata.owner_references or []))
            ]
            if not owned:
                return cutoff
            rev = lambda r: int((r.metadata.annotations or {}).get("deployment.kubernetes.io/revision", "0"))
            active = max(owned, key=lambda r: (rev(r), _epoch(r.metadata.creation_timestamp)))
            active_ts = _epoch(active.metadata.creation_timestamp)
            recent = [rs for rs in owned if now - _epoch(rs.metadata.creation_timestamp) <= 3600]
            if len(recent) >= 2 and any(_epoch(rs.metadata.creation_timestamp) < active_ts for rs in recent):
                cutoff = max(cutoff, active_ts - 1.0)
            dep = apps.read_namespaced_deployment_status(name=service, namespace=ns)
            for cond in (dep.status.conditions or []):
                if cond.type == "Progressing" and cond.reason == "NewReplicaSetAvailable" and cond.status == "True":
                    prog_ts = _epoch(cond.last_update_time or cond.last_transition_time)
                    if prog_ts < active_ts:
                        cutoff = max(cutoff, prog_ts)
        except Exception:
            pass
        return cutoff

    @classmethod
    def snapshot(cls, namespace: Optional[str] = None, service: str = "inference-service") -> Dict[str, Any]:
        ns = namespace or os.getenv("TARGET_NAMESPACE", "prod")
        prom_url = os.getenv("PROMETHEUS_URL", "").rstrip("/")
        now = time.time()
        pods, events, deploys, logs, errors = [], [], [], {}, []

        try:
            client = cls._load_config()
            core, apps = client.CoreV1Api(), client.AppsV1Api()
            for p in core.list_namespaced_pod(namespace=ns).items:
                if p.metadata.deletion_timestamp is not None:
                    continue
                statuses = p.status.container_statuses or []
                cs = statuses[0] if statuses else None
                container = p.spec.containers[0]
                term = cs.last_state.terminated if cs and cs.last_state else None
                waiting = cs.state.waiting if cs and cs.state else None
                labels = p.metadata.labels or {}
                pods.append({
                    "name": p.metadata.name,
                    "app": labels.get("app", p.metadata.name),
                    "node": p.spec.node_name,
                    "ready": bool(cs and cs.ready),
                    "restarts": int(cs.restart_count or 0) if cs else 0,
                    "version": labels.get("version", _tag(container.image)),
                    "limits": (container.resources.limits or {}) if container.resources else {},
                    "waiting_reason": waiting.reason if waiting else None,
                    "age_s": now - _epoch(p.metadata.creation_timestamp),
                    "last_terminated": {"reason": term.reason, "exitCode": term.exit_code,
                                        "ts": _epoch(term.finished_at)} if term and term.finished_at else None,
                })
        except Exception as exc:
            errors.append(f"pods: {exc}")
            core = apps = None

        if core:
            try:
                for e in core.list_namespaced_event(namespace=ns).items:
                    ts = e.last_timestamp or e.event_time or e.metadata.creation_timestamp
                    obj = e.involved_object
                    events.append({"ts": _epoch(ts), "reason": e.reason or "", "type": e.type,
                                   "object": f"{(obj.kind or 'object').lower()}/{obj.name}",
                                   "message": e.message or ""})
            except Exception as exc:
                errors.append(f"events: {exc}")
            try:
                deploys = cls._deploy_events(apps, ns, now)
            except Exception as exc:
                errors.append(f"replicasets: {exc}")
            for info in pods:
                for previous in ([True, False] if info["restarts"] else [False]):
                    try:
                        resp = core.read_namespaced_pod_log(name=info["name"], namespace=ns, tail_lines=300,
                                                            timestamps=True, previous=previous, _preload_content=False)
                        raw_data = resp.data if hasattr(resp, "data") else resp
                        text = raw_data.decode("utf-8", errors="replace") if isinstance(raw_data, bytes) else str(raw_data)
                    except Exception:
                        continue   # a pod that never started has no logs
                    for line in text.splitlines():
                        tok, _, rest = line.partition(" ")
                        try:
                            logs.setdefault(info["name"], []).append({"ts": _epoch(tok[:19]), "line": rest})
                        except ValueError:
                            pass

        history, metrics = {}, {}
        for name, q in {"memory_pressure": MEM_Q, "cpu": CPU_Q, "rps": RPS_Q}.items():
            series = cls._prom_range(prom_url, q, now)
            if series:
                history[name], metrics[name] = series, series[-1][1]
        for name, q in {"latency_ms": P99_Q, "error_rate": ERR_Q, "request_rate": RPS_Q}.items():
            value = cls._prom_query(prom_url, q)
            if value is not None:
                metrics[name] = value
        health_url = os.getenv("TARGET_HEALTH_URL")
        if health_url:
            metrics["synthetic_success_rate"] = cls._probe(health_url)

        if prom_url:
            cfs_q = (f'sum(rate(container_cpu_cfs_throttled_periods_total{{namespace="{ns}",pod=~"{service}.*"}}[2m]))'
                     f' / clamp_min(sum(rate(container_cpu_cfs_periods_total{{namespace="{ns}",pod=~"{service}.*"}}[2m])), 1e-6)')
            cfs_val = cls._prom_query(prom_url, cfs_q)
            if cfs_val is not None:
                metrics["cpu_throttled_ratio"] = round(cfs_val, 3)

        if "cpu_throttled_ratio" not in metrics and core:
            cg = cls._cgroup_throttle_stats(core, ns, pods, service)
            if cg is not None:
                ratio, pod_name, nr_throttled, nr_periods = cg
                metrics["cpu_throttled_ratio"] = ratio
                if ratio >= 0.25:
                    events.append({
                        "ts": now,
                        "reason": "CPUThrottling",
                        "type": "Warning",
                        "object": f"pod/{pod_name}",
                        "message": f"cfs_quota exceeded: throttled_periods ratio={ratio:.3f} ({nr_throttled}/{nr_periods})",
                    })

        last_healthy = cls._last_healthy_rollout_ts(apps, ns, service, now)
        snap = {"service": service, "now": now, "metrics": metrics, "history": history, "events": deploys,
                "k8s": {"namespace": ns, "pods": pods, "events": events, "logs": logs}}
        if last_healthy > 0:
            snap["last_healthy_rollout_ts"] = last_healthy
        if errors:
            snap["k8s_error"] = "; ".join(errors)
        return snap

    @classmethod
    def cluster_overview(cls, namespace: Optional[str] = None) -> Dict[str, Any]:
        ns = namespace or os.getenv("TARGET_NAMESPACE", "prod")
        prom_url = os.getenv("PROMETHEUS_URL", "").rstrip("/")
        ready = total = count = pods_ready = 0
        error = None
        try:
            core = cls._load_config().CoreV1Api()
            nodes = core.list_node().items
            total = len(nodes)
            ready = sum(any(c.type == "Ready" and c.status == "True" for c in (n.status.conditions or []))
                        for n in nodes)
            pods = core.list_namespaced_pod(namespace=ns).items
            count = len(pods)
            pods_ready = sum(bool((p.status.container_statuses or []) and p.status.container_statuses[0].ready)
                             for p in pods)
        except Exception as exc:
            error = str(exc)
        values = {k: cls._prom_query(prom_url, q) for k, q in
                  {"cpu": CPU_Q, "memory_pressure": MEM_Q, "latency_ms": P99_Q, "error_rate": ERR_Q}.items()}
        return {"mode": "live", "namespace": ns, "brain_namespace": "inframind",
                "nodes_ready": ready, "nodes_total": total, "pods_count": count, "pods_ready": pods_ready,
                "agents_count": 4, "healthy": error is None and total > 0 and ready == total and pods_ready == count,
                "error": error, "metrics": {k: round(v or 0.0, 4) for k, v in values.items()}}