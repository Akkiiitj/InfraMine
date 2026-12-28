#!/usr/bin/env python3
"""Inject a bad image tag, then measure detection and recovery against a running live server.
Usage: APPROVAL_TOKEN=... python scripts/live_chaos.py [--approve]   (kind/test clusters only)"""
import json
import os
import subprocess
import sys
import time
import urllib.request

API = os.getenv("INFRAMIND_URL", "http://localhost:8080")
NS = os.getenv("TARGET_NAMESPACE", "prod")
DEP = os.getenv("TARGET_SERVICE", "inference-service")


def kubectl(*args):
    return subprocess.run(["kubectl", *args, "-n", NS], capture_output=True, text=True, check=True).stdout


def call(path, body=None):
    headers = {"Content-Type": "application/json", "X-Approval-Token": os.getenv("APPROVAL_TOKEN", "")}
    data = json.dumps(body).encode() if body is not None else None
    with urllib.request.urlopen(urllib.request.Request(API + path, data=data, headers=headers), timeout=600) as r:
        return json.load(r)


def run_once():
    incident = call("/run", {})["incident_id"]
    for _ in range(300):
        s = call("/status")
        if s["incident_id"] == incident and s["status"] in ("done", "error"):
            return incident, s
        time.sleep(1)
    raise TimeoutError("pipeline did not finish")


def main():
    container = kubectl("get", "deployment", DEP, "-o", "jsonpath={.spec.template.spec.containers[0].name}")
    original = kubectl("get", "deployment", DEP, "-o", "jsonpath={.spec.template.spec.containers[0].image}")
    fault = time.time()
    kubectl("set", "image", f"deployment/{DEP}", f"{container}={original.rsplit(':', 1)[0]}:does-not-exist-{int(fault)}")
    try:
        for _ in range(24):
            incident, status = run_once()
            result = status.get("result") or {}
            if result.get("incident_declared") or result.get("escalation_flag"):
                break
            time.sleep(5)
        else:
            sys.exit("never detected")
        print(f"MTTD (includes pipeline run): {time.time() - fault:.1f}s")
        print("root cause:", result.get("root_cause"))
        if result.get("consensus_state") in ("awaiting_approval", "escalated") and "--approve" in sys.argv:
            status = call(f"/approve/{incident}", {"approved": True})["pipeline_status"]
            result = status.get("result") or {}
        if result.get("verification_success"):
            print(f"MTTR: {time.time() - fault:.1f}s")
        else:
            print("not recovered:", result.get("escalation_reason"))
        for line in status.get("logs", []):
            print(*line)
        print(f"postmortem: reports/{incident}.json")
    finally:
        if kubectl("get", "deployment", DEP, "-o",
                   "jsonpath={.spec.template.spec.containers[0].image}") != original:
            kubectl("set", "image", f"deployment/{DEP}", f"{container}={original}")
            print("CLEANUP: script restored the image (InfraMind did not)")


if __name__ == "__main__":
    main()