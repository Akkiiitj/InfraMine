#!/usr/bin/env python3
"""Small, exact edits to server.py, monitoring_subgraph.py and rca_subgraph.py.
Run from the repo root. All-or-nothing: if any anchor is missing, no file is written."""
import pathlib
import sys

MON = "agents/monitoring_agent/monitoring_subgraph.py"
RCA = "agents/root_cause_agent/rca_subgraph.py"
SRV = "agents/server.py"

# (file, anchor, replacement)
EDITS = [
    (MON, "from agents.orchestrator.cognitive_state import CognitiveState\n",
     "from agents.orchestrator.cognitive_state import CognitiveState\nfrom agents.shared import live_signals\n"),
    (MON, '    "Pod Unhealthy / Restarting": 0.82,\n',
     '    "Pod Unhealthy / Restarting": 0.82,\n    "K8s Warning Events": 0.50,\n'
     '    "MLflow IsolationForest Anomaly": 0.30,\n'),
    (MON, 'errs = [l["ts"] for l in raw.get("logs", []) if l.get("level") == "ERROR"]',
     'errs = live_signals.error_timestamps(raw)'),
    (MON, '''    bad_pods = [
        p["name"] for p in k8s_pods
        if not p.get("ready") or p.get("restarts", 0) > 0
    ]
''', '''    bad_pods = live_signals.bad_pods(k8s_pods, now)
    warnings = live_signals.warning_events(raw, now)
    if warnings:
        patterns.append("K8s Warning Events")
        _note(a, "pattern", f"warning events: {warnings}")
    if live_signals.mlflow_anomaly(raw):
        patterns.append("MLflow IsolationForest Anomaly")
'''),
    # image-pull errors were triggering H6 and then being scored as "no config errors"
    (RCA, 'cat = [p for p, b in c["findings"]["by_pod"].items() if b["categories"].get("config")]',
     'cat = [p for p, b in c["findings"]["by_pod"].items()\n'
     '           if b["categories"].get("config") or b["categories"].get("imagepull")]'),
    # event evidence was keyed "pod/x" while pod records are keyed "x"
    (RCA, "message=f\"pod={e['object']} | [k8s-event]",
     "message=f\"pod={e['object'].removeprefix('pod/')} | [k8s-event]"),
    (RCA, '    erroring = {p for p, b in c["findings"]["by_pod"].items() if b["errors"]}\n',
     '    if any(b["categories"].get("config") or b["categories"].get("imagepull")\n'
     '           for b in c["findings"]["by_pod"].values()):\n'
     '        chk.append((-1.0, "config/image errors explain this more specifically than a code regression"))\n'
     '    erroring = {p for p, b in c["findings"]["by_pod"].items() if b["errors"]}\n'),
    (RCA, "def rca_consensus_node(state: CognitiveState):\n",
     '''def _refine_actions(hid, actions, rca, blamed):
    """A bad image tag is fixed by rolling back, not by editing config."""
    by_pod = rca["findings"]["by_pod"]
    bad_image = any(by_pod.get(n, {}).get("categories", {}).get("imagepull") for n in blamed)
    if hid == "H6" and bad_image and "Deploy" in rca["timeline"]:
        app = next((p["app"] for p in rca["pods"] if p["name"] in blamed), rca["scope"]["service"])
        return [{"action": "rollback_config", "target": app, "rationale": "new image cannot be pulled"}]
    return actions


def rca_consensus_node(state: CognitiveState):
'''),
    (RCA, '"recommended_actions": _actions(top.id, rca["scope"]["service"], h["blamed"], rca["pods"], rca["timeline"]),',
     '"recommended_actions": _refine_actions(\n            top.id, _actions(top.id, rca["scope"]["service"], '
     'h["blamed"], rca["pods"], rca["timeline"]), rca, h["blamed"]),'),
    (SRV, "import logging\nimport os\nimport threading\n", "import logging\nimport os\nimport threading\nimport time\n"),
    (SRV, "from fastapi import BackgroundTasks, FastAPI\n",
     "from fastapi import BackgroundTasks, FastAPI, Header, HTTPException\n"),
    (SRV, "from agents.monitoring_agent.monitoring_subgraph", "from agents import ops\n"
     "from agents.monitoring_agent.monitoring_subgraph"),
    # live mode must not accept caller-supplied telemetry or a forged approval
    (SRV, '''    if raw_signals is not None:
        signals = raw_signals
''', '''    if raw_signals is not None and _pipeline_mode() != "live":
        signals = {k: v for k, v in raw_signals.items() if k != "approval"}
'''),
    (SRV, "        graph = create_cognitive_graph()\n",
     "        started = time.time()\n        graph = create_cognitive_graph()\n"),
    (SRV, "        summary = _summarize_result(final_state)\n",
     "        ops.on_run_complete(final_state, started)\n        summary = _summarize_result(final_state)\n"),
    (SRV, "def approve_incident(incident_id: str, request: ApprovalRequest):\n",
     'def approve_incident(incident_id: str, request: ApprovalRequest,\n'
     '                     x_approval_token: Optional[str] = Header(default=None)):\n'
     '    if not ops.check_token(x_approval_token):\n'
     '        raise HTTPException(401, "bad or missing X-Approval-Token")\n'),
    (SRV, "        rec_graph = create_recovery_subgraph()\n",
     '        if not ops.claim(incident_id):\n'
     '            raise HTTPException(409, "already approved")\n'
     '        state["raw_signals"] = {**state["raw_signals"], "approval": {"granted": True}}\n'
     '        rec_graph = create_recovery_subgraph()\n'),
    (SRV, '            _record_stage_logs("recovery_subgraph", rec_out)\n',
     '            _record_stage_logs("recovery_subgraph", rec_out)\n            ops.on_run_complete(state)\n'),
    (SRV, "def recover(request: IncidentRequest):\n",
     'def recover(request: IncidentRequest, x_approval_token: Optional[str] = Header(default=None)):\n'
     '    if not ops.check_token(x_approval_token):\n'
     '        raise HTTPException(401, "bad or missing X-Approval-Token")\n'),
    (SRV, 'if __name__ == "__main__":\n',
     'app.include_router(ops.build_router(trigger_pipeline, pipeline_status))\n\n\nif __name__ == "__main__":\n'),
]


def main():
    texts, problems = {}, []
    for path, old, new in EDITS:
        text = texts.setdefault(path, pathlib.Path(path).read_text())
        if new in text:
            continue   # already applied
        if text.count(old) != 1:
            problems.append(f"{path}: anchor found {text.count(old)} times: {old.strip()[:70]!r}")
            continue
        texts[path] = text.replace(old, new)
    for path, text in texts.items():
        compile(text, path, "exec")
    if problems:
        sys.exit("Nothing written.\n" + "\n".join(problems))
    for path, text in texts.items():
        pathlib.Path(path).write_text(text)
        print("patched", path)


if __name__ == "__main__":
    main()