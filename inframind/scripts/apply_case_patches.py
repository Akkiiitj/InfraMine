#!/usr/bin/env python3
"""Hook H7-H10 into RCA and their detectors into Monitoring.
Run from the repo root, AFTER scripts/apply_live_patches.py. Writes nothing if any anchor is missing."""
import pathlib
import sys

MON = "agents/monitoring_agent/monitoring_subgraph.py"
RCA = "agents/root_cause_agent/rca_subgraph.py"
IMPORT = "from agents.orchestrator.cognitive_state import CognitiveState, LogEvent, Hypothesis\n"
H6 = '"H5": "Evicted" in tl or "Node Pressure" in tl, "H6": "Config Error" in tl}\n'
REFINE = "def _refine_actions(hid, actions, rca, blamed):\n"
WARN = "    warnings = live_signals.warning_events(raw, now)\n"
MLW = '    "MLflow IsolationForest Anomaly": 0.30,\n'

# (file, anchor, replacement)
EDITS = [
    (RCA, IMPORT, IMPORT + "from agents.root_cause_agent import extra_hypotheses\n"),
    (RCA, H6, H6 + "    trig.update(extra_hypotheses.triggers(tl))\n"),
    (RCA, REFINE, "extra_hypotheses.register(globals())\n\n\n" + REFINE),
    # H10 callers must count as victims, or "scale_out_callers" never vetoes anything
    (RCA, 'if top.id == "H4" else []', 'if top.id in ("H4", "H10") else []'),
    (MON, MLW, MLW + "    **live_signals.EXTRA_WEIGHTS,\n"),
    (MON, WARN, "    patterns.extend(live_signals.extra_patterns(raw))\n" + WARN),
]


def main():
    texts, problems = {}, []
    for path, old, new in EDITS:
        text = texts.setdefault(path, pathlib.Path(path).read_text())
        if new in text:
            continue
        if text.count(old) != 1:
            problems.append(f"{path}: anchor found {text.count(old)} times: {old.strip()[:70]!r}")
            continue
        texts[path] = text.replace(old, new)
    if problems:
        sys.exit("Nothing written.\n" + "\n".join(problems))
    for path, text in texts.items():
        compile(text, path, "exec")
    for path, text in texts.items():
        pathlib.Path(path).write_text(text)
        print("patched", path)


if __name__ == "__main__":
    main()
