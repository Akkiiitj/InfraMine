# InfraMind

**A Kubernetes root-cause and remediation engine that knows when *not* to act.**

`Python` · `LangGraph` · `FastAPI` · `Kubernetes` · `scikit-learn` · `MLflow`

> Kubernetes restarts what crashed. InfraMind asks **why** it crashed, rejects the fixes that would not work, applies a gated one, checks that it held, and undoes it if it did not.

---

## It's 3 a.m. and you're on call

The pager says `checkout` is failing. The pods are restarting. What do you do?

The tempting answers are *restart it* or *scale it*. But the same symptom can come from very different causes:

- If **Redis is down**, more checkout pods mean more failing connections.
- If it is a **memory leak**, a restart buys a few hours and hides the evidence.
- If the **certificate expired**, a restart changes nothing.
- If the **CPU limit is too tight**, every new replica is throttled the same way.
- If a **bad release** shipped, you want the previous version, now.

The slow part of an incident is often not typing the fix. It is working out which fix is right, and not making things worse on the way. That is the part I wanted a tool for.

**InfraMind does the first 15 minutes of triage for you:** which pod failed first, what changed, what the evidence says, what *not* to do, and what to do instead.

---

## Proof on a live cluster

Tested on `kind` against a 2-replica `inference-service` in namespace `prod`, with `PIPELINE_MODE=live`.

| Fault injected | Kubernetes alone | InfraMind diagnosis | What happened |
| :--- | :--- | :--- | :--- |
| Bad image tag (`ImagePullBackOff`) | Release stays stuck | `H6` (0.87) | `rollout undo`, verified in **32.2 s** |
| `CrashLoopBackOff` (`exit 1`) | Keeps crashing | `H6` (0.87), vetoed `restart_pods` | `rollout undo`, verified in **35.8 s** |
| Missing secret | Release stays stuck | `H6` (0.87) | `rollout undo`, verified in **32.4 s** |
| CPU limit of `20m` (throttled ratio 0.732) | Stays throttled | `H7` (0.92), vetoed `scale_out` | Limit patched `20m → 200m`, undo recorded |
| Fix that fails its stability check | — | — | Previous `20m` limit **restored**, handed to a human |
| Code bug (`ZeroDivisionError`, pod still `Running`) | Liveness passes, stays broken | `H3` (0.71) | `rollout undo` succeeded |
| Redis scaled to zero | Callers go unhealthy, cause not named | `H4` (0.87), vetoed `scale_out_callers` | Run in `observe` mode: diagnosed, nothing changed |
| Two faults back to back | — | `H6`, then `H3` | 2 stale events excluded, no carry-over |
| Single pod delete | **Self-heals in 8.94 s** | No action needed | Kubernetes is already enough here |

That last row matters: **a good remediation tool stays out of the way when the platform can heal itself.**

Timings are from single runs on a local cluster and exclude time waiting for a human, except where auto-approved. They are not production MTTR figures.
<details>
<summary>Sample live postmortem report (<code>reports/44d5ab8b-69b4-41b2-ab1e-dce35652c088.json</code>)</summary>

For the full validation report—all 9 live `kind` tests, the 24-scenario benchmark breakdown, incident JSON evidence, MLflow metrics, and measurement boundaries—see **[IMPACT.md](./IMPACT.md)**.

```json
{
  "incident_id": "44d5ab8b-69b4-41b2-ab1e-dce35652c088",
  "incident_declared": true,
  "risk_score": 0.91,
  "seconds_start_to_verified": 127.3,
  "rca_report": {
    "hypothesis_id": "H6",
    "confidence": 0.87,
    "margin_to_runner_up": 0.515,
    "do_not_do": ["restart_only (config still wrong)"],
    "patient_zero": { "pod": "inference-service-7b69cb494d-mz74n", "ts": 1798437353.0 },
    "ruled_out": [
      {
        "id": "H3",
        "desc": "Bad deploy / code regression in inference-service",
        "confidence": 0.355,
        "why_not": ["config/image errors explain this more specifically than a code regression"]
      }
    ],
    "timeline": {
      "Config Error": "2026-12-28T05:55:53",
      "Deploy": "2026-12-28T06:18:58",
      "Service Disruption": "2026-12-28T06:19:47"
    }
  },
  "opt_report": {
    "selected": "strat-full",
    "safety": 0.85,
    "rejected": [
      {
        "id": "strat-k8s-default",
        "steps": ["scale_out->inference-service"],
        "why": "lower utility (-98.8 vs 58.0)"
      }
    ],
    "dry_run": true
  },
  "recovery_report": {
    "status": "SUCCESS_LIVE",
    "simulated": false,
    "executed_actions": [
      {
        "action_type": "ROLLBACK",
        "target": "inference-service",
        "cmd": "kubectl rollout undo deployment/inference-service -n prod",
        "status": "success"
      }
    ],
    "verification_success": true,
    "trail": [
      "[policy] valid=True mode=approve approved=True gate=open",
      "[planner] 1 action(s)",
      "[dry-run] passed=True (server)",
      "[executor] kubectl rollout undo deployment/inference-service -n prod -> success",
      "[verifier] deployment/inference-service stable=True",
      "[consensus] status=SUCCESS_LIVE"
    ]
  }
}

---

## Real situations, end to end

Many symptoms boil down to **10 causes** and **3 outcomes**: fix it, ask a human, or ignore it.

🟢 run on a live cluster  🟡 verified with fixtures (actions simulated)

| What you see | What is really wrong | What InfraMind does | Proof |
| :--- | :--- | :--- | :---: |
| New release will not start | Bad image tag | Roll back | 🟢 |
| Pods crash-loop after a change | Broken startup | Roll back, do not restart | 🟢 |
| `CreateContainerConfigError` | Missing secret | Roll back the release that needs it | 🟢 |
| Requests error, pods look healthy | Code regression | Roll back | 🟢 |
| Slow service, node CPU looks fine | CPU limit too tight | Raise the limit, do not scale out | 🟢 |
| `checkout` failing | Redis is down | Blame the dependency, leave callers alone | 🟢 diagnosis |
| OOMKills as traffic climbs | Traffic surge, HPA at max | Raise the HPA ceiling, then scale | 🟡 |
| OOMKills with flat traffic | Memory leak | Plan a rollback and ask first | 🟡 |
| Pods evicted | Node memory pressure | Propose more node capacity | 🟡 |
| Pod evicted, `no space left` | Disk full, not memory | Propose freeing or expanding the volume, ask first | 🟡 |
| Users fail, pods are green | Expired certificate | Propose renewal and an expiry alert | 🟡 |
| Connection pool exhausted | Retry storm | Propose a circuit breaker, do not scale callers | 🟡 |
| Metrics stop arriving | Monitoring is blind | Ask a human | 🟡 |
| Nightly backup never ran | Dead cron job | Ask a human | 🟡 |
| One host of eight is erroring | Fleet divergence | Ask a human | 🟡 |
| Memory creeping after a deploy | Possible early leak | Forecast time to failure, ask a human | 🟡 |
| Restart five hours ago, or an old `BackOff` event | Already healed | Ignore | 🟡 |
| Pod is 10 seconds old | Still starting | Ignore | 🟡 |

Two of these follow well-known failure patterns: a backup that silently stops running (GitLab, 2017) and one server left on different code from the rest (Knight Capital, 2012). Threshold alerts are poor at catching things that *fail to happen*.

---

## How it works

```mermaid
flowchart TD
  S[Pods · events · logs · cgroup stats · metrics] --> M[1 Monitoring<br/>detect and score risk]
  M -->|healthy| I[Ignore]
  M -->|ambiguous| H[Human]
  M -->|incident| R[2 Root cause<br/>patient zero, timeline, H1 to H10]
  R -->|low confidence| H
  R --> O[3 Optimization<br/>candidate plans plus the naive default]
  O -. veto harmful plans .-> O
  O -->|no safe plan| H
  O --> P{Policy<br/>observe · approve · auto}
  P -->|observe or unapproved| H
  P --> D[4 Recovery<br/>server dry run, allowlist, execute]
  D --> V{Stable?}
  V -->|yes| J[Postmortem JSON]
  V -->|no| U[Restore previous state] --> H
  H -->|approves a plan| D
```

**1. Monitoring (6 nodes).** Thresholds, median-based spike detection, log bursts, gray failure, fleet divergence, change correlation, Kubernetes warning events, silent-failure checks and direct detectors for throttling, disk, certificates and retries. Independent signals combine with noisy-OR, so one weak signal does not page.

**2. Root cause (7 nodes).** Collects pod status, events and logs (including the previous container's), finds the first failing pod, orders events in time, and scores ten hypotheses with weighted evidence for and against.

| | | | |
| :--- | :--- | :--- | :--- |
| `H1` memory leak | `H2` traffic surge | `H3` bad deploy | `H4` dependency down |
| `H5` node pressure | `H6` config / image | `H7` CPU throttling | `H8` disk full |
| `H9` certificate expiry | `H10` retry storm | | |

**3. Optimization (7 nodes).** Builds plans in *mitigate → fix → prevent* order, adds the plan you would get by default (restart or scale), vetoes whatever the diagnosis rules out, and ranks the rest on safety, chance of relief and cost.

**4. Recovery (7 nodes).** Policy gate, dry run, execution, verification and restore.

The diagnosis is **deterministic**: the same evidence gives the same answer, with the reasons listed. An LLM (Groq) is optional and limited to unrecognised log templates and near-ties. It never invents a cause.

---

## Why you could trust it near a cluster

| Guard rail | What it does |
| :--- | :--- |
| `observe` / `approve` / `auto` | Live mode asks before changing anything by default |
| Action and deployment allowlists | It can only do listed things to listed deployments |
| Namespaced RBAC | A dedicated `remediator` ServiceAccount (`deploy/rbac.yaml`) |
| Server-side dry run | Catches rejected changes before they happen |
| Healthy check | Skips a restart if Kubernetes already recovered |
| Verify and restore | Restores previous values when a change does not hold |
| Human escalation | Low confidence, ties and unsafe plans stop here |
| Postmortem JSON | Evidence, rejected plans, actions and timestamps per incident |
| Namespaced RBAC | A dedicated `remediator` ServiceAccount (`deploy/rbac.yaml`). Note: without `PROMETHEUS_URL`, reading `/sys/fs/cgroup/cpu.stat` requires `pods/exec` (`create`) — a powerful permission that can execute commands inside containers in that namespace. Scope it with a `Role` (not `ClusterRole`), and remove `pods/exec` once Prometheus is configured. |

---

## Test results

**24-scenario fixture benchmark** (`python3 -m scripts.benchmark_inframind`)

| Measure | Result |
| :--- | :--- |
| Expected cause identified | 13 / 13 |
| Default restart-or-scale plan vetoed | 10 / 13 |
| Silent or ambiguous cases escalated | 7 / 7 |
| False positives on healthy controls | 0 / 4 |
| Fault cases completed in simulation / sent to a human | 9 / 4 |

These scenarios are hand-written, so this shows the logic behaves as designed. It is **not** an accuracy estimate for unseen production faults.

**Safety tests** (`python3 -m pytest -q`): 10 / 10 passed, covering approval gating, allowlists, action ordering, CPU limit patch and rollback, ML corroboration and data splits.

**Anomaly model** (`IsolationForest`, tracked in MLflow, synthetic data): validation precision 1.00, recall 0.60, F1 0.75. It is **corroboration only**. Alone it scores 0.30 and pages nobody; with a CPU spike the risk rises to 0.61.

---

## Quick start

```bash
pip install -r requirements.txt

# No cluster needed
python3 -m scripts.benchmark_inframind
python3 -m pytest -q
```

On a **test** cluster:

```bash
kubectl apply -f deploy/rbac.yaml
export PIPELINE_MODE=live REMEDIATION_MODE=approve
export TARGET_NAMESPACE=prod TARGET_SERVICE=inference-service
export APPROVAL_TOKEN=change-me
python3 -m agents.server                   # port 8080

# second terminal, same APPROVAL_TOKEN
python3 scripts/live_chaos.py --approve    # break a release, watch it recover
```

Optional: `PROMETHEUS_URL`, `TARGET_HEALTH_URL`, `SLACK_WEBHOOK_URL`, `WEBHOOK_TOKEN` (Alertmanager), `MLFLOW_ENABLED=1`, `GROQ_API_KEY`.

| Endpoint | Purpose |
| :--- | :--- |
| `POST /run` | Run the pipeline |
| `GET /status` | Stage, logs and result |
| `POST /approve/{incident_id}` | Approve or reject a plan |
| `POST /webhook/alertmanager` | Trigger from an alert |
| `GET /metrics` | Prometheus counters |

Retrain the model:

```bash
MLFLOW_ALLOW_FILE_STORE=true MLFLOW_TRACKING_URI=./mlruns python3 mlops/retraining/pipeline.py
```

---

## Honest limits

- Traffic surge, leak, node pressure, disk, certificate and retry cases are verified with fixtures, not on a live cluster.
- Dependency restore, circuit breaker, certificate renewal, node and disk actions are **recommendations**. In live mode they go to a human.
- Verification checks rollout health and restarts, not full SLOs.
- Confidence is a weighted evidence score, not a calibrated probability.
- Live log collection uses the Kubernetes API. Loki is only used by the RCA module's standalone collector.
- `/run` is unauthenticated; keep the service inside the cluster.
- Incident state is held in memory.

## Roadmap

Live Prometheus verification of `H1` and `H2`, a comparison with existing tools on the same faults, an end-to-end `kind` job in CI, a Grafana dashboard and a one-click Slack approval.