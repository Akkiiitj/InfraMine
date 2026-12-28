# InfraMind --- Validation and Impact Report

This document records the measurements and evidence gathered while
testing InfraMind. It separates live Kubernetes integration results from
deterministic benchmark results and MLflow metrics so that each claim
has a clear measurement boundary.

## 1. Executive summary

**InfraMind investigates Kubernetes failures, rejects unsafe or
counterproductive remediation, and verifies whether an approved action
actually restores workload stability.**

Validation completed so far includes:

-   Nine live fault scenarios exercised against a two-replica
    `inference-service` in the `prod` namespace on a local `kind`
    cluster, with `PIPELINE_MODE=live`.
-   A 24-scenario deterministic benchmark covering diagnosis,
    remediation planning, escalation and healthy controls.
-   Ten automated tests covering policy, execution ordering, rollback
    and MLflow integration.
-   An MLflow-tracked IsolationForest experiment used as corroborating
    anomaly evidence, not as the sole incident trigger.

The results demonstrate working behavior in the tested environment. They
should not be interpreted as production-wide accuracy, availability or
MTTR guarantees.

------------------------------------------------------------------------

## 2. Live Kubernetes integration tests

### Environment

  -----------------------------------------------------------------------
  Item                                Test setup
  ----------------------------------- -----------------------------------
  Cluster                             Local `kind` cluster

  Namespace                           `prod` (`inframind-lab`)

  Workload                            `inference-service`, two replicas

  Pipeline mode                       `PIPELINE_MODE=live`

  Target                              Kubernetes deployment
                                      `inference-service`

  Evidence                            Kubernetes API state, events, logs
                                      and cgroup CPU counters where
                                      applicable
  -----------------------------------------------------------------------

### Scenario results

  --------------------------------------------------------------------------------------------------------
                     \# Fault / scenario                 Diagnosis and         Live result
                                                         decision              
  --------------------- -------------------------------- --------------------- ---------------------------
                      1 Bad image tag                    H6, confidence 0.87   `kubectl rollout undo`
                        (`ImagePullBackOff`)                                   verified in **32.2s**;
                                                                               **35.5s** with
                                                                               auto-approval.

                      2 CrashLoopBackOff (`exit 1`)      H6, confidence 0.87;  Rollout undo verified in
                                                         vetoed `restart_pods` **35.8s**. A separate
                                                                               end-to-end timing including
                                                                               a 74s manual wait was
                                                                               **112.2s**.

                      3 Missing secret                   H6, confidence 0.87   Rollout undo verified in
                        (`CreateContainerConfigError`)                         **32.4s**. A separate
                                                                               timing including a 93s
                                                                               manual wait was **127.3s**.

                      4 CPU limit set to 20m             H7, confidence 0.917; cgroup v2 showed
                                                         vetoed `scale_out`    `nr_throttled=1879` /
                                                                               `nr_periods=2568` (ratio
                                                                               **0.732**). `PATCH_LIMITS`
                                                                               proposed 20m → 200m;
                                                                               server-side dry-run passed;
                                                                               live action succeeded and
                                                                               undo command was recorded.

                      5 Failed post-action verification  `PATCH_LIMITS` 20m →  Automatic rollback to
                                                         200m; verifier        `--limits=cpu=20m` restored
                                                         returned              the previous setting;
                                                         `stable=False`        incident escalated as
                                                                               `NEEDS_HUMAN`.

                      6 Runtime code regression          H3, confidence 0.711; Rollout undo succeeded live
                        (`ZeroDivisionError` at          pod was Running with  and returned to a clean
                        `/app/predict.py:42`)            zero restarts         `nginx:alpine` ReplicaSet.

                      7 Downstream Redis outage          H4, confidence 0.87;  Protected
                        (`redis-master` scaled to 0/0;   vetoed                `inference-service`;
                        `ConnectionError 111`)           `scale_out_callers`   `OBSERVED_ONLY` in observe
                                                                               mode, without mutating the
                                                                               callers.

                      8 Back-to-back faults: H6 missing  Tested stale-event    `last_healthy_rollout_ts`
                        secret, then H3                  handling across       clamped **2** stale H6
                        `ZeroDivisionError`              consecutive incidents events; no H6 evidence bled
                                                                               into the H3 evidence pool.

                      9 Transient single-pod deletion    Kubernetes            Kubernetes recovered in
                        using                            self-healed;          **8.94s**; InfraMind
                        `krknctl run pod-scenarios`      reconciliation guard  skipped an unnecessary
                                                         detected recovery     mutation (no-op).
  --------------------------------------------------------------------------------------------------------

### What these live tests establish

-   H6 configuration/release failures can be diagnosed and recovered
    through a deployment rollback in the tested `kind` environment.
-   H3 runtime regression can be distinguished from a pod restart
    symptom and recovered through rollback.
-   H7 CPU throttling can be identified from cgroup counters, with
    scaling vetoed in favor of a targeted CPU-limit patch.
-   A failed post-action check can trigger rollback rather than
    reporting a false success.
-   H4 dependency failure can cause a harmful scale-out plan to be
    vetoed.
-   A transient fault already recovered by Kubernetes can be left alone.
-   Consecutive faults can be separated using the healthy-rollout
    timestamp guard.

These tests do not establish that every hypothesis has a live
remediation implementation. See the capability matrix below.

------------------------------------------------------------------------

## 3. Deterministic 24-scenario benchmark

Command:

``` bash
python3 -m scripts.benchmark_inframind
```

### Aggregate results

  -----------------------------------------------------------------------
  Measure                                                          Result
  ------------------------------ ----------------------------------------
  Labeled fault scenarios with                           **13/13 (100%)**
  expected cause identified      

  Default restart-or-scale plans                                **10/13**
  vetoed when inappropriate      

  Silent or ambiguous scenarios                                   **7/7**
  escalated as `ASK HUMAN`       

  Healthy or already-healed                                  **0/4 (0%)**
  controls incorrectly declared  
  incidents                      

  Actionable fault outcomes      **9 `SUCCESS_SIMULATED`, 4 `ASK HUMAN`**

  Confidence across the 13                  **0.80--0.97**, mean **0.88**
  labeled fault scenarios        
  -----------------------------------------------------------------------

**Interpretation:** the 13/13 result measures performance on the
project's hand-written labeled benchmark scenarios. It is not a
statistically representative sample of production incidents and should
not be described as 100% general model accuracy.

### Scenario-level benchmark record

  -------------------------------------------------------------------------------
  Scenario                Expected cause /        Observed result
                          behavior                
  ----------------------- ----------------------- -------------------------------
  Traffic surge           H2                      Identified; confidence 0.97;
                                                  HPA/scale-out plan represented
                                                  in fixture path.

  Memory leak             H1                      Identified; confidence 0.95;
                                                  escalated rather than applying
                                                  an unsafe generic fix.

  Redis unavailable       H4                      Identified; confidence 0.95;
                                                  harmful caller scale-out
                                                  vetoed.

  Bad deployment          H3                      Identified; confidence 0.80.

  Missing secret          H6                      Identified; confidence 0.80.

  Bad image               H6                      Identified; confidence 0.87.

  Node pressure           H5                      Identified; confidence 0.80.

  CPU throttling          H7                      Identified; confidence 0.92;
                                                  escalation/targeted remediation
                                                  depends on execution path.

  Disk exhaustion         H8                      Identified; confidence 0.92;
                                                  targeted disk plan represented.

  Certificate expiry      H9                      Identified; confidence 0.80;
                                                  renewal is a recommendation/fix
                                                  plan, not a live-validated
                                                  automatic action.

  Retry storm             H10                     Identified; confidence 0.92;
                                                  circuit-breaker/retry-control
                                                  recommendation represented.

  Silent telemetry        Silent/ambiguous        Escalated for human review.

  Dead cron               Silent/ambiguous        Escalated for human review.

  Fleet divergence        Silent/ambiguous        Escalated for human review.

  Partial rollout         H3 / ambiguous          Low confidence (0.11);
                                                  escalated.

  Healthy and             No incident             Ignored; no false incident
  already-healed controls                         among the four controls.
  -------------------------------------------------------------------------------

The benchmark includes 24 scenarios overall. The table above lists the
key labeled fault and safety-control cases recorded in the project
results; the aggregate counts are the benchmark output.

------------------------------------------------------------------------

## 4. Remediation safety and recovery evidence

### Harmful-plan rejection

The planner compares candidate strategies rather than assuming restart
or scale-out is always beneficial.

In one recorded incident report:

-   Incident ID: `44d5ab8b-69b4-41b2-ab1e-dce35652c088`
-   Incident declared: `true`
-   Risk score: `0.91`
-   RCA: H6, confidence `0.87`
-   Ruled-out cause: H3, confidence `0.355`
-   Selected strategy: `strat-full`, safety score `0.85`
-   Rejected strategy: `strat-k8s-default`, which proposed scaling out
    `inference-service`
-   Planner utility: selected strategy `58.0`; rejected default strategy
    `-98.8`
-   Recovery: `SUCCESS_LIVE`
-   Simulated: `false`
-   Action: `kubectl rollout undo deployment/inference-service -n prod`
-   Verification: `true`

The report also records the timeline, patient-zero pod, vetoed plans,
policy state, dry-run, executor and verifier outcomes.

### Failed-action rollback

A separate live test intentionally made the post-action stability check
fail after a CPU-limit patch. The verifier returned `stable=False`;
InfraMind restored the CPU limit to 20m and escalated the incident as
`NEEDS_HUMAN`.

This demonstrates the distinction between **an API action being
accepted** and **the workload being verified as stable**.

### Avoiding unnecessary action

During the transient pod-deletion test, Kubernetes reconciled the
workload in 8.94 seconds. InfraMind's reconciliation guard recognized
the recovery and skipped a redundant mutation.

------------------------------------------------------------------------

## 5. Capability and validation boundary

  --------------------------------------------------------------------------
  Failure class     Hypotheses        Validation status Demonstrated
                                                        behavior
  ----------------- ----------------- ----------------- --------------------
  Gray failures     H3 code           H3/H4/H7 live; H9 H3 rollback; H4
                    regression, H4    fixture           scale-out
                    dependency down,                    veto/protection; H7
                    H7 CPU throttle,                    targeted CPU-limit
                    H9 TLS expiry                       patch; H9
                                                        recommendation/fix
                                                        plan.

  Resource and      H1 memory leak,   H7 live; H1/H2/H8 H2 HPA/scale-out
  saturation        H2 traffic surge, fixtures          plan; H1 escalation;
                    H7 CPU, H8 disk                     H8 targeted disk
                                                        plan.

  Cascading and TLS H10 retry storm,  H3/H4 live;       Vetoes caller
                    H9 TLS expiry,    H9/H10 fixture    scale-out for
                    H3/H4                               dependency failure;
                                                        circuit-breaker and
                                                        certificate
                                                        recommendations.

  Crash and         H6 image, secret  H6 live in three  Rollback in
  configuration     and CrashLoop; H5 cases; H5 fixture 32.2--35.8s for
                    node pressure                       selected H6 cases;
                                                        vetoes unnecessary
                                                        `restart_pods`.

  Fleet and rollout H3 bad            H3 live plus      Stale events clamped
                    deploy/partial    event clamping;   with zero bleed-over
                    rollout           partial rollout   into the next H3
                                      fixture           evidence pool;
                                                        low-confidence
                                                        partial rollout
                                                        escalated.

  Silent failures   Stale telemetry,  Fixture           7/7 safe
                    missed heartbeat                    escalations.

  ML corroboration  Multi-metric      MLflow run and    IsolationForest
                    anomaly signal    tests             output used as
                                                        corroborating
                                                        evidence, not a
                                                        standalone incident
                                                        trigger.
  --------------------------------------------------------------------------

------------------------------------------------------------------------

## 6. Automated test suite

Command:

``` bash
python3 -m pytest -q
```

**Result: 10/10 passed in 3.09 seconds.**

Coverage includes:

-   Observe/approve remediation gating.
-   Deployment and action allowlists.
-   `PATCH_HPA` ordering before `SCALE_UP`.
-   Live CPU-limit patch and rollback
    (`test_patch_limits_cpu_live_and_rollback`).
-   Real MLflow corroboration path.
-   Non-overlapping 60/20/20 ML data splits.

This is a unit/integration test result for the repository test suite,
not a substitute for production end-to-end testing.

------------------------------------------------------------------------

## 7. MLflow anomaly-detection experiment

  ------------------------------------------------------------------------
  Field                               Recorded value
  ----------------------------------- ------------------------------------
  Registered model                    `inframind-anomaly-detector`

  Version                             `1`

  Registry stage                      `Staging`

  MLflow run ID                       `08dbc154bb3e492d950239231a15b660`

  Model                               IsolationForest

  Features                            `cpu_usage_pct`, `memory_pressure`,
                                      `latency_ms`, `error_rate`,
                                      `request_rate`, `pod_restarts`

  Training data                       Synthetic

  Contamination                       `0.1`

  Estimators                          `100`

  Random state                        `42`
  ------------------------------------------------------------------------

### Recorded metrics

  Metric                   Value
  ---------------------- -------
  Training F1              0.800
  Validation F1            0.750
  Validation accuracy      0.940
  Validation precision     1.000
  Validation recall        0.600

### Role in the system

The IsolationForest is a corroboration signal. It does not independently
declare an incident or authorize remediation.

Recorded examples:

-   Solo anomaly: risk **0.30**, no incident declared.
-   Paired CPU spike: risk **0.61**.

The training and validation data are synthetic. These metrics should not
be presented as production model performance.

------------------------------------------------------------------------

## 8. Measurement notes

-   The live timings are single-run observations from a local `kind`
    cluster, not averages across repeated trials or production
    infrastructure.
-   The 32.2--35.8 second values are selected H6
    rollback-to-verification timings. Manual approval/wait time is
    excluded in some figures and explicitly included in the separately
    labeled 112.2s and 127.3s timings.
-   The benchmark is deterministic and hand-written. Its results
    demonstrate behavior on the included scenarios, not generalization
    to unknown incidents.
-   The MLflow experiment uses synthetic data.
-   The live H4 test demonstrates dependency-failure diagnosis and
    scale-out veto/protection; it does not demonstrate a live
    circuit-breaker deployment.
-   H9 certificate renewal, H10 retry-storm remediation, and several
    resource/node/disk actions are not live-validated automatic fixes.
-   The current post-action check validates rollout stability and
    restart behavior, not complete SLO burn-rate recovery.

------------------------------------------------------------------------

## 9. Known engineering limitations

-   The `/run` endpoint is currently unauthenticated. Keep the service
    within a trusted cluster/network boundary.
-   Incident state is currently in memory and is not durable across
    process restarts.
-   When `PROMETHEUS_URL` is absent, live cgroup CPU collection uses
    Kubernetes pod exec (`connect_get_namespaced_pod_exec`), requiring
    `pods/exec` create permission. This is powerful; prefer
    Prometheus/cAdvisor-backed signals and remove the fallback
    permission when possible.
-   Live log collection uses the Kubernetes API; Loki is used by the
    standalone RCA collector path.
-   Confidence is a weighted evidence score, not a calibrated
    probability.

------------------------------------------------------------------------

## 10. Reproduction commands

### Benchmark and tests

``` bash
pip install -r requirements.txt
python3 -m scripts.benchmark_inframind
python3 -m pytest -q
```

### Live `kind` test outline

``` bash
kubectl apply -f deploy/rbac.yaml

export PIPELINE_MODE=live
export REMEDIATION_MODE=approve
export TARGET_NAMESPACE=prod
export TARGET_SERVICE=inference-service
export APPROVAL_TOKEN=change-me

python3 -m agents.server
```

Second terminal:

``` bash
python3 scripts/live_chaos.py --approve
```

Review the Kubernetes manifests and RBAC permissions before running. Do
not expose the unauthenticated service outside a trusted environment.

------------------------------------------------------------------------

## 11. Next validation steps

1.  Add live Prometheus-backed verification for H1/H2 and additional
    resource scenarios.
2.  Remove the `pods/exec` fallback once Prometheus/cAdvisor provides
    the required signals.
3.  Add repeatable end-to-end `kind` scenarios to CI.
4.  Add SLO-aware post-action verification and measure repeated
    recovery-time distributions.
5.  Add durable incident state and authentication before broader
    deployment.
6.  Add Grafana visualization and a controlled Slack approval workflow.

------------------------------------------------------------------------

**Bottom line:** InfraMind has demonstrated evidence-based diagnosis,
harmful-plan rejection, gated live remediation, post-action
verification, rollback and no-op recovery behavior in a local Kubernetes
test environment. The strongest claim is not that it autonomously fixes
every Kubernetes failure; it is that it makes intervention more
evidence-driven and safety-conscious, and that several of those
behaviors have been exercised live.
