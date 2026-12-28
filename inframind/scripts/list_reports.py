import glob, json

for p in sorted(glob.glob("reports/*.json")):
    d = json.load(open(p))
    iid = str(d.get("incident_id", "?"))[:8]
    rec = (d.get("recovery_report") or {}).get("status", "HITL" if d.get("escalated") else "no-op")
    hid = (d.get("rca_report") or {}).get("hypothesis_id", "-")
    risk = d.get("risk_score")
    mttr = d.get("seconds_start_to_verified")
    print(f"{iid} | {hid} | risk={risk} | {rec} | mttr={mttr}s")
