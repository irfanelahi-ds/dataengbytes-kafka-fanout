-- Standardized cross-event-family contract with per-family derived metrics.
-- Input: the raw event JSON (single-element array). Output: a compact, normalized
-- contract that downstream "service assurance" style consumers can rely on,
-- regardless of which telecom event type arrived.
CREATE OR REPLACE FUNCTION IDENTIFIER(:catalog || '.' || :schema || '.' || 'mutate_json_metrics')(doc STRING)
RETURNS STRING
LANGUAGE PYTHON
AS $$
import json

if doc is None:
    return doc
try:
    j = json.loads(doc)
    top = None
    if isinstance(j, list) and len(j) > 0 and isinstance(j[0], dict):
        top = j[0]
    elif isinstance(j, dict):
        top = j
    if not isinstance(top, dict):
        return doc

    entities = top.get("entities") or []
    ent = entities[0] if isinstance(entities, list) and entities and isinstance(entities[0], dict) else {}
    details = ent.get("event_details") or {}
    # Infer the event family generically from the event_details key (handles drift, no per-type schema)
    event_type = next(iter(details.keys()), "unknown") if isinstance(details, dict) else "unknown"
    d = details.get(event_type) or {} if isinstance(details, dict) else {}
    parts = ent.get("participants") or {}
    site_code = (parts.get("site") or {}).get("code")
    subscriber_code = (parts.get("subscriber") or {}).get("code")
    access = (ent.get("execution") or {}).get("access")

    # Per-family derived metrics from the rich event_details
    metrics = {}
    if event_type == "call_record":
        metrics = {"duration_sec": d.get("duration_sec"), "call_type": d.get("call_type")}
    elif event_type == "data_session":
        up = d.get("bytes_up") or 0
        down = d.get("bytes_down") or 0
        metrics = {"bytes_total": up + down, "apn": d.get("apn")}
    elif event_type == "network_alarm":
        metrics = {"severity": d.get("severity"), "affected_users": d.get("affected_users")}
    elif event_type == "kpi_measurement":
        metrics = {"throughput_mbps": d.get("throughput_mbps"), "rsrp_avg": d.get("rsrp_avg"), "sinr_avg": d.get("sinr_avg")}
    elif event_type == "plan_change":
        old_p, new_p = d.get("old_plan"), d.get("new_plan")
        metrics = {"old_plan": old_p, "new_plan": new_p, "is_upgrade": bool(old_p and new_p and old_p != new_p)}

    out = {
        "event_id": top.get("event_id"),
        "event_type": event_type,
        "occurred_at": top.get("start_time"),
        "site_code": site_code,
        "subscriber_code": subscriber_code,
        "access": access,
        "metrics": metrics,
    }
    return json.dumps(out, separators=(",", ":"))
except Exception:
    return doc
$$;
