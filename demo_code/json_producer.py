# Databricks notebook source
# MAGIC %pip install kafka-python

# COMMAND ----------

from kafka import KafkaProducer
import json, random, uuid, time, copy, os
from datetime import datetime, timezone, timedelta

TOTAL_MESSAGES = 100000
RATE_PER_SEC = 100
LOG_EVERY = 1000
catalog = "your_catalog"
schema = "your_schema"
volume_name = "your_volume"

# Aiven Kafka connection (SCRAM-SHA-256 over SASL_SSL with PEM trust)
AIVEN_BOOTSTRAP = f"kafkacluster_aivencloud.com:11788"
AIVEN_USERNAME = "avnadmin"
AIVEN_PASSWORD = "password"
AIVEN_SASL_MECHANISM = "SCRAM-SHA-256"
AIVEN_SECURITY_PROTOCOL = "SASL_SSL"
AIVEN_SSL_CAFILE = f"/Volumes/{catalog}/{schema}/{volume_name}/ca.pem"
AIVEN_TOPIC = "src_topic_02"

# Toggle whether to keep product_id prefix aligned to event_id
UPDATE_TP_ID = True

try:
    BASE_DIR = os.path.dirname(os.path.abspath(__file__))
except NameError:
    BASE_DIR = os.getcwd()

JSON_TEMPLATE_PATHS = [
    os.path.join(BASE_DIR, 'raw_jsons', 'EVT_10001_CALL_RECORD.json'),
    os.path.join(BASE_DIR, 'raw_jsons', 'EVT_20002_DATA_SESSION.json'),
    os.path.join(BASE_DIR, 'raw_jsons', 'EVT_30003_NETWORK_ALARM.json'),
    os.path.join(BASE_DIR, 'raw_jsons', 'EVT_40004_KPI_MEASUREMENT.json'),
    os.path.join(BASE_DIR, 'raw_jsons', 'EVT_50005_PLAN_CHANGE.json'),
]

SITE_CODES = ["SITE_NYC_01", "SITE_NYC_05", "SITE_SFO_10", "SITE_LDN_22", "SITE_REMOTE"]
SUBSCRIBER_CODES = ["SUB_ABC123", "SUB_XYZ789", "SUB_DEF456", "SUB_GHI321", "SUB_MNO555"]
ACCESS_TYPES = [None, "4G", "5G", "3G", "WiFi", "VoLTE"]  # weighted later

def build_kafka_producer():
    """
    Creates a kafka.KafkaProducer using SCRAM-SHA-256 over SASL_SSL with PEM CA file if provided.
    Required keys are configured at the top of this file.
    """
    return KafkaProducer(
        bootstrap_servers=AIVEN_BOOTSTRAP,
        security_protocol=AIVEN_SECURITY_PROTOCOL,
        sasl_mechanism=AIVEN_SASL_MECHANISM,
        sasl_plain_username=AIVEN_USERNAME,
        sasl_plain_password=AIVEN_PASSWORD,
        ssl_cafile=AIVEN_SSL_CAFILE,
        linger_ms=10,
        acks="all",
        value_serializer=lambda v: json.dumps(v, separators=(",", ":")).encode("utf-8"),
        key_serializer=lambda v: v.encode("utf-8"),
    )

def load_json_templates(paths):
    templates = []
    for p in paths:
        with open(p, "r") as fh:
            templates.append(json.load(fh))
    if len(templates) != 5:
        print(f"WARNING: expected 5 templates, found {len(templates)}")
    return templates

def _utc_now_iso_z():
    return datetime.now(timezone.utc).isoformat(timespec="milliseconds").replace("+00:00", "Z")

def _date_only(dt):
    return dt.date().isoformat()

def _iso_at(dt):
    # always Z, with ms
    return dt.astimezone(timezone.utc).isoformat(timespec="milliseconds").replace("+00:00", "Z")

def _weighted_choice(options, weights):
    return random.choices(options, weights=weights, k=1)[0]

def mutate_event_id_and_common_fields(doc):
    """
    doc: JSON array with a single top-level object.
    Returns (doc, new_event_id)
    """
    if not isinstance(doc, list) or not doc:
        raise ValueError("Template must be a non-empty top-level JSON array")

    top = doc[0]

    # --- (1) event_id + ingest_ts ---
    original = top.get("event_id", "UNKNOWN")
    new_tid = f"{original}-{uuid.uuid4().hex}"
    top["event_id"] = new_tid
    top["ingest_ts"] = _utc_now_iso_z()

    # Keep entity_id prefix aligned (optional)
    if UPDATE_TP_ID and isinstance(top.get("entities"), list):
        for tp in top["entities"]:
            tpid = tp.get("entity_id")
            if isinstance(tpid, str) and "/" in tpid:
                suffix = tpid.split("/", 1)[1]
                tp["entity_id"] = f"{new_tid}/{suffix}"

    # --- (2) version (skewed to 1) ---
    if "version" in top:
        top["version"] = _weighted_choice(
            [1, 2, 3, 4, 5, 6],
            [80, 10, 5, 3, 1, 1]
        )

    # --- (3) times (realistic recent timestamps, not dates) ---
    now = datetime.now(timezone.utc)
    start_dt = now - timedelta(minutes=random.randint(0, 720))       # within the last ~12h
    end_dt = start_dt + timedelta(seconds=random.randint(20, 1800))  # 20s..30min activity window
    res_dt = end_dt + timedelta(minutes=random.randint(5, 240))      # resolution/settle after the window
    if "start_time" in top:
        top["start_time"] = _iso_at(start_dt)
    if "end_time" in top:
        top["end_time"] = _iso_at(end_dt)
    if "resolution_time" in top:
        top["resolution_time"] = _iso_at(res_dt) if random.random() < 0.6 else None

    # --- (4) status (top-level) ---
    completed = end_dt.date() <= now.date()
    if "status" in top:
        if completed:
            top["status"] = "Completed"
        else:
            # small chance of cancellation; otherwise realistic in-flight states
            top["status"] = _weighted_choice(
                ["Active", "Completed", "Failed", "Dropped"],
                [40, 55, 3, 2]
            )

    # --- (5) entity-aligned fields ---
    if isinstance(top.get("entities"), list):
        for tp in top["entities"]:
            # timestamps (mirror the event window)
            if "start_time" in tp:
                tp["start_time"] = _iso_at(start_dt)
            if "end_time" in tp:
                tp["end_time"] = _iso_at(end_dt)

            # status
            if "status" in tp:
                tp["status"] = "Completed" if completed else _weighted_choice(
                    ["Active", "Completed", "Failed", "Dropped"],
                    [40, 55, 3, 2]
                )

            # execution
            if "execution" in tp and isinstance(tp["execution"], dict):
                exe = tp["execution"]
                exe_ts = start_dt + timedelta(hours=random.randint(0, 8), minutes=random.randint(0, 59), seconds=random.randint(0, 59))
                exe["execution_timestamp"] = _iso_at(exe_ts)

                on_network = _weighted_choice([True, False], [90, 10])
                exe["on_network"] = on_network

                # Access type (4G/5G/WiFi/etc.)
                exe["access"] = _weighted_choice(["5G", "4G", "WiFi", "3G", None], [40, 40, 15, 4, 1])

            # DO NOT touch tp["event_details"]

            # participants
            tpr = tp.get("participants")
            if isinstance(tpr, dict):
                if "site" in tpr and isinstance(tpr["site"], dict) and "code" in tpr["site"]:
                    tpr["site"]["code"] = random.choice(SITE_CODES)
                if "subscriber" in tpr and isinstance(tpr["subscriber"], dict) and "code" in tpr["subscriber"]:
                    tpr["subscriber"]["code"] = random.choice(SUBSCRIBER_CODES)

    # --- (6) metadata tweaks (only if keys exist) ---
    ssm = top.get("source_system_metadata")
    if isinstance(ssm, dict):
        if "environment" in ssm:
            ssm["environment"] = _weighted_choice(["OVERNIGHT", "INTRADAY", "EOD", "PROD"], [40, 20, 20, 20])

    return doc, new_tid

def delivery_report(record_metadata):
    print(f"Delivered to {record_metadata.topic} [partition={record_metadata.partition}] offset={record_metadata.offset}")

def produce_randomized(topic, templates, total_messages=TOTAL_MESSAGES, rate_per_sec=RATE_PER_SEC):
    producer = build_kafka_producer()
    start = time.perf_counter()

    for i in range(total_messages):
        # throttle to ~rate_per_sec
        scheduled_time = start + (i / rate_per_sec)
        now = time.perf_counter()
        if scheduled_time > now:
            time.sleep(scheduled_time - now)

        base = random.choice(templates)
        doc = copy.deepcopy(base)

        try:
            doc, new_trade_num = mutate_event_id_and_common_fields(doc)
        except Exception as e:
            print(f"[{i}] skip due to mutation error: {e}")
            continue

        value = doc
        key = new_trade_num

        try:
            f = producer.send(topic=topic, key=key, value=value)
            if (i + 1) % LOG_EVERY == 0:
                md = f.get(timeout=10)
                delivery_report(md)
        except Exception as e:
            print(f"[{i}] produce error: {e}")
            time.sleep(0.1)

        if (i + 1) % LOG_EVERY == 0:
            elapsed = time.perf_counter() - start
            rate = (i + 1) / max(elapsed, 1e-6)
            print(f"Produced {i+1:,}/{total_messages:,} msgs | avg {rate:.1f} msg/s")

    producer.flush()
    print("All messages flushed.")

# --- run ---
topic = AIVEN_TOPIC
templates = load_json_templates(JSON_TEMPLATE_PATHS)
produce_randomized(topic, templates)
