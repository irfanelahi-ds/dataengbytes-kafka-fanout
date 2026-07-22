## Telco Streaming Demo on Databricks (Kafka → Kafka)

This repo contains scripts to reproduce end-to-end streaming demo:

- Ingest synthetic telecom events from Kafka to outbound Kafka topics after augmenting or curating them
- In parallel, ingest the Kafka events as variant in Bronze layer, acting as evidence store.
- Project a flattened Silver table across event shapes


Tech used: Aiven Kafka (Free), Databricks Spark Declarative Pipelines, Variant format, Unity Catalog.


### TL;DR
Recommended: use the Databricks Asset Bundle (DAB) in this repo to deploy the pipeline and supporting jobs. Manual instructions remain below as reference.

High-level:
1) Create a free Aiven Kafka cluster, enable SASL, create 3 topics (source, augmented, mutated), and download `ca.pem`.
2) Set variables in `databricks.yml` under `targets.dev.variables` for Kafka and UC (catalog, schema, topics, credentials).
3) Validate and deploy the bundle; run the setup job to create the UC volume and UDF.
4) Upload `ca.pem` into the created volume and set the full path in `databricks.yml` (`ca_pem_path`).
5) Run the demo_code/json_producer.py, after updating the Kafka credentials, to send randomized JSON payload to Kafka topic, based on Telecommunication events like call record, network alarm etc.
6) Run the SDP pipeline, created via DAB, and verify tables and Kafka sinks.

---

## DAB-based deployment (recommended)
This DAB deployment will generate the following Databricks resources:

- **Pipeline**: A Spark Declarative Pipeline that ingests, transforms, and republishes streaming telecom events.
- **Python UDF**: A Unity Catalog Python user-defined function to mutate and extract metrics from streaming payloads.
- **Setup Job**: A Databricks job that automates one-time setup tasks, including deployment of the UDF and seeding a reference table for streaming transformations.
- **Seed Reference Table**: A small table will be created in the specified catalog and schema. This table is used for lookup transformations within the pipeline (for example, mapping site codes to regions).
- **Volume**: Managed Unity Catalog volume for securely storing the TLS CA certificate (`ca.pem`) used to trust your Kafka connection.

All necessary variables for Kafka, Unity Catalog, and pipeline integration exposed for flexible deployment.



### Prerequisites
- Databricks CLI installed and authenticated (OAuth U2M is fine):
  ```bash
  databricks -v
  databricks auth login --host https://<your-workspace-host>
  ```
- A Kafka cluster. This demo uses Aiven Kafka (free). In Aiven:
  - Enable SASL authentication (SCRAM-SHA-256).
  - Create three topics:
    - Source topic (e.g., `src_topic`)
    - Augmented output topic (e.g., `out_aug_topic`)
    - Curated output topic (e.g., `out_cur_topic`)
  - Collect: bootstrap server (host:port), username, password.
  - Download the CA certificate file `ca.pem`.

- A DBSQL Warehouse (ideally serverless), which will be used by the setup job to create the Unity Catalog Python UDF and the reference seed table.  



### Configure bundle variables
Edit `databricks.yml` (at repo root), under:
`targets.dev.variables`:
- Kafka:
  - `src_kafka_server`, `src_kafka_topic`, `src_kafka_username`, `src_kafka_password`
  - `tgt_kafka_server`, `tgt_kafka_topic`, `tgt_kafka_username`, `tgt_kafka_password`
  - `tgt_kafka_topic_mutated`
- Unity Catalog:
  - `catalog`, `schema`, and your `warehouse_id`
- Volume:
  - `volume_name` (e.g., `some_stuff`)


### Validate and deploy
From the repo root:
```bash
databricks --profile <your-profile> bundle validate --target dev
databricks --profile <your-profile> bundle deploy --target dev
```

### One-time setup job (creates volume, UDF, and seeds reference)
Run the bundled job by key (not display name):
```bash
databricks --profile <your-profile> bundle run setup_udf_and_seed --target dev
```

### Upload CA certificate and set its path
After the setup job, a managed volume exists at:
```
/Volumes/<catalog>/<schema>/<volume_name>/
```
Upload `ca.pem` into that folder (Workspace UI → Data → Volumes → Upload).

Update the CA path variable in `databricks.yml`:
- The path to your CA certificate is set via the variables `src_kafka_ssl_truststore_location` and `tgt_kafka_ssl_truststore_location`.
```
/Volumes/<catalog>/<schema>/<volume_name>/ca.pem
```
Re-validate and deploy to propagate the change:
```bash
databricks --profile <your-profile> bundle validate --target dev
databricks --profile <your-profile> bundle deploy --target dev
```
### Run the Kafka JSON producer

To publish test events to your Kafka topic, run the provided producer notebook.  
First, edit the following variables in `demo_code/json_producer.py` notebook to match your Aiven (or other Kafka) connection:

- `AIVEN_BOOTSTRAP` (e.g., `"kafkaabcd.b.aivencloud.com:11788"`)
- `AIVEN_USERNAME`
- `AIVEN_PASSWORD`
- `AIVEN_SASL_MECHANISM` (typically `"SCRAM-SHA-256"`)
- `AIVEN_SECURITY_PROTOCOL` (typically `"SASL_SSL"`)
- `AIVEN_SSL_CAFILE` (path to your CA file in the volume, e.g., `"/Volumes/<catalog>/<schema>/<volume_name>/ca.pem"`)
- `AIVEN_TOPIC` (your Kafka source topic, e.g., `src_topic`)

Then, run the json_producer notebook. This will publish a stream of randomized test events into your configured Kafka topic.
The producer notebook generates randomized JSON events by following the structure defined in `raw_jsons`. Each event includes an extra field `ingest_ts`, which records the UTC timestamp when the event is published to the Kafka topic. 

You can configure the throughput (rate of message publishing) by setting the desired messages-per-second before running the producer. This allows you to control how rapidly events are sent to Kafka for testing or demonstration purposes.


### Run the pipeline
Start the pipeline defined in the bundle:
```bash
databricks --profile <your-profile> bundle run telco_pipeline --target dev
```
Monitor in Jobs & Pipelines UI; verify Bronze/Silver tables and Kafka sinks.
The pipeline reads the source topic once and fans out to four governed outputs:
- **Augmentation flow (to Kafka):** retains the original JSON payload exactly and *adds* fields — a `publication_ts`, an `_enrichment` block (region/city/country/site_type, joined from the static `ref_sites` dimension), and an `_ops` block (derived priority + routing_key + a processing id). Additive by design, so existing consumers of the original shape keep working.
- **Curated flow (to Kafka):** a Unity Catalog Python UDF projects each event into one standardized cross-family contract — `{ event_id, event_type, occurred_at, site{code,region,city}, subscriber_code, access, metrics{...} }` — where the `metrics` block is per event family (e.g. call_record → duration_sec/call_type, data_session → bytes_total/apn, network_alarm → severity/affected_users, kpi_measurement → throughput_mbps/rsrp_avg/sinr_avg, plan_change → old_plan/new_plan/is_upgrade).
- **Bronze (lakehouse):** the raw payload landed as `VARIANT` with soft, non-blocking expectations — a full-fidelity evidence store for replay and audit.
- **Silver (lakehouse):** a flattened, enriched analytics table across all event shapes (identity, timing, participants, inferred event_type, and the joined site region/city/country/site_type).

This setup enables both near real-time event enrichment/curation (via Kafka) and reliable, query-ready storage (via streaming tables) — all from one declarative pipeline.


Notes:
- The SDP pipeline is continuous and uses serverless compute. Be mindful of costs and stop the pipeline when the demo is complete.
- Schema handling: the augmentation flow pins an explicit output schema (event_details kept as a `MAP<STRING,VARIANT>` so per-type payload variation is absorbed), so the Kafka sink stays stable under upstream drift rather than re-inferring and restarting. For latency-sensitive demos, still run the pipeline first so it is warm and ready, then run the demo in the following sequence: 
  - run the SDP pipeline, so that pipeline is ready to process source kafka topic events.
  - run json_producer.py so that it starts pumping events to source kafka topic.
  - verify in the outbound kafka topic (augmented) that the events are appearing. Show the difference between `ingest_ts` and `publication_ts`.


Security protocol and mechanism are set in code to `SASL_SSL` with `SCRAM-SHA-256`.


### What the SDP pipeline does - More Details

1) `01_raw_streaming_table.sql`  
   - Reads Kafka with the provided configs, parses JSON into `VARIANT`, creates streaming table `tnx_app_raw_tbl` with a few soft expectations.

2) `02_transformed_streaming_table.sql`  
   - Projects a compact, resilient Silver table `tnx_app_transformed_tbl` (identity, timing, participants, inferred event_type, enrichment).

3) `03a_append_flows_kafka.py` + `03b_downstream_kafka_sink.py`  
   - Builds a view that adds `publication_ts` and emits key/value to Kafka sink topic (`tgt_kafka_topic`).

4) `03c_udf_mutation_kafka.py`  
   Applies the UC Python UDF to the JSON payload to build the standardized curated contract (per-family `metrics`, region-enriched `site`), and sends results to a second Kafka sink (`tgt_kafka_topic_mutated`).



## 7) Verification checklist

- Producer can publish messages to the source topic (Aiven console shows message rate)
- Pipeline runs:
  - Table `tnx_app_raw_tbl` is created and receiving data
  - Table `tnx_app_transformed_tbl` is being updated
  - Kafka sink topic `tgt_kafka_topic` shows augmented messages
  - Kafka sink topic `tgt_kafka_topic_mutated` shows the curated standardized contract (per-family `metrics` block, region-enriched `site`)