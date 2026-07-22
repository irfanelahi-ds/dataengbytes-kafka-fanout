from pyspark import pipelines as dp
from pyspark.sql.functions import (
    col,
    to_json,
    try_variant_get,
    from_json,
    struct,
    when,
    length,
    trim,
    expr,
    lit,
    broadcast,
)

app_catalog = spark.conf.get("app_catalog")
app_schema = spark.conf.get("app_schema")

# Shape of the standardized contract the UC UDF returns (metrics vary by event family,
# so metrics is MAP<STRING,VARIANT>).
_UDF_SCHEMA = (
    "STRUCT<event_id STRING, event_type STRING, occurred_at STRING, "
    "site_code STRING, subscriber_code STRING, access STRING, metrics MAP<STRING,VARIANT>>"
)


@dp.view(name="aflow_udf_mutated_events")
def udf_mutated_events():
    """Curated contract: a UC Python UDF derives a standardized cross-family payload
    with per-family metrics, then we enrich it with site region/city via the sites
    dimension. A native fallback keeps the topic flowing if the UDF returns nothing."""
    df = spark.readStream.table("vw_tnx_app_raw_kafka")
    sites = spark.read.table(f"`{app_catalog}`.`{app_schema}`.ref_sites")

    event_id = try_variant_get(col("json_variant"), "$[0].event_id", "string")
    site_code = try_variant_get(col("json_variant"), "$[0].entities[0].participants.site.code", "string")
    udf_json = expr(f"`{app_catalog}`.`{app_schema}`.mutate_json_metrics(to_json(json_variant))").cast("string")

    df = df.select(
        event_id.alias("_event_id"),
        site_code.alias("_site_code"),
        udf_json.alias("_udf_json"),
    ).join(broadcast(sites), col("_site_code") == sites["site_code"], "left")

    parsed = from_json(col("_udf_json"), _UDF_SCHEMA)
    contract = struct(
        parsed.getField("event_id").alias("event_id"),
        parsed.getField("event_type").alias("event_type"),
        parsed.getField("occurred_at").alias("occurred_at"),
        struct(
            parsed.getField("site_code").alias("code"),
            col("region"),
            col("city"),
        ).alias("site"),
        parsed.getField("subscriber_code").alias("subscriber_code"),
        parsed.getField("access").alias("access"),
        parsed.getField("metrics").alias("metrics"),
    )
    # Minimal deterministic fallback if the UDF output is null/empty
    fallback = to_json(
        struct(
            col("_event_id").alias("event_id"),
            lit("unknown").alias("event_type"),
            struct(col("_site_code").alias("code"), col("region"), col("city")).alias("site"),
        )
    )
    value_col = when(
        col("_udf_json").isNotNull() & (length(trim(col("_udf_json"))) > 0), to_json(contract)
    ).otherwise(fallback)

    return df.select(
        col("_event_id").alias("key"),
        value_col.alias("value"),
    )


# Reuse the same broker/auth; write the curated contract to a separate topic
tgt_kafka_server = spark.conf.get("tgt_kafka_server")
tgt_kafka_username = spark.conf.get("tgt_kafka_username")
tgt_kafka_password = spark.conf.get("tgt_kafka_password")
truststore_location = spark.conf.get("tgt_kafka_ssl_truststore_location")

base_topic = spark.conf.get("tgt_kafka_topic")
tgt_kafka_topic_mutated = spark.conf.get("tgt_kafka_topic_mutated", f"{base_topic}_mutated")


dp.create_sink(
    name="tnx_kafka_sink_mutated",
    format="kafka",
    options={
        "kafka.bootstrap.servers": tgt_kafka_server,
        "topic": tgt_kafka_topic_mutated,
        "kafka.security.protocol": "SASL_SSL",
        "kafka.sasl.mechanism": "SCRAM-SHA-256",
        "kafka.sasl.jaas.config": f'kafkashaded.org.apache.kafka.common.security.scram.ScramLoginModule required username="{tgt_kafka_username}" password="{tgt_kafka_password}";',
        "kafka.ssl.truststore.type": "PEM",
        **({"kafka.ssl.truststore.location": truststore_location} if truststore_location else {}),
    },
)


@dp.append_flow(name="kafka_sink_udf_mutated_events", target="tnx_kafka_sink_mutated")
def kafka_sink_flow_udf_mutated():
    return spark.readStream.table("aflow_udf_mutated_events")
