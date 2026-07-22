from pyspark import pipelines as dp
from pyspark.sql.functions import (
    col,
    from_json,
    to_json,
    transform,
    current_timestamp,
    try_variant_get,
    element_at,
    map_keys,
    expr,
    when,
    lit,
    broadcast,
    struct,
)

# Explicit schema for the raw event array. event_details stays MAP<STRING,VARIANT>
# so the per-type payload variation is absorbed and schema inference never has to
# re-evolve -> the flow stops flapping/restarting on schema changes.
_ELEMENT = (
    "STRUCT<"
    "event_id STRING, version INT, ingest_ts STRING, start_time STRING, end_time STRING, "
    "resolution_time STRING, status STRING, "
    "entities ARRAY<STRUCT<"
    "entity_id STRING, start_time STRING, end_time STRING, status STRING, "
    "execution STRUCT<execution_timestamp STRING, on_network BOOLEAN, access STRING>, "
    "event_details MAP<STRING,VARIANT>, "
    "participants STRUCT<site STRUCT<code STRING>, subscriber STRUCT<code STRING>>"
    ">>, "
    "source_system_metadata STRUCT<application STRING, environment STRING>"
    ">"
)
_ARRAY_SCHEMA = f"ARRAY<{_ELEMENT}>"

app_catalog = spark.conf.get("app_catalog")
app_schema = spark.conf.get("app_schema")


@dp.view(name="aflow_augmented_events")
def append_flow_augmented():
    """Augmentation-only contract: preserve the original payload exactly, and ADD
    fields (publication_ts, site enrichment, operational metadata). Additive, so
    existing consumers of the original shape keep working."""
    df = spark.readStream.table("vw_tnx_app_raw_kafka")
    sites = spark.read.table(f"`{app_catalog}`.`{app_schema}`.ref_sites")

    # Path access on the VARIANT for the join key + operational-metadata inputs
    df = df.select(
        col("json_variant"),
        try_variant_get(col("json_variant"), "$[0].event_id", "string").alias("_event_id"),
        try_variant_get(col("json_variant"), "$[0].entities[0].participants.site.code", "string").alias("_site_code"),
        element_at(
            map_keys(try_variant_get(col("json_variant"), "$[0].entities[0].event_details", "MAP<STRING, VARIANT>")),
            1,
        ).alias("_event_type"),
        try_variant_get(
            col("json_variant"), "$[0].entities[0].event_details['network_alarm'].severity", "string"
        ).alias("_alarm_severity"),
    )

    # Lookup / join against the static sites dimension (enrichment in the republishing path)
    df = df.join(broadcast(sites), df["_site_code"] == sites["site_code"], "left")

    # Derived operational metadata the NOC / routing layer cares about
    priority = (
        when(col("_alarm_severity").isin("CRITICAL", "MAJOR"), lit("P1"))
        .when(col("_alarm_severity") == "MINOR", lit("P2"))
        .when(col("_event_type") == "network_alarm", lit("P3"))
        .otherwise(lit("P4"))
    )
    routing_key = (
        when(col("_event_type") == "network_alarm", lit("fault-management"))
        .when(col("_event_type").isin("call_record", "data_session"), lit("usage-mediation"))
        .when(col("_event_type") == "kpi_measurement", lit("performance-mgmt"))
        .when(col("_event_type") == "plan_change", lit("billing-provisioning"))
        .otherwise(lit("default"))
    )
    df = df.withColumn("_priority", priority).withColumn("_routing_key", routing_key)

    # Parse with the explicit schema, then ADD fields (original fields untouched)
    arr = from_json(to_json(col("json_variant")), _ARRAY_SCHEMA)
    enrichment = struct(col("region"), col("city"), col("country"), col("site_type"))
    ops = struct(
        col("_priority").alias("priority"),
        col("_routing_key").alias("routing_key"),
        expr("uuid()").alias("processing_id"),
    )
    aug = transform(
        arr,
        lambda e: e.withField("publication_ts", current_timestamp())
        .withField("_enrichment", enrichment)
        .withField("_ops", ops),
    )

    return df.select(
        col("_event_id").alias("key"),
        to_json(aug).alias("value"),
    )
