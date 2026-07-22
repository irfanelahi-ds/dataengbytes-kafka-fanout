from pyspark import pipelines as dp
from pyspark.sql.functions import (
    col,
    from_json,
    to_json,
    transform,
    lit,
    current_timestamp,
    try_variant_get,
)


tgt_kafka_server = spark.conf.get("tgt_kafka_server")
tgt_kafka_topic = spark.conf.get("tgt_kafka_topic")
tgt_kafka_username = spark.conf.get("tgt_kafka_username")
tgt_kafka_password = spark.conf.get("tgt_kafka_password")
truststore_location = spark.conf.get("tgt_kafka_ssl_truststore_location")


dp.create_sink(
    name="tnx_kafka_sink",
    format="kafka",
    options={
        "kafka.bootstrap.servers": tgt_kafka_server,
        "topic": tgt_kafka_topic,
        "kafka.security.protocol": "SASL_SSL",
        "kafka.sasl.mechanism": "SCRAM-SHA-256",
        "kafka.sasl.jaas.config": f'kafkashaded.org.apache.kafka.common.security.scram.ScramLoginModule required username="{tgt_kafka_username}" password="{tgt_kafka_password}";',
        # TLS trust with PEM
        "kafka.ssl.truststore.type": "PEM",
        **({"kafka.ssl.truststore.location": truststore_location} if truststore_location else {}),
    },
)


@dp.append_flow(name="kafka_sink_augmented_events", target="tnx_kafka_sink")
def kafka_sink_flow_augmented():
    return spark.readStream.table("aflow_augmented_events")
