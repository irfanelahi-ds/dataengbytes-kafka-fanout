
CREATE TEMPORARY VIEW vw_tnx_app_raw_kafka as
with base as (
  SELECT
    *
  FROM
    STREAM read_kafka(
      bootstrapServers => '${src_kafka_server}',
      subscribe => '${src_kafka_topic}',
      startingOffsets => 'earliest',
      maxOffsetsPerTrigger => 5000,
      `kafka.security.protocol` => 'SASL_SSL',
      `kafka.sasl.mechanism` => 'SCRAM-SHA-256',
      `kafka.sasl.jaas.config` =>
        'kafkashaded.org.apache.kafka.common.security.scram.ScramLoginModule required username="${src_kafka_username}" password="${src_kafka_password}";',
      `kafka.ssl.truststore.type` => 'PEM',
      `kafka.ssl.truststore.location` => '${src_kafka_ssl_truststore_location}'
    )
)
select
  try_parse_json(cast(value as string)) as json_variant
from
  base;

-- temporary view 
CREATE OR REFRESH STREAMING TABLE tnx_app_raw_tbl
(CONSTRAINT version_positive EXPECT (try_variant_get(json_variant,'$[0].version','int') > 0),
CONSTRAINT start_time_lt_end_time EXPECT (try_variant_get(json_variant,'$[0].start_time','timestamp') <= try_variant_get(json_variant,'$[0].end_time','timestamp')),
CONSTRAINT start_time_not_null EXPECT (try_variant_get(json_variant,'$[0].start_time','timestamp') is not null)
)
  TBLPROPERTIES ('delta.feature.variantType-preview' = 'supported')

 as 
 select * from STREAM(vw_tnx_app_raw_kafka);
