CREATE OR REFRESH STREAMING TABLE tnx_app_transformed_tbl
(CONSTRAINT known_site expect (site_code is not null)
)
AS
SELECT
  try_variant_get(b.json_variant, '$[0].event_id', 'string') as event_id,
  try_variant_get(b.json_variant, '$[0].version', 'int') as version,
  element_at(
    map_keys(
      TRY_VARIANT_GET(b.json_variant, '$[0].entities[0].event_details', 'MAP<STRING, VARIANT>')
    ),
    1
  ) AS event_type,
  try_variant_get(b.json_variant, '$[0].start_time', 'timestamp') as start_time,
  try_variant_get(b.json_variant, '$[0].end_time', 'timestamp') as end_time,
  try_variant_get(b.json_variant, '$[0].resolution_time', 'timestamp') as resolution_time,
  try_variant_get(b.json_variant, '$[0].entities[0].participants.site.code', 'string') as site_code,
  try_variant_get(b.json_variant, '$[0].entities[0].participants.subscriber.code', 'string') as subscriber_code,
  try_variant_get(b.json_variant, '$[0].entities[0].execution.access', 'string') as access,
  try_variant_get(b.json_variant, '$[0].entities[0].execution.on_network', 'boolean') as on_network,
  s.region as region,
  s.city as city,
  s.country as country,
  s.site_type as site_type,
  try_variant_get(b.json_variant, '$[0].ingest_ts', 'string') as ingest_ts,
  current_timestamp() as publication_ts
FROM
  STREAM (tnx_app_raw_tbl) b
    left join ${app_catalog}.${app_schema}.ref_sites s
      on try_variant_get(
        b.json_variant,
        '$[0].entities[0].participants.site.code',
        'string'
      ) = s.site_code;
