-- Static reference/dimension: cell sites enriched with location + type.
-- Used as a lookup/join in the Silver table and in the Kafka republishing flows.
CREATE TABLE IF NOT EXISTS IDENTIFIER(:catalog || '.' || :schema || '.' || 'ref_sites') (
  site_code STRING PRIMARY KEY,
  region    STRING,
  city      STRING,
  country   STRING,
  site_type STRING
);

INSERT OVERWRITE IDENTIFIER(:catalog || '.' || :schema || '.' || 'ref_sites') VALUES
  ("SITE_NYC_01", "AMER", "New York",      "USA", "MACRO"),
  ("SITE_NYC_05", "AMER", "New York",      "USA", "SMALL_CELL"),
  ("SITE_SFO_10", "AMER", "San Francisco", "USA", "MACRO"),
  ("SITE_LDN_22", "EMEA", "London",        "GBR", "MACRO"),
  ("SITE_REMOTE", "APAC", "Sydney",        "AUS", "CORE");
