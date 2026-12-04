CREATE TABLE IF NOT EXISTS btw_exceptions (
  run_id STRING, event_id STRING, supplier_id STRING, notice STRING
) DISTRIBUTED INTO 1 BUCKETS
WITH ('changelog.mode' = 'append', 'value.format' = 'avro-registry');
