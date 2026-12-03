CREATE TABLE IF NOT EXISTS btw_findings (
  run_id STRING, event_id STRING, agent_response STRING
) DISTRIBUTED INTO 1 BUCKETS
WITH ('changelog.mode' = 'append', 'value.format' = 'avro-registry');
