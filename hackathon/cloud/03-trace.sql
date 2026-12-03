CREATE TABLE IF NOT EXISTS btw_agent_trace (
  agent_name STRING NOT NULL, job_id STRING NOT NULL, request_id STRING NOT NULL,
  statement_name STRING NOT NULL, iteration INT NOT NULL, `type` STRING NOT NULL,
  `data` STRING NOT NULL, metrics STRING
) DISTRIBUTED INTO 1 BUCKETS WITH ('value.format' = 'avro-registry');
