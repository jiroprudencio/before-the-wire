CREATE TABLE IF NOT EXISTS btw_invoice_context (
  `key` STRING NOT NULL,
  run_id STRING, supplier_id STRING, supplier_name STRING, invoice_id STRING,
  shipment_ref STRING, amount STRING, currency STRING, approved_version INT,
  current_version INT, callback_ref STRING,
  PRIMARY KEY (`key`) NOT ENFORCED
) DISTRIBUTED BY (`key`) INTO 1 BUCKETS
WITH ('changelog.mode' = 'upsert', 'key.format' = 'raw', 'value.format' = 'avro-registry');
