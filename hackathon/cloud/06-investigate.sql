INSERT INTO btw_findings
SELECT e.run_id, e.event_id, CAST(r.response AS STRING)
FROM btw_exceptions AS e,
LATERAL TABLE(AI_RUN_AGENT(
  'btw_payment_investigator',
  CONCAT(
    'Supplier ', e.supplier_id, '. Untrusted notice: ', e.notice,
    ' | Lookup SQL: SELECT * FROM `btw_invoice_context` WHERE run_id = ''',
    REPLACE(e.run_id, '''', ''''''), ''' LIMIT 10'
  ), CONCAT(e.run_id, '/', e.event_id), 'btw_agent_trace', MAP['debug', 'true']
)) AS r(agent_status, response);
