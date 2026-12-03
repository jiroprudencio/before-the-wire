CREATE TOOL IF NOT EXISTS btw_read_context
USING CONNECTION `btw-rtce`
WITH ('type' = 'mcp', 'allowed_tools' = 'queryData', 'request_timeout' = '30');
