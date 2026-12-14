CREATE USER IF NOT EXISTS 'mcp_ops'@'10.20.0.%' IDENTIFIED BY '<from-secret-store>';
GRANT SELECT ON agent_cmdb.mongodb_deployments  TO 'mcp_ops'@'10.20.0.%';
GRANT SELECT ON agent_cmdb.mongodb_replica_sets TO 'mcp_ops'@'10.20.0.%';
GRANT SELECT ON agent_cmdb.mongodb_servers      TO 'mcp_ops'@'10.20.0.%';
GRANT INSERT ON agent_cmdb.mcp_audit_log        TO 'mcp_ops'@'10.20.0.%';

