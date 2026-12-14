CREATE TABLE IF NOT EXISTS agent_cmdb.mcp_audit_log (
    invocation_id     CHAR(36) PRIMARY KEY, -- UUIDv7 generated per MCP tool invocation
    executed_at       TIMESTAMP(3) NOT NULL DEFAULT CURRENT_TIMESTAMP(3),
    alert_id          VARCHAR(128) NULL,
    server_name       VARCHAR(255) NOT NULL,
    tool_name         VARCHAR(64) NOT NULL,
    params_json       JSON NOT NULL,
    status            ENUM('ok', 'error', 'blocked') NOT NULL, -- mirrors the envelope
    error_code        VARCHAR(64) NULL,
    duration_ms       INT UNSIGNED NOT NULL,
    INDEX idx_executed_at (executed_at),
    INDEX idx_alert_id (alert_id),
    INDEX idx_server_tool (server_name, tool_name)
) ENGINE=InnoDB;

