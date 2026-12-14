CREATE DATABASE IF NOT EXISTS agent_cmdb
  CHARACTER SET utf8mb4
  COLLATE utf8mb4_unicode_ci;

USE agent_cmdb;

-- 1. Top-level deployment metadata (standalone, replica set, or sharded cluster)
CREATE TABLE mongodb_deployments (
    name              VARCHAR(128) PRIMARY KEY,
    env_tier          ENUM('prod', 'staging', 'dev') NOT NULL,
    mode              ENUM('standalone', 'replica_set', 'sharded') NOT NULL,
    mongos_uri        VARCHAR(1024) NULL, -- Populated for sharded clusters
    is_active         BOOLEAN NOT NULL DEFAULT TRUE,
    updated_at        TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP,
    -- Exactly the sharded deployments carry a mongos URI
    CONSTRAINT chk_deployment_mongos_uri CHECK ((mode = 'sharded') = (mongos_uri IS NOT NULL))
) ENGINE=InnoDB;

-- 2. Replica sets (1 per replica_set deployment; multiple per sharded deployment for shards + configsvr)
CREATE TABLE mongodb_replica_sets (
    deployment_name   VARCHAR(128) NOT NULL,
    name              VARCHAR(128) NOT NULL,
    role              ENUM('data_rs', 'shard', 'config_server') NOT NULL,
    uri               VARCHAR(1024) NOT NULL,
    is_active         BOOLEAN NOT NULL DEFAULT TRUE,
    updated_at        TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP,
    PRIMARY KEY (deployment_name, name),
    CONSTRAINT fk_rs_deployment FOREIGN KEY (deployment_name) REFERENCES mongodb_deployments(name)
) ENGINE=InnoDB;

-- 3. Individual MongoDB instances (supports multiple ports per host)
CREATE TABLE mongodb_servers (
    name              VARCHAR(128) NOT NULL, -- Short hostname (e.g., mongo-prod-shard02-a)
    fqdn              VARCHAR(255) NOT NULL, -- Full FQDN (e.g., mongo-prod-shard02-a.corp.local)
    port              SMALLINT UNSIGNED NOT NULL DEFAULT 27017,
    deployment_name   VARCHAR(128) NOT NULL,
    rs_name           VARCHAR(128) NULL,     -- NULL for mongos or standalone
    node_type         ENUM('mongod', 'mongos', 'arbiter', 'config_server') NOT NULL,
    direct_uri        VARCHAR(512) NOT NULL, -- Includes ?directConnection=true (see 2.3)
    is_active         BOOLEAN NOT NULL DEFAULT TRUE,
    updated_at        TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP,
    PRIMARY KEY (fqdn, port),
    UNIQUE KEY uk_host_port (name, port),
    INDEX idx_deployment_rs (deployment_name, rs_name),
    -- A mongos never belongs to a replica set; an arbiter or config server always does
    CONSTRAINT chk_server_rs CHECK (node_type = 'mongod' OR ((node_type = 'mongos') = (rs_name IS NULL))),
    CONSTRAINT fk_srv_deployment FOREIGN KEY (deployment_name) REFERENCES mongodb_deployments(name),
    CONSTRAINT fk_srv_rs         FOREIGN KEY (deployment_name, rs_name) REFERENCES mongodb_replica_sets(deployment_name, name)
) ENGINE=InnoDB;

