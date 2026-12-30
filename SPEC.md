# Technical Specification: Multi-Cluster MongoDB Diagnostic MCP Server

## 1. Overview & Architecture

This specification defines a **single, centralized, read-only Model Context Protocol (MCP) server** (`mongodb-ops-mcp`) for an agentic AI managing MongoDB operations across a multi-cluster fleet.

- **Core Function:** Accept a `server_name` (and optional `port`) extracted from an alert or error log, resolve its deployment topology and connection URI via a **MariaDB CMDB**, execute curated read-only diagnostic commands, and return structured, context-window-safe JSON to the agent for root-cause analysis and recommendations.
- **Operational Scope:** Strictly **read-only** (Phase 1). Write operations, `killOp`, failovers, and index builds are excluded.
- **Target Versions:** MongoDB **7.0, 8.0 and 9.0** (`hello.maxWireVersion` 21, 25 and 29). Server behavior described in this document was verified on 7.0.50, 8.0.40 and 9.0.9. Older servers fail fast with `UNSUPPORTED_VERSION` instead of exercising unverified code paths.
- **Transport:** Streamable HTTP (centralized deployment behind an internal gateway) or `stdio` (local sidecar testing).

```text
Alert / Error Log (contains server_name)
       │
       ▼
  Agent Orchestrator
       │
       ├──► 1. Control Plane / Telemetry (Ops Manager / Prometheus / Logs)
       │        └─ Check metrics & alert history before touching live DB
       │
       └──► 2. mongodb-ops-mcp (Single Centralized Server)
                ├─ Resolves server_name ──► MariaDB CMDB (5-min TTL cache)
                ├─ Reads credentials    ──► Environment Variables
                ├─ Executes command     ──► Target MongoDB (LRU Client Pool)
                └─ Writes audit record  ──► MariaDB Audit Table (async)

```

---

## 2. MariaDB CMDB Schema & Server Resolution

The CMDB normalizes deployment metadata so that updating a `mongos_uri` or `rs_uri` propagates automatically to all member nodes.

Apply the SQL in this document in this order: §2.1 (schema) → §6.3 (audit table) → §4.1 (service account and grants). MariaDB 10.2.1 or later is required (`CHECK` constraints are enforced from 10.2.1); validated on 10.11 and 11.4.

### 2.1 Database Schema

```sql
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

```

- `uk_host_port` makes short names unique per port across the whole fleet, in every environment.
- `is_active` and `updated_at` mean the same on all three tables. The resolver treats an inactive row as absent: the lookup in §2.2, step 2 returns no row unless the server, its replica set and its deployment are all active. `updated_at` is bumped by **any** change to the row (for example flipping `is_active`); it is not a last-seen-in-topology timestamp.
- Rules that span tables (replica-set role versus deployment mode) are enforced by the resolver in §2.2, step 3.

### 2.2 Resolution & Routing Logic

1. **Input Normalization:** Trim whitespace and a trailing dot, and normalize to lowercase. If `server_name` is formatted as `host:port`, split it into `host` and `port`; otherwise default `port` to `27017`. A host that does not match `^[a-z0-9._-]{1,253}$`, or a port outside `1–65535`, is rejected with `INVALID_ARGUMENT`. IP addresses resolve only if they are stored as `name` or `fqdn`.
2. **CMDB Lookup:** both placeholders are bound to the same normalized host. The two `OR` branches are served by `uk_host_port` and the primary key as an index-merge union (about 0.1 ms on 30k servers).

   ```sql
   SELECT
       s.name AS server_name, s.fqdn, s.port, s.node_type, s.direct_uri,
       r.name AS rs_name, r.role AS rs_role, r.uri AS rs_uri,
       d.name AS deployment_name, d.env_tier, d.mode AS deployment_mode, d.mongos_uri
   FROM mongodb_servers s
   JOIN mongodb_deployments d ON s.deployment_name = d.name
   LEFT JOIN mongodb_replica_sets r ON s.deployment_name = r.deployment_name AND s.rs_name = r.name
   WHERE (s.name = ? OR s.fqdn = ?)
     AND s.port = ?
     AND s.is_active = TRUE
     AND d.is_active = TRUE
     AND r.is_active = TRUE
   LIMIT 1;

   ```

   No row → `SERVER_NOT_FOUND` (missing, wrong port, or an inactive server, replica set or deployment).

3. **Consistency Checks:** before any connection is made the resolver validates the record and raises `CMDB_DATA_ERROR` if a non-mongos node of a `replica_set` or `sharded` deployment has no resolvable `rs_name`; if a replica-set role does not fit the deployment mode (`config_server` and `shard` only in `sharded`, `data_rs` only in `replica_set`); if a `sharded` deployment has no active `config_server` replica set; or if a URI violates §2.3.
4. **Connection Routing:**
   - **Node-scoped tools** (`get_server_status`, `get_current_op`, `get_server_logs`, `get_replset_status`, `get_replset_config`) connect via `s.direct_uri` to inspect the exact alerted node.
   - **Deployment-scoped tools** (`get_sharding_overview`, `get_collection_chunk_distribution`, `list_databases`, `list_collections`, `get_db_stats`, `get_coll_stats`, `get_index_stats`, `explain_query`) connect via `d.mongos_uri` if `d.mode = 'sharded'`, otherwise `r.uri` (or `s.direct_uri` for standalone).
   - A tool the resolved node cannot serve is refused up-front with `TOOL_NOT_APPLICABLE`:

     | Tool                                                                 | `mongod` (standalone or RS member) | `arbiter`        | `mongos`             |
     | -------------------------------------------------------------------- | ---------------------------------- | ---------------- | -------------------- |
     | `resolve_server_topology`                                            | ✓                                  | ✓ (`hello` only) | ✓                    |
     | `get_server_status`, `get_server_logs`, `get_current_op`             | ✓                                  | —                | ✓                    |
     | `get_replset_status`, `get_replset_config`                           | RS members only                    | —                | —                    |
     | `get_db_stats`, `get_coll_stats`, `get_index_stats`, `explain_query` | via deployment route               | —                | via deployment route |
     | `list_databases`, `list_collections`                                 | via deployment route               | —                | via deployment route |
     | `get_sharding_overview`, `get_collection_chunk_distribution`         | —                                  | —                | ✓                    |

     Shard and config-server members behave like replica-set members for the node-scoped tools. Arbiters hold no user data, so nothing but the public `hello` can run against them (everything else returns `13 Unauthorized`). Deployment-scoped tools never connect directly to a shard or config-server member. On 8.0 and 9.0 MongoDB refuses that with `13 Unauthorized` (_connecting to a sharded cluster improperly by connecting directly to a shard_) unless the account holds the maintenance-only `directShardOperations` role; on 7.0 the member accepts the command and answers only for its own data, so the server enforces the rule itself instead of relying on the error.

### 2.3 Stored URI Contract

- **`direct_uri`** (one node): `mongodb://<fqdn>:<port>/?directConnection=true&authSource=admin`. `directConnection=true` is mandatory: given a single host, the driver still discovers the whole replica set and may serve the command from a different member. The server asserts the parsed option (`ClientOptions.Direct == true`) after `ApplyURI`, because the driver silently ignores unknown or misspelled URI options — a typo such as `directConnecton=true` would otherwise go unnoticed.
- **`uri`** (replica set): member list plus `replicaSet=<rs_name>&authSource=admin`. **`mongos_uri`**: the mongos list plus `authSource=admin`.
- **Never stored in a URI:** credentials, `readPreference`, `maxTimeMS`/`timeoutMS`, pool or timeout limits, and `directConnection` combined with `replicaSet` (the driver does not reject that combination when it parses the URI). The server sets all of these in code (§3, §4.2). A URI whose parsed options carry a username is rejected with `CMDB_DATA_ERROR`.
- TLS settings are shared by all deployments and applied in code from `MONGO_TLS_CA_FILE` (§7.2).

---

## 3. Connection Management & Caching

- **CMDB TTL Cache:** Cache resolved server records in memory for **5 minutes** with a stale-while-revalidate fallback. This prevents alert storms from hammering MariaDB and keeps MongoDB diagnostics functional if MariaDB is briefly unavailable.
- **MongoDB LRU Client Pool:** Maintain an in-memory LRU cache of `MongoClient` instances keyed by `(resolved_uri, env_tier, credential_generation, direct_mode)` with a cap of **50 active clients**. A client is `Disconnect()`ed when it is evicted or when its CMDB record changes.
- **Strict Driver Limits:** all five options are honored by `mongo-driver/v2`:
  - `maxPoolSize=2`, `minPoolSize=0`
  - `maxIdleTimeMS=60000`
  - `connectTimeoutMS=3000`, `serverSelectionTimeoutMS=3000`
- **Read Preference:** applied **per operation**, never stored on the client or in a CMDB URI (§7.1).
  - Node-scoped tools run over direct connections, where read preference is irrelevant: the command always executes on the alerted node, including a secondary.
  - Deployment-scoped tools default to `secondaryPreferred`, or `primary` when `target_primary: true` is passed.
  - `get_index_stats` always uses `primaryPreferred`: usage counters are per node and a secondary only counts its own reads.
  - Executing `explain` on `prod` uses `secondary` (strict) — see §4.2.
- **CMDB Sync (Out of Scope / Deferred):** Automated CMDB synchronization is handled by a separate external process, not by `mongodb-ops-mcp`; the MCP server only reads from the CMDB tables.

---

## 4. Security, RBAC & Production Guardrails

### 4.1 Database Service Accounts

- **MariaDB Account (`mcp_ops`):** Single least-privilege account for CMDB reads and audit logging. Restrict its host to the MCP server's subnet (for example `'mcp_ops'@'10.20.0.%'`) rather than `%`:

  ```sql
  CREATE USER IF NOT EXISTS 'mcp_ops'@'10.20.0.%' IDENTIFIED BY '<from-secret-store>';
  GRANT SELECT ON agent_cmdb.mongodb_deployments  TO 'mcp_ops'@'10.20.0.%';
  GRANT SELECT ON agent_cmdb.mongodb_replica_sets TO 'mcp_ops'@'10.20.0.%';
  GRANT SELECT ON agent_cmdb.mongodb_servers      TO 'mcp_ops'@'10.20.0.%';
  GRANT INSERT ON agent_cmdb.mcp_audit_log        TO 'mcp_ops'@'10.20.0.%';

  ```

  The account holds `INSERT` alone on the audit table, so the audit writer must use a plain `INSERT` (an `INSERT … ON DUPLICATE KEY UPDATE` is rejected because it needs `UPDATE`).

- **MongoDB Ops Reader (`svc_ai_ops_ro`):** Common credentials passed via environment variables, using a shared TLS configuration across all deployments (Vault integration can be introduced later). Create it **twice**: through `mongos` (or on the replica-set primary), and once more directly on the primary of **every shard** — shard members do not hold the cluster's users, so a direct connection to a shard authenticates only against that shard's own `admin` database.

  ```js
  // Run on the replica-set primary, through mongos, and on the primary of each shard.
  use admin
  db.createUser({
    user: "svc_ai_ops_ro",
    pwd: passwordPrompt(),
    roles: ["clusterMonitor", { role: "read", db: "orders" }] // "read" is needed only for explain_query, on the databases it may explain
  })

  ```

  - Base role: `clusterMonitor` on `admin`. Verified on 7.0–9.0 to cover `serverStatus`, `replSetGetStatus`, `replSetGetConfig`, `getLog`, `$currentOp`, `dbStats`, `$collStats`, `$indexStats`, `balancerStatus`, `listShards`, `buildInfo`, `getCmdLineOpts`, `listDatabases`, and reads of the sharding `config` collections through mongos.
  - `explain` permission: `clusterMonitor` does **not** permit `explain` on user collections (`13 Unauthorized` on 7.0–9.0), so `explain_query` works only on the databases where the account holds `find`; anywhere else it fails with `AUTH_FORBIDDEN`. That grant is made per deployment and is the only database-level boundary: `mongodb-ops-mcp` keeps no allowlist of its own, since one database name can carry different data in every deployment. Grant a custom role with `find` on approved non-PII databases, or restrict `explain_query` to secondaries/staging based on data governance policy — `executionStats` exposes `nReturned`, a count oracle even though no documents are returned. A role with only `dbStats`, `collStats` and `indexStats` (no `find`) is sufficient for the three statistics tools.
  - `list_collections` permission: `clusterMonitor` does **not** grant `listCollections` on user databases (`config` and `local` only), so the plain command is refused with `13 Unauthorized`. The tool sends `nameOnly: true` with `authorizedCollections: true`, and MongoDB answers with what the account holds privileges on: `clusterMonitor` holds `collStats`, `dbStats` and `indexStats` on every collection, so it lists every user collection of every database. An account with a privilege on only some collections sees only those, which is an empty list when none of its privileges covers an existing collection, and an account with nothing on the database still fails with `AUTH_FORBIDDEN`. Verified on 7.0–9.0.
  - Known exposure: `clusterMonitor` can also read `system.profile` (slow-query text with literal values) and `getParameter`. The MCP server issues neither.
  - Zero writes: No write, `killOp`, `compact`, `reIndex`, or user-management privileges.

### 4.2 Hard Guardrails (Enforced in Code)

All guardrail defaults below are enforced in code (never overridable by the LLM) and are overridable at startup via environment variables (§7.2). Tool parameters may only move a limit _below_ its ceiling.

- **Mandatory per-operation deadline:** every MongoDB command runs under its own `context.WithTimeout` of `maxTimeMS + OP_OVERHEAD_MS` (default `3000 + 2000` ms; `MAX_TIME_MS_CEILING` `10000`). That single deadline is the authoritative limit: it covers connect, authentication, server selection and execution, and the Go driver derives the wire command's `maxTimeMS` from it. `maxTimeMS` itself is parsed by every command in the catalog. Rules that go with it:
  - Do **not** add `maxTimeMS` to the command document: the driver already appends it, and the server rejects the duplicate (`9 FailedToParse` on 7.0, `40413 IDLDuplicateField` on 8.0+).
  - Build commands as ordered `bson.D` with the command name first; `bson.M` is not valid for `RunCommand`, and a document starting with `maxTimeMS` fails with `59 CommandNotFound: no such command: 'maxTimeMS'`.
  - `maxTimeMS` is cooperative: a query can overrun it by up to one interrupt-check interval, and it does not reliably interrupt server-side JavaScript (a JS-bound aggregate ignored a 200 ms limit and ran to completion on 7.0 and 8.0; 9.0 stopped it after about a second). That is why JS is blocked (below) and why the client deadline carries headroom.
  - The client-side deadline is honored promptly: a 100 ms deadline on a slow `find` returned after 100 ms.

- **`explain` Verbosity Gate:**
  - `queryPlanner` (default): Safe; does not execute the query.
  - `executionStats` / `allPlansExecution`: Executes the query on the server. On `prod`, enforce `max_time_ms <= 2000` (default via `EXPLAIN_PROD_MAX_TIME_MS`) and block execution on a primary unless `confirm_prod_execution: true` is passed by the orchestrator. Executing modes therefore run with read preference `secondary`; a `standalone` deployment has no secondary and always needs the confirmation. The MCP server cannot tell who set the flag, so gateways must not forward it unless the orchestrator did.
  - The time limit must govern the `explain` command itself (the driver's deadline does this); a limit placed on the inner `find`/`aggregate` is ignored on 7.0 and 8.0.
  - **A timed-out `explain` is not necessarily an error.** Treat a call as `COMMAND_TIMEOUT` when the command fails with `50 MaxTimeMSExpired` **or** when it returns `ok: 1` with `executionStats.executionSuccess == false` (direct) or any `executionStats.executionStages.shards[].executionSuccess == false` (through mongos). Such a document reports `nReturned: 0` and must never be presented as a successful plan.

- **Input Validation (no MongoDB call is made on failure):**
  - `db_name` matches `^[A-Za-z0-9_-]{1,63}$`, `collection_name` matches `^[^$\x00 ]{1,235}$` (split `namespace` at the **first** dot: collection names may contain dots), and `system.` collections are rejected.
  - The caller never supplies a command document: `operation_type` is `find` or `aggregate` and the server builds the command from typed inputs.
  - Aggregate pipelines are checked against a stage **allowlist** (recursively, including `$lookup`, `$unionWith` and `$facet` sub-pipelines): `$match`, `$project`, `$addFields`, `$set`, `$unset`, `$replaceRoot`, `$replaceWith`, `$group`, `$sort`, `$limit`, `$skip`, `$unwind`, `$lookup`, `$graphLookup`, `$count`, `$sortByCount`, `$facet`, `$bucket`, `$bucketAuto`, `$sample`, `$unionWith`, `$geoNear`, `$densify`, `$fill`, `$setWindowFields`. Anything else, including `$out`, `$merge`, `$currentOp`, `$indexStats`, `$collStats` and the `$list*`/`$queryStats`/`$changeStream` stages, is `GUARDRAIL_BLOCKED`.
  - `$where`, `$function` and `$accumulator` are rejected in **every** expression position (including `$expr` in `find` filters): server-side JavaScript is enabled by default and is not reliably bounded by `maxTimeMS`.
  - `max_time_ms` must be `>= 1`: the server accepts `maxTimeMS: 0` and treats it as _no limit_.

- **Payload Truncation:** Cap all tool responses at **32 KB** (`32768` bytes default via `MAX_PAYLOAD_BYTES`). When the serialized envelope exceeds the cap: drop optional detail blocks in tool-defined order (`raw_explain`, then `chunk_ranges`), then halve array payloads from the end until it fits, and as a last resort replace `data` with `{"elided": true}`. `meta`, `error` and `warnings` are never truncated. Set `meta.truncated = true`, list what was dropped in `meta.omitted`, and append a warning.

- **Per-Tool Max Limits (ENV-Overridable Defaults):**

  | Limit                                                | Default        | Environment variable                         |
  | ---------------------------------------------------- | -------------- | -------------------------------------------- |
  | `get_server_logs` `tail_lines` max                   | `200`          | `MAX_LOG_TAIL_LINES`                         |
  | `get_server_logs` `attr` chars per line              | `300`          | `MAX_LOG_ATTR_CHARS`                         |
  | `get_collection_chunk_distribution` `max_ranges` max | `200`          | `MAX_CHUNK_RANGES`                           |
  | `get_current_op` `limit` max                         | `100`          | `MAX_CURRENT_OP_LIMIT`                       |
  | `explain_query` `max_time_ms` max                    | `5000`         | `EXPLAIN_MAX_TIME_MS`                        |
  | `explain_query` `max_time_ms` max on `prod`          | `2000`         | `EXPLAIN_PROD_MAX_TIME_MS`                   |
  | `explain_query` `raw_explain` bytes                  | `8192`         | `MAX_RAW_EXPLAIN_BYTES`                      |
  | `explain_query` pipeline stages / bytes              | `50` / `16384` | `MAX_PIPELINE_STAGES` / `MAX_PIPELINE_BYTES` |

- **Concurrency:** at most `MAX_INFLIGHT_GLOBAL` (default `8`) MongoDB commands in flight per MCP server process and `MAX_INFLIGHT_PER_DEPLOYMENT` (default `2`) per deployment. Above that a call fails immediately with `SERVER_BUSY` instead of queueing behind a sick node.

---

## 5. MCP Tool Catalog

Every tool accepts `server_name` (string, required; accepts `host` or `host:port`) and `alert_id` (string, optional, for audit correlation). Deployment-scoped tools also accept `target_primary` (boolean, default `false`). Input schemas set `additionalProperties: false`; unknown or mistyped fields are rejected before the handler runs. Node-scoped tools issue `hello` first, which supplies `meta.resolved_role`.

### 5.1 Server & Topology Diagnostics

| Tool                      | Underlying Command    | Key Inputs                                                                                                                                                                                    | Returns                                                                                                                                           |
| ------------------------- | --------------------- | --------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------- |
| `resolve_server_topology` | CMDB lookup + `hello` | `server_name`                                                                                                                                                                                 | Deployment mode, `env_tier`, live role (`PRIMARY`, `SECONDARY`, `ARBITER`, `MONGOS`, `STANDALONE`), peer hosts, and the tools the node can serve. |
| `get_server_status`       | `serverStatus`        | `server_name`, `sections` (default: `["connections", "opcounters", "queues", "memory", "cache", "latency", "asserts", "flow_control", "replication"]`)                                        | Selected `serverStatus` metric groups, `uptime`, `version`, and the requested sections the node does not report.                                  |
| `get_server_logs`         | `getLog`              | `server_name`, `log_name` (`global` \| `startupWarnings`; default `global`), `tail_lines` (default `50`, max `200`), `min_severity` (`F` \| `E` \| `W` \| `I`; default `W`), `filter_pattern` | Filtered recent in-memory log lines.                                                                                                              |

- **Live role** comes from `hello`: `msg == "isdbgrid"` → `MONGOS`; `arbiterOnly` → `ARBITER`; `isWritablePrimary` → `PRIMARY`; `secondary` → `SECONDARY`; no `setName` → `STANDALONE`; anything else → `OTHER`. Peers are `hosts`, `passives`, `arbiters` and `primary`. `hello` is authenticated like any other command, so wrong or rotated credentials surface here as `AUTH_FAILED`.
- **Metric groups.** `sections` accepts a group name or a dotted path into `serverStatus`. The full document is 84–267 KB, and the `wiredTiger.cache` (17 KB) and `queues` (23 KB) sub-documents are far too large to return whole, so groups select individual fields:

  | Group          | `serverStatus` paths                                                                                                                                                                                                                |
  | -------------- | ----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
  | `connections`  | `connections`                                                                                                                                                                                                                       |
  | `opcounters`   | `opcounters`                                                                                                                                                                                                                        |
  | `queues`       | `globalLock.currentQueue`, `globalLock.activeClients`, `queues.execution.read.available`, `queues.execution.write.available` (8.0+; falls back to `wiredTiger.concurrentTransactions.read.available` and `.write.available` on 7.0) |
  | `memory`       | `mem`, `extra_info.page_faults`, `extra_info.maximum_resident_set_kb`                                                                                                                                                               |
  | `cache`        | `wiredTiger.cache`: `bytes currently in the cache`, `maximum bytes configured`, `tracked dirty bytes in the cache`, `pages read into cache`, `pages written from cache`, `modified pages evicted`, `unmodified pages evicted`       |
  | `latency`      | `opLatencies`                                                                                                                                                                                                                       |
  | `asserts`      | `asserts`                                                                                                                                                                                                                           |
  | `flow_control` | `flowControl.enabled`, `flowControl.isLagged`, `flowControl.isLaggedCount`                                                                                                                                                          |
  | `replication`  | `opcountersRepl`, `metrics.repl.buffer`, `metrics.repl.apply.batches`                                                                                                                                                               |

  `locks` is not offered by default (6 KB of per-namespace lock counters on 9.0). A `mongos` reports none of `wiredTiger`, `metrics.repl` or `storageEngine`; missing sections are returned as warnings, not errors.

- **Logs.** The `global` buffer holds up to 1024 JSON lines (roughly 175–570 KB, with individual lines as long as 11 KB) and 90–98% of them are severity `I`, which is why the default is `min_severity: W`. `startupWarnings` exists only when startup produced warnings; otherwise `getLog` answers `96 OperationFailed: No log named 'startupWarnings'`, returned as an empty result with a warning. A `mongos` exposes only the `global` log. Each line is emitted as `t`, `s`, `c`, `id`, `ctx`, `msg` and `attr`, with `attr` cut to `MAX_LOG_ATTR_CHARS`. Slow-query entries (`id` `51803`) drop `attr.command` and `attr.originatingCommand` because they contain the query text with literal values; timing fields such as `ns`, `planSummary`, `durationMillis`, `reslen` and `numYields` are kept. `filter_pattern` is a Go `regexp` (RE2: linear time, no catastrophic backtracking) of at most 512 characters, matched case-insensitively against `msg` and `c`; filters are applied before the tail is taken.

### 5.2 Replication Diagnostics

| Tool                 | Underlying Command | Key Inputs    | Returns                                                                                                                                                                  |
| -------------------- | ------------------ | ------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------ |
| `get_replset_status` | `replSetGetStatus` | `server_name` | RS name, term, primary host, and member array with `stateStr`, `health`, `uptime`, `optimeDate`, pre-calculated `lag_seconds`, `syncSourceHost`, `lastHeartbeatMessage`. |
| `get_replset_config` | `replSetGetConfig` | `server_name` | `version`, `term`, RS `settings` (chaining, timeouts, default write concern), and per-member `priority`, `votes`, `hidden`, `secondaryDelaySecs`, `tags`.                |

- `lag_seconds` is the primary's `optimeDate` minus the member's `optimeDate`, and is `null` for the primary itself, arbiters, and members with `health != 1`. The responding node's view of the primary is up to one heartbeat interval old (`heartbeatIntervalMillis`), so lag is accurate to about that interval. Delayed members lag by design: compare `lag_seconds` with `secondaryDelaySecs` from `get_replset_config`.
- `replSetGetStatus` from a secondary is that secondary's own view and is the right input when the alert is about the secondary.

### 5.3 Sharding Diagnostics

| Tool                                | Underlying Command                                                                                          | Key Inputs                                                                                                                                                                        | Returns                                                                                                                                         |
| ----------------------------------- | ----------------------------------------------------------------------------------------------------------- | --------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ----------------------------------------------------------------------------------------------------------------------------------------------- |
| `get_sharding_overview`             | `config.shards`, `config.databases`, `config.collections`, `config.mongos`, `balancerStatus` (via `mongos`) | `server_name`, `target_primary`                                                                                                                                                   | Shard list & tags, balancer state/rounds, `mongos` list with versions and last-ping age, database primary shards and sharded-collection counts. |
| `get_collection_chunk_distribution` | `config.collections`, `config.chunks`, `config.tags` (via `mongos`)                                         | `server_name`, `namespace` (`db.coll`), `target_primary`, `include_chunk_ranges` (default `false`), `only_jumbo_chunks` (default `false`), `max_ranges` (default `50`, max `200`) | Shard key & UUID, per-shard chunk & jumbo counts/percentages, zone tag ranges, and optional capped chunk `min`/`max` ranges.                    |

- **`get_sharding_overview`:** balancer state comes from `balancerStatus` (`mode`, `inBalancerRound`, `numBalancerRounds`); `config.settings` and `config.locks` are empty on 7.0+. `config.databases.partitioned` is not maintained on 7.0 and absent on 8.0+, so sharded-collection counts are derived from `config.collections`. `config.mongos.ping` is a date; report it as `last_ping_seconds`.
- **`get_collection_chunk_distribution`:** on 7.0+ `config.chunks` carries `uuid` and no `ns`, so look up `config.collections` by `_id` first and then `config.chunks` by `uuid` (indexes `uuid_1_min_1`, `uuid_1_shard_1_min_1`). Zone ranges in `config.tags` are keyed by `ns`. A namespace that is not sharded returns `data.sharded = false` with a warning.

### 5.4 Database & Collection Listings, Statistics

| Tool               | Underlying Command | Key Inputs                                                                      | Returns                                                                                                                                                                       |
| ------------------ | ------------------ | ------------------------------------------------------------------------------- | ----------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `list_databases`   | `listDatabases`    | `server_name`, `name_pattern`, `target_primary`                                 | `databases[]` of `{ name, sizeOnDisk, empty }` sorted by name, `shards` on each through mongos, plus `totalSize`.                                                             |
| `list_collections` | `listCollections`  | `server_name`, `db_name`, `name_pattern`, `include_system`, `target_primary`    | `db`, `exists`, `collections[]` of `{ name, type }` sorted by name, `system_collections`.                                                                                     |
| `get_db_stats`     | `dbStats`          | `server_name`, `db_name`, `scale` (default `1048576` for MB)                    | `collections`, `views`, `objects`, `avgObjSize`, `dataSize`, `storageSize`, `indexes`, `indexSize`, `fsUsedSize`, `fsTotalSize`, plus `per_shard` when routed through mongos. |
| `get_coll_stats`   | `$collStats`       | `server_name`, `db_name`, `collection_name`, `scale` (default `1048576` for MB) | `count`, `size`, `avgObjSize`, `storageSize`, `totalIndexSize`, per-index `indexSizes`, `nindexes`, `capped`, and per-shard breakdown if sharded.                             |
| `get_index_stats`  | `$indexStats`      | `server_name`, `db_name`, `collection_name`                                     | Array of `{ name, key, ops_count, since, shard, host }` sorted by `ops_count` ascending (unused indexes first).                                                               |

- `scale` must be between `1` and `2^50`; `avgObjSize` is **never** scaled and always stays in bytes.
- Through mongos, `$collStats` returns one document per shard (`shard`, `host`, `storageStats`), not one document with a `shards` map: the tool merges them into `total` and `shards`. `dbStats` through mongos is merged at the top level with a `raw` document per shard.
- `ops_count` resets when `mongod` restarts (`since` is the reset point), which is why each entry carries `since` and `host`.
- `dbStats`, `collStats`, `$collStats` without `storageStats`, `$indexStats` and `explain` all answer `ok` with zeros or nothing for a database or collection that does not exist. Tools that take a namespace therefore establish existence first with `$collStats` + `storageStats` (`26 NamespaceNotFound`, direct and through mongos), and the statistics tools report a missing namespace as `data.exists = false` with a warning, never as "0 documents".
- Both listings sort by name before the payload cap is applied (§4.2), so a truncation keeps the first names and reports `kept N of M entries` in `meta.omitted`. Neither takes a `limit`. `name_pattern` is a Go regular expression (RE2) of at most 512 characters, compiled before any MongoDB call and matched case-sensitively against the names, in the MCP server, after the listing came back.
- `listDatabases` names only the databases that hold data, and its sizes are in bytes. Through mongos it leaves out `local` and adds each database's size per shard under `shards`. `totalSize` sums every database the server listed, so it is left out when `name_pattern` kept only some.
- `list_collections` establishes existence with the same `listDatabases` check as `get_db_stats`, so a database that holds no data returns `data.exists = false` with a warning. It asks for `nameOnly`, so an entry is a name and a `type` (`collection`, `view` or `timeseries`); collection options are not returned. `system.*` collections are left out unless `include_system` is `true`, and `system_collections` counts the ones MongoDB returned. Which those are depends on the account: `authorizedCollections` shows an account only the collections it holds a privilege on, and a grant on a whole database does not reach its `system.*` collections. With the service account, 8.0 alone shows the `system.buckets.*` backing collection of a time-series collection; 7.0 and 9.0 show none, so there `include_system` has nothing to add and `system_collections` is 0. `system.views` is shown to neither the service account nor an account with `read` on the database, on any of the three. Its privilege is described in §4.1.

### 5.5 Query Performance & Active Operations

| Tool             | Underlying Command      | Key Inputs                                                                                                                                                                                                                                                                                                                                                                                      | Returns                                                                                                                                                                                                     |
| ---------------- | ----------------------- | ----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `get_current_op` | `$currentOp` on `admin` | `server_name`, `min_secs_running` (default `5`), `active_only` (default `true`), `waiting_for_lock` (optional), `limit` (default `25`, max `100`), `mongos_local_only` (default `false`)                                                                                                                                                                                                        | Longest-running ops first: `opid`, `secs_running`, `op`, `ns`, `command_summary`, `waitingForLock`, `planSummary`, `client`, `appName`.                                                                     |
| `explain_query`  | `explain`               | `server_name`, `db_name`, `collection_name`, `operation_type` (`find` \| `aggregate`), `filter` with optional `sort`, `projection`, `limit`, `skip`, `hint` (for `find`), `pipeline` (for `aggregate`), `verbosity` (`queryPlanner` \| `executionStats` \| `allPlansExecution`; default `queryPlanner`), `max_time_ms` (default `2000`, max `5000`), `confirm_prod_execution` (default `false`) | `winning_plan` stage tree, `rejected_plans_count`, `execution_stats` (`nReturned`, `executionTimeMillis`, `totalKeysExamined`, `totalDocsExamined`, `docs_to_returned_ratio`), and truncated `raw_explain`. |

- **`get_current_op`** runs `{$currentOp: {allUsers: true, idleConnections: false, idleCursors: false, idleSessions: false}}` on `admin`; `$currentOp` must be the first stage, `allUsers` defaults to `false`, and `idleSessions` defaults to `true`, so all three must be set explicitly. Filters (`secs_running`, `active`, `waitingForLock`) are applied with `$match` before `$sort` and `$limit`. Only the listed fields are projected: a full `$currentOp` document is about 1.7 KB and includes every user's `command`. `command_summary` is the command name and namespace only. Against a `mongos`, the default reports the **shards'** operations (`shard`, `opid` prefixed with the shard name); `mongos_local_only: true` sets `localOps: true` for the mongos' own operations.
- **`explain_query`** output varies by operation, route and query engine, so the server normalizes it into `winning_plan` (a flat stage list per shard) and `execution_stats` before returning it:

  | Operation   | Route                                                               | Plan tree                                                         | Execution statistics                                                  |
  | ----------- | ------------------------------------------------------------------- | ----------------------------------------------------------------- | --------------------------------------------------------------------- |
  | `find`      | direct                                                              | `queryPlanner.winningPlan`                                        | `executionStats`                                                      |
  | `find`      | via mongos                                                          | `queryPlanner.winningPlan.shards[].winningPlan`                   | `executionStats.executionStages.shards[]`                             |
  | `aggregate` | direct, slot-based engine (`explainVersion` `"2"`; typical on 8.0+) | `queryPlanner.winningPlan.queryPlan`                              | `executionStats`                                                      |
  | `aggregate` | direct, classic engine (`explainVersion` `"1"`; typical on 7.0)     | `stages[0].$cursor.queryPlanner.winningPlan`                      | `stages[0].$cursor.executionStats`                                    |
  | `aggregate` | via mongos                                                          | `shards.<shard>.queryPlanner.winningPlan` or `stages[0].$cursor…` | `shards.<shard>.executionStats` or `stages[0].$cursor.executionStats` |
  - The tree walker follows `inputStage`, `inputStages[]`, `thenStage`/`elseStage` and the `queryPlan` wrapper, and drops the slot-based engine's `slotBasedPlan`.
  - `nReturned` means the final result size on the slot-based engine, but the number of documents the cursor fed **into** the pipeline on the classic engine (15960 versus 7 for the same pipeline). The response carries `explain_version` so the agent can tell them apart.
  - `raw_explain` omits `serverInfo`, `serverParameters`, `slotBasedPlan` and the echo of `command`, and is capped at `MAX_RAW_EXPLAIN_BYTES`.

---

## 6. Response Envelope, Error Codes & Audit Trail

### 6.1 Standard JSON Envelope

```json
{
  "status": "ok",
  "meta": {
    "invocation_id": "0192a1b2-c3d4-7e5f-8a9b-0c1d2e3f4a5b",
    "tool_name": "get_server_status",
    "server_name": "mongo-prod-shard02-a",
    "fqdn": "mongo-prod-shard02-a.corp.local",
    "port": 27018,
    "node_type": "mongod",
    "deployment_name": "prod-orders-sharded",
    "resolved_role": "SECONDARY",
    "env_tier": "prod",
    "executed_at": "2026-12-12T10:30:00Z",
    "duration_ms": 142,
    "truncated": false
  },
  "data": {},
  "warnings": []
}
```

- `status` is `ok`, `error` or `blocked`. `server_name` echoes the request; `fqdn`, `port` and `node_type` come from the CMDB. `resolved_role` is the live role of the node the command ran against: `MONGOS` when routed through `mongos_uri`, the `hello` role for node-scoped tools, and `null` for deployment-scoped tools on a replica set or standalone.
- On failure `data` is omitted and `error` carries the details:

  ```json
  {
    "status": "error",
    "meta": {
      "invocation_id": "0192a1b2-c3d4-7e5f-8a9b-0c1d2e3f4a5b",
      "tool_name": "explain_query",
      "server_name": "mongo-prod-shard02-a",
      "fqdn": "mongo-prod-shard02-a.corp.local",
      "port": 27018,
      "node_type": "mongod",
      "deployment_name": "prod-orders-sharded",
      "resolved_role": "SECONDARY",
      "env_tier": "prod",
      "executed_at": "2026-12-12T10:30:00Z",
      "duration_ms": 3004,
      "truncated": false
    },
    "error": {
      "code": "COMMAND_TIMEOUT",
      "message": "MaxTimeMSExpired: operation exceeded time limit",
      "retryable": false
    },
    "warnings": []
  }
  ```

- **MCP mapping:** the envelope is the tool's `structuredContent` and its type is the tool's `outputSchema`; `CallToolResult.IsError` is `true` whenever `status` is not `ok`, so clients render failures as errors while the agent still gets the structured `error.code`. The SDK also places a JSON copy in `content` for older clients; the `MAX_PAYLOAD_BYTES` cap applies to the serialized envelope.

### 6.2 Standard Error Codes

| Error Code            | Meaning                                                                                                              | Agent Action                                                             |
| --------------------- | -------------------------------------------------------------------------------------------------------------------- | ------------------------------------------------------------------------ |
| `INVALID_ARGUMENT`    | Input failed schema, limit, namespace or pipeline validation. No MongoDB call was made.                              | Fix the arguments; never retry unchanged.                                |
| `SERVER_NOT_FOUND`    | `server_name` missing or inactive in MariaDB CMDB.                                                                   | Verify hostname/port or fall back to control plane logs.                 |
| `TOOL_NOT_APPLICABLE` | The resolved node type cannot serve the tool (§2.2).                                                                 | Pick a node the capability table allows.                                 |
| `CMDB_UNAVAILABLE`    | MariaDB unreachable and no cached record.                                                                            | Retry after a short delay; fall back to control-plane telemetry.         |
| `CMDB_DATA_ERROR`     | Resolved record is inconsistent or its URI violates §2.3.                                                            | Escalate to the CMDB owner.                                              |
| `CONNECTION_TIMEOUT`  | Target MongoDB unreachable within `3000` ms (refused, DNS failure or no route), or the connection failed or dropped. | Flag node crash, network partition, or severe CPU starvation.            |
| `AUTH_FAILED`         | `18 AuthenticationFailed`: wrong or rotated credentials.                                                             | Stop and escalate; retrying cannot help.                                 |
| `AUTH_FORBIDDEN`      | `13 Unauthorized`: service account lacks privilege (e.g., `explain` where `read` is not granted).                    | Note permission boundary in RCA; use `serverStatus`/`currentOp` instead. |
| `COMMAND_TIMEOUT`     | Operation deadline hit: `50 MaxTimeMSExpired`, context deadline, or `executionSuccess: false`.                       | Report high load/lock contention; do not retry with higher verbosity.    |
| `GUARDRAIL_BLOCKED`   | Blocked by server policy (e.g., `allPlansExecution` on a `prod` primary, stage not in allowlist).                    | Re-run with `queryPlanner` or target a secondary.                        |
| `SERVER_BUSY`         | In-flight limit reached for the process or deployment.                                                               | Back off and retry later.                                                |
| `UNSUPPORTED_VERSION` | Target MongoDB older than 7.0.                                                                                       | Diagnose with control-plane telemetry instead.                           |
| `MONGODB_ERROR`       | Command failed on the server for a reason not listed above.                                                          | Read `error.message`; do not retry blindly.                              |
| `INTERNAL_ERROR`      | Unexpected fault inside `mongodb-ops-mcp`.                                                                           | Report the `invocation_id`.                                              |

Driver errors are mapped as follows (`mongo-driver/v2`):

| Driver result                                                                    | Error code                                    |
| -------------------------------------------------------------------------------- | --------------------------------------------- |
| `topology.ServerSelectionError` (wraps `context.DeadlineExceeded`)               | `CONNECTION_TIMEOUT`                          |
| `mongo.CommandError` labelled `NetworkError` (connection refused or dropped)     | `CONNECTION_TIMEOUT`                          |
| `mongo.CommandError` code `18`                                                   | `AUTH_FAILED`                                 |
| `mongo.CommandError` code `13`                                                   | `AUTH_FORBIDDEN`                              |
| `mongo.CommandError` code `50`, or `errors.Is(err, context.DeadlineExceeded)`    | `COMMAND_TIMEOUT`                             |
| `mongo.CommandError` codes `2`, `9`, `14`, `59`, `73`, `40324`, `40415`, `40602` | `INVALID_ARGUMENT`                            |
| `mongo.CommandError` with no code and message _"not supported through mongos"_   | `TOOL_NOT_APPLICABLE`                         |
| `mongo.CommandError` code `26 NamespaceNotFound`                                 | not an error: `data.exists = false` + warning |
| any other `CommandError`                                                         | `MONGODB_ERROR` (code and message preserved)  |

Connection refused, DNS failure and an unroutable address all surface as the same `ServerSelectionError` after `serverSelectionTimeoutMS`; the cause is only available in the wrapped error text and is passed through as `error.detail` on a best-effort basis.

### 6.3 MariaDB Audit Trail Table

Every tool call — including blocked and invalid ones — is logged asynchronously using the `mcp_ops` account:

```sql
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

```

- **Delivery is best-effort:** a bounded queue (`AUDIT_QUEUE_SIZE`, default `1024`), an insert timeout (`AUDIT_TIMEOUT_MS`, default `2000`), and on overflow the oldest pending record is dropped and a counter is incremented. An audit failure never changes the tool result.
- `params_json` is the tool input exactly as validated. It never contains credentials; `confirm_prod_execution: true` is recorded so that confirmed production executions are attributable.
- The table grows without bound: rows older than `AUDIT_RETENTION_DAYS` (default `90`) are purged by a scheduled job owned by a DBA account. `mcp_ops` cannot select, update or delete audit rows.

---

## 7. Implementation & Rollout Plan

### 7.1 Stack

Implement in **Go** (`mongo-go-driver`, `go-sql-driver/mysql`, and the official Go MCP SDK) for low memory footprint, clean concurrency, and single-binary deployment. Reference versions: `go.mongodb.org/mongo-driver/v2` v2.11.0, `github.com/modelcontextprotocol/go-sdk/mcp` v1.9.1.

- **Tools** are registered with the SDK's typed `mcp.AddTool`, which derives and validates the input schema before the handler runs. Every tool is annotated `readOnlyHint: true`, `destructiveHint: false`, `idempotentHint: true`, `openWorldHint: true`.
- **Driver calls follow two rules that are easy to get wrong:**
  - `Database.RunCommand` does **not** obey the client- or database-level read preference; without `options.RunCmd().SetReadPreference(…)` every command goes to the primary. The aggregations behind the tools (`$currentOp`, `$collStats`, `$indexStats`) therefore go through `Database.RunCommandCursor` with `options.RunCmd().SetReadPreference(…)`, and not through the typed `Collection.Aggregate`: the typed call obeys the collection handle's read preference (`options.Collection().SetReadPreference(…)`), but it sends no wire-level `maxTimeMS`, so the command's time limit would never reach MongoDB. Setting `readPreference` on the client alone would silently send every stats call and every executing `explain` to the primary.
  - `ClientOptions.ApplyURI` defers errors: a malformed URI is only reported by `Validate()` or `Connect()`, and an unknown option name is never an error (§2.3).
- **Streamable HTTP** uses `mcp.NewStreamableHTTPHandler` with stateful sessions. `JSONResponse` is enabled for gateways that do not handle SSE, `MaxRequestBodyBytes` is reduced from the SDK default of 4 MiB to `MCP_MAX_REQUEST_BYTES`, and `PropagateRequestCancellation` ties the handler context to the HTTP request (for clients on protocol 2026-07-28), so that a disconnected client cancels the in-flight MongoDB command. The SDK rejects loopback requests carrying a non-loopback `Host` header (DNS-rebinding protection); a gateway that proxies from the same host with a public `Host` must be allow-listed explicitly in `MCP_ALLOWED_HOSTS`, which replaces the SDK's check with the same rule and the listed exceptions: a non-loopback `Host` that is not listed is still refused with `403`, and ports are ignored on both allow-list entries and request `Host` headers. Authentication is terminated at the gateway; the server binds to a private address and trusts a gateway-asserted identity header only when `TRUST_PROXY=true`. The header is named by `MCP_CALLER_HEADER`; the identity it carries is logged with every tool call and is never audited, because a gateway's assertion is not the CMDB's record.

### 7.2 Configuration (Environment Variables)

| Variable                                                                                                                                                     | Default                                                   | Purpose                                     |
| ------------------------------------------------------------------------------------------------------------------------------------------------------------ | --------------------------------------------------------- | ------------------------------------------- |
| `LISTEN_ADDR`, `MCP_TRANSPORT`, `MCP_JSON_RESPONSE`, `MCP_MAX_REQUEST_BYTES`, `MCP_SESSION_TIMEOUT`, `TRUST_PROXY`                                           | `127.0.0.1:8080`, `http`, `true`, `65536`, `15m`, `false` | MCP endpoint                                |
| `CMDB_DSN`, `CMDB_CACHE_TTL_SECONDS`, `CLIENT_POOL_MAX`                                                                                                      | —, `300`, `50`                                            | MariaDB access and caching                  |
| `MONGO_USERNAME`, `MONGO_PASSWORD` / `MONGO_PASSWORD_FILE`, `MONGO_AUTH_SOURCE`, `MONGO_TLS_CA_FILE`                                                         | —, —, `admin`, — (no TLS)                                 | Shared MongoDB credentials and TLS          |
| `MONGO_PASSWORD_PROD`, `MONGO_PASSWORD_STAGING`, `MONGO_PASSWORD_DEV`                                                                                        | unset (use `MONGO_PASSWORD`)                              | Optional per-`env_tier` credential override |
| `MAX_TIME_MS_CEILING`, `OP_OVERHEAD_MS`, `MAX_PAYLOAD_BYTES`                                                                                                 | `10000`, `2000`, `32768`                                  | Deadline and payload guardrails             |
| `MAX_LOG_TAIL_LINES`, `MAX_LOG_ATTR_CHARS`, `MAX_CHUNK_RANGES`, `MAX_CURRENT_OP_LIMIT`, `MAX_RAW_EXPLAIN_BYTES`, `MAX_PIPELINE_STAGES`, `MAX_PIPELINE_BYTES` | `200`, `300`, `200`, `100`, `8192`, `50`, `16384`         | Per-tool ceilings (§4.2)                    |
| `EXPLAIN_MAX_TIME_MS`, `EXPLAIN_PROD_MAX_TIME_MS`                                                                                                            | `5000`, `2000`                                            | `explain` ceilings                          |
| `MCP_ALLOWED_HOSTS`                                                                                                                                          | unset                                                     | `Host` values a gateway may send (§7.1)     |
| `MCP_CALLER_HEADER`                                                                                                                                          | `X-Forwarded-User`                                        | Gateway header that names the caller (§7.1) |
| `MAX_INFLIGHT_GLOBAL`, `MAX_INFLIGHT_PER_DEPLOYMENT`                                                                                                         | `8`, `2`                                                  | Concurrency guardrails                      |
| `AUDIT_QUEUE_SIZE`, `AUDIT_TIMEOUT_MS`, `AUDIT_RETENTION_DAYS`                                                                                               | `1024`, `2000`, `90`                                      | Audit delivery and retention                |

### 7.3 Observability and Testing

- **Endpoints:** `/healthz` (process alive) and `/readyz` (CMDB reachable, at least one MongoDB client created).
- **Metrics:** tool calls, duration and response bytes by `tool_name`/`error_code`; CMDB cache hits; client pool size; in-flight operations; audit queue depth and dropped records. Structured logs carry `invocation_id`, `tool_name`, `error_code` and `duration_ms`, never tool payloads.
- **Testing:** unit tests with mocked driver and CMDB; integration tests that run the topology used to verify this specification per supported major version — a replica set with an arbiter, plus a sharded cluster with two shards, two mongos and a config-server replica set — and assert the behaviors called out above (routing by read preference, `explain` timeout detection, per-node-type refusals, truncation).

### 7.4 Phases

1. **Phase 1 (Shadow Mode):** Populate the MariaDB CMDB for staging and read-only production secondaries. Replay historical alerts to validate tool outputs, truncation thresholds, and recommendation quality.
2. **Phase 2 (Production Recommendations):** Wire live alerts (Ops Manager / Alertmanager webhooks) to the agent orchestrator. Post structured RCA summaries and recommended DBA actions to Slack/Jira for human approval.
3. **Phase 3 (Multi-Engine Expansion):** Replicate this exact pattern per engine (`mariadb-ops-mcp`, `redis-ops-mcp`, `elastic-ops-mcp`) backed by the same MariaDB CMDB and shared credential/TLS infrastructure.
