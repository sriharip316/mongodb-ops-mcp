# mongodb-ops-mcp

Read-only **Model Context Protocol** server that gives an agent curated
diagnostics for a fleet of MongoDB **7.0, 8.0 and 9.0** deployments. An agent
names a server (`server_name`); the server resolves it through the MariaDB
CMDB, runs bounded read-only commands, and answers with a size-capped JSON
envelope and an audit row.

[SPEC.md](SPEC.md) is the authoritative description: schema, tools, envelope,
error codes and guardrails. This page is the operating manual.

## The tools

| Tool                                                                 | Reads                                                  | Served by                     |
| -------------------------------------------------------------------- | ------------------------------------------------------ | ----------------------------- |
| `resolve_server_topology`                                            | the CMDB record and `hello`                            | every node, arbiters included |
| `get_server_status`, `get_server_logs`, `get_current_op`             | `serverStatus` groups, `getLog`, `$currentOp`          | mongod, config server, mongos |
| `get_replset_status`, `get_replset_config`                           | `replSetGetStatus`, `replSetGetConfig`                 | replica-set members           |
| `get_sharding_overview`, `get_collection_chunk_distribution`         | `balancerStatus` and the sharding `config` collections | mongos                        |
| `get_db_stats`, `get_coll_stats`, `get_index_stats`, `explain_query` | `dbStats`, `$collStats`, `$indexStats`, `explain`      | the deployment's route        |
| `list_databases`, `list_collections`                                 | `listDatabases`, `listCollections`                     | the deployment's route        |

The tools of the first three rows are node-scoped: they ask the exact node
named. The deployment's route, for the last two rows, is the cluster's mongos for
a sharded deployment, the replica set otherwise, and the single node of a
standalone one: a shard or config-server member is never asked for data
directly, on 7.0 as on 8.0 and 9.0.

Every tool is annotated `readOnlyHint`. A tool that the named node cannot
serve is refused with `TOOL_NOT_APPLICABLE` before any connection is made,
and the message says which node would serve it.

## What a tool returns

```json
{
  "status": "ok",
  "meta": {
    "invocation_id": "0192a1b2-c3d4-7e5f-8a9b-0c1d2e3f4a5b",
    "tool_name": "get_replset_status",
    "server_name": "mongo-a",
    "fqdn": "mongo-a.corp.local",
    "port": 27017,
    "node_type": "mongod",
    "deployment_name": "prod-orders",
    "resolved_role": "SECONDARY",
    "env_tier": "prod",
    "executed_at": "2026-12-12T10:30:00Z",
    "duration_ms": 9,
    "truncated": false
  },
  "data": {
    "set": "rs0",
    "primary": "mongo-b.corp.local:27017",
    "members": []
  },
  "warnings": []
}
```

A failure has `status` `error` (or `blocked` for a policy refusal), no
`data`, and an `error` object. The same envelope is the result's
`structuredContent` and its text content.

| Code                  | Meaning                                                        | `retryable` |
| --------------------- | -------------------------------------------------------------- | ----------- |
| `INVALID_ARGUMENT`    | input failed validation; no MongoDB call was made              | no          |
| `SERVER_NOT_FOUND`    | no active row for that host and port                           | no          |
| `TOOL_NOT_APPLICABLE` | the node type cannot serve the tool                            | no          |
| `CMDB_UNAVAILABLE`    | MariaDB unreachable and nothing cached                         | **yes**     |
| `CMDB_DATA_ERROR`     | the record is inconsistent, or its URI breaks the contract     | no          |
| `CONNECTION_TIMEOUT`  | the node did not answer within 3 s, or the connection dropped  | **yes**     |
| `AUTH_FAILED`         | the service account's password is wrong or was rotated         | no          |
| `AUTH_FORBIDDEN`      | the service account lacks the privilege                        | no          |
| `COMMAND_TIMEOUT`     | the operation hit its deadline, or an explain did not finish   | no          |
| `GUARDRAIL_BLOCKED`   | server policy refused the call                                 | no          |
| `SERVER_BUSY`         | the in-flight limit is reached                                 | **yes**     |
| `UNSUPPORTED_VERSION` | the node is older than 7.0                                     | no          |
| `MONGODB_ERROR`       | the command failed for another reason (code in `error.detail`) | no          |
| `INTERNAL_ERROR`      | a fault in this server; quote the `invocation_id`              | no          |

A response is capped at 32 KB (`MAX_PAYLOAD_BYTES`). Over the cap,
`raw_explain` and then `chunk_ranges` are dropped, the longest arrays are
halved from the end, and as a last resort `data` becomes `{"elided": true}`;
`meta`, `error` and `warnings` are never cut. `meta.truncated` and
`meta.omitted` say what happened.

## CMDB

Load `deploy/cmdb` into MariaDB in order: `01-schema.sql`,
`02-audit.sql`, `03-grants.sql`. Edit `03-grants.sql` first: it names the
subnet the server connects from (`10.20.0.%`) and holds a password
placeholder. `mcp_ops` needs exactly the four grants in that file and nothing
more; the audit writer uses a plain `INSERT` because the account does not hold
`UPDATE`.

A server resolves by `name` or `fqdn` together with `port` (default `27017`).
An inactive server, replica set or deployment counts as absent.

The lookup is the query of SPEC.md §2.2 with one line changed: the
specification filters on `r.is_active = TRUE` after a `LEFT JOIN`, which
drops every server that belongs to no replica set, since for a mongos or a
standalone `r.is_active` is `NULL`. This server uses
`COALESCE(r.is_active, TRUE) = TRUE`.

## MongoDB service account

Create `svc_ai_ops_ro` as SPEC.md §4.1 has it, with `clusterMonitor` and,
where `explain_query` is wanted, `read`: on the replica-set primary, through
mongos, and once more on the primary of every shard, because shard members do
not hold the cluster's users. The server issues no write and no
`killOp`, and never asks for `system.profile` or `getParameter`.

`list_collections` needs no grant of its own. `clusterMonitor` does not
have `listCollections` on user databases, so the tool asks MongoDB for what
the account may see (`authorizedCollections`), which is every database for
that role. An account with nothing on a database still gets `AUTH_FORBIDDEN`.

The password comes from `MONGO_PASSWORD` (or `MONGO_PASSWORD_FILE`), with an
optional per-tier override. A file is re-read on every resolution, so a
rotation needs no restart.

Arbiters are the exception: drivers do not authenticate to an arbiter, so the
account is not needed there and a wrong password cannot be detected against
one. Only `resolve_server_topology` is served on an arbiter, from `hello`.

## Configuration

Every setting is an environment variable, read once at startup. A missing or
contradictory setting stops the server with one error that names every
problem and never a secret's value.

| Variable                                                                                                | Default                                                       |
| ------------------------------------------------------------------------------------------------------- | ------------------------------------------------------------- |
| `LISTEN_ADDR`, `MCP_TRANSPORT`, `MCP_JSON_RESPONSE`, `MCP_MAX_REQUEST_BYTES`, `MCP_SESSION_TIMEOUT`     | `127.0.0.1:8080`, `http`, `true`, `65536`, `15m`              |
| `TRUST_PROXY`, `MCP_ALLOWED_HOSTS`, `MCP_CALLER_HEADER`                                                 | `false`, unset, `X-Forwarded-User`                            |
| `CMDB_DSN`, `CMDB_CACHE_TTL_SECONDS`, `CLIENT_POOL_MAX`                                                 | —, `300`, `50`                                                |
| `CMDB_TLS_CA_FILE`, `CMDB_TLS_CERT_FILE`, `CMDB_TLS_KEY_FILE`                                           | — (no TLS unless in `CMDB_DSN`), — (no client cert), —        |
| `MONGO_USERNAME`, `MONGO_PASSWORD` / `MONGO_PASSWORD_FILE`, `MONGO_AUTH_SOURCE`, `MONGO_AUTH_MECHANISM` | —, —, `admin` (`$external` for `MONGODB-X509`), unset (SCRAM) |
| `MONGO_TLS_CA_FILE`, `MONGO_TLS_CERT_KEY_FILE`                                                          | — (no TLS), — (no client cert)                                |
| `MONGO_PASSWORD_PROD`, `MONGO_PASSWORD_STAGING`, `MONGO_PASSWORD_DEV`                                   | unset (use `MONGO_PASSWORD`)                                  |
| `MAX_TIME_MS_CEILING`, `OP_OVERHEAD_MS`, `MAX_PAYLOAD_BYTES`                                            | `10000`, `2000`, `32768`                                      |
| `MAX_LOG_TAIL_LINES`, `MAX_LOG_ATTR_CHARS`, `MAX_CHUNK_RANGES`, `MAX_CURRENT_OP_LIMIT`                  | `200`, `300`, `200`, `100`                                    |
| `MAX_RAW_EXPLAIN_BYTES`, `MAX_PIPELINE_STAGES`, `MAX_PIPELINE_BYTES`                                    | `8192`, `50`, `16384`                                         |
| `EXPLAIN_MAX_TIME_MS`, `EXPLAIN_PROD_MAX_TIME_MS`                                                       | `5000`, `2000`                                                |
| `MAX_INFLIGHT_GLOBAL`, `MAX_INFLIGHT_PER_DEPLOYMENT`                                                    | `8`, `2`                                                      |
| `AUDIT_QUEUE_SIZE`, `AUDIT_TIMEOUT_MS`                                                                  | `1024`, `2000`                                                |

`AUDIT_RETENTION_DAYS` is not read by this server: purging old audit rows is
a job for a DBA account, as `mcp_ops` cannot delete them.

`CMDB_DSN` is checked for its shape at startup; a DSN option MariaDB does not
know surfaces at the first query, as `CMDB_UNAVAILABLE`. Setting any
`CMDB_TLS_*` variable enables verified TLS (`TLS 1.2+`) automatically while
honoring `?tls=` modes in `CMDB_DSN` (`true`, `skip-verify`, `preferred`);
combining `CMDB_TLS_*` files with `tls=false` is refused at startup.
`CMDB_TLS_CERT_FILE` and `CMDB_TLS_KEY_FILE` must be set together.

## Endpoints

| Endpoint       | Answers                                                                                                                                                          |
| -------------- | ---------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `POST /`       | MCP over Streamable HTTP, with stateful sessions                                                                                                                 |
| `GET /healthz` | `200` while the process runs                                                                                                                                     |
| `GET /readyz`  | `200` once the CMDB answered and a MongoDB client exists; else `503` with the reasons                                                                            |
| `GET /metrics` | Prometheus text format: tool calls, duration and response bytes by `tool_name`/`error_code`, CMDB cache outcomes, client pool size, in-flight calls, audit queue |

Structured logs go to stderr as JSON. A tool call is one line with
`invocation_id`, `tool_name`, `status`, `error_code`, `duration_ms`,
`response_bytes` and `deployment_name`, and never a tool argument. Every call
leaves a row in `agent_cmdb.mcp_audit_log`, including the refused ones, with
the input exactly as validated.

## Running

```sh
make build                      # bin/mongodb-ops-mcp
export CMDB_DSN='mcp_ops:<password>@tcp(cmdb.corp.local:3306)/agent_cmdb'
export MONGO_USERNAME=svc_ai_ops_ro MONGO_PASSWORD_FILE=/run/secrets/mongo
./bin/mongodb-ops-mcp           # MCP on http://127.0.0.1:8080, logs on stderr
./bin/mongodb-ops-mcp --version
```

With `MCP_TRANSPORT=stdio` the MCP frames go to stdout and the logs stay on
stderr. The server binds to a private address: put a gateway in front that
terminates authentication.

## Behind a gateway

- `TRUST_PROXY=true` reads the caller's identity from the header named by
  `MCP_CALLER_HEADER` (`X-Forwarded-User` by default) and logs it with each
  tool call. It is a gateway's assertion, so it is not audited and it does
  not change the envelope. Set it only where nothing can reach the server
  except the gateway.
- The SDK refuses a loopback request that carries a non-loopback `Host`
  header (DNS-rebinding protection). A gateway that proxies with its own
  `Host` must be listed in `MCP_ALLOWED_HOSTS`, comma-separated hostnames
  (ports on either an entry or the request `Host` are ignored);
  an unlisted non-loopback `Host` is still refused with `403`.
- `explain_query` needs `confirm_prod_execution` to execute on prod. The
  server cannot tell who set the flag: forward it only when the orchestrator
  did.

## Things to know

- Both listings sort by name, so a response cut at the cap keeps the first
  names and says how many it kept; `name_pattern` narrows a large one.
  `list_collections` leaves `system.*` collections out and counts them under
  `system_collections`: pass `include_system` to see the ones MongoDB showed
  the account, which for the service account is the buckets collection of a
  time-series collection on 8.0 and nothing on 7.0 or 9.0.
- Document key order is kept from the request as it arrives: a sort
  specification, an index key and a hint reach MongoDB in the order the JSON
  carries them. A client that re-orders object keys changes the query.
- `raw_explain` is re-encoded JSON, so its object keys come back sorted; the
  plan and the statistics beside it are the structured reading of the same
  reply.
- `explain_query` reports `explain_version`: 1 is the classic engine, 2 the
  slot-based one. A reply from mongos names no engine of its own, so there
  the field holds the shards', comma-separated when they differ. It decides
  how `execution_stats.nReturned` reads: the result size on the slot-based
  engine, the documents fed into the pipeline on the classic one. In the lab
  a `$group` ran on the slot-based engine on 8.0 and 9.0 and on the classic
  engine on 7.0; every find explained ran on the classic engine.
- After a chunk migration the shard that gave the chunk away keeps its copy
  of the documents for a while (seen on 7.0, 8.0 and 9.0 in the lab).
  `get_coll_stats` and `get_db_stats` through mongos sum what each shard
  stores, so their totals can exceed the collection until that copy is
  deleted; queries and counts through mongos do not see it.
- Read and write tickets are read from `queues.execution` (8.0 and 9.0) or
  `wiredTiger.concurrentTransactions` (7.0), under the key of the path they
  came from. A mongos has neither, and `get_server_status` lists it under
  `missing_sections`.
- Executing explains (`executionStats`, `allPlansExecution`) run on a
  secondary. A deployment without one, a standalone or a single-node shard,
  needs `confirm_prod_execution`.
- A node's live role is read from `hello`: `MONGOS`, then `ARBITER`, then
  `STANDALONE` for a node outside any replica set, then `PRIMARY` or
  `SECONDARY`. This differs from the order SPEC.md §5.1 lists, where
  `PRIMARY` comes first and a standalone, which is its own primary, would
  never be named one.
- Client retries are off: a dead node costs one connect attempt (3 s) and is
  reported as `CONNECTION_TIMEOUT`.

## Lab and integration tests

`scripts/lab/lab.sh` builds, for one MongoDB version, the topology the
specification was verified on, with a MariaDB that holds the CMDB and the
server itself: a replica set with an arbiter, a sharded cluster with two
shards, two mongos and a config-server replica set, and a standalone. The
cluster's balancer is stopped after the lab spreads its data, so that the
tests see a fixed chunk layout. It needs `podman` (rootless works), `openssl`
(to generate ephemeral certificates for the lab's TLS/mTLS MariaDB CMDB and, when
enabled, MongoDB mTLS), and the images `mongo:<version>`, `mariadb:10.11` and
`busybox`.

```sh
make lab-run V=8.0                         # plaintext MongoDB (up, serve, test)
make lab-run V=8.0 TLS=1                   # MongoDB mTLS + SCRAM
make lab-run V=8.0 TLS=1 MONGO_AUTH=x509   # MongoDB mTLS + MONGODB-X509
make lab-status V=8.0
make lab-down V=8.0                        # before switching version or TLS mode
```

With `TLS=1` (or `LAB_TLS=1` / `--tls`), every MongoDB node runs with
`--tlsMode requireTLS` and validates client certificates against the ephemeral
lab CA. By default it authenticates with SCRAM (`MONGO_TLS_CA_FILE` and
`MONGO_TLS_CERT_KEY_FILE`); adding `MONGO_AUTH=x509` (or `LAB_MONGO_AUTH=x509`
/ `--x509`) switches the server instances to `MONGODB-X509` against `$external`
users, using an unregistered CA-signed client certificate for `mcp-badauth`.

The integration suite (`internal/integration`) runs only against a served
lab; elsewhere every test in it is skipped. It covers the catalog, the
capability table on real nodes, routing, explain on both routes with the
reported engine checked against the server's own reply, the time limits, the
concurrency limit, truncation, the failure codes, audit rows and the caller
identity. One version at a time: each lab is 11 MongoDB containers,
a MariaDB and three instances of the server (right password, wrong password,
and a 4 KB payload cap), listening on `127.0.0.1` only. The lab's passwords
are in the script and are for the lab alone.

## Make targets

`make help` lists them: `build`, `test`, `race`, `cover`, `vet`, `lint`
(golangci-lint, staticcheck, govulncheck), `fmt`, `tidy`, `lab-up`,
`lab-serve`, `lab-test`, `lab-run`, `lab-down`, `lab-status`, `clean`.
