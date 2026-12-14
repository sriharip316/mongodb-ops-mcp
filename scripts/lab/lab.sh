#!/usr/bin/env bash
# Lab for the integration tests of mongodb-ops-mcp (SPEC.md §7.3).
#
# For one MongoDB version it starts the topology the specification was
# verified on, a MariaDB that holds the CMDB, and the server itself as a
# container on the same network:
#
#   lab-<V>-rs-a / rs-b / rs-arb   replica set rs0: two data members and an arbiter
#   lab-<V>-cfg                    config-server replica set "cfg"
#   lab-<V>-sh1 / sh1-b / sh2 / sh2-b   shards sh1 and sh2, each a two-member set
#   lab-<V>-s-a / s-b              two mongos
#   lab-<V>-solo                   a standalone mongod
#   lab-<V>-cmdb                   MariaDB, loaded from deploy/cmdb
#   lab-<V>-mcp / mcp-badauth      the server, once with the right password and
#                                  once with a wrong one
#   lab-<V>-mcp-smallcap           the server with MAX_PAYLOAD_BYTES=4096, so
#                                  that truncation is exercised
#
# Usage: scripts/lab/lab.sh <command> <version>      version: 7.0 | 8.0 | 9.0
#   up       start the containers, initiate the sets, load data and the CMDB
#   serve    build the server and start its three instances
#   test     run the integration tests against the served lab
#   run      up, serve, test
#   status   list the containers
#   logs     show the server's log
#   down     remove the lab (bounded: a container that will not go is reported)
#
# The MongoDB nodes are reachable from the host too, for mongosh, through
# 127.0.0.1:3<V>00+17 upward in the order above; the CMDB is on +40 and the
# three server instances on +41 to +43. Everything listens on 127.0.0.1
# only.
# The passwords below are for this lab and nothing else.
set -euo pipefail

# Color & TTY detection (respects NO_COLOR and FORCE_COLOR).
IS_TTY_OUT=0
IS_TTY_ERR=0
[ -t 1 ] && [ "${TERM:-}" != "dumb" ] && IS_TTY_OUT=1
[ -t 2 ] && [ "${TERM:-}" != "dumb" ] && IS_TTY_ERR=1

USE_COLOR_OUT=0
USE_COLOR_ERR=0
if [ -z "${NO_COLOR:-}" ]; then
  if [ -n "${FORCE_COLOR:-}" ] && [ "${FORCE_COLOR:-0}" != "0" ]; then
    USE_COLOR_OUT=1
    USE_COLOR_ERR=1
  else
    USE_COLOR_OUT=$IS_TTY_OUT
    USE_COLOR_ERR=$IS_TTY_ERR
  fi
fi

if [ "$USE_COLOR_OUT" -eq 1 ]; then
  C_RESET=$'\033[0m'; C_BOLD=$'\033[1m'; C_DIM=$'\033[2m'
  C_RED=$'\033[31m'; C_GREEN=$'\033[32m'; C_YELLOW=$'\033[33m'
  C_CYAN=$'\033[36m'
else
  C_RESET=''; C_BOLD=''; C_DIM=''
  C_RED=''; C_GREEN=''; C_YELLOW=''
  C_CYAN=''
fi

if [ "$USE_COLOR_ERR" -eq 1 ]; then
  E_RESET=$'\033[0m'; E_BOLD=$'\033[1m'
  E_RED=$'\033[31m'
else
  E_RESET=''; E_BOLD=''
  E_RED=''
fi

LAB_VERBOSE=${LAB_VERBOSE:-0}

section() {
  printf '\n%s%s▸ %s%s\n' "$C_BOLD" "$C_CYAN" "$1" "$C_RESET"
}

step_start() {
  if [ "$IS_TTY_OUT" -eq 1 ]; then
    printf '  %s•%s %s...' "$C_DIM" "$C_RESET" "$1"
  fi
}

step_ok() {
  local msg="$1" detail="${2:-}"
  [ "$IS_TTY_OUT" -eq 1 ] && printf '\r\033[K'
  if [ -n "$detail" ]; then
    printf '  %s✓%s %s %s(%s)%s\n' "$C_GREEN" "$C_RESET" "$msg" "$C_DIM" "$detail" "$C_RESET"
  else
    printf '  %s✓%s %s\n' "$C_GREEN" "$C_RESET" "$msg"
  fi
}

step_skip() {
  local msg="$1" detail="${2:-}"
  [ "$IS_TTY_OUT" -eq 1 ] && printf '\r\033[K'
  if [ -n "$detail" ]; then
    printf '  %s–%s %s%s%s %s(%s)%s\n' "$C_DIM" "$C_RESET" "$C_DIM" "$msg" "$C_RESET" "$C_DIM" "$detail" "$C_RESET"
  else
    printf '  %s–%s %s%s%s\n' "$C_DIM" "$C_RESET" "$C_DIM" "$msg" "$C_RESET"
  fi
}

step_fail() {
  [ "$IS_TTY_OUT" -eq 1 ] && printf '\r\033[K'
  printf '  %s%s✗%s %s%s%s\n' "$E_RED" "$E_BOLD" "$E_RESET" "$E_RED" "$1" "$E_RESET" >&2
}

die() {
  [ "$IS_TTY_OUT" -eq 1 ] && printf '\r\033[K'
  printf '%s%s✗%s %s%s%s\n' "$E_RED" "$E_BOLD" "$E_RESET" "$E_RED" "$1" "$E_RESET" >&2
  exit "${2:-1}"
}

print_captured() {
  local label="$1" out="$2" line
  [ -z "$out" ] && return 0
  printf '    %s[%s output]%s\n' "$C_DIM" "$label" "$C_RESET"
  while IFS= read -r line; do
    printf '    %s│%s %s%s%s\n' "$C_DIM" "$C_RESET" "$C_DIM" "$line" "$C_RESET"
  done <<<"$out"
}

usage() {
  cat >&2 <<EOF
${E_BOLD}Usage:${E_RESET} scripts/lab/lab.sh <command> <version> [--tls] [--x509]

${E_BOLD}Commands:${E_RESET}
  up       start the containers, initiate the sets, load data and the CMDB
  serve    build the server and start its three instances
  test     run the integration tests against the served lab
  run      up, serve, test
  status   list the containers and endpoints
  logs     show the primary server's log
  down     remove the lab

${E_BOLD}Versions:${E_RESET} 7.0 | 8.0 | 9.0
${E_BOLD}Options:${E_RESET}  --tls (enable MongoDB mTLS) · --x509 (implies --tls, use MONGODB-X509)
${E_BOLD}Env:${E_RESET}      LAB_TLS=0|1 · LAB_MONGO_AUTH=scram|x509
          LAB_VERBOSE=1 (show mongosh output) · NO_COLOR=1 · FORCE_COLOR=1
EOF
  exit 2
}

LAB_TLS_EXPLICIT=0
LAB_MONGO_AUTH_EXPLICIT=0
if [ "${LAB_TLS+set}" = "set" ]; then
  LAB_TLS_EXPLICIT=1
fi
if [ "${LAB_MONGO_AUTH+set}" = "set" ]; then
  LAB_MONGO_AUTH_EXPLICIT=1
fi
LAB_TLS=${LAB_TLS:-0}
LAB_MONGO_AUTH=${LAB_MONGO_AUTH:-scram}

POSITIONAL=()
while [ "$#" -gt 0 ]; do
  case "$1" in
    --tls)
      LAB_TLS=1
      LAB_TLS_EXPLICIT=1
      shift
      ;;
    --x509)
      LAB_TLS=1
      LAB_TLS_EXPLICIT=1
      LAB_MONGO_AUTH=x509
      LAB_MONGO_AUTH_EXPLICIT=1
      shift
      ;;
    --auth=*)
      LAB_MONGO_AUTH="${1#--auth=}"
      LAB_MONGO_AUTH_EXPLICIT=1
      shift
      ;;
    --auth)
      [ "$#" -ge 2 ] || usage
      LAB_MONGO_AUTH="$2"
      LAB_MONGO_AUTH_EXPLICIT=1
      shift 2
      ;;
    -h | --help)
      usage
      ;;
    -*)
      die "unknown option '$1'" 2
      ;;
    *)
      POSITIONAL+=("$1")
      shift
      ;;
  esac
done

ACTION=${POSITIONAL[0]:-}
VER=${POSITIONAL[1]:-}
if [ -z "$ACTION" ] || [ -z "$VER" ] || [ "${#POSITIONAL[@]}" -gt 2 ]; then
  usage
fi
case "$VER" in 7.0 | 8.0 | 9.0) ;; *) die "unsupported version '$VER': expected 7.0, 8.0 or 9.0" 2 ;; esac
case "$LAB_TLS" in
  1 | true | TRUE | yes | YES) LAB_TLS=1 ;;
  0 | false | FALSE | no | NO | '') LAB_TLS=0 ;;
  *) die "unsupported LAB_TLS '$LAB_TLS': expected 0 or 1" 2 ;;
esac
case "$LAB_MONGO_AUTH" in
  scram | x509) ;;
  *) die "unsupported LAB_MONGO_AUTH '$LAB_MONGO_AUTH': expected scram or x509" 2 ;;
esac
if [ "$LAB_MONGO_AUTH" = "x509" ] && [ "$LAB_TLS" -ne 1 ]; then
  die "LAB_MONGO_AUTH=x509 requires LAB_TLS=1 (or --tls)" 2
fi

V=$(echo "$VER" | tr -d .)                   # 7.0 -> 70
ROOT=$(cd "$(dirname "$0")/../.." && pwd)
LAB_DIR=${MCP_LAB_DIR:-/tmp/mongodb-ops-mcp-lab}
NET="mcp-lab-$V"
MONGO_IMG="docker.io/library/mongo:$VER"
MARIA_IMG=${MCP_LAB_MARIADB_IMAGE:-docker.io/library/mariadb:10.11}
SRV_IMG="docker.io/library/busybox:latest"

# Lab-only credentials.
LAB_PW='LabPass-12345'          # MongoDB: root, and the svc_ai_ops_ro service account
LAB_ROOT_PW='LabRoot-12345'     # MariaDB root
LAB_OPS_PW='LabOps-12345'       # MariaDB mcp_ops

ROLES=(rs-a rs-b rs-arb cfg sh1 sh1-b sh2 sh2-b s-a s-b solo)
MONGODS=(rs-a rs-b rs-arb cfg sh1 sh1-b sh2 sh2-b solo)
BASE=$((30000 + V * 100))
# The nodes take BASE+17 upward; the rest sits clear of that range.
PORT_CMDB=$((BASE + 40))
PORT_MCP=$((BASE + 41))
PORT_MCP_BAD=$((BASE + 42))
PORT_MCP_SMALL=$((BASE + 43))

prefix() { echo "lab-$V"; }
name() { echo "lab-$V-$1"; }

port_of() { # role -> host port, or nothing
  local i=0 r
  for r in "${ROLES[@]}"; do [ "$r" = "$1" ] && { echo $((BASE + 17 + i)); return; }; i=$((i + 1)); done
  return 1
}

# mongo_uri <role> [extra query] -> a direct, authenticated URI for mongosh on the host.
mongo_uri() {
  local extra=${2:-}
  if [ "$LAB_TLS" -eq 1 ]; then
    local tls_dir="$LAB_DIR/mongo-tls-$V"
    if [ "$LAB_MONGO_AUTH" = "x509" ]; then
      echo "mongodb://127.0.0.1:$(port_of "$1")/?authSource=\$external&authMechanism=MONGODB-X509&directConnection=true&tls=true&tlsCAFile=${tls_dir}/ca.pem&tlsCertificateKeyFile=${tls_dir}/client.pem${extra}"
    else
      echo "mongodb://svc_ai_ops_ro:${LAB_PW}@127.0.0.1:$(port_of "$1")/?authSource=admin&directConnection=true&tls=true&tlsCAFile=${tls_dir}/ca.pem&tlsCertificateKeyFile=${tls_dir}/client.pem${extra}"
    fi
    return
  fi
  echo "mongodb://svc_ai_ops_ro:${LAB_PW}@127.0.0.1:$(port_of "$1")/?authSource=admin&directConnection=true${extra}"
}

mongo_auth_source() {
  if [ "$LAB_MONGO_AUTH" = "x509" ]; then
    printf '$external'
  else
    printf 'admin'
  fi
}

mongosh_tls_args() {
  if [ "$LAB_TLS" -eq 1 ]; then
    printf '%s\n' --tls --tlsCAFile /etc/mongo-tls/ca.pem --tlsCertificateKeyFile /etc/mongo-tls/client.pem
  fi
}

container_uses_mongo_tls() {
  local cmd
  cmd=$(podman inspect -f '{{range .Config.Cmd}}{{.}} {{end}}' "$(name rs-a)" 2>/dev/null) || return 1
  case "$cmd" in
    *--tlsMode*) return 0 ;;
    *) return 1 ;;
  esac
}

container_mongo_auth() {
  local env
  env=$(podman inspect -f '{{range .Config.Env}}{{.}}{{"\n"}}{{end}}' "$(name mcp)" 2>/dev/null) || {
    echo scram
    return
  }
  if printf '%s\n' "$env" | grep -qx 'MONGO_AUTH_MECHANISM=MONGODB-X509'; then
    echo x509
  else
    echo scram
  fi
}

ensure_tls_matches_lab() {
  [ -n "$(podman ps -aq -f name="^$(name rs-a)$")" ] || return 0
  if container_uses_mongo_tls; then
    if [ "$LAB_TLS" -ne 1 ]; then
      die "existing lab for $VER uses MongoDB TLS; pass LAB_TLS=1/--tls or run 'down $VER' first"
    fi
  else
    if [ "$LAB_TLS" -eq 1 ]; then
      die "existing lab for $VER uses plaintext MongoDB; run 'down $VER' first before starting with TLS"
    fi
  fi
}

detect_running_mode() {
  if [ -n "$(podman ps -aq -f name="^$(name rs-a)$")" ]; then
    if [ "$LAB_TLS_EXPLICIT" -eq 0 ]; then
      if container_uses_mongo_tls; then
        LAB_TLS=1
      else
        LAB_TLS=0
      fi
    else
      ensure_tls_matches_lab
    fi
  fi
  if [ "$LAB_TLS" -eq 1 ] && [ "$LAB_MONGO_AUTH_EXPLICIT" -eq 0 ] && [ -n "$(podman ps -aq -f name="^$(name mcp)$")" ]; then
    LAB_MONGO_AUTH=$(container_mongo_auth)
  fi
}

# sh_in <role> <script> [eval preamble]: runs a JS file inside a container over
# its localhost interface, where the first user may still be created.
sh_in() {
  local pre=${3:-}
  local tls_args=()
  mapfile -t tls_args < <(mongosh_tls_args)
  if [ -n "$pre" ]; then
    podman exec -i -e LAB_VER="$VER" -e LAB_PW="$LAB_PW" -e LAB_TLS="$LAB_TLS" "$(name "$1")" \
      mongosh --port 27017 "${tls_args[@]}" --quiet --eval "$pre" --file /dev/stdin <"$2"
  else
    podman exec -i -e LAB_VER="$VER" -e LAB_PW="$LAB_PW" -e LAB_TLS="$LAB_TLS" "$(name "$1")" \
      mongosh --port 27017 "${tls_args[@]}" --quiet --file /dev/stdin <"$2"
  fi
}

# mongo_tls_certs generates an ephemeral CA, per-node server+client PEMs, and
# valid/invalid client PEMs for MongoDB mTLS.
mongo_tls_certs() {
  local tls_dir="$LAB_DIR/mongo-tls-$V"
  local ready=1 r
  if [ ! -f "$tls_dir/ca.pem" ] || [ ! -f "$tls_dir/client.pem" ] || [ ! -f "$tls_dir/bad-client.pem" ]; then
    ready=0
  fi
  for r in "${ROLES[@]}"; do
    if [ ! -f "$tls_dir/$r.pem" ]; then
      ready=0
      break
    fi
  done
  [ "$ready" -eq 1 ] && return 0

  step_start "Preparing MongoDB mTLS certificates"
  rm -rf "$tls_dir"
  mkdir -p "$tls_dir"

  openssl req -x509 -newkey rsa:2048 -nodes -days 7 \
    -subj "/CN=lab-$V-mongo-ca" \
    -keyout "$tls_dir/ca-key.pem" -out "$tls_dir/ca.pem" >/dev/null 2>&1

  for r in "${ROLES[@]}"; do
    local cname
    cname="$(name "$r")"
    cat >"$tls_dir/node.ext" <<EOF
basicConstraints=CA:FALSE
keyUsage=digitalSignature,keyEncipherment
extendedKeyUsage=serverAuth,clientAuth
subjectAltName=DNS:${cname},DNS:localhost,IP:127.0.0.1
EOF
    openssl req -newkey rsa:2048 -nodes \
      -subj "/CN=${cname}" \
      -keyout "$tls_dir/node-key.pem" -out "$tls_dir/node.csr" >/dev/null 2>&1
    openssl x509 -req -in "$tls_dir/node.csr" -CA "$tls_dir/ca.pem" -CAkey "$tls_dir/ca-key.pem" \
      -CAcreateserial -out "$tls_dir/node-cert.pem" -days 7 -extfile "$tls_dir/node.ext" >/dev/null 2>&1
    cat "$tls_dir/node-cert.pem" "$tls_dir/node-key.pem" >"$tls_dir/$r.pem"
    chmod 400 "$tls_dir/$r.pem"
    # The official mongo image runs as uid 999.
    podman unshare chown 999:999 "$tls_dir/$r.pem"
  done

  cat >"$tls_dir/client.ext" <<EOF
basicConstraints=CA:FALSE
keyUsage=digitalSignature
extendedKeyUsage=clientAuth
EOF
  local spec cn out
  for spec in "svc_ai_ops_ro:client.pem" "not_svc_ai_ops_ro:bad-client.pem"; do
    cn="${spec%%:*}"
    out="${spec#*:}"
    openssl req -newkey rsa:2048 -nodes \
      -subj "/CN=${cn}" \
      -keyout "$tls_dir/c-key.pem" -out "$tls_dir/c.csr" >/dev/null 2>&1
    openssl x509 -req -in "$tls_dir/c.csr" -CA "$tls_dir/ca.pem" -CAkey "$tls_dir/ca-key.pem" \
      -CAcreateserial -out "$tls_dir/c-cert.pem" -days 7 -extfile "$tls_dir/client.ext" >/dev/null 2>&1
    cat "$tls_dir/c-cert.pem" "$tls_dir/c-key.pem" >"$tls_dir/$out"
    chmod 600 "$tls_dir/$out"
  done

  rm -f "$tls_dir"/*.csr "$tls_dir"/*.ext "$tls_dir"/*.srl \
    "$tls_dir"/node-cert.pem "$tls_dir"/node-key.pem \
    "$tls_dir"/c-cert.pem "$tls_dir"/c-key.pem "$tls_dir/ca-key.pem"
  chmod 644 "$tls_dir/ca.pem"
  step_ok "MongoDB mTLS certificates ready"
}

up() {
  local mode_desc="plaintext"
  [ "$LAB_TLS" -eq 1 ] && mode_desc="mTLS · auth: $LAB_MONGO_AUTH"
  section "Starting lab containers (MongoDB $VER · network $NET · $mode_desc)"
  ensure_tls_matches_lab
  mkdir -p "$LAB_DIR"
  if podman network exists "$NET" >/dev/null 2>&1; then
    step_skip "Network $NET" "already exists"
  else
    step_start "Creating network $NET"
    podman network create "$NET" >/dev/null
    step_ok "Network $NET created"
  fi

  local keyfile="$LAB_DIR/keyfile"
  if [ ! -f "$keyfile" ]; then
    step_start "Generating replica-set keyfile"
    head -c 700 /dev/urandom | base64 -w0 | head -c 1024 >"$keyfile"
    chmod 400 "$keyfile"
    # The official image runs as uid 999.
    podman unshare chown 999:999 "$keyfile"
    step_ok "Replica-set keyfile generated"
  else
    step_skip "Replica-set keyfile" "cached"
  fi

  local mongo_tls_dir="$LAB_DIR/mongo-tls-$V"
  if [ "$LAB_TLS" -eq 1 ]; then
    mongo_tls_certs
  fi

  local r started=0 existing=0
  for r in "${ROLES[@]}"; do
    local cname host_port
    cname="$(name "$r")"
    host_port="$(port_of "$r")"
    if [ -n "$(podman ps -aq -f name="^${cname}$")" ]; then
      step_skip "$cname" "already exists"
      existing=$((existing + 1))
      continue
    fi
    local cmd
    case $r in
      rs-*) cmd=(mongod --replSet rs0 --bind_ip_all --port 27017) ;;
      cfg) cmd=(mongod --configsvr --replSet cfg --bind_ip_all --port 27017) ;;
      sh*) cmd=(mongod --shardsvr --replSet "${r%-*}" --bind_ip_all --port 27017) ;;
      s-*) cmd=(mongos --configdb "cfg/$(name cfg):27017" --bind_ip_all --port 27017) ;;
      solo) cmd=(mongod --bind_ip_all --port 27017) ;;
    esac
    case $r in
      s-*) ;;
      # The sleep command stands in for an operation that runs long.
      *) cmd+=(--setParameter enableTestCommands=1) ;;
    esac
    local extra_mounts=()
    if [ "$LAB_TLS" -eq 1 ]; then
      extra_mounts+=(-v "$mongo_tls_dir:/etc/mongo-tls:ro")
      cmd+=(--tlsMode requireTLS --tlsCertificateKeyFile "/etc/mongo-tls/$r.pem" --tlsCAFile /etc/mongo-tls/ca.pem)
    fi
    step_start "Starting $cname"
    podman run -d --name "$cname" --network "$NET" -p "127.0.0.1:${host_port}:27017" \
      -v "$keyfile:/keyfile:ro" "${extra_mounts[@]}" "$MONGO_IMG" "${cmd[@]}" --keyFile /keyfile >/dev/null
    step_ok "Started $cname" "127.0.0.1:${host_port}"
    started=$((started + 1))
  done

  if cmdb_up; then
    started=$((started + 1))
  else
    existing=$((existing + 1))
  fi
  printf '\n  %s✓%s %sContainers for %s ready%s %s(%d started, %d existing · network %s)%s\n' \
    "$C_GREEN" "$C_RESET" "$C_BOLD" "$VER" "$C_RESET" "$C_DIM" "$started" "$existing" "$NET" "$C_RESET"
}

# cmdb_tls_certs generates an ephemeral CA, MariaDB server certificate, and
# client certificate for the lab CMDB.
cmdb_tls_certs() {
  local tls_dir="$LAB_DIR/cmdb-tls-$V"
  if [ -f "$tls_dir/ca.pem" ] && [ -f "$tls_dir/server-cert.pem" ] && [ -f "$tls_dir/client-cert.pem" ]; then
    return
  fi
  rm -rf "$tls_dir"
  mkdir -p "$tls_dir"

  openssl req -x509 -newkey rsa:2048 -nodes -days 7 \
    -subj "/CN=lab-$V-cmdb-ca" \
    -keyout "$tls_dir/ca-key.pem" -out "$tls_dir/ca.pem" >/dev/null 2>&1

  cat >"$tls_dir/server.ext" <<EOF
basicConstraints=CA:FALSE
keyUsage=digitalSignature,keyEncipherment
extendedKeyUsage=serverAuth
subjectAltName=DNS:$(name cmdb),DNS:localhost,IP:127.0.0.1
EOF
  openssl req -newkey rsa:2048 -nodes \
    -subj "/CN=$(name cmdb)" \
    -keyout "$tls_dir/server-key.pem" -out "$tls_dir/server.csr" >/dev/null 2>&1
  openssl x509 -req -in "$tls_dir/server.csr" -CA "$tls_dir/ca.pem" -CAkey "$tls_dir/ca-key.pem" \
    -CAcreateserial -out "$tls_dir/server-cert.pem" -days 7 -extfile "$tls_dir/server.ext" >/dev/null 2>&1

  cat >"$tls_dir/client.ext" <<EOF
basicConstraints=CA:FALSE
keyUsage=digitalSignature
extendedKeyUsage=clientAuth
EOF
  openssl req -newkey rsa:2048 -nodes \
    -subj "/CN=mcp_ops" \
    -keyout "$tls_dir/client-key.pem" -out "$tls_dir/client.csr" >/dev/null 2>&1
  openssl x509 -req -in "$tls_dir/client.csr" -CA "$tls_dir/ca.pem" -CAkey "$tls_dir/ca-key.pem" \
    -CAcreateserial -out "$tls_dir/client-cert.pem" -days 7 -extfile "$tls_dir/client.ext" >/dev/null 2>&1

  rm -f "$tls_dir"/*.csr "$tls_dir"/*.ext "$tls_dir"/*.srl "$tls_dir/ca-key.pem"
  chmod 644 "$tls_dir/ca.pem" "$tls_dir/server-cert.pem" "$tls_dir/client-cert.pem"
  chmod 600 "$tls_dir/client-key.pem"
  chmod 400 "$tls_dir/server-key.pem"
  # The official mariadb image runs as uid 999.
  podman unshare chown 999:999 "$tls_dir/server-key.pem"
}

# cmdb_up starts MariaDB with the schema, the audit table and the service
# account of deploy/cmdb, seeded with this lab's topology.
# Returns 0 if started, 1 if already existed.
cmdb_up() {
  local cname
  cname="$(name cmdb)"
  if [ -n "$(podman ps -aq -f name="^${cname}$")" ]; then
    step_skip "$cname" "already exists"
    return 1
  fi
  step_start "Preparing CMDB TLS certificates & SQL init"
  cmdb_tls_certs
  local tls_dir="$LAB_DIR/cmdb-tls-$V"
  local init="$LAB_DIR/cmdb-init-$V"
  rm -rf "$init"
  mkdir -p "$init"
  cp "$ROOT/deploy/cmdb/01-schema.sql" "$init/01-schema.sql"
  cp "$ROOT/deploy/cmdb/02-audit.sql" "$init/02-audit.sql"
  # The grants name the subnet of the deployment; the lab's is dynamic.
  sed -e "s/'mcp_ops'@'10\.20\.0\.%'/'mcp_ops'@'%'/g" \
      -e "s/<from-secret-store>/$LAB_OPS_PW/g" \
      "$ROOT/deploy/cmdb/03-grants.sql" >"$init/03-grants.sql"
  local auth_source
  auth_source="$(mongo_auth_source)"
  sed -e "s/__V__/$V/g" -e "s/__AUTH_SOURCE__/$auth_source/g" "$ROOT/scripts/lab/seed.sql" >"$init/04-seed.sql"
  printf "ALTER USER 'mcp_ops'@'%%' REQUIRE X509;\n" >"$init/05-tls.sql"
  step_ok "CMDB TLS certificates & SQL init ready"

  step_start "Starting $cname"
  podman run -d --name "$cname" --network "$NET" -p "127.0.0.1:$PORT_CMDB:3306" \
    -v "$init:/docker-entrypoint-initdb.d:ro" \
    -v "$tls_dir:/etc/mysql/tls:ro" \
    -e MARIADB_ROOT_PASSWORD="$LAB_ROOT_PW" "$MARIA_IMG" \
    --ssl-ca=/etc/mysql/tls/ca.pem \
    --ssl-cert=/etc/mysql/tls/server-cert.pem \
    --ssl-key=/etc/mysql/tls/server-key.pem >/dev/null
  step_ok "Started $cname" "127.0.0.1:$PORT_CMDB"
  return 0
}

# wait_for <role>: until mongod/mongos answers hello.
wait_for() {
  local role="$1" cname i elapsed
  local tls_args=()
  mapfile -t tls_args < <(mongosh_tls_args)
  cname="$(name "$role")"
  for i in $(seq 1 60); do
    if podman exec "$cname" mongosh --port 27017 "${tls_args[@]}" --quiet --norc \
        --eval 'quit(db.hello().ok ? 0 : 1)' >/dev/null 2>&1; then
      elapsed=$((i - 1))
      if [ "$elapsed" -gt 0 ]; then
        step_ok "$cname ready" "${elapsed}s"
      else
        step_ok "$cname ready"
      fi
      return 0
    fi
    if [ "$IS_TTY_OUT" -eq 1 ]; then
      printf '\r\033[K  %s•%s Waiting for %s %s(%ds)%s' \
        "$C_CYAN" "$C_RESET" "$cname" "$C_DIM" "$i" "$C_RESET"
    fi
    sleep 1
  done
  step_fail "SETUP FAILED: $cname did not answer hello within 60 s"
  exit 1
}

# run_setup_js <label> <role> <script> [eval preamble]: runs a setup JS file,
# capturing output so it is shown on failure or when LAB_VERBOSE=1.
run_setup_js() {
  local label="$1" role="$2" script="$3" pre="${4:-}"
  local out rc=0 t0 elapsed
  t0=$(date +%s)
  step_start "$label"
  out=$(sh_in "$role" "$script" "$pre" 2>&1) || rc=$?
  elapsed=$(($(date +%s) - t0))
  if [ "$rc" -ne 0 ]; then
    step_fail "SETUP FAILED: $label ($role, exit $rc)"
    print_captured "$role" "$out" >&2
    exit "$rc"
  fi
  if [ "$elapsed" -gt 0 ]; then
    step_ok "$label" "${elapsed}s"
  else
    step_ok "$label"
  fi
  if [ "$LAB_VERBOSE" = "1" ] && [ -n "$out" ]; then
    print_captured "$role" "$out"
  fi
}

# on_rs_primary <label> <script>: runs a script of rs0 on whichever data member
# is the primary. The election after rs.initiate may make either one the
# primary, and the writes need it; a script that is not on the primary leaves
# with code 3.
on_rs_primary() {
  local label="$1" script="$2"
  local out rc=0 t0 elapsed target="rs-a"
  t0=$(date +%s)
  step_start "$label"
  out=$(sh_in rs-a "$script" 2>&1) || rc=$?
  if [ "$rc" -eq 3 ]; then
    if [ "$LAB_VERBOSE" = "1" ] && [ -n "$out" ]; then
      [ "$IS_TTY_OUT" -eq 1 ] && printf '\r\033[K'
      print_captured "rs-a (not primary)" "$out"
      step_start "$label"
    fi
    target="rs-b"
    rc=0
    out=$(sh_in rs-b "$script" 2>&1) || rc=$?
  fi
  elapsed=$(($(date +%s) - t0))
  if [ "$rc" -ne 0 ]; then
    step_fail "SETUP FAILED: $label ($target, exit $rc)"
    print_captured "$target" "$out" >&2
    exit 1
  fi
  if [ "$elapsed" -gt 0 ]; then
    step_ok "$label" "$target, ${elapsed}s"
  else
    step_ok "$label" "$target"
  fi
  if [ "$LAB_VERBOSE" = "1" ] && [ -n "$out" ]; then
    print_captured "$target" "$out"
  fi
}

# setup initiates the replica sets, creates the service account everywhere a
# direct connection needs it, and loads the data the tools are exercised on.
setup() {
  local r s="$ROOT/scripts/lab/setup"
  section "Initializing topologies & seeding data (MongoDB $VER)"
  for r in "${MONGODS[@]}"; do wait_for "$r"; done

  run_setup_js "Initiate config server (cfg)" cfg "$s/cfg.js"
  run_setup_js "Initiate shard sh1" sh1 "$s/shard.js" 'const SHARD = "sh1";'
  run_setup_js "Initiate shard sh2" sh2 "$s/shard.js" 'const SHARD = "sh2";'
  on_rs_primary "Initiate replica set rs0 & load data" "$s/rs.js"
  # The arbiter gets no service account: drivers never authenticate to an
  # arbiter, so nothing beyond hello can be asked of it either way.
  on_rs_primary "Add arbiter to rs0" "$s/addarb.js"
  # A mongos answers once its config server has a primary.
  for r in s-a s-b; do wait_for "$r"; done
  run_setup_js "Configure sharded cluster & load data" s-a "$s/mongos.js"
  run_setup_js "Configure standalone & load data" solo "$s/solo.js"
  run_setup_js "Flag jumbo chunk" cfg "$s/jumbo.js"

  # The second mongos registers in config.mongos through its own ping.
  local mb_out mb_rc=0
  local tls_args=()
  mapfile -t tls_args < <(mongosh_tls_args)
  step_start "Register second mongos (s-b)"
  mb_out=$(podman exec -i -e LAB_PW="$LAB_PW" "$(name s-b)" mongosh --port 27017 "${tls_args[@]}" --quiet --file /dev/stdin \
    <"$s/mongos-b.js" 2>&1) || mb_rc=$?
  if [ "$mb_rc" -ne 0 ]; then
    step_fail "SETUP FAILED: mongos-b registration (exit $mb_rc)"
    print_captured "s-b" "$mb_out" >&2
    exit "$mb_rc"
  fi
  step_ok "Registered second mongos (s-b)"
  [ "$LAB_VERBOSE" = "1" ] && [ -n "$mb_out" ] && print_captured "s-b" "$mb_out"

  # MariaDB runs the init scripts on its first start and restarts once.
  local i elapsed
  for i in $(seq 1 90); do
    if podman exec -e MYSQL_PWD="$LAB_OPS_PW" "$(name cmdb)" mariadb -umcp_ops -h127.0.0.1 \
        --ssl-ca=/etc/mysql/tls/ca.pem --ssl-cert=/etc/mysql/tls/client-cert.pem \
        --ssl-key=/etc/mysql/tls/client-key.pem --ssl-verify-server-cert -N -e \
        'SELECT COUNT(*) FROM agent_cmdb.mongodb_servers' >/dev/null 2>&1; then
      elapsed=$((i - 1))
      if [ "$elapsed" -gt 0 ]; then
        step_ok "MariaDB CMDB seeded & ready" "${elapsed}s"
      else
        step_ok "MariaDB CMDB seeded & ready"
      fi
      printf '\n  %s✓%s %sLab for %s is set up%s\n' "$C_GREEN" "$C_RESET" "$C_BOLD" "$VER" "$C_RESET"
      return
    fi
    if [ "$IS_TTY_OUT" -eq 1 ]; then
      printf '\r\033[K  %s•%s Waiting for MariaDB CMDB init %s(%ds)%s' \
        "$C_CYAN" "$C_RESET" "$C_DIM" "$i" "$C_RESET"
    fi
    sleep 1
  done
  step_fail "SETUP FAILED: the CMDB was not loaded within 90 s"
  exit 1
}

sync_cmdb_auth_source() {
  local from to
  if [ "$LAB_MONGO_AUTH" = "x509" ]; then
    from='authSource=admin'
    to='authSource=$external'
  else
    from='authSource=$external'
    to='authSource=admin'
  fi
  podman exec -e MYSQL_PWD="$LAB_ROOT_PW" "$(name cmdb)" mariadb -uroot -h127.0.0.1 \
    --ssl-ca=/etc/mysql/tls/ca.pem --ssl-verify-server-cert -e "
      UPDATE agent_cmdb.mongodb_deployments SET mongos_uri = REPLACE(mongos_uri, '$from', '$to') WHERE mongos_uri IS NOT NULL;
      UPDATE agent_cmdb.mongodb_replica_sets SET uri = REPLACE(uri, '$from', '$to');
      UPDATE agent_cmdb.mongodb_servers SET direct_uri = REPLACE(direct_uri, '$from', '$to');
    " >/dev/null
}

serve() {
  local mode_desc="plaintext"
  [ "$LAB_TLS" -eq 1 ] && mode_desc="mTLS · auth: $LAB_MONGO_AUTH"
  section "Serving mongodb-ops-mcp ($VER · $mode_desc)"
  ensure_tls_matches_lab

  step_start "Building mongodb-ops-mcp binary"
  (cd "$ROOT" && make -s build)
  chmod 755 "$ROOT/bin/mongodb-ops-mcp"
  step_ok "Built bin/mongodb-ops-mcp"

  step_start "Replacing previous server containers"
  unserve
  step_ok "Cleared previous server containers"

  local tls_dir="$LAB_DIR/cmdb-tls-$V"
  local common=(-e CMDB_DSN="mcp_ops:${LAB_OPS_PW}@tcp($(name cmdb):3306)/agent_cmdb"
    -e CMDB_CACHE_TTL_SECONDS=5
    -e CMDB_TLS_CA_FILE=/etc/cmdb-tls/ca.pem
    -e CMDB_TLS_CERT_FILE=/etc/cmdb-tls/client-cert.pem
    -e CMDB_TLS_KEY_FILE=/etc/cmdb-tls/client-key.pem
    -e LISTEN_ADDR=0.0.0.0:8080 -e MCP_TRANSPORT=http
    -v "$tls_dir:/etc/cmdb-tls:ro"
    -v "$ROOT/bin/mongodb-ops-mcp:/mongodb-ops-mcp:ro" --entrypoint /mongodb-ops-mcp)

  local auth_ok=() auth_bad=() auth_small=()
  local bad_note="invalid password"
  if [ "$LAB_TLS" -eq 1 ]; then
    mongo_tls_certs
    sync_cmdb_auth_source
    local mongo_tls_dir="$LAB_DIR/mongo-tls-$V"
    common+=(-v "$mongo_tls_dir:/etc/mongo-tls:ro" -e MONGO_TLS_CA_FILE=/etc/mongo-tls/ca.pem)
  fi

  if [ "$LAB_MONGO_AUTH" = "x509" ]; then
    common+=(-e MONGO_AUTH_MECHANISM=MONGODB-X509 -e MONGO_AUTH_SOURCE='$external')
    auth_ok=(-e MONGO_TLS_CERT_KEY_FILE=/etc/mongo-tls/client.pem)
    auth_bad=(-e MONGO_TLS_CERT_KEY_FILE=/etc/mongo-tls/bad-client.pem)
    auth_small=(-e MONGO_TLS_CERT_KEY_FILE=/etc/mongo-tls/client.pem)
    bad_note="unregistered X.509 client cert"
  else
    common+=(-e MONGO_USERNAME=svc_ai_ops_ro -e MONGO_AUTH_SOURCE=admin)
    if [ "$LAB_TLS" -eq 1 ]; then
      common+=(-e MONGO_TLS_CERT_KEY_FILE=/etc/mongo-tls/client.pem)
    fi
    auth_ok=(-e MONGO_PASSWORD="$LAB_PW" -e MONGO_PASSWORD_STAGING="$LAB_PW")
    auth_bad=(-e MONGO_PASSWORD="not-the-password")
    auth_small=(-e MONGO_PASSWORD="$LAB_PW")
  fi

  # The staging tier takes its password from the per-tier override, as a
  # deployment with one password per tier would. TRUST_PROXY is on so that a
  # gateway-asserted caller reaches the log line.
  step_start "Starting $(name mcp)"
  podman run -d --name "$(name mcp)" --network "$NET" -p "127.0.0.1:$PORT_MCP:8080" \
    "${common[@]}" "${auth_ok[@]}" \
    -e TRUST_PROXY=true "$SRV_IMG" >/dev/null
  step_ok "Started $(name mcp)" "127.0.0.1:$PORT_MCP"
  # The wrong instance has no per-tier password, so every tier falls back
  # to its base password (or uses an unregistered X.509 cert) and fails with it.
  step_start "Starting $(name mcp-badauth)"
  podman run -d --name "$(name mcp-badauth)" --network "$NET" -p "127.0.0.1:$PORT_MCP_BAD:8080" \
    "${common[@]}" "${auth_bad[@]}" "$SRV_IMG" >/dev/null
  step_ok "Started $(name mcp-badauth)" "127.0.0.1:$PORT_MCP_BAD"
  # A payload cap of 4 KB makes a full log tail or a large serverStatus
  # section come back truncated.
  step_start "Starting $(name mcp-smallcap)"
  podman run -d --name "$(name mcp-smallcap)" --network "$NET" -p "127.0.0.1:$PORT_MCP_SMALL:8080" \
    "${common[@]}" "${auth_small[@]}" -e MAX_PAYLOAD_BYTES=4096 "$SRV_IMG" >/dev/null
  step_ok "Started $(name mcp-smallcap)" "127.0.0.1:$PORT_MCP_SMALL"

  printf '\n  %s%-14s %-26s %s%s\n' "$C_BOLD" "INSTANCE" "ENDPOINT" "NOTES" "$C_RESET"
  printf '  %s────────────   ────────────────────────   ─────────────────────────────%s\n' "$C_DIM" "$C_RESET"
  printf '  %-14s %s%-26s%s %s%s%s\n' "mcp" "$C_CYAN" "http://127.0.0.1:$PORT_MCP" "$C_RESET" "$C_DIM" "valid auth ($mode_desc), TRUST_PROXY=true" "$C_RESET"
  printf '  %-14s %s%-26s%s %s%s%s\n' "mcp-badauth" "$C_CYAN" "http://127.0.0.1:$PORT_MCP_BAD" "$C_RESET" "$C_DIM" "$bad_note" "$C_RESET"
  printf '  %-14s %s%-26s%s %s%s%s\n' "mcp-smallcap" "$C_CYAN" "http://127.0.0.1:$PORT_MCP_SMALL" "$C_RESET" "$C_DIM" "MAX_PAYLOAD_BYTES=4096" "$C_RESET"
}

unserve() {
  local n
  for n in mcp mcp-badauth mcp-smallcap; do
    remove_container "$n" || true
  done
}

# sleepers start a bounded operation on both data members of rs0, so that
# get_current_op has something to report on whichever is primary. Sixty
# seconds cover the start of the test run, where the operation is looked for.
sleepers() {
  local r
  local tls_args=()
  mapfile -t tls_args < <(mongosh_tls_args)
  for r in rs-a rs-b; do
    podman exec -d "$(name "$r")" mongosh --port 27017 "${tls_args[@]}" --quiet \
      -u root -p "$LAB_PW" --authenticationDatabase admin \
      --eval 'db.adminCommand({sleep: 1, secs: 60})' >/dev/null 2>&1 || true
  done
}

colorize_gotest() {
  if [ "$USE_COLOR_OUT" -eq 0 ]; then
    cat
    return
  fi
  awk \
    -v c_reset="$C_RESET" -v c_bold="$C_BOLD" -v c_dim="$C_DIM" \
    -v c_red="$C_RED" -v c_green="$C_GREEN" -v c_yellow="$C_YELLOW" \
    -v c_cyan="$C_CYAN" '
  {
    line = $0
    if (line ~ /^=== (RUN|PAUSE|CONT)/) {
      print c_cyan line c_reset
    } else if (line ~ /^[[:space:]]*--- PASS:/ || line ~ /^PASS$/ || line ~ /^ok[[:space:]]/) {
      print c_green c_bold line c_reset
    } else if (line ~ /^[[:space:]]*--- FAIL:/ || line ~ /^FAIL([[:space:]]|$)/) {
      print c_red c_bold line c_reset
    } else if (line ~ /^[[:space:]]*--- SKIP:/) {
      print c_yellow line c_reset
    } else if (line ~ /^\?[[:space:]]/) {
      print c_dim line c_reset
    } else {
      print line
    }
    fflush()
  }'
}

run_tests() {
  local i ready=0
  detect_running_mode
  local mode_desc="plaintext"
  [ "$LAB_TLS" -eq 1 ] && mode_desc="mTLS · auth: $LAB_MONGO_AUTH"
  section "Running integration suite (MongoDB $VER · $mode_desc)"
  # The chunk distribution tool is exercised on a jumbo chunk.
  run_setup_js "Ensure jumbo chunk flag" cfg "$ROOT/scripts/lab/setup/jumbo.js"
  step_start "Starting background sleeper ops on rs0"
  sleepers
  step_ok "Background sleeper ops started"

  for i in $(seq 1 30); do
    if curl -fsS "http://127.0.0.1:$PORT_MCP/healthz" >/dev/null 2>&1; then
      ready=1
      if [ "$i" -gt 1 ]; then
        step_ok "Server /healthz ready" "$((i - 1))s"
      else
        step_ok "Server /healthz ready"
      fi
      break
    fi
    if [ "$IS_TTY_OUT" -eq 1 ]; then
      printf '\r\033[K  %s•%s Waiting for server /healthz %s(%ds)%s' \
        "$C_CYAN" "$C_RESET" "$C_DIM" "$i" "$C_RESET"
    fi
    sleep 1
  done
  [ "$ready" -eq 1 ] || die "server at http://127.0.0.1:$PORT_MCP did not answer /healthz within 30 s"

  printf '\n'
  local test_rc=0
  MCP_ITEST_URL="http://127.0.0.1:$PORT_MCP" \
  MCP_ITEST_BADAUTH_URL="http://127.0.0.1:$PORT_MCP_BAD" \
  MCP_ITEST_SMALLCAP_URL="http://127.0.0.1:$PORT_MCP_SMALL" \
  MCP_ITEST_CMDB_ROOT_DSN="root:${LAB_ROOT_PW}@tcp(127.0.0.1:$PORT_CMDB)/agent_cmdb" \
  MCP_ITEST_CMDB_TLS_CA_FILE="$LAB_DIR/cmdb-tls-$V/ca.pem" \
  MCP_ITEST_PREFIX="$(prefix)" MCP_ITEST_VERSION="$VER" \
  MCP_ITEST_MONGO_PASSWORD="$LAB_PW" \
  MCP_ITEST_MONGO_TLS="$LAB_TLS" \
  MCP_ITEST_MONGO_AUTH="$LAB_MONGO_AUTH" \
    go test -count=1 -run Integration -timeout 12m -v ./internal/integration/... 2>&1 \
    | colorize_gotest || test_rc=$?

  printf '\n'
  if [ "$test_rc" -ne 0 ]; then
    step_fail "Integration suite failed (exit $test_rc)"
    exit "$test_rc"
  fi
  step_ok "Integration suite passed"

  # Behind the trusted gateway the log line of a call carries the caller the
  # gateway asserted.
  local callers
  callers=$(grep -c '"caller":\?"lab-agent"' <(podman logs "$(name mcp)" 2>&1)) || true
  [ "${callers:-0}" -gt 0 ] || die "the caller identity did not reach the server's log"
  step_ok "Caller identity logged" "$callers lines"
}

# remove_container <role>: removes one container of the lab and reports
# whether it is gone. Each removal has a time limit of its own, so one that
# hangs cannot hold the rest up. A removal that fails is retried with an
# immediate kill; podman's own answer is often a non-zero exit for a
# container it removed all the same, so what counts is the container list.
remove_container() {
  local n
  n="$(name "$1")"
  [ -n "$(podman ps -aq -f name="^$n$")" ] || return 0
  timeout --kill-after=10 60 podman rm -f -t 1 "$n" >/dev/null 2>&1 || true
  [ -z "$(podman ps -aq -f name="^$n$")" ] && return 0
  timeout --kill-after=10 60 podman rm -f -t 0 "$n" >&2 || true
  [ -z "$(podman ps -aq -f name="^$n$")" ]
}

# down removes the lab. The mongos nodes go first: one of them once sat in
# Stopping for minutes in a teardown that had already removed its config
# server. What cannot be removed is named, and the lab is then not gone.
down() {
  local r cname stuck=() removed=0 absent=0
  section "Tearing down lab (MongoDB $VER)"
  for r in s-a s-b mcp mcp-badauth mcp-smallcap cfg sh1 sh1-b sh2 sh2-b rs-a rs-b rs-arb solo cmdb; do
    cname="$(name "$r")"
    if [ -z "$(podman ps -aq -f name="^${cname}$")" ]; then
      absent=$((absent + 1))
      continue
    fi
    step_start "Removing $cname"
    if remove_container "$r"; then
      step_ok "Removed $cname"
      removed=$((removed + 1))
    else
      step_fail "Failed to remove $cname"
      stuck+=("$r")
    fi
  done
  if [ ${#stuck[@]} -gt 0 ]; then
    die "Could not remove: ${stuck[*]}. The lab for $VER is not gone."
  fi
  if podman network exists "$NET" >/dev/null 2>&1; then
    podman network rm "$NET" >/dev/null 2>&1 || true
    step_ok "Removed network $NET"
  fi
  if [ -d "$LAB_DIR/cmdb-tls-$V" ]; then
    podman unshare rm -rf "$LAB_DIR/cmdb-tls-$V" >/dev/null 2>&1 || rm -rf "$LAB_DIR/cmdb-tls-$V"
    step_ok "Removed CMDB TLS directory" "$LAB_DIR/cmdb-tls-$V"
  fi
  if [ -d "$LAB_DIR/mongo-tls-$V" ]; then
    podman unshare rm -rf "$LAB_DIR/mongo-tls-$V" >/dev/null 2>&1 || rm -rf "$LAB_DIR/mongo-tls-$V"
    step_ok "Removed MongoDB TLS directory" "$LAB_DIR/mongo-tls-$V"
  fi
  printf '\n  %s✓%s %sLab for %s removed%s %s(%d container(s) removed, %d already absent)%s\n' \
    "$C_GREEN" "$C_RESET" "$C_BOLD" "$VER" "$C_RESET" "$C_DIM" "$removed" "$absent" "$C_RESET"
}

endpoint_of() {
  local role="$1" p
  case "$role" in
    cmdb) echo "127.0.0.1:$PORT_CMDB" ;;
    mcp) echo "http://127.0.0.1:$PORT_MCP" ;;
    mcp-badauth) echo "http://127.0.0.1:$PORT_MCP_BAD" ;;
    mcp-smallcap) echo "http://127.0.0.1:$PORT_MCP_SMALL" ;;
    *)
      if p=$(port_of "$role"); then
        echo "127.0.0.1:$p"
      else
        echo "-"
      fi
      ;;
  esac
}

status() {
  local r cname state endpoint state_col running=0 total=0
  detect_running_mode
  local mode_desc="plaintext"
  [ "$LAB_TLS" -eq 1 ] && mode_desc="mTLS ($LAB_MONGO_AUTH)"
  section "Lab Status — MongoDB $VER (network: $NET · MongoDB: $mode_desc)"
  printf '  %s%-14s %-21s %-10s %s%s\n' "$C_BOLD" "ROLE" "CONTAINER" "STATE" "ENDPOINT" "$C_RESET"
  printf '  %s────────────   ───────────────────   ────────   ──────────────────────%s\n' "$C_DIM" "$C_RESET"
  for r in "${ROLES[@]}" cmdb mcp mcp-badauth mcp-smallcap; do
    cname="$(name "$r")"
    state="$(podman inspect -f '{{.State.Status}}' "$cname" 2>/dev/null || echo missing)"
    endpoint="$(endpoint_of "$r")"
    total=$((total + 1))
    case "$state" in
      running)
        state_col="$C_GREEN"
        running=$((running + 1))
        ;;
      exited | dead | removing)
        state_col="$C_RED"
        ;;
      created | paused | restarting)
        state_col="$C_YELLOW"
        ;;
      *)
        state_col="$C_DIM"
        ;;
    esac
    printf '  %-14s %-21s %s%-10s%s %s%s%s\n' \
      "$r" "$cname" "$state_col" "$state" "$C_RESET" "$C_DIM" "$endpoint" "$C_RESET"
  done
  local sum_col="$C_YELLOW"
  [ "$running" -eq "$total" ] && sum_col="$C_GREEN"
  [ "$running" -eq 0 ] && sum_col="$C_DIM"
  printf '\n  %s%d/%d containers running%s\n' "$sum_col" "$running" "$total" "$C_RESET"
}

format_logs() {
  if [ "$USE_COLOR_OUT" -eq 0 ]; then
    cat
    return
  fi
  if command -v jq >/dev/null 2>&1; then
    jq -R -r \
      --arg c_reset "$C_RESET" --arg c_bold "$C_BOLD" --arg c_dim "$C_DIM" \
      --arg c_red "$C_RED" --arg c_green "$C_GREEN" --arg c_yellow "$C_YELLOW" \
      --arg c_cyan "$C_CYAN" '
      (try fromjson catch null) as $j
      | if ($j | type) == "object" and ($j | has("msg")) then
          (($j.time // "") | sub("\\.[0-9]+"; "")) as $t
          | (($j.level // "INFO") | tostring) as $lvl
          | (($lvl + "     ")[0:5]) as $lvl_pad
          | (if $lvl == "ERROR" then $c_red + $c_bold
             elif $lvl == "WARN" then $c_yellow
             elif $lvl == "DEBUG" then $c_dim
             else $c_green end) as $lc
          | ($j | del(.time, .level, .msg) | to_entries
             | map($c_cyan + .key + $c_reset + "=" + $c_dim + (if (.value | type) == "string" then .value else (.value | tojson) end) + $c_reset)
             | join(" ")) as $fields
          | ($c_dim + $t + $c_reset + " " + $lc + $lvl_pad + $c_reset + " " + $c_bold + ($j.msg | tostring) + $c_reset + (if $fields != "" then " " + $fields else "" end))
        else
          .
        end
    '
    return
  fi
  awk \
    -v c_reset="$C_RESET" -v c_bold="$C_BOLD" -v c_dim="$C_DIM" \
    -v c_red="$C_RED" -v c_green="$C_GREEN" -v c_yellow="$C_YELLOW" '
  {
    line = $0
    if (line ~ /^\{/ && line ~ /"level":/) {
      gsub(/"level":"ERROR"/, c_red c_bold "&" c_reset, line)
      gsub(/"level":"WARN"/, c_yellow "&" c_reset, line)
      gsub(/"level":"INFO"/, c_green "&" c_reset, line)
      gsub(/"level":"DEBUG"/, c_dim "&" c_reset, line)
      if (match(line, /"time":"[^"]*"/)) {
        t = substr(line, RSTART, RLENGTH)
        line = substr(line, 1, RSTART - 1) c_dim t c_reset substr(line, RSTART + RLENGTH)
      }
    }
    print line
    fflush()
  }'
}

logs() {
  podman logs "$(name mcp)" 2>&1 | format_logs
}

case "$ACTION" in
  up) up; setup ;;
  serve) serve ;;
  test) run_tests ;;
  run) up; setup; serve; run_tests ;;
  status) status ;;
  logs) logs ;;
  down) down ;;
  *) die "unknown action '$ACTION': expected up|serve|test|run|status|logs|down" 2 ;;
esac
