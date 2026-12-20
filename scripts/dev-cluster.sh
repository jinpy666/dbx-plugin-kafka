#!/usr/bin/env bash
# Local, connection-testable Kafka environment for the dbx-kafka plugin.
#
# Wraps docker-compose.kafka-test.yml (apache/kafka KRaft single node on
# 127.0.0.1:9092 + redpanda Schema Registry on 127.0.0.1:19081, plus the SASL/
# PLAIN 29092 and SSL/mTLS 30092 variants smoke_container.py uses) so a user
# can stand the cluster up and immediately test a plugin connection from the
# DBX host:
#
#   bash scripts/dev-cluster.sh up      # start + wait for real metadata
#                                       # readiness + seed topics + print
#                                       # connection parameters
#   bash scripts/dev-cluster.sh status  # containers/ports + live metadata
#                                       # probe + connection parameters
#   bash scripts/dev-cluster.sh seed    # idempotently (recreate seed topics
#   bash scripts/dev-cluster.sh down    # compose down -v (tears everything
#                                       # down including volumes)
#
# Readiness mirrors scripts/smoke_container.py: a real metadata request
# (kafka-topics.sh --list inside the container), never a bare port probe.
# The main listener is PLAINTEXT without credentials; the SASL/TLS variants
# use the throwaway values the compose file documents (same as CI).
#
# To run smoke scenarios S16/S17 directly against a dev cluster, export the
# same variables the compose file consumes (KAFKA_TEST_SASL_PASSWORD and
# KAFKA_TEST_TLS_CA / _CLIENT_CERT / _CLIENT_KEY pointing at ca.pem /
# client.pem / client.key inside $KAFKA_TEST_TLS_SECRETS_DIR) before
# scripts/smoke_test.py; without them S16/S17 SKIP by design.
set -euo pipefail

ROOT="$(cd "$(dirname "$0")/.." && pwd)"
COMPOSE_FILE="$ROOT/docker-compose.kafka-test.yml"
SEED_SCRIPT="$ROOT/scripts/kafka-seed/seed-topics.sh"
CONTAINER="${KAFKA_TEST_CONTAINER:-dbx-kafka-test}"
SR_CONTAINER="dbx-kafka-sr-test"
HOST="${KAFKA_TEST_HOST:-127.0.0.1}"
PORT="${KAFKA_TEST_PORT:-9092}"
INNER_BOOTSTRAP="localhost:9092"
READY_TIMEOUT_SECS=120

# compose 插值前置：docker-compose.kafka-test.yml 自引入 SASL（S16）与 TLS/mTLS
# （S17）变体后，三个 ${VAR:?} 变量成了 up/down/status 的硬要求（缺一个就在
# 插值阶段失败）。口令是与 scripts/smoke_container.py 相同的丢弃型测试值（本
# 集群没有真实凭据）；TLS 证书复用编排器的生成函数，落在固定临时目录。
export KAFKA_TEST_SASL_ADMIN_PASSWORD="${KAFKA_TEST_SASL_ADMIN_PASSWORD:-admin-smoke-secret}"
export KAFKA_TEST_SASL_PASSWORD="${KAFKA_TEST_SASL_PASSWORD:-smoke-secret}"
export KAFKA_TEST_SASL_USERNAME="${KAFKA_TEST_SASL_USERNAME:-smoke}"
TLS_AUTO_DIR="${TMPDIR:-/tmp}/dbx-kafka-dev-cluster-tls"
: "${KAFKA_TEST_TLS_SECRETS_DIR:=$TLS_AUTO_DIR}"
export KAFKA_TEST_TLS_SECRETS_DIR

generate_tls_secrets() { # 与 smoke_container.py 同源（openssl + keytool 一次性容器）
  rm -rf "$KAFKA_TEST_TLS_SECRETS_DIR"
  mkdir -p "$KAFKA_TEST_TLS_SECRETS_DIR"
  python3 - "$ROOT/scripts" "$KAFKA_TEST_TLS_SECRETS_DIR" <<'PY'
import sys
from pathlib import Path

sys.path.insert(0, sys.argv[1])
import smoke_container  # noqa: E402

smoke_container.generate_tls_secrets(Path(sys.argv[2]))
PY
}

compose() { docker compose -f "$COMPOSE_FILE" "$@"; }

metadata_probe() { # real metadata/list request inside the container
  docker exec "$CONTAINER" /opt/kafka/bin/kafka-topics.sh \
    --bootstrap-server "$INNER_BOOTSTRAP" --list
}

container_running() {
  [ "$(docker inspect -f '{{.State.Running}}' "$1" 2>/dev/null)" = "true" ]
}

host_port_open() {
  (exec 3<>"/dev/tcp/${HOST}/${PORT}") 2>/dev/null
}

wait_ready() {
  echo "==> waiting for metadata readiness on ${HOST}:${PORT} (timeout ${READY_TIMEOUT_SECS}s)"
  local deadline=$((SECONDS + READY_TIMEOUT_SECS))
  while [ "$SECONDS" -lt "$deadline" ]; do
    if metadata_probe >/dev/null 2>&1; then
      sleep 1 # let the listener settle, same as smoke_container.py
      echo "==> broker answers metadata requests"
      return 0
    fi
    sleep 2
  done
  echo "ERROR: no metadata answer on ${HOST}:${PORT} after ${READY_TIMEOUT_SECS}s — check 'docker compose -f ${COMPOSE_FILE} logs'" >&2
  return 1
}

print_connection() {
  cat <<EOF

Connection parameters (fill into the DBX host Kafka connection form):
  Bootstrap servers : ${HOST}:${PORT}
  Security protocol : PLAINTEXT
  Auth              : none (no SASL/TLS — the cluster has no credentials)
  Schema Registry   : http://${HOST}:19081 (optional; Confluent-compatible,
                      used by smoke scenario S11)

The plugin sidecar dials through the host runtime; DBX.app runs on this same
machine, so ${HOST}:${PORT} is reachable directly — no SSH tunnel or proxy
needed. Seed topics: dbx-smoke-events, dbx-smoke-binary, dbx-smoke-filter,
dbx-smoke-stream, dbx-smoke-export.
EOF
}

cmd_up() {
  if [ "$KAFKA_TEST_TLS_SECRETS_DIR" = "$TLS_AUTO_DIR" ]; then
    echo "==> generating throwaway TLS material into $KAFKA_TEST_TLS_SECRETS_DIR"
    generate_tls_secrets
  fi
  echo "==> docker compose up -d (${COMPOSE_FILE})"
  compose up -d
  wait_ready
  echo "==> seeding topics (idempotent)"
  bash "$SEED_SCRIPT"
  if container_running "$SR_CONTAINER"; then
    echo "==> schema registry sidecar ${SR_CONTAINER} running (http://${HOST}:19081)"
  fi
  print_connection
  echo
  echo "Cluster is up and left running for connection testing."
  echo "Tear it down later with: bash $(basename "$(dirname "$0")")/$(basename "$0") down"
}

cmd_status() {
  echo "==> containers"
  compose ps
  echo
  echo "==> host port ${HOST}:${PORT}"
  if host_port_open; then
    echo "open (TCP)"
  else
    echo "closed/no listener"
  fi
  echo
  echo "==> metadata probe (kafka-topics --list inside ${CONTAINER})"
  if topics="$(metadata_probe 2>/dev/null)"; then
    echo "OK — broker answered; topics:"
    printf '%s\n' "$topics" | sed 's/^/  /'
  else
    echo "FAIL — broker not answering metadata requests"
  fi
  print_connection
}

cmd_seed() {
  container_running "$CONTAINER" || {
    echo "container ${CONTAINER} is not running — run 'up' first" >&2
    exit 1
  }
  bash "$SEED_SCRIPT"
}

cmd_down() {
  echo "==> docker compose down -v (${COMPOSE_FILE})"
  compose down -v
  if [ "$KAFKA_TEST_TLS_SECRETS_DIR" = "$TLS_AUTO_DIR" ]; then
    rm -rf "$KAFKA_TEST_TLS_SECRETS_DIR"
  fi
  echo "==> cluster torn down (containers + volumes removed)"
}

usage() {
  cat <<EOF
Usage: bash scripts/dev-cluster.sh <up|status|seed|down>

  up      start the compose stack, wait for real metadata readiness, seed the
          deterministic topics, print connection parameters (leaves it running)
  status  container/port state + live metadata probe + connection parameters
  seed    idempotently (re)create the seed topics on a running cluster
  down    compose down -v (remove containers + volumes)

Environment overrides: KAFKA_TEST_CONTAINER / KAFKA_TEST_HOST / KAFKA_TEST_PORT
(same names as scripts/smoke_test.py).
EOF
}

case "${1:-}" in
  up) cmd_up ;;
  status) cmd_status ;;
  seed) cmd_seed ;;
  down) cmd_down ;;
  *) usage >&2; exit 2 ;;
esac
