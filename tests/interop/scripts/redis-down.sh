#!/usr/bin/env bash
set -euo pipefail

SCRIPT_NAME="redis-down"
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
# shellcheck source=redis-common.sh
source "${SCRIPT_DIR}/redis-common.sh"

DAEMON_TIMEOUT_SECONDS="${SOCKETIO_REDIS_DAEMON_TIMEOUT_SECONDS:-15}"

normalize_redis_port
require_docker_bin

TMP_DIR="$(mktemp -d "${TMPDIR:-/tmp}/socketio-redis-down.XXXXXX")"
TMP_OUT="${TMP_DIR}/out"
cleanup_tmp() {
  rm -rf "$TMP_DIR" 2>/dev/null || true
}
trap cleanup_tmp EXIT
trap 'exit 130' INT
trap 'exit 143' TERM

rc=0
run_bounded "$DAEMON_TIMEOUT_SECONDS" "$TMP_OUT" "$DOCKER_BIN" info --format '{{.ServerVersion}}' || rc=$?
if (( rc != 0 )); then
  detail="$(cat "$TMP_OUT" 2>/dev/null || true)"
  if (( rc == 124 )); then
    fail "timed out after ${DAEMON_TIMEOUT_SECONDS}s waiting for Docker daemon ('${DOCKER_BIN} info'). Start Docker Desktop and retry."
  fi
  fail "Docker daemon unavailable ('${DOCKER_BIN} info' exited ${rc}): ${detail:-no output}"
fi

if ! container_exists; then
  printf 'redis-down: no managed container %s present; nothing to clean\n' "$REDIS_CONTAINER_NAME"
  exit 0
fi

if ! container_is_managed; then
  fail "container '${REDIS_CONTAINER_NAME}' exists but is not managed by this harness; refusing to remove unrelated container"
fi

rc=0
run_bounded 20 "$TMP_OUT" "$DOCKER_BIN" rm -f "$REDIS_CONTAINER_NAME" || rc=$?
if (( rc != 0 )); then
  detail="$(cat "$TMP_OUT" 2>/dev/null || true)"
  fail "failed to remove managed container '${REDIS_CONTAINER_NAME}' (exit ${rc}): ${detail:-no output}"
fi

printf 'redis-down: removed container %s\n' "$REDIS_CONTAINER_NAME"
