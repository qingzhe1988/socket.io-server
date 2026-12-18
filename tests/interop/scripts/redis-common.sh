#!/usr/bin/env bash
# Shared helpers for redis-up.sh and redis-down.sh (sourced, not executed).

REDIS_IMAGE="redis:7.4-alpine"

fail() {
  printf '%s: %s\n' "${SCRIPT_NAME:-redis-script}" "$*" >&2
  exit 1
}

normalize_redis_port() {
  local raw="${SOCKETIO_TEST_REDIS_PORT:-6399}"
  if [[ ! "$raw" =~ ^[0-9]+$ ]]; then
    fail "invalid SOCKETIO_TEST_REDIS_PORT='${raw}': expected an integer in 1-65535"
  fi
  local port=$((10#$raw))
  if (( port < 1 || port > 65535 )); then
    fail "invalid SOCKETIO_TEST_REDIS_PORT='${raw}': expected an integer in 1-65535"
  fi
  REDIS_PORT="$port"
  REDIS_CONTAINER_NAME="socketio-test-redis-${REDIS_PORT}"
}

require_docker_bin() {
  DOCKER_BIN="${SOCKETIO_DOCKER_BIN:-docker}"
  if ! command -v "$DOCKER_BIN" >/dev/null 2>&1; then
    fail "Docker CLI not found (SOCKETIO_DOCKER_BIN='${DOCKER_BIN}'). Install Docker or start Docker Desktop and retry."
  fi
}

run_bounded() {
  local timeout_seconds="$1"
  local output_file="$2"
  shift 2
  : >"$output_file"
  "$@" >"$output_file" 2>&1 &
  local child_pid=$!
  local elapsed=0
  local status=0
  while kill -0 "$child_pid" 2>/dev/null; do
    if (( elapsed >= timeout_seconds )); then
      kill "$child_pid" 2>/dev/null || true
      sleep 1
      kill -9 "$child_pid" 2>/dev/null || true
      wait "$child_pid" 2>/dev/null || true
      return 124
    fi
    sleep 1
    elapsed=$((elapsed + 1))
  done
  wait "$child_pid" || status=$?
  return "$status"
}

container_exists() {
  "$DOCKER_BIN" container inspect "$REDIS_CONTAINER_NAME" >/dev/null 2>&1
}

container_is_managed() {
  local label
  label="$("$DOCKER_BIN" container inspect --format '{{ index .Config.Labels "socketio.test.redis" }}' "$REDIS_CONTAINER_NAME" 2>/dev/null || true)"
  [[ "$label" == "true" ]]
}
