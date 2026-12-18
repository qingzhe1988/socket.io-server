#!/usr/bin/env bash
set -euo pipefail

SCRIPT_NAME="redis-up"
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
# shellcheck source=redis-common.sh
source "${SCRIPT_DIR}/redis-common.sh"

START_TIMEOUT_SECONDS="${SOCKETIO_REDIS_START_TIMEOUT_SECONDS:-180}"
HEALTH_TIMEOUT_SECONDS="${SOCKETIO_REDIS_HEALTH_TIMEOUT_SECONDS:-30}"
DAEMON_TIMEOUT_SECONDS="${SOCKETIO_REDIS_DAEMON_TIMEOUT_SECONDS:-15}"

normalize_redis_port
require_docker_bin

TMP_DIR="$(mktemp -d "${TMPDIR:-/tmp}/socketio-redis-up.XXXXXX")"
TMP_OUT="${TMP_DIR}/out"

cleanup_failed() {
  local status="$1"
  if (( status != 0 )); then
    if container_exists && container_is_managed; then
      printf 'redis-up: cleaning up managed container %s after failure\n' "$REDIS_CONTAINER_NAME" >&2
      "$DOCKER_BIN" rm -f "$REDIS_CONTAINER_NAME" >/dev/null 2>&1 || true
    fi
  fi
  rm -rf "$TMP_DIR" 2>/dev/null || true
}
trap 'cleanup_status=$?; cleanup_failed "$cleanup_status"' EXIT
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

if container_exists; then
  if ! container_is_managed; then
    fail "container '${REDIS_CONTAINER_NAME}' already exists but is not managed by this harness; refusing to remove it"
  fi
  rc=0
  run_bounded 15 "$TMP_OUT" "$DOCKER_BIN" rm -f "$REDIS_CONTAINER_NAME" || rc=$?
  if (( rc != 0 )); then
    detail="$(cat "$TMP_OUT" 2>/dev/null || true)"
    fail "failed to remove stale managed container '${REDIS_CONTAINER_NAME}' (exit ${rc}): ${detail:-no output}"
  fi
fi

rc=0
run_bounded "$DAEMON_TIMEOUT_SECONDS" "$TMP_OUT" "$DOCKER_BIN" image inspect "$REDIS_IMAGE" || rc=$?
if (( rc != 0 )); then
  printf 'redis-up: pulling pinned image %s (not cached locally)\n' "$REDIS_IMAGE" >&2
  rc=0
  run_bounded "$START_TIMEOUT_SECONDS" "$TMP_OUT" "$DOCKER_BIN" pull "$REDIS_IMAGE" || rc=$?
  if (( rc != 0 )); then
    detail="$(cat "$TMP_OUT" 2>/dev/null || true)"
    if (( rc == 124 )); then
      fail "timed out after ${START_TIMEOUT_SECONDS}s pulling pinned image ${REDIS_IMAGE}"
    fi
    fail "failed to pull pinned image ${REDIS_IMAGE} (exit ${rc}): ${detail:-no output}"
  fi
fi

rc=0
run_bounded "$START_TIMEOUT_SECONDS" "$TMP_OUT" "$DOCKER_BIN" run -d \
  --name "$REDIS_CONTAINER_NAME" \
  --label "socketio.test.redis=true" \
  --label "socketio.test.port=${REDIS_PORT}" \
  --publish "127.0.0.1:${REDIS_PORT}:6379" \
  --health-cmd "redis-cli ping" \
  --health-interval 1s \
  --health-timeout 1s \
  --health-retries 5 \
  "$REDIS_IMAGE" \
  redis-server --save '' --appendonly no || rc=$?
if (( rc != 0 )); then
  detail="$(cat "$TMP_OUT" 2>/dev/null || true)"
  if (( rc == 124 )); then
    fail "timed out after ${START_TIMEOUT_SECONDS}s starting Redis container '${REDIS_CONTAINER_NAME}' on 127.0.0.1:${REDIS_PORT}"
  fi
  fail "failed to start Redis container '${REDIS_CONTAINER_NAME}' on 127.0.0.1:${REDIS_PORT} (exit ${rc}): ${detail:-no output}"
fi

redis_ready=0
health_status="starting"
elapsed=0
while (( elapsed < HEALTH_TIMEOUT_SECONDS )); do
  rc=0
  run_bounded 5 "$TMP_OUT" "$DOCKER_BIN" container inspect \
    --format '{{.State.Status}}|{{if .State.Health}}{{.State.Health.Status}}{{else}}none{{end}}' \
    "$REDIS_CONTAINER_NAME" || rc=$?
  if (( rc == 0 )); then
    state_line="$(cat "$TMP_OUT" 2>/dev/null || true)"
    state="${state_line%%|*}"
    health_status="${state_line#*|}"
    if [[ "$state" == "running" && "$health_status" == "healthy" ]]; then
      rc=0
      run_bounded 5 "$TMP_OUT" "$DOCKER_BIN" exec "$REDIS_CONTAINER_NAME" redis-cli ping || rc=$?
      ping_reply="$(tr -d '\r\n' < "$TMP_OUT" 2>/dev/null || true)"
      if (( rc == 0 )) && [[ "$ping_reply" == "PONG" ]]; then
        redis_ready=1
        break
      fi
      health_status="redis-cli-ping-failed"
    elif [[ "$state" == "exited" || "$state" == "dead" || "$health_status" == "unhealthy" ]]; then
      break
    fi
  else
    health_status="docker-inspect-failed"
  fi
  sleep 1
  elapsed=$((elapsed + 1))
done

if (( redis_ready != 1 )); then
  logs=""
  rc=0
  run_bounded 5 "$TMP_OUT" "$DOCKER_BIN" logs --tail 20 "$REDIS_CONTAINER_NAME" || rc=$?
  if (( rc == 0 )); then
    logs="$(cat "$TMP_OUT" 2>/dev/null || true)"
  fi
  fail "Redis container '${REDIS_CONTAINER_NAME}' did not become healthy within ${HEALTH_TIMEOUT_SECONDS}s (last health=${health_status:-unknown}). Logs: ${logs:-<none>}"
fi

rc=0
run_bounded 5 "$TMP_OUT" "$DOCKER_BIN" port "$REDIS_CONTAINER_NAME" 6379/tcp || rc=$?
if (( rc != 0 )); then
  detail="$(cat "$TMP_OUT" 2>/dev/null || true)"
  fail "failed to inspect published port for '${REDIS_CONTAINER_NAME}': ${detail:-no output}"
fi
port_binding="$(cat "$TMP_OUT" 2>/dev/null || true)"
if ! printf '%s\n' "$port_binding" | grep -qF "127.0.0.1:${REDIS_PORT}"; then
  fail "container '${REDIS_CONTAINER_NAME}' port binding does not match 127.0.0.1:${REDIS_PORT}: ${port_binding:-<empty>}"
fi

printf 'redis-up: Redis healthy at 127.0.0.1:%s (container=%s image=%s)\n' \
  "$REDIS_PORT" "$REDIS_CONTAINER_NAME" "$REDIS_IMAGE"
printf 'redis-up: export SOCKETIO_TEST_REDIS_PORT=%s SOCKETIO_TEST_REDIS_URL=redis://127.0.0.1:%s\n' \
  "$REDIS_PORT" "$REDIS_PORT"
