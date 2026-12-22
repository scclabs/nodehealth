#!/usr/bin/env bash
set -uo pipefail

log_info() {
  printf '[%s] [INFO] %s\n' "$(date -u +%Y-%m-%dT%H:%M:%SZ)" "$*" >&2
}

log_warn() {
  printf '[%s] [WARN] %s\n' "$(date -u +%Y-%m-%dT%H:%M:%SZ)" "$*" >&2
}

# Emit one NodeHealth JSON metric marker line to stdout (strict finite float check).
emit_metric() {
  local name="$1"
  local value="$2"
  local unit="${3:-}"
  if ! awk -v v="${value}" 'BEGIN {
    if (v ~ /^-?[0-9]+(\.[0-9]+)?([eE][+-]?[0-9]+)?$/) exit 0;
    exit 1;
  }'; then
    log_warn "Skip invalid numeric metric name=${name} raw_value=${value}"
    return 0
  fi
  jq -cn --arg name "${name}" --argjson val "${value}" --arg unit "${unit}" \
    '{metric:{name:$name,value:$val,unit:$unit}}'
}

# Run one sub-benchmark with an explicit timeout without aborting the suite
# (Collect-All, Emit-JSON, Exit-0 contract).
run_step() {
  local step_name="$1"
  local step_timeout="$2"
  shift 2
  log_info "Starting step=${step_name} timeout=${step_timeout}s"
  local rc=0
  if command -v timeout >/dev/null 2>&1; then
    timeout --kill-after=15s "${step_timeout}s" "$@" || rc=$?
  else
    "$@" || rc=$?
  fi
  if [[ "${rc}" -eq 0 ]]; then
    log_info "Completed step=${step_name}"
  else
    log_warn "Step failed step=${step_name} exit_code=${rc} (continuing remaining checks)"
  fi
}

# Locate an executable across /opt/diag/tools, /opt/nccl-tests/build, and PATH.
find_tool() {
  local bin="$1"
  local candidate
  for candidate in "/opt/diag/tools/${bin}" "/opt/nccl-tests/build/${bin}" "$(command -v "${bin}" 2>/dev/null || true)"; do
    if [[ -n "${candidate}" && -x "${candidate}" ]]; then
      printf '%s\n' "${candidate}"
      return 0
    fi
  done
  return 1
}
