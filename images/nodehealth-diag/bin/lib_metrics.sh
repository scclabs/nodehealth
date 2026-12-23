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
  if ! [[ "${value}" =~ ^-?(0|[1-9][0-9]*)(\.[0-9]+)?([eE][+-]?[0-9]+)?$ ]]; then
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

# Inspect active RDMA ports directly via sysfs (reliable across IB and RoCEv2, no root required).
# Prints "<active_count> <min_rate_gbps> <comma_separated_hcas>".
read_rdma_port_health() {
  local sysfs_ib="${1:-${RDMA_SYSFS_ROOT:-/sys/class/infiniband}}"
  local active=0 min_rate=999999 valid_rate_seen=0 invalid_rate=0 dev port state phys rate_num
  local -a active_hcas=()
  if [[ -d "${sysfs_ib}" ]]; then
    for port in "${sysfs_ib}"/*/ports/*; do
      [[ -d "${port}" ]] || continue
      dev=$(basename "$(dirname "$(dirname "${port}")")")
      state=$(cat "${port}/state" 2>/dev/null || true)
      phys=$(cat "${port}/phys_state" 2>/dev/null || true)
      rate_num=$(awk '{print $1}' "${port}/rate" 2>/dev/null || echo 0)
      if [[ "${state}" == *"ACTIVE"* && "${phys}" == *"LinkUp"* ]]; then
        active=$((active + 1))
        active_hcas+=("${dev}")
        if [[ "${rate_num}" =~ ^[0-9]+(\.[0-9]+)?$ ]] && awk -v r="${rate_num}" 'BEGIN{exit !(r+0 > 0)}'; then
          valid_rate_seen=1
          if awk -v r="${rate_num}" -v m="${min_rate}" 'BEGIN{exit !(r+0 < m+0)}'; then
            min_rate="${rate_num}"
          fi
        else
          invalid_rate=1
        fi
      fi
    done
  fi
  if (( active == 0 || valid_rate_seen == 0 || invalid_rate == 1 )); then
    min_rate=0
  fi
  local joined=""
  if (( ${#active_hcas[@]} > 0 )); then
    joined=$(IFS=,; echo "${active_hcas[*]}")
  fi
  printf '%s %s %s\n' "${active}" "${min_rate}" "${joined}"
}

# Auto-detect an IPv4 RoCEv2 GID index for a given HCA when RDMA_GID_INDEX is unset.
detect_rdma_gid_index() {
  local hca="$1"
  local sysfs_ib="${2:-${RDMA_SYSFS_ROOT:-/sys/class/infiniband}}"
  if [[ -n "${RDMA_GID_INDEX:-}" ]]; then
    printf '%s\n' "${RDMA_GID_INDEX}"
    return 0
  fi
  local ll
  ll=$(cat "${sysfs_ib}/${hca}/ports/1/link_layer" 2>/dev/null || true)
  if [[ "${ll}" != "Ethernet" ]]; then
    return 0
  fi
  local gfile idx gtype gval
  for gfile in "${sysfs_ib}/${hca}/ports/1/gid_attrs/types/"*; do
    [[ -r "${gfile}" ]] || continue
    idx=$(basename "${gfile}")
    gtype=$(cat "${gfile}" 2>/dev/null || true)
    gval=$(cat "${sysfs_ib}/${hca}/ports/1/gids/${idx}" 2>/dev/null || true)
    # Match RoCE v2 IPv4-mapped GID (0000:0000:0000:0000:0000:ffff:xxxx:xxxx)
    if [[ "${gtype}" == *"RoCE v2"* && "${gval}" == 0000:0000:0000:0000:0000:ffff:* ]]; then
      printf '%s\n' "${idx}"
      return 0
    fi
  done
}
